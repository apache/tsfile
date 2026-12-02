# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""Batch sampler for aligned TimeBench FLOAT TsFiles."""

import os
import struct
import subprocess
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from time import perf_counter_ns

import numpy as np
from .config import sources

from .window_format import WindowFormat

I = struct.Struct(">i")
Q = struct.Struct(">q")
TICKET = struct.Struct(">qiq")


def wire_string(s):
    data = os.fsencode(s)
    return I.pack(len(data)) + data


class Engine:
    def __init__(
        self, reader_class="WindowSampler", heap="768m", name_tree=False, field=None
    ):
        classpath = os.environ.get("TSFILE_CLASSPATH") or os.environ.get("TSFILE_JAR")
        if not classpath:
            raise ValueError("Set TSFILE_CLASSPATH to the TsFile reader and its dependencies.")
        self.read_profile = os.environ.get("SAMPLING_READ_PROFILE") == "1"
        self.unsealed = set()
        self.proc = subprocess.Popen(
            [
                "java",
                "-Xms32m",
                "-Xmx" + heap,
                "-XX:+UseSerialGC",
                "-cp",
                classpath,
                "org.apache.tsfile.read.sampling." + reader_class,
            ],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            env={
                **os.environ,
                "SAMPLING_NAME_TREE": "1" if name_tree else "0",
                "SAMPLING_FIELD": field or "",
            },
        )
        if self.take(4) != b"WIN1":
            self.close()
            raise RuntimeError("Unexpected page reader protocol")

    def send(self, data):
        self.proc.stdin.write(data)
        self.proc.stdin.flush()

    def take(self, n):
        data = self.proc.stdout.read(n)
        if len(data) != n:
            raise RuntimeError(
                f"Page reader stopped at {len(data)}/{n} bytes, exit={self.proc.poll()}"
            )
        return data

    def text(self):
        return self.take(I.unpack(self.take(4))[0]).decode()

    def summaries(self, paths, fmt):
        self.send(
            b"\x01"
            + struct.pack(
                ">5i",
                fmt.input_token_len,
                fmt.seq_len,
                fmt.max_output_token_len,
                fmt.num_mtp,
                len(paths),
            )
            + b"".join(map(wire_string, paths))
        )
        rows = (
            np.frombuffer(self.take(16 * len(paths)), dtype=">i8")
            .astype(np.int64)
            .reshape(-1, 2)
        )
        for i in np.flatnonzero(rows[:, 0] == -1):
            self.unsealed.add(paths[i])
            rows[i, 0] = 0
        return rows

    def plan(self, groups, count):
        data = bytearray(b"\x02" + struct.pack(">ii", count, len(groups)))
        for path, tickets in groups.items():
            data.extend(wire_string(path) + I.pack(len(tickets)))
            for rank, slot, seed in tickets:
                data.extend(TICKET.pack(rank, slot, seed))
        self.send(data)
        out = []
        for _ in range(count):
            identity = [self.text() for _ in range(4)]
            out.append(Window(*identity, *struct.unpack(">qqi", self.take(20))))
        return out

    def values(self, windows, order, first=None):
        if order == "coalesced":
            self.send(
                bytes([8])
                + struct.pack(">ii", 0 if first is None else first, len(windows))
            )
        elif first is None:
            self.send({"random": b"\x03", "sequential": b"\x04"}[order])
        else:
            op = {"random": b"\x05", "sequential": b"\x06"}[order]
            self.send(op + struct.pack(">ii", first, len(windows)))
        metrics = dict(
            zip(
                (
                    "pages_decoded",
                    "page_rows_decoded",
                    "value_payload_bytes",
                    "file_switches",
                    "backward_seeks",
                ),
                struct.unpack(">5q", self.take(40)),
            )
        )
        if order == "coalesced":
            metrics["payload_requests"], metrics["payload_transfer_bytes"] = (
                struct.unpack(">2q", self.take(16))
            )
        else:
            metrics["payload_requests"] = metrics["pages_decoded"]
            metrics["payload_transfer_bytes"] = metrics["value_payload_bytes"]
        receive_start = perf_counter_ns() if self.read_profile else 0
        buffer = np.frombuffer(
            self.take(4 * sum(w.width for w in windows)), dtype="<f4"
        )
        split_start = perf_counter_ns() if self.read_profile else 0
        values, offset = [], 0
        for w in windows:
            values.append(buffer[offset : offset + w.width])
            offset += w.width
        if self.read_profile:
            metrics["python_receive_ns"] = split_start - receive_start
            metrics["python_slice_ns"] = perf_counter_ns() - split_start
            self.send(b"\x0a")
            names = (
                "page_io_ns",
                "value_decode_ns",
                "java_emit_ns",
                "java_read_batch_ns",
                "read_gc_count",
                "read_gc_ms",
                "committed_heap_bytes",
                "gorilla_rows",
            )
            metrics.update(zip(names, struct.unpack(">8q", self.take(64))))
        return values, metrics

    def close(self):
        if self.proc.stdin:
            self.proc.stdin.close()
        self.proc.wait()
        self.proc.stdout.close()


@dataclass(frozen=True)
class Window:
    path: str
    table: str
    key: str
    field: str
    length: int
    start: int
    width: int


class TrainingFormat(WindowFormat):
    """Use the same MTP layout, targets, padding and masks as the existing trainer."""

    def __init__(self, size=(512, 64, 64), num_mtp=16):
        self.seq_len, self.input_token_len, self.max_output_token_len = size
        self.token_num = self.seq_len // self.input_token_len
        self.num_mtp = num_mtp

    def format(self, w, values):
        if self._window_options(w.length)[1] != len(values):
            raise ValueError("Reader and trainer disagree on window width")
        return self._windows_from_values(w.length, w.start, values.astype(np.float64))


class DirectorySampler:
    def __init__(self, config, policy="ordinal", size=(512, 64, 64), num_mtp=16):
        self.fmt = TrainingFormat(size, num_mtp)
        if policy not in ("directory", "length", "ordinal", "name_tree"):
            raise ValueError(policy)
        self.policy = policy
        self.items = sources(config)
        fields = {item.get("field") for item in self.items}
        if len(fields) > 1:
            raise ValueError("Use a single target field per sampler")
        self.paths = [
            sorted(
                str(f) for f in Path(item["path"]).glob(item.get("glob", "**/*.tsfile"))
            )
            for item in self.items
        ]
        if not self.paths or any(not paths for paths in self.paths):
            raise ValueError("Empty configuration or source")
        has_directory = policy in ("ordinal", "name_tree")
        reader_class = "OrdinalSampler" if has_directory else "WindowSampler"
        heap = os.environ.get("SAMPLING_JAVA_HEAP", "12g" if has_directory else "768m")
        self.engine = Engine(
            reader_class, heap, name_tree=policy == "name_tree", field=fields.pop()
        )
        try:
            self._initialize()
        except BaseException:
            self.close()
            raise

    def _initialize(self):
        explicit = ["probability" in i for i in self.items]
        if any(explicit) and not all(explicit):
            raise ValueError("Supply probabilities for all datasets or none")
        weights = np.array(
            [i.get("probability", i.get("weight", 1)) for i in self.items], dtype=float
        )
        if np.any(~np.isfinite(weights)) or np.any(weights < 0) or weights.sum() <= 0:
            raise ValueError("Invalid mixture weights")
        self.mass = None
        if self.policy in ("length", "ordinal", "name_tree"):
            flat = [p for paths in self.paths for p in paths]
            summaries = self.engine.summaries(flat, self.fmt)
            self.mass, self.counts = [], []
            offset = 0
            for paths in self.paths:
                vals = summaries[offset : offset + len(paths)]
                self.mass.append(vals[:, 1].copy())
                self.counts.append(int(vals[:, 0].sum()))
                offset += len(paths)
            if not all(explicit):
                weights = np.ceil(np.array(self.counts) * weights)
            invalid = [
                self.items[d]["path"]
                for d, m in enumerate(self.mass)
                if weights[d] > 0 and m.sum() == 0
            ]
            if invalid:
                raise ValueError(
                    f"Positive-weight datasets with no legal window: {invalid}"
                )
        else:
            self.engine.summaries([], self.fmt)
        self.probs = weights / weights.sum()

    def requests(self, rng, batch_size, shard_cache=None):
        if shard_cache is None:
            shard_cache = {}
        dataset_ids = rng.choice(len(self.paths), size=batch_size, p=self.probs)
        grouped = defaultdict(list)
        for dataset in np.unique(dataset_ids):
            slots = np.flatnonzero(dataset_ids == dataset)
            paths = self.paths[dataset]
            if self.mass is not None:
                cumulative = np.cumsum(self.mass[dataset])
                ranks = rng.integers(cumulative[-1], size=len(slots))
                files = cumulative.searchsorted(ranks, side="right")
                local = ranks - np.where(
                    files == 0, 0, cumulative[np.maximum(files - 1, 0)]
                )
            else:
                # Uniform file among eligible shards, with explicit configured mixture weights.
                files = rng.integers(len(paths), size=len(slots))
                saved = shard_cache.setdefault(int(dataset), {})
                checked = {}
                while True:
                    unseen = sorted(set(map(int, files)) - checked.keys())
                    needed = [f for f in unseen if f not in saved]
                    if needed:
                        rows = self.engine.summaries(
                            [paths[f] for f in needed], self.fmt
                        )
                        saved.update((f, int(row[1])) for f, row in zip(needed, rows))
                    checked.update((f, saved[f]) for f in unseen)
                    bad = [i for i, f in enumerate(files) if not checked[int(f)]]
                    if not bad:
                        break
                    candidates = [f for f in range(len(paths)) if checked.get(f, 1) > 0]
                    if not candidates:
                        raise ValueError(
                            f"No eligible sequence in {self.items[dataset]['path']}"
                        )
                    files[bad] = rng.choice(candidates, size=len(bad))
                local = [rng.integers(checked[int(f)]) for f in files]
            seeds = rng.integers(0, 2**63 - 1, size=len(slots))
            for slot, f, t, seed in zip(slots, files, local, seeds):
                grouped[paths[f]].append((t, slot, seed))
        return grouped

    def plan(self, rng, batch_size):
        return self.engine.plan(self.requests(rng, batch_size), batch_size)

    def plan_many(self, generators, batch_size):
        groups = defaultdict(list)
        shard_cache = {}
        offset = 0
        for rng in generators:
            for path, tickets in self.requests(rng, batch_size, shard_cache).items():
                groups[path].extend(
                    (t, slot + offset, seed) for t, slot, seed in tickets
                )
            offset += batch_size
        return self.engine.plan(groups, offset)

    def batch(self, rng, batch_size, order="coalesced"):
        windows = self.plan(rng, batch_size)
        values, _ = self.engine.values(windows, order)
        return [self.fmt.format(w, v) for w, v in zip(windows, values)]

    def close(self):
        self.engine.close()
