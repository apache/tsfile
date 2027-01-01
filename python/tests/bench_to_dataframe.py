# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#

"""Benchmark the public to_dataframe API in fresh processes.

Run from python/ with the local build on PYTHONPATH, for example:
    PYTHONPATH=. python tests/bench_to_dataframe.py --devices 1000 --columns value1 value2
    PYTHONPATH=. python tests/bench_to_dataframe.py --file data.tsfile --table t

Omit --columns to include the device TAG. Generated rows are split evenly.
Each JSON line reports one read or the median of repeated reads. The timer
excludes imports and fixture creation. Peak RSS includes the interpreter and
native libraries, and is unavailable on platforms without resource support.
"""

import argparse
from contextlib import closing
import json
from multiprocessing import get_context
from pathlib import Path
from statistics import median
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import perf_counter


def _generate(path, rows, devices):
    from bench_batch_arrow_vs_dataframe import _ensure_bench_tsfile

    _ensure_bench_tsfile(path, rows, devices)


def _peak_mib():
    if sys.platform not in ("linux", "darwin"):
        return None
    import resource

    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return rss / (1024**2 if sys.platform == "darwin" else 1024)


def _measure(path, table, columns, mode, limit):
    from tsfile import to_dataframe

    start = perf_counter()
    if mode == "eager":
        rows = len(to_dataframe(path, table, columns))
    elif mode == "limited":
        rows = len(to_dataframe(path, table, columns, max_row_num=limit))
    else:
        with closing(to_dataframe(path, table, columns, as_iterator=True)) as frames:
            if mode == "first":
                rows = len(next(frames, ()))
            else:
                rows = sum(map(len, frames))
    elapsed = perf_counter() - start
    return dict(
        rows=rows, seconds=elapsed, rows_per_second=rows / elapsed, peak_mib=_peak_mib()
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--file", type=Path)
    parser.add_argument("--table")
    parser.add_argument(
        "--devices", type=int, default=1, help="Devices in generated data"
    )
    parser.add_argument("--columns", nargs="+", help="Read only these columns")
    parser.add_argument("--rows", type=int, default=100_000, help="Generated rows")
    parser.add_argument("--limit", type=int, default=8193, help="Limited read cap")
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument(
        "--worker",
        choices=["eager", "limited", "iterator", "first"],
        help=argparse.SUPPRESS,
    )
    args = parser.parse_args()
    if min(args.rows, args.limit, args.rounds) <= 0:
        parser.error("rows, limit and rounds must be positive")
    if args.file is None and args.table:
        parser.error("--table selects a table in an existing --file")
    if args.worker:
        print(
            json.dumps(
                _measure(
                    str(args.file), args.table, args.columns, args.worker, args.limit
                )
            )
        )
        return

    with TemporaryDirectory() as directory:
        path, table = args.file, args.table
        if path is None:
            # Keep the parent small: on Linux a worker can inherit its
            # parent's resident memory high-water mark across exec.
            path = Path(directory) / "bench.tsfile"
            generator = get_context("spawn").Process(
                target=_generate, args=(str(path), args.rows, args.devices)
            )
            generator.start()
            generator.join()
            if generator.exitcode:
                parser.error("could not generate benchmark input")
        command = [
            sys.executable,
            __file__,
            "--file",
            str(path),
            "--limit",
            str(args.limit),
        ]
        if table:
            command.extend(["--table", table])
        if args.columns:
            command.extend(["--columns", *args.columns])
        expected = None if args.file else args.rows
        for mode in ("eager", "limited", "iterator", "first"):
            samples = []
            for trial in range(args.rounds):
                raw = subprocess.check_output(command + ["--worker", mode])
                sample = json.loads(raw)
                if expected is None:
                    expected = sample["rows"]
                if mode != "first":
                    rows = min(expected, args.limit) if mode == "limited" else expected
                    if sample["rows"] != rows:
                        raise RuntimeError(
                            f"{mode}: expected {rows} rows, got {sample['rows']}"
                        )
                print(json.dumps(dict(mode=mode, trial=trial, **sample)))
                samples.append(sample)
            summary = {
                key: median(s[key] for s in samples) if value is not None else None
                for key, value in samples[0].items()
            }
            print(json.dumps(dict(mode=mode, trial="median", **summary)))


if __name__ == "__main__":
    main()
