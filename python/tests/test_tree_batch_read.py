# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#
"""Batch mode of ``query_table_on_tree``: it must return exactly what the
row-by-row mode returns, for every batch size."""

import itertools

import pandas as pd
import pytest

from tsfile import (
    Field,
    RowRecord,
    TSDataType,
    TimeseriesSchema,
    TsFileReader,
    TsFileWriter,
)

# Devices of different depth. "temperature" and "Temperature" are distinct
# measurements on different devices, and the second measurement of a device is
# missing at every third timestamp, so results carry null padding in both the
# path columns and the measurement columns.
DEVICES = {
    "root.db1.t1": [("temperature", TSDataType.INT32), ("level", TSDataType.INT64)],
    "root.db3.t2.t3": [
        ("Temperature", TSDataType.INT32),
        ("hudi", TSDataType.DOUBLE),
    ],
    "device": [
        ("temperature", TSDataType.INT32),
        ("Temperature", TSDataType.INT32),
    ],
    "device3.ln2.tmp.v1.v2": [
        ("temperature", TSDataType.INT32),
        ("hudi", TSDataType.DOUBLE),
    ],
}
ROWS_PER_DEVICE = 10
TIME = "time"


def _value(data_type, t, index):
    if data_type == TSDataType.INT64:
        return t * 100
    if data_type == TSDataType.DOUBLE:
        return t + 0.5
    return t * 10 + index


def _write(path, devices=DEVICES, rows=ROWS_PER_DEVICE):
    with TsFileWriter(str(path)) as writer:
        for device, measurements in devices.items():
            for name, data_type in measurements:
                writer.register_timeseries(device, TimeseriesSchema(name, data_type))
            for t in range(rows):
                fields = []
                for index, (name, data_type) in enumerate(measurements):
                    if index == 1 and t % 3 == 0:
                        continue
                    fields.append(Field(name, _value(data_type, t, index), data_type))
                writer.write_row_record(RowRecord(device, t, fields))


@pytest.fixture
def tree_file(tmp_path):
    path = tmp_path / "tree_batch.tsfile"
    _write(path)
    return path


def _normalise(df):
    """Sorted rows as lists with None for nulls, so dtype differences between
    the pandas and Arrow conversions do not matter."""
    objects = df.astype(object)
    rows = objects.where(df.notna(), None).values.tolist()
    # Devices are visited in an unspecified order, so compare sorted rows.
    return sorted(rows, key=repr)


def _row_frame(reader, columns, start, end):
    frames = []
    with reader.query_table_on_tree(columns, start, end) as result:
        while result.next():
            frames.append(result.read_data_frame(1000))
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def _batch_frames(reader, columns, start, end, batch_size):
    frames = []
    with reader.query_table_on_tree(columns, start, end, batch_size) as result:
        while True:
            batch = result.read_arrow_record_batch()
            if batch is None:
                break
            frames.append(batch.to_pandas())
    return frames


SELECTIONS = [
    [],
    ["temperature"],
    ["Temperature"],
    ["temperature", "Temperature", "level", "hudi"],
]
RANGES = [(-(2**63), 2**63 - 1), (2, 5), (9, 9), (20, 30)]


@pytest.mark.parametrize("columns", SELECTIONS, ids=lambda c: ",".join(c) or "all")
@pytest.mark.parametrize("time_range", RANGES, ids=lambda r: f"{r[0]}..{r[1]}")
@pytest.mark.parametrize("batch_size", [1, 2, 3, 7, 1000])
def test_batch_matches_row_mode(tree_file, columns, time_range, batch_size):
    start, end = time_range
    with TsFileReader(str(tree_file)) as reader:
        expected = _row_frame(reader, columns, start, end)
        frames = _batch_frames(reader, columns, start, end, batch_size)

    if expected.empty:
        assert all(frame.empty for frame in frames)
        return
    assert all(0 < len(frame) <= batch_size for frame in frames)
    actual = pd.concat(frames, ignore_index=True)
    assert list(actual.columns) == list(expected.columns)
    assert _normalise(actual) == _normalise(expected)


def test_batch_mode_returns_multi_row_batches(tree_file):
    with TsFileReader(str(tree_file)) as reader:
        frames = _batch_frames(reader, ["temperature"], -(2**63), 2**63 - 1, 8)
    assert sum(len(frame) for frame in frames) == 30
    assert max(len(frame) for frame in frames) > 1


def test_batch_matches_to_dataframe(tree_file):
    import tsfile as ts

    expected = ts.to_dataframe(str(tree_file), column_names=["temperature", "hudi"])
    with TsFileReader(str(tree_file)) as reader:
        frames = _batch_frames(reader, ["temperature", "hudi"], -(2**63), 2**63 - 1, 4)
    actual = pd.concat(frames, ignore_index=True)
    assert list(actual.columns) == list(expected.columns)
    assert _normalise(actual) == _normalise(expected)


def test_unknown_measurement_fails_like_row_mode(tree_file):
    with TsFileReader(str(tree_file)) as reader:
        with pytest.raises(Exception) as row_error:
            reader.query_table_on_tree(["nonexistent"])
        with pytest.raises(Exception) as batch_error:
            reader.query_table_on_tree(["nonexistent"], batch_size=4)
    assert type(batch_error.value) is type(row_error.value)


def test_inverted_time_range_is_empty_in_batch_mode(tree_file):
    with TsFileReader(str(tree_file)) as reader:
        frames = _batch_frames(reader, ["temperature"], 10, -10, 4)
    assert sum(len(frame) for frame in frames) == 0


def test_several_queries_on_one_reader(tree_file):
    with TsFileReader(str(tree_file)) as reader:
        counts = []
        for batch_size in (3, 0, 5, 2):
            if batch_size > 0:
                frames = _batch_frames(
                    reader, ["hudi"], -(2**63), 2**63 - 1, batch_size
                )
                counts.append(sum(len(frame) for frame in frames))
            else:
                counts.append(len(_row_frame(reader, ["hudi"], -(2**63), 2**63 - 1)))
    # "hudi" has a value at 6 of the 10 timestamps on each of two devices.
    assert counts == [12, 12, 12, 12]


def test_shipped_iotdb_fixture(tmp_path):
    """A tree file written by IoTDB reads the same way in both modes."""
    import os

    fixture = os.path.join(os.path.dirname(__file__), "resources", "simple_tree.tsfile")
    with TsFileReader(fixture) as reader:
        expected = _row_frame(reader, ["temperature"], -(2**63), 2**63 - 1)
        frames = _batch_frames(reader, ["temperature"], -(2**63), 2**63 - 1, 2)
    actual = pd.concat(frames, ignore_index=True)
    assert list(actual.columns) == list(expected.columns)
    assert _normalise(actual) == _normalise(expected)


def test_java_written_aligned_file():
    """A file written by the Java TsFileWriter, with three aligned devices and
    one non-aligned device, reads the same way in both modes."""
    import os

    path = os.path.join(
        os.path.dirname(__file__), "resources", "java_aligned_tree.tsfile"
    )
    for columns, (start, end), batch_size in itertools.product(
        SELECTIONS, RANGES, [1, 3, 1000]
    ):
        with TsFileReader(path) as reader:
            expected = _row_frame(reader, columns, start, end)
            frames = _batch_frames(reader, columns, start, end, batch_size)
        if expected.empty:
            assert all(frame.empty for frame in frames)
            continue
        actual = pd.concat(frames, ignore_index=True)
        assert list(actual.columns) == list(expected.columns)
        assert _normalise(actual) == _normalise(expected)
        assert all(0 < len(frame) <= batch_size for frame in frames)

    with TsFileReader(path) as reader:
        frame = _row_frame(reader, [], -(2**63), 2**63 - 1)
    device = frame[frame["col_1"] == "db1"].sort_values(TIME)
    assert device["temperature"].tolist() == [t * 10 for t in range(10)]
    assert [None if pd.isna(v) else int(v) for v in device["level"]] == [
        None if t % 3 == 0 else t * 100 for t in range(10)
    ]
