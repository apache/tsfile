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

"""Nullable INT64 values must survive the conversion to pandas exactly.

Integers above 2**53 are not representable as float64, so a column holding
integers and nulls must never be inferred as float64 on the way to Int64.
"""

import pandas as pd
import pytest

from tsfile import TsFileReader, TSDataType, dataframe_to_tsfile, to_dataframe

INT64_MAX = 2**63 - 1
INT64_MIN = -(2**63)
BEYOND = 2**53 + 1

VALUE_SETS = {
    "issue": [BEYOND, None, 43],
    "negative": [-BEYOND, None, -(2**53) - 3, None, -5],
    "boundaries": [INT64_MAX, None, INT64_MIN, None, INT64_MAX - 1, INT64_MIN + 1],
    "mixed": [None, BEYOND, 7, -BEYOND, None, INT64_MAX, INT64_MIN, 2**53, -(2**53)],
    "leading_and_trailing_nulls": [None, None, BEYOND, BEYOND + 2, None],
}


@pytest.fixture(params=sorted(VALUE_SETS))
def int64_file(request, tmp_path):
    values = VALUE_SETS[request.param]
    count = len(values)
    path = str(tmp_path / "int64.tsfile")
    df = pd.DataFrame(
        {
            "time": range(1, count + 1),
            "v": pd.array(values, dtype="Int64"),
            "keep": range(10, 10 + count),
        }
    )
    dataframe_to_tsfile(df, path, table_name="t")
    return path, values


def _py(series):
    return [None if pd.isna(value) else int(value) for value in series]


def test_issue_reproduction(tmp_path):
    # Reproduction from the issue.
    path = str(tmp_path / "int64.tsfile")
    df = pd.DataFrame(
        {
            "time": [1, 2, 3],
            "v": pd.array([2**53 + 1, pd.NA, 43], dtype="Int64"),
            "keep": [10, 20, 30],
        }
    )
    dataframe_to_tsfile(df, path, table_name="t")
    with TsFileReader(path) as reader:
        with reader.query_table("t", ["v", "keep"]) as rs:
            assert rs.next()
            assert rs.get_value_by_name("v") == 9007199254740993
        with reader.query_table("t", ["v", "keep"], batch_size=4096) as rs:
            assert rs.read_arrow_record_batch().column(1).to_pylist() == [
                9007199254740993,
                None,
                43,
            ]
    assert _py(to_dataframe(path, "t")["v"]) == [9007199254740993, None, 43]
    for size in (1, 2):
        frames = to_dataframe(path, "t", max_row_num=size, as_iterator=True)
        assert [v for frame in frames for v in _py(frame["v"])] == [
            9007199254740993,
            None,
            43,
        ]


def test_scalar_reader_is_exact(int64_file):
    path, values = int64_file
    seen = []
    with TsFileReader(path) as reader:
        with reader.query_table("t", ["v", "keep"]) as rs:
            while rs.next():
                seen.append(rs.get_value_by_name("v"))
    assert seen == values


def test_arrow_path_is_exact(int64_file):
    path, values = int64_file
    seen = []
    with TsFileReader(path) as reader:
        with reader.query_table("t", ["v", "keep"], batch_size=4096) as rs:
            while (batch := rs.read_arrow_record_batch()) is not None:
                seen.extend(batch.to_pydict()["v"])
    assert seen == values


def test_eager_dataframe_is_exact(int64_file):
    path, values = int64_file
    df = to_dataframe(path, "t")
    assert str(df["v"].dtype) == "Int64"
    assert _py(df["v"]) == values
    assert df["keep"].tolist() == list(range(10, 10 + len(values)))


@pytest.mark.parametrize("frame_size", [1, 2, 3, 4, 100])
def test_iterator_dataframe_is_exact(int64_file, frame_size):
    path, values = int64_file
    frames = list(to_dataframe(path, "t", max_row_num=frame_size, as_iterator=True))
    assert all(str(frame["v"].dtype) == "Int64" for frame in frames)
    assert [v for frame in frames for v in _py(frame["v"])] == values


@pytest.mark.parametrize("frame_size", [1, 2, 3])
def test_direct_read_data_frame_is_exact(int64_file, frame_size):
    path, values = int64_file
    seen = []
    with TsFileReader(path) as reader:
        with reader.query_table("t", ["v"], batch_size=frame_size) as rs:
            while (frame := rs.read_data_frame()) is not None:
                assert str(frame["v"].dtype) == "Int64"
                seen.extend(_py(frame["v"]))
    assert seen == values


@pytest.mark.parametrize("frame_size", [1, 2, 3])
def test_row_mode_read_data_frame_is_exact(int64_file, frame_size):
    path, values = int64_file
    seen = []
    with TsFileReader(path) as reader:
        with reader.query_table("t", ["v"]) as rs:
            while (frame := rs.read_data_frame(frame_size)) is not None:
                assert str(frame["v"].dtype) == "Int64"
                seen.extend(_py(frame["v"]))
    assert seen == values


def test_frame_without_nulls_is_exact(tmp_path):
    values = [BEYOND, -BEYOND, INT64_MAX, INT64_MIN]
    path = str(tmp_path / "no_nulls.tsfile")
    df = pd.DataFrame({"time": range(len(values)), "v": values})
    dataframe_to_tsfile(df, path, table_name="t")
    assert _py(to_dataframe(path, "t")["v"]) == values


def test_all_null_frame_stays_nullable_int64(tmp_path):
    path = str(tmp_path / "all_null.tsfile")
    df = pd.DataFrame(
        {
            "time": [1, 2, 3],
            "v": pd.array([BEYOND, pd.NA, pd.NA], dtype="Int64"),
        }
    )
    dataframe_to_tsfile(df, path, table_name="t")
    frames = list(to_dataframe(path, "t", max_row_num=1, as_iterator=True))
    assert [str(frame["v"].dtype) for frame in frames] == ["Int64"] * 3
    assert [v for frame in frames for v in _py(frame["v"])] == [BEYOND, None, None]


def test_nullable_int32_keeps_values_and_dtype(tmp_path):
    values = [2**31 - 1, None, -(2**31), 5]
    path = str(tmp_path / "int32.tsfile")
    df = pd.DataFrame(
        {"time": range(len(values)), "v": pd.array(values, dtype="Int32")}
    )
    dataframe_to_tsfile(df, path, table_name="t")
    frame = to_dataframe(path, "t")
    assert str(frame["v"].dtype) == "Int32"
    assert _py(frame["v"]) == values


def _column_types(path, table_name):
    with TsFileReader(path) as reader:
        schema = reader.get_table_schema(table_name)
    return {
        column.get_column_name(): column.get_data_type()
        for column in schema.get_columns()
    }


def _frames_by_walrus_loop(path, batch_size):
    frames = []
    with TsFileReader(path) as reader:
        with reader.query_table("t", ["v", "keep"], batch_size=batch_size) as rs:
            while (frame := rs.read_data_frame()) is not None:
                frames.append(frame)
    return pd.concat(frames, ignore_index=True)


@pytest.mark.parametrize(
    "source", ["to_dataframe", "walrus_loop_batch_1", "walrus_loop_batch_4"]
)
def test_dataframe_round_trips_through_dataframe_to_tsfile(
    int64_file, tmp_path, source
):
    path, values = int64_file
    if source == "to_dataframe":
        df = to_dataframe(path, "t")
    else:
        df = _frames_by_walrus_loop(path, int(source.rsplit("_", 1)[1]))
    assert str(df["v"].dtype) == "Int64"

    copy = str(tmp_path / "copy.tsfile")
    dataframe_to_tsfile(df, copy, table_name="t")

    # The copy keeps the column types of the original file: INT64 stays INT64
    # and is not inferred as STRING (pd.ArrowDtype) or DOUBLE (float64).
    original_types = _column_types(path, "t")
    copied_types = _column_types(copy, "t")
    assert original_types["v"] == TSDataType.INT64
    assert copied_types == original_types

    back = to_dataframe(copy, "t")
    assert str(back["v"].dtype) == "Int64"
    assert _py(back["v"]) == values
    assert back["time"].tolist() == list(range(1, len(values) + 1))
    assert back["keep"].tolist() == list(range(10, 10 + len(values)))
    pd.testing.assert_frame_equal(back, to_dataframe(path, "t"))
