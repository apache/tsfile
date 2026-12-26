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

"""to_dataframe queries that request TAG columns but no FIELD column.

The requested columns are passed to the native query as they are. Every frame
must have the same columns and every row must be returned, for both the eager
and the iterator path, and for every kind of time column in the table.
"""

import pandas as pd
import pytest

from tsfile import dataframe_to_tsfile, to_dataframe

ROW_COUNT = 7

# name of the time column in the file -> (dataframe column, expected time name)
# The index is used as timestamp when the dataframe has no time column.
TIME_VARIANTS = {
    "index": (None, "time"),
    "explicit_time": ("time", "time"),
    "custom_time": ("ts", "ts"),
}


@pytest.fixture(params=sorted(TIME_VARIANTS))
def table(request, tmp_path):
    time_column, expected_time_name = TIME_VARIANTS[request.param]
    data = {
        "device": ["a"] * ROW_COUNT,
        "region": ["r"] * ROW_COUNT,
        "v": range(ROW_COUNT),
    }
    kwargs = {}
    if time_column is not None:
        data = {time_column: range(ROW_COUNT), **data}
        if time_column != "time":
            kwargs["time_column"] = time_column
    path = str(tmp_path / "tags.tsfile")
    dataframe_to_tsfile(
        pd.DataFrame(data), path, "t", tag_column=["device", "region"], **kwargs
    )
    return path, expected_time_name


def _frame_columns(path, columns, **kwargs):
    frames = list(to_dataframe(path, "t", columns, as_iterator=True, **kwargs))
    return [list(frame.columns) for frame in frames], frames


def test_issue_reproduction_tag_only_iterator(tmp_path):
    # Reproduction from the issue.
    path = str(tmp_path / "tags.tsfile")
    df = pd.DataFrame({"device": ["a"] * 6, "v": range(6)})
    dataframe_to_tsfile(df, path, "t", tag_column=["device"])
    frames = to_dataframe(path, "t", ["device"], max_row_num=2, as_iterator=True)
    assert [list(frame.columns) for frame in frames] == [["time", "device"]] * 3


@pytest.mark.parametrize("frame_size", [1, 2, 3, ROW_COUNT, 100])
@pytest.mark.parametrize(
    "request_columns", [["device"], ["region"], ["device", "region"]]
)
def test_tag_only_iterator_every_frame_has_same_columns(
    table, frame_size, request_columns
):
    path, time_name = table
    columns, frames = _frame_columns(path, request_columns, max_row_num=frame_size)
    expected = [time_name] + request_columns
    assert columns == [expected] * len(frames)
    assert len(frames) == -(-ROW_COUNT // frame_size)
    combined = pd.concat(frames, ignore_index=True)
    assert combined[time_name].tolist() == list(range(ROW_COUNT))
    assert (
        combined[request_columns[0]].tolist()
        == [{"device": "a", "region": "r"}[request_columns[0]]] * ROW_COUNT
    )


@pytest.mark.parametrize("frame_size", [1, 2, 4])
@pytest.mark.parametrize(
    "request_columns", [["device", "v"], ["v", "device"], ["region", "device", "v"]]
)
def test_tag_plus_field_iterator_every_frame_has_same_columns(
    table, frame_size, request_columns
):
    path, time_name = table
    columns, frames = _frame_columns(path, request_columns, max_row_num=frame_size)
    assert columns == [[time_name] + request_columns] * len(frames)
    assert sum(len(frame) for frame in frames) == ROW_COUNT


def test_tag_only_eager(table):
    path, time_name = table
    df = to_dataframe(path, "t", ["device"])
    assert list(df.columns) == [time_name, "device"]
    assert df[time_name].tolist() == list(range(ROW_COUNT))
    limited = to_dataframe(path, "t", ["device"], max_row_num=3)
    assert list(limited.columns) == [time_name, "device"]
    assert len(limited) == 3


def test_tag_only_eager_spanning_several_native_frames(tmp_path):
    # The eager path concatenates the frames read from the result set; it only
    # sees more than one frame when the table exceeds the default frame size.
    row_count = 2500
    path = str(tmp_path / "many.tsfile")
    df = pd.DataFrame({"device": ["a"] * row_count, "v": range(row_count)})
    dataframe_to_tsfile(df, path, "t", tag_column=["device"])
    result = to_dataframe(path, "t", ["device"])
    assert list(result.columns) == ["time", "device"]
    assert result["time"].tolist() == list(range(row_count))
    frames = list(to_dataframe(path, "t", ["device"], as_iterator=True))
    assert len(frames) > 1
    assert [list(frame.columns) for frame in frames] == [["time", "device"]] * len(
        frames
    )


def test_tag_only_with_custom_time_column_requested_explicitly(tmp_path):
    path = str(tmp_path / "custom.tsfile")
    df = pd.DataFrame({"ts": range(6), "device": ["a"] * 6, "v": range(6)})
    dataframe_to_tsfile(df, path, "t", tag_column=["device"], time_column="ts")
    # An explicitly requested time column is returned next to the implicit one.
    columns, frames = _frame_columns(path, ["ts", "device"], max_row_num=2)
    assert columns == [["time", "ts", "device"]] * 3
    assert pd.concat(frames)["ts"].tolist() == list(range(6))


@pytest.mark.parametrize("time_column", ["time", "ts"])
@pytest.mark.parametrize("frame_size", [1, 2, 3, 100])
def test_tag_only_spanning_devices_keeps_projection(tmp_path, time_column, frame_size):
    # Frames split at device boundaries, so the projection must not depend on
    # which frame is read.
    path = str(tmp_path / "devices.tsfile")
    data = {
        time_column: range(7),
        "device": ["a"] * 4 + ["b"] * 3,
        "v": range(7),
    }
    kwargs = {} if time_column == "time" else {"time_column": time_column}
    dataframe_to_tsfile(pd.DataFrame(data), path, "t", tag_column=["device"], **kwargs)
    frames = list(
        to_dataframe(path, "t", ["device"], max_row_num=frame_size, as_iterator=True)
    )
    assert [list(frame.columns) for frame in frames] == [[time_column, "device"]] * len(
        frames
    )
    combined = pd.concat(frames, ignore_index=True)
    assert combined[time_column].tolist() == list(range(7))
    assert combined["device"].tolist() == ["a"] * 4 + ["b"] * 3
    eager = to_dataframe(path, "t", ["device"])
    assert list(eager.columns) == [time_column, "device"]
    assert eager["device"].tolist() == ["a"] * 4 + ["b"] * 3


@pytest.fixture
def time_field_table(tmp_path):
    # A custom TIME column "ts" plus a FIELD that is also called "time".
    path = str(tmp_path / "time_field.tsfile")
    df = pd.DataFrame(
        {"ts": [10, 11, 12], "device": ["a"] * 3, "time": [100, 101, 102]}
    )
    dataframe_to_tsfile(df, path, "t", time_column="ts", tag_column=["device"])
    return path


@pytest.mark.parametrize("as_iterator", [False, True])
def test_tag_only_time_range_ignores_field_named_time(time_field_table, as_iterator):
    # The unrequested FIELD must not stand in for the timestamp.
    result = to_dataframe(
        time_field_table,
        "t",
        ["device"],
        start_time=11,
        end_time=11,
        as_iterator=as_iterator,
    )
    if as_iterator:
        result = pd.concat(result, ignore_index=True)
    assert list(result.columns) == ["ts", "device"]
    assert result["ts"].tolist() == [11]
    assert result["device"].tolist() == ["a"]


@pytest.mark.parametrize("as_iterator", [False, True])
def test_tag_only_with_time_column_ignores_field_named_time(
    time_field_table, as_iterator
):
    result = to_dataframe(
        time_field_table, "t", ["ts", "device"], as_iterator=as_iterator
    )
    if as_iterator:
        result = pd.concat(result, ignore_index=True)
    # The implicit time column, then the requested columns.
    assert list(result.columns) == ["time", "ts", "device"]
    assert result.iloc[:, 0].tolist() == [10, 11, 12]
    assert result.iloc[:, 1].tolist() == [10, 11, 12]
    assert result.iloc[:, 2].tolist() == ["a"] * 3


def test_tag_only_returns_rows_where_every_field_is_null(tmp_path):
    path = str(tmp_path / "nulls.tsfile")
    df = pd.DataFrame(
        {
            "device": ["a"] * 4,
            "region": ["r"] * 4,
            "v": pd.array([None, 1, None, None], dtype="Int64"),
        }
    )
    dataframe_to_tsfile(df, path, "t", tag_column=["device", "region"])
    result = to_dataframe(path, "t", ["region", "device"])
    assert list(result.columns) == ["time", "region", "device"]
    assert result["time"].tolist() == [0, 1, 2, 3]


@pytest.mark.parametrize("stream", [False, True])
@pytest.mark.parametrize("columns", [["ts", "device", "ts"], ["ts", "v", "ts"]])
def test_to_dataframe_repeated_time_column(tmp_path, columns, stream):
    path = str(tmp_path / "repeated_time.tsfile")
    df = pd.DataFrame({"ts": [10, 11, 12], "device": ["a"] * 3, "v": [100, 101, 102]})
    dataframe_to_tsfile(df, path, "t", time_column="ts", tag_column=["device"])

    out = to_dataframe(
        path, "t", columns, start_time=11, end_time=11, as_iterator=stream
    )
    if stream:
        out = pd.concat(out, ignore_index=True)

    second = "a" if columns[1] == "device" else 101
    assert list(out.columns) == ["time"] + columns
    assert out.iloc[0].tolist() == [11, 11, second, 11]
