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

The projection of such a query must be the same for every frame, for both the
eager and the iterator path, and for every kind of time column in the table.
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
