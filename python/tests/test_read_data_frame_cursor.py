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

"""Cursor semantics of ResultSetPy.read_data_frame.

Every row must be returned exactly once, whether or not the caller advanced
the result set with next() before reading a frame.
"""

import pandas as pd
import pytest

from tsfile import TsFileReader, dataframe_to_tsfile


@pytest.fixture
def make_tsfile(tmp_path):
    def _make(row_count):
        path = str(tmp_path / f"cursor_{row_count}.tsfile")
        dataframe_to_tsfile(
            pd.DataFrame({"time": range(row_count), "v": range(row_count)}),
            path,
            "t",
        )
        return path

    return _make


def _times(frame):
    return frame["time"].tolist()


def test_consecutive_direct_reads_do_not_repeat_rows(make_tsfile):
    # Reproduction from the issue: two direct calls on a fresh result set.
    path = make_tsfile(6)
    with TsFileReader(path) as reader:
        with reader.query_table("t", ["v"]) as rs:
            assert _times(rs.read_data_frame(3)) == [0, 1, 2]
            assert _times(rs.read_data_frame(3)) == [3, 4, 5]


def test_next_before_each_read_consumes_each_row_once(make_tsfile):
    # Second calling pattern from the issue.
    path = make_tsfile(6)
    frames = []
    with TsFileReader(path) as reader:
        with reader.query_table("t", ["v"]) as rs:
            while rs.next():
                frames.append(_times(rs.read_data_frame(3)))
    assert frames == [[0, 1, 2], [3, 4, 5]]


@pytest.mark.parametrize(
    "row_count, frame_size",
    [
        (5, 1),  # frame size 1
        (6, 3),  # exact multiple
        (6, 6),  # a single frame holds everything
        (7, 3),  # partial tail
        (3, 10),  # frame larger than the data
        (1, 1),
    ],
)
def test_direct_reads_cover_every_row_once(make_tsfile, row_count, frame_size):
    path = make_tsfile(row_count)
    expected = list(range(row_count))
    with TsFileReader(path) as reader:
        with reader.query_table("t", ["v"]) as rs:
            seen = []
            # Bounded loop: a cursor bug that never reaches an empty frame
            # must fail the test rather than hang it.
            for _ in range(row_count + 2):
                frame = rs.read_data_frame(frame_size)
                if frame.empty:
                    break
                assert len(frame) <= frame_size
                seen.extend(_times(frame))
            assert seen == expected


@pytest.mark.parametrize(
    "row_count, frame_size",
    [(5, 1), (6, 3), (6, 6), (7, 3), (3, 10), (1, 1)],
)
def test_next_driven_reads_cover_every_row_once(make_tsfile, row_count, frame_size):
    path = make_tsfile(row_count)
    expected = list(range(row_count))
    seen = []
    with TsFileReader(path) as reader:
        with reader.query_table("t", ["v"]) as rs:
            while rs.next():
                frame = rs.read_data_frame(frame_size)
                assert 0 < len(frame) <= frame_size
                seen.extend(_times(frame))
    assert seen == expected


def test_partial_tail_frame_then_empty(make_tsfile):
    path = make_tsfile(7)
    with TsFileReader(path) as reader:
        with reader.query_table("t", ["v"]) as rs:
            assert _times(rs.read_data_frame(3)) == [0, 1, 2]
            assert _times(rs.read_data_frame(3)) == [3, 4, 5]
            assert _times(rs.read_data_frame(3)) == [6]
            assert rs.read_data_frame(3).empty


def test_repeated_reads_at_eof_return_empty_frames(make_tsfile):
    path = make_tsfile(6)
    with TsFileReader(path) as reader:
        with reader.query_table("t", ["v"]) as rs:
            assert _times(rs.read_data_frame(3)) == [0, 1, 2]
            assert _times(rs.read_data_frame(3)) == [3, 4, 5]
            for _ in range(3):
                frame = rs.read_data_frame(3)
                assert frame.empty
                assert list(frame.columns) == ["time", "v"]
            assert rs.next() is False
            assert rs.read_data_frame(3).empty


def test_read_after_next_reached_eof_is_empty(make_tsfile):
    path = make_tsfile(3)
    with TsFileReader(path) as reader:
        with reader.query_table("t", ["v"]) as rs:
            while rs.next():
                pass
            # The last row was only positioned by next(), never read; once the
            # result set is exhausted there is no current row to return.
            assert rs.read_data_frame(3).empty


def test_next_positions_row_included_in_following_read(make_tsfile):
    path = make_tsfile(7)
    with TsFileReader(path) as reader:
        with reader.query_table("t", ["v"]) as rs:
            assert rs.next()
            assert _times(rs.read_data_frame(2)) == [0, 1]
            assert _times(rs.read_data_frame(2)) == [2, 3]
            # next() moves to row 4; the following read starts at that row.
            assert rs.next()
            assert _times(rs.read_data_frame(2)) == [4, 5]
            assert rs.next()
            assert _times(rs.read_data_frame(2)) == [6]
            assert rs.next() is False


def test_direct_read_then_next_then_read(make_tsfile):
    path = make_tsfile(7)
    with TsFileReader(path) as reader:
        with reader.query_table("t", ["v"]) as rs:
            assert _times(rs.read_data_frame(2)) == [0, 1]
            # next() positions row 2, which the next frame must start with.
            assert rs.next()
            assert _times(rs.read_data_frame(2)) == [2, 3]
            assert _times(rs.read_data_frame(2)) == [4, 5]
            assert _times(rs.read_data_frame(2)) == [6]
            assert rs.read_data_frame(2).empty


def test_next_then_value_accessor_then_read_keeps_current_row(make_tsfile):
    path = make_tsfile(4)
    with TsFileReader(path) as reader:
        with reader.query_table("t", ["v"]) as rs:
            assert rs.next()
            assert rs.get_value_by_name("v") == 0
            assert _times(rs.read_data_frame(2)) == [0, 1]
            assert _times(rs.read_data_frame(2)) == [2, 3]
