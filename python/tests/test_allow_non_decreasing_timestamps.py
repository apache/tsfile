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

import os
import shutil
import tempfile

import pytest

from tsfile import (
    TIME_COLUMN,
    ColumnCategory,
    ColumnSchema,
    Field,
    RowRecord,
    TableSchema,
    TSDataType,
    Tablet,
    TimeseriesSchema,
    TsFileReader,
    TsFileTableWriter,
    TsFileWriter,
    to_dataframe,
)
from tsfile.exceptions import OutOfOrderError

TABLE_NAME = "dup_table"


def _table_schema():
    return TableSchema(
        TABLE_NAME,
        [
            ColumnSchema("device", TSDataType.STRING, ColumnCategory.TAG),
            ColumnSchema("value", TSDataType.INT64, ColumnCategory.FIELD),
        ],
    )


def _build_tablet(times):
    tablet = Tablet(
        ["device", "value"], [TSDataType.STRING, TSDataType.INT64], len(times)
    )
    tablet.set_table_name(TABLE_NAME)
    for i, timestamp in enumerate(times):
        tablet.add_timestamp(i, timestamp)
        tablet.add_value_by_name("device", i, "d0")
        tablet.add_value_by_name("value", i, i)
    return tablet


def _new_tmpdir():
    return tempfile.mkdtemp(prefix="tsfile_allow_non_decreasing_")


def test_table_writer_duplicates_allowed():
    tmpdir = _new_tmpdir()
    path = os.path.join(tmpdir, "dup.tsfile")
    try:
        with TsFileTableWriter(
            path, _table_schema(), allow_non_decreasing_timestamps=True
        ) as writer:
            writer.write_table(_build_tablet([10, 11, 11, 12]))
        df = to_dataframe(path, table_name=TABLE_NAME)
        assert df.shape[0] == 4
        assert list(df[TIME_COLUMN]) == [10, 11, 11, 12]
        with TsFileReader(path) as reader:
            assert (
                reader.get_tsfile_properties()["allowNonDecreasingTimestamps"]
                == b"true"
            )
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)


def test_policy_property_absent_when_flag_off():
    tmpdir = _new_tmpdir()
    path = os.path.join(tmpdir, "strict.tsfile")
    try:
        with TsFileTableWriter(
            path, _table_schema(), allow_non_decreasing_timestamps=False
        ) as writer:
            writer.write_table(_build_tablet([10, 11, 12]))
        with TsFileReader(path) as reader:
            assert "allowNonDecreasingTimestamps" not in reader.get_tsfile_properties()
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)


def test_table_writer_duplicates_rejected_by_default():
    _assert_write_rejected(allow_non_decreasing_timestamps=False, times=[10, 11, 11])


def test_table_writer_strictly_decreasing_rejected():
    _assert_write_rejected(allow_non_decreasing_timestamps=True, times=[10, 11, 10])


def _assert_write_rejected(allow_non_decreasing_timestamps, times):
    tmpdir = _new_tmpdir()
    path = os.path.join(tmpdir, "dup.tsfile")
    try:
        writer = TsFileTableWriter(
            path,
            _table_schema(),
            allow_non_decreasing_timestamps=allow_non_decreasing_timestamps,
        )
        try:
            with pytest.raises(OutOfOrderError):
                writer.write_table(_build_tablet(times))
        finally:
            # A rejected time column leaves the C++ writer unrecoverable, so
            # close() raises DataInconsistencyError instead of releasing the
            # file; ignore it here. The handle stays open on Windows, so the
            # rmtree below cleans up best-effort.
            try:
                writer.close()
            except Exception:
                pass
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)


# ---------------------------------------------------------------------------
# Tree model (non-aligned device) write paths.  C++ used to accept any
# timestamp order here; like the table writer, these paths now reject
# violations with OutOfOrderError and leave the writer usable.
# ---------------------------------------------------------------------------


def _open_tree_writer(tmpdir, allow_non_decreasing_timestamps):
    path = os.path.join(tmpdir, "tree_order.tsfile")
    writer = TsFileWriter(
        path, allow_non_decreasing_timestamps=allow_non_decreasing_timestamps
    )
    return writer, path


def _row_record(device, timestamp, value):
    return RowRecord(device, timestamp, [Field("v0", value, TSDataType.INT64)])


def test_tree_writer_rejects_equal_and_decreasing_by_default():
    tmpdir = _new_tmpdir()
    device = "root.tree_strict"
    writer, _ = _open_tree_writer(tmpdir, False)
    try:
        writer.register_timeseries(device, TimeseriesSchema("v0", TSDataType.INT64))
        writer.write_row_record(_row_record(device, 10, 1))
        with pytest.raises(OutOfOrderError):
            writer.write_row_record(_row_record(device, 10, 2))
        with pytest.raises(OutOfOrderError):
            writer.write_row_record(_row_record(device, 9, 3))
        # Rejected rows were not partially written, so the writer still works.
        writer.write_row_record(_row_record(device, 11, 4))
        writer.close()
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)


def test_tree_writer_non_decreasing_allows_equal_rejects_decreasing():
    tmpdir = _new_tmpdir()
    device = "root.tree_non_decreasing"
    writer, _ = _open_tree_writer(tmpdir, True)
    try:
        writer.register_timeseries(device, TimeseriesSchema("v0", TSDataType.INT64))
        writer.write_row_record(_row_record(device, 10, 1))
        writer.write_row_record(_row_record(device, 10, 2))
        writer.write_row_record(_row_record(device, 11, 3))
        with pytest.raises(OutOfOrderError):
            writer.write_row_record(_row_record(device, 9, 4))
        writer.close()
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)


def _build_tree_tablet(device, times):
    tablet = Tablet(["v0"], [TSDataType.INT64], len(times))
    tablet.set_table_name(device)
    for i, timestamp in enumerate(times):
        tablet.add_timestamp(i, timestamp)
        tablet.add_value_by_index(0, i, i)
    return tablet


def test_tree_writer_tablet_order_checked_by_default():
    tmpdir = _new_tmpdir()
    device = "root.tree_tablet_strict"
    writer, _ = _open_tree_writer(tmpdir, False)
    try:
        writer.register_timeseries(device, TimeseriesSchema("v0", TSDataType.INT64))
        with pytest.raises(OutOfOrderError):
            writer.write_tablet(_build_tree_tablet(device, [10, 11, 11]))
        with pytest.raises(OutOfOrderError):
            writer.write_tablet(_build_tree_tablet(device, [10, 12, 11]))
        # The rejected tablets wrote nothing, so this batch starts cleanly.
        writer.write_tablet(_build_tree_tablet(device, [10, 11, 12]))
        with pytest.raises(OutOfOrderError):
            writer.write_tablet(_build_tree_tablet(device, [11, 12, 13]))
        writer.write_tablet(_build_tree_tablet(device, [13, 14, 15]))
        writer.close()
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)


def test_tree_writer_tablet_non_decreasing_allows_duplicates():
    tmpdir = _new_tmpdir()
    device = "root.tree_tablet_non_decreasing"
    writer, _ = _open_tree_writer(tmpdir, True)
    try:
        writer.register_timeseries(device, TimeseriesSchema("v0", TSDataType.INT64))
        writer.write_tablet(_build_tree_tablet(device, [10, 11, 11, 12]))
        writer.write_tablet(_build_tree_tablet(device, [12, 13, 13, 14]))
        with pytest.raises(OutOfOrderError):
            writer.write_tablet(_build_tree_tablet(device, [13, 14, 15, 16]))
        writer.close()
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)
