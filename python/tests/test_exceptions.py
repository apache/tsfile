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

import pytest

from tsfile import (
    ColumnCategory,
    ColumnSchema,
    Field,
    RowRecord,
    TableSchema,
    Tablet,
    TimeseriesSchema,
    TSDataType,
    TsFileReader,
    TsFileTableWriter,
    TsFileWriter,
)
from tsfile.exceptions import (
    AlreadyExistsError,
    ErrorCode,
    FileMapError,
    FileOpenError,
    InvalidArgumentError,
    InvalidPathError,
    LibraryError,
    TsFileCorruptedError,
    get_exception,
)


def test_get_exception_preserves_known_and_unknown_codes():
    corrupted = get_exception(ErrorCode.TSFILE_CORRUPTED)
    assert isinstance(corrupted, TsFileCorruptedError)
    assert corrupted.code == ErrorCode.TSFILE_CORRUPTED
    assert corrupted.message == "TsFile is corrupted"

    unknown = get_exception(999, "opening reader")
    assert type(unknown) is LibraryError
    assert unknown.code == 999
    assert unknown.message == "opening reader: Unknown library error"

    retired_codes = {
        *range(9, 20),
        23,
        25,
        39,
        41,
        42,
        46,
        47,
    }
    assert retired_codes.isdisjoint(error.value for error in ErrorCode)
    for code in retired_codes:
        retired = get_exception(code)
        assert type(retired) is LibraryError
        assert retired.code == code
        assert retired.message == "Unknown library error"

    invalid_path = get_exception(37)
    assert isinstance(invalid_path, InvalidPathError)
    assert invalid_path.code == ErrorCode.INVALID_PATH

    map_error = get_exception(ErrorCode.FILE_MAP_ERROR)
    assert isinstance(map_error, FileMapError)
    assert map_error.code == ErrorCode.FILE_MAP_ERROR


def test_invalid_tree_path_propagates_native_error(tmp_path):
    path = tmp_path / "invalid-path.tsfile"
    with TsFileWriter(str(path)) as writer:
        writer.register_timeseries(
            "root.device", TimeseriesSchema("value", TSDataType.INT64)
        )

    with TsFileReader(str(path)) as reader:
        with pytest.raises(InvalidPathError) as exc_info:
            reader.query_timeseries("root.device", ["a*%"], 0, 2)

    assert exc_info.value.code == ErrorCode.INVALID_PATH


def test_writer_constructor_propagates_native_error(tmp_path, capsys):
    path = tmp_path / "already-exists.tsfile"
    path.touch()

    with pytest.raises(AlreadyExistsError) as exc_info:
        TsFileWriter(str(path))

    assert exc_info.value.code == ErrorCode.ALREADY_EXIST
    assert exc_info.value.message == "Resource already exists"
    assert capsys.readouterr().out == ""


def test_reader_constructor_propagates_native_errors(tmp_path):
    missing = tmp_path / "missing.tsfile"
    with pytest.raises(FileOpenError) as exc_info:
        TsFileReader(str(missing))
    assert exc_info.value.code == ErrorCode.FILE_OPEN_ERROR

    corrupted = tmp_path / "corrupted.tsfile"
    corrupted.touch()
    with pytest.raises(TsFileCorruptedError) as exc_info:
        TsFileReader(str(corrupted))
    assert exc_info.value.code == ErrorCode.TSFILE_CORRUPTED


def test_duplicate_tablet_columns_do_not_silently_drop_rows(tmp_path):
    path = tmp_path / "duplicate-columns.tsfile"
    with TsFileWriter(str(path)) as writer:
        writer.register_timeseries(
            "root.device", TimeseriesSchema("value", TSDataType.INT64)
        )
        tablet = Tablet(
            ["value", "VALUE"],
            [TSDataType.INT64, TSDataType.INT64],
            max_row_num=1,
        )
        tablet.set_table_name("root.device")
        tablet.add_timestamp(0, 1)
        tablet.add_value_by_index(0, 0, 10)
        tablet.add_value_by_index(1, 0, 20)

        with pytest.raises(InvalidArgumentError) as exc_info:
            writer.write_tablet(tablet)

        assert exc_info.value.code == ErrorCode.INVALID_ARGUMENT
        assert "unique" in exc_info.value.message


@pytest.mark.parametrize(
    "rows, expected_row",
    [
        ([(None, 10), (5, 20), (6, 30)], 0),
        ([(5, 10), (None, 20), (7, 30)], 1),
        ([(5, 10), (6, 20), (None, 30)], 2),
        ([(None, 0)], 0),
        ([(5, 10), (None, None), (None, 30)], 2),
    ],
)
def test_tree_tablet_rejects_rows_with_values_without_timestamp(
    tmp_path, rows, expected_row
):
    path = tmp_path / "missing-ts-values-tree.tsfile"
    with TsFileWriter(str(path)) as writer:
        writer.register_timeseries("root.d", TimeseriesSchema("s", TSDataType.INT64))
        tablet = Tablet(["s"], [TSDataType.INT64], len(rows))
        tablet.set_table_name("root.d")
        for row_idx, (ts, value) in enumerate(rows):
            if ts is not None:
                tablet.add_timestamp(row_idx, ts)
            if value is not None:
                tablet.add_value_by_index(0, row_idx, value)

        with pytest.raises(InvalidArgumentError) as exc_info:
            writer.write_tablet(tablet)

        assert exc_info.value.code == ErrorCode.INVALID_ARGUMENT
        assert f"row {expected_row} has values but no timestamp" in (
            exc_info.value.message
        )

        valid = Tablet(["s"], [TSDataType.INT64], 2)
        valid.set_table_name("root.d")
        valid.add_timestamp(0, 100)
        valid.add_value_by_index(0, 0, 42)
        writer.write_tablet(valid)

    with TsFileReader(str(path)) as reader:
        with reader.query_timeseries("root.d", ["s"], -(2**63), 2**63 - 1) as result:
            written = []
            while result.next():
                written.append(
                    (result.get_value_by_index(1), result.get_value_by_index(2))
                )
    assert written == [(100, 42)]


@pytest.mark.parametrize(
    "rows, missing_row, next_ts_row",
    [
        ([(None, None), (5, 20)], 0, 1),
        ([(5, 10), (None, None), (7, 30)], 1, 2),
        ([(None, None), (5, 20), (None, 30)], 0, 1),
    ],
)
def test_tree_tablet_rejects_timestamp_gap_before_later_row(
    tmp_path, rows, missing_row, next_ts_row
):
    path = tmp_path / "missing-ts-gap-tree.tsfile"
    with TsFileWriter(str(path)) as writer:
        writer.register_timeseries("root.d", TimeseriesSchema("s", TSDataType.INT64))
        tablet = Tablet(["s"], [TSDataType.INT64], len(rows))
        tablet.set_table_name("root.d")
        for row_idx, (ts, value) in enumerate(rows):
            if ts is not None:
                tablet.add_timestamp(row_idx, ts)
            if value is not None:
                tablet.add_value_by_index(0, row_idx, value)

        with pytest.raises(InvalidArgumentError) as exc_info:
            writer.write_tablet(tablet)

        assert exc_info.value.code == ErrorCode.INVALID_ARGUMENT
        assert f"row {missing_row}" in exc_info.value.message
        assert f"row {next_ts_row}" in exc_info.value.message


def test_tablet_reports_earliest_missing_timestamp_row_across_columns(tmp_path):
    path = tmp_path / "missing-ts-multi-col.tsfile"
    with TsFileWriter(str(path)) as writer:
        writer.register_timeseries("root.d", TimeseriesSchema("s0", TSDataType.INT64))
        writer.register_timeseries("root.d", TimeseriesSchema("s1", TSDataType.BOOLEAN))
        tablet = Tablet(["s0", "s1"], [TSDataType.INT64, TSDataType.BOOLEAN], 3)
        tablet.set_table_name("root.d")
        tablet.add_value_by_index(0, 2, 99)
        tablet.add_value_by_index(1, 0, False)

        with pytest.raises(InvalidArgumentError) as exc_info:
            writer.write_tablet(tablet)

        assert exc_info.value.code == ErrorCode.INVALID_ARGUMENT
        assert "row 0 has values but no timestamp" in exc_info.value.message


@pytest.mark.parametrize(
    "rows, expected_row",
    [
        ([(None, "d1", 10), (5, "d1", 20)], 0),
        ([(5, "d1", 10), (6, "d1", 20), (None, "d1", 30)], 2),
        ([(5, "d1", 10), (None, "d2", None)], 1),
        ([(None, None, None), (5, "d1", 20)], 0),
    ],
)
def test_table_tablet_rejects_missing_timestamps(tmp_path, rows, expected_row):
    path = tmp_path / "missing-ts-table.tsfile"
    schema = TableSchema(
        "metrics",
        [
            ColumnSchema("device", TSDataType.STRING, ColumnCategory.TAG),
            ColumnSchema("s", TSDataType.INT64, ColumnCategory.FIELD),
        ],
    )
    with TsFileTableWriter(str(path), schema) as writer:
        tablet = Tablet(
            ["device", "s"], [TSDataType.STRING, TSDataType.INT64], len(rows)
        )
        for row_idx, (ts, tag, value) in enumerate(rows):
            if ts is not None:
                tablet.add_timestamp(row_idx, ts)
            if tag is not None:
                tablet.add_value_by_name("device", row_idx, tag)
            if value is not None:
                tablet.add_value_by_name("s", row_idx, value)

        with pytest.raises(InvalidArgumentError) as exc_info:
            writer.write_table(tablet)

        assert exc_info.value.code == ErrorCode.INVALID_ARGUMENT
        assert f"row {expected_row}" in exc_info.value.message

        valid = Tablet(["device", "s"], [TSDataType.STRING, TSDataType.INT64], 4)
        valid.add_timestamp(0, 0)
        valid.add_value_by_name("device", 0, "d1")
        valid.add_value_by_name("s", 0, 10)
        valid.add_timestamp(1, 5)
        valid.add_value_by_name("device", 1, "d1")
        writer.write_table(valid)

    with TsFileReader(str(path)) as reader:
        with reader.query_table(
            "metrics", ["device", "s"], -(2**63), 2**63 - 1
        ) as result:
            written = []
            while result.next():
                written.append(
                    (
                        result.get_value_by_index(1),
                        result.get_value_by_index(2),
                        (
                            None
                            if result.is_null_by_index(3)
                            else result.get_value_by_index(3)
                        ),
                    )
                )
    assert written == [(0, "d1", 10), (5, "d1", None)]


def test_tablet_allows_empty_tablets_and_trailing_empty_rows(tmp_path):
    tree_path = tmp_path / "trailing-empty-tree.tsfile"
    with TsFileWriter(str(tree_path)) as writer:
        writer.register_timeseries("root.d", TimeseriesSchema("s", TSDataType.INT64))
        empty = Tablet(["s"], [TSDataType.INT64], 3)
        empty.set_table_name("root.d")
        writer.write_tablet(empty)

        tablet = Tablet(["s"], [TSDataType.INT64], 5)
        tablet.set_table_name("root.d")
        tablet.add_timestamp(0, 0)
        tablet.add_value_by_index(0, 0, 10)
        tablet.add_timestamp(1, 1)
        tablet.add_timestamp(2, 5)
        tablet.add_value_by_index(0, 2, 20)
        writer.write_tablet(tablet)

    with TsFileReader(str(tree_path)) as reader:
        with reader.query_timeseries("root.d", ["s"], -(2**63), 2**63 - 1) as result:
            written = []
            while result.next():
                written.append(
                    (result.get_value_by_index(1), result.get_value_by_index(2))
                )
    assert written == [(0, 10), (5, 20)]

    table_path = tmp_path / "trailing-empty-table.tsfile"
    schema = TableSchema(
        "metrics",
        [
            ColumnSchema("device", TSDataType.STRING, ColumnCategory.TAG),
            ColumnSchema("s", TSDataType.INT64, ColumnCategory.FIELD),
        ],
    )
    with TsFileTableWriter(str(table_path), schema) as writer:
        writer.write_table(
            Tablet(["device", "s"], [TSDataType.STRING, TSDataType.INT64], 3)
        )
        tablet = Tablet(["device", "s"], [TSDataType.STRING, TSDataType.INT64], 4)
        tablet.add_timestamp(0, 1)
        tablet.add_timestamp(1, 2)
        tablet.add_value_by_name("device", 1, "d1")
        tablet.add_value_by_name("s", 1, 99)
        writer.write_table(tablet)

    with TsFileReader(str(table_path)) as reader:
        with reader.query_table(
            "metrics", ["device", "s"], -(2**63), 2**63 - 1
        ) as result:
            written = []
            while result.next():
                written.append(
                    (
                        result.get_value_by_index(1),
                        (
                            None
                            if result.is_null_by_index(2)
                            else result.get_value_by_index(2)
                        ),
                        (
                            None
                            if result.is_null_by_index(3)
                            else result.get_value_by_index(3)
                        ),
                    )
                )
    assert sorted(written, key=lambda item: item[0]) == [
        (1, None, None),
        (2, "d1", 99),
    ]


def test_tablet_rejects_mismatched_row_buffer_lengths(tmp_path):
    path = tmp_path / "mismatched-lengths.tsfile"
    with TsFileWriter(str(path)) as writer:
        writer.register_timeseries("root.d", TimeseriesSchema("s", TSDataType.INT64))
        for bad_timestamps in ([1], [1, 2, 3]):
            bad_ts = Tablet(["s"], [TSDataType.INT64], 2)
            bad_ts.set_table_name("root.d")
            bad_ts.set_timestamp_list(bad_timestamps)
            with pytest.raises(InvalidArgumentError) as exc_info:
                writer.write_tablet(bad_ts)
            assert exc_info.value.code == ErrorCode.INVALID_ARGUMENT
            assert "timestamp list length" in exc_info.value.message

        for bad_values in ([10], [10, 20, 30]):
            bad_col = Tablet(["s"], [TSDataType.INT64], 2)
            bad_col.set_table_name("root.d")
            bad_col.add_timestamp(0, 1)
            bad_col.data_list[0] = bad_values
            with pytest.raises(InvalidArgumentError) as exc_info:
                writer.write_tablet(bad_col)
            assert exc_info.value.code == ErrorCode.INVALID_ARGUMENT
            assert "column value list lengths" in exc_info.value.message


def test_row_record_still_writes_after_error_handling_changes(tmp_path):
    path = tmp_path / "row-record.tsfile"
    with TsFileWriter(str(path)) as writer:
        writer.register_timeseries(
            "root.device", TimeseriesSchema("value", TSDataType.INT64)
        )
        writer.write_row_record(
            RowRecord("root.device", 1, [Field("value", 10, TSDataType.INT64)])
        )

    with TsFileReader(str(path)) as reader:
        with reader.query_timeseries("root.device", ["value"], 0, 2) as result:
            assert result.next()
            assert result.get_value_by_index(2) == 10
