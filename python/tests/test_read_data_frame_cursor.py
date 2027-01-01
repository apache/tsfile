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

"""Calling convention of ResultSetPy.read_data_frame.

read_data_frame follows read_arrow_batch: each call returns the next frame and
None at EOF, so a result set is drained with

    while (df := rs.read_data_frame()) is not None:
        ...

With batch_size > 0 a call consumes exactly one native batch. Row-mode result
sets (batch_size <= 0 and tree queries) return up to max_row_num rows per call.
"""

import io
from datetime import date

import pandas as pd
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
    dataframe_to_tsfile,
    to_dataframe,
    tsfile_reader,
)
from tsfile.exceptions import FileReadError
from tsfile.tag_filter import ComparisonTagFilter

COLUMNS = ["device", "i32", "i64", "f32", "f64", "flag", "text", "day", "ts"]
TYPES = [
    TSDataType.STRING,
    TSDataType.INT32,
    TSDataType.INT64,
    TSDataType.FLOAT,
    TSDataType.DOUBLE,
    TSDataType.BOOLEAN,
    TSDataType.STRING,
    TSDataType.DATE,
    TSDataType.TIMESTAMP,
]
BIG = 2**53 + 1


def _write_table(path, rows_per_device):
    """Write one table; each device gets its own row count and some nulls."""
    schema = TableSchema(
        "t",
        [ColumnSchema("device", TSDataType.STRING, ColumnCategory.TAG)]
        + [
            ColumnSchema(name, data_type, ColumnCategory.FIELD)
            for name, data_type in zip(COLUMNS[1:], TYPES[1:])
        ],
    )
    total = sum(rows_per_device.values())
    with TsFileTableWriter(path, schema) as writer:
        tablet = Tablet(COLUMNS, TYPES, total)
        row = 0
        for device, count in rows_per_device.items():
            for i in range(count):
                tablet.add_timestamp(row, i)
                tablet.add_value_by_name("device", row, device)
                # Every third row leaves the fields null.
                if i % 3 != 2:
                    tablet.add_value_by_name("i32", row, i)
                    tablet.add_value_by_name("i64", row, BIG + i)
                    tablet.add_value_by_name("f32", row, i * 0.5)
                    tablet.add_value_by_name("f64", row, i * 1.25)
                    tablet.add_value_by_name("flag", row, i % 2 == 0)
                    tablet.add_value_by_name("text", row, f"{device}-{i}")
                    tablet.add_value_by_name("day", row, date(2025, 1, i % 28 + 1))
                    tablet.add_value_by_name("ts", row, BIG + i)
                row += 1
        writer.write_table(tablet)


@pytest.fixture
def table_file(tmp_path):
    path = str(tmp_path / "frames.tsfile")
    # 7 and 5 rows: batches of 3 end short at the device boundary.
    _write_table(path, {"d1": 7, "d2": 5})
    return path


def _drain(rs, *args):
    frames = []
    while (frame := rs.read_data_frame(*args)) is not None:
        frames.append(frame)
        # Every frame holds at least one row; an empty one would loop forever.
        assert len(frame) > 0
        assert len(frames) <= 1000
    return frames


def _concat(frames):
    return pd.concat(frames, ignore_index=True)


def _keys(frame):
    return list(zip(frame["device"], frame["time"]))


def test_walrus_loop_returns_every_row_once_then_none(table_file):
    with TsFileReader(table_file) as reader:
        with reader.query_table("t", COLUMNS, batch_size=3) as rs:
            frames = _drain(rs)
            assert rs.read_data_frame() is None
            assert rs.read_data_frame() is None

    result = _concat(frames)
    keys = _keys(result)
    assert len(keys) == 12
    assert len(set(keys)) == 12
    expected = to_dataframe(table_file, "t", COLUMNS)
    pd.testing.assert_frame_equal(result, expected)


def test_each_call_consumes_one_native_batch(table_file):
    with TsFileReader(table_file) as reader:
        with reader.query_table("t", COLUMNS, batch_size=3) as rs:
            native = []
            while (batch := rs.read_arrow_record_batch()) is not None:
                native.append(batch.num_rows)
        with reader.query_table("t", COLUMNS, batch_size=3) as rs:
            frames = _drain(rs)

    assert [len(frame) for frame in frames] == native
    # A short batch before the last one is a device boundary and still a
    # frame of its own.
    assert any(rows < 3 for rows in native[:-1])
    assert sum(native) == 12


def test_batch_and_row_mode_frames_match(table_file):
    with TsFileReader(table_file) as reader:
        with reader.query_table("t", COLUMNS, batch_size=3) as rs:
            batch_mode = _concat(_drain(rs))
        with reader.query_table("t", COLUMNS) as rs:
            row_mode = _concat(_drain(rs, 4))

    pd.testing.assert_frame_equal(batch_mode, row_mode)


def test_frame_dtypes_keep_integers_exact(table_file):
    with TsFileReader(table_file) as reader:
        with reader.query_table("t", COLUMNS, batch_size=1024) as rs:
            frame = _concat(_drain(rs))

    assert dict(frame.dtypes.astype(str)) == {
        "time": "Int64",
        "device": "object",
        "i32": "Int32",
        "i64": "Int64",
        "f32": "Float32",
        "f64": "Float64",
        "flag": "boolean",
        "text": "object",
        "day": "object",
        "ts": "Int64",
    }
    first = frame.iloc[0]
    assert first["i64"] == BIG
    assert first["ts"] == BIG
    assert first["day"] == date(2025, 1, 1)
    null_row = frame.iloc[2]
    assert null_row[COLUMNS[1:]].isna().all()
    assert null_row["device"] == "d1"


def test_row_mode_frames_respect_max_row_num(table_file):
    with TsFileReader(table_file) as reader:
        with reader.query_table("t", ["device", "i64"]) as rs:
            frames = _drain(rs, 5)
            assert rs.read_data_frame(5) is None

    assert [len(frame) for frame in frames] == [5, 5, 2]
    keys = _keys(_concat(frames))
    assert len(set(keys)) == 12


def test_next_iterates_rows_independently(table_file):
    # next() is the row cursor of a row-mode result set; read_data_frame does
    # not depend on it, and a frame never starts from the row next() is on.
    with TsFileReader(table_file) as reader:
        with reader.query_table("t", ["device", "i64"]) as rs:
            keys = []
            while rs.next():
                keys.append((rs.get_value_by_name("device"), rs.get_value_by_index(1)))
            assert rs.read_data_frame() is None
        with reader.query_table("t", ["device", "i64"]) as rs:
            assert rs.next()
            frame = rs.read_data_frame(2)
            # The row next() positioned on is not part of the frame.
            assert _keys(frame) == [("d1", 1), ("d1", 2)]
    assert len(keys) == 12
    assert len(set(keys)) == 12


@pytest.fixture
def uncached_sources():
    from tsfile import get_tsfile_config, set_tsfile_config

    original = get_tsfile_config()["read_cache_enabled_"]
    set_tsfile_config({"read_cache_enabled_": False})
    try:
        yield
    finally:
        set_tsfile_config({"read_cache_enabled_": original})


class _FailingBytesIO(io.BytesIO):
    read_calls = 0
    fail_at = None

    def read(self, size=-1):
        self.read_calls += 1
        if self.fail_at is not None and self.read_calls >= self.fail_at:
            raise OSError("injected read failure")
        return super().read(size)


@pytest.mark.parametrize("batch_size", [0, 4])
def test_retry_after_read_error_does_not_return_a_row(
    tmp_path, uncached_sources, batch_size
):
    # Maintainer's repro: a FileReadError inside read_data_frame used to leave
    # the cursor marked as pending, so a retry with read_data_frame(1) returned
    # a spurious all-null row.
    path = str(tmp_path / "failing.tsfile")
    _write_table(path, {f"d{i}": 40 for i in range(6)})
    with open(path, "rb") as f:
        data = f.read()
    # Row mode reads 50 rows per frame; batch mode reads one native batch.
    frame_args = (50,) if batch_size == 0 else ()
    retry_args = (1,) if batch_size == 0 else ()

    baseline = _FailingBytesIO(data)
    with TsFileReader(baseline) as reader:
        open_reads = baseline.read_calls
        with reader.query_table("t", ["i64"], batch_size=batch_size) as rs:
            assert len(_concat(_drain(rs, *frame_args))) == 240
    total_reads = baseline.read_calls

    failed_mid_stream = 0
    for fail_at in range(open_reads + 1, total_reads + 1):
        source = _FailingBytesIO(data)
        with TsFileReader(source) as reader:
            source.fail_at = fail_at
            try:
                rs = reader.query_table("t", ["i64"], batch_size=batch_size)
            except FileReadError:
                continue
            with rs:
                rows = 0
                with pytest.raises(FileReadError):
                    while (frame := rs.read_data_frame(*frame_args)) is not None:
                        assert len(frame) > 0
                        rows += len(frame)
                if rows:
                    failed_mid_stream += 1
                # The source recovers, but the failed result set must neither
                # resume nor produce a row.
                source.fail_at = None
                with pytest.raises(FileReadError):
                    rs.read_data_frame(*retry_args)
                with pytest.raises(FileReadError):
                    rs.read_data_frame(*retry_args)
    assert failed_mid_stream > 0


def test_max_row_num_is_rejected_for_batch_queries(table_file):
    # The query's batch_size sets the frame size of a batch query.
    with TsFileReader(table_file) as reader:
        with reader.query_table("t", ["i64"], batch_size=3) as rs:
            with pytest.raises(ValueError):
                rs.read_data_frame(2)
            assert len(rs.read_data_frame()) == 3
        with reader.query_table("t", ["i64"]) as rs:
            with pytest.raises(ValueError):
                rs.read_data_frame(0)


@pytest.fixture
def batch_trace(monkeypatch):
    # A correct final row count alone cannot detect a larger native allocation
    # or unnecessary conversions before applying an eager limit.
    capacities, converted = [], []
    convert = tsfile_reader._record_batch_to_dataframe

    class Reader(tsfile_reader.TsFileReaderPy):
        def query_table(self, *args, **kwargs):
            capacities.append(kwargs["batch_size"])
            return super().query_table(*args, **kwargs)

    def record(batch, *args):
        converted.append(len(batch))
        return convert(batch, *args)

    monkeypatch.setattr("tsfile.utils.TsFileReaderPy", Reader)
    monkeypatch.setattr(tsfile_reader, "_record_batch_to_dataframe", record)
    return capacities, converted


def test_grouped_eager_preserves_positions_and_types(tmp_path, batch_trace):
    path = str(tmp_path / "batches.tsfile")
    _write_table(path, {"a": 10000})
    columns = ["ts", "i64", "day", "flag", "i64"]
    capacities, converted = batch_trace
    full = to_dataframe(path, "t", columns)
    assert capacities == [1024]
    assert converted == [8192, 1808]
    assert full.iloc[8191, 2] == BIG + 8191
    assert pd.isna(full.iloc[8192, 2])
    assert full.iloc[8193, 2] == BIG + 8193

    converted.clear()
    limited = to_dataframe(path, "t", columns, max_row_num=8193)
    assert converted == [1024] * 9
    pd.testing.assert_frame_equal(limited, full.iloc[:8193], check_exact=True)

    converted.clear()
    frames = list(to_dataframe(path, "t", columns, as_iterator=True))
    assert converted == [1024] * 9 + [784]
    pd.testing.assert_frame_equal(_concat(frames), full, check_exact=True)


@pytest.mark.parametrize("kind", [TSDataType.STRING, TSDataType.TEXT, TSDataType.BLOB])
def test_selected_variable_field_is_not_grouped(tmp_path, batch_trace, kind):
    path = str(tmp_path / "variable.tsfile")
    schema = TableSchema(
        "t",
        [
            ColumnSchema("device", TSDataType.STRING, ColumnCategory.TAG),
            ColumnSchema("payload", kind, ColumnCategory.FIELD),
        ],
    )
    value = b"a\x00b" if kind == TSDataType.BLOB else "text"
    with TsFileTableWriter(path, schema) as writer:
        tablet = Tablet(["device", "payload"], [TSDataType.STRING, kind], 1025)
        for i in range(1025):
            tablet.add_timestamp(i, i)
            tablet.add_value_by_name("device", i, "a")
            tablet.add_value_by_name("payload", i, value)
        writer.write_table(tablet)
    full = to_dataframe(path, "t", ["payload"])
    assert batch_trace == ([1024], [1024, 1])
    assert full["payload"].tolist() == [value] * 1025


def test_arrow_batches_survive_advancing_and_closing_reader(table_file):
    # Grouping requires earlier buffers to survive reads across device boundaries.
    batches = []
    with TsFileReader(table_file) as reader:
        with reader.query_table("t", ["device", "i64"], batch_size=3) as rs:
            while (batch := rs.read_arrow_record_batch()) is not None:
                batches.append(batch)
    rows = [
        row
        for batch in batches
        for row in zip(*(column.to_pylist() for column in batch.columns))
    ]
    assert rows == [
        (i, device, BIG + i if i % 3 != 2 else None)
        for device, count in [("d1", 7), ("d2", 5)]
        for i in range(count)
    ]


def test_group_short_device_batches_in_order(tmp_path, batch_trace):
    path = str(tmp_path / "devices.tsfile")
    counts = [7, 5, 3, 9, 2, 8, 4, 6, 11]
    _write_table(path, {f"d{i}": n for i, n in enumerate(counts)})
    full = to_dataframe(path, "t", ["i64"])
    assert batch_trace == ([1024], [44, 11])
    expected = [i for count in counts for i in range(count)]
    assert full["time"].tolist() == expected
    pd.testing.assert_series_equal(
        full["i64"],
        pd.Series(
            [BIG + i if i % 3 != 2 else None for i in expected],
            dtype="Int64",
            name="i64",
        ),
        check_exact=True,
    )


@pytest.mark.parametrize(
    "columns, bounds, lengths",
    [
        (["device"], {}, [1024, 1]),
        (["device", "x"], {}, [1024, 1]),
        (None, {}, [1024, 1]),
        (["x"], {"start_time": 0}, [1024, 1]),
        (["x"], {"end_time": 1024}, [1024, 1]),
        (["x"], {"start_time": 0, "end_time": 0}, [1]),
        (["x"] * 30, {}, [1025]),
        (["x"] * 31, {}, [1024, 1]),
    ],
)
def test_eager_table_capacity(tmp_path, batch_trace, columns, bounds, lengths):
    path = str(tmp_path / "capacity.tsfile")
    df = pd.DataFrame({"device": ["a"] * 1025, "x": range(BIG, BIG + 1025)})
    dataframe_to_tsfile(df, path, "t", tag_column=["device"])
    full = to_dataframe(path, "t", columns, **bounds)
    assert batch_trace == ([1024], lengths)
    requested = columns or ["device", "x"]
    assert list(full.columns) == ["time", *requested]
    assert full["time"].tolist() == list(range(sum(lengths)))
    assert full.iloc[-1].tolist() == [len(full) - 1] + [
        df[name].iloc[len(full) - 1] for name in requested
    ]


def test_single_row_still_uses_default_native_capacity(tmp_path, batch_trace):
    path = str(tmp_path / "one.tsfile")
    df = pd.DataFrame(
        {"device": ["a" * 4096], **{f"c{i}": [BIG + i] for i in range(30)}}
    )
    dataframe_to_tsfile(df, path, "t", tag_column=["device"])
    columns = list(df.columns[1:])
    assert to_dataframe(path, "t", columns).iloc[0].tolist() == [0, *df.iloc[0, 1:]]
    assert to_dataframe(path, "t", ["device"]).iloc[0, 1] == "a" * 4096
    assert batch_trace == ([1024, 1024], [1, 1])


def test_grouped_conversion_failure_closes_result(tmp_path, monkeypatch):
    path = str(tmp_path / "failure.tsfile")
    _write_table(path, {"d": 8193})
    results = []
    convert = tsfile_reader._record_batch_to_dataframe

    class Reader(tsfile_reader.TsFileReaderPy):
        def query_table(self, *args, **kwargs):
            result = super().query_table(*args, **kwargs)
            results.append(result)
            return result

    def fail_on_tail(batch, *args):
        if len(batch) == 1:
            raise ValueError("conversion failed")
        return convert(batch, *args)

    monkeypatch.setattr("tsfile.utils.TsFileReaderPy", Reader)
    monkeypatch.setattr(tsfile_reader, "_record_batch_to_dataframe", fail_on_tail)
    with pytest.raises(ValueError, match="conversion failed"):
        to_dataframe(path, "t", ["i64"])
    assert len(results) == 1
    assert not results[0].get_result_set_valid()


def test_to_dataframe_max_row_num_caps(table_file):
    full = to_dataframe(table_file, "t", ["i64"])
    assert len(full) == 12

    eager = to_dataframe(table_file, "t", ["i64"], max_row_num=5)
    pd.testing.assert_frame_equal(eager, full.iloc[:5])

    frames = list(
        to_dataframe(table_file, "t", ["i64"], max_row_num=4, as_iterator=True)
    )
    assert frames
    assert all(0 < len(frame) <= 4 for frame in frames)
    pd.testing.assert_frame_equal(_concat(frames), full)

    assert to_dataframe(table_file, "t", ["i64"], max_row_num=0).empty
    assert (
        list(to_dataframe(table_file, "t", ["i64"], max_row_num=0, as_iterator=True))
        == []
    )


def test_to_dataframe_tag_only_query_spans_frames(table_file):
    # Native batches split at device boundaries; every frame of a TAG-only
    # query must get the same projection.
    frame = to_dataframe(table_file, "t", ["device"])
    assert list(frame.columns) == ["time", "device"]
    assert len(frame) == 12
    frames = list(
        to_dataframe(table_file, "t", ["device"], max_row_num=4, as_iterator=True)
    )
    assert all(list(f.columns) == ["time", "device"] for f in frames)
    pd.testing.assert_frame_equal(_concat(frames), frame)


@pytest.fixture
def tree_file(tmp_path):
    path = str(tmp_path / "tree.tsfile")
    writer = TsFileWriter(path)
    try:
        for device, count in (("root.d1", 4), ("root.d2", 3)):
            writer.register_timeseries(device, TimeseriesSchema("s", TSDataType.INT64))
            for i in range(count):
                writer.write_row_record(
                    RowRecord(device, i, [Field("s", BIG + i, TSDataType.INT64)])
                )
    finally:
        writer.close()
    return path


def test_tree_query_reads_frames_until_none(tree_file):
    with TsFileReader(tree_file) as reader:
        with reader.query_table_on_tree(["s"]) as rs:
            frames = _drain(rs, 3)
            assert rs.read_data_frame(3) is None

    assert [len(frame) for frame in frames] == [3, 3, 1]
    values = _concat(frames)["s"].tolist()
    assert sorted(values) == sorted(
        [BIG + i for i in range(4)] + [BIG + i for i in range(3)]
    )


def test_tree_to_dataframe(tree_file):
    full = to_dataframe(tree_file)
    assert len(full) == 7
    assert sorted(full["s"].tolist()) == sorted(
        [BIG + i for i in range(4)] + [BIG + i for i in range(3)]
    )
    frames = list(to_dataframe(tree_file, max_row_num=3, as_iterator=True))
    assert all(0 < len(frame) <= 3 for frame in frames)
    pd.testing.assert_frame_equal(_concat(frames), full)
    assert len(to_dataframe(tree_file, max_row_num=5)) == 5


def test_tag_filtered_batch_query_uses_one_batch_per_frame(table_file):
    # A field-only projection with a TAG filter is served by a prepared query.
    tag_filter = ComparisonTagFilter("device", "d1", ComparisonTagFilter.EQ)
    with TsFileReader(table_file) as reader:
        with reader.query_table(
            "t", ["i64", "ts"], batch_size=3, tag_filter=tag_filter
        ) as rs:
            native = []
            while (batch := rs.read_arrow_record_batch()) is not None:
                native.append(batch.num_rows)
        assert reader.prepared_query_cache_size() > 0
        with reader.query_table(
            "t", ["i64", "ts"], batch_size=3, tag_filter=tag_filter
        ) as rs:
            frames = _drain(rs)
            assert rs.read_data_frame() is None
        with reader.query_table("t", ["device", "i64", "ts"], batch_size=3) as rs:
            everything = _concat(_drain(rs))

    assert [len(frame) for frame in frames] == native
    expected = everything[everything["device"] == "d1"][["time", "i64", "ts"]]
    pd.testing.assert_frame_equal(_concat(frames), expected.reset_index(drop=True))


def test_prepared_queries_read_frames_until_none(table_file):
    tag_filter = ComparisonTagFilter("device", "d1", ComparisonTagFilter.EQ)
    with TsFileReader(table_file) as reader:
        prepared = reader.prepare_table_series("t", "i64", tag_filter)
        with reader.query_prepared(prepared, block_rows=3) as rs:
            assert [len(frame) for frame in _drain(rs)] == [3, 3, 1]
            assert rs.read_data_frame() is None
        with reader.query_prepared(prepared) as rs:
            assert len(_concat(_drain(rs))) == 7
        with reader.query_prepared_multi([prepared], block_rows=4) as rs:
            assert [len(frame) for frame in _drain(rs)] == [4, 3]


def test_to_dataframe_accepts_a_large_frame_cap(table_file):
    # The per-frame cap of an iterator does not size the native batch.
    frames = list(
        to_dataframe(table_file, "t", ["i64"], max_row_num=2**31, as_iterator=True)
    )
    pd.testing.assert_frame_equal(
        _concat(frames), to_dataframe(table_file, "t", ["i64"])
    )
    assert len(to_dataframe(table_file, "t", ["i64"], max_row_num=2**40)) == 12


@pytest.fixture
def time_field_table(tmp_path):
    # A table whose TIME column is "ts" can also have a FIELD named "time".
    # read_data_frame names the implicit timestamp "time", so its frames have
    # two columns with that name.
    path = str(tmp_path / "time_field.tsfile")
    df = pd.DataFrame(
        {"ts": [10, 11, 12], "device": ["a"] * 3, "time": [100, 101, 102]}
    )
    dataframe_to_tsfile(df, path, "t", time_column="ts", tag_column=["device"])
    return path


@pytest.mark.parametrize("batch_size", [0, 2, 1024])
def test_read_data_frame_keeps_both_columns_named_time(time_field_table, batch_size):
    with TsFileReader(time_field_table) as reader:
        with reader.query_table("t", ["device", "time"], batch_size=batch_size) as rs:
            frames = []
            while (frame := rs.read_data_frame()) is not None:
                frames.append(frame)
    result = pd.concat(frames, ignore_index=True)
    assert list(result.columns) == ["time", "device", "time"]
    assert result.iloc[:, 0].tolist() == [10, 11, 12]
    assert result.iloc[:, 1].tolist() == ["a"] * 3
    assert result.iloc[:, 2].tolist() == [100, 101, 102]


@pytest.mark.parametrize("as_iterator", [False, True])
@pytest.mark.parametrize("columns", [None, ["device", "time"]])
def test_to_dataframe_keeps_field_named_time_next_to_custom_time_column(
    time_field_table, columns, as_iterator
):
    result = to_dataframe(time_field_table, "t", columns, as_iterator=as_iterator)
    if as_iterator:
        result = pd.concat(result, ignore_index=True)
    assert list(result.columns) == ["ts", "device", "time"]
    assert result["ts"].tolist() == [10, 11, 12]
    assert result["time"].tolist() == [100, 101, 102]
