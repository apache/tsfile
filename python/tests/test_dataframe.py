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
from datetime import date

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

from tsfile import ColumnSchema, TableSchema, TSDataType, TIME_COLUMN
from tsfile import TsFileTableWriter, ColumnCategory
from tsfile import to_dataframe, dataframe_to_tsfile
from tsfile.exceptions import ColumnNotExistError, OutOfOrderError, TypeMismatchError
from tsfile.tsfile_table_writer import (
    validate_dataframe_for_tsfile,
    infer_object_column_type,
)


def convert_to_nullable_types(df):
    """
    Convert DataFrame columns to nullable types to match returned DataFrame from to_dataframe.
    This handles the fact that returned DataFrames use nullable types (Int64, Float64, etc.)
    to support Null values.
    """
    df = df.copy()
    for col in df.columns:
        dtype = df[col].dtype
        if dtype == "int64":
            df[col] = df[col].astype("Int64")
        elif dtype == "int32":
            df[col] = df[col].astype("Int32")
        elif dtype == "float64":
            df[col] = df[col].astype("Float64")
        elif dtype == "float32":
            df[col] = df[col].astype("Float32")
        elif dtype == "bool":
            df[col] = df[col].astype("boolean")
        elif pd.api.types.is_object_dtype(df[col]):
            non_null = df[col].dropna()
            if len(non_null) and non_null.map(lambda x: isinstance(x, str)).all():
                df[col] = df[col].astype("string")
        elif pd.api.types.is_string_dtype(df[col]):
            # NumPy/pandas str dtype (e.g. Py3.14) vs object: unify for Series.equals
            df[col] = df[col].astype("string")
    return df


def test_infer_object_column_type_bool():
    """infer_object_column_type should infer BOOLEAN for object column containing bool values."""
    s_true = pd.Series([True, False], dtype=object)
    assert infer_object_column_type(s_true) == TSDataType.BOOLEAN
    s_false = pd.Series([False], dtype=object)
    assert infer_object_column_type(s_false) == TSDataType.BOOLEAN


def test_write_dataframe_basic():
    table = TableSchema(
        "test_table",
        [
            ColumnSchema("device", TSDataType.STRING, ColumnCategory.TAG),
            ColumnSchema("value", TSDataType.DOUBLE, ColumnCategory.FIELD),
            ColumnSchema("value2", TSDataType.INT64, ColumnCategory.FIELD),
        ],
    )
    tsfile_path = "test_write_dataframe_basic.tsfile"
    try:
        if os.path.exists(tsfile_path):
            os.remove(tsfile_path)

        with TsFileTableWriter(tsfile_path, table) as writer:
            df = pd.DataFrame(
                {
                    "time": [i for i in range(100)],
                    "device": [f"device{i}" for i in range(100)],
                    "value": [i * 1.5 for i in range(100)],
                    "value2": [i * 10 for i in range(100)],
                }
            )
            writer.write_dataframe(df)

        df_read = to_dataframe(tsfile_path, table_name="test_table")
        df_read = df_read.sort_values(TIME_COLUMN).reset_index(drop=True)
        df_sorted = convert_to_nullable_types(
            df.sort_values("time").reset_index(drop=True)
        )
        df_read = convert_to_nullable_types(df_read)
        assert df_read.shape == (100, 4)
        assert df_read[TIME_COLUMN].equals(df_sorted["time"])
        assert df_read["device"].equals(df_sorted["device"])
        assert df_read["value"].equals(df_sorted["value"])
        assert df_read["value2"].equals(df_sorted["value2"])
    finally:
        if os.path.exists(tsfile_path):
            os.remove(tsfile_path)


def test_write_dataframe_with_index():
    table = TableSchema(
        "test_table",
        [
            ColumnSchema("device", TSDataType.STRING, ColumnCategory.TAG),
            ColumnSchema("value", TSDataType.DOUBLE, ColumnCategory.FIELD),
        ],
    )
    tsfile_path = "test_write_dataframe_index.tsfile"
    try:
        if os.path.exists(tsfile_path):
            os.remove(tsfile_path)

        with TsFileTableWriter(tsfile_path, table) as writer:
            df = pd.DataFrame(
                {
                    "device": [f"device{i}" for i in range(50)],
                    "value": [i * 2.5 for i in range(50)],
                }
            )
            df.index = [i * 10 for i in range(50)]  # Set index as timestamps
            writer.write_dataframe(df)
        df_read = to_dataframe(tsfile_path, table_name="test_table")
        df_read = df_read.sort_values(TIME_COLUMN).reset_index(drop=True)
        df_sorted = df.sort_index()
        df_sorted = convert_to_nullable_types(df_sorted.reset_index(drop=True))
        df_read = convert_to_nullable_types(df_read)
        time_series = pd.Series(df.sort_index().index.values, dtype="Int64")
        assert df_read.shape == (50, 3)
        assert df_read[TIME_COLUMN].equals(time_series)
        assert df_read["device"].equals(df_sorted["device"])
        assert df_read["value"].equals(df_sorted["value"])
    finally:
        if os.path.exists(tsfile_path):
            os.remove(tsfile_path)


def test_write_dataframe_case_insensitive():
    table = TableSchema(
        "test_table",
        [
            ColumnSchema("device", TSDataType.STRING, ColumnCategory.TAG),
            ColumnSchema("value", TSDataType.DOUBLE, ColumnCategory.FIELD),
        ],
    )
    tsfile_path = "test_write_dataframe_case.tsfile"
    try:
        if os.path.exists(tsfile_path):
            os.remove(tsfile_path)

        with TsFileTableWriter(tsfile_path, table) as writer:
            df = pd.DataFrame(
                {
                    "Time": [i for i in range(30)],  # Capital T
                    "Device": [f"device{i}" for i in range(30)],  # Capital D
                    "VALUE": [i * 3.0 for i in range(30)],  # All caps
                }
            )
            writer.write_dataframe(df)

        df_read = to_dataframe(tsfile_path, table_name="test_table")
        df_read = df_read.sort_values(TIME_COLUMN).reset_index(drop=True)
        df_sorted = convert_to_nullable_types(
            df.sort_values("Time").reset_index(drop=True)
        )
        df_read = convert_to_nullable_types(df_read)
        assert df_read.shape == (30, 3)
        assert df_read[TIME_COLUMN].equals(df_sorted["Time"])
        assert df_read["device"].equals(df_sorted["Device"])
        assert df_read["value"].equals(df_sorted["VALUE"])
    finally:
        if os.path.exists(tsfile_path):
            os.remove(tsfile_path)


def test_write_dataframe_column_not_in_schema():
    table = TableSchema(
        "test_table",
        [
            ColumnSchema("device", TSDataType.STRING, ColumnCategory.TAG),
            ColumnSchema("value", TSDataType.DOUBLE, ColumnCategory.FIELD),
        ],
    )
    tsfile_path = "test_write_dataframe_extra_col.tsfile"
    try:
        if os.path.exists(tsfile_path):
            os.remove(tsfile_path)

        with TsFileTableWriter(tsfile_path, table) as writer:
            df = pd.DataFrame(
                {
                    "time": [i for i in range(10)],
                    "device": [f"device{i}" for i in range(10)],
                    "value": [i * 1.0 for i in range(10)],
                    "extra_column": [i for i in range(10)],  # Not in schema
                }
            )
            with pytest.raises(ColumnNotExistError):
                writer.write_dataframe(df)
    finally:
        if os.path.exists(tsfile_path):
            os.remove(tsfile_path)


def test_write_dataframe_type_mismatch():
    table = TableSchema(
        "test_table", [ColumnSchema("value", TSDataType.STRING, ColumnCategory.FIELD)]
    )
    tsfile_path = "test_write_dataframe_type_mismatch.tsfile"
    try:
        if os.path.exists(tsfile_path):
            os.remove(tsfile_path)

        with TsFileTableWriter(tsfile_path, table) as writer:
            df = pd.DataFrame(
                {"time": [i for i in range(10)], "value": [i for i in range(10)]}
            )
            with pytest.raises(TypeMismatchError) as exc_info:
                writer.write_dataframe(df)
    finally:
        if os.path.exists(tsfile_path):
            os.remove(tsfile_path)


def test_write_dataframe_all_datatypes():
    table = TableSchema(
        "test_table",
        [
            ColumnSchema("bool_col", TSDataType.BOOLEAN, ColumnCategory.FIELD),
            ColumnSchema("int32_col", TSDataType.INT32, ColumnCategory.FIELD),
            ColumnSchema("int64_col", TSDataType.INT64, ColumnCategory.FIELD),
            ColumnSchema("float_col", TSDataType.FLOAT, ColumnCategory.FIELD),
            ColumnSchema("double_col", TSDataType.DOUBLE, ColumnCategory.FIELD),
            ColumnSchema("string_col", TSDataType.STRING, ColumnCategory.FIELD),
            ColumnSchema("blob_col", TSDataType.BLOB, ColumnCategory.FIELD),
            ColumnSchema("text_col", TSDataType.TEXT, ColumnCategory.FIELD),
            ColumnSchema("date_col", TSDataType.DATE, ColumnCategory.FIELD),
            ColumnSchema("timestamp_col", TSDataType.TIMESTAMP, ColumnCategory.FIELD),
        ],
    )
    tsfile_path = "test_write_dataframe_all_types.tsfile"
    try:
        if os.path.exists(tsfile_path):
            os.remove(tsfile_path)

        with TsFileTableWriter(tsfile_path, table) as writer:
            df = pd.DataFrame(
                {
                    "time": [i for i in range(50)],
                    "bool_col": [i % 2 == 0 for i in range(50)],
                    "int32_col": pd.Series([i for i in range(50)], dtype="int32"),
                    "int64_col": [i * 10 for i in range(50)],
                    "float_col": pd.Series(
                        [i * 1.5 for i in range(50)], dtype="float32"
                    ),
                    "double_col": [i * 2.5 for i in range(50)],
                    "string_col": [f"str{i}" for i in range(50)],
                    "blob_col": [f"blob{i}".encode("utf-8") for i in range(50)],
                    "text_col": [f"text{i}" for i in range(50)],
                    "date_col": [date(2025, i % 11 + 1, i % 20 + 1) for i in range(50)],
                    "timestamp_col": [i for i in range(50)],
                }
            )
            writer.write_dataframe(df)

        df_read = to_dataframe(tsfile_path, table_name="test_table")
        df_read = df_read.sort_values(TIME_COLUMN).reset_index(drop=True)
        df_sorted = convert_to_nullable_types(
            df.sort_values("time").reset_index(drop=True)
        )
        df_read = convert_to_nullable_types(df_read)
        assert df_read.shape == (50, 11)
        assert df_read["bool_col"].equals(df_sorted["bool_col"])
        assert df_read["int32_col"].equals(df_sorted["int32_col"])
        assert df_read["int64_col"].equals(df_sorted["int64_col"])
        assert np.allclose(
            df_read["float_col"].to_numpy(dtype=np.float32, na_value=np.nan),
            df_sorted["float_col"].to_numpy(dtype=np.float32, na_value=np.nan),
        )
        assert np.allclose(
            df_read["double_col"].to_numpy(dtype=np.float64, na_value=np.nan),
            df_sorted["double_col"].to_numpy(dtype=np.float64, na_value=np.nan),
        )
        assert df_read["string_col"].equals(df_sorted["string_col"])
        assert df_read["blob_col"].equals(df_sorted["blob_col"])
        assert df_read["text_col"].equals(df_sorted["text_col"])
        assert df_read["date_col"].equals(df_sorted["date_col"])
        assert df_read["timestamp_col"].equals(df_sorted["timestamp_col"])
        for i in range(50):
            assert df_read["blob_col"].iloc[i] == df_sorted["blob_col"].iloc[i]
    finally:
        if os.path.exists(tsfile_path):
            os.remove(tsfile_path)


def test_write_dataframe_schema_time_column():
    table = TableSchema(
        "test_table",
        [
            ColumnSchema("time", TSDataType.TIMESTAMP, ColumnCategory.TIME),
            ColumnSchema("device", TSDataType.STRING, ColumnCategory.TAG),
            ColumnSchema("value", TSDataType.DOUBLE, ColumnCategory.FIELD),
        ],
    )
    tsfile_path = "test_write_dataframe_schema_time.tsfile"
    try:
        if os.path.exists(tsfile_path):
            os.remove(tsfile_path)

        with TsFileTableWriter(tsfile_path, table) as writer:
            df = pd.DataFrame(
                {
                    "time": [i * 100 for i in range(50)],
                    "device": [f"device{i}" for i in range(50)],
                    "value": [i * 1.5 for i in range(50)],
                }
            )
            writer.write_dataframe(df)

        df_read = to_dataframe(tsfile_path, table_name="test_table")
        df_read = df_read.sort_values(TIME_COLUMN).reset_index(drop=True)
        df_sorted = convert_to_nullable_types(
            df.sort_values("time").reset_index(drop=True)
        )
        df_read = convert_to_nullable_types(df_read)
        assert df_read.shape == (50, 3)
        assert df_read[TIME_COLUMN].equals(df_sorted[TIME_COLUMN])
        assert df_read["device"].equals(df_sorted["device"])
        assert df_read["value"].equals(df_sorted["value"])
    finally:
        if os.path.exists(tsfile_path):
            os.remove(tsfile_path)


def test_write_dataframe_schema_time_and_dataframe_time():
    table = TableSchema(
        "test_table",
        [
            ColumnSchema("device", TSDataType.STRING, ColumnCategory.TAG),
            ColumnSchema("value", TSDataType.DOUBLE, ColumnCategory.FIELD),
        ],
    )
    tsfile_path = "test_write_dataframe_schema_and_df_time.tsfile"
    try:
        if os.path.exists(tsfile_path):
            os.remove(tsfile_path)

        with TsFileTableWriter(tsfile_path, table) as writer:
            df = pd.DataFrame(
                {
                    "Time": [i for i in range(30)],
                    "device": [f"dev{i}" for i in range(30)],
                    "value": [float(i) for i in range(30)],
                }
            )
            writer.write_dataframe(df)

        df_read = to_dataframe(tsfile_path, table_name="test_table")
        df_read = df_read.sort_values(TIME_COLUMN).reset_index(drop=True)
        df_sorted = convert_to_nullable_types(
            df.sort_values("Time").rename(columns=str.lower).reset_index(drop=True)
        )
        df_read = convert_to_nullable_types(df_read)
        assert df_read.shape == (30, 3)
        assert df_read["time"].equals(df_sorted["time"])
        assert df_read["device"].equals(df_sorted["device"])
        assert df_read["value"].equals(df_sorted["value"])
    finally:
        if os.path.exists(tsfile_path):
            os.remove(tsfile_path)


def test_write_dataframe_empty():
    table = TableSchema(
        "test_table", [ColumnSchema("value", TSDataType.DOUBLE, ColumnCategory.FIELD)]
    )
    tsfile_path = "test_write_dataframe_empty.tsfile"
    try:
        if os.path.exists(tsfile_path):
            os.remove(tsfile_path)

        with TsFileTableWriter(tsfile_path, table) as writer:
            df = pd.DataFrame({"time": [], "value": []})
            with pytest.raises(ValueError):
                writer.write_dataframe(df)

    finally:
        if os.path.exists(tsfile_path):
            os.remove(tsfile_path)


def test_validate_dataframe_none_column_name():
    df = pd.DataFrame([[1, 2]], columns=[None, "value"])
    with pytest.raises(ValueError, match="Column name cannot be None or empty"):
        validate_dataframe_for_tsfile(df)


@pytest.mark.parametrize("prior_flushed", [False, True])
@pytest.mark.parametrize("retry", [False, True])
def test_dataframe_rejects_whole_frame_on_late_duplicate(
    tmp_path, prior_flushed, retry
):
    path = str(tmp_path / "late.tsfile")
    schema = TableSchema(
        "t",
        [
            ColumnSchema("device", TSDataType.STRING, ColumnCategory.TAG),
            ColumnSchema("v", TSDataType.INT64, ColumnCategory.FIELD),
        ],
    )
    prior = pd.DataFrame({"time": [10], "device": ["b"], "v": [0]})
    frame = pd.DataFrame(
        {"device": "a", "time": np.arange(1, 8194), "v": np.arange(1, 8194)}
    )
    if prior_flushed:
        frame.loc[8192, ["device", "time"]] = ["b", 10]
    else:
        frame.loc[8192, "time"] = 8192

    with TsFileTableWriter(
        path, schema, allow_non_decreasing_timestamps=False
    ) as writer:
        writer.write_dataframe(prior)
        if prior_flushed:
            writer.flush()
        with pytest.raises(OutOfOrderError):
            writer.write_dataframe(frame)
        if retry:
            frame.loc[8192, "time"] = 11 if prior_flushed else 8193
            writer.write_dataframe(frame)

    actual = to_dataframe(path, table_name="t")
    expected = pd.concat([prior, frame]) if retry else prior
    keys = ["device", "time", "v"]
    assert sorted(actual[keys].itertuples(index=False, name=None)) == sorted(
        expected[keys].itertuples(index=False, name=None)
    )


@pytest.mark.parametrize("infer", [False, True])
@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("index_name", [None, "tick"])
def test_dataframe_blob_ignores_duplicate_labels(tmp_path, infer, reverse, index_name):
    path = str(tmp_path / "blob.tsfile")
    payload = [bytearray(b"a\\x00"), b"b"]
    if reverse:
        payload.reverse()
    frame = pd.DataFrame(
        {
            "tick": [3, 1, 2, 4, 5],
            "payload": [
                *payload,
                np.datetime64("NaT", "ns"),
                pd.NA,
                np.timedelta64("NaT", "ns"),
            ],
        },
        index=pd.Index([7] * 5, name=index_name),
    )
    original = frame.copy()
    if infer:
        dataframe_to_tsfile(frame, path, table_name="t", time_column="tick")
    else:
        schema = TableSchema(
            "t",
            [
                ColumnSchema("tick", TSDataType.TIMESTAMP, ColumnCategory.TIME),
                ColumnSchema("payload", TSDataType.BLOB, ColumnCategory.FIELD),
            ],
        )
        with TsFileTableWriter(path, schema) as writer:
            writer.write_dataframe(frame)
    actual = to_dataframe(path, table_name="t")
    pd.testing.assert_frame_equal(frame, original)
    assert actual["tick"].tolist() == [1, 2, 3, 4, 5]
    assert actual["payload"].dropna().tolist() == [bytes(v) for v in reversed(payload)]
    assert actual["payload"].isna().tolist() == [False, True, False, True, True]


@pytest.mark.parametrize(
    "kind,value,storage",
    [
        (TSDataType.BLOB, b"abc", object),
        (TSDataType.STRING, "abc", object),
        (TSDataType.TEXT, "abc", object),
        (TSDataType.DATE, date(2025, 1, 2), object),
        (TSDataType.BLOB, b"abc", pd.ArrowDtype(pa.binary())),
        (TSDataType.STRING, "abc", pd.ArrowDtype(pa.large_string())),
        (TSDataType.DATE, date(2025, 1, 2), pd.ArrowDtype(pa.date32())),
    ],
)
def test_dataframe_nullable_field(tmp_path, kind, value, storage):
    path = str(tmp_path / "nullable.tsfile")
    schema = TableSchema("t", [ColumnSchema("v", kind, ColumnCategory.FIELD)])
    missing = np.float32("nan") if storage is object else None
    values = pd.Series([value, missing], dtype=storage)
    with TsFileTableWriter(path, schema) as writer:
        writer.write_dataframe(pd.DataFrame({"time": [1, 2], "v": values}))
    actual = to_dataframe(path, table_name="t")
    assert actual["time"].tolist() == [1, 2]
    assert actual["v"].iloc[0] == value
    assert pd.isna(actual["v"].iloc[1])


@pytest.mark.parametrize("use_index", [False, True])
def test_dataframe_arrow_integer_time(tmp_path, use_index):
    path = str(tmp_path / "arrow_time.tsfile")
    columns = [ColumnSchema("v", TSDataType.INT64, ColumnCategory.FIELD)]
    times = pd.array([1, 2], dtype=pd.ArrowDtype(pa.int32()))
    frame = pd.DataFrame({"v": [3, 4]})
    if use_index:
        frame.index = times
    else:
        columns.insert(
            0, ColumnSchema("tick", TSDataType.TIMESTAMP, ColumnCategory.TIME)
        )
        frame["tick"] = times
    with TsFileTableWriter(path, TableSchema("t", columns)) as writer:
        writer.write_dataframe(frame)
    actual = to_dataframe(path, table_name="t")
    assert actual["time" if use_index else "tick"].tolist() == [1, 2]
    assert actual["v"].tolist() == [3, 4]


def test_dataframe_chunked_arrow_columns(tmp_path):
    path = str(tmp_path / "chunked.tsfile")
    schema = TableSchema(
        "t",
        [
            ColumnSchema("v", TSDataType.BLOB, ColumnCategory.FIELD),
            ColumnSchema("s", TSDataType.STRING, ColumnCategory.FIELD),
        ],
    )
    times = pa.chunked_array([[1], [2, 3]], type=pa.int32())
    values = pa.chunked_array([[b"a", None], [b"b"]], type=pa.binary())
    strings = pd.concat(
        [pd.Series(part, dtype="string[pyarrow]") for part in [["a"], [None, "b"]]]
    )
    frame = pd.DataFrame(
        {"v": pd.arrays.ArrowExtensionArray(values), "s": strings.array},
        index=pd.arrays.ArrowExtensionArray(times),
    )
    with TsFileTableWriter(path, schema) as writer:
        writer.write_dataframe(frame)
    actual = to_dataframe(path, table_name="t")
    assert actual["time"].tolist() == [1, 2, 3]
    assert actual["v"].dropna().tolist() == [b"a", b"b"]
    assert actual["v"].isna().tolist() == [False, True, False]
    assert actual["s"].dropna().tolist() == ["a", "b"]
    assert actual["s"].isna().tolist() == [False, True, False]


@pytest.mark.parametrize("invalid", ["text", 2])
def test_dataframe_blob_validates_before_submission(tmp_path, monkeypatch, invalid):
    path = str(tmp_path / "retry.tsfile")
    schema = TableSchema(
        "t", [ColumnSchema("payload", TSDataType.BLOB, ColumnCategory.FIELD)]
    )
    frame = pd.DataFrame({"time": [1, 2], "payload": [b"a", invalid]})
    batches = []
    with TsFileTableWriter(path, schema) as writer:
        submit = writer.write_arrow_batch

        def record(batch):
            batches.append(batch.num_rows)
            submit(batch)

        monkeypatch.setattr(writer, "write_arrow_batch", record)
        with pytest.raises(TypeMismatchError):
            writer.write_dataframe(frame)
        assert not batches
        frame.at[1, "payload"] = bytearray(b"b")
        writer.write_dataframe(frame)
    assert batches == [2]
    assert to_dataframe(path, table_name="t")["payload"].tolist() == [b"a", b"b"]


def test_dataframe_index_timestamp_and_missing_field(tmp_path):
    path = str(tmp_path / "index.tsfile")
    schema = TableSchema(
        "t",
        [
            ColumnSchema("value", TSDataType.INT64, ColumnCategory.FIELD),
            ColumnSchema("other", TSDataType.DOUBLE, ColumnCategory.FIELD),
        ],
    )
    times = [2**53 + 1, 2**53 + 2]
    frame = pd.DataFrame(
        {"value": np.array([1, 2], dtype=np.int32)}, index=pd.Index(times, dtype=object)
    )
    with TsFileTableWriter(path, schema) as writer:
        writer.write_dataframe(frame)
    actual = to_dataframe(path, table_name="t")
    assert actual["time"].tolist() == times
    assert actual["value"].tolist() == [1, 2]
    assert actual["other"].isna().all()
