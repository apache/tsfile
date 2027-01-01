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
from datetime import date, datetime

import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc

from tsfile import TableSchema, Tablet, TableNotExistError, ColumnCategory
from tsfile import TsFileWriter, ColumnSchema
from tsfile.constants import TSDataType
from tsfile.date_utils import parse_date_to_int
from tsfile.tsfile_writer import _valid_blob_values
from tsfile.exceptions import TypeMismatchError, ColumnNotExistError

_ARROW_TYPES = {
    TSDataType.BOOLEAN: pa.bool_(),
    TSDataType.INT32: pa.int32(),
    TSDataType.INT64: pa.int64(),
    TSDataType.FLOAT: pa.float32(),
    TSDataType.DOUBLE: pa.float64(),
    TSDataType.TEXT: pa.string(),
    TSDataType.STRING: pa.string(),
    TSDataType.BLOB: pa.binary(),
    TSDataType.DATE: pa.date32(),
    TSDataType.TIMESTAMP: pa.timestamp("ns"),
}


_OBJECT_KINDS = {
    TSDataType.TEXT: ("string",),
    TSDataType.STRING: ("string",),
    TSDataType.BLOB: ("bytes",),
    TSDataType.DATE: ("date", "datetime"),
}


def _column_array(values, dtype):
    target = _ARROW_TYPES[dtype]
    if isinstance(values.dtype, pd.CategoricalDtype):
        # Preserve categorical ordering through sorting, then validate actual values.
        values = values.astype(object)
    if isinstance(values.dtype, pd.ArrowDtype):
        # Older pandas may ignore the requested type when exporting Arrow data.
        source = values.dtype.pyarrow_dtype
        if (
            source == target
            or (source == pa.large_string() and target == pa.string())
            or (pa.types.is_integer(source) and target == pa.int64())
        ):
            data = pa.array(values.array)
            if source != target:
                data = data.cast(target, safe=True)
            return data

    mask = None
    expected = _OBJECT_KINDS.get(dtype)
    needs_check = (
        expected and pd.api.types.infer_dtype(values, skipna=True) not in expected
    )
    # Inference skips pandas nulls that Arrow may treat as values (e.g. float32 NaN).
    if needs_check or (expected and values.dtype == object):
        mask = values.isna().to_numpy(copy=False)
    if needs_check:
        if mask.all():
            return pa.nulls(len(values), type=target)
        if dtype == TSDataType.BLOB and values.dtype == object:
            valid = _valid_blob_values(values.to_numpy(copy=False), mask.view("uint8"))
        else:
            # Some missing sentinels (e.g. NaT) cause mixed inference.
            valid = pd.api.types.infer_dtype(values[~mask], skipna=False) in expected
        if not valid:
            raise TypeMismatchError(
                code=27, context=f"{values.name}: expected {dtype.name}"
            )
    if dtype == TSDataType.TIMESTAMP:
        return pa.array(values, type=pa.int64(), from_pandas=True).cast(target)
    return pa.array(values, type=target, mask=mask, from_pandas=True)


def _field_array(values, dtype):
    result = _column_array(values, dtype)
    if dtype == TSDataType.DATE and result.null_count < len(result):
        parse_date_to_int(pc.min(result).as_py())
    if dtype in (TSDataType.FLOAT, TSDataType.DOUBLE) and isinstance(
        values.dtype, pd.api.extensions.ExtensionDtype
    ):
        result = pc.if_else(pc.is_nan(result), None, result)
    return result


def validate_dataframe_for_tsfile(df: pd.DataFrame) -> None:
    if df is None or df.empty:
        raise ValueError("DataFrame cannot be None or empty")

    columns = list(df.columns)

    seen = set()
    duplicates = []
    for c in columns:
        if isinstance(c, str):
            if len(c) == 0:
                raise ValueError("Column name cannot be None or empty")
            lower = c.lower()
        elif c is None:
            raise ValueError("Column name cannot be None or empty")
        else:
            try:
                if pd.isna(c):
                    raise ValueError("Column name cannot be None or empty")
            except TypeError:
                pass
            lower = str(c).lower()
        if lower in seen:
            duplicates.append(c)
        seen.add(lower)
    if duplicates:
        raise ValueError(
            f"Column names must be unique (case-insensitive). Duplicate columns: {duplicates}"
        )

    unsupported = []
    for col in columns:
        dtype = df[col].dtype
        try:
            TSDataType.from_pandas_datatype(dtype)
        except (ValueError, TypeError) as e:
            unsupported.append((col, str(dtype), str(e)))

    if unsupported:
        msg_parts = [f"  - {col}: dtype={dtype}" for col, dtype in unsupported]
        raise ValueError("Data types not supported by tsfile:\n" + "\n".join(msg_parts))


def infer_object_column_type(column_series: pd.Series) -> TSDataType:
    # Labels can repeat even when the time column is unique.
    present = column_series.notna().to_numpy()
    if not present.any():
        return TSDataType.STRING
    value = column_series.iloc[present.argmax()]
    if isinstance(value, (bytes, bytearray)):
        return TSDataType.BLOB
    if isinstance(value, (date, datetime)):
        return TSDataType.DATE
    if isinstance(value, bool):
        return TSDataType.BOOLEAN
    if isinstance(value, str):
        return TSDataType.STRING
    raise TypeError(
        f"Cannot infer type from object column: expected str/bytes/date/bool, got {type(value).__name__}: {value!r}"
    )


class TsFileTableWriter:
    """
    Facilitates writing structured table data into a TsFile with a specified schema.

    The TsFileTableWriter class is designed to write structured data,
    particularly suitable for time-series data, into a file optimized for
    efficient storage and retrieval (referred to as TsFile here). It allows users
    to define the schema of the tables they want to write, add rows of data
    according to that schema, and serialize this data into a TsFile.
    """

    def __init__(
        self,
        path: object,
        table_schema: TableSchema,
        memory_threshold=128 * 1024 * 1024,
        allow_non_decreasing_timestamps=False,
    ):
        """
        :param path: The path of tsfile, will create if it doesn't exist; a
            writable binary file object (for example one opened through
            ``fsspec``) is accepted as well.
        :param table_schema: describes the schema of the tables they want to write.
        :param memory_threshold(Byte): memory usage threshold for flushing data.
        :param allow_non_decreasing_timestamps: when True, a timestamp equal to
            the previously written timestamp is accepted; only a strictly
            decreasing timestamp is rejected as out-of-order. Duplicate
            timestamps are preserved as separate rows (no write-time dedup).
            This is a process-wide setting.
        """
        self.writer = TsFileWriter(
            path, memory_threshold, allow_non_decreasing_timestamps
        )
        self.writer.register_table(table_schema)
        self.tableSchema = table_schema

    def write_table(self, tablet: Tablet):
        """
        Write a tablet into table in tsfile.
        :param tablet: stored batch data of a table. Populated rows must occupy a
            contiguous prefix starting at row 0 with non-None timestamps; trailing
            rows with neither timestamp nor values are ignored.
        :return: no return value.
        :raise: TableNotExistError if table does not exist or tablet's table_name does not match tableschema.
        :raise: InvalidArgumentError if the tablet layout is invalid, such as rows
            with values or gaps missing a timestamp.
        """
        if tablet.get_target_name() is None:
            tablet.set_table_name(self.tableSchema.get_table_name())
        elif (
            self.tableSchema.get_table_name() is not None
            and tablet.get_target_name() != self.tableSchema.get_table_name()
        ):
            raise TableNotExistError
        self.writer.write_table(tablet)

    def write_dataframe(self, dataframe: pd.DataFrame):
        """
        Write a pandas DataFrame into table in tsfile.
        :param dataframe: pandas DataFrame with 'time' column and data columns matching schema.
        :return: no return value.
        :raise: ValueError if dataframe is None or is empty.
        :raise: ColumnNotExistError if DataFrame columns don't match schema.
        :raise: TypeMismatchError if DataFrame column types are incompatible with schema.
        """

        validate_dataframe_for_tsfile(dataframe)

        # rename columns to lowercase
        dataframe = dataframe.rename(columns=str.lower)
        time_column = self.tableSchema.get_time_column()
        # tag columns used for sorting
        tag_columns = self.tableSchema.get_tag_columns()
        if time_column is None:
            if "time" in dataframe.columns:
                dtype = TSDataType.from_pandas_datatype(dataframe["time"].dtype)
                if not TSDataType.TIMESTAMP.is_compatible_with(dtype):
                    raise TypeMismatchError(
                        code=27, context=f"time column require INT/Timestamp"
                    )

                self.tableSchema.add_column(
                    ColumnSchema("time", TSDataType.TIMESTAMP, ColumnCategory.TIME)
                )
                time_column = self.tableSchema.get_time_column()

        type_mismatches = []
        for col_name in dataframe.columns:
            if time_column is not None and col_name == time_column.get_column_name():
                continue
            schema_col = self.tableSchema.get_column(col_name)
            if schema_col is None:
                raise ColumnNotExistError(
                    context=f"{col_name} is not define in table schema"
                )
            # Object dtype can represent STRING, DATE, TEXT, BLOB; validation will be performed during insert, skip here
            if schema_col.get_data_type() in [
                TSDataType.INT64,
                TSDataType.INT32,
                TSDataType.DOUBLE,
                TSDataType.FLOAT,
                TSDataType.BOOLEAN,
                TSDataType.TIMESTAMP,
            ]:
                df_dtype = dataframe[col_name].dtype
                df_ts_type = TSDataType.from_pandas_datatype(df_dtype)
                expected_ts_type = schema_col.get_data_type()

                if not expected_ts_type.is_compatible_with(df_ts_type):
                    type_mismatches.append(
                        f"Column '{col_name}': expected {expected_ts_type.name}, got {df_ts_type.name}"
                    )

        if type_mismatches:
            raise TypeMismatchError(
                code=27, context=f"Type mismatches: {'; '.join(type_mismatches)}"
            )

        if time_column:
            time_column_name = time_column.get_column_name()
            time_series = dataframe[time_column_name]
            if time_series.isna().any():
                raise ValueError(
                    f"Time column '{time_column}' must not contain null/NaN values"
                )
            sort_by = [column.get_column_name() for column in tag_columns]
            sort_by.append(time_column_name)
            # The renamed frame is local. Only the columns participate in sorting,
            # even when an index level has the same name as a TAG or time column.
            dataframe.index = pd.RangeIndex(len(dataframe))
            dataframe = dataframe.sort_values(by=sort_by)

        clock = time_column.get_column_name() if time_column else "time"
        if time_column and len(dataframe.columns) == 1:
            raise ValueError(
                "DataFrame must have at least one data column besides 'time'"
            )
        times = dataframe[clock] if time_column else dataframe.index
        integer_time = pd.api.types.is_integer_dtype(times.dtype)
        if time_column is None and pd.api.types.is_object_dtype(times.dtype):
            integer_time = pd.api.types.infer_dtype(times, skipna=False) == "integer"
        if not integer_time or times.isna().any():
            raise ValueError("Timestamps must be non-null integers")
        arrays = {clock: _column_array(times, TSDataType.INT64)}
        for col in self.tableSchema.get_columns():
            if col.get_category() == ColumnCategory.TIME:
                continue
            name = col.get_column_name()
            dtype = col.get_data_type()
            if name == clock:
                raise ValueError("Time column conflicts with a data column")
            if name in dataframe:
                arrays[name] = _field_array(dataframe[name], dtype)
            else:
                arrays[name] = pa.nulls(len(dataframe), type=_ARROW_TYPES[dtype])
        # Concatenated Series can export multiple chunks, including pandas
        # string[pyarrow]. A RecordBatch needs one array per column.
        for name, data in arrays.items():
            if isinstance(data, pa.ChunkedArray):
                arrays[name] = (
                    data.chunk(0) if data.num_chunks == 1 else data.combine_chunks()
                )
        self.write_arrow_batch(pa.record_batch(arrays))

    def write_arrow_batch(self, data):
        """
        Write a PyArrow RecordBatch or Table into tsfile using Arrow C Data
        Interface for efficient batch writing without Python-level row loops.
        :param data: pyarrow.RecordBatch or pyarrow.Table.  Must include a
            timestamp column.  All other columns must match the registered schema.
        :return: no return value.
        """
        time_col = self.tableSchema.get_time_column()
        if time_col is not None:
            time_col_name = time_col.get_column_name()
        else:
            time_col_name = "time"

        time_col_index = data.schema.get_field_index(time_col_name)
        if time_col_index < 0:
            raise ValueError(
                f"Time column '{time_col_name}' not found in Arrow schema."
            )
        self.writer.write_arrow_batch(
            self.tableSchema.get_table_name(), data, time_col_index
        )

    def close(self):
        """
        Close TsFileTableWriter and will flush data automatically.
        :return: no return value.
        """
        self.writer.close()

    def add_tsfile_property(self, key: str, value: bytes):
        """
        Add or replace a binary file-level property while the writer is open.
        """
        self.writer.add_tsfile_property(key, value)

    def flush(self):
        """
        Flush current data to tsfile.
        :return: no return value.
        """
        self.writer.flush()

    def __dealloc__(self):
        self.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()
