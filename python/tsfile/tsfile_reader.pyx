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

#cython: language_level=3

import os
import threading
import weakref
from collections import OrderedDict
from functools import wraps
from typing import List, Optional, Dict

import pandas as pd
from libc.stdlib cimport free, malloc
from cpython.bytes cimport PyBytes_FromStringAndSize
from cpython.ref cimport PyObject
from cpython.unicode cimport PyUnicode_AsUTF8AndSize, PyUnicode_DecodeUTF8
from libc.string cimport memset
import pyarrow as pa
from libc.stdint cimport INT64_MIN, INT64_MAX, uint32_t, uintptr_t

from tsfile.schema import TSDataType as TSDataTypePy
from tsfile.schema import DeviceID, DeviceTimeseriesMetadataGroup
from tsfile.exceptions import TsFileCorruptedError
from tsfile.s3 import is_object_uri
from tsfile.expression import Comparison, Between, And, Or, Not, _MAX_EXPRESSION_DEPTH
from tsfile.tag_filter import cache_key
from .date_utils import parse_int_to_date
from .tsfile_cpp cimport *
from .tsfile_py_cpp cimport *

cdef extern from "python_random_access_read_file.h":
    TsFileReader create_tsfile_reader_from_python_file(
        PyObject* source, int32_t* error_code) except? NULL

cdef extern from "python_s3_read_file.h":
    void* create_tsfile_reader_from_s3(
        const char* uri, const char* endpoint, const char* region,
        const char* access_key_id, const char* secret_access_key,
        const char* session_token, int32_t path_style,
        int32_t connect_timeout_ms, int32_t request_timeout_ms,
        int32_t max_retries, int32_t prefetch_threads, char* error_buffer,
        int32_t error_buffer_size, int32_t* error_code)
    int s3_native_support_available() nogil


def s3_available():
    """True when this build reads s3:// / oss:// objects natively.

    Native object reads need libcurl at build time; the wheel or source build
    in use may have been produced without it.
    """
    return s3_native_support_available() != 0


def _query_cache_size():
    """Per-reader prepared-query cache size, from TSFILE_QUERY_CACHE_SIZE."""
    raw = os.environ.get("TSFILE_QUERY_CACHE_SIZE", "1024")
    try:
        value = int(raw)
    except (TypeError, ValueError):
        return 1024
    return value if value > 0 else 0


# Errors that mean "this query cannot be served by a prepared series" (invalid
# argument, type mismatch, not supported, missing table/device/measurement).
# I/O, short-read, corruption and OOM errors are not listed: they must reach
# the caller instead of silently falling back to a second read.
_CACHE_FALLBACK_CODES = frozenset((4, 27, 40, 44, 45, 49, 50))

# TsFileIOReader::get_timeseries_indexes() bulk-loads a device's indexes for 16
# or more measurements. The cache prepares one column at a time, so a wide
# projection would reload the device index per column and never reach that
# path; keep those queries on the regular path.
_PREPARED_CACHE_MAX_COLUMNS = 16

# Arrow type each TsFile data type is read as. Row-mode frames are built with
# these types so that they go through the same pandas conversion as native
# batches.
_ARROW_TYPES = {
    TSDataTypePy.BOOLEAN: pa.bool_(),
    TSDataTypePy.INT32: pa.int32(),
    TSDataTypePy.INT64: pa.int64(),
    TSDataTypePy.TIMESTAMP: pa.int64(),
    TSDataTypePy.FLOAT: pa.float32(),
    TSDataTypePy.DOUBLE: pa.float64(),
    TSDataTypePy.TEXT: pa.string(),
    TSDataTypePy.STRING: pa.string(),
    TSDataTypePy.BLOB: pa.binary(),
    TSDataTypePy.DATE: pa.date32(),
}

# Rows per frame of a row-mode read_data_frame call when none is given.
DEFAULT_FRAME_ROWS = 1024
# Largest native batch to_dataframe requests; larger frame caps are met by
# splitting frames, not by sizing the native batch.
MAX_FRAME_ROWS = 65536


def _arrow_column_to_pandas(column, data_type):
    """Convert one Arrow column to a pandas Series with an explicit dtype.

    Integer columns use the nullable ``Int32``/``Int64`` dtypes so that values
    above 2**53 stay exact, and timestamps stay the integers stored in the
    file. Strings, blobs and dates are Python objects, with None for null.
    """
    dtype = data_type.to_pandas_dtype()
    if dtype == "object":
        return pd.Series(column.to_pylist(), dtype=object)
    if pa.types.is_timestamp(column.type):
        column = column.cast(pa.int64())
    pandas_dtype = pd.api.types.pandas_dtype(dtype)
    return column.to_pandas(types_mapper=lambda _: pandas_dtype)


def _record_batch_to_dataframe(batch, column_names, data_types):
    """Convert an Arrow RecordBatch of a query result to a pandas DataFrame."""
    if batch.num_columns != len(column_names):
        raise RuntimeError(
            f"Arrow batch has {batch.num_columns} columns, "
            f"expected {len(column_names)}")
    # Columns are joined by position, not by name: a result may repeat a name
    # (the implicit "time" column and a FIELD called "time").
    columns = [
        _arrow_column_to_pandas(batch.column(i), data_type)
        for i, data_type in enumerate(data_types)
    ]
    dataframe = pd.concat(columns, axis=1) if columns else pd.DataFrame()
    dataframe.columns = list(column_names)
    return dataframe


# The native reader and its results share metadata and I/O state. Acquiring
# a Python lock lets other threads run while a reader is doing native I/O.
def _reader_operation(method):
    @wraps(method)
    def locked(TsFileReaderPy self not None, *args, **kwargs):
        with self._operation_lock:
            if self.reader == NULL:
                check_error(4, b"TsFileReader is closed")
            return method(self, *args, **kwargs)
    return locked


def _result_operation(method):
    @wraps(method)
    def locked(ResultSetPy self not None, *args, **kwargs):
        # Keep the reader alive even if its last external reference is dropped
        # by a file object's callback while we are inside the native result.
        reader = self.tsfile_reader()
        with self._operation_lock:
            if reader is None:
                raise Exception("Invalid result set. TsFile Reader not exists")
            self.check_result_set_invalid()
            return method(self, *args, **kwargs)
    return locked


cdef void _set_literal(ExpressionLiteral* literal, object value) except *:
    cdef Py_ssize_t size
    if isinstance(value, bool):
        literal.type = TS_DATATYPE_BOOLEAN
        literal.value.boolean = value
    elif isinstance(value, int):
        literal.type = TS_DATATYPE_INT64
        literal.value.integer = value
    elif isinstance(value, float):
        literal.type = TS_DATATYPE_DOUBLE
        literal.value.real = value
    elif isinstance(value, str):
        literal.type = TS_DATATYPE_STRING
        literal.value.string = PyUnicode_AsUTF8AndSize(value, &size)
        literal.string_length = size
    else:
        raise TypeError("Unsupported expression literal")


cdef ExpressionHandle _build_expression(object expr, int depth) except NULL:
    cdef ExpressionHandle handle = NULL
    cdef ExpressionHandle left = NULL
    cdef ExpressionHandle right = NULL
    cdef ExpressionLiteral lower, upper
    cdef bytes column
    cdef ExpressionOp op
    if depth >= _MAX_EXPRESSION_DEPTH:
        raise ValueError(f"Expression exceeds the maximum depth of {_MAX_EXPRESSION_DEPTH}")
    if isinstance(expr, (Comparison, Between)):
        column = expr.column_name.lower().encode('utf-8')
        if b'\x00' in column:
            raise ValueError("Column name contains NUL")
        if isinstance(expr, Between):
            # Keep the UTF-8 buffers alive until the C API copies both literals.
            lo, hi = expr.lower, expr.upper
            _set_literal(&lower, lo)
            _set_literal(&upper, hi)
            check_error(tsfile_expression_between(
                column, &lower, &upper, expr.is_not, &handle))
        else:
            op = <ExpressionOp>expr.op
            if op == TS_OPERATOR_IS_NULL or op == TS_OPERATOR_IS_NOT_NULL:
                check_error(tsfile_expression_create(column, op, NULL, &handle))
            else:
                value = expr.value
                _set_literal(&lower, value)
                check_error(tsfile_expression_create(column, op, &lower, &handle))
        return handle
    try:
        if isinstance(expr, Not):
            left = _build_expression(expr.filter, depth + 1)
            handle = tsfile_expression_not(left)
        elif isinstance(expr, (And, Or)):
            left = _build_expression(expr.left, depth + 1)
            right = _build_expression(expr.right, depth + 1)
            if isinstance(expr, And):
                handle = tsfile_expression_and(left, right)
            else:
                handle = tsfile_expression_or(left, right)
        else:
            raise TypeError(f"Expected a table expression, got {type(expr)}")
        if handle == NULL:
            raise MemoryError("Failed to combine table expressions")
        return handle
    finally:
        if handle == NULL:
            tsfile_expression_free(left)
            tsfile_expression_free(right)


cdef class ResultSetPy:
    """
    Get data from a query result. When reader run a query, a query handler will return.
    If reader is closed, result set will not invalid anymore.
    """
    # a tag for enable weakref in cython.
    __pyx_allow_weakref__ = True
    cdef object __weakref__

    # ResultSet from C interface.
    cdef ResultSet result
    cdef object metadata
    cdef object _arrow_schema

    # ResultSet is valid or not, if the reader is closed, valid will be False.
    cdef object valid
    # The reader
    cdef object tsfile_reader
    cdef object _operation_lock
    cdef object is_tree
    # True when the query returns native batches (batch_size > 0). It is set
    # once when the result set is created and never changes while reading.
    cdef bint _batch_mode

    def __cinit__(self, TsFileReaderPy tsfile_reader not None, is_tree=False):
        self._operation_lock = tsfile_reader._operation_lock

    def __init__(self, tsfile_reader : TsFileReaderPy, is_tree: bint = False):
        self.result = NULL
        self.metadata = None
        self.valid = True
        self.tsfile_reader = weakref.ref(tsfile_reader)
        self.is_tree = is_tree

    cdef init_c(self, ResultSet result, object device_name):
        """
        Init c symbols.
        """
        cdef ResultSetMetaData metadata_c
        self.result = result
        self._arrow_schema = None
        metadata_c = tsfile_result_set_get_metadata(self.result)
        try:
            self.metadata = from_c_result_set_meta_data(metadata_c)
            self.metadata.set_table_name(device_name)
        finally:
            free_result_set_meta_data(metadata_c)

    @_result_operation
    def next(self):
        """
        Check and get next rows in query result.
        :return: boolean, true means get next rows.
        """
        cdef ErrorCode code = 0
        cdef bint has_next
        with nogil:
            has_next = tsfile_result_set_next(self.result, &code)
        check_error(code)
        return has_next

    def get_result_column_info(self):
        """
        Get result set's columns info.
        :return: a dict contains column's name and datatype.
        """
        return {
            column_name: column_type
            for column_name, column_type in zip(
                self.metadata.column_list,
                self.metadata.data_types
            )
        }

    @_result_operation
    def read_data_frame(self, max_row_num : Optional[int] = None):
        """
        Read the next frame of the query result as a pandas DataFrame.

        Like :meth:`read_arrow_batch`, call it until it returns None::

            with reader.query_table("t", ["v"], batch_size=1024) as rs:
                while (df := rs.read_data_frame()) is not None:
                    process(df)

        With ``batch_size > 0`` each call consumes exactly one native batch.
        The query's ``batch_size`` bounds the frame, so ``max_row_num`` must be
        left as None. A batch can be shorter than ``batch_size``, for example
        at a device boundary.

        Row-mode result sets (``batch_size <= 0`` and tree-model queries) read
        up to ``max_row_num`` rows per call (default 1024).

        Each frame starts after the last row that was read. ``next()`` is the
        row-by-row cursor; do not mix it with ``read_data_frame`` on one result
        set: a frame never includes the row ``next()`` is positioned on.

        Integer and timestamp columns use the nullable ``Int32``/``Int64``
        dtypes, FLOAT and DOUBLE ``Float32``/``Float64``, BOOLEAN ``boolean``;
        strings, blobs and dates are Python objects.

        :param max_row_num: rows per frame for row-mode result sets.
        :return: a DataFrame with at least one row, or None at EOF.
        """
        column_names = self.metadata.get_column_list()
        data_types = [
            self.metadata.get_data_type(i + 1)
            for i in range(self.metadata.get_column_num())
        ]
        if self._batch_mode:
            if max_row_num is not None:
                raise ValueError(
                    "max_row_num applies to row-mode result sets; with "
                    "batch_size > 0 the query's batch_size sets the frame size")
            batch = self.read_arrow_record_batch()
        else:
            if max_row_num is None:
                max_row_num = DEFAULT_FRAME_ROWS
            if max_row_num <= 0:
                raise ValueError("max_row_num must be positive")
            batch = self._read_rows_as_record_batch(
                column_names, data_types, max_row_num)
        if batch is None:
            return None
        return _record_batch_to_dataframe(batch, column_names, data_types)

    cdef object _read_rows_as_record_batch(self, object column_names,
                                           object data_types,
                                           Py_ssize_t max_row_num):
        """Read up to max_row_num rows; return None when no row is left."""
        cdef Py_ssize_t column_num = len(column_names)
        cdef Py_ssize_t rows = 0
        cdef Py_ssize_t i
        columns = [[] for _ in range(column_num)]
        while rows < max_row_num and self.next():
            for i in range(column_num):
                columns[i].append(self.get_value_by_index(i + 1))
            rows += 1
        if rows == 0:
            return None
        return pa.RecordBatch.from_arrays(
            [
                pa.array(values, type=_ARROW_TYPES[data_type])
                for values, data_type in zip(columns, data_types)
            ],
            names=list(column_names),
        )

    @_result_operation
    def read_arrow_record_batch(self):
        """Read one native Arrow RecordBatch (batch_size rows, except at EOF)."""
        
        cdef ArrowArray arrow_array
        cdef ArrowSchema arrow_schema
        cdef ErrorCode code = 0
        cdef bint need_schema = self._arrow_schema is None

        memset(&arrow_array, 0, sizeof(ArrowArray))
        memset(&arrow_schema, 0, sizeof(ArrowSchema))
        try:
            with nogil:
                if need_schema:
                    code = tsfile_result_set_get_next_arrow_batch(
                        self.result, &arrow_array, &arrow_schema)
                else:
                    code = tsfile_result_set_get_next_arrow_array(self.result, &arrow_array)
            if code == RET_NO_MORE_DATA:
                return None
            if code != RET_OK:
                check_error(code)
            if arrow_array.release == NULL or (need_schema and arrow_schema.release == NULL):
                raise RuntimeError("Arrow export returned invalid schema or array")
            schema = <uintptr_t>&arrow_schema if need_schema else self._arrow_schema
            batch = pa.RecordBatch._import_from_c(<uintptr_t>&arrow_array, schema)
            if need_schema:
                self._arrow_schema = batch.schema
            return batch
        finally:
            if arrow_array.release != NULL:
                arrow_array.release(&arrow_array)
            if arrow_schema.release != NULL:
                arrow_schema.release(&arrow_schema)

    def read_arrow_batch(self):
        """Read one native Arrow batch as an Arrow Table."""
        batch = self.read_arrow_record_batch()
        if batch is None:
            return None
        return pa.Table.from_batches([batch])

    @_result_operation
    def get_value_by_index(self, index : int):
        """
        Get value by index from query result set.
        STRING and TEXT preserve embedded NUL characters when decoded as UTF-8.
        NOTE: index start from 1.
        """
        cdef uint8_t * blob = NULL
        cdef uint32_t blob_len = 0
        cdef ErrorCode binary_code = 0
        # Well when we check is null, id from 0, so there index -1.
        if tsfile_result_set_is_null_by_index(self.result, index):
            return None
        data_type = self.metadata.get_data_type(index)
        if data_type == TSDataTypePy.INT32:
            return tsfile_result_set_get_value_by_index_int32_t(self.result, index)
        elif data_type == TSDataTypePy.DATE:
            # DATE is physically stored as int32 (yyyymmdd), so read it through
            # the int32 accessor that matches the underlying storage width.
            return parse_int_to_date(tsfile_result_set_get_value_by_index_int32_t(self.result, index))
        elif data_type == TSDataTypePy.INT64 or data_type == TSDataTypePy.TIMESTAMP:
            return tsfile_result_set_get_value_by_index_int64_t(self.result, index)
        elif data_type == TSDataTypePy.FLOAT:
            return tsfile_result_set_get_value_by_index_float(self.result, index)
        elif data_type == TSDataTypePy.DOUBLE:
            return tsfile_result_set_get_value_by_index_double(self.result, index)
        elif data_type == TSDataTypePy.BOOLEAN:
            return tsfile_result_set_get_value_by_index_bool(self.result, index)
        elif data_type in (TSDataTypePy.STRING, TSDataTypePy.TEXT, TSDataTypePy.BLOB):
            # Text can contain NUL bytes too. Read the stored byte length for all three types.
            binary_code = tsfile_result_set_get_value_by_index_binary(
                self.result, index, &blob, &blob_len)
            try:
                check_error(binary_code)
                if blob == NULL:
                    return b"" if data_type == TSDataTypePy.BLOB else ""
                if data_type == TSDataTypePy.BLOB:
                    return PyBytes_FromStringAndSize(<const char*>blob, blob_len)
                return PyUnicode_DecodeUTF8(<char*>blob, blob_len, NULL)
            finally:
                tsfile_free_buffer(blob)

    @_result_operation
    def get_value_by_name(self, column_name : str):
        """
        Get value by name from query result set.
        """
        if tsfile_result_set_is_null_by_name_c(self.result, column_name.lower()):
            return None
        # get index in metadata, metadata ind from 0.
        ind = self.metadata.get_column_name_index(column_name.lower(), self.is_tree)
        return self.get_value_by_index(ind)

    def get_metadata(self):
        return self.metadata
    @_result_operation
    def is_null_by_index(self, index : int):
        """
        Checks whether the field at the specified index in the result set is null.

        This method queries the underlying result set to determine if the value
        at the given column index position represents a null value.

        Index start from 1.
        """
        if index > (len(self.metadata.column_list) + 1) or index < 1:
            raise IndexError(
                f"Column index {index} out of range (column count: {len(self.metadata.column_list)})"
            )
        return tsfile_result_set_is_null_by_index(self.result, index)

    @_result_operation
    def is_null_by_name(self, name : str):
        """
        Checks whether the field with the specified column name in the result set is null.
        """
        ind = self.metadata.get_column_name_index(name, self.is_tree)
        return self.is_null_by_index(ind)

    def check_result_set_invalid(self):
        if not self.valid or self.result == NULL:
            raise Exception("Invalid result set. TsFile Reader not exists")

    def get_result_set_valid(self):
        return self.valid

    def close(self):
        """
        Close result set, free C resource.
        :return:
        """
        with self._operation_lock:
            self._close()

    cdef void _close(self) except *:
        if self.result != NULL:
            free_tsfile_result_set(&self.result)

        if self.tsfile_reader is not None:
            reader = self.tsfile_reader()
            if reader is not None:
                reader.notify_result_set_discard(self)

        self.result = NULL
        self._arrow_schema = None
        self.valid = False

    def set_invalid_result_set(self):
        self.close()

    def __dealloc__(self):
        try:
            self.close()
        except Exception:
            pass

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()

cdef class _PreparedHandle:
    cdef PreparedSeriesHandle value

    def __dealloc__(self):
        if self.value != NULL:
            tsfile_prepared_series_free(self.value)


cdef class PreparedSeriesPy:
    """Reusable native metadata parsed from one exact Dataset Index locator."""
    cdef _PreparedHandle _handle

    def __cinit__(self):
        self._handle = _PreparedHandle()

    cdef _PreparedHandle borrow(self):
        if self._handle is None or self._handle.value == NULL:
            raise RuntimeError("PreparedSeries is closed")
        return self._handle

    def close(self):
        # A native query on another reader can still hold a reference.
        self._handle = None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()

cdef class TsFileReaderPy:
    """
    Cython wrapper class for interacting with the native TsFileReader.

    Provides a Pythonic interface to read and query time series data from TsFiles.
    """

    __pyx_allow_weakref__ = True
    cdef object __weakref__

    cdef TsFileReader reader
    cdef object _operation_lock
    cdef object activate_result_set_list
    # LRU of prepared single-column table queries, keyed by
    # (table, tag-filter key, column). Values are PreparedSeriesPy or None for
    # filters that select several devices (negative cache).
    cdef object _prepared_query_cache
    cdef int _prepared_query_cache_size

    def __cinit__(self):
        self._operation_lock = threading.RLock()

    def __init__(self, source, s3 = None):
        """
        Initialize from a str/bytes/PathLike path, an ``s3://`` / ``oss://``
        object URI, or a seekable binary file object.

        For object URIs, ``s3`` is an optional mapping with ``endpoint``,
        ``region``, ``access_key_id``, ``secret_access_key``, ``session_token``,
        ``path_style``, ``connect_timeout_ms``, ``request_timeout_ms``,
        ``max_retries`` and ``prefetch_threads``. Missing values fall back to
        the environment (TSFILE_S3_* / AWS_*); empty credentials select
        anonymous access.
        """
        with self._operation_lock:
            if self.reader != NULL:
                self._close()
            self.activate_result_set_list = weakref.WeakSet()
            self._prepared_query_cache = OrderedDict()
            self._prepared_query_cache_size = _query_cache_size()
            self.init_reader(source, s3)

    cdef init_reader(self, source, s3_config):
        cdef ErrorCode error_code = 0
        if isinstance(source, str) and is_object_uri(source):
            if s3_config is not None and not isinstance(s3_config, dict):
                raise TypeError("s3 must be a dict of connection options")
            self._open_s3_reader(source, s3_config)
            return
        if isinstance(source, (str, bytes, os.PathLike)):
            self.reader = tsfile_reader_new_c(os.fspath(source))
            return
        self.reader = create_tsfile_reader_from_python_file(
            <PyObject*>source, &error_code)
        check_error(error_code)

    cdef _open_s3_reader(self, str uri, object s3_config):
        from tsfile.exceptions import get_exception
        from tsfile.s3 import resolve_s3_options

        options = resolve_s3_options(uri, s3_config)
        cdef char error_buffer[512]
        cdef ErrorCode error_code = 0
        memset(error_buffer, 0, sizeof(error_buffer))
        cdef bytes b_uri = options["uri"].encode("utf-8")
        cdef bytes b_endpoint = options["endpoint"].encode("utf-8")
        cdef bytes b_region = options["region"].encode("utf-8")
        cdef bytes b_access = options["access_key_id"].encode("utf-8")
        cdef bytes b_secret = options["secret_access_key"].encode("utf-8")
        cdef bytes b_token = options["session_token"].encode("utf-8")
        cdef const char* c_uri = b_uri
        cdef const char* c_endpoint = b_endpoint
        cdef const char* c_region = b_region
        cdef const char* c_access = b_access
        cdef const char* c_secret = b_secret
        cdef const char* c_token = b_token
        cdef int32_t c_path_style = 1 if options["path_style"] else 0
        cdef int32_t c_connect_timeout = options["connect_timeout_ms"]
        cdef int32_t c_request_timeout = options["request_timeout_ms"]
        cdef int32_t c_max_retries = options["max_retries"]
        cdef int32_t c_prefetch_threads = options["prefetch_threads"]
        cdef int32_t c_buffer_size = sizeof(error_buffer)
        cdef TsFileReader handle = NULL
        # The bridge snapshots configuration under the GIL, then releases it for I/O.
        handle = create_tsfile_reader_from_s3(
            c_uri,
            c_endpoint,
            c_region,
            c_access,
            c_secret,
            c_token,
            c_path_style,
            c_connect_timeout,
            c_request_timeout,
            c_max_retries,
            c_prefetch_threads,
            error_buffer,
            c_buffer_size,
            &error_code,
        )
        self.reader = handle
        if self.reader == NULL:
            message = error_buffer.decode("utf-8", "replace")
            if error_code == 0:
                error_code = 28  # E_FILE_OPEN_ERR
            raise get_exception(error_code, message or None)

    @_reader_operation
    def query_table(self, table_name : str, column_names : List[str],
                    start_time : int = INT64_MIN, end_time : int = INT64_MAX,
                    tag_filter = None, batch_size : int = 0, field_filter = None) -> ResultSetPy:
        """
        Execute a time range query on specified table and columns.

        Batch queries without a FIELD condition whose TAG selects one device reuse cached
        prepared series, so repeated point queries skip the device and
        timeseries-index lookup. Any number of field columns is supported, but
        projections of 16 or more columns keep the regular path (the cache
        prepares one column at a time and cannot use the bulk index load). A
        query that also selects a TAG column, or whose filter selects several
        devices, keeps the regular path. The cache size is set by
        ``TSFILE_QUERY_CACHE_SIZE`` (default 1024, 0 disables it).

        :param tag_filter: Optional expression over TAG columns.
        :param field_filter: Optional expression over FIELD columns.
        :param batch_size: <= 0 for row-by-row mode; > 0 sets returned rows per Arrow batch (the last batch may be shorter).
        :return: query result handler.
        """
        cdef ResultSetPy pyresult
        if (self._prepared_query_cache_size > 0 and batch_size > 0
                and tag_filter is not None and field_filter is None
                and 0 < len(column_names) < _PREPARED_CACHE_MAX_COLUMNS):
            key = self._prepared_query_key(table_name, column_names, tag_filter)
            if key is not None:
                prepared = self._prepared_query_for(key, tag_filter)
                if prepared is not None:
                    try:
                        pyresult = self._run_prepared(
                            prepared, start_time, end_time, batch_size)
                    except Exception as exc:
                        if (getattr(exc, "code", None)
                                not in _CACHE_FALLBACK_CODES):
                            raise
                        # The prepared form cannot serve this query (for
                        # example a non-aligned multi-column read); remember
                        # that and use the regular path. The entry is retired
                        # by dropping the cache's reference: another thread may
                        # still be inside a native call that borrows it.
                        self._prepared_query_cache[key] = None
                        self._trim_prepared_query_cache()
                    else:
                        pyresult.metadata.set_table_name(table_name)
                        # Prepared result sets are created with tree-model name
                        # lookup; a table query must resolve bare column names.
                        pyresult.is_tree = False
                        return pyresult
        return self._query_table(table_name, column_names, False, start_time,
                                 end_time, 0, -1, tag_filter, field_filter, batch_size)

    cdef object _query_table(self, str table_name, object column_names, bint by_row,
                             int64_t start_time, int64_t end_time, int offset, int limit,
                             object tag_filter, object field_filter, int batch_size):
        cdef ExpressionHandle tag = NULL
        cdef ExpressionHandle field = NULL
        cdef ResultSet result
        cdef ResultSetPy pyresult = ResultSetPy(self)
        try:
            if tag_filter is not None:
                tag = _build_expression(tag_filter, 0)
            if field_filter is not None:
                field = _build_expression(field_filter, 0)
            result = query_table_with_filters_c(
                self.reader, table_name.lower(), [name.lower() for name in column_names],
                by_row, start_time, end_time, offset, limit, tag, field, batch_size)
        finally:
            tsfile_expression_free(tag)
            tsfile_expression_free(field)
        pyresult.init_c(result, table_name)
        pyresult._batch_mode = batch_size > 0
        self.activate_result_set_list.add(pyresult)
        return pyresult

    @_reader_operation
    def prepare_table_series(self, table_name : str, column_name : str,
                             tag_filter = None) -> PreparedSeriesPy:
        """
        Resolve a table column selected by a tag filter once, for repeated queries.

        The filter must match exactly one device; otherwise an exception is
        raised and the regular ``query_table`` path should be used instead.
        Subsequent reads go through :meth:`query_prepared`.

        :param table_name: the table name.
        :param column_name: the measurement (field) column name.
        :param tag_filter: Optional TagFilter selecting the device.
        :return: reusable prepared series handle.
        """
        cdef TagFilterHandle c_tag_filter = NULL
        py_prepared = PreparedSeriesPy()
        table = table_name.lower()
        column = column_name.lower()
        if tag_filter is not None:
            c_tag_filter = _build_expression(tag_filter, 0)
        try:
            py_prepared._handle.value = tsfile_reader_prepare_table_series_c(
                self.reader, table, column, c_tag_filter)
        finally:
            if c_tag_filter != NULL:
                tsfile_expression_free(c_tag_filter)
        return py_prepared

    def prepared_query_cache_size(self):
        """Return the number of prepared table queries currently cached."""
        return len(self._prepared_query_cache)

    def clear_prepared_query_cache(self):
        """Drop every cached prepared table query."""
        # Clearing drops the cache's references; native handles are released
        # when no in-flight query borrows them anymore.
        with self._operation_lock:
            self._prepared_query_cache.clear()

    cdef object _prepared_query_key(self, str table_name, object column_names,
                                    object tag_filter):
        cdef object filter_key = cache_key(tag_filter)
        if filter_key is None:
            return None
        return (
            table_name.lower(), filter_key,
            tuple(column.lower() for column in column_names))

    cdef object _run_prepared(self, object prepared, int64_t start_time,
                              int64_t end_time, int block_rows):
        if isinstance(prepared, tuple):
            return self.query_prepared_multi(
                list(prepared), start_time, end_time, 0, -1, block_rows)
        return self.query_prepared(
            prepared, start_time, end_time, 0, -1, block_rows)

    cdef object _prepared_query_for(self, object key, object tag_filter):
        """Return cached prepared series (one or a tuple), or None to fall back."""
        if key in self._prepared_query_cache:
            prepared = self._prepared_query_cache[key]
            self._prepared_query_cache.move_to_end(key)
            return prepared
        prepared = self._prepare_series_group(key[0], tuple(key[2]), tag_filter)
        # A None value is a negative cache entry: the filter selects no device
        # or several devices, or a requested column is not a stored field, so
        # the regular query path stays in charge.
        self._prepared_query_cache[key] = prepared
        self._trim_prepared_query_cache()
        return prepared

    cdef void _trim_prepared_query_cache(self):
        # Eviction drops the cache's reference only. Explicitly closing a
        # handle here could free it under a concurrent native call that
        # borrowed the same entry with the GIL released.
        while len(self._prepared_query_cache) > self._prepared_query_cache_size:
            self._prepared_query_cache.popitem(last=False)

    @_reader_operation
    def _prepare_series_group(self, table_name, column_names, tag_filter):
        """Prepare every requested column of one single-device query."""
        prepared = []
        try:
            for column in column_names:
                prepared.append(
                    self.prepare_table_series(table_name, column, tag_filter))
        except Exception as exc:
            for entry in prepared:
                entry.close()
            if getattr(exc, "code", None) not in _CACHE_FALLBACK_CODES:
                raise
            return None
        if len(prepared) == 1:
            return prepared[0]
        return tuple(prepared)

    @_reader_operation
    def query_table_on_tree(self, column_names : List[str],
                            start_time : int = INT64_MIN, end_time : int = INT64_MAX) -> ResultSetPy:
        """
        Execute a time range query on specified columns on tree structure.
        :return: query result handler.
        """
        cdef ResultSet result;
        ## No need to convert column names to lowercase, as measurement names in the tree model are case-sensitive.
        result = tsfile_reader_query_table_on_tree_c(self.reader, column_names, start_time, end_time)
        pyresult = ResultSetPy(self, True)
        pyresult.init_c(result, "root")
        self.activate_result_set_list.add(pyresult)
        return pyresult

    @_reader_operation
    def query_tree_by_row(self, device_ids : List[str], measurement_names : List[str],
                           offset : int = 0, limit : int = -1) -> ResultSetPy:
        """
        Execute tree-model query by row with offset/limit.
        """
        if len(device_ids) == 0:
            raise ValueError("device_ids must not be empty")
        if len(measurement_names) == 0:
            raise ValueError("measurement_names must not be empty")

        cdef ResultSet result
        result = tsfile_reader_query_tree_by_row_c(self.reader, device_ids,
                                                     measurement_names, offset, limit)
        pyresult = ResultSetPy(self, True)
        pyresult.init_c(result, device_ids[0])
        self.activate_result_set_list.add(pyresult)
        return pyresult

    @_reader_operation
    def query_table_by_row(self, table_name : str, column_names : List[str],
                             offset : int = 0, limit : int = -1,
                             tag_filter = None, batch_size : int = 0,
                             field_filter = None) -> ResultSetPy:
        """Apply TAG and FIELD expressions before counting offset and limit."""
        return self._query_table(table_name, column_names, True, 0, 0, offset,
                                 limit, tag_filter, field_filter, batch_size)

    @_reader_operation
    def query_timeseries(self, device_name : str, sensor_list : List[str],
                         start_time : int = INT64_MIN, end_time : int = INT64_MAX) -> ResultSetPy:
        """
        Query a device's measurements over the inclusive range [start_time, end_time].
        By default, the query covers the full signed 64-bit timestamp range.
        """
        cdef ResultSet result;
        result = tsfile_reader_query_paths_c(self.reader, device_name, sensor_list, start_time, end_time)
        pyresult = ResultSetPy(self, True)
        pyresult.init_c(result, device_name)
        self.activate_result_set_list.add(pyresult)
        return pyresult

    @_reader_operation
    def prepare_series(self, locator, PreparedSeriesPy time_owner=None,
                       bint trust_index=False) -> PreparedSeriesPy:
        """Prepare a locator, optionally skipping source generation checks."""
        if len(locator) != 11:
            raise ValueError("prepared locator must contain exactly 11 fields")
        cdef _PreparedHandle owner
        py_prepared = PreparedSeriesPy()
        if time_owner is None:
            py_prepared._handle.value = tsfile_reader_prepare_series_c(
                self.reader, locator, trust_index)
        else:
            owner = time_owner.borrow()
            py_prepared._handle.value = tsfile_reader_prepare_series_with_time_owner_c(
                self.reader, locator, owner.value, trust_index)
        return py_prepared

    @_reader_operation
    def query_prepared(self, PreparedSeriesPy prepared not None,
                       start_time : int = INT64_MIN,
                       end_time : int = INT64_MAX,
                       offset : int = 0, limit : int = -1,
                       block_rows : int = 0) -> ResultSetPy:
        """Query a prepared series.

        ``block_rows`` bounds each returned TsBlock; 0 keeps the native
        default capacity. It does not limit the number of rows returned.
        """
        cdef _PreparedHandle handle = prepared.borrow()
        cdef ResultSet result
        cdef ResultSetPy pyresult
        if block_rows > 0:
            result = tsfile_reader_query_prepared_ex_c(
                self.reader, handle.value, start_time, end_time, offset,
                limit, block_rows)
        else:
            result = tsfile_reader_query_prepared_c(
                self.reader, handle.value, start_time, end_time, offset,
                limit)
        pyresult = ResultSetPy(self, True)
        pyresult.init_c(result, "prepared")
        # Prepared queries always return native batches.
        pyresult._batch_mode = True
        self.activate_result_set_list.add(pyresult)
        return pyresult

    @_reader_operation
    def query_prepared_multi(self, prepared_list,
                             start_time : int = INT64_MIN,
                             end_time : int = INT64_MAX,
                             offset : int = 0, limit : int = -1,
                             block_rows : int = 0) -> ResultSetPy:
        """Query aligned prepared value columns through one shared time reader.

        ``block_rows`` bounds each returned TsBlock; 0 keeps the native
        default capacity. It does not limit the number of rows returned.
        """
        cdef Py_ssize_t count = len(prepared_list)
        cdef Py_ssize_t i
        cdef PreparedSeriesPy prepared
        cdef _PreparedHandle handle
        pinned = []
        cdef PreparedSeriesHandle* handles = NULL
        cdef ResultSet result = NULL
        cdef ErrorCode code = 0
        cdef int64_t c_start_time = start_time
        cdef int64_t c_end_time = end_time
        cdef int c_offset = offset
        cdef int c_limit = limit
        cdef uint32_t c_block_rows = block_rows if block_rows > 0 else 0
        cdef ResultSetPy pyresult
        if count <= 0:
            raise ValueError("prepared_list must not be empty")
        handles = <PreparedSeriesHandle*>malloc(
            count * sizeof(PreparedSeriesHandle))
        if handles == NULL:
            raise MemoryError()
        try:
            for i in range(count):
                prepared = prepared_list[i]
                if prepared is None:
                    raise TypeError("expected a PreparedSeries")
                handle = prepared.borrow()
                pinned.append(handle)
                handles[i] = handle.value
            if block_rows > 0:
                with nogil:
                    result = tsfile_reader_query_prepared_multi_ex(
                        self.reader, handles, <uint32_t>count,
                        c_start_time, c_end_time, c_offset, c_limit,
                        c_block_rows, &code)
            else:
                with nogil:
                    result = tsfile_reader_query_prepared_multi(
                        self.reader, handles, <uint32_t>count,
                        c_start_time, c_end_time, c_offset, c_limit, &code)
            check_error(code, b"Failed to query aligned prepared series")
        finally:
            free(handles)
        pyresult = ResultSetPy(self, True)
        pyresult.init_c(result, "prepared")
        # Prepared queries always return native batches.
        pyresult._batch_mode = True
        self.activate_result_set_list.add(pyresult)
        return pyresult

    def notify_result_set_discard(self, result_set: ResultSetPy):
        """
        Remove activate result set from activate_result_set_list, called when a result set close.
        :param result_set:
        :return:
        """
        self.activate_result_set_list.discard(result_set)

    @_reader_operation
    def get_table_schema(self, table_name : str):
        """
        Get table's schema with specify table name.
        """
        return get_table_schema(self.reader, table_name)

    @_reader_operation
    def get_all_table_schemas(self):
        """
        Get all tables schemas
        """
        return get_all_table_schema(self.reader)

    @_reader_operation
    def get_all_timeseries_schemas(self):
        """
        Get all timeseries schemas
        """
        return get_all_timeseries_schema(self.reader)

    @_reader_operation
    def get_all_devices(self) -> List[DeviceID]:
        """
        Return all devices (path, table name, segments) as
        :class:`tsfile.schema.DeviceID`. NULL C fields become None.
        """
        return reader_get_all_devices_c(self.reader)

    @_reader_operation
    def get_timeseries_metadata(
            self, device_ids: Optional[List] = None
    ) -> Dict[tuple, DeviceTimeseriesMetadataGroup]:
        """
        Return map device-segments-tuple -> :class:`tsfile.schema.DeviceTimeseriesMetadataGroup`
        (table name, segments, and list of :class:`tsfile.schema.TimeseriesMetadata`).

        Each key is the tuple of device ID segments stored in the file.
        The current table writer omits trailing null TAGs, so the tuple may
        be shorter than the table name plus all declared TAGs. Interior null
        TAGs appear as ``None`` and the literal ``"null"`` stays a string.

        Older writers may have stored trailing nulls as additional ``None``
        segments. For an exact match across writer versions, pass the
        ``DeviceID`` objects returned by this file's ``get_all_devices()``.

        ``device_ids is None``: all devices. ``device_ids == []``: empty map.
        Non-empty list restricts to those devices (only existing devices appear).
        """
        return reader_get_timeseries_metadata_c(self.reader, device_ids)

    @_reader_operation
    def get_tsfile_properties(self) -> Dict[str, Optional[bytes]]:
        """
        Return file-level properties as ``dict[str, bytes | None]``.

        Null property values are returned as ``None`` and remain distinct from
        non-null zero-length byte strings.
        """
        cdef TsFileProperty * properties = NULL
        cdef uint32_t property_count = 0
        cdef uint32_t i
        cdef ErrorCode err_code
        cdef object key
        cdef dict result = {}

        err_code = tsfile_reader_get_tsfile_properties(
            self.reader, &properties, &property_count
        )
        check_error(err_code)
        try:
            for i in range(property_count):
                try:
                    key = PyBytes_FromStringAndSize(
                        properties[i].key, properties[i].key_len
                    ).decode('utf-8')
                except UnicodeDecodeError:
                    raise TsFileCorruptedError(
                        context="TsFile property key is not valid UTF-8"
                    ) from None
                if properties[i].is_null:
                    result[key] = None
                else:
                    result[key] = PyBytes_FromStringAndSize(
                        <const char *> properties[i].value,
                        properties[i].value_len,
                    )
        finally:
            tsfile_free_tsfile_properties(properties, property_count)
        return result

    def close(self):
        """
        Close TsFile Reader, if reader has result sets, invalid them.
        """
        with self._operation_lock:
            self._close()

    cdef void _close(self) except *:
        if self.reader == NULL:
            return
        if self._prepared_query_cache is not None:
            # Drop references; any in-flight query keeps its own reference
            # until the native call returns.
            self._prepared_query_cache.clear()
        # result_set_bak to avoid runtime error.
        result_set_bak = list(self.activate_result_set_list)
        for result_set in result_set_bak:
            result_set.set_invalid_result_set()

        # Closing a remote source can release the GIL while joining workers.
        # Detach the handle first so another close cannot delete it twice.
        cdef TsFileReader handle = self.reader
        self.reader = NULL
        check_error(tsfile_reader_close(handle))

    def get_active_query_result(self):
        return self.activate_result_set_list

    def __dealloc__(self):
        try:
            self.close()
        except Exception:
            pass

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()
