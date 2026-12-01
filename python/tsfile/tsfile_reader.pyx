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
import weakref
from collections import OrderedDict
from typing import List, Optional, Dict

import pandas as pd
from libc.stdlib cimport free, malloc
from cpython.bytes cimport PyBytes_FromStringAndSize
from cpython.ref cimport PyObject
from libc.string cimport memset
import pyarrow as pa
from libc.stdint cimport INT64_MIN, INT64_MAX, uint32_t, uintptr_t

from tsfile.schema import TSDataType as TSDataTypePy
from tsfile.schema import DeviceID, DeviceTimeseriesMetadataGroup
from tsfile.exceptions import InvalidArgumentError, TsFileCorruptedError
from tsfile.tag_filter import ComparisonTagFilter, BetweenTagFilter, AndTagFilter, OrTagFilter, NotTagFilter, cache_key
from tsfile.field_filter import ComparisonFieldFilter, BetweenFieldFilter, AndFieldFilter, OrFieldFilter, NotFieldFilter
from .date_utils import parse_int_to_date
from .tsfile_cpp cimport *
from .tsfile_py_cpp cimport *

cdef extern from "python_random_access_read_file.h":
    TsFileReader create_tsfile_reader_from_python_file(
        PyObject* source, int32_t* error_code) except? NULL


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

# The native clone()/bind() implementations recurse once per filter-tree level
# and the builder here recurses too, so depth is capped instead of being able
# to overflow the C stack.
_MAX_FIELD_FILTER_DEPTH = 512

cdef FieldFilterHandle _make_field_comparison(
        TsFileReader reader, bytes table_bytes, bytes column_bytes, int op,
        object value, object value_type):
    """Build one C field comparison handle from a normalized literal."""
    cdef FieldFilterValue literal
    cdef bytes value_bytes
    cdef FieldFilterHandle handle = NULL
    cdef ErrorCode code = 0
    memset(&literal, 0, sizeof(FieldFilterValue))
    if value_type is not None:
        literal.type = <FieldFilterValueType>value_type
        if value_type == ComparisonFieldFilter.BOOL:
            literal.bool_value = 1 if value else 0
        elif value_type == ComparisonFieldFilter.INT64:
            literal.int64_value = value
        elif value_type == ComparisonFieldFilter.DOUBLE:
            literal.double_value = value
        elif value_type == ComparisonFieldFilter.STRING:
            value_bytes = value.encode('utf-8')
            literal.string_value = <const char*>value_bytes
            literal.string_length = len(value_bytes)
        else:
            raise TypeError(f"Unknown field filter value type: {value_type!r}")
    code = tsfile_field_filter_create_checked(
        reader, <const char*>table_bytes, <const char*>column_bytes,
        <FieldFilterOp>op, &literal, &handle)
    check_error(code)
    return handle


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

    # Tag filter handle owned by this result set (freed on close).
    cdef TagFilterHandle _tag_filter_handle

    # Field filter handle owned by this result set (freed on close). The native
    # query receives a copy, so the handle can be released with the result.
    cdef FieldFilterHandle _field_filter_handle

    # ResultSet is valid or not, if the reader is closed, valid will be False.
    cdef object valid
    # The reader
    cdef object tsfile_reader
    cdef object is_tree

    def __init__(self, tsfile_reader : TsFileReaderPy, is_tree: bint = False):
        self.result = NULL
        self.metadata = None
        self.valid = True
        self.tsfile_reader = weakref.ref(tsfile_reader)
        self.is_tree = is_tree
        self._tag_filter_handle = NULL
        self._field_filter_handle = NULL

    cdef init_c(self, ResultSet result, object device_name):
        """
        Init c symbols.
        """
        cdef ResultSetMetaData metadata_c
        self.result = result
        metadata_c = tsfile_result_set_get_metadata(self.result)
        try:
            self.metadata = from_c_result_set_meta_data(metadata_c)
            self.metadata.set_table_name(device_name)
        finally:
            free_result_set_meta_data(metadata_c)

    def next(self):
        """
        Check and get next rows in query result.
        :return: boolean, true means get next rows.
        """
        cdef ErrorCode code = 0
        cdef bint has_next
        self.check_result_set_invalid()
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

    def read_data_frame(self, max_row_num : int = 1024):
        """
        :param max_row_num: default row num: 1024
        :return: a dataframe contains data from query result.
        """
        self.check_result_set_invalid()
        column_names = self.metadata.get_column_list()
        column_num = self.metadata.get_column_num()

        date_columns = [
            column_names[i]
            for i in range(column_num)
            if self.metadata.get_data_type(i + 1) == TSDataTypePy.DATE
        ]

        data_type = [self.metadata.get_data_type(i + 1).to_pandas_dtype() for i in range(column_num)]

        data_container = {
            column_name: [] for column_name in column_names
        }

        cur_line = 0

        # User may call result_set.next() before or not, so we just get current data.
        # if there is no data in result set, we just get a None list.
        row_data = [
            self.get_value_by_index(i + 1)
            for i in range(column_num)
        ]

        if not all(value is None for value in row_data):
            for column_name, value in zip(column_names, row_data):
                data_container[column_name].append(value)
            cur_line += 1

        while cur_line < max_row_num:
            if self.next():
                row_data = (
                    self.get_value_by_index(i + 1)
                    for i in range(column_num)
                )
                for column_name, value in zip(column_names, row_data):
                    data_container[column_name].append(value)
                cur_line += 1
            else:
                break

        df = pd.DataFrame(data_container)
        data_type_dict = {col: dtype for col, dtype in zip(column_names, data_type)}
        df = df.astype(data_type_dict)
        return df

    def read_arrow_record_batch(self):
        """Read one native TsBlock as an Arrow RecordBatch."""
        self.check_result_set_invalid()
        
        cdef ArrowArray arrow_array
        cdef ArrowSchema arrow_schema
        cdef ErrorCode code = 0
        cdef ErrorCode err_code = 0

        memset(&arrow_array, 0, sizeof(ArrowArray))
        memset(&arrow_schema, 0, sizeof(ArrowSchema))

        with nogil:
            code = tsfile_result_set_get_next_tsblock_as_arrow(
                self.result, &arrow_array, &arrow_schema)

        if code == RET_NO_MORE_DATA:
            return None
        if code != RET_OK:
            check_error(code)

        if arrow_schema.release == NULL or arrow_array.release == NULL:
            raise RuntimeError("Arrow conversion returned invalid schema or array")

        try:
            schema_ptr = <uintptr_t>&arrow_schema
            array_ptr = <uintptr_t>&arrow_array
            return pa.RecordBatch._import_from_c(array_ptr, schema_ptr)
        except Exception as e:
            if arrow_array.release != NULL:
                arrow_array.release(&arrow_array)
            if arrow_schema.release != NULL:
                arrow_schema.release(&arrow_schema)
            raise e

    def read_arrow_batch(self):
        """Read one native TsBlock as an Arrow Table."""
        batch = self.read_arrow_record_batch()
        if batch is None:
            return None
        return pa.Table.from_batches([batch])

    def get_value_by_index(self, index : int):
        """
        Get value by index from query result set.
        NOTE: index start from 1.
        """
        cdef char * string = NULL
        cdef uint8_t * blob = NULL
        cdef uint32_t blob_len = 0
        cdef ErrorCode binary_code = 0
        self.check_result_set_invalid()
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
        elif data_type == TSDataTypePy.STRING or data_type == TSDataTypePy.TEXT:
            string = tsfile_result_set_get_value_by_index_string(self.result, index)
            if string == NULL:
                return None
            try:
                return string.decode('utf-8')
            finally:
                tsfile_free_buffer(string)
        elif data_type == TSDataTypePy.BLOB:
            binary_code = tsfile_result_set_get_value_by_index_binary(
                self.result, index, &blob, &blob_len)
            try:
                check_error(binary_code)
                if blob == NULL:
                    return b""
                # Use the length-returning getter: strlen would truncate a
                # BLOB at its first NUL byte.
                return PyBytes_FromStringAndSize(<const char*>blob, blob_len)
            finally:
                tsfile_free_buffer(blob)

    def get_value_by_name(self, column_name : str):
        """
        Get value by name from query result set.
        """
        self.check_result_set_invalid()
        if tsfile_result_set_is_null_by_name_c(self.result, column_name.lower()):
            return None
        # get index in metadata, metadata ind from 0.
        ind = self.metadata.get_column_name_index(column_name.lower(), self.is_tree)
        return self.get_value_by_index(ind)

    def get_metadata(self):
        return self.metadata
    def is_null_by_index(self, index : int):
        """
        Checks whether the field at the specified index in the result set is null.

        This method queries the underlying result set to determine if the value
        at the given column index position represents a null value.

        Index start from 1.
        """
        self.check_result_set_invalid()
        if index > (len(self.metadata.column_list) + 1) or index < 1:
            raise IndexError(
                f"Column index {index} out of range (column count: {len(self.metadata.column_list)})"
            )
        return tsfile_result_set_is_null_by_index(self.result, index)

    def is_null_by_name(self, name : str):
        """
        Checks whether the field with the specified column name in the result set is null.
        """
        self.check_result_set_invalid()
        ind = self.metadata.get_column_name_index(name, self.is_tree)
        return self.is_null_by_index(ind)

    def check_result_set_invalid(self):
        if not self.valid:
            raise Exception("Invalid result set. TsFile Reader not exists")

    def get_result_set_valid(self):
        return self.valid

    def close(self):
        """
        Close result set, free C resource.
        :return:
        """
        if self.result != NULL:
            free_tsfile_result_set(&self.result)

        if self._tag_filter_handle != NULL:
            tsfile_tag_filter_free(self._tag_filter_handle)
            self._tag_filter_handle = NULL

        if self._field_filter_handle != NULL:
            tsfile_field_filter_free(self._field_filter_handle)
            self._field_filter_handle = NULL

        if self.tsfile_reader is not None:
            reader = self.tsfile_reader()
            if reader is not None:
                reader.notify_result_set_discard(self)

        self.result = NULL
        self.valid = False

    def set_invalid_result_set(self):
        self.valid = False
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

cdef class PreparedSeriesPy:
    """Reusable native metadata parsed from one exact Dataset Index locator."""
    cdef PreparedSeriesHandle prepared

    def __cinit__(self):
        self.prepared = NULL

    cdef init_c(self, PreparedSeriesHandle prepared):
        self.prepared = prepared

    def close(self):
        if self.prepared != NULL:
            tsfile_prepared_series_free(self.prepared)
            self.prepared = NULL

    def __dealloc__(self):
        self.close()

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
    cdef object activate_result_set_list
    # LRU of prepared single-column table queries, keyed by
    # (table, tag-filter key, column). Values are PreparedSeriesPy or None for
    # filters that select several devices (negative cache).
    cdef object _prepared_query_cache
    cdef int _prepared_query_cache_size

    def __init__(self, source):
        """
        Initialize from a str/bytes/PathLike path or seekable binary file object.
        """
        self.reader = NULL
        self.activate_result_set_list = weakref.WeakSet()
        self._prepared_query_cache = OrderedDict()
        self._prepared_query_cache_size = _query_cache_size()
        self.init_reader(source)

    cdef init_reader(self, source):
        cdef ErrorCode error_code = 0
        if isinstance(source, (str, bytes, os.PathLike)):
            self.reader = tsfile_reader_new_c(os.fspath(source))
            return
        self.reader = create_tsfile_reader_from_python_file(
            <PyObject*>source, &error_code)
        check_error(error_code)

    def query_table(self, table_name : str, column_names,
                    start_time : int = INT64_MIN, end_time : int = INT64_MAX,
                    tag_filter = None, batch_size : int = 0,
                    field_filter = None) -> ResultSetPy:
        """
        Execute a time range query on specified table and columns.

        Batch queries whose tag filter selects exactly one device reuse cached
        prepared series, so repeated point queries skip the device and
        timeseries-index lookup. Any number of field columns is supported, but
        projections of 16 or more columns keep the regular path (the cache
        prepares one column at a time and cannot use the bulk index load). A
        query that also selects a TAG column, or whose filter selects several
        devices, keeps the regular path. The cache size is set by
        ``TSFILE_QUERY_CACHE_SIZE`` (default 1024, 0 disables it).

        :param tag_filter: Optional TagFilter to filter by TAG column values.
        :param batch_size: <= 0 for row-by-row mode; > 0 for batch (TsBlock) mode.
        :param field_filter: Optional FieldFilter to filter by FIELD column
            values. The predicate is pushed down natively and disables the
            prepared-series cache for this query.
        :raises InvalidArgumentError: if column_names is empty.
        :raises ValueError: if field_filter exceeds the 512-level height limit.
        :return: query result handler.
        """
        cdef ResultSet result
        cdef TagFilterHandle c_tag_filter = NULL
        cdef FieldFilterHandle c_field_filter = NULL
        cdef ResultSetPy pyresult
        # len() rather than truthiness so numpy arrays / pandas Index work;
        # materialise once so unsized iterables (generators) keep working.
        column_names = list(column_names)
        if len(column_names) == 0:
            raise InvalidArgumentError(
                context="column_names must not be empty")
        if (self._prepared_query_cache_size > 0 and batch_size > 0
                and 0 < len(column_names) < _PREPARED_CACHE_MAX_COLUMNS
                and tag_filter is not None and field_filter is None):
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
        pyresult = ResultSetPy(self)
        if tag_filter is not None:
            c_tag_filter = self._build_c_tag_filter(table_name.lower(), tag_filter)
        pyresult._tag_filter_handle = c_tag_filter
        if field_filter is not None:
            c_field_filter = self._build_c_field_filter(
                table_name.lower(), field_filter, 0)
        pyresult._field_filter_handle = c_field_filter
        if field_filter is not None:
            result = tsfile_query_table_with_filters_c(
                self.reader, table_name.lower(),
                [column_name.lower() for column_name in column_names],
                start_time, end_time, 0, -1, c_tag_filter, c_field_filter,
                batch_size)
        elif batch_size <= 0:
            result = tsfile_reader_query_table_with_tag_filter_c(
                self.reader, table_name.lower(),
                [column_name.lower() for column_name in column_names],
                start_time, end_time, c_tag_filter, batch_size)
        else:
            result = tsfile_reader_query_table_batch_c(
                self.reader, table_name.lower(),
                [column_name.lower() for column_name in column_names],
                start_time, end_time, c_tag_filter, batch_size)
        pyresult.init_c(result, table_name)
        self.activate_result_set_list.add(pyresult)
        return pyresult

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
        table = table_name.lower()
        column = column_name.lower()
        if tag_filter is not None:
            c_tag_filter = self._build_c_tag_filter(table, tag_filter)
        try:
            prepared = tsfile_reader_prepare_table_series_c(
                self.reader, table, column, c_tag_filter)
        finally:
            if c_tag_filter != NULL:
                tsfile_tag_filter_free(c_tag_filter)
        py_prepared = PreparedSeriesPy()
        py_prepared.init_c(prepared)
        return py_prepared

    def prepared_query_cache_size(self):
        """Return the number of prepared table queries currently cached."""
        return len(self._prepared_query_cache)

    def clear_prepared_query_cache(self):
        """Drop every cached prepared table query."""
        # Clearing drops the cache's references; native handles are released
        # when no in-flight query borrows them anymore.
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

    cdef TagFilterHandle _build_c_tag_filter(self, str table_name, object tag_filter):
        """Recursively build C TagFilterHandle from Python TagFilter tree."""
        cdef ErrorCode code = 0
        cdef TagFilterHandle handle = NULL
        cdef TagFilterHandle left = NULL
        cdef TagFilterHandle right = NULL
        cdef TagFilterHandle inner = NULL
        cdef bytes table_bytes
        cdef bytes col_bytes
        cdef bytes val_bytes
        cdef bytes lower_bytes
        cdef bytes upper_bytes

        if isinstance(tag_filter, ComparisonTagFilter):
            table_bytes = table_name.encode('utf-8')
            col_bytes = tag_filter.column_name.encode('utf-8')
            val_bytes = tag_filter.value.encode('utf-8')
            handle = tsfile_tag_filter_create(
                self.reader, <const char*>table_bytes,
                <const char*>col_bytes, <const char*>val_bytes,
                <TagFilterOp>tag_filter.op, &code)
            check_error(code)
            return handle
        elif isinstance(tag_filter, BetweenTagFilter):
            table_bytes = table_name.encode('utf-8')
            col_bytes = tag_filter.column_name.encode('utf-8')
            lower_bytes = tag_filter.lower.encode('utf-8')
            upper_bytes = tag_filter.upper.encode('utf-8')
            handle = tsfile_tag_filter_between(
                self.reader, <const char*>table_bytes,
                <const char*>col_bytes, <const char*>lower_bytes,
                <const char*>upper_bytes, tag_filter.is_not, &code)
            check_error(code)
            return handle
        elif isinstance(tag_filter, AndTagFilter):
            try:
                left = self._build_c_tag_filter(table_name, tag_filter.left)
                right = self._build_c_tag_filter(table_name, tag_filter.right)
                handle = tsfile_tag_filter_and(left, right)
                if handle == NULL:
                    raise MemoryError("Unable to allocate compound tag filter")
                # The compound filter now owns both children.
                left = NULL
                right = NULL
                return handle
            finally:
                tsfile_tag_filter_free(left)
                tsfile_tag_filter_free(right)
        elif isinstance(tag_filter, OrTagFilter):
            try:
                left = self._build_c_tag_filter(table_name, tag_filter.left)
                right = self._build_c_tag_filter(table_name, tag_filter.right)
                handle = tsfile_tag_filter_or(left, right)
                if handle == NULL:
                    raise MemoryError("Unable to allocate compound tag filter")
                # The compound filter now owns both children.
                left = NULL
                right = NULL
                return handle
            finally:
                tsfile_tag_filter_free(left)
                tsfile_tag_filter_free(right)
        elif isinstance(tag_filter, NotTagFilter):
            try:
                inner = self._build_c_tag_filter(table_name, tag_filter.filter)
                handle = tsfile_tag_filter_not(inner)
                if handle == NULL:
                    raise MemoryError("Unable to allocate compound tag filter")
                inner = NULL
                return handle
            finally:
                tsfile_tag_filter_free(inner)
        else:
            raise TypeError(f"Unknown tag filter type: {type(tag_filter)}")

    cdef FieldFilterHandle _build_c_field_filter(self, str table_name, object field_filter, int depth):
        """Recursively build a C FieldFilterHandle from a Python FieldFilter tree.

        The native composition helpers take ownership of their inputs, so every
        intermediate handle is handed over and cleared here; only the returned
        handle is transferred to the caller.
        """
        cdef FieldFilterHandle handle = NULL
        cdef FieldFilterHandle left = NULL
        cdef FieldFilterHandle right = NULL
        cdef FieldFilterHandle inner = NULL
        cdef FieldFilterHandle out = NULL
        cdef object inner_filter = None
        cdef int inverted = 0
        cdef bytes table_bytes
        cdef bytes col_bytes

        if depth >= _MAX_FIELD_FILTER_DEPTH:
            raise ValueError(
                f"FIELD filter tree exceeds the maximum depth of "
                f"{_MAX_FIELD_FILTER_DEPTH}")

        table_bytes = table_name.encode('utf-8')
        if isinstance(field_filter, ComparisonFieldFilter):
            col_bytes = field_filter.column_name.encode('utf-8')
            return _make_field_comparison(
                self.reader, table_bytes, col_bytes, field_filter.op,
                field_filter.value, field_filter.value_type)
        elif isinstance(field_filter, BetweenFieldFilter):
            # BETWEEN expands to a native AND of two comparisons, one level
            # deeper than this node, so charge the extra level here.
            if depth + 1 >= _MAX_FIELD_FILTER_DEPTH:
                raise ValueError(
                    f"FIELD filter tree exceeds the maximum depth of "
                    f"{_MAX_FIELD_FILTER_DEPTH}")
            col_bytes = field_filter.column_name.encode('utf-8')
            try:
                left = _make_field_comparison(
                    self.reader, table_bytes, col_bytes,
                    ComparisonFieldFilter.GTEQ,
                    field_filter.lower, field_filter.lower_type)
                right = _make_field_comparison(
                    self.reader, table_bytes, col_bytes,
                    ComparisonFieldFilter.LTEQ,
                    field_filter.upper, field_filter.upper_type)
                handle = tsfile_field_filter_and(left, right)
                left = NULL
                right = NULL
                if handle == NULL:
                    raise MemoryError("Unable to allocate BETWEEN field filter")
                if field_filter.is_not:
                    out = tsfile_field_filter_not(handle)
                    handle = NULL
                    if out == NULL:
                        raise MemoryError(
                            "Unable to allocate NOT BETWEEN field filter")
                else:
                    out = handle
                    handle = NULL
                return out
            finally:
                tsfile_field_filter_free(left)
                tsfile_field_filter_free(right)
                tsfile_field_filter_free(handle)
        elif isinstance(field_filter, AndFieldFilter):
            try:
                left = self._build_c_field_filter(
                    table_name, field_filter.left, depth + 1)
                right = self._build_c_field_filter(
                    table_name, field_filter.right, depth + 1)
                out = tsfile_field_filter_and(left, right)
                left = NULL
                right = NULL
                if out == NULL:
                    raise MemoryError("Unable to allocate compound field filter")
                return out
            finally:
                tsfile_field_filter_free(left)
                tsfile_field_filter_free(right)
        elif isinstance(field_filter, OrFieldFilter):
            try:
                left = self._build_c_field_filter(
                    table_name, field_filter.left, depth + 1)
                right = self._build_c_field_filter(
                    table_name, field_filter.right, depth + 1)
                out = tsfile_field_filter_or(left, right)
                left = NULL
                right = NULL
                if out == NULL:
                    raise MemoryError("Unable to allocate compound field filter")
                return out
            finally:
                tsfile_field_filter_free(left)
                tsfile_field_filter_free(right)
        elif isinstance(field_filter, NotFieldFilter):
            # Native negation is pushed into the leaves and preserves the tree
            # height, so unwrap consecutive NOTs iteratively: no builder
            # recursion, no depth charge, and an even count cancels out.
            inverted = 0
            inner_filter = field_filter
            seen_filters = set()
            while isinstance(inner_filter, NotFieldFilter):
                if id(inner_filter) in seen_filters:
                    raise ValueError(
                        "FIELD filter tree contains a NOT cycle")
                seen_filters.add(id(inner_filter))
                inverted ^= 1
                inner_filter = inner_filter.filter
            try:
                inner = self._build_c_field_filter(
                    table_name, inner_filter, depth)
                if not inverted:
                    out = inner
                    inner = NULL
                    return out
                out = tsfile_field_filter_not(inner)
                inner = NULL
                if out == NULL:
                    raise MemoryError("Unable to allocate compound field filter")
                return out
            finally:
                tsfile_field_filter_free(inner)
        else:
            raise TypeError(f"Unknown field filter type: {type(field_filter)}")

    def query_table_on_tree(self, column_names,
                            start_time : int = INT64_MIN, end_time : int = INT64_MAX) -> ResultSetPy:
        """
        Execute a time range query on specified columns on tree structure.
        :return: query result handler.
        """
        cdef ResultSet result;
        ## No need to convert column names to lowercase, as measurement names in the tree model are case-sensitive.
        column_names = list(column_names)
        result = tsfile_reader_query_table_on_tree_c(self.reader, column_names, start_time, end_time)
        pyresult = ResultSetPy(self, True)
        pyresult.init_c(result, "root")
        self.activate_result_set_list.add(pyresult)
        return pyresult

    def query_tree_by_row(self, device_ids, measurement_names,
                           offset : int = 0, limit : int = -1) -> ResultSetPy:
        """
        Execute tree-model query by row with offset/limit.
        """
        device_ids = list(device_ids)
        measurement_names = list(measurement_names)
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

    def query_table_by_row(self, table_name : str, column_names,
                             offset : int = 0, limit : int = -1,
                             tag_filter = None, batch_size : int = 0,
                             field_filter = None
                             ) -> ResultSetPy:
        """
        Execute table-model query by row with offset/limit.

        :param offset: Number of leading accepted rows to skip (>= 0).
        :param tag_filter: Optional TagFilter to filter by TAG column values.
        :param field_filter: Optional FieldFilter to filter by FIELD column
            values, pushed down natively. OFFSET/LIMIT count accepted rows.
        :raises InvalidArgumentError: if column_names is empty or offset is
            negative.
        :raises ValueError: if field_filter exceeds the 512-level height
            limit.
        """
        cdef ResultSet result
        cdef TagFilterHandle c_tag_filter = NULL
        cdef FieldFilterHandle c_field_filter = NULL
        pyresult = ResultSetPy(self)
        # len() rather than truthiness so numpy arrays / pandas Index work;
        # materialise once so unsized iterables (generators) keep working.
        column_names = list(column_names)
        if len(column_names) == 0:
            raise InvalidArgumentError(
                context="column_names must not be empty")
        if offset < 0:
            raise InvalidArgumentError(
                context=f"offset must be >= 0, got {offset}")
        if tag_filter is not None:
            c_tag_filter = self._build_c_tag_filter(table_name.lower(), tag_filter)
        pyresult._tag_filter_handle = c_tag_filter
        if field_filter is not None:
            c_field_filter = self._build_c_field_filter(
                table_name.lower(), field_filter, 0)
        pyresult._field_filter_handle = c_field_filter
        if field_filter is not None:
            result = tsfile_reader_query_table_by_row_with_filters_c(
                self.reader, table_name.lower(),
                [column_name.lower() for column_name in column_names],
                offset, limit, c_tag_filter, c_field_filter, batch_size)
        else:
            result = tsfile_reader_query_table_by_row_c(self.reader, table_name.lower(),
                                                          [column_name.lower() for column_name in column_names],
                                                          offset, limit, c_tag_filter, batch_size)
        pyresult.init_c(result, table_name)
        self.activate_result_set_list.add(pyresult)
        return pyresult

    def query_timeseries(self, device_name : str, sensor_list, start_time : int = 0,
                         end_time : int = 0) -> ResultSetPy:
        """
        Execute a time range query on a specify device.
        """
        cdef ResultSet result;
        sensor_list = list(sensor_list)
        result = tsfile_reader_query_paths_c(self.reader, device_name, sensor_list, start_time, end_time)
        pyresult = ResultSetPy(self, True)
        pyresult.init_c(result, device_name)
        self.activate_result_set_list.add(pyresult)
        return pyresult

    def prepare_series(self, locator, PreparedSeriesPy time_owner=None,
                       bint trust_index=False) -> PreparedSeriesPy:
        """Prepare a locator, optionally skipping source generation checks."""
        if len(locator) != 11:
            raise ValueError("prepared locator must contain exactly 11 fields")
        cdef PreparedSeriesHandle prepared = NULL
        if time_owner is None:
            prepared = tsfile_reader_prepare_series_c(self.reader, locator, trust_index)
        else:
            if time_owner.prepared == NULL:
                raise RuntimeError("PreparedSeries time owner is closed")
            prepared = tsfile_reader_prepare_series_with_time_owner_c(
                self.reader, locator, time_owner.prepared, trust_index)
        py_prepared = PreparedSeriesPy()
        py_prepared.init_c(prepared)
        return py_prepared

    def query_prepared(self, PreparedSeriesPy prepared,
                       start_time : int = INT64_MIN,
                       end_time : int = INT64_MAX,
                       offset : int = 0, limit : int = -1,
                       block_rows : int = 0) -> ResultSetPy:
        """Query a prepared series.

        ``block_rows`` bounds each returned TsBlock; 0 keeps the native
        default capacity. It does not limit the number of rows returned.
        """
        if prepared.prepared == NULL:
            raise RuntimeError("PreparedSeries is closed")
        cdef ResultSet result
        if block_rows > 0:
            result = tsfile_reader_query_prepared_ex_c(
                self.reader, prepared.prepared, start_time, end_time, offset,
                limit, block_rows)
        else:
            result = tsfile_reader_query_prepared_c(
                self.reader, prepared.prepared, start_time, end_time, offset,
                limit)
        pyresult = ResultSetPy(self, True)
        pyresult.init_c(result, "prepared")
        self.activate_result_set_list.add(pyresult)
        return pyresult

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
        cdef PreparedSeriesHandle* handles = NULL
        cdef ResultSet result = NULL
        cdef ErrorCode code = 0
        cdef int64_t c_start_time = start_time
        cdef int64_t c_end_time = end_time
        cdef int c_offset = offset
        cdef int c_limit = limit
        cdef uint32_t c_block_rows = block_rows if block_rows > 0 else 0
        if count <= 0:
            raise ValueError("prepared_list must not be empty")
        handles = <PreparedSeriesHandle*>malloc(
            count * sizeof(PreparedSeriesHandle))
        if handles == NULL:
            raise MemoryError()
        try:
            for i in range(count):
                prepared = prepared_list[i]
                if prepared.prepared == NULL:
                    raise RuntimeError("PreparedSeries is closed")
                handles[i] = prepared.prepared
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
        self.activate_result_set_list.add(pyresult)
        return pyresult

    def notify_result_set_discard(self, result_set: ResultSetPy):
        """
        Remove activate result set from activate_result_set_list, called when a result set close.
        :param result_set:
        :return:
        """
        self.activate_result_set_list.discard(result_set)

    def get_table_schema(self, table_name : str):
        """
        Get table's schema with specify table name.
        """
        return get_table_schema(self.reader, table_name)

    def get_all_table_schemas(self):
        """
        Get all tables schemas
        """
        return get_all_table_schema(self.reader)

    def get_all_timeseries_schemas(self):
        """
        Get all timeseries schemas
        """
        return get_all_timeseries_schema(self.reader)

    def get_all_devices(self) -> List[DeviceID]:
        """
        Return all devices (path, table name, segments) as
        :class:`tsfile.schema.DeviceID`. NULL C fields become None.
        """
        return reader_get_all_devices_c(self.reader)

    def get_timeseries_metadata(
            self, device_ids: Optional[List] = None
    ) -> Dict[tuple, DeviceTimeseriesMetadataGroup]:
        """
        Return map device-segments-tuple -> :class:`tsfile.schema.DeviceTimeseriesMetadataGroup`
        (table name, segments, and list of :class:`tsfile.schema.TimeseriesMetadata`).

        The key is the device's full segment tuple (a null tag is ``None``), not
        the dotted path string, so a real null tag and the literal string
        ``"null"`` map to distinct entries instead of colliding.

        ``device_ids is None``: all devices. ``device_ids == []``: empty map.
        Non-empty list restricts to those devices (only existing devices appear).
        """
        return reader_get_timeseries_metadata_c(self.reader, device_ids)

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

        cdef ErrorCode err_code
        err_code = tsfile_reader_close(self.reader)
        check_error(err_code)
        self.reader = NULL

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
