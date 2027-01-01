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

import pandas
import pyarrow as pa

from tsfile.row_record import RowRecord
from tsfile.schema import TableSchema as TableSchemaPy
from tsfile.schema import TimeseriesSchema as TimeseriesSchemaPy, DeviceSchema as DeviceSchemaPy
from tsfile.tablet import Tablet as TabletPy
from libc.string cimport memset
from libc.stdint cimport uint32_t, uint8_t, uintptr_t
cimport numpy as cnp
from cpython.bytearray cimport PyByteArray_Check
from cpython.bytes cimport PyBytes_AsStringAndSize, PyBytes_Check
from cpython.ref cimport PyObject
from .tsfile_cpp cimport *
from .tsfile_py_cpp cimport *

cdef extern from "python_random_access_write_file.h":
    TsFileWriter create_tsfile_writer_from_python_file(
        PyObject* target, uint64_t memory_threshold,
        int32_t* error_code) except? NULL
    const char* python_random_access_write_file_last_error()

#cython: language_level=3

def _valid_blob_values(cnp.ndarray[object, ndim=1] values not None,
                       const unsigned char[:] missing):
    """Arrow binary also accepts strings. Check mixed objects before conversion."""
    cdef Py_ssize_t i
    if values.shape[0] != missing.shape[0]:
        raise ValueError("Invalid BLOB mask length")
    for i in range(values.shape[0]):
        if not missing[i] and not (PyBytes_Check(values[i]) or PyByteArray_Check(values[i])):
            return False
    return True


cdef class TsFileWriterPy:
    cdef TsFileWriter writer
    cdef bint from_file_object

    def __init__(self, pathname, memory_threshold: int = 128 * 1024 * 1024,
                 allow_non_decreasing_timestamps: bool = False):
        """
        Initialize from a str/bytes/PathLike path, or a writable binary file
        object for fsspec-style remote targets. File objects must support
        write/tell; existing content is discarded when the target is seekable
        (a fresh file object simply starts empty).
        """
        self.writer = NULL
        self.from_file_object = False
        set_allow_non_decreasing_timestamps(
            <bint> allow_non_decreasing_timestamps)
        cdef ErrorCode error_code = 0
        if isinstance(pathname, (str, bytes, os.PathLike)):
            self.writer = tsfile_writer_new_c(pathname, memory_threshold)
            return
        self.from_file_object = True
        self.writer = create_tsfile_writer_from_python_file(
            <PyObject*> pathname, memory_threshold, &error_code)
        check_error(error_code)

    def register_timeseries(self, device_name : str, timeseries_schema : TimeseriesSchemaPy):
        """
        Register a timeseries with tsfile writer.
        device_name: device name of the timeseries
        timeseries_schema: measurement's name/datatype/encoding/compressor
        """
        cdef TimeseriesSchema * c_schema = to_c_timeseries_schema(timeseries_schema)
        cdef ErrorCode errno
        try:
            errno = tsfile_writer_register_timeseries_py_cpp(self.writer, device_name, c_schema)
            check_error(errno)
        finally:
            free_c_timeseries_schema_allocated(c_schema)

    def register_device(self, device_schema : DeviceSchemaPy):
        """
        Register a device with tsfile writer.
        device_schema: the device definition, including device_name, some measurements' schema.
        """
        cdef DeviceSchema * device_schema_c = to_c_device_schema(device_schema)
        cdef ErrorCode errno
        try:
            errno = tsfile_writer_register_device_py_cpp(self.writer, device_schema_c)
            check_error(errno)
        finally:
            free_c_device_schema_allocated(device_schema_c)

    def register_table(self, table_schema : TableSchemaPy):
        """
        Register a table with tsfile writer.
        table_schema: the table definition, include table_name, columns' schema.
        """
        cdef TableSchema * c_schema = to_c_table_schema(table_schema)
        cdef ErrorCode errno
        try:
            errno = tsfile_writer_register_table_py_cpp(self.writer, c_schema)
            check_error(errno)
        finally:
            free_c_table_schema_allocated(c_schema)

    def write_tablet(self, tablet : TabletPy):
        """
        Write a tablet into tsfile with tsfile writer.
        tablet: data collection to be inserted. Populated rows must occupy a
            contiguous prefix starting at row 0 with non-None timestamps;
            trailing rows with neither timestamp nor values are ignored.
        Currently used for writing data into a device.
        """
        cdef Tablet ctablet = to_c_tablet(tablet)
        cdef ErrorCode errno
        try:
            errno = _tsfile_writer_write_tablet(self.writer, ctablet)
            check_error(errno)
        finally:
            free_c_tablet(ctablet)

    def write_dataframe(self, target_table: str, dataframe: pandas.DataFrame, tableschema: TableSchemaPy):
        cdef Tablet ctablet = dataframe_to_c_tablet(target_table, dataframe, tableschema)
        cdef ErrorCode errno
        try:
            errno = _tsfile_writer_write_table(self.writer, ctablet)
            check_error(errno)
        finally:
            free_c_tablet(ctablet)

    def write_row_record(self, record : RowRecord):
        """
        Write a record into tsfile with tsfile writer.
        record: timestamp and data collection
        Currently used for writing a row data into a device.
        """
        cdef TsRecord record_c = to_c_record(record)
        cdef ErrorCode errno
        try:
            errno = _tsfile_writer_write_ts_record(self.writer, record_c)
            check_error(errno)
        finally:
            free_c_row_record(record_c)

    def write_table(self, tablet : TabletPy):
        """
        Write a tablet data into a table in tsfile writer.
        Populated rows must occupy a contiguous prefix starting at row 0 with
        non-None timestamps; trailing rows with neither timestamp nor values
        are ignored.
        Currently used for writing data into table.
        """
        cdef Tablet ctablet = to_c_tablet(tablet)
        cdef ErrorCode errno
        try:
            errno = _tsfile_writer_write_table(self.writer, ctablet)
            check_error(errno)
        finally:
            free_c_tablet(ctablet)

    def write_arrow_batch(self, table_name: str, data, time_col_index: int = -1):
        """
        Write an Arrow RecordBatch or Table into tsfile using Arrow C Data
        Interface for efficient batch writing without Python-level row loops.
        table_name: target table name (must be registered)
        data: pyarrow.RecordBatch or pyarrow.Table
        time_col_index: index of the time column in the Arrow schema.
            >= 0: use the specified column as the time column.
            <  0: auto-detect by Arrow timestamp type (default).
        """
        if isinstance(data, pa.Table):
            data = data.combine_chunks().to_batches()
            if not data:
                return
            data = data[0]

        cdef ArrowArray arrow_array
        cdef ArrowSchema arrow_schema
        cdef ErrorCode errno
        memset(&arrow_array, 0, sizeof(ArrowArray))
        memset(&arrow_schema, 0, sizeof(ArrowSchema))

        cdef uintptr_t array_ptr = <uintptr_t>&arrow_array
        cdef uintptr_t schema_ptr = <uintptr_t>&arrow_schema
        data._export_to_c(array_ptr, schema_ptr)

        cdef bytes tname = table_name.lower().encode('utf-8')
        try:
            errno = _tsfile_writer_write_arrow_table(
                self.writer, tname, &arrow_array, &arrow_schema, time_col_index)
            check_error(errno)
        finally:
            if arrow_array.release != NULL:
                arrow_array.release(&arrow_array)
            if arrow_schema.release != NULL:
                arrow_schema.release(&arrow_schema)

    def add_tsfile_property(self, key: str, value: bytes):
        """
        Add or replace a binary file-level property while the writer is open.

        ``value`` must be ``bytes``. The data is copied immediately, and a
        later call with the same key replaces the previous value.
        """
        if not isinstance(key, str):
            raise TypeError("TsFile property key must be str")
        if type(value) is not bytes:
            raise TypeError("TsFile property value must be bytes")
        if self.writer == NULL:
            check_error(RET_FILE_WRITE_ERR, b"TsFile writer is closed")

        cdef bytes encoded_key = key.encode('utf-8')
        cdef char * value_ptr = NULL
        cdef Py_ssize_t value_len = 0
        cdef ErrorCode errno
        if len(encoded_key) > 0x7FFFFFFF:
            raise OverflowError("TsFile property key is too large")
        if PyBytes_AsStringAndSize(value, &value_ptr, &value_len) < 0:
            raise TypeError("TsFile property value must be bytes")
        if value_len > 0x7FFFFFFF:
            raise OverflowError("TsFile property value is too large")

        errno = _tsfile_writer_add_tsfile_property(
            self.writer,
            <const char *> encoded_key,
            <uint32_t> len(encoded_key),
            <const uint8_t *> value_ptr,
            <uint32_t> value_len,
        )
        check_error(errno)

    cpdef close(self):
        """
        Flush data and Close tsfile writer.
        """
        cdef ErrorCode errno
        if self.writer == NULL:
            return
        cdef TsFileWriter closing = self.writer
        self.writer = NULL
        errno = _tsfile_writer_close(closing)
        cdef const char* closing_context = NULL
        if self.from_file_object:
            closing_context = python_random_access_write_file_last_error()
        check_error(errno, closing_context)

    cpdef flush(self):
        """
        Flush data in memory to tsfile.
        Writer will not be closed and can still be used
        """
        cdef ErrorCode errno
        if self.writer == NULL:
            return
        errno = _tsfile_writer_flush(self.writer)
        cdef const char* flush_context = NULL
        if self.from_file_object:
            flush_context = python_random_access_write_file_last_error()
        check_error(errno, flush_context)

    def __dealloc__(self):
        try:
            self.close()
        except Exception:
            pass

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()
