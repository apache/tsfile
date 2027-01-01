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
from libc.stdint cimport uint16_t, uint32_t, int32_t, int64_t, uint64_t, uint8_t
from libcpp cimport bool as cppbool

ctypedef int32_t ErrorCode

cdef extern from "cwrapper/errno_define_c.h":
    enum:
        RET_OK
        RET_NO_MORE_DATA
        RET_FILE_WRITE_ERR

# import symbols from tsfile_cwrapper.h
cdef extern from "cwrapper/tsfile_cwrapper.h":
    # common
    ctypedef int64_t timestamp

    # reader and writer etc
    ctypedef void * TsFileReader
    ctypedef void * TsFileWriter
    ctypedef void * Tablet
    ctypedef void * TsRecord
    ctypedef void * ResultSet
    ctypedef void * PreparedSeriesHandle

    # enum types
    ctypedef enum TSDataType:
        TS_DATATYPE_BOOLEAN = 0
        TS_DATATYPE_INT32 = 1
        TS_DATATYPE_INT64 = 2
        TS_DATATYPE_FLOAT = 3
        TS_DATATYPE_DOUBLE = 4
        TS_DATATYPE_TEXT = 5
        TS_DATATYPE_VECTOR = 6
        TS_DATATYPE_TIMESTAMP = 8
        TS_DATATYPE_DATE = 9
        TS_DATATYPE_BLOB = 10
        TS_DATATYPE_STRING = 11
        TS_DATATYPE_NULL_TYPE = 254
        TS_DATATYPE_INVALID = 255

    ctypedef enum TSEncoding:
        TS_ENCODING_PLAIN = 0,
        TS_ENCODING_DICTIONARY = 1,
        TS_ENCODING_RLE = 2,
        TS_ENCODING_DIFF = 3,
        TS_ENCODING_TS_2DIFF = 4,
        TS_ENCODING_BITMAP = 5,
        TS_ENCODING_GORILLA_V1 = 6,
        TS_ENCODING_REGULAR = 7,
        TS_ENCODING_GORILLA = 8,
        TS_ENCODING_ZIGZAG = 9,
        TS_ENCODING_FREQ = 10,
        TS_ENCODING_CHIMP = 11,
        TS_ENCODING_SPRINTZ = 12,
        TS_ENCODING_RLBE = 13,
        TS_ENCODING_CAMEL = 14,
        TS_ENCODING_ALP = 15,
        TS_ENCODING_DBP = 16,
        TS_ENCODING_FASTPFOR = 17,
        TS_ENCODING_LECO = 18,
        TS_ENCODING_SIMPLE8B = 19,
        TS_ENCODING_SVB = 20,
        TS_ENCODING_BUFF = 21,
        TS_ENCODING_CORAD = 22,
        TS_ENCODING_ELF = 23,
        TS_ENCODING_ELF_PLUS = 24,
        TS_ENCODING_FPC = 25,
        TS_ENCODING_PFPC = 26,
        TS_ENCODING_FPCMP_R = 27,
        TS_ENCODING_FPCMP_S = 28,
        TS_ENCODING_FPZIP = 29,
        TS_ENCODING_SPDP = 30,
        TS_ENCODING_PONGO = 31,
        TS_ENCODING_BOS = 32,
        TS_ENCODING_RANS8_NATIVE = 33,
        TS_ENCODING_INVALID = 255

    ctypedef enum CompressionType:
        TS_COMPRESSION_UNCOMPRESSED = 0,
        TS_COMPRESSION_SNAPPY = 1,
        TS_COMPRESSION_GZIP = 2,
        TS_COMPRESSION_LZO = 3,
        TS_COMPRESSION_SDT = 4,
        TS_COMPRESSION_PAA = 5,
        TS_COMPRESSION_PLA = 6,
        TS_COMPRESSION_LZ4 = 7,
        TS_COMPRESSION_ZSTD = 8,
        TS_COMPRESSION_LZMA2 = 9,
        TS_COMPRESSION_INVALID = 255

    ctypedef enum TsFileReadBackend:
        TSFILE_READ_BACKEND_AUTO = 0
        TSFILE_READ_BACKEND_MMAP = 1
        TSFILE_READ_BACKEND_PREAD = 2

    ctypedef enum ColumnCategory:
        TAG = 0,
        FIELD = 1,
        ATTRIBUTE = 2,
        TIME = 3


    # struct types
    ctypedef struct ColumnSchema:
        char * column_name
        TSDataType data_type
        ColumnCategory column_category

    ctypedef struct TableSchema:
        char * table_name
        ColumnSchema * column_schemas
        int column_num

    ctypedef struct TimeseriesSchema:
        char * timeseries_name
        TSDataType data_type
        TSEncoding encoding
        CompressionType compression

    ctypedef struct DeviceSchema:
        char * device_name
        TimeseriesSchema * timeseries_schema
        int timeseries_num

    ctypedef struct TsFileStatisticBase:
        bint has_statistic
        TSDataType type
        int32_t row_count
        int64_t start_time
        int64_t end_time

    ctypedef struct TsFileBoolStatistic:
        TsFileStatisticBase base
        double sum
        bint first_bool
        bint last_bool

    ctypedef struct TsFileIntStatistic:
        TsFileStatisticBase base
        double sum
        int64_t min_int64
        int64_t max_int64
        int64_t first_int64
        int64_t last_int64

    ctypedef struct TsFileFloatStatistic:
        TsFileStatisticBase base
        double sum
        double min_float64
        double max_float64
        double first_float64
        double last_float64

    ctypedef struct TsFileStringStatistic:
        TsFileStatisticBase base
        char* str_min
        char* str_max
        char* str_first
        char* str_last

    ctypedef struct TsFileTextStatistic:
        TsFileStatisticBase base
        char* str_first
        char* str_last

    ctypedef union TimeseriesStatisticUnion:
        TsFileBoolStatistic bool_s
        TsFileIntStatistic int_s
        TsFileFloatStatistic float_s
        TsFileStringStatistic string_s
        TsFileTextStatistic text_s

    ctypedef struct TimeseriesStatistic:
        TimeseriesStatisticUnion u

    ctypedef struct TimeseriesMetadata:
        char * measurement_name
        TSDataType data_type
        int32_t chunk_meta_count
        TimeseriesStatistic statistic
        TimeseriesStatistic timeline_statistic
        uint64_t value_metadata_offset
        uint32_t value_metadata_length
        uint64_t time_metadata_offset
        uint32_t time_metadata_length
        uint32_t time_chunk_meta_count
        uint16_t layout
        uint16_t locator_flags

    ctypedef struct DeviceID:
        char * path
        char * table_name
        uint32_t segment_count
        char ** segments

    ctypedef struct DeviceTimeseriesMetadataEntry:
        DeviceID device
        TimeseriesMetadata * timeseries
        uint32_t timeseries_count

    ctypedef struct DeviceTimeseriesMetadataMap:
        DeviceTimeseriesMetadataEntry * entries
        uint32_t device_count

    ctypedef struct TsFileProperty:
        char * key
        uint32_t key_len
        uint8_t * value
        uint32_t value_len
        bint is_null

    ctypedef struct ResultSetMetaData:
        char** column_names
        TSDataType * data_types
        int column_num

    ctypedef struct TsFilePreparedLocator:
        uint64_t mapped_index_identity
        uint32_t file_id
        uint64_t file_size
        uint64_t file_fingerprint
        uint32_t locator_id
        uint16_t layout
        uint16_t flags
        uint64_t value_metadata_offset
        uint32_t value_metadata_length
        uint64_t time_metadata_offset
        uint32_t time_metadata_length

    # Function Declarations

    ErrorCode tsfile_set_file_read_backend(int32_t backend)
    TsFileReadBackend tsfile_get_file_read_backend()
    ErrorCode tsfile_set_parallel_read_enabled(int32_t enabled)
    int tsfile_get_parallel_read_enabled()
    ErrorCode tsfile_set_parallel_write_enabled(int32_t enabled)
    int tsfile_get_parallel_write_enabled()
    ErrorCode tsfile_set_thread_count(int32_t count)
    int32_t tsfile_get_thread_count()

    ctypedef void * ExpressionHandle
    ctypedef ExpressionHandle TagFilterHandle

    # reader：new and close
    TsFileReader tsfile_reader_new(const char * pathname, ErrorCode * err_code);
    ErrorCode tsfile_reader_close(TsFileReader reader)

    # writer： new and close
    TsFileWriter _tsfile_writer_new(const char * pathname, uint64_t memory_threshold,
                                    ErrorCode * err_code);
    ErrorCode _tsfile_writer_close(TsFileWriter writer);

    # writer : flush
    ErrorCode _tsfile_writer_flush(TsFileWriter writer);
    ErrorCode _tsfile_writer_add_tsfile_property(
        TsFileWriter writer, const char * key, uint32_t key_len,
        const uint8_t * value, uint32_t value_len);

    # writer : register table, device and timeseries
    ErrorCode _tsfile_writer_register_table(TsFileWriter writer, TableSchema * schema);
    ErrorCode _tsfile_writer_register_timeseries(TsFileWriter writer,
                                                 const char * device_id,
                                                 const TimeseriesSchema * schema);
    ErrorCode _tsfile_writer_register_device(TsFileWriter writer,
                                             const DeviceSchema * device_schema);

    # writer : write tablet data and flush
    ErrorCode _tsfile_writer_write_tablet(TsFileWriter writer, Tablet tablet);
    ErrorCode _tsfile_writer_write_table(TsFileWriter writer, Tablet tablet);
    ErrorCode _tsfile_writer_write_ts_record(TsFileWriter writer, TsRecord record);
    # tablet : new and add timestamp/value into tablet 
    Tablet _tablet_new_with_target_name(const char * device_id,
                                        char** column_name_list,
                                        TSDataType * data_types,
                                        int column_num, int max_rows);

    Tablet tablet_new(char** column_name_list, TSDataType* data_types,
                  uint32_t column_num, uint32_t max_rows, ErrorCode* err_code);

    ErrorCode tablet_add_timestamp(Tablet tablet, uint32_t row_index, int64_t timestamp);
    ErrorCode tablet_add_value_by_index_int64_t(Tablet tablet, uint32_t row_index, uint32_t column_index,
                                                int64_t value);
    ErrorCode tablet_add_value_by_index_int32_t(Tablet tablet, uint32_t row_index, uint32_t column_index,
                                                int32_t value);
    ErrorCode tablet_add_value_by_index_double(Tablet tablet, uint32_t row_index, uint32_t column_index, double value);
    ErrorCode tablet_add_value_by_index_float(Tablet tablet, uint32_t row_index, uint32_t column_index, float value);
    ErrorCode tablet_add_value_by_index_bool(Tablet tablet, uint32_t row_index, uint32_t column_index, bint value);
    ErrorCode tablet_add_value_by_index_string_with_len(Tablet tablet,
                                                uint32_t row_index,
                                                uint32_t column_index,
                                                const char* value, int value_len)

    void free_tablet(Tablet * tablet);

    # row_record
    TsRecord _ts_record_new(const char * device_id, int64_t timestamp, int timeseries_num);
    ErrorCode _insert_data_into_ts_record_by_name_int32_t(TsRecord data, const char *measurement_name,
                                                          const int32_t value);
    ErrorCode _insert_data_into_ts_record_by_name_int64_t(TsRecord data, const char *measurement_name,
                                                          const int64_t value);
    ErrorCode _insert_data_into_ts_record_by_name_float(TsRecord data, const char *measurement_name, const float value);
    ErrorCode _insert_data_into_ts_record_by_name_double(TsRecord data, const char *measurement_name,
                                                         const double value);
    ErrorCode _insert_data_into_ts_record_by_name_bool(TsRecord data, const char *measurement_name, const  bint value);
    ErrorCode _insert_data_into_ts_record_by_name_string_with_len(TsRecord data, const char *measurement_name,
                                                                  const char *value,
                                                                  const uint32_t value_len);
    void _free_tsfile_ts_record(TsRecord * record);

    # resulSet : query data from tsfile reader
    ResultSet tsfile_query_table(TsFileReader reader,
                                 const char * table_name,
                                 const char** columns, uint32_t column_num,
                                 int64_t start_time, int64_t end_time, ErrorCode *err_code)

    PreparedSeriesHandle tsfile_reader_prepare_series(
        TsFileReader reader, const TsFilePreparedLocator * locator,
        bint trust_index, ErrorCode * err_code) nogil
    PreparedSeriesHandle tsfile_reader_prepare_series_with_time_owner(
        TsFileReader reader, const TsFilePreparedLocator * locator,
        PreparedSeriesHandle aligned_time_owner, bint trust_index,
        ErrorCode * err_code) nogil
    PreparedSeriesHandle tsfile_reader_prepare_table_series(
        TsFileReader reader, const char * table_name, const char * column_name,
        TagFilterHandle tag_filter, ErrorCode * err_code) nogil
    void tsfile_prepared_series_free(PreparedSeriesHandle prepared)
    ResultSet tsfile_reader_query_prepared(
        TsFileReader reader, PreparedSeriesHandle prepared,
        int64_t start_time, int64_t end_time, int offset, int limit,
        ErrorCode * err_code) nogil
    ResultSet tsfile_reader_query_prepared_ex(
        TsFileReader reader, PreparedSeriesHandle prepared,
        int64_t start_time, int64_t end_time, int offset, int limit,
        uint32_t block_rows, ErrorCode * err_code) nogil
    ResultSet tsfile_reader_query_prepared_multi(
        TsFileReader reader, const PreparedSeriesHandle * prepared,
        uint32_t prepared_count, int64_t start_time, int64_t end_time,
        int offset, int limit, ErrorCode * err_code) nogil
    ResultSet tsfile_reader_query_prepared_multi_ex(
        TsFileReader reader, const PreparedSeriesHandle * prepared,
        uint32_t prepared_count, int64_t start_time, int64_t end_time,
        int offset, int limit, uint32_t block_rows,
        ErrorCode * err_code) nogil

    ResultSet tsfile_query_table_on_tree(TsFileReader reader,
                         char** columns, uint32_t column_num,
                         int64_t start_time, int64_t end_time,
                         ErrorCode* err_code);

    ResultSet tsfile_query_table_on_tree_batch(TsFileReader reader,
                         char** columns, uint32_t column_num,
                         int64_t start_time, int64_t end_time,
                         int batch_size, ErrorCode* err_code);

    ResultSet tsfile_reader_query_tree_by_row(TsFileReader reader,
                                              char** device_ids,
                                              int device_ids_len,
                                              char** measurement_names,
                                              int measurement_names_len,
                                              int offset, int limit,
                                              ErrorCode* err_code);

    ResultSet tsfile_reader_query_table_by_row(TsFileReader reader,
                                                const char* table_name,
                                                char** column_names,
                                                int column_names_len,
                                                int offset, int limit,
                                               TagFilterHandle tag_filter,
                                               int batch_size,
                                               ErrorCode* err_code);

    ResultSet tsfile_query_table_batch(TsFileReader reader,
                                       const char * table_name,
                                       char** columns, uint32_t column_num,
                                       int64_t start_time, int64_t end_time,
                                       TagFilterHandle tag_filter,
                                       int batch_size, ErrorCode* err_code);

    ResultSet _tsfile_reader_query_device(TsFileReader reader,
                                          const char *device_name,
                                          char ** sensor_name, uint32_t sensor_num,
                                          int64_t start_time, int64_t end_time, ErrorCode *err_code)

    TableSchema tsfile_reader_get_table_schema(TsFileReader reader,
                                               const char * table_name);

    TableSchema * tsfile_reader_get_all_table_schemas(TsFileReader reader,
                                                      uint32_t * size);
    TableSchema * tsfile_reader_get_all_table_schemas_with_error(
        TsFileReader reader, uint32_t * size, ErrorCode * error_code);
    DeviceSchema * tsfile_reader_get_all_timeseries_schemas(TsFileReader reader,
                                                            uint32_t * size);

    ErrorCode tsfile_reader_get_table_schema_checked(
        TsFileReader reader, const char * table_name, TableSchema * out_schema);
    ErrorCode tsfile_reader_get_all_timeseries_schemas_checked(
        TsFileReader reader, DeviceSchema ** out_schemas, uint32_t * out_size);

    void tsfile_device_id_free_contents(DeviceID * d)

    ErrorCode tsfile_reader_get_all_devices(TsFileReader reader,
                                            DeviceID ** out_devices,
                                            uint32_t * out_length);
    void tsfile_free_device_id_array(DeviceID * devices,
                                      uint32_t length);

    void free_table_schema(TableSchema schema);
    void free_device_schema(DeviceSchema schema);
    void tsfile_free_table_schema_array(TableSchema * schemas,
                                        uint32_t length);
    void tsfile_free_device_schema_array(DeviceSchema * schemas,
                                         uint32_t length);

    ErrorCode tsfile_reader_get_timeseries_metadata_all(
        TsFileReader reader, DeviceTimeseriesMetadataMap * out_map);
    ErrorCode tsfile_reader_get_timeseries_metadata_for_devices(
        TsFileReader reader, const DeviceID * devices, uint32_t length,
        DeviceTimeseriesMetadataMap * out_map);
    void tsfile_free_device_timeseries_metadata_map(
        DeviceTimeseriesMetadataMap * map);
    ErrorCode tsfile_reader_get_tsfile_properties(
        TsFileReader reader, TsFileProperty ** out_properties,
        uint32_t * out_length);
    void tsfile_free_tsfile_properties(TsFileProperty * properties,
                                       uint32_t length);

    ctypedef enum ExpressionOp:
        TS_OPERATOR_EQ
        TS_OPERATOR_NEQ
        TS_OPERATOR_LT
        TS_OPERATOR_LTEQ
        TS_OPERATOR_GT
        TS_OPERATOR_GTEQ
        TS_OPERATOR_REGEXP
        TS_OPERATOR_NOT_REGEXP
        TS_OPERATOR_IS_NULL
        TS_OPERATOR_IS_NOT_NULL

    ctypedef union ExpressionValue:
        cppbool boolean
        int64_t integer
        double real
        const char* string

    ctypedef struct ExpressionLiteral:
        TSDataType type
        ExpressionValue value
        size_t string_length

    ErrorCode tsfile_expression_create(const char* column, ExpressionOp op,
                                       const ExpressionLiteral* value, ExpressionHandle* out)
    ErrorCode tsfile_expression_between(const char* column, const ExpressionLiteral* lower,
                                        const ExpressionLiteral* upper, cppbool is_not,
                                        ExpressionHandle* out)
    ExpressionHandle tsfile_expression_and(ExpressionHandle left, ExpressionHandle right)
    ExpressionHandle tsfile_expression_or(ExpressionHandle left, ExpressionHandle right)
    ExpressionHandle tsfile_expression_not(ExpressionHandle child)
    void tsfile_expression_free(ExpressionHandle expression)

    ResultSet tsfile_query_table_with_filters(
        TsFileReader reader, const char* table_name, char** columns, uint32_t column_num,
        int64_t start_time, int64_t end_time, int offset, int limit,
        ExpressionHandle tag_filter, ExpressionHandle field_filter, int batch_size, ErrorCode* err_code)
    ResultSet tsfile_query_table_by_row_with_filters(
        TsFileReader reader, const char* table_name, char** columns, uint32_t column_num,
        int offset, int limit, ExpressionHandle tag_filter, ExpressionHandle field_filter,
        int batch_size, ErrorCode* err_code)

    # Legacy TAG names from the C header.
    ctypedef ExpressionOp TagFilterOp
    const TagFilterOp TAG_FILTER_EQ
    const TagFilterOp TAG_FILTER_NEQ
    const TagFilterOp TAG_FILTER_LT
    const TagFilterOp TAG_FILTER_LTEQ
    const TagFilterOp TAG_FILTER_GT
    const TagFilterOp TAG_FILTER_GTEQ
    const TagFilterOp TAG_FILTER_REGEXP
    const TagFilterOp TAG_FILTER_NOT_REGEXP
    const TagFilterOp TAG_FILTER_IS_NULL
    const TagFilterOp TAG_FILTER_IS_NOT_NULL

    TagFilterHandle tsfile_tag_filter_create(TsFileReader reader,
                                             const char* table_name,
                                             const char* column_name,
                                             const char* value,
                                             TagFilterOp op,
                                             ErrorCode* err_code)

    TagFilterHandle tsfile_tag_filter_between(TsFileReader reader,
                                              const char* table_name,
                                              const char* column_name,
                                              const char* lower,
                                              const char* upper,
                                              bint is_not,
                                              ErrorCode* err_code)

    TagFilterHandle tsfile_tag_filter_and(TagFilterHandle left,
                                          TagFilterHandle right)

    TagFilterHandle tsfile_tag_filter_or(TagFilterHandle left,
                                         TagFilterHandle right)

    TagFilterHandle tsfile_tag_filter_not(TagFilterHandle filter)

    void tsfile_tag_filter_free(TagFilterHandle filter)

    ResultSet tsfile_query_table_with_tag_filter(TsFileReader reader,
                                                  const char* table_name,
                                                  char** columns,
                                                  uint32_t column_num,
                                                  int64_t start_time,
                                                  int64_t end_time,
                                                  TagFilterHandle tag_filter,
                                                  int batch_size,
                                                  ErrorCode* err_code)

    # resultSet : get data from resultSet
    bint tsfile_result_set_next(ResultSet result_set, ErrorCode * err_code) nogil;
    bint tsfile_result_set_is_null_by_index(ResultSet result_set, uint32_t column_index);
    bint tsfile_result_set_is_null_by_name(ResultSet result_set, const char * column_name);
    void free_tsfile_result_set(ResultSet * result_set);

    int32_t tsfile_result_set_get_value_by_index_int32_t(ResultSet result_set, uint32_t column_index);
    int64_t tsfile_result_set_get_value_by_index_int64_t(ResultSet result_set, uint32_t column_index);
    bint tsfile_result_set_get_value_by_index_bool(ResultSet result_set, uint32_t column_index);
    float tsfile_result_set_get_value_by_index_float(ResultSet result_set, uint32_t column_index);
    double tsfile_result_set_get_value_by_index_double(ResultSet result_set, uint32_t column_index);
    char * tsfile_result_set_get_value_by_index_string(ResultSet result_set, uint32_t column_index);
    ErrorCode tsfile_result_set_get_value_by_index_binary(ResultSet result_set, uint32_t column_index, uint8_t ** out_value, uint32_t * out_length);

    ResultSetMetaData tsfile_result_set_get_metadata(ResultSet result_set);
    void free_result_set_meta_data(ResultSetMetaData result_set_meta_data);
    void tsfile_free_buffer(void * buffer);

    # Arrow structures
    ctypedef struct ArrowSchema:
        const char* format
        const char* name
        const char* metadata
        int64_t flags
        int64_t n_children
        ArrowSchema** children
        ArrowSchema* dictionary
        void (*release)(ArrowSchema*)
        void* private_data

    ctypedef struct ArrowArray:
        int64_t length
        int64_t null_count
        int64_t offset
        int64_t n_buffers
        int64_t n_children
        const void** buffers
        ArrowArray** children
        ArrowArray* dictionary
        void (*release)(ArrowArray*)
        void* private_data

    # Arrow batch reading function
    ErrorCode tsfile_result_set_get_next_tsblock_as_arrow(ResultSet result_set,
                                                          ArrowArray* out_array,
                                                          ArrowSchema* out_schema) nogil

    # Arrow batch writing function
    ErrorCode _tsfile_writer_write_arrow_table(TsFileWriter writer,
                                               const char* table_name,
                                               ArrowArray* array,
                                               ArrowSchema* schema,
                                               int time_col_index);



cdef extern from "common/config/config.h" namespace "common":
    int config_set_page_max_point_count(uint32_t page_max_point_count)
    int config_set_max_degree_of_index_node(uint32_t max_degree_of_index_node)

    cdef cppclass ConfigValue:
        uint32_t tsblock_mem_inc_step_size_
        uint32_t tsblock_max_memory_
        uint32_t page_writer_max_point_num_
        uint32_t page_writer_max_memory_bytes_
        uint32_t max_degree_of_index_node_
        double tsfile_index_bloom_filter_error_percent_
        uint8_t time_encoding_type_
        uint8_t time_data_type_
        uint8_t time_compress_type_
        int32_t chunk_group_size_threshold_
        int32_t record_count_for_next_mem_check_
        cppbool encrypt_flag_
        uint8_t boolean_encoding_type_;
        uint8_t int32_encoding_type_;
        uint8_t int64_encoding_type_;
        uint8_t float_encoding_type_;
        uint8_t double_encoding_type_;
        uint8_t string_encoding_type_;
        uint8_t default_compression_type_;
        cppbool allow_non_decreasing_timestamps_;
        cppbool parallel_read_enabled_;
        cppbool parallel_write_enabled_;
        int32_t thread_count_;
        cppbool read_cache_enabled_;
        uint32_t read_cache_block_size_;
        uint32_t read_cache_capacity_;
        uint32_t read_cache_max_readahead_blocks_;

cdef extern from "common/global.h" namespace "common":
    ConfigValue g_config_value_
    int set_datatype_encoding(uint8_t data_type, uint8_t encoding)
    int set_global_compression(uint8_t compression)
    int set_global_time_data_type(uint8_t data_type);
    int set_global_time_encoding(uint8_t encoding);
    int set_global_time_compression(uint8_t compression);
    void set_allow_non_decreasing_timestamps(bint enabled);
