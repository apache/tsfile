/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

#include <gtest/gtest.h>

#ifdef _WIN32
#include <process.h>
#else
#include <unistd.h>
#endif

#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <vector>

extern "C" {
#include "cwrapper/errno_define_c.h"
#include "cwrapper/tsfile_cwrapper.h"
}

#include "common/tsblock/tsblock.h"
#include "utils/db_utils.h"

namespace arrow {
int TsBlockToArrowStruct(common::TsBlock& tsblock, ::ArrowArray* out_array,
                         ::ArrowSchema* out_schema);
}

namespace cwrapper {
namespace {

const char* kTableName = "cwrapper_ext_table";
const char* kGenericTableName = "cwrapper_ext_generic_table";
const char* kDevice = "root.sg.d1";
const std::vector<std::string> kTableColumns = {"TAG",   "INT32",  "INT64",
                                                "FLOAT", "DOUBLE", "BOOLEAN"};

std::string unique_path(const char* tag) {
    static std::atomic<uint64_t> counter{0};
#ifdef _WIN32
    const auto pid = static_cast<uint64_t>(_getpid());
#else
    const auto pid = static_cast<uint64_t>(getpid());
#endif
    return std::string(tag) + "_" + std::to_string(pid) + "_" +
           std::to_string(counter.fetch_add(1)) + ".tsfile";
}

class CStrArray {
   public:
    explicit CStrArray(const std::vector<std::string>& values) {
        for (const auto& value : values) {
            pointers_.push_back(strdup(value.c_str()));
        }
    }
    ~CStrArray() {
        for (char* pointer : pointers_) {
            free(pointer);
        }
    }
    char** data() { return pointers_.data(); }
    uint32_t size() const { return static_cast<uint32_t>(pointers_.size()); }

   private:
    std::vector<char*> pointers_;
};

void fill_table_schema(TableSchema& schema, const char* table_name,
                       const std::vector<std::string>& columns) {
    schema.table_name = strdup(table_name);
    schema.column_num = static_cast<int>(columns.size());
    schema.column_schemas = static_cast<ColumnSchema*>(
        malloc(sizeof(ColumnSchema) * columns.size()));
    for (size_t i = 0; i < columns.size(); ++i) {
        schema.column_schemas[i].column_name = strdup(columns[i].c_str());
        schema.column_schemas[i].column_category = i == 0 ? TAG : FIELD;
    }
    schema.column_schemas[0].data_type = TS_DATATYPE_STRING;
    schema.column_schemas[1].data_type = TS_DATATYPE_INT32;
    schema.column_schemas[2].data_type = TS_DATATYPE_INT64;
    schema.column_schemas[3].data_type = TS_DATATYPE_FLOAT;
    schema.column_schemas[4].data_type = TS_DATATYPE_DOUBLE;
    schema.column_schemas[5].data_type = TS_DATATYPE_BOOLEAN;
}

void fill_tablet(Tablet tablet, const char* tag) {
    for (uint32_t row = 0; row < 5; ++row) {
        ASSERT_EQ(RET_OK, tablet_add_timestamp(tablet, row, row));
        ASSERT_EQ(RET_OK,
                  tablet_add_value_by_name_string_with_len(
                      tablet, row, "TAG", tag, static_cast<int>(strlen(tag))));
        ASSERT_EQ(RET_OK, tablet_add_value_by_index_int32_t(
                              tablet, row, 1, static_cast<int32_t>(row)));
        ASSERT_EQ(RET_OK, tablet_add_value_by_index_int64_t(
                              tablet, row, 2, static_cast<int64_t>(row) * 10));
        ASSERT_EQ(RET_OK,
                  tablet_add_value_by_name_float(
                      tablet, row, "FLOAT", static_cast<float>(row) + 0.5f));
        if (row < 4) {
            ASSERT_EQ(RET_OK,
                      tablet_add_value_by_index_double(
                          tablet, row, 4, static_cast<double>(row) * 2.5));
        }
        ASSERT_EQ(RET_OK, tablet_add_value_by_name_bool(tablet, row, "BOOLEAN",
                                                        row % 2 == 0));
    }
    EXPECT_EQ(5u, tablet_get_cur_row_size(tablet));
}

void write_table_file(const std::string& path) {
    std::remove(path.c_str());
    ERRNO err = RET_OK;
    WriteFile file = write_file_new(path.c_str(), &err);
    ASSERT_EQ(RET_OK, err);
    ASSERT_NE(nullptr, file);

    TableSchema schema{};
    fill_table_schema(schema, kTableName, kTableColumns);
    TsFileWriter writer = tsfile_writer_new(file, &schema, &err);
    ASSERT_EQ(RET_OK, err);
    ASSERT_NE(nullptr, writer);
    free_table_schema(schema);

    TSDataType types[6] = {TS_DATATYPE_STRING, TS_DATATYPE_INT32,
                           TS_DATATYPE_INT64,  TS_DATATYPE_FLOAT,
                           TS_DATATYPE_DOUBLE, TS_DATATYPE_BOOLEAN};
    for (const char* tag : {"devA", "devB"}) {
        CStrArray names(kTableColumns);
        Tablet tablet = tablet_new(names.data(), types, 6, 5, &err);
        ASSERT_EQ(RET_OK, err);
        ASSERT_NE(nullptr, tablet);
        fill_tablet(tablet, tag);
        ASSERT_EQ(RET_OK, tsfile_writer_write(writer, tablet));
        free_tablet(&tablet);
    }
    ASSERT_EQ(RET_OK, tsfile_writer_flush(writer));
    ASSERT_EQ(RET_OK, tsfile_writer_close(writer));
    free_write_file(&file);
}

void write_tree_file(const std::string& path) {
    std::remove(path.c_str());
    ERRNO err = RET_OK;
    TsFileWriter writer =
        _tsfile_writer_new(path.c_str(), 8 * 1024 * 1024, &err);
    ASSERT_EQ(RET_OK, err);
    ASSERT_NE(nullptr, writer);

    TimeseriesSchema schemas[3];
    schemas[0] =
        TimeseriesSchema{strdup("s_int64"), TS_DATATYPE_INT64,
                         TS_ENCODING_PLAIN, TS_COMPRESSION_UNCOMPRESSED};
    schemas[1] =
        TimeseriesSchema{strdup("s_float"), TS_DATATYPE_FLOAT,
                         TS_ENCODING_PLAIN, TS_COMPRESSION_UNCOMPRESSED};
    schemas[2] =
        TimeseriesSchema{strdup("s_double"), TS_DATATYPE_DOUBLE,
                         TS_ENCODING_PLAIN, TS_COMPRESSION_UNCOMPRESSED};
    DeviceSchema device{};
    device.device_name = strdup(kDevice);
    device.timeseries_schema = schemas;
    device.timeseries_num = 3;
    ASSERT_EQ(RET_OK, _tsfile_writer_register_device(writer, &device));

    for (int64_t row = 0; row < 3; ++row) {
        TsRecord record = _ts_record_new(kDevice, row, 3);
        ASSERT_NE(nullptr, record);
        ASSERT_EQ(RET_OK, _insert_data_into_ts_record_by_name_int64_t(
                              record, "s_int64", row * 10));
        ASSERT_EQ(RET_OK,
                  _insert_data_into_ts_record_by_name_float(
                      record, "s_float", static_cast<float>(row) + 0.25f));
        ASSERT_EQ(RET_OK,
                  _insert_data_into_ts_record_by_name_double(
                      record, "s_double", static_cast<double>(row) * 1.5));
        ASSERT_EQ(RET_OK, _tsfile_writer_write_ts_record(writer, record));
        _free_tsfile_ts_record(reinterpret_cast<TsRecord*>(&record));
    }
    ASSERT_EQ(RET_OK, _tsfile_writer_flush(writer));
    ASSERT_EQ(RET_OK, _tsfile_writer_close(writer));

    for (auto& schema : schemas) {
        free(schema.timeseries_name);
    }
    free(device.device_name);
}

int count_result_rows(ResultSet result_set, ERRNO* err) {
    int rows = 0;
    bool has_next = false;
    while ((has_next = tsfile_result_set_next(result_set, err)) &&
           *err == RET_OK) {
        ++rows;
    }
    // A failed next() must not be mistaken for an empty result set.
    EXPECT_EQ(RET_OK, *err);
    return rows;
}

struct RowIdentity {
    Timestamp time = 0;
    int32_t value = 0;
};

std::vector<RowIdentity> collect_row_identities(ResultSet result_set,
                                                ERRNO* err) {
    std::vector<RowIdentity> rows;
    bool has_next = false;
    while ((has_next = tsfile_result_set_next(result_set, err)) &&
           *err == RET_OK) {
        RowIdentity row;
        // Column 1 is time, column 3 is the INT32 fixture column.
        row.time = tsfile_result_set_get_value_by_index_int64_t(result_set, 1);
        row.value = tsfile_result_set_get_value_by_index_int32_t(result_set, 3);
        rows.push_back(row);
    }
    EXPECT_EQ(RET_OK, *err);
    return rows;
}

void verify_arrow_written_table(const std::string& path,
                                const char* table_name) {
    ERRNO err = RET_OK;
    TsFileReader reader = tsfile_reader_new(path.c_str(), &err);
    ASSERT_EQ(RET_OK, err);
    ASSERT_NE(nullptr, reader);
    CStrArray columns(kTableColumns);
    ResultSet result_set = tsfile_query_table(
        reader, table_name, columns.data(), columns.size(), 0, 100, &err);
    ASSERT_EQ(RET_OK, err);
    ASSERT_NE(nullptr, result_set);

    int rows = 0;
    bool has_next = false;
    while ((has_next = tsfile_result_set_next(result_set, &err)) &&
           err == RET_OK) {
        EXPECT_EQ(static_cast<int64_t>(rows),
                  tsfile_result_set_get_value_by_index_int64_t(result_set, 1));
        EXPECT_EQ(static_cast<int32_t>(rows),
                  tsfile_result_set_get_value_by_index_int32_t(result_set, 3));
        EXPECT_EQ(static_cast<int64_t>(rows) * 10,
                  tsfile_result_set_get_value_by_index_int64_t(result_set, 4));
        EXPECT_FLOAT_EQ(
            static_cast<float>(rows) + 0.5f,
            tsfile_result_set_get_value_by_index_float(result_set, 5));
        EXPECT_DOUBLE_EQ(
            static_cast<double>(rows) * 2.5,
            tsfile_result_set_get_value_by_index_double(result_set, 6));
        EXPECT_EQ(rows % 2 == 0,
                  tsfile_result_set_get_value_by_index_bool(result_set, 7));
        ++rows;
    }
    EXPECT_EQ(RET_OK, err);
    EXPECT_EQ(5, rows);

    free_tsfile_result_set(&result_set);
    tsfile_reader_close(reader);
}

TEST(CWrapperExtendedTest, GlobalTimeConfigRoundTripsAndValidates) {
    const uint8_t original_encoding = get_global_time_encoding();
    const uint8_t original_compression = get_global_time_compression();

    EXPECT_EQ(RET_OK, set_global_time_encoding(TS_ENCODING_PLAIN));
    EXPECT_EQ(TS_ENCODING_PLAIN, get_global_time_encoding());
    EXPECT_EQ(RET_OK, set_global_time_encoding(TS_ENCODING_TS_2DIFF));
    EXPECT_EQ(TS_ENCODING_TS_2DIFF, get_global_time_encoding());
    EXPECT_NE(RET_OK, set_global_time_encoding(TS_ENCODING_DICTIONARY));
    EXPECT_EQ(TS_ENCODING_TS_2DIFF, get_global_time_encoding());

    EXPECT_EQ(RET_OK, set_global_time_compression(TS_COMPRESSION_UNCOMPRESSED));
    EXPECT_EQ(TS_COMPRESSION_UNCOMPRESSED, get_global_time_compression());

    EXPECT_EQ(RET_OK, set_allow_non_decreasing_timestamps(true));
    EXPECT_EQ(RET_OK, set_allow_non_decreasing_timestamps(false));

    EXPECT_EQ(RET_OK, set_global_time_encoding(original_encoding));
    EXPECT_EQ(RET_OK, set_global_time_compression(original_compression));
}

TEST(CWrapperExtendedTest, NumericValueEncodings) {
    const TSEncoding encodings[] = {
        TS_ENCODING_DBP,      TS_ENCODING_FASTPFOR, TS_ENCODING_LECO,
        TS_ENCODING_SIMPLE8B, TS_ENCODING_SVB,      TS_ENCODING_BUFF,
        TS_ENCODING_CORAD,    TS_ENCODING_ELF,      TS_ENCODING_ELF_PLUS,
        TS_ENCODING_FPC,      TS_ENCODING_PFPC,     TS_ENCODING_FPCMP_R,
        TS_ENCODING_FPCMP_S,  TS_ENCODING_FPZIP,    TS_ENCODING_SPDP,
        TS_ENCODING_PONGO,    TS_ENCODING_BOS,      TS_ENCODING_RANS8_NATIVE};
    for (const auto encoding : encodings) {
        SCOPED_TRACE(static_cast<int>(encoding));
        const bool integer = encoding <= TS_ENCODING_SVB;
        const TSDataType type =
            integer ? TS_DATATYPE_INT64 : TS_DATATYPE_DOUBLE;
        const uint8_t previous = get_datatype_encoding(type);
        EXPECT_NE(RET_OK, set_global_time_encoding(encoding));
        EXPECT_NE(RET_OK, set_datatype_encoding(TS_DATATYPE_BOOLEAN, encoding));
        EXPECT_EQ(RET_OK, set_datatype_encoding(type, encoding));
        EXPECT_EQ(encoding, get_datatype_encoding(type));
        EXPECT_EQ(RET_OK, set_datatype_encoding(type, previous));

        const std::string path = unique_path("numeric_codec");
        ERRNO err = RET_OK;
        TsFileWriter writer =
            _tsfile_writer_new(path.c_str(), 8 * 1024 * 1024, &err);
        ASSERT_EQ(RET_OK, err);
        ASSERT_NE(nullptr, writer);
        char name[] = "v";
        TimeseriesSchema schema{name, type, encoding,
                                TS_COMPRESSION_UNCOMPRESSED};
        ASSERT_EQ(RET_OK,
                  _tsfile_writer_register_timeseries(writer, kDevice, &schema));
        for (int64_t row = 0; row < 1027; row++) {
            TsRecord record = _ts_record_new(kDevice, row, 1);
            ASSERT_NE(nullptr, record);
            if (integer) {
                ASSERT_EQ(RET_OK, _insert_data_into_ts_record_by_name_int64_t(
                                      record, name, row));
            } else {
                ASSERT_EQ(RET_OK, _insert_data_into_ts_record_by_name_double(
                                      record, name, (row % 40) / 100.0));
            }
            ASSERT_EQ(RET_OK, _tsfile_writer_write_ts_record(writer, record));
            _free_tsfile_ts_record(&record);
        }
        ASSERT_EQ(RET_OK, _tsfile_writer_close(writer));

        TsFileReader reader = tsfile_reader_new(path.c_str(), &err);
        ASSERT_EQ(RET_OK, err);
        ASSERT_NE(nullptr, reader);
        CStrArray sensors({"v"});
        ResultSet result = _tsfile_reader_query_device(
            reader, kDevice, sensors.data(), 1, 0, 1027, &err);
        ASSERT_EQ(RET_OK, err);
        ASSERT_NE(nullptr, result);
        int row = 0;
        while (tsfile_result_set_next(result, &err)) {
            ASSERT_EQ(RET_OK, err);
            if (integer) {
                EXPECT_EQ(row, tsfile_result_set_get_value_by_name_int64_t(
                                   result, name));
            } else {
                EXPECT_EQ(
                    (row % 40) / 100.0,
                    tsfile_result_set_get_value_by_name_double(result, name));
            }
            ++row;
        }
        EXPECT_EQ(RET_OK, err);
        EXPECT_EQ(1027, row);
        free_tsfile_result_set(&result);
        tsfile_reader_close(reader);
        std::remove(path.c_str());
    }
}

TEST(CWrapperExtendedTest, TabletHelpersWriteAndReadBack) {
    const std::string path = unique_path("cwrapper_ext_table");
    write_table_file(path);

    ERRNO err = RET_OK;
    TsFileReader reader = tsfile_reader_new(path.c_str(), &err);
    ASSERT_EQ(RET_OK, err);
    ASSERT_NE(nullptr, reader);

    CStrArray columns(kTableColumns);
    ResultSet result_set = tsfile_query_table(
        reader, kTableName, columns.data(), columns.size(), 0, 100, &err);
    ASSERT_EQ(RET_OK, err);
    ASSERT_NE(nullptr, result_set);

    int rows = 0;
    bool has_next = false;
    while ((has_next = tsfile_result_set_next(result_set, &err)) &&
           err == RET_OK) {
        const int32_t value =
            tsfile_result_set_get_value_by_index_int32_t(result_set, 3);
        EXPECT_EQ(static_cast<int64_t>(value) * 10,
                  tsfile_result_set_get_value_by_index_int64_t(result_set, 4));
        EXPECT_FLOAT_EQ(
            static_cast<float>(value) + 0.5f,
            tsfile_result_set_get_value_by_index_float(result_set, 5));
        EXPECT_EQ(value % 2 == 0,
                  tsfile_result_set_get_value_by_index_bool(result_set, 7));
        if (value < 4) {
            EXPECT_DOUBLE_EQ(
                static_cast<double>(value) * 2.5,
                tsfile_result_set_get_value_by_index_double(result_set, 6));
            EXPECT_FALSE(tsfile_result_set_is_null_by_index(result_set, 6));
        } else {
            EXPECT_TRUE(tsfile_result_set_is_null_by_index(result_set, 6));
        }

        uint8_t* binary_value = nullptr;
        uint32_t binary_length = 0;
        ASSERT_EQ(RET_OK, tsfile_result_set_get_value_by_index_binary(
                              result_set, 2, &binary_value, &binary_length));
        ASSERT_NE(nullptr, binary_value);
        EXPECT_EQ(4u, binary_length);
        EXPECT_EQ(0, memcmp(binary_value, "dev", 3));
        tsfile_free_buffer(binary_value);
        ++rows;
    }
    EXPECT_EQ(RET_OK, err);
    EXPECT_EQ(10, rows);

    uint32_t table_count = 0;
    TableSchema* table_schemas =
        tsfile_reader_get_all_table_schemas(reader, &table_count);
    ASSERT_NE(nullptr, table_schemas);
    EXPECT_EQ(1u, table_count);
    tsfile_free_table_schema_array(table_schemas, table_count);

    free_tsfile_result_set(&result_set);
    tsfile_reader_close(reader);
    std::remove(path.c_str());
}

TEST(CWrapperExtendedTest, BatchQueryMetadataAndArrowBlocks) {
    const std::string path = unique_path("cwrapper_ext_batch");
    write_table_file(path);

    ERRNO err = RET_OK;
    TsFileReader reader = tsfile_reader_new(path.c_str(), &err);
    ASSERT_EQ(RET_OK, err);
    ASSERT_NE(nullptr, reader);

    CStrArray columns(kTableColumns);
    ResultSet result_set =
        tsfile_query_table_batch(reader, kTableName, columns.data(),
                                 columns.size(), 0, 100, nullptr, 3, &err);
    ASSERT_EQ(RET_OK, err);
    ASSERT_NE(nullptr, result_set);

    ResultSetMetaData metadata = tsfile_result_set_get_metadata(result_set);
    EXPECT_EQ(7, tsfile_result_set_metadata_get_column_num(metadata));
    ASSERT_NE(nullptr, tsfile_result_set_metadata_get_column_name(metadata, 1));
    EXPECT_STREQ("time",
                 tsfile_result_set_metadata_get_column_name(metadata, 1));
    EXPECT_EQ(TS_DATATYPE_INT64,
              tsfile_result_set_metadata_get_data_type(metadata, 1));
    EXPECT_EQ(TS_DATATYPE_STRING,
              tsfile_result_set_metadata_get_data_type(metadata, 2));
    EXPECT_EQ(TS_DATATYPE_INVALID,
              tsfile_result_set_metadata_get_data_type(metadata, 0));
    EXPECT_EQ(nullptr, tsfile_result_set_metadata_get_column_name(metadata, 0));
    free_result_set_meta_data(metadata);

    int blocks = 0;
    int64_t total_rows = 0;
    while (true) {
        ArrowArray array{};
        ArrowSchema schema{};
        const ERRNO ret = tsfile_result_set_get_next_tsblock_as_arrow(
            result_set, &array, &schema);
        if (ret == RET_NO_MORE_DATA) {
            break;
        }
        ASSERT_EQ(RET_OK, ret);
        EXPECT_GT(array.length, 0);
        total_rows += array.length;
        if (array.release != nullptr) {
            array.release(&array);
        }
        if (schema.release != nullptr) {
            schema.release(&schema);
        }
        ++blocks;
    }
    EXPECT_GT(blocks, 0);
    EXPECT_EQ(10, total_rows);

    free_tsfile_result_set(&result_set);
    tsfile_reader_close(reader);
    std::remove(path.c_str());
}

TEST(CWrapperExtendedTest, ReaderQueryTableHandlesOffsetLimitAndRange) {
    const std::string path = unique_path("cwrapper_ext_offset");
    write_table_file(path);

    ERRNO err = RET_OK;
    TsFileReader reader = tsfile_reader_new(path.c_str(), &err);
    ASSERT_EQ(RET_OK, err);
    ASSERT_NE(nullptr, reader);
    CStrArray columns(kTableColumns);

    ResultSet unbounded = tsfile_reader_query_table(
        reader, kTableName, columns.data(), columns.size(), 0, 100, 0, -1,
        nullptr, 0, &err);
    ASSERT_EQ(RET_OK, err);
    ASSERT_NE(nullptr, unbounded);
    const std::vector<RowIdentity> all_rows =
        collect_row_identities(unbounded, &err);
    ASSERT_EQ(10u, all_rows.size());
    free_tsfile_result_set(&unbounded);

    // The paginated query must return exactly rows [2, 6) of the full result,
    // so a wrapper that silently ignored the offset cannot pass.
    ResultSet limited = tsfile_reader_query_table(
        reader, kTableName, columns.data(), columns.size(), 0, 100, 2, 4,
        nullptr, 0, &err);
    ASSERT_EQ(RET_OK, err);
    ASSERT_NE(nullptr, limited);
    const std::vector<RowIdentity> page_rows =
        collect_row_identities(limited, &err);
    ASSERT_EQ(4u, page_rows.size());
    for (size_t i = 0; i < page_rows.size(); ++i) {
        EXPECT_EQ(page_rows[i].time, all_rows[i + 2].time) << i;
        EXPECT_EQ(page_rows[i].value, all_rows[i + 2].value) << i;
    }
    free_tsfile_result_set(&limited);

    ResultSet inverted = tsfile_reader_query_table(
        reader, kTableName, columns.data(), columns.size(), 100, 0, 0, -1,
        nullptr, 0, &err);
    ASSERT_EQ(RET_OK, err);
    ASSERT_NE(nullptr, inverted);
    EXPECT_EQ(0, count_result_rows(inverted, &err));
    EXPECT_EQ(RET_OK, err);
    free_tsfile_result_set(&inverted);

    tsfile_reader_close(reader);
    std::remove(path.c_str());
}

class CWrapperExpressionTest : public ::testing::Test {
   protected:
    void SetUp() override {
        ASSERT_NO_FATAL_FAILURE(write_table_file(path_));
        reader_ = tsfile_reader_new(path_.c_str(), &err_);
        ASSERT_EQ(RET_OK, err_);
        ASSERT_NE(nullptr, reader_);
    }

    void TearDown() override {
        if (reader_) tsfile_reader_close(reader_);
        std::remove(path_.c_str());
    }

    const std::string path_ = unique_path("cwrapper_expression");
    TsFileReader reader_ = nullptr;
    ERRNO err_ = RET_OK;
};

TEST_F(CWrapperExpressionTest, ComparisonOperatorsFilterUnprojectedColumn) {
    TagFilterHandle tag = tsfile_tag_filter_between(
        reader_, kTableName, "TAG", "devA", "devA", false, &err_);
    ASSERT_EQ(RET_OK, err_);
    ASSERT_NE(nullptr, tag);
    ExpressionLiteral two{};
    two.type = TS_DATATYPE_INT64;
    two.value.integer = 2;
    struct Case {
        ExpressionOp op;
        std::vector<Timestamp> times;
    };
    const Case cases[] = {
        {TS_OPERATOR_EQ, {2}},    {TS_OPERATOR_NEQ, {0, 1, 3, 4}},
        {TS_OPERATOR_LT, {0, 1}}, {TS_OPERATOR_LTEQ, {0, 1, 2}},
        {TS_OPERATOR_GT, {3, 4}}, {TS_OPERATOR_GTEQ, {2, 3, 4}}};
    for (const auto& item : cases) {
        SCOPED_TRACE(item.op);
        ExpressionHandle field = nullptr;
        ASSERT_EQ(RET_OK,
                  tsfile_expression_create("INT32", item.op, &two, &field));
        ResultSet result = tsfile_query_table_with_filters(
            reader_, kTableName, nullptr, 0, 0, 4, 0, -1, tag, field, 0, &err_);
        tsfile_expression_free(field);
        ASSERT_EQ(RET_OK, err_);
        ASSERT_NE(nullptr, result);
        std::vector<Timestamp> actual;
        while (tsfile_result_set_next(result, &err_)) {
            actual.push_back(
                tsfile_result_set_get_value_by_index_int64_t(result, 1));
        }
        EXPECT_EQ(RET_OK, err_);
        EXPECT_EQ(item.times, actual);
        free_tsfile_result_set(&result);
    }
    tsfile_tag_filter_free(tag);
}

TEST_F(CWrapperExpressionTest, RegexAndBooleanFiltersUseCopiedLiterals) {
    for (bool negate : {false, true}) {
        SCOPED_TRACE(negate);
        // The pattern ends before the trailing bytes in the caller's buffer.
        char pattern[] = "^devA$unused";
        ExpressionLiteral regex{};
        regex.type = TS_DATATYPE_STRING;
        regex.value.string = pattern;
        regex.string_length = 6;
        ExpressionHandle tag = nullptr;
        ASSERT_EQ(
            RET_OK,
            tsfile_expression_create(
                "TAG", negate ? TS_OPERATOR_NOT_REGEXP : TS_OPERATOR_REGEXP,
                &regex, &tag));
        pattern[4] = 'B';
        ExpressionLiteral flag{};
        flag.type = TS_DATATYPE_BOOLEAN;
        flag.value.boolean = !negate;
        ExpressionHandle field = nullptr;
        ASSERT_EQ(RET_OK, tsfile_expression_create("BOOLEAN", TS_OPERATOR_EQ,
                                                   &flag, &field));
        CStrArray columns({"TAG"});
        ResultSet result = tsfile_query_table_by_row_with_filters(
            reader_, kTableName, columns.data(), columns.size(), 0, -1, tag,
            field, 0, &err_);
        tsfile_expression_free(tag);
        tsfile_expression_free(field);
        ASSERT_EQ(RET_OK, err_);
        ASSERT_NE(nullptr, result);
        std::vector<Timestamp> times;
        while (tsfile_result_set_next(result, &err_)) {
            uint8_t* value = nullptr;
            uint32_t size = 0;
            ASSERT_EQ(RET_OK, tsfile_result_set_get_value_by_index_binary(
                                  result, 2, &value, &size));
            EXPECT_EQ(negate ? "devB" : "devA",
                      std::string(reinterpret_cast<char*>(value), size));
            tsfile_free_buffer(value);
            times.push_back(
                tsfile_result_set_get_value_by_index_int64_t(result, 1));
        }
        EXPECT_EQ(RET_OK, err_);
        EXPECT_EQ(negate ? std::vector<Timestamp>({1, 3})
                         : std::vector<Timestamp>({0, 2, 4}),
                  times);
        free_tsfile_result_set(&result);
    }
}

TEST(CWrapperExtendedTest, InvalidLiteralsAndBoundsClearOutput) {
    ExpressionLiteral number{};
    number.type = TS_DATATYPE_INT64;
    number.value.integer = 1;
    ExpressionLiteral invalid{};
    invalid.type = TS_DATATYPE_INT32;
    ExpressionLiteral missing_string{};
    missing_string.type = TS_DATATYPE_STRING;
    missing_string.value.string = nullptr;
    EXPECT_EQ(RET_INVALID_ARG,
              tsfile_expression_create("v", TS_OPERATOR_EQ, &number, nullptr));
    EXPECT_EQ(RET_INVALID_ARG,
              tsfile_expression_between("v", &number, &number, false, nullptr));
    for (const char* column : {static_cast<const char*>(nullptr), ""}) {
        ExpressionHandle out = &number;
        EXPECT_EQ(RET_INVALID_ARG, tsfile_expression_create(
                                       column, TS_OPERATOR_EQ, &number, &out));
        EXPECT_EQ(nullptr, out);
        out = &number;
        EXPECT_EQ(RET_INVALID_ARG, tsfile_expression_between(
                                       column, &number, &number, false, &out));
        EXPECT_EQ(nullptr, out);
    }
    for (const auto* bad : {&invalid, &missing_string}) {
        ExpressionHandle out = &number;
        EXPECT_EQ(RET_INVALID_ARG,
                  tsfile_expression_create("v", TS_OPERATOR_EQ, bad, &out));
        EXPECT_EQ(nullptr, out);
        out = &number;
        EXPECT_EQ(RET_INVALID_ARG,
                  tsfile_expression_between("v", bad, &number, false, &out));
        EXPECT_EQ(nullptr, out);
        out = &number;
        EXPECT_EQ(RET_INVALID_ARG,
                  tsfile_expression_between("v", &number, bad, false, &out));
        EXPECT_EQ(nullptr, out);
    }
    ExpressionLiteral bad_pattern{};
    bad_pattern.type = TS_DATATYPE_STRING;
    bad_pattern.value.string = "[";
    bad_pattern.string_length = 1;
    for (auto op : {TS_OPERATOR_REGEXP, TS_OPERATOR_NOT_REGEXP}) {
        ExpressionHandle out = &number;
        EXPECT_EQ(RET_INVALID_ARG,
                  tsfile_expression_create("TAG", op, &bad_pattern, &out));
        EXPECT_EQ(nullptr, out);
        out = &number;
        EXPECT_EQ(RET_INVALID_ARG,
                  tsfile_expression_create("TAG", op, &number, &out));
        EXPECT_EQ(nullptr, out);
    }
}

TEST_F(CWrapperExpressionTest, LegacyTagFactoriesValidateSchemaAndBounds) {
    TagFilterHandle out = reader_;
    EXPECT_EQ(RET_INVALID_ARG,
              tsfile_tag_filter_create_checked(reader_, kTableName, "TAG", "[",
                                               TAG_FILTER_NOT_REGEXP, &out));
    EXPECT_EQ(nullptr, out);
    out = reader_;
    EXPECT_EQ(RET_COLUMN_NOT_EXIST,
              tsfile_tag_filter_create_checked(reader_, kTableName, "INT32",
                                               "1", TAG_FILTER_EQ, &out));
    EXPECT_EQ(nullptr, out);
    out = reader_;
    EXPECT_EQ(RET_COLUMN_NOT_EXIST,
              tsfile_tag_filter_between_checked(reader_, kTableName, "missing",
                                                "a", "z", false, &out));
    EXPECT_EQ(nullptr, out);
    EXPECT_EQ(RET_INVALID_ARG,
              tsfile_tag_filter_create_checked(reader_, kTableName, "TAG",
                                               "devA", TAG_FILTER_EQ, nullptr));
    EXPECT_EQ(RET_INVALID_ARG,
              tsfile_tag_filter_between_checked(reader_, kTableName, "TAG", "a",
                                                "z", false, nullptr));
    EXPECT_EQ(nullptr, tsfile_tag_filter_between(reader_, kTableName, "TAG",
                                                 "a", "z", false, nullptr));
    struct InvalidRange {
        TsFileReader reader;
        const char *table, *column, *lower, *upper;
    };
    const InvalidRange cases[] = {{nullptr, kTableName, "TAG", "a", "z"},
                                  {reader_, nullptr, "TAG", "a", "z"},
                                  {reader_, kTableName, nullptr, "a", "z"},
                                  {reader_, kTableName, "TAG", nullptr, "z"},
                                  {reader_, kTableName, "TAG", "a", nullptr}};
    for (const auto& c : cases) {
        err_ = RET_OK;
        EXPECT_EQ(nullptr,
                  tsfile_tag_filter_between(c.reader, c.table, c.column,
                                            c.lower, c.upper, false, &err_));
        EXPECT_EQ(RET_INVALID_ARG, err_);
    }
}

TEST_F(CWrapperExpressionTest, QueryArgumentsFailBeforeReading) {
    CStrArray columns(kTableColumns);
    auto expect_invalid = [&](ResultSet result) {
        EXPECT_EQ(nullptr, result);
        EXPECT_EQ(RET_INVALID_ARG, err_);
        if (result) free_tsfile_result_set(&result);
        err_ = RET_OK;
    };
    expect_invalid(tsfile_reader_query_table(reader_, kTableName, nullptr, 0, 0,
                                             4, 0, -1, nullptr, 0, &err_));
    expect_invalid(tsfile_reader_query_table(reader_, kTableName,
                                             columns.data(), columns.size(), 0,
                                             4, 0, -1, nullptr, -1, &err_));
    EXPECT_EQ(nullptr,
              tsfile_reader_query_table(reader_, kTableName, nullptr, 0, 0, 4,
                                        0, -1, nullptr, 0, nullptr));

    expect_invalid(tsfile_query_table_with_filters(nullptr, kTableName, nullptr,
                                                   0, 0, 4, 0, -1, nullptr,
                                                   nullptr, 0, &err_));
    expect_invalid(tsfile_query_table_by_row_with_filters(
        nullptr, kTableName, nullptr, 0, 0, -1, nullptr, nullptr, 0, &err_));
    expect_invalid(tsfile_query_table_with_filters(reader_, kTableName, nullptr,
                                                   1, 0, 4, 0, -1, nullptr,
                                                   nullptr, 0, &err_));
    expect_invalid(tsfile_query_table_by_row_with_filters(
        reader_, kTableName, nullptr, 1, 0, -1, nullptr, nullptr, 0, &err_));
    expect_invalid(tsfile_query_table_with_filters(reader_, kTableName, nullptr,
                                                   0, 0, 4, -1, -1, nullptr,
                                                   nullptr, 0, &err_));
    expect_invalid(tsfile_query_table_with_filters(
        reader_, nullptr, nullptr, 0, 0, 4, 0, -1, nullptr, nullptr, 0, &err_));
    char* missing[] = {nullptr};
    expect_invalid(tsfile_query_table_with_filters(reader_, kTableName, missing,
                                                   1, 0, 4, 0, -1, nullptr,
                                                   nullptr, 0, &err_));
    expect_invalid(tsfile_query_table_by_row_with_filters(
        reader_, nullptr, nullptr, 0, 0, -1, nullptr, nullptr, 0, &err_));
    expect_invalid(tsfile_query_table_by_row_with_filters(
        reader_, kTableName, missing, 1, 0, -1, nullptr, nullptr, 0, &err_));
}

TEST_F(CWrapperExpressionTest, RowWindowAllowsTimeOnlyProjection) {
    ResultSet result = tsfile_reader_query_table_by_row(
        reader_, kTableName, nullptr, 0, 1, 2, nullptr, 0, &err_);
    ASSERT_EQ(RET_OK, err_);
    ASSERT_NE(nullptr, result);
    for (Timestamp expected : {1, 2}) {
        ASSERT_TRUE(tsfile_result_set_next(result, &err_));
        EXPECT_EQ(expected,
                  tsfile_result_set_get_value_by_index_int64_t(result, 1));
    }
    EXPECT_FALSE(tsfile_result_set_next(result, &err_));
    EXPECT_EQ(RET_OK, err_);
    free_tsfile_result_set(&result);
}

TEST(CWrapperExtendedTest, TableQueriesBorrowNamedExpressions) {
    ExpressionLiteral device{};
    device.type = TS_DATATYPE_STRING;
    device.value.string = "devA";
    device.string_length = 4;
    ExpressionHandle tag = nullptr;
    ASSERT_EQ(RET_OK,
              tsfile_expression_create("TAG", TS_OPERATOR_EQ, &device, &tag));
    ExpressionLiteral lower{}, upper{};
    lower.type = TS_DATATYPE_INT64;
    lower.value.integer = 1;
    upper.type = TS_DATATYPE_DOUBLE;
    upper.value.real = 3.0;
    ExpressionHandle range = nullptr, missing = nullptr;
    ASSERT_EQ(RET_OK, tsfile_expression_between("INT32", &lower, &upper, false,
                                                &range));
    ASSERT_EQ(RET_OK, tsfile_expression_create("DOUBLE", TS_OPERATOR_IS_NULL,
                                               nullptr, &missing));
    ASSERT_EQ(nullptr, tsfile_expression_or(range, range));
    ExpressionHandle field = tsfile_expression_or(range, missing);
    ASSERT_NE(nullptr, field);

    const std::string path = unique_path("cwrapper_expressions");
    write_table_file(path);
    ERRNO err = RET_OK;
    TsFileReader reader = tsfile_reader_new(path.c_str(), &err);
    ASSERT_EQ(RET_OK, err);
    CStrArray columns(kTableColumns);
    ResultSet timed = tsfile_query_table_with_filters(
        reader, kTableName, columns.data(), columns.size(), 2, 4, 1, -1, tag,
        field, 0, &err);
    ASSERT_EQ(RET_OK, err);
    ResultSet paged = tsfile_query_table_by_row_with_filters(
        reader, kTableName, columns.data(), columns.size(), 1, 1, tag, field, 0,
        &err);
    ASSERT_EQ(RET_OK, err);
    tsfile_expression_free(tag);
    tsfile_expression_free(field);

    const auto by_row = collect_row_identities(paged, &err);
    ASSERT_EQ(1u, by_row.size());
    EXPECT_EQ(2, by_row[0].time);
    const auto by_time = collect_row_identities(timed, &err);
    ASSERT_EQ(2u, by_time.size());
    EXPECT_EQ(3, by_time[0].time);
    EXPECT_EQ(4, by_time[1].time);
    free_tsfile_result_set(&timed);
    free_tsfile_result_set(&paged);
    tsfile_reader_close(reader);
    std::remove(path.c_str());
}

TEST(CWrapperExtendedTest, DepthLimitPreservesBothOperandsOnFailure) {
    ExpressionHandle deep = nullptr, leaf = nullptr;
    ASSERT_EQ(RET_OK, tsfile_expression_create("v", TS_OPERATOR_IS_NULL,
                                               nullptr, &deep));
    for (int i = 1; i < TSFILE_MAX_EXPRESSION_DEPTH; ++i) {
        ExpressionHandle parent = tsfile_expression_not(deep);
        ASSERT_NE(nullptr, parent);
        deep = parent;
    }
    ASSERT_EQ(RET_OK, tsfile_expression_create("v", TS_OPERATOR_IS_NOT_NULL,
                                               nullptr, &leaf));
    EXPECT_EQ(nullptr, tsfile_expression_not(deep));
    EXPECT_EQ(nullptr, tsfile_expression_and(deep, leaf));
    EXPECT_EQ(nullptr, tsfile_expression_or(leaf, deep));
    tsfile_expression_free(deep);
    tsfile_expression_free(leaf);
}

TEST(CWrapperExtendedTest, LossyFieldLiteralFailsAtQueryBinding) {
    const std::string path = unique_path("cwrapper_strict_binding");
    write_table_file(path);
    ERRNO err = RET_OK;
    TsFileReader reader = tsfile_reader_new(path.c_str(), &err);
    ASSERT_EQ(RET_OK, err);
    CStrArray columns(kTableColumns);
    ExpressionLiteral literal{};
    literal.type = TS_DATATYPE_DOUBLE;
    literal.value.real = 1.5;
    ExpressionHandle field = nullptr;
    ASSERT_EQ(RET_OK, tsfile_expression_create("INT32", TS_OPERATOR_EQ,
                                               &literal, &field));
    EXPECT_EQ(nullptr, tsfile_query_table_by_row_with_filters(
                           reader, kTableName, columns.data(), columns.size(),
                           0, 0, nullptr, field, 0, &err));
    EXPECT_EQ(RET_TYPE_NOT_MATCH, err);
    EXPECT_EQ(nullptr, tsfile_query_table_with_filters(
                           reader, kTableName, columns.data(), columns.size(),
                           0, 10, 0, -1, nullptr, field, 2, &err));
    EXPECT_EQ(RET_TYPE_NOT_MATCH, err);
    tsfile_expression_free(field);
    tsfile_reader_close(reader);
    std::remove(path.c_str());
}

TEST(CWrapperExtendedTest, InvalidExpressionArgumentsClearOutput) {
    ExpressionHandle out = nullptr;
    ASSERT_EQ(RET_OK, tsfile_expression_create("v", TS_OPERATOR_IS_NOT_NULL,
                                               nullptr, &out));
    ExpressionHandle saved = out;
    EXPECT_NE(RET_OK,
              tsfile_expression_create("v", TS_OPERATOR_EQ, nullptr, &out));
    EXPECT_EQ(nullptr, out);
    EXPECT_EQ(nullptr, tsfile_expression_and(saved, nullptr));
    tsfile_expression_free(saved);
}

TEST(CWrapperExtendedTest, TagFilterCombinations) {
    const std::string path = unique_path("cwrapper_ext_tag");
    write_table_file(path);

    ERRNO err = RET_OK;
    TsFileReader reader = tsfile_reader_new(path.c_str(), &err);
    ASSERT_EQ(RET_OK, err);
    ASSERT_NE(nullptr, reader);
    CStrArray columns(kTableColumns);

    TagFilterHandle dev_a =
        tsfile_tag_filter_eq(reader, kTableName, "TAG", "devA");
    TagFilterHandle dev_b =
        tsfile_tag_filter_eq(reader, kTableName, "TAG", "devB");
    ASSERT_NE(nullptr, dev_a);
    ASSERT_NE(nullptr, dev_b);
    EXPECT_EQ(nullptr, tsfile_tag_filter_and(dev_a, dev_a));
    EXPECT_EQ(nullptr, tsfile_tag_filter_or(dev_b, dev_b));
    EXPECT_EQ(nullptr, tsfile_tag_filter_and(dev_a, nullptr));
    EXPECT_EQ(nullptr, tsfile_tag_filter_or(nullptr, dev_b));
    TagFilterHandle both = tsfile_tag_filter_and(dev_a, dev_b);
    ASSERT_NE(nullptr, both);
    ResultSet and_result = tsfile_query_table_with_tag_filter(
        reader, kTableName, columns.data(), columns.size(), 0, 100, both, 0,
        &err);
    ASSERT_EQ(RET_OK, err);
    ASSERT_NE(nullptr, and_result);
    EXPECT_EQ(0, count_result_rows(and_result, &err));
    free_tsfile_result_set(&and_result);
    tsfile_tag_filter_free(both);

    dev_a = tsfile_tag_filter_eq(reader, kTableName, "TAG", "devA");
    dev_b = tsfile_tag_filter_eq(reader, kTableName, "TAG", "devB");
    ASSERT_NE(nullptr, dev_a);
    ASSERT_NE(nullptr, dev_b);
    TagFilterHandle either = tsfile_tag_filter_or(dev_a, dev_b);
    ASSERT_NE(nullptr, either);
    ResultSet or_result = tsfile_query_table_with_tag_filter(
        reader, kTableName, columns.data(), columns.size(), 0, 100, either, 0,
        &err);
    ASSERT_EQ(RET_OK, err);
    ASSERT_NE(nullptr, or_result);
    tsfile_tag_filter_free(either);
    EXPECT_EQ(10, count_result_rows(or_result, &err));
    free_tsfile_result_set(&or_result);

    dev_a = tsfile_tag_filter_eq(reader, kTableName, "TAG", "devA");
    ASSERT_NE(nullptr, dev_a);
    TagFilterHandle negated = tsfile_tag_filter_not(dev_a);
    ASSERT_NE(nullptr, negated);
    ResultSet not_result = tsfile_query_table_with_tag_filter(
        reader, kTableName, columns.data(), columns.size(), 0, 100, negated, 0,
        &err);
    ASSERT_EQ(RET_OK, err);
    ASSERT_NE(nullptr, not_result);
    EXPECT_EQ(5, count_result_rows(not_result, &err));
    free_tsfile_result_set(&not_result);
    tsfile_tag_filter_free(negated);

    EXPECT_EQ(nullptr, tsfile_tag_filter_and(nullptr, nullptr));
    EXPECT_EQ(nullptr, tsfile_tag_filter_not(nullptr));

    tsfile_reader_close(reader);
    std::remove(path.c_str());
}

TEST(CWrapperExtendedTest, TreeRecordHelpersAndTableOnTree) {
    const std::string path = unique_path("cwrapper_ext_tree");
    write_tree_file(path);

    ERRNO err = RET_OK;
    TsFileReader reader = tsfile_reader_new(path.c_str(), &err);
    ASSERT_EQ(RET_OK, err);
    ASSERT_NE(nullptr, reader);

    CStrArray sensor_names({"s_int64", "s_float", "s_double"});
    ResultSet device_result =
        _tsfile_reader_query_device(reader, kDevice, sensor_names.data(),
                                    sensor_names.size(), 0, 100, &err);
    ASSERT_EQ(RET_OK, err);
    ASSERT_NE(nullptr, device_result);
    int rows = 0;
    bool has_next = false;
    while ((has_next = tsfile_result_set_next(device_result, &err)) &&
           err == RET_OK) {
        const int64_t int_value = tsfile_result_set_get_value_by_name_int64_t(
            device_result, "s_int64");
        EXPECT_EQ(static_cast<int64_t>(rows) * 10, int_value);
        EXPECT_FLOAT_EQ(static_cast<float>(rows) + 0.25f,
                        tsfile_result_set_get_value_by_name_float(device_result,
                                                                  "s_float"));
        EXPECT_DOUBLE_EQ(static_cast<double>(rows) * 1.5,
                         tsfile_result_set_get_value_by_name_double(
                             device_result, "s_double"));
        ++rows;
    }
    EXPECT_EQ(RET_OK, err);
    EXPECT_EQ(3, rows);
    free_tsfile_result_set(&device_result);

    ResultSet table_result = tsfile_query_table_on_tree(
        reader, sensor_names.data(), sensor_names.size(), 0, 100, &err);
    ASSERT_EQ(RET_OK, err);
    ASSERT_NE(nullptr, table_result);
    EXPECT_EQ(3, count_result_rows(table_result, &err));
    free_tsfile_result_set(&table_result);

    uint32_t device_count = 0;
    DeviceSchema* device_schemas =
        tsfile_reader_get_all_timeseries_schemas(reader, &device_count);
    ASSERT_NE(nullptr, device_schemas);
    EXPECT_EQ(1u, device_count);
    tsfile_free_device_schema_array(device_schemas, device_count);

    tsfile_reader_close(reader);
    std::remove(path.c_str());
}

TEST(CWrapperExtendedTest, QueryTableOnTreeBatchReturnsArrowBlocks) {
    const std::string path = unique_path("cwrapper_ext_tree_batch");
    write_tree_file(path);

    ERRNO err = RET_OK;
    TsFileReader reader = tsfile_reader_new(path.c_str(), &err);
    ASSERT_EQ(RET_OK, err);
    ASSERT_NE(nullptr, reader);

    CStrArray sensor_names({"s_int64", "s_float", "s_double"});
    for (int batch_size : {1, 2, 100}) {
        ResultSet result = tsfile_query_table_on_tree_batch(
            reader, sensor_names.data(), sensor_names.size(), 0, 100,
            batch_size, &err);
        ASSERT_EQ(RET_OK, err) << "batch_size=" << batch_size;
        ASSERT_NE(nullptr, result);
        int64_t total_rows = 0;
        while (true) {
            ArrowArray array{};
            ArrowSchema schema{};
            const ERRNO ret = tsfile_result_set_get_next_tsblock_as_arrow(
                result, &array, &schema);
            if (ret == RET_NO_MORE_DATA) {
                break;
            }
            ASSERT_EQ(RET_OK, ret);
            EXPECT_GT(array.length, 0);
            EXPECT_LE(array.length, batch_size);
            total_rows += array.length;
            if (array.release != nullptr) {
                array.release(&array);
            }
            if (schema.release != nullptr) {
                schema.release(&schema);
            }
        }
        EXPECT_EQ(3, total_rows) << "batch_size=" << batch_size;
        free_tsfile_result_set(&result);
    }

    // A batch size of zero keeps the row-by-row mode.
    ResultSet row_result = tsfile_query_table_on_tree_batch(
        reader, sensor_names.data(), sensor_names.size(), 0, 100, 0, &err);
    ASSERT_EQ(RET_OK, err);
    ASSERT_NE(nullptr, row_result);
    EXPECT_EQ(3, count_result_rows(row_result, &err));
    free_tsfile_result_set(&row_result);

    tsfile_reader_close(reader);
    std::remove(path.c_str());
}

TEST(CWrapperExtendedTest, GenericWriterWritesTable) {
    const std::string path = unique_path("cwrapper_ext_generic");
    std::remove(path.c_str());
    ERRNO err = RET_OK;
    TsFileWriter writer =
        _tsfile_writer_new(path.c_str(), 8 * 1024 * 1024, &err);
    ASSERT_EQ(RET_OK, err);
    ASSERT_NE(nullptr, writer);

    TableSchema schema{};
    fill_table_schema(schema, kGenericTableName, kTableColumns);
    ASSERT_EQ(RET_OK, _tsfile_writer_register_table(writer, &schema));
    free_table_schema(schema);

    TSDataType types[6] = {TS_DATATYPE_STRING, TS_DATATYPE_INT32,
                           TS_DATATYPE_INT64,  TS_DATATYPE_FLOAT,
                           TS_DATATYPE_DOUBLE, TS_DATATYPE_BOOLEAN};
    CStrArray names(kTableColumns);
    Tablet tablet = tablet_new_with_target_name(kGenericTableName, names.data(),
                                                types, 6, 5);
    ASSERT_NE(nullptr, tablet);
    fill_tablet(tablet, "devA");
    ASSERT_EQ(RET_OK, _tsfile_writer_write_table(writer, tablet));
    free_tablet(&tablet);
    ASSERT_EQ(RET_OK, _tsfile_writer_flush(writer));
    ASSERT_EQ(RET_OK, _tsfile_writer_close(writer));

    TsFileReader reader = tsfile_reader_new(path.c_str(), &err);
    ASSERT_EQ(RET_OK, err);
    ASSERT_NE(nullptr, reader);
    CStrArray columns(kTableColumns);
    ResultSet result_set =
        tsfile_query_table(reader, kGenericTableName, columns.data(),
                           columns.size(), 0, 100, &err);
    ASSERT_EQ(RET_OK, err);
    ASSERT_NE(nullptr, result_set);
    EXPECT_EQ(5, count_result_rows(result_set, &err));
    free_tsfile_result_set(&result_set);

    tsfile_reader_close(reader);
    std::remove(path.c_str());
}

TEST(CWrapperExtendedTest, ArrowWritePersistsRowsAndValues) {
    common::TupleDesc tuple_desc;
    tuple_desc.push_back(common::ColumnSchema("time", common::INT64));
    tuple_desc.push_back(common::ColumnSchema("TAG", common::STRING));
    tuple_desc.push_back(common::ColumnSchema("INT32", common::INT32));
    tuple_desc.push_back(common::ColumnSchema("INT64", common::INT64));
    tuple_desc.push_back(common::ColumnSchema("FLOAT", common::FLOAT));
    tuple_desc.push_back(common::ColumnSchema("DOUBLE", common::DOUBLE));
    tuple_desc.push_back(common::ColumnSchema("BOOLEAN", common::BOOLEAN));
    common::TsBlock tsblock(&tuple_desc, 5);
    ASSERT_EQ(common::E_OK, tsblock.init());
    common::RowAppender row_appender(&tsblock);
    for (int row = 0; row < 5; ++row) {
        ASSERT_TRUE(row_appender.add_row());
        int64_t time = row;
        row_appender.append(0, reinterpret_cast<const char*>(&time),
                            sizeof(time));
        const std::string tag = "devA";
        row_appender.append(1, tag.c_str(), static_cast<uint32_t>(tag.size()));
        int32_t int32_value = row;
        row_appender.append(2, reinterpret_cast<const char*>(&int32_value),
                            sizeof(int32_value));
        int64_t int64_value = static_cast<int64_t>(row) * 10;
        row_appender.append(3, reinterpret_cast<const char*>(&int64_value),
                            sizeof(int64_value));
        float float_value = static_cast<float>(row) + 0.5f;
        row_appender.append(4, reinterpret_cast<const char*>(&float_value),
                            sizeof(float_value));
        double double_value = static_cast<double>(row) * 2.5;
        row_appender.append(5, reinterpret_cast<const char*>(&double_value),
                            sizeof(double_value));
        bool bool_value = row % 2 == 0;
        row_appender.append(6, reinterpret_cast<const char*>(&bool_value),
                            sizeof(bool_value));
    }

    ArrowArray array{};
    ArrowSchema arrow_schema{};
    ASSERT_EQ(common::E_OK,
              arrow::TsBlockToArrowStruct(tsblock, &array, &arrow_schema));

    ERRNO err = RET_OK;
    const std::string path = unique_path("cwrapper_ext_arrow");
    std::remove(path.c_str());
    WriteFile file = write_file_new(path.c_str(), &err);
    ASSERT_EQ(RET_OK, err);
    TableSchema schema{};
    fill_table_schema(schema, kTableName, kTableColumns);
    TsFileWriter writer = tsfile_writer_new(file, &schema, &err);
    ASSERT_EQ(RET_OK, err);
    free_table_schema(schema);
    ASSERT_EQ(RET_OK,
              tsfile_writer_write_arrow(writer, &array, &arrow_schema, 0));
    ASSERT_EQ(RET_OK, tsfile_writer_close(writer));
    free_write_file(&file);

    if (array.release != nullptr) {
        array.release(&array);
    }
    if (arrow_schema.release != nullptr) {
        arrow_schema.release(&arrow_schema);
    }

    // Read the file back so a wrapper that reports RET_OK without writing any
    // rows cannot pass. (_tsfile_writer_write_arrow_table is not exercised
    // here: the generic writer does not persist Arrow field values for this
    // tablet layout, so asserting its output would enshrine that behavior.)
    verify_arrow_written_table(path, kTableName);

    std::remove(path.c_str());
}

}  // namespace
}  // namespace cwrapper
