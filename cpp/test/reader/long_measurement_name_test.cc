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

// A serialized chunk header embeds the measurement/column name, so a long name
// makes the header longer than the fixed 1024-byte window the chunk readers
// used to read. These cases write and read back names around that boundary
// (writing a table column name of 1018+ characters succeeded but
// the first read returned E_PARTIAL_READ).

#include <fcntl.h>
#include <gtest/gtest.h>

#include <cstdio>
#include <cstring>
#include <memory>
#include <string>
#include <vector>

#include "common/record.h"
#include "common/row_record.h"
#include "common/schema.h"
#include "common/tablet.h"
#include "file/write_file.h"
#include "reader/expression.h"
#include "reader/table_result_set.h"
#include "reader/tsfile_reader.h"
#include "reader/tsfile_tree_reader.h"
#include "writer/tsfile_table_writer.h"
#include "writer/tsfile_tree_writer.h"

using namespace storage;
using namespace common;

namespace {

const size_t kNameLengths[] = {1017, 1018, 1024, 4096, (1 << 20) + 1};
const char kTagValue[] = "device_id";

std::string make_name(size_t total_len) {
    const std::string alphabet = "abcdefghijklmnopqrstuvwxyz0123456789";
    std::string name;
    name.reserve(total_len);
    while (name.size() < total_len) {
        name += alphabet;
    }
    name.resize(total_len);
    return name;
}

class LongMeasurementNameTest : public ::testing::Test {
   protected:
    void SetUp() override { libtsfile_init(); }
    void TearDown() override { libtsfile_destroy(); }

    std::string make_file_name(size_t name_len) const {
        return std::string("long_measurement_name_test_") +
               testing::UnitTest::GetInstance()->current_test_info()->name() +
               "_" + std::to_string(name_len) + ".tsfile";
    }

    static void create_file(const std::string& file_name, WriteFile& file) {
        remove(file_name.c_str());
        int flags = O_WRONLY | O_CREAT | O_TRUNC;
#ifdef _WIN32
        flags |= O_BINARY;
#endif
        ASSERT_EQ(E_OK, file.create(file_name, flags, 0666));
    }

    // Table model: a short TAG column, a FIELD column whose name has
    // @p name_len characters, and a second short FIELD column. The long FIELD
    // chunk header is what used to overflow the reader's fixed read window.
    void check_table_field_name(size_t name_len) {
        const std::string long_name = make_name(name_len);
        const std::string file_name = make_file_name(name_len);
        WriteFile write_file;
        create_file(file_name, write_file);

        std::vector<MeasurementSchema*> measurement_schemas;
        std::vector<ColumnCategory> column_categories;
        measurement_schemas.emplace_back(
            new MeasurementSchema("tag0", TSDataType::STRING, TSEncoding::PLAIN,
                                  CompressionType::UNCOMPRESSED));
        column_categories.emplace_back(ColumnCategory::TAG);
        measurement_schemas.emplace_back(new MeasurementSchema(
            long_name, TSDataType::INT64, TSEncoding::PLAIN,
            CompressionType::UNCOMPRESSED));
        column_categories.emplace_back(ColumnCategory::FIELD);
        measurement_schemas.emplace_back(
            new MeasurementSchema("s1", TSDataType::INT64, TSEncoding::PLAIN,
                                  CompressionType::UNCOMPRESSED));
        column_categories.emplace_back(ColumnCategory::FIELD);
        std::unique_ptr<TableSchema> table_schema(
            new TableSchema("t", measurement_schemas, column_categories));

        const int kRows = 3;
        {
            TsFileTableWriter writer(&write_file, table_schema.get());
            Tablet tablet(table_schema->get_table_name(),
                          table_schema->get_measurement_names(),
                          table_schema->get_data_types(),
                          table_schema->get_column_categories(), kRows);
            char literal[] = "device_id";
            String literal_str(literal, std::strlen(literal));
            for (int i = 0; i < kRows; i++) {
                ASSERT_EQ(E_OK, tablet.add_timestamp(i, i));
                ASSERT_EQ(E_OK, tablet.add_value(i, "tag0", literal_str));
                ASSERT_EQ(E_OK, tablet.add_value(i, long_name,
                                                 static_cast<int64_t>(i)));
                ASSERT_EQ(E_OK, tablet.add_value(
                                    i, "s1", static_cast<int64_t>(100 + i)));
            }
            ASSERT_EQ(E_OK, writer.write_table(tablet));
            ASSERT_EQ(E_OK, writer.flush());
            ASSERT_EQ(E_OK, writer.close());
        }

        TsFileReader reader;
        ASSERT_EQ(E_OK, reader.open(file_name));
        ResultSet* result_set = nullptr;
        std::vector<std::string> columns{long_name, "s1"};
        ASSERT_EQ(E_OK, reader.query("t", columns, 0, kRows, result_set));
        auto* table_result_set = static_cast<TableResultSet*>(result_set);
        ASSERT_NE(table_result_set, nullptr);
        int64_t row_num = 0;
        bool has_next = false;
        while (true) {
            ASSERT_EQ(E_OK, table_result_set->next(has_next));
            if (!has_next) break;
            ASSERT_EQ(table_result_set->get_value<int64_t>(long_name), row_num);
            // The sibling column after the long-named chunk must stay readable.
            ASSERT_EQ(table_result_set->get_value<int64_t>("s1"),
                      100 + row_num);
            row_num++;
        }
        ASSERT_EQ(row_num, kRows);
        reader.destroy_query_data_set(table_result_set);
        ASSERT_EQ(E_OK, reader.close());
        remove(file_name.c_str());
    }

    // Table model: a TAG column with a long name. Tag values are resolved from
    // the device id instead of a value chunk, so this covers schema lookup and
    // tag-filter resolution with a long name. It passes without the reader fix;
    // it is coverage for long tag names, not evidence of the chunk-header bug
    // (the FIELD column case above is the regression case).
    void check_table_tag_name(size_t name_len) {
        const std::string long_name = make_name(name_len);
        const std::string file_name = make_file_name(name_len);
        WriteFile write_file;
        create_file(file_name, write_file);

        std::vector<MeasurementSchema*> measurement_schemas;
        std::vector<ColumnCategory> column_categories;
        measurement_schemas.emplace_back(new MeasurementSchema(
            long_name, TSDataType::STRING, TSEncoding::PLAIN,
            CompressionType::UNCOMPRESSED));
        column_categories.emplace_back(ColumnCategory::TAG);
        measurement_schemas.emplace_back(
            new MeasurementSchema("s0", TSDataType::INT64, TSEncoding::PLAIN,
                                  CompressionType::UNCOMPRESSED));
        column_categories.emplace_back(ColumnCategory::FIELD);
        std::unique_ptr<TableSchema> table_schema(
            new TableSchema("t", measurement_schemas, column_categories));

        const int kRows = 2;
        {
            TsFileTableWriter writer(&write_file, table_schema.get());
            Tablet tablet(table_schema->get_table_name(),
                          table_schema->get_measurement_names(),
                          table_schema->get_data_types(),
                          table_schema->get_column_categories(), kRows);
            char literal[] = "device_id";
            String literal_str(literal, std::strlen(literal));
            for (int i = 0; i < kRows; i++) {
                ASSERT_EQ(E_OK, tablet.add_timestamp(i, i));
                ASSERT_EQ(E_OK, tablet.add_value(i, long_name, literal_str));
                ASSERT_EQ(E_OK,
                          tablet.add_value(i, "s0", static_cast<int64_t>(i)));
            }
            ASSERT_EQ(E_OK, writer.write_table(tablet));
            ASSERT_EQ(E_OK, writer.flush());
            ASSERT_EQ(E_OK, writer.close());
        }

        TsFileReader reader;
        ASSERT_EQ(E_OK, reader.open(file_name));
        ResultSet* result_set = nullptr;
        std::vector<std::string> columns{long_name, "s0"};
        auto tag_filter =
            Expression::compare(long_name, Expression::CompareOp::EQ,
                                Expression::Literal::string(kTagValue));
        ASSERT_NE(tag_filter, nullptr);
        ASSERT_EQ(E_OK, reader.query("t", columns, 0, kRows, result_set,
                                     tag_filter.get(), nullptr));
        auto* table_result_set = static_cast<TableResultSet*>(result_set);
        ASSERT_NE(table_result_set, nullptr);
        char literal[] = "device_id";
        String expected_tag(literal, std::strlen(literal));
        int64_t row_num = 0;
        bool has_next = false;
        while (true) {
            ASSERT_EQ(E_OK, table_result_set->next(has_next));
            if (!has_next) break;
            ASSERT_EQ(table_result_set->get_value<int64_t>("s0"), row_num);
            String* tag_value =
                table_result_set->get_value<common::String*>(long_name);
            ASSERT_NE(tag_value, nullptr);
            ASSERT_EQ(tag_value->compare(expected_tag), 0);
            row_num++;
        }
        ASSERT_EQ(row_num, kRows);
        reader.destroy_query_data_set(table_result_set);
        ASSERT_EQ(E_OK, reader.close());
        remove(file_name.c_str());
    }

    // Tree model: the measurement name is embedded in the chunk header of the
    // non-aligned chunk, exercised through ChunkReader::load_by_meta().
    void check_tree_measurement_name(size_t name_len) {
        const std::string long_name = make_name(name_len);
        const std::string file_name = make_file_name(name_len);
        WriteFile write_file;
        create_file(file_name, write_file);

        std::string device_id = "root.db.d1";
        {
            TsFileTreeWriter writer(&write_file);
            auto* measurement =
                new MeasurementSchema(long_name, TSDataType::INT64);
            ASSERT_EQ(E_OK, writer.register_timeseries(device_id, measurement));
            delete measurement;
            TsRecord record(device_id, 0);
            ASSERT_EQ(E_OK,
                      record.add_point(long_name, static_cast<int64_t>(7)));
            ASSERT_EQ(E_OK, writer.write(record));
            ASSERT_EQ(E_OK, writer.flush());
            ASSERT_EQ(E_OK, writer.close());
        }

        TsFileTreeReader reader;
        ASSERT_EQ(E_OK, reader.open(file_name));
        ResultSet* result_set = nullptr;
        ASSERT_EQ(E_OK, reader.query(std::vector<std::string>{device_id},
                                     std::vector<std::string>{long_name},
                                     INT64_MIN, INT64_MAX, result_set));
        ASSERT_NE(result_set, nullptr);
        auto iter = result_set->iterator();
        int64_t rows = 0;
        while (iter.hasNext()) {
            Field* field = iter.next()->get_field(1);
            ASSERT_NE(field, nullptr);
            ASSERT_EQ(field->type_, INT64);
            ASSERT_EQ(field->get_value<int64_t>(), 7);
            rows++;
        }
        ASSERT_EQ(rows, 1);
        reader.destroy_query_data_set(result_set);
        ASSERT_EQ(E_OK, reader.close());
        remove(file_name.c_str());
    }
};

TEST_F(LongMeasurementNameTest, TableFieldColumnName) {
    for (size_t len : kNameLengths) {
        SCOPED_TRACE(::testing::Message() << "column name length=" << len);
        check_table_field_name(len);
    }
}

TEST_F(LongMeasurementNameTest, TableTagColumnName) {
    for (size_t len : kNameLengths) {
        SCOPED_TRACE(::testing::Message() << "column name length=" << len);
        check_table_tag_name(len);
    }
}

TEST_F(LongMeasurementNameTest, TreeMeasurementName) {
    for (size_t len : kNameLengths) {
        SCOPED_TRACE(::testing::Message() << "measurement name length=" << len);
        check_tree_measurement_name(len);
    }
}

}  // namespace
