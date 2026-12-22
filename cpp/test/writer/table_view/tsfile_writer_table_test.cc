/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * License); you may not use this file except in compliance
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

#include <random>
#include <sstream>
#include <tuple>

#include "common/global.h"
#include "common/record.h"
#include "common/schema.h"
#include "common/tablet.h"
#include "file/tsfile_io_writer.h"
#include "file/write_file.h"
#include "reader/tsfile_reader.h"
#include "writer/chunk_writer.h"
#include "writer/tsfile_table_writer.h"
using namespace storage;
using namespace common;

class TsFileWriterTableTest : public ::testing::Test {
   protected:
    void SetUp() override {
        libtsfile_init();
        file_name_ = std::string("tsfile_writer_table_test_") +
                     generate_random_string(10) + std::string(".tsfile");
        remove(file_name_.c_str());
        int flags = O_WRONLY | O_CREAT | O_TRUNC;
#ifdef _WIN32
        flags |= O_BINARY;
#endif
        mode_t mode = 0666;
        write_file_.create(file_name_, flags, mode);
    }
    void TearDown() override {
        remove(file_name_.c_str());
        libtsfile_destroy();
    }
    std::string file_name_;
    WriteFile write_file_;

   public:
    static std::string generate_random_string(int length) {
        std::random_device rd;
        std::mt19937 gen(rd());
        std::uniform_int_distribution<> dis(0, 61);

        const std::string chars =
            "0123456789"
            "abcdefghijklmnopqrstuvwxyz"
            "ABCDEFGHIJKLMNOPQRSTUVWXYZ";

        std::string random_string;

        for (int i = 0; i < length; ++i) {
            random_string += chars[dis(gen)];
        }

        return random_string;
    }

    static TableSchema* gen_table_schema(int table_num, int id_col_num = 5,
                                         int field_col_num = 5) {
        std::vector<MeasurementSchema*> measurement_schemas;
        std::vector<ColumnCategory> column_categories;
        int id_schema_num = id_col_num;
        int measurement_schema_num = field_col_num;
        for (int i = 0; i < id_schema_num; i++) {
            measurement_schemas.emplace_back(new MeasurementSchema(
                "id" + std::to_string(i), TSDataType::STRING, TSEncoding::PLAIN,
                CompressionType::UNCOMPRESSED));
            column_categories.emplace_back(ColumnCategory::TAG);
        }
        for (int i = 0; i < measurement_schema_num; i++) {
            measurement_schemas.emplace_back(new MeasurementSchema(
                "s" + std::to_string(i), TSDataType::INT64, TSEncoding::PLAIN,
                CompressionType::UNCOMPRESSED));
            column_categories.emplace_back(ColumnCategory::FIELD);
        }
        return new TableSchema("testTable" + std::to_string(table_num),
                               measurement_schemas, column_categories);
    }

    static storage::Tablet gen_tablet(TableSchema* table_schema, int offset,
                                      int device_num,
                                      int num_timestamp_per_device = 10) {
        storage::Tablet tablet(table_schema->get_measurement_names(),
                               table_schema->get_data_types(),
                               device_num * num_timestamp_per_device);
        static int timestamp = 0;
        for (int i = 0; i < device_num; i++) {
            PageArena pa;
            pa.init(512, MOD_DEFAULT);
            std::string device_str =
                std::string("device_id_") + std::to_string(i);
            String literal_str(device_str, pa);
            for (int l = 0; l < num_timestamp_per_device; l++) {
                int row_index = i * num_timestamp_per_device + l;
                tablet.add_timestamp(row_index, timestamp++);
                auto column_schemas = table_schema->get_measurement_schemas();
                for (const auto& column_schema : column_schemas) {
                    switch (column_schema->data_type_) {
                        case TSDataType::INT64:
                            tablet.add_value(row_index,
                                             column_schema->measurement_name_,
                                             static_cast<int64_t>(i));
                            break;
                        case TSDataType::STRING:
                            tablet.add_value(row_index,
                                             column_schema->measurement_name_,
                                             literal_str);
                            break;
                        default:
                            break;
                    }
                }
            }
        }
        return tablet;
    }
};

TEST_F(TsFileWriterTableTest, RegisterMovedSchemaAndReadWrittenValue) {
    TableSchema original(
        "moved", {new MeasurementSchema("value", INT64, PLAIN, UNCOMPRESSED)},
        {ColumnCategory::FIELD});
    auto schema = std::make_shared<TableSchema>(std::move(original));
    TsFileWriter writer;
    ASSERT_EQ(writer.init(&write_file_), E_OK);
    ASSERT_EQ(writer.register_table(schema), E_OK);

    Tablet tablet(schema->get_measurement_names(), schema->get_data_types(), 1);
    tablet.set_table_name("moved");
    ASSERT_EQ(tablet.add_timestamp(0, 17), E_OK);
    ASSERT_EQ(tablet.add_value(0, "value", int64_t(42)), E_OK);
    ASSERT_EQ(writer.write_table(tablet), E_OK);
    ASSERT_EQ(writer.close(), E_OK);

    TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), E_OK);
    ResultSet* result = nullptr;
    ASSERT_EQ(reader.query("moved", {"value"}, 0, INT64_MAX, result), E_OK);
    ASSERT_NE(result, nullptr);
    bool has_next = false;
    ASSERT_EQ(result->next(has_next), E_OK);
    ASSERT_TRUE(has_next);
    EXPECT_EQ(result->get_value<int64_t>("time"), 17);
    EXPECT_EQ(result->get_value<int64_t>("value"), 42);
    ASSERT_EQ(result->next(has_next), E_OK);
    EXPECT_FALSE(has_next);
    reader.destroy_query_data_set(result);
    ASSERT_EQ(reader.close(), E_OK);
}

TEST_F(TsFileWriterTableTest, MovedSchemaStillRejectsDuplicateColumns) {
    TableSchema original(
        "duplicates",
        {new MeasurementSchema("Value", INT64, PLAIN, UNCOMPRESSED),
         new MeasurementSchema("value", INT64, PLAIN, UNCOMPRESSED)},
        {ColumnCategory::FIELD, ColumnCategory::FIELD});
    auto schema = std::make_shared<TableSchema>(std::move(original));
    TsFileWriter writer;
    ASSERT_EQ(writer.init(&write_file_), E_OK);
    EXPECT_EQ(writer.register_table(schema), E_INVALID_ARG);
    EXPECT_EQ(writer.close(), E_OK);
}

TEST_F(TsFileWriterTableTest, WriteTableTest) {
    auto table_schema = gen_table_schema(0);
    auto tsfile_table_writer_ =
        std::make_shared<TsFileTableWriter>(&write_file_, table_schema);
    auto tablet = gen_tablet(table_schema, 0, 1);
    ASSERT_EQ(tsfile_table_writer_->write_table(tablet), common::E_OK);
    ASSERT_EQ(tsfile_table_writer_->close(), common::E_OK);

    TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), common::E_OK);
    ResultSet* result_set = nullptr;
    ASSERT_EQ(reader.query(table_schema->get_table_name(), {"s0"}, 0, INT32_MAX,
                           result_set),
              common::E_OK);
    auto* table_result_set = static_cast<TableResultSet*>(result_set);
    bool has_next = false;
    int64_t row_count = 0;
    while (true) {
        ASSERT_EQ(table_result_set->next(has_next), common::E_OK);
        if (!has_next) {
            break;
        }
        ++row_count;
    }
    EXPECT_EQ(row_count, 10);
    table_result_set->close();
    reader.destroy_query_data_set(table_result_set);
    ASSERT_EQ(reader.close(), common::E_OK);
    delete table_schema;
}

TEST_F(TsFileWriterTableTest, AddTsFilePropertyDelegatesToWriter) {
    auto table_schema = gen_table_schema(0);
    TsFileTableWriter writer(&write_file_, table_schema);
    const std::vector<uint8_t> before_flush = {'b', 'e', 'f', 'o', 'r', 'e'};
    const std::vector<uint8_t> after_flush = {0x00, 0xFF, 0x01};

    ASSERT_EQ(common::E_OK,
              writer.add_tsfile_property("table-property", before_flush));
    ASSERT_EQ(common::E_OK, writer.flush());
    ASSERT_EQ(common::E_OK,
              writer.add_tsfile_property("table-property", after_flush));
    ASSERT_EQ(common::E_OK, writer.close());
    ASSERT_EQ(common::E_FILE_WRITE_ERR,
              writer.add_tsfile_property("closed", after_flush));

    TsFileReader reader;
    ASSERT_EQ(common::E_OK, reader.open(file_name_));
    TsFileProperties properties = reader.get_tsfile_properties();
    ASSERT_FALSE(properties.at("table-property").is_null);
    EXPECT_EQ(after_flush, properties.at("table-property").value);
    EXPECT_EQ(common::E_OK, reader.close());
    delete table_schema;
}

TEST_F(TsFileWriterTableTest, WithoutTagAndMultiPage) {
    std::vector<MeasurementSchema*> measurement_schemas;
    std::vector<ColumnCategory> column_categories;
    measurement_schemas.resize(1);
    measurement_schemas[0] = new MeasurementSchema("value", DOUBLE);
    column_categories.emplace_back(ColumnCategory::FIELD);
    TableSchema* table_schema =
        new TableSchema("test_table", measurement_schemas, column_categories);
    auto tsfile_table_writer =
        std::make_shared<TsFileTableWriter>(&write_file_, table_schema);

    int cur_line = 0;
    for (int j = 0; j < 100; j++) {
        Tablet tablet = Tablet(table_schema->get_measurement_names(),
                               table_schema->get_data_types(), 10001);
        tablet.set_table_name("test_table");
        for (int i = 0; i < 10001; i++) {
            tablet.add_timestamp(i, static_cast<int64_t>(cur_line++));
            tablet.add_value(i, "value", i * 1.1);
        }
        tsfile_table_writer->write_table(tablet);
    }

    tsfile_table_writer->flush();
    tsfile_table_writer->close();

    TsFileReader reader;
    reader.open(write_file_.get_file_path());
    ResultSet* ret = nullptr;
    int ret_value = reader.query("test_table", {"value"}, 0, 50, ret);
    ASSERT_EQ(common::E_OK, ret_value);
    auto* table_result_set = (TableResultSet*)ret;
    bool has_next = false;
    cur_line = 0;
    while (IS_SUCC(table_result_set->next(has_next)) && has_next) {
        cur_line++;
        int64_t timestamp = table_result_set->get_value<int64_t>("time");
        ASSERT_EQ(table_result_set->get_value<double>("value"),
                  timestamp * 1.1);
    }
    ASSERT_EQ(cur_line, 51);
    table_result_set->close();
    reader.destroy_query_data_set(table_result_set);

    reader.close();
    delete table_schema;
}

TEST_F(TsFileWriterTableTest, WriteDisorderTest) {
    auto table_schema = gen_table_schema(0);
    auto tsfile_table_writer_ =
        std::make_shared<TsFileTableWriter>(&write_file_, table_schema);

    int device_num = 1;
    int num_timestamp_per_device = 10;
    int offset = 0;
    storage::Tablet tablet(table_schema->get_measurement_names(),
                           table_schema->get_data_types(),
                           device_num * num_timestamp_per_device);

    char* literal = new char[std::strlen("device_id") + 1];
    std::strcpy(literal, "device_id");
    String literal_str(literal, std::strlen("device_id"));
    for (int i = 0; i < device_num; i++) {
        for (int l = 0; l < num_timestamp_per_device; l++) {
            int row_index = i * num_timestamp_per_device + l;
            // disordered timestamp.
            tablet.add_timestamp(row_index, l > num_timestamp_per_device / 2
                                                ? l - num_timestamp_per_device
                                                : offset + l);
            auto column_schemas = table_schema->get_measurement_schemas();
            for (const auto& column_schema : column_schemas) {
                switch (column_schema->data_type_) {
                    case TSDataType::INT64:
                        tablet.add_value(row_index,
                                         column_schema->measurement_name_,
                                         static_cast<int64_t>(i));
                        break;
                    case TSDataType::STRING:
                        tablet.add_value(row_index,
                                         column_schema->measurement_name_,
                                         literal_str);
                        break;
                    default:
                        break;
                }
            }
        }
    }
    delete[] literal;

    ASSERT_EQ(tsfile_table_writer_->write_table(tablet),
              common::E_OUT_OF_ORDER);
    // The whole tablet is validated up front, so the out-of-order batch
    // writes no rows and leaves the writer usable; flush/close succeed.
    ASSERT_EQ(tsfile_table_writer_->flush(), common::E_OK);
    ASSERT_EQ(tsfile_table_writer_->close(), common::E_OK);
    delete table_schema;
}

TEST_F(TsFileWriterTableTest, WriteOutOfOrderThenCloseKeepsData) {
    // The sequential aligned write path must not poison the writer when a
    // pure out-of-order batch is rejected before any time row is written:
    // data written so far has to survive a later flush/close and the file
    // must stay readable.
    const bool parallel_enabled = common::get_parallel_write_enabled();
    common::set_parallel_write_enabled(false);

    std::vector<MeasurementSchema*> measurement_schemas;
    std::vector<ColumnCategory> column_categories;
    measurement_schemas.emplace_back(
        new MeasurementSchema("device", TSDataType::STRING));
    measurement_schemas.emplace_back(
        new MeasurementSchema("value", TSDataType::INT64));
    column_categories.emplace_back(ColumnCategory::TAG);
    column_categories.emplace_back(ColumnCategory::FIELD);
    TableSchema* table_schema =
        new TableSchema("test_table", measurement_schemas, column_categories);

    auto tsfile_table_writer =
        std::make_shared<TsFileTableWriter>(&write_file_, table_schema);

    const int normal_row_count = 10;
    Tablet normal_tablet(table_schema->get_measurement_names(),
                         table_schema->get_data_types(), normal_row_count);
    normal_tablet.set_table_name("test_table");
    for (int i = 0; i < normal_row_count; ++i) {
        normal_tablet.add_timestamp(i, static_cast<int64_t>(i));
        normal_tablet.add_value(i, "device", "d0");
        normal_tablet.add_value(i, "value", static_cast<int64_t>(i));
    }
    ASSERT_EQ(tsfile_table_writer->write_table(normal_tablet), common::E_OK);

    // A single out-of-order row (5 <= 9, the device's last timestamp) must be
    // rejected before any time point is appended.
    Tablet ooo_tablet(table_schema->get_measurement_names(),
                      table_schema->get_data_types(), 1);
    ooo_tablet.set_table_name("test_table");
    ooo_tablet.add_timestamp(0, static_cast<int64_t>(5));
    ooo_tablet.add_value(0, "device", "d0");
    ooo_tablet.add_value(0, "value", static_cast<int64_t>(-1));
    ASSERT_EQ(tsfile_table_writer->write_table(ooo_tablet),
              common::E_OUT_OF_ORDER);

    // The writer stays coherent: flush and close succeed, and the normal data
    // written before the failure is still readable.
    ASSERT_EQ(tsfile_table_writer->flush(), common::E_OK);
    ASSERT_EQ(tsfile_table_writer->close(), common::E_OK);

    TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), common::E_OK);
    ResultSet* result_set = nullptr;
    ASSERT_EQ(reader.query(table_schema->get_table_name(), {"value"}, 0,
                           INT32_MAX, result_set),
              common::E_OK);
    auto* table_result_set = static_cast<TableResultSet*>(result_set);
    bool has_next = false;
    int64_t row_count = 0;
    while (true) {
        ASSERT_EQ(table_result_set->next(has_next), common::E_OK);
        if (!has_next) {
            break;
        }
        ++row_count;
    }
    EXPECT_EQ(row_count, normal_row_count);
    table_result_set->close();
    reader.destroy_query_data_set(table_result_set);
    ASSERT_EQ(reader.close(), common::E_OK);

    common::set_parallel_write_enabled(parallel_enabled);
    delete table_schema;
}

TEST_F(TsFileWriterTableTest, WriteOutOfOrderAfterFlushRejected) {
    // The up-front order check must also catch a timestamp that is out
    // of order against data already flushed to disk, not just data still
    // held by the in-memory chunk writer.
    const bool parallel_enabled = common::get_parallel_write_enabled();
    common::set_parallel_write_enabled(false);

    std::vector<MeasurementSchema*> measurement_schemas;
    std::vector<ColumnCategory> column_categories;
    measurement_schemas.emplace_back(
        new MeasurementSchema("device", TSDataType::STRING));
    measurement_schemas.emplace_back(
        new MeasurementSchema("value", TSDataType::INT64));
    column_categories.emplace_back(ColumnCategory::TAG);
    column_categories.emplace_back(ColumnCategory::FIELD);
    TableSchema* table_schema =
        new TableSchema("test_table", measurement_schemas, column_categories);

    auto tsfile_table_writer =
        std::make_shared<TsFileTableWriter>(&write_file_, table_schema);

    Tablet normal_tablet(table_schema->get_measurement_names(),
                         table_schema->get_data_types(), 10);
    normal_tablet.set_table_name("test_table");
    for (int i = 0; i < 10; ++i) {
        normal_tablet.add_timestamp(i, static_cast<int64_t>(i));
        normal_tablet.add_value(i, "device", "d0");
        normal_tablet.add_value(i, "value", static_cast<int64_t>(i));
    }
    ASSERT_EQ(tsfile_table_writer->write_table(normal_tablet), common::E_OK);
    ASSERT_EQ(tsfile_table_writer->flush(), common::E_OK);

    // 5 <= 9, the last timestamp of d0 that was flushed above.
    Tablet ooo_tablet(table_schema->get_measurement_names(),
                      table_schema->get_data_types(), 1);
    ooo_tablet.set_table_name("test_table");
    ooo_tablet.add_timestamp(0, static_cast<int64_t>(5));
    ooo_tablet.add_value(0, "device", "d0");
    ooo_tablet.add_value(0, "value", static_cast<int64_t>(-1));
    ASSERT_EQ(tsfile_table_writer->write_table(ooo_tablet),
              common::E_OUT_OF_ORDER);
    ASSERT_EQ(tsfile_table_writer->close(), common::E_OK);

    common::set_parallel_write_enabled(parallel_enabled);
    delete table_schema;
}

// Tablet::reset asserts the capacity precondition in debug builds.
#ifdef NDEBUG
TEST_F(TsFileWriterTableTest, RejectsOversizedRowCountBeforeWriting) {
    std::unique_ptr<TableSchema> schema(gen_table_schema(0, 0, 1));
    TsFileTableWriter writer(&write_file_, schema.get());
    Tablet tablet(schema->get_measurement_names(), schema->get_data_types(), 1);
    tablet.set_table_name(schema->get_table_name());
    tablet.reset(2);
    ASSERT_EQ(writer.write_table(tablet), E_OUT_OF_RANGE);

    tablet.reset();
    ASSERT_EQ(tablet.add_timestamp(0, 7), E_OK);
    ASSERT_EQ(tablet.add_value(0, "s0", int64_t(42)), E_OK);
    ASSERT_EQ(writer.write_table(tablet), E_OK);
    ASSERT_EQ(writer.close(), E_OK);

    TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), E_OK);
    ResultSet* result = nullptr;
    ASSERT_EQ(reader.query(schema->get_table_name(), {"s0"}, INT64_MIN,
                           INT64_MAX, result),
              E_OK);
    bool has_next = false;
    ASSERT_EQ(result->next(has_next), E_OK);
    ASSERT_TRUE(has_next);
    EXPECT_EQ(result->get_value<int64_t>("time"), 7);
    EXPECT_EQ(result->get_value<int64_t>("s0"), 42);
    ASSERT_EQ(result->next(has_next), E_OK);
    EXPECT_FALSE(has_next);
    reader.destroy_query_data_set(result);
    ASSERT_EQ(reader.close(), E_OK);
}
#endif

TEST_F(TsFileWriterTableTest, CheckOrderAcrossInterleavedDeviceRanges) {
    std::unique_ptr<TableSchema> schema(gen_table_schema(0, 1, 1));
    TsFileTableWriter writer(&write_file_, schema.get());
    Tablet previous(schema->get_measurement_names(), schema->get_data_types(),
                    1);
    previous.set_table_name(schema->get_table_name());
    ASSERT_EQ(previous.add_timestamp(0, 2), E_OK);
    ASSERT_EQ(previous.add_value(0, "id0", "b"), E_OK);
    ASSERT_EQ(previous.add_value(0, "s0", int64_t(0)), E_OK);
    ASSERT_EQ(writer.write_table(previous), E_OK);

    Tablet rows(schema->get_measurement_names(), schema->get_data_types(), 4);
    rows.set_table_name(schema->get_table_name());
    const char* devices[] = {"a", "a", "b", "a"};
    const int64_t times[] = {10, 11, 1, 12};
    for (uint32_t i = 0; i < 4; ++i) {
        ASSERT_EQ(rows.add_timestamp(i, times[i]), E_OK);
        ASSERT_EQ(rows.add_value(i, "id0", devices[i]), E_OK);
        ASSERT_EQ(rows.add_value(i, "s0", static_cast<int64_t>(i)), E_OK);
    }
    EXPECT_EQ(writer.write_table(rows), E_OUT_OF_ORDER);  // b starts before 2.
    ASSERT_EQ(rows.add_timestamp(2, 3), E_OK);
    ASSERT_EQ(rows.add_timestamp(3, 9), E_OK);
    EXPECT_EQ(writer.write_table(rows), E_OUT_OF_ORDER);  // a returns to 9.
    // A failed batch leaves both devices untouched; the corrected rows can
    // be submitted again, even though b starts earlier than a.
    ASSERT_EQ(rows.add_timestamp(3, 12), E_OK);
    EXPECT_EQ(writer.write_table(rows), E_OK);
    EXPECT_EQ(writer.close(), E_OK);
}

class MinimumTableTimestampTest
    : public TsFileWriterTableTest,
      public ::testing::WithParamInterface<std::tuple<bool, bool>> {
   protected:
    void SetUp() override {
        TsFileWriterTableTest::SetUp();
        previous_policy_ = g_config_value_.allow_non_decreasing_timestamps_;
        common::set_allow_non_decreasing_timestamps(std::get<0>(GetParam()));
    }

    void TearDown() override {
        common::set_allow_non_decreasing_timestamps(previous_policy_);
        TsFileWriterTableTest::TearDown();
    }

   private:
    bool previous_policy_;
};

TEST_P(MinimumTableTimestampTest, DuplicateThenContinue) {
    const bool allow_equal = std::get<0>(GetParam());
    const bool flush_first = std::get<1>(GetParam());
    std::unique_ptr<TableSchema> schema(gen_table_schema(0, 0, 1));
    TsFileTableWriter writer(&write_file_, schema.get());
    Tablet row(schema->get_measurement_names(), schema->get_data_types(), 1);
    row.set_table_name(schema->get_table_name());
    ASSERT_EQ(row.add_timestamp(0, INT64_MIN), E_OK);
    ASSERT_EQ(row.add_value(0, "s0", int64_t(1)), E_OK);
    ASSERT_EQ(writer.write_table(row), E_OK);
    if (flush_first) {
        ASSERT_EQ(writer.flush(), E_OK);
    }

    ASSERT_EQ(row.add_value(0, "s0", int64_t(2)), E_OK);
    EXPECT_EQ(writer.write_table(row), allow_equal ? E_OK : E_OUT_OF_ORDER);
    ASSERT_EQ(row.add_timestamp(0, INT64_MIN + 1), E_OK);
    ASSERT_EQ(row.add_value(0, "s0", int64_t(3)), E_OK);
    ASSERT_EQ(writer.write_table(row), E_OK);
    ASSERT_EQ(writer.close(), E_OK);

    TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), E_OK);
    ResultSet* result = nullptr;
    ASSERT_EQ(reader.query(schema->get_table_name(), {"s0"}, INT64_MIN,
                           INT64_MIN + 1, result),
              E_OK);
    const std::vector<int64_t> expected = allow_equal
                                              ? std::vector<int64_t>{1, 2, 3}
                                              : std::vector<int64_t>{1, 3};
    bool has_next = false;
    for (int64_t value : expected) {
        ASSERT_EQ(result->next(has_next), E_OK);
        ASSERT_TRUE(has_next);
        EXPECT_EQ(result->get_value<int64_t>("s0"), value);
        EXPECT_EQ(result->get_value<int64_t>("time"),
                  value == 3 ? INT64_MIN + 1 : INT64_MIN);
    }
    ASSERT_EQ(result->next(has_next), E_OK);
    EXPECT_FALSE(has_next);
    reader.destroy_query_data_set(result);
    ASSERT_EQ(reader.close(), E_OK);
}

INSTANTIATE_TEST_SUITE_P(TimestampPoliciesAndFlush, MinimumTableTimestampTest,
                         ::testing::Combine(::testing::Bool(),
                                            ::testing::Bool()));

TEST_F(TsFileWriterTableTest, WriteTableTestMultiFlush) {
    auto table_schema = gen_table_schema(0);
    auto tsfile_table_writer_ = std::make_shared<TsFileTableWriter>(
        &write_file_, table_schema, 2 * 1024);
    for (int i = 0; i < 100; i++) {
        auto tablet = gen_tablet(table_schema, i * 10000, 1, 10000);
        ASSERT_EQ(tsfile_table_writer_->write_table(tablet), common::E_OK);
    }
    ASSERT_EQ(tsfile_table_writer_->flush(), common::E_OK);
    ASSERT_EQ(tsfile_table_writer_->close(), common::E_OK);
    delete table_schema;
}

TEST_F(TsFileWriterTableTest, WriteNonExistColumnTest) {
    auto table_schema = gen_table_schema(0);
    auto tsfile_table_writer_ =
        std::make_shared<TsFileTableWriter>(&write_file_, table_schema);

    auto measurment_schemas = table_schema->get_measurement_schemas();
    auto column_categories = table_schema->get_column_categories();
    measurment_schemas.emplace_back(
        std::make_shared<MeasurementSchema>("non_exist", TSDataType::INT64));
    column_categories.emplace_back(ColumnCategory::FIELD);
    std::vector<ColumnSchema> column_schemas;
    for (size_t i = 0; i < measurment_schemas.size(); ++i) {
        column_schemas.emplace_back(measurment_schemas[i]->measurement_name_,
                                    measurment_schemas[i]->data_type_,
                                    measurment_schemas[i]->compression_type_,
                                    measurment_schemas[i]->encoding_,
                                    column_categories[i]);
    }
    auto write_table_schema =
        TableSchema(table_schema->get_table_name(), column_schemas);

    auto tablet = gen_tablet(&write_table_schema, 0, 1);
    ASSERT_EQ(tsfile_table_writer_->write_table(tablet),
              common::E_COLUMN_NOT_EXIST);
    tsfile_table_writer_->close();
    delete table_schema;
}

TEST_F(TsFileWriterTableTest, WriteNonExistTableTest) {
    auto table_schema = gen_table_schema(0);
    auto tsfile_table_writer_ =
        std::make_shared<TsFileTableWriter>(&write_file_, table_schema);
    auto tablet = gen_tablet(table_schema, 0, 1);
    tablet.set_table_name("non_exist");
    ASSERT_EQ(tsfile_table_writer_->write_table(tablet),
              common::E_TABLE_NOT_EXIST);
    tsfile_table_writer_->close();
    delete table_schema;
}

TEST_F(TsFileWriterTableTest, WriterWithMemoryThreshold) {
    auto table_schema = gen_table_schema(0);
    auto tsfile_table_writer_ = std::make_shared<TsFileTableWriter>(
        &write_file_, table_schema, 256 * 1024 * 1024);
    ASSERT_EQ(common::g_config_value_.chunk_group_size_threshold_,
              256 * 1024 * 1024);
    tsfile_table_writer_->close();
    delete table_schema;
}

TEST_F(TsFileWriterTableTest, ReorderedTagsPreserveDeviceAndValues) {
    std::unique_ptr<TableSchema> schema(gen_table_schema(0, 2, 1));
    TsFileTableWriter writer(&write_file_, schema.get());
    const std::vector<std::string> names = {"id1", "s0", "id0"};
    const std::vector<TSDataType> types = {STRING, INT64, STRING};
    Tablet reordered(names, types, 1);
    Tablet categorized(
        schema->get_table_name(), names, types,
        {ColumnCategory::TAG, ColumnCategory::FIELD, ColumnCategory::TAG}, 1);
    Tablet ordered(schema->get_measurement_names(), schema->get_data_types(),
                   1);
    int64_t time = 1;
    for (Tablet* tablet : {&reordered, &categorized, &ordered}) {
        ASSERT_EQ(tablet->add_timestamp(0, time), E_OK);
        ASSERT_EQ(tablet->add_value(0, "id0", "north"), E_OK);
        ASSERT_EQ(tablet->add_value(0, "id1", "pump"), E_OK);
        ASSERT_EQ(tablet->add_value(0, "s0", 100 + time), E_OK);
        ASSERT_EQ(writer.write_table(*tablet), E_OK);
        ++time;
    }
    ASSERT_EQ(writer.close(), E_OK);

    TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), E_OK);
    std::vector<std::shared_ptr<IDeviceID>> devices;
    ASSERT_EQ(reader.get_all_devices(schema->get_table_name(), devices), E_OK);
    EXPECT_EQ(devices.size(), 1u);
    ResultSet* result = nullptr;
    ASSERT_EQ(reader.query(schema->get_table_name(), {"id0", "id1", "s0"}, 0,
                           INT64_MAX, result),
              E_OK);
    bool has_next = false;
    for (int64_t expected_time = 1; expected_time <= 3; ++expected_time) {
        ASSERT_EQ(result->next(has_next), E_OK);
        ASSERT_TRUE(has_next);
        EXPECT_EQ(result->get_value<int64_t>("time"), expected_time);
        EXPECT_EQ(result->get_value<common::String*>("id0")->to_std_string(),
                  "north");
        EXPECT_EQ(result->get_value<common::String*>("id1")->to_std_string(),
                  "pump");
        EXPECT_EQ(result->get_value<int64_t>("s0"), 100 + expected_time);
    }
    ASSERT_EQ(result->next(has_next), E_OK);
    EXPECT_FALSE(has_next);
    reader.destroy_query_data_set(result);
    ASSERT_EQ(reader.close(), E_OK);
}

TEST_F(TsFileWriterTableTest, ReorderedTagsKeepMissingTagPosition) {
    TableSchema schema("t", {{"site", STRING, ColumnCategory::TAG},
                             {"v", INT64, ColumnCategory::FIELD},
                             {"line", STRING, ColumnCategory::TAG},
                             {"unit", STRING, ColumnCategory::TAG}});
    TsFileTableWriter writer(&write_file_, &schema);
    Tablet tablet({"unit", "site", "v"}, {STRING, STRING, INT64}, 2);
    for (int i = 0; i < 2; ++i) {
        ASSERT_EQ(E_OK, tablet.add_timestamp(i, i + 1));
        ASSERT_EQ(E_OK, tablet.add_value(i, "site", i == 0 ? "A" : "B"));
        ASSERT_EQ(E_OK, tablet.add_value(i, "unit", "pump"));
        ASSERT_EQ(E_OK, tablet.add_value(i, "v", int64_t(10 + i)));
    }
    ASSERT_EQ(E_OK, writer.write_table(tablet));
    ASSERT_EQ(E_OK, writer.close());

    TsFileReader reader;
    ASSERT_EQ(E_OK, reader.open(file_name_));
    ResultSet* rows = nullptr;
    ASSERT_EQ(E_OK,
              reader.query("t", {"site", "line", "unit", "v"}, 0, 10, rows));
    bool more = false;
    for (int i = 0; i < 2; ++i) {
        ASSERT_EQ(E_OK, rows->next(more));
        ASSERT_TRUE(more);
        EXPECT_EQ(i == 0 ? "A" : "B",
                  rows->get_value<String*>("site")->to_std_string());
        EXPECT_TRUE(rows->is_null("line"));
        ASSERT_FALSE(rows->is_null("unit"));
        EXPECT_EQ("pump", rows->get_value<String*>("unit")->to_std_string());
        EXPECT_EQ(10 + i, rows->get_value<int64_t>("v"));
    }
    ASSERT_EQ(E_OK, rows->next(more));
    EXPECT_FALSE(more);
    reader.destroy_query_data_set(rows);
    ASSERT_EQ(E_OK, reader.close());
}

TEST_F(TsFileWriterTableTest, MissingAndNullTrailingTagsRejectOlderTime) {
    TableSchema schema("t", {{"site", STRING, ColumnCategory::TAG},
                             {"line", STRING, ColumnCategory::TAG},
                             {"unit", STRING, ColumnCategory::TAG},
                             {"v", INT64, ColumnCategory::FIELD}});
    TsFileTableWriter writer(&write_file_, &schema);

    Tablet first({"site", "line", "v"}, {STRING, STRING, INT64}, 1);
    ASSERT_EQ(E_OK, first.add_timestamp(0, 10));
    ASSERT_EQ(E_OK, first.add_value(0, "site", "A"));
    ASSERT_EQ(E_OK, first.add_value(0, "v", int64_t(101)));
    ASSERT_EQ(E_OK, writer.write_table(first));

    Tablet next({"site", "unit", "v"}, {STRING, STRING, INT64}, 1);
    ASSERT_EQ(E_OK, next.add_timestamp(0, 9));
    ASSERT_EQ(E_OK, next.add_value(0, "site", "A"));
    ASSERT_EQ(E_OK, next.add_value(0, "v", int64_t(102)));
    EXPECT_EQ(E_OUT_OF_ORDER, writer.write_table(next));
    EXPECT_EQ(E_OK, writer.close());
}

TEST_F(TsFileWriterTableTest, EmptyTagWrite) {
    std::vector<MeasurementSchema*> measurement_schemas;
    std::vector<ColumnCategory> column_categories;
    measurement_schemas.resize(3);
    measurement_schemas[0] = new MeasurementSchema("device1", STRING);
    measurement_schemas[1] = new MeasurementSchema("device2", STRING);
    measurement_schemas[2] = new MeasurementSchema("value", DOUBLE);
    column_categories.emplace_back(ColumnCategory::TAG);
    column_categories.emplace_back(ColumnCategory::TAG);
    column_categories.emplace_back(ColumnCategory::FIELD);
    TableSchema* table_schema =
        new TableSchema("test_table", measurement_schemas, column_categories);
    auto tsfile_table_writer =
        std::make_shared<TsFileTableWriter>(&write_file_, table_schema);
    Tablet tablet = Tablet(table_schema->get_measurement_names(),
                           table_schema->get_data_types());
    tablet.set_table_name("test_table");
    for (int i = 0; i < 100; i++) {
        tablet.add_timestamp(i, static_cast<int64_t>(i));
        tablet.add_value(i, "device1",
                         std::string("device" + std::to_string(i)).c_str());
        tablet.add_value(i, "device2", "");
        tablet.add_value(i, "value", i * 1.1);
    }
    tsfile_table_writer->write_table(tablet);
    tsfile_table_writer->flush();
    tsfile_table_writer->close();

    TsFileReader reader;
    reader.open(write_file_.get_file_path());
    ResultSet* ret = nullptr;
    int ret_value =
        reader.query("test_table", {"device1", "device2", "value"}, 0, 50, ret);
    ASSERT_EQ(common::E_OK, ret_value);

    ASSERT_EQ(ret_value, 0);
    auto* table_result_set = (TableResultSet*)ret;
    bool has_next = false;
    int cur_line = 0;
    while (IS_SUCC(table_result_set->next(has_next)) && has_next) {
        cur_line++;
        int64_t timestamp = table_result_set->get_value<int64_t>("time");
        ASSERT_EQ(table_result_set->get_value<common::String*>("device1")
                      ->to_std_string(),
                  "device" + std::to_string(timestamp));
        ASSERT_EQ(table_result_set->get_value<double>("value"),
                  timestamp * 1.1);
    }
    ASSERT_EQ(cur_line, 51);
    table_result_set->close();
    reader.destroy_query_data_set(table_result_set);

    reader.close();
    delete table_schema;
}

TEST_F(TsFileWriterTableTest, WritehDataTypeMisMatch) {
    auto table_schema = gen_table_schema(0);
    auto tsfile_table_writer_ = std::make_shared<TsFileTableWriter>(
        &write_file_, table_schema, 256 * 1024 * 1024);
    int device_num = 3;
    int num_timestamp_per_device = 10;
    int offset = 0;
    auto datatypes = table_schema->get_data_types();

    datatypes[6] = TSDataType::INT32;
    storage::Tablet tablet(table_schema->get_measurement_names(), datatypes,
                           device_num * num_timestamp_per_device);

    char* literal = new char[std::strlen("device_id") + 1];
    std::strcpy(literal, "device_id");
    String literal_str(literal, std::strlen("device_id"));
    for (int i = 0; i < device_num; i++) {
        for (int l = 0; l < num_timestamp_per_device; l++) {
            int row_index = i * num_timestamp_per_device + l;
            tablet.add_timestamp(row_index, offset + l);
            auto column_schemas = table_schema->get_measurement_schemas();
            for (size_t idx = 0; idx < column_schemas.size(); idx++) {
                switch (datatypes[idx]) {
                    case TSDataType::INT64:
                        tablet.add_value(row_index,
                                         column_schemas[idx]->measurement_name_,
                                         static_cast<int64_t>(i));
                        break;
                    case TSDataType::INT32:
                        tablet.add_value(row_index,
                                         column_schemas[idx]->measurement_name_,
                                         static_cast<int32_t>(i));
                        break;
                    case TSDataType::STRING:
                        tablet.add_value(row_index,
                                         column_schemas[idx]->measurement_name_,
                                         literal_str);
                        break;
                    default:
                        break;
                }
            }
        }
    }
    delete[] literal;
    delete table_schema;

    ASSERT_EQ(E_TYPE_NOT_MATCH, tsfile_table_writer_->write_table(tablet));
    tsfile_table_writer_->close();
}

TEST_F(TsFileWriterTableTest, WriteAndReadSimple) {
    std::vector<MeasurementSchema*> measurement_schemas;
    std::vector<ColumnCategory> column_categories;
    measurement_schemas.resize(2);
    measurement_schemas[0] = new MeasurementSchema("device", STRING);
    measurement_schemas[1] = new MeasurementSchema("value", DOUBLE);
    column_categories.emplace_back(ColumnCategory::TAG);
    column_categories.emplace_back(ColumnCategory::FIELD);
    TableSchema* table_schema =
        new TableSchema("test_table", measurement_schemas, column_categories);
    auto tsfile_table_writer =
        std::make_shared<TsFileTableWriter>(&write_file_, table_schema);
    Tablet tablet = Tablet(table_schema->get_measurement_names(),
                           table_schema->get_data_types());
    tablet.set_table_name("test_table");
    for (int i = 0; i < 100; i++) {
        tablet.add_timestamp(i, static_cast<int64_t>(i));
        tablet.add_value(i, "device",
                         std::string("device" + std::to_string(i)).c_str());
        tablet.add_value(i, "value", i * 1.1);
    }
    tsfile_table_writer->write_table(tablet);
    tsfile_table_writer->flush();
    tsfile_table_writer->close();

    TsFileReader reader;
    reader.open(write_file_.get_file_path());
    ResultSet* ret = nullptr;
    std::vector<std::string> column_names = {"device", "VALUE"};
    int ret_value = reader.query("test_table", column_names, 0, 50, ret);
    ASSERT_EQ(common::E_OK, ret_value);

    ASSERT_EQ(ret_value, 0);
    auto* table_result_set = (TableResultSet*)ret;
    auto metadata = ret->get_metadata();
    ASSERT_EQ(metadata->get_column_name(column_names.size() + 1), "value");
    bool has_next = false;
    int cur_line = 0;
    while (IS_SUCC(table_result_set->next(has_next)) && has_next) {
        cur_line++;
        int64_t timestamp = table_result_set->get_value<int64_t>("time");
        ASSERT_EQ(table_result_set->get_value<common::String*>("device")
                      ->to_std_string(),
                  "device" + std::to_string(timestamp));
        ASSERT_EQ(table_result_set->get_value<double>("VaLue"),
                  timestamp * 1.1);
    }
    ASSERT_EQ(cur_line, 51);
    table_result_set->close();
    reader.destroy_query_data_set(table_result_set);

    reader.close();
    delete table_schema;
}

TEST_F(TsFileWriterTableTest, DuplicateColumnName) {
    std::vector<MeasurementSchema*> measurement_schemas;
    std::vector<ColumnCategory> column_categories;
    measurement_schemas.resize(3);
    measurement_schemas[0] = new MeasurementSchema("device", STRING);
    column_categories.emplace_back(ColumnCategory::TAG);
    measurement_schemas[1] = new MeasurementSchema("Device", STRING);
    column_categories.emplace_back(ColumnCategory::TAG);
    measurement_schemas[2] = new MeasurementSchema("value", DOUBLE);
    column_categories.emplace_back(ColumnCategory::FIELD);
    TableSchema* table_schema =
        new TableSchema("test_table", measurement_schemas, column_categories);
    auto tsfile_table_writer =
        std::make_shared<TsFileTableWriter>(&write_file_, table_schema);
    Tablet tablet = Tablet(table_schema->get_measurement_names(),
                           table_schema->get_data_types());
    tablet.set_table_name("test_table");
    ASSERT_EQ(E_INVALID_ARG, tablet.add_timestamp(0, 10));
    ASSERT_EQ(E_INVALID_ARG, tablet.add_value(1, 1, 10));
    ASSERT_EQ(E_INVALID_ARG, tablet.add_value(1, "test", 10));
    std::vector<MeasurementSchema> measurement_schemas2;
    for (int i = 0; i < 2; i++) {
        measurement_schemas2.push_back(*measurement_schemas[i]);
    }
    Tablet tablet1 = Tablet(
        "test_table",
        std::make_shared<std::vector<MeasurementSchema>>(measurement_schemas2));
    tablet1.set_table_name("test_table");
    ASSERT_EQ(E_INVALID_ARG, tablet1.add_timestamp(0, 10));
    ASSERT_EQ(E_INVALID_ARG, tablet1.add_value(1, 1, 10));
    ASSERT_EQ(E_INVALID_ARG, tablet1.add_value(1, "test", 10));

    ASSERT_EQ(E_INVALID_ARG, tsfile_table_writer->write_table(tablet));
    ASSERT_EQ(E_INVALID_ARG, tsfile_table_writer->register_table(
                                 std::make_shared<TableSchema>(*table_schema)));
    delete table_schema;
}

TEST_F(TsFileWriterTableTest, WriteWithNullAndEmptyTag) {
    std::vector<MeasurementSchema*> measurement_schemas;
    std::vector<ColumnCategory> column_categories;
    for (int i = 0; i < 3; i++) {
        measurement_schemas.emplace_back(new MeasurementSchema(
            "id" + std::to_string(i), TSDataType::STRING));
        column_categories.emplace_back(ColumnCategory::TAG);
    }
    measurement_schemas.emplace_back(new MeasurementSchema("value", DOUBLE));
    column_categories.emplace_back(ColumnCategory::FIELD);
    auto table_schema =
        new TableSchema("testTable", measurement_schemas, column_categories);
    auto tsfile_table_writer =
        std::make_shared<TsFileTableWriter>(&write_file_, table_schema);
    int time = 0;
    Tablet tablet = Tablet(table_schema->get_measurement_names(),
                           table_schema->get_data_types(), 10);

    for (int i = 0; i < 10; i++) {
        tablet.add_timestamp(i, static_cast<int64_t>(time++));
        tablet.add_value(i, "ID0", "tag1");
        tablet.add_value(i, 1, "tag2");
        tablet.add_value(i, 2, "tag3");
        tablet.add_value(i, 3, 100.0f);
    }

    tsfile_table_writer->write_table(tablet);
    Tablet tablet2 = Tablet(table_schema->get_measurement_names(),
                            table_schema->get_data_types(), 10);

    for (int i = 0; i < 10; i++) {
        tablet2.add_timestamp(i, static_cast<int64_t>(time++));
        tablet2.add_value(i, 0, i % 2 == 0 ? "" : "tag4");
        tablet2.add_value(i, 1, i % 2 == 1 ? "" : "tag5");
        tablet2.add_value(i, 2, i % 3 == 0 ? "" : "tag6");
        tablet2.add_value(i, 3, 101.0f);
    }
    tsfile_table_writer->write_table(tablet2);

    Tablet tablet3 = Tablet(table_schema->get_measurement_names(),
                            table_schema->get_data_types(), 10);
    for (int i = 0; i < 10; i++) {
        tablet3.add_timestamp(i, static_cast<int64_t>(time++));
        tablet3.add_value(i, 0, "tag7");
        if (i % 2 == 0) {
            tablet3.add_value(i, 1, "tag8\0ta");
        } else {
            tablet3.add_value(i, 2, "tag9");
        }
        tablet3.add_value(i, 3, 102.0f);
    }

    tsfile_table_writer->write_table(tablet3);
    tsfile_table_writer->flush();
    tsfile_table_writer->close();

    delete table_schema;

    TsFileReader reader;
    reader.open(write_file_.get_file_path());
    ResultSet* ret = nullptr;
    int ret_value =
        reader.query("testTable", {"id0", "id1", "id2", "value"}, 0, 50, ret);
    ASSERT_EQ(common::E_OK, ret_value);

    auto table_result_set = (TableResultSet*)ret;
    bool has_next = false;
    auto schema = table_result_set->get_metadata();
    while (IS_SUCC(table_result_set->next(has_next)) && has_next) {
        int64_t timestamp = table_result_set->get_value<int64_t>(1);
        switch (timestamp) {
            case 0: {
                // All tag fields have valid values.
                ASSERT_EQ(common::String(std::string("tag1")),
                          *table_result_set->get_value<common::String*>(2));
                ASSERT_EQ(common::String(std::string("tag2")),
                          *table_result_set->get_value<common::String*>(3));
                ASSERT_EQ(common::String(std::string("tag3")),
                          *table_result_set->get_value<common::String*>(4));
                ASSERT_EQ(100.0f, table_result_set->get_value<double>(5));
                break;
            }
            case 10: {
                // The first and last tag fields are empty strings.
                ASSERT_EQ(common::String(std::string("")),
                          *table_result_set->get_value<common::String*>(2));
                ASSERT_EQ(common::String(std::string("tag5")),
                          *table_result_set->get_value<common::String*>(3));
                ASSERT_EQ(common::String(std::string("")),
                          *table_result_set->get_value<common::String*>(4));
                ASSERT_EQ(101.0f, table_result_set->get_value<double>(5));
                break;
            }
            case 11: {
                // The middle tag field is an empty string.
                ASSERT_EQ(common::String(std::string("tag4")),
                          *table_result_set->get_value<common::String*>(2));
                ASSERT_EQ(common::String(std::string("")),
                          *table_result_set->get_value<common::String*>(3));
                ASSERT_EQ(common::String(std::string("tag6")),
                          *table_result_set->get_value<common::String*>(4));
                ASSERT_EQ(101.0f, table_result_set->get_value<double>(5));
                break;
            }
            case 20: {
                // The last tag field is null.
                ASSERT_EQ(common::String(std::string("tag7")),
                          *table_result_set->get_value<common::String*>(2));
                ASSERT_EQ(common::String(std::string("tag8\0ta")),
                          *table_result_set->get_value<common::String*>(3));
                ASSERT_TRUE(table_result_set->is_null(4));
                ASSERT_EQ(102.0f, table_result_set->get_value<double>(5));
                break;
            }
            case 21: {
                // The middle tag field is null.
                ASSERT_EQ(common::String(std::string("tag7")),
                          *table_result_set->get_value<common::String*>(2));
                ASSERT_EQ(common::String(std::string("tag9")),
                          *table_result_set->get_value<common::String*>(4));
                ASSERT_TRUE(table_result_set->is_null(3));
                ASSERT_EQ(102.0f, table_result_set->get_value<double>(5));
                break;
            }
            default:
                break;
        }
    }
    reader.destroy_query_data_set(table_result_set);
    ASSERT_EQ(reader.close(), common::E_OK);
}

TEST_F(TsFileWriterTableTest, MultiDeviceMultiFields) {
    common::config_set_max_degree_of_index_node(5);
    auto table_schema = gen_table_schema(0, 1, 100);
    auto tsfile_table_writer_ =
        std::make_shared<TsFileTableWriter>(&write_file_, table_schema);
    int num_row_per_device = 10;
    auto tablet = gen_tablet(table_schema, 0, 100, num_row_per_device);
    ASSERT_EQ(tsfile_table_writer_->write_table(tablet), common::E_OK);
    ASSERT_EQ(tsfile_table_writer_->flush(), common::E_OK);
    ASSERT_EQ(tsfile_table_writer_->close(), common::E_OK);

    storage::TsFileReader reader;
    int ret = reader.open(file_name_);
    ASSERT_EQ(ret, common::E_OK);

    ResultSet* tmp_result_set = nullptr;
    ret = reader.query(table_schema->get_table_name(),
                       table_schema->get_measurement_names(), 0, INT32_MAX,
                       tmp_result_set);
    auto* table_result_set = (TableResultSet*)tmp_result_set;
    bool has_next = false;
    int64_t row_num = 0;
    auto result_set_meta = table_result_set->get_metadata();
    ASSERT_EQ(result_set_meta->get_column_count(),
              table_schema->get_columns_num() + 1);  // +1: time column
    while (IS_SUCC(table_result_set->next(has_next)) && has_next) {
        auto column_schemas = table_schema->get_measurement_schemas();
        std::string tag_col_val;  // "device_id_[num]"
        std::string tag_col_val_prefix = "device_id_";
        for (const auto& column_schema : column_schemas) {
            switch (column_schema->data_type_) {
                case TSDataType::INT64:
                    if (!table_result_set->is_null(
                            column_schema->measurement_name_)) {
                        std::string num = tag_col_val.substr(
                            tag_col_val_prefix.length(),
                            tag_col_val.length() - tag_col_val_prefix.length());
                        EXPECT_EQ(table_result_set->get_value<int64_t>(
                                      column_schema->measurement_name_),
                                  std::stoi(num));
                    }
                    break;
                case TSDataType::STRING:
                    tag_col_val = table_result_set
                                      ->get_value<common::String*>(
                                          column_schema->measurement_name_)
                                      ->to_std_string();
                default:
                    break;
            }
        }
        row_num++;
    }
    ASSERT_EQ(row_num, tablet.get_cur_row_size());
    reader.destroy_query_data_set(table_result_set);
    ASSERT_EQ(reader.close(), common::E_OK);
    delete table_schema;
}

TEST_F(TsFileWriterTableTest, WriteDataWithEmptyField) {
    std::vector<MeasurementSchema*> measurement_schemas;
    std::vector<ColumnCategory> column_categories;
    for (int i = 0; i < 3; i++) {
        measurement_schemas.emplace_back(new MeasurementSchema(
            "id" + std::to_string(i), TSDataType::STRING));
        column_categories.emplace_back(ColumnCategory::TAG);
    }
    measurement_schemas.emplace_back(new MeasurementSchema("value", DOUBLE));
    measurement_schemas.emplace_back(new MeasurementSchema("value1", INT32));
    column_categories.emplace_back(ColumnCategory::FIELD);
    column_categories.emplace_back(ColumnCategory::FIELD);
    auto table_schema =
        new TableSchema("testTable", measurement_schemas, column_categories);
    auto tsfile_table_writer =
        std::make_shared<TsFileTableWriter>(&write_file_, table_schema);
    int time = 0;
    Tablet tablet = Tablet(table_schema->get_measurement_names(),
                           table_schema->get_data_types(), 100);

    for (int i = 0; i < 100; i++) {
        tablet.add_timestamp(i, static_cast<int64_t>(time++));
        tablet.add_value(i, 0, "tag1");
        tablet.add_value(i, 1, "tag2");
        if (i % 3 == 0) {
            // all device has no data
            tablet.add_value(i, 2, "tag_null");
        } else {
            tablet.add_value(i, 2, "tag3");
            tablet.add_value(i, 3, 100.0f);
            if (i % 5 == 0) {
                tablet.add_value(i, 4, 100);
            }
        }
    }
    tsfile_table_writer->write_table(tablet);
    tsfile_table_writer->flush();
    tsfile_table_writer->close();

    delete table_schema;

    TsFileReader reader;
    reader.open(write_file_.get_file_path());
    ResultSet* ret = nullptr;
    int ret_value = reader.query(
        "testTable", {"id0", "id1", "id2", "value", "value1"}, 0, 100, ret);
    ASSERT_EQ(common::E_OK, ret_value);

    auto table_result_set = (TableResultSet*)ret;
    bool has_next = false;
    auto schema = table_result_set->get_metadata();
    while (IS_SUCC(table_result_set->next(has_next)) && has_next) {
        int64_t timestamp = table_result_set->get_value<int64_t>(1);
        ASSERT_EQ(common::String("tag1"),
                  *table_result_set->get_value<common::String*>(2));
        ASSERT_EQ(common::String("tag2"),
                  *table_result_set->get_value<common::String*>(3));
        if (timestamp % 3 == 0) {
            ASSERT_EQ(common::String("tag_null"),
                      *table_result_set->get_value<common::String*>(4));
            ASSERT_TRUE(table_result_set->is_null(5));
            ASSERT_TRUE(table_result_set->is_null(6));
        } else {
            ASSERT_EQ(common::String("tag3"),
                      *table_result_set->get_value<common::String*>(4));
            ASSERT_EQ(100.0f, table_result_set->get_value<double>(5));
            if (timestamp % 5 == 0) {
                ASSERT_EQ(100, table_result_set->get_value<int32_t>(6));
            } else {
                ASSERT_TRUE(table_result_set->is_null(6));
            }
        }
    }
    reader.destroy_query_data_set(table_result_set);
    ASSERT_EQ(reader.close(), common::E_OK);
}

TEST_F(TsFileWriterTableTest, MultiDatatypes) {
    std::vector<MeasurementSchema*> measurement_schemas;
    std::vector<ColumnCategory> column_categories;

    std::vector<std::string> measurement_names = {
        "level", "num", "bools", "double", "id", "ts", "text", "blob", "date"};
    std::vector<common::TSDataType> data_types = {
        FLOAT, INT64, BOOLEAN, DOUBLE, STRING, TIMESTAMP, TEXT, BLOB, DATE};

    for (size_t i = 0; i < measurement_names.size(); i++) {
        measurement_schemas.emplace_back(
            new MeasurementSchema(measurement_names[i], data_types[i]));
        column_categories.emplace_back(ColumnCategory::FIELD);
    }
    auto table_schema =
        new TableSchema("testTable", measurement_schemas, column_categories);
    auto tsfile_table_writer =
        std::make_shared<TsFileTableWriter>(&write_file_, table_schema);
    int time = 0;
    Tablet tablet = Tablet(table_schema->get_measurement_names(),
                           table_schema->get_data_types(), 100);

    char* literal = new char[std::strlen("device_id") + 1];
    std::strcpy(literal, "device_id");
    String literal_str(literal, std::strlen("device_id"));
    std::time_t now = std::time(nullptr);
    std::tm* local_time = std::localtime(&now);
    std::tm today = {};
    today.tm_year = local_time->tm_year;
    today.tm_mon = local_time->tm_mon;
    today.tm_mday = local_time->tm_mday;
    for (int i = 0; i < 100; i++) {
        tablet.add_timestamp(i, static_cast<int64_t>(time++));
        for (size_t j = 0; j < measurement_schemas.size(); j++) {
            switch (data_types[j]) {
                case BOOLEAN:
                    ASSERT_EQ(tablet.add_value(i, j, true), E_OK);
                    break;
                case INT64:
                    ASSERT_EQ(tablet.add_value(i, j, (int64_t)415412), E_OK);
                    break;
                case FLOAT:
                    ASSERT_EQ(tablet.add_value(i, j, (float)1.0), E_OK);
                    break;
                case DOUBLE:
                    ASSERT_EQ(tablet.add_value(i, j, (double)2.0), E_OK);
                    break;
                case STRING:
                    ASSERT_EQ(tablet.add_value(i, j, literal_str), E_OK);
                    break;
                case TEXT:
                    ASSERT_EQ(tablet.add_value(i, j, literal_str), E_OK);
                    break;
                case BLOB:
                    ASSERT_EQ(tablet.add_value(i, j, literal_str), E_OK);
                    break;
                case TIMESTAMP:
                    ASSERT_EQ(tablet.add_value(i, j, (int64_t)415412), E_OK);
                    break;
                case DATE:
                    ASSERT_EQ(tablet.add_value(i, j, today), E_OK);
                default:
                    break;
            }
        }
    }
    ASSERT_EQ(tsfile_table_writer->write_table(tablet), E_OK);
    ASSERT_EQ(tsfile_table_writer->flush(), E_OK);
    ASSERT_EQ(tsfile_table_writer->close(), E_OK);

    delete table_schema;

    TsFileReader reader;
    reader.open(write_file_.get_file_path());
    ResultSet* ret = nullptr;
    int ret_value = reader.query("testTable", measurement_names, 0, 100, ret);
    ASSERT_EQ(common::E_OK, ret_value);

    auto table_result_set = (TableResultSet*)ret;
    bool has_next = false;
    auto schema = table_result_set->get_metadata();
    while (IS_SUCC(table_result_set->next(has_next)) && has_next) {
        ASSERT_EQ(table_result_set->get_value<float>(2), (float)1.0);
        ASSERT_EQ(table_result_set->get_value<int64_t>(3), (int64_t)415412);
        ASSERT_EQ(table_result_set->get_value<bool>(4), true);
        ASSERT_EQ(table_result_set->get_value<double>(5), (double)2.0);
        ASSERT_EQ(table_result_set->get_value<common::String*>(6)->compare(
                      literal_str),
                  0);
        ASSERT_EQ(table_result_set->get_value<int64_t>(7), (int64_t)415412);
        ASSERT_EQ(table_result_set->get_value<common::String*>(8)->compare(
                      literal_str),
                  0);
        ASSERT_EQ(table_result_set->get_value<common::String*>(9)->compare(
                      literal_str),
                  0);
        ASSERT_TRUE(DateConverter::is_tm_ymd_equal(
            table_result_set->get_value<std::tm>(10), today));
    }
    reader.destroy_query_data_set(table_result_set);
    ASSERT_EQ(reader.close(), common::E_OK);
    delete[] literal;
}

TEST_F(TsFileWriterTableTest, DiffCodecTypes) {
    std::vector<MeasurementSchema*> measurement_schemas;
    std::vector<ColumnCategory> column_categories;

    std::vector<std::string> measurement_names = {
        "int32_zigzag",  "int64_zigzag",   "string_dic",    "text_dic",
        "float_gorilla", "double_gorilla", "int32_ts2diff", "int64_ts2diff",
        "int32_rle",     "int64_rle",      "int32_sprintz", "int64_sprintz",
        "float_sprintz", "double_sprintz",
    };
    std::vector<common::TSDataType> data_types = {
        INT32, INT64, STRING, TEXT,  FLOAT, DOUBLE, INT32,
        INT64, INT32, INT64,  INT32, INT64, FLOAT,  DOUBLE};
    std::vector<common::TSEncoding> encodings = {
        ZIGZAG,   ZIGZAG, DICTIONARY, DICTIONARY, GORILLA, GORILLA, TS_2DIFF,
        TS_2DIFF, RLE,    RLE,        SPRINTZ,    SPRINTZ, SPRINTZ, SPRINTZ};

    for (size_t i = 0; i < measurement_names.size(); i++) {
        measurement_schemas.emplace_back(new MeasurementSchema(
            measurement_names[i], data_types[i], encodings[i], UNCOMPRESSED));
        column_categories.emplace_back(ColumnCategory::FIELD);
    }
    auto table_schema =
        new TableSchema("testTable", measurement_schemas, column_categories);
    auto tsfile_table_writer =
        std::make_shared<TsFileTableWriter>(&write_file_, table_schema);
    int time = 0;
    Tablet tablet = Tablet(table_schema->get_measurement_names(),
                           table_schema->get_data_types(), 100);

    char* literal = new char[std::strlen("device_id") + 1];
    std::strcpy(literal, "device_id");
    String literal_str(literal, std::strlen("device_id"));
    for (int i = 0; i < 100; i++) {
        tablet.add_timestamp(i, static_cast<int64_t>(time++));
        for (size_t j = 0; j < measurement_schemas.size(); j++) {
            std::string measurement_name = measurement_names[j];
            switch (data_types[j]) {
                case BOOLEAN:
                    ASSERT_EQ(tablet.add_value(i, j, true), E_OK);
                    break;
                case INT32:
                    ASSERT_EQ(tablet.add_value(i, j, (int32_t)32), E_OK);
                    break;
                case INT64:
                    ASSERT_EQ(tablet.add_value(i, j, (int64_t)64), E_OK);
                    break;
                case FLOAT:
                    ASSERT_EQ(tablet.add_value(i, j, (float)1.0), E_OK);
                    break;
                case DOUBLE:
                    ASSERT_EQ(tablet.add_value(i, j, (double)2.0), E_OK);
                    break;
                case TEXT:
                case STRING:
                case BLOB:
                    ASSERT_EQ(tablet.add_value(i, j, literal_str), E_OK);
                    break;
                default:
                    break;
            }
        }
    }
    ASSERT_EQ(tsfile_table_writer->write_table(tablet), E_OK);
    ASSERT_EQ(tsfile_table_writer->flush(), E_OK);
    ASSERT_EQ(tsfile_table_writer->close(), E_OK);

    delete table_schema;

    TsFileReader reader;
    reader.open(write_file_.get_file_path());
    ResultSet* ret = nullptr;
    int ret_value = reader.query("testTable", measurement_names, 0, 100, ret);
    ASSERT_EQ(common::E_OK, ret_value);

    auto table_result_set = (TableResultSet*)ret;
    bool has_next = false;
    auto schema = table_result_set->get_metadata();
    while (IS_SUCC(table_result_set->next(has_next)) && has_next) {
        ASSERT_EQ(table_result_set->get_value<int32_t>(2), 32);
        ASSERT_EQ(table_result_set->get_value<int64_t>(3), 64);

        ASSERT_EQ(table_result_set->get_value<common::String*>(4)->compare(
                      literal_str),
                  0);
        ASSERT_EQ(table_result_set->get_value<common::String*>(5)->compare(
                      literal_str),
                  0);

        ASSERT_EQ(table_result_set->get_value<float>(6), (float)1.0);
        ASSERT_EQ(table_result_set->get_value<double>(7), (double)2.0);

        ASSERT_EQ(table_result_set->get_value<int32_t>(8), 32);
        ASSERT_EQ(table_result_set->get_value<int64_t>(9), 64);

        ASSERT_EQ(table_result_set->get_value<int32_t>(10), 32);
        ASSERT_EQ(table_result_set->get_value<int64_t>(11), 64);
        // SPRINTZ
        ASSERT_EQ(table_result_set->get_value<int32_t>(12), 32);
        ASSERT_EQ(table_result_set->get_value<int64_t>(13), 64);
        ASSERT_FLOAT_EQ(table_result_set->get_value<float>(14), (float)1.0);
        ASSERT_DOUBLE_EQ(table_result_set->get_value<double>(15), (double)2.0);
    }
    reader.destroy_query_data_set(table_result_set);
    ASSERT_EQ(reader.close(), common::E_OK);
    delete[] literal;
}

TEST_F(TsFileWriterTableTest, EncodingConfigIntegration) {
    // 1. Test setting global compression type
    ASSERT_EQ(E_OK, set_global_compression(SNAPPY));

    // 2. Test setting encoding types for different data types
    ASSERT_EQ(E_OK, set_datatype_encoding(INT32, SPRINTZ));
    ASSERT_EQ(E_OK, set_datatype_encoding(INT64, TS_2DIFF));
    ASSERT_EQ(E_OK, set_datatype_encoding(FLOAT, GORILLA));
    ASSERT_EQ(E_OK, set_datatype_encoding(DOUBLE, GORILLA));
    ASSERT_EQ(E_OK, set_datatype_encoding(STRING, DICTIONARY));
    ASSERT_EQ(E_OK, set_datatype_encoding(DATE, PLAIN));  // Added DATE support
    ASSERT_EQ(E_OK,
              set_datatype_encoding(TEXT, DICTIONARY));  // Added TEXT support

    // 3. Create schema using these configurations
    std::vector<MeasurementSchema*> measurement_schemas;
    std::vector<ColumnCategory> column_categories;

    std::vector<std::string> measurement_names = {
        "int32_sprintz", "int64_ts2diff", "float_gorilla", "double_gorilla",
        "string_dict",   "date_plain",    "text_dict"};

    std::vector<common::TSDataType> data_types = {INT32,  INT64, FLOAT, DOUBLE,
                                                  STRING, DATE,  TEXT};

    std::vector<common::TSEncoding> encodings = {
        SPRINTZ, TS_2DIFF, GORILLA, GORILLA, DICTIONARY, PLAIN, DICTIONARY};

    // Create measurement schemas with configured encodings and compression
    for (size_t i = 0; i < measurement_names.size(); i++) {
        measurement_schemas.emplace_back(new MeasurementSchema(
            measurement_names[i], data_types[i], encodings[i], UNCOMPRESSED));
        column_categories.emplace_back(ColumnCategory::FIELD);
    }

    // 4. Write and verify data
    auto table_schema = new TableSchema("configTestTable", measurement_schemas,
                                        column_categories);
    auto tsfile_table_writer =
        std::make_shared<TsFileTableWriter>(&write_file_, table_schema);

    // Create test data tablet
    Tablet tablet(table_schema->get_measurement_names(),
                  table_schema->get_data_types(), 10);
    char* literal = new char[std::strlen("test_str") + 1];
    std::strcpy(literal, "test_str");
    String literal_str(literal, std::strlen("test_str"));

    // Prepare DATE and TEXT values
    std::time_t now = std::time(nullptr);
    std::tm* local_time = std::localtime(&now);
    std::tm today = {};
    today.tm_year = local_time->tm_year;
    today.tm_mon = local_time->tm_mon;
    today.tm_mday = local_time->tm_mday;
    char* text_literal = new char[std::strlen("sample_text") + 1];
    std::strcpy(text_literal, "sample_text");
    String text_str(text_literal, std::strlen("sample_text"));

    // Fill tablet with test values
    for (int i = 0; i < 10; i++) {
        tablet.add_timestamp(i, static_cast<int64_t>(i));
        tablet.add_value(i, 0, (int32_t)32);  // INT32 with SPRINTZ encoding
        tablet.add_value(i, 1, (int64_t)64);  // INT64 with TS_2DIFF encoding
        tablet.add_value(i, 2, (float)1.0);   // FLOAT with GORILLA encoding
        tablet.add_value(i, 3, (double)2.0);  // DOUBLE with GORILLA encoding
        tablet.add_value(i, 4, literal_str);  // STRING with DICTIONARY encoding
        tablet.add_value(i, 5, today);  // DATE with PLAIN encoding (added)
        tablet.add_value(i, 6,
                         text_str);  // TEXT with DICTIONARY encoding (added)
    }

    // Write and flush data
    ASSERT_EQ(tsfile_table_writer->write_table(tablet), E_OK);
    ASSERT_EQ(tsfile_table_writer->flush(), E_OK);
    ASSERT_EQ(tsfile_table_writer->close(), E_OK);

    // 5. Verify read data matches what was written
    TsFileReader reader;
    reader.open(write_file_.get_file_path());
    ResultSet* ret = nullptr;
    int ret_value =
        reader.query("configTestTable", measurement_names, 0, 10, ret);
    ASSERT_EQ(common::E_OK, ret_value);

    auto table_result_set = (TableResultSet*)ret;
    bool has_next = false;
    while (IS_SUCC(table_result_set->next(has_next)) && has_next) {
        // Verify all values were correctly encoded/decoded
        ASSERT_EQ(table_result_set->get_value<int32_t>(2), 32);        // INT32
        ASSERT_EQ(table_result_set->get_value<int64_t>(3), 64);        // INT64
        ASSERT_FLOAT_EQ(table_result_set->get_value<float>(4), 1.0f);  // FLOAT
        ASSERT_DOUBLE_EQ(table_result_set->get_value<double>(5),
                         2.0);  // DOUBLE
        ASSERT_EQ(table_result_set->get_value<common::String*>(6)->compare(
                      literal_str),
                  0);  // STRING
        ASSERT_TRUE(DateConverter::is_tm_ymd_equal(
            table_result_set->get_value<std::tm>(7), today));
        ASSERT_EQ(
            table_result_set->get_value<common::String*>(8)->compare(text_str),
            0);  // TEXT (added)
    }

    // 6. Clean up resources
    reader.destroy_query_data_set(table_result_set);
    ASSERT_EQ(reader.close(), common::E_OK);
    delete[] literal;
    delete[] text_literal;
    delete table_schema;
}

#ifdef ENABLE_MEM_STAT
TEST_F(TsFileWriterTableTest, DISABLED_MemStatWriteAndVerify) {
    TableSchema* table_schema = gen_table_schema(0, 2, 3);
    auto tsfile_table_writer =
        std::make_shared<TsFileTableWriter>(&write_file_, table_schema);

    const int num_devices = 10;
    const int num_timestamps = 100;

    for (int flush = 0; flush < 10; flush++) {
        Tablet tablet =
            gen_tablet(table_schema, flush * num_devices * num_timestamps,
                       num_devices, num_timestamps);
        ASSERT_EQ(tsfile_table_writer->write_table(tablet), E_OK);
        std::cout << "--- After write, before flush " << flush << " ---"
                  << std::endl;
        ModStat::get_instance().print_stat();
        ASSERT_EQ(tsfile_table_writer->flush(), E_OK);

        std::cout << "--- After flush " << flush << " ---" << std::endl;
        ModStat::get_instance().print_stat();
    }

    ASSERT_EQ(tsfile_table_writer->close(), E_OK);

    std::cout << "--- After writer close ---" << std::endl;
    ModStat::get_instance().print_stat();

    TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), E_OK);

    std::cout << "--- After reader open ---" << std::endl;
    ModStat::get_instance().print_stat();

    ResultSet* result_set = nullptr;
    ASSERT_EQ(reader.query(table_schema->get_table_name(),
                           table_schema->get_measurement_names(), 0, INT64_MAX,
                           result_set),
              E_OK);

    std::cout << "--- After query init ---" << std::endl;
    ModStat::get_instance().print_stat();

    int row_count = 0;
    bool has_next = false;
    const int total_rows = num_devices * num_timestamps * 10;
    const int sample_interval = total_rows / 5;
    int next_sample = sample_interval;
    auto* table_result_set = static_cast<TableResultSet*>(result_set);
    while (IS_SUCC(table_result_set->next(has_next)) && has_next) {
        row_count++;
        if (row_count == next_sample) {
            std::cout << "--- Reading row " << row_count << "/" << total_rows
                      << " ---" << std::endl;
            ModStat::get_instance().print_stat();
            next_sample += sample_interval;
        }
    }
    EXPECT_EQ(row_count, total_rows);

    std::cout << "--- After read complete ---" << std::endl;
    ModStat::get_instance().print_stat();

    reader.destroy_query_data_set(table_result_set);

    std::cout << "--- After destroy result set ---" << std::endl;
    ModStat::get_instance().print_stat();

    ASSERT_EQ(reader.close(), E_OK);

    std::cout << "--- After reader close ---" << std::endl;
    ModStat::get_instance().print_stat();

    delete table_schema;
}
#endif

namespace {

// Reads (time, v, w) rows of table "t".
std::vector<std::string> ReadTimeVW(const std::string& file_name) {
    TsFileReader reader;
    EXPECT_EQ(E_OK, reader.open(file_name));
    ResultSet* rows = nullptr;
    EXPECT_EQ(E_OK,
              reader.query("t", {"site", "unit", "v", "w"}, 0, 100, rows));
    std::vector<std::string> actual;
    if (rows == nullptr) return actual;
    bool more = false;
    int rc = E_OK;
    while ((rc = rows->next(more)) == E_OK && more) {
        std::string row = std::to_string(rows->get_value<int64_t>("time"));
        for (const char* name : {"v", "w"}) {
            row += ",";
            row += rows->is_null(name)
                       ? "NULL"
                       : std::to_string(rows->get_value<int64_t>(name));
        }
        actual.push_back(row);
    }
    reader.destroy_query_data_set(rows);
    EXPECT_EQ(E_OK, reader.close());
    EXPECT_EQ(E_OK, rc);
    return actual;
}

void CheckAlternatingFieldSubsets(WriteFile* write_file,
                                  const std::string& file_name, bool flush) {
    TableSchema schema("t", {{"site", STRING, ColumnCategory::TAG},
                             {"unit", STRING, ColumnCategory::TAG},
                             {"v", INT64, ColumnCategory::FIELD},
                             {"w", INT64, ColumnCategory::FIELD}});
    TsFileTableWriter writer(write_file, &schema);
    Tablet first({"site", "unit", "v"}, {STRING, STRING, INT64}, 1);
    Tablet second({"site", "unit", "w"}, {STRING, STRING, INT64}, 1);
    ASSERT_EQ(E_OK, first.add_timestamp(0, 1));
    ASSERT_EQ(E_OK, first.add_value(0, "site", "A"));
    ASSERT_EQ(E_OK, first.add_value(0, "unit", "B"));
    ASSERT_EQ(E_OK, first.add_value(0, "v", int64_t(101)));
    ASSERT_EQ(E_OK, writer.write_table(first));
    if (flush) {
        ASSERT_EQ(E_OK, writer.flush());
    }
    ASSERT_EQ(E_OK, second.add_timestamp(0, 2));
    ASSERT_EQ(E_OK, second.add_value(0, "site", "A"));
    ASSERT_EQ(E_OK, second.add_value(0, "unit", "B"));
    ASSERT_EQ(E_OK, second.add_value(0, "w", int64_t(202)));
    ASSERT_EQ(E_OK, writer.write_table(second));
    ASSERT_EQ(E_OK, writer.close());

    EXPECT_EQ((std::vector<std::string>{"1,101,NULL", "2,NULL,202"}),
              ReadTimeVW(file_name));
}

// Checks that reading the FIELDs of table "t" in [start, end] returns exactly
// the wanted "unit|time" -> "cell,cell," rows.
void CheckCells(const std::string& file_name,
                const std::vector<std::string>& fields, int64_t start,
                int64_t end, const std::map<std::string, std::string>& wanted) {
    TsFileReader reader;
    ASSERT_EQ(E_OK, reader.open(file_name));
    std::vector<std::string> columns = {"site", "unit"};
    columns.insert(columns.end(), fields.begin(), fields.end());
    ResultSet* rows = nullptr;
    ASSERT_EQ(E_OK, reader.query("t", columns, start, end, rows));
    std::map<std::string, std::string> actual;
    size_t row_count = 0;
    bool more = false;
    int rc = E_OK;
    while ((rc = rows->next(more)) == E_OK && more) {
        const std::string unit =
            rows->is_null("unit")
                ? ""
                : rows->get_value<String*>("unit")->to_std_string();
        std::string cells;
        for (const auto& field : fields) {
            if (rows->is_null(field)) {
                cells += "NULL";
            } else if (field == "b") {
                cells += rows->get_value<String*>(field)->to_std_string();
            } else {
                cells += std::to_string(rows->get_value<int64_t>(field));
            }
            cells += ",";
        }
        actual[unit + "|" + std::to_string(rows->get_value<int64_t>("time"))] =
            cells;
        row_count++;
    }
    reader.destroy_query_data_set(rows);
    EXPECT_EQ(E_OK, reader.close());
    EXPECT_EQ(E_OK, rc);
    EXPECT_EQ(wanted.size(), row_count);
    EXPECT_EQ(wanted, actual);
}

// One write_table() call: rows [begin, end) of time for every listed unit,
// supplying only the listed FIELD columns. A nullptr unit means the trailing
// TAG column is left out of the tablet; "" means it is present but NULL.
struct SubsetWrite {
    std::vector<const char*> units;
    std::vector<std::string> fields;
    int64_t begin;
    int64_t end;
    bool flush_after;
};

// Writes the batches to table "t" (TAGs site, unit; FIELDs a INT64, b STRING,
// c INT64) and checks every cell that is read back.
void CheckSubsetWrites(WriteFile* write_file, const std::string& file_name,
                       const std::vector<SubsetWrite>& writes) {
    TableSchema schema("t", {{"site", STRING, ColumnCategory::TAG},
                             {"unit", STRING, ColumnCategory::TAG},
                             {"a", INT64, ColumnCategory::FIELD},
                             {"b", STRING, ColumnCategory::FIELD},
                             {"c", INT64, ColumnCategory::FIELD}});
    TsFileTableWriter writer(write_file, &schema);
    // "unit|time" -> "a,b,c"
    std::map<std::string, std::string> expected;
    for (const auto& write : writes) {
        const bool has_unit = write.units[0] != nullptr;
        std::vector<std::string> names = {"site"};
        std::vector<TSDataType> types = {STRING};
        if (has_unit) {
            names.push_back("unit");
            types.push_back(STRING);
        }
        for (const auto& field : write.fields) {
            names.push_back(field);
            types.push_back(field == "b" ? STRING : INT64);
        }
        const uint32_t row_count = static_cast<uint32_t>(
            (write.end - write.begin) * write.units.size());
        Tablet tablet(names, types, row_count);
        uint32_t row = 0;
        for (size_t u = 0; u < write.units.size(); u++) {
            const std::string unit =
                has_unit && write.units[u] != nullptr ? write.units[u] : "";
            for (int64_t time = write.begin; time < write.end; time++, row++) {
                ASSERT_EQ(E_OK, tablet.add_timestamp(row, time));
                ASSERT_EQ(E_OK, tablet.add_value(row, "site", "A"));
                if (!unit.empty()) {
                    ASSERT_EQ(E_OK,
                              tablet.add_value(row, "unit", unit.c_str()));
                }
                std::map<std::string, std::string> cells = {
                    {"a", "NULL"}, {"b", "NULL"}, {"c", "NULL"}};
                for (const auto& field : write.fields) {
                    const int64_t number = time * 10 + (field == "c" ? 3 : 1);
                    if (field == "b") {
                        const std::string text = "b" + std::to_string(time);
                        ASSERT_EQ(E_OK,
                                  tablet.add_value(row, "b", text.c_str()));
                        cells[field] = text;
                    } else {
                        ASSERT_EQ(E_OK, tablet.add_value(row, field, number));
                        cells[field] = std::to_string(number);
                    }
                }
                ASSERT_TRUE(expected
                                .emplace(unit + "|" + std::to_string(time),
                                         cells["a"] + "," + cells["b"] + "," +
                                             cells["c"])
                                .second);
            }
        }
        ASSERT_EQ(E_OK, writer.write_table(tablet));
        if (write.flush_after) {
            ASSERT_EQ(E_OK, writer.flush());
        }
    }
    ASSERT_EQ(E_OK, writer.close());

    // Read every column together and each one alone, over the whole file, each
    // write's own time range and its boundary rows.
    std::vector<std::pair<int64_t, int64_t>> ranges = {{0, 1000000}};
    for (const auto& write : writes) {
        ranges.emplace_back(write.begin, write.end - 1);
        ranges.emplace_back(write.begin, write.begin);
        ranges.emplace_back(write.end - 1, write.end);
    }
    const std::vector<std::vector<std::string>> projections = {
        {"a", "b", "c"}, {"a"}, {"b"}, {"c"}};
    for (const auto& range : ranges) {
        for (const auto& fields : projections) {
            SCOPED_TRACE(::testing::Message()
                         << "time [" << range.first << ", " << range.second
                         << "], first field " << fields[0] << ", field count "
                         << fields.size());
            std::map<std::string, std::string> wanted;
            for (const auto& entry : expected) {
                const std::string& key = entry.first;
                const int64_t time = std::stoll(key.substr(key.find('|') + 1));
                if (time < range.first || time > range.second) continue;
                // "a,b,c" -> the projected cells.
                std::map<std::string, std::string> cells;
                std::stringstream stream(entry.second);
                for (const char* field : {"a", "b", "c"}) {
                    std::getline(stream, cells[field], ',');
                }
                std::string projected;
                for (const auto& field : fields) {
                    projected += cells[field] + ",";
                }
                wanted[key] = projected;
            }
            ASSERT_NO_FATAL_FAILURE(CheckCells(file_name, fields, range.first,
                                               range.second, wanted));
        }
    }
}

class PagePointLimit {
   public:
    explicit PagePointLimit(uint32_t limit)
        : previous_(g_config_value_.page_writer_max_point_num_) {
        g_config_value_.page_writer_max_point_num_ = limit;
    }
    ~PagePointLimit() {
        g_config_value_.page_writer_max_point_num_ = previous_;
    }

   private:
    uint32_t previous_;
};

}  // namespace

TEST_F(TsFileWriterTableTest, AlternatingFieldSubsetsStayAligned) {
    CheckAlternatingFieldSubsets(&write_file_, file_name_, false);
}

TEST_F(TsFileWriterTableTest, AlternatingFieldSubsetsStayAlignedAcrossFlush) {
    CheckAlternatingFieldSubsets(&write_file_, file_name_, true);
}

TEST_F(TsFileWriterTableTest, FieldFirstSuppliedAfterSealedPagesStaysAligned) {
    PagePointLimit limit(8);
    CheckSubsetWrites(&write_file_, file_name_,
                      {{{"u1"}, {"a"}, 0, 29, false},
                       {{"u1"}, {"a", "b", "c"}, 29, 40, false}});
}

TEST_F(TsFileWriterTableTest, OmittedFieldsStayAlignedAcrossPagesAndChunks) {
    PagePointLimit limit(8);
    CheckSubsetWrites(&write_file_, file_name_,
                      {{{"u1"}, {"a", "b"}, 0, 5, false},
                       {{"u1"}, {"c"}, 5, 35, false},
                       {{"u1"}, {"b", "a"}, 35, 40, true},
                       {{"u1"}, {"c"}, 40, 43, false},
                       {{"u1"}, {}, 43, 64, false},
                       {{"u1"}, {"b"}, 64, 70, true},
                       {{"u1"}, {"a"}, 70, 90, false}});
}

TEST_F(TsFileWriterTableTest, OmittedFieldsStayAlignedForEveryDevice) {
    PagePointLimit limit(8);
    CheckSubsetWrites(&write_file_, file_name_,
                      {{{"u1", "u2", "u3"}, {"a"}, 0, 11, false},
                       {{"u2", "u3"}, {"b"}, 11, 16, false},
                       {{"u1", "u3"}, {"c"}, 16, 30, true},
                       {{"u1", "u2", "u4"}, {"b", "c"}, 30, 33, false},
                       {{"u1", "u2", "u3", "u4"}, {"a"}, 33, 45, false}});
}

// An omitted trailing TAG and a NULL one name the same device, so both tablets
// append to one set of columns.
TEST_F(TsFileWriterTableTest, OmittedAndNullTrailingTagKeepFieldsAligned) {
    CheckSubsetWrites(&write_file_, file_name_,
                      {{{nullptr}, {"a"}, 0, 3, false},
                       {{""}, {"b"}, 3, 6, false},
                       {{nullptr}, {"c"}, 6, 9, true},
                       {{""}, {"a"}, 9, 12, false}});
}

TEST_F(TsFileWriterTableTest, FieldNeverSuppliedReadsAsNull) {
    PagePointLimit limit(8);
    CheckSubsetWrites(&write_file_, file_name_,
                      {{{"u1", "u2"}, {"a"}, 0, 11, true},
                       {{"u1"}, {"a", "c"}, 11, 20, false}});
}
