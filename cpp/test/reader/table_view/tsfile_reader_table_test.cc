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

#include <clocale>
#include <cstring>
#include <limits>
#include <memory>
#include <ostream>
#include <random>
#include <utility>

#include "../table_query_test_reader.h"
#include "common/record.h"
#include "common/schema.h"
#include "common/tablet.h"
#include "file/local_random_access_read_file.h"
#include "file/tsfile_io_reader.h"
#include "file/tsfile_io_writer.h"
#include "file/write_file.h"
#include "reader/expression.h"
#include "reader/filter/time_operator.h"
#include "reader/table_result_set.h"
#include "reader/tsfile_reader.h"
#include "writer/chunk_writer.h"
#include "writer/time_chunk_writer.h"
#include "writer/tsfile_table_writer.h"
#include "writer/value_chunk_writer.h"

using namespace storage;
using namespace common;

class TsFileTableReaderTest : public ::testing::Test {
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

    static TableSchema* gen_table_schema(int table_num) {
        std::vector<MeasurementSchema*> measurement_schemas;
        std::vector<ColumnCategory> column_categories;
        int id_schema_num = 5;
        int measurement_schema_num = 5;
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
        storage::Tablet tablet(table_schema->get_table_name(),
                               table_schema->get_measurement_names(),
                               table_schema->get_data_types(),
                               table_schema->get_column_categories(),
                               device_num * num_timestamp_per_device);

        char* literal = new char[std::strlen("device_id") + 1];
        std::strcpy(literal, "device_id");
        String literal_str(literal, std::strlen("device_id"));
        for (int i = 0; i < device_num; i++) {
            for (int l = 0; l < num_timestamp_per_device; l++) {
                int row_index = i * num_timestamp_per_device + l;
                tablet.add_timestamp(row_index, offset + l);
                auto column_schemas = table_schema->get_measurement_schemas();
                for (const auto& column_schema : column_schemas) {
                    switch (column_schema->data_type_) {
                        case TSDataType::INT64:
                            tablet.add_value(row_index,
                                             column_schema->measurement_name_,
                                             static_cast<int64_t>(i));
                            break;
                        case TSDataType::STRING:
                            if (device_num > 1 &&
                                column_schema->measurement_name_ == "id1") {
                                std::string id_value =
                                    "device_id_" + std::to_string(i);
                                tablet.add_value(
                                    row_index, column_schema->measurement_name_,
                                    id_value.c_str());
                            } else {
                                tablet.add_value(
                                    row_index, column_schema->measurement_name_,
                                    literal_str);
                            }
                            break;
                        default:
                            break;
                    }
                }
            }
        }
        delete[] literal;
        return tablet;
    }

    void test_table_model_query(uint32_t points_per_device = 10,
                                uint32_t device_num = 1,
                                int64_t end_time = 1000000000000) {
        auto table_schema = gen_table_schema(0);
        auto tsfile_table_writer_ =
            std::make_shared<TsFileTableWriter>(&write_file_, table_schema);

        auto tablet =
            gen_tablet(table_schema, 0, device_num, points_per_device);
        ASSERT_EQ(tsfile_table_writer_->write_table(tablet), common::E_OK);
        ASSERT_EQ(tsfile_table_writer_->flush(), common::E_OK);
        ASSERT_EQ(tsfile_table_writer_->close(), common::E_OK);
        storage::TsFileReader reader;
        int ret = reader.open(file_name_);
        ASSERT_EQ(ret, common::E_OK);

        ResultSet* tmp_result_set = nullptr;
        auto tag_filter =
            Expression::compare("id0", Expression::CompareOp::EQ,
                                Expression::Literal::string("device_id"));
        ret = reader.query(table_schema->get_table_name(),
                           table_schema->get_measurement_names(), 0, end_time,
                           tmp_result_set, tag_filter.get(), nullptr);
        auto* table_result_set = (TableResultSet*)tmp_result_set;
        char* literal = new char[std::strlen("device_id") + 1];
        std::strcpy(literal, "device_id");
        String literal_str(literal, std::strlen("device_id"));
        bool has_next = false;
        int64_t row_num = 0;
        while (IS_SUCC(table_result_set->next(has_next)) && has_next) {
            auto column_schemas = table_schema->get_measurement_schemas();
            for (const auto& column_schema : column_schemas) {
                switch (column_schema->data_type_) {
                    case TSDataType::INT64:
                        ASSERT_EQ(table_result_set->get_value<int64_t>(
                                      column_schema->measurement_name_),
                                  (row_num / points_per_device) % device_num);
                        break;
                    case TSDataType::STRING:
                        if (device_num > 1 &&
                            column_schema->measurement_name_ == "id1") {
                            std::string expected =
                                "device_id_" +
                                std::to_string((row_num / points_per_device) %
                                               device_num);
                            ASSERT_EQ(table_result_set
                                          ->get_value<common::String*>(
                                              column_schema->measurement_name_)
                                          ->to_std_string(),
                                      expected);
                        } else {
                            ASSERT_EQ(table_result_set
                                          ->get_value<common::String*>(
                                              column_schema->measurement_name_)
                                          ->compare(literal_str),
                                      0);
                        }
                        break;
                    default:
                        break;
                }
            }
            for (int i = 2; i <= 6; i++) {
                if (device_num > 1 && i == 3) {
                    std::string expected =
                        "device_id_" +
                        std::to_string((row_num / points_per_device) %
                                       device_num);
                    ASSERT_EQ(table_result_set->get_value<common::String*>(i)
                                  ->to_std_string(),
                              expected);
                } else {
                    ASSERT_EQ(table_result_set->get_value<common::String*>(i)
                                  ->compare(literal_str),
                              0);
                }
            }
            for (int i = 7; i <= 11; i++) {
                ASSERT_EQ(table_result_set->get_value<int64_t>(i),
                          (row_num / points_per_device) % device_num);
            }
            ASSERT_EQ(table_result_set->get_value<int64_t>(1),
                      row_num % points_per_device);
            row_num++;
        }
        ASSERT_EQ(row_num, std::min<int64_t>(points_per_device * device_num,
                                             end_time + 1));
        reader.destroy_query_data_set(table_result_set);
        delete[] literal;
        ASSERT_EQ(reader.close(), common::E_OK);
        delete table_schema;
    }
};

TEST_F(TsFileTableReaderTest, TableModelQuery) { test_table_model_query(); }

class TsFileTableReaderTimeFilterTest
    : public TsFileTableReaderTest,
      public ::testing::WithParamInterface<bool> {
   protected:
    void SetUp() override {
        TsFileTableReaderTest::SetUp();
        saved_config_ = g_config_value_;
        g_config_value_.parallel_read_enabled_ = GetParam();
        g_config_value_.page_writer_max_point_num_ = 100;
    }

    void TearDown() override {
        g_config_value_ = saved_config_;
        TsFileTableReaderTest::TearDown();
    }

    ConfigValue saved_config_;
};

TEST_P(TsFileTableReaderTimeFilterTest, QueryStartingInSecondChunk) {
    std::unique_ptr<TableSchema> table_schema(gen_table_schema(0));
    TsFileTableWriter writer(&write_file_, table_schema.get());
    // Each flush creates a single-page chunk. Such pages omit statistics,
    // so filtering the first chunk can produce a successfully decoded empty
    // block instead of skipping it using page statistics.
    for (int start : {0, 20}) {
        auto tablet = gen_tablet(table_schema.get(), start, 1, 10);
        for (int row = 0; row < 10; ++row) {
            const int64_t time = start + row;
            ASSERT_EQ(tablet.add_value(row, "s0", time), common::E_OK);
            ASSERT_EQ(tablet.add_value(row, "s1", time * 2), common::E_OK);
        }
        ASSERT_EQ(writer.write_table(tablet), common::E_OK);
        ASSERT_EQ(writer.flush(), common::E_OK);
    }
    ASSERT_EQ(writer.close(), common::E_OK);

    TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), common::E_OK);
    const std::vector<std::pair<int64_t, int64_t>> windows = {
        {0, 29},  {5, 24},  {20, 29}, {25, 29},
        {10, 24}, {10, 19}, {30, 39}, {0, 4}};
    for (int column_count : {1, 2}) {
        std::vector<std::string> columns{"s0"};
        if (column_count == 2) columns.push_back("s1");
        for (const auto& window : windows) {
            SCOPED_TRACE(::testing::Message()
                         << "parallel=" << GetParam()
                         << ", columns=" << column_count << ", range=["
                         << window.first << "," << window.second << "]");
            std::vector<int64_t> expected_times;
            for (int64_t time = 0; time < 30; ++time) {
                if ((time < 10 || time >= 20) && time >= window.first &&
                    time <= window.second) {
                    expected_times.push_back(time);
                }
            }
            ResultSet* result = nullptr;
            ASSERT_EQ(reader.query(table_schema->get_table_name(), columns,
                                   window.first, window.second, result),
                      common::E_OK);
            std::vector<int64_t> actual_times;
            bool has_next = false;
            int ret = common::E_OK;
            while ((ret = result->next(has_next)) == common::E_OK && has_next) {
                const int64_t time = result->get_value<int64_t>(1);
                actual_times.push_back(time);
                EXPECT_EQ(result->get_value<int64_t>("s0"), time);
                if (column_count == 2) {
                    EXPECT_EQ(result->get_value<int64_t>("s1"), time * 2);
                }
            }
            EXPECT_EQ(ret, common::E_OK);
            EXPECT_EQ(actual_times, expected_times);
            reader.destroy_query_data_set(result);
        }
    }
    ASSERT_EQ(reader.close(), common::E_OK);
}

TEST_P(TsFileTableReaderTimeFilterTest, QueryContinuesAfterEmptyPageInChunk) {
    g_config_value_.page_writer_max_point_num_ = 2;
    std::unique_ptr<TableSchema> table_schema(gen_table_schema(0));
    TsFileTableWriter writer(&write_file_, table_schema.get());
    auto tablet = gen_tablet(table_schema.get(), 0, 1, 4);
    for (int row = 0; row < 4; ++row) {
        const int64_t time = row * 10;
        ASSERT_EQ(tablet.add_timestamp(row, time), common::E_OK);
        ASSERT_EQ(tablet.add_value(row, "s0", time), common::E_OK);
        ASSERT_EQ(tablet.add_value(row, "s1", time * 2), common::E_OK);
    }
    // One flush produces a chunk with pages [0, 10] and [20, 30].
    ASSERT_EQ(writer.write_table(tablet), common::E_OK);
    ASSERT_EQ(writer.flush(), common::E_OK);
    ASSERT_EQ(writer.close(), common::E_OK);

    TableQueryTestReader reader;
    ASSERT_EQ(reader.open(file_name_), E_OK);
    for (int column_count : {1, 2}) {
        std::vector<std::string> columns{"s0"};
        if (column_count == 2) columns.push_back("s1");
        for (const auto& selected_times :
             {std::vector<int64_t>{5, 20, 30}, std::vector<int64_t>{5}}) {
            SCOPED_TRACE(::testing::Message()
                         << "parallel=" << GetParam()
                         << ", columns=" << column_count << ", selected_times="
                         << ::testing::PrintToString(selected_times));
            // TimeIn conservatively accepts page statistics, so the first
            // page is decoded with no matching rows rather than skipped.
            // The second filter also checks exhaustion after two empty pages.
            ResultSet* raw_result = nullptr;
            ASSERT_EQ(
                reader.query_table(
                    table_schema->get_table_name(), columns,
                    std::unique_ptr<Filter>(new TimeIn(selected_times, false)),
                    0, -1, raw_result, nullptr, nullptr, -1),
                common::E_OK);
            std::unique_ptr<ResultSet> result(raw_result);
            ASSERT_NE(result, nullptr);
            std::vector<int64_t> actual_times;
            bool has_next = false;
            int ret = common::E_OK;
            while ((ret = result->next(has_next)) == common::E_OK && has_next) {
                const int64_t time = result->get_value<int64_t>(1);
                actual_times.push_back(time);
                EXPECT_EQ(result->get_value<int64_t>("s0"), time);
                if (column_count == 2) {
                    EXPECT_EQ(result->get_value<int64_t>("s1"), time * 2);
                }
            }
            EXPECT_EQ(ret, common::E_OK);
            const std::vector<int64_t> expected_times =
                selected_times.size() == 1 ? std::vector<int64_t>{}
                                           : std::vector<int64_t>{20, 30};
            EXPECT_EQ(actual_times, expected_times);
        }
    }
}

// A query without a time bound is a TimeBetween spanning the full int64
// range.  The chunk reader recognises it, returns every row of a boundary
// page without evaluating the predicate row by row, and still applies OFFSET
// to the filtered, device-ordered row stream.
TEST_P(TsFileTableReaderTimeFilterTest, UnboundedTimeFilterReturnsAllRows) {
    std::unique_ptr<TableSchema> table_schema(gen_table_schema(0));
    TsFileTableWriter writer(&write_file_, table_schema.get());
    constexpr int kDevices = 2;
    constexpr int kRowsPerDevice = 10;
    constexpr int kChunks = 3;
    for (int chunk = 0; chunk < kChunks; ++chunk) {
        Tablet tablet(table_schema->get_table_name(),
                      table_schema->get_measurement_names(),
                      table_schema->get_data_types(),
                      table_schema->get_column_categories(),
                      kDevices * kRowsPerDevice);
        int index = 0;
        for (int device = 0; device < kDevices; ++device) {
            const std::string tag = "d" + std::to_string(device);
            for (int row = 0; row < kRowsPerDevice; ++row) {
                const int64_t time = chunk * kRowsPerDevice + row;
                ASSERT_EQ(tablet.add_timestamp(index, time), common::E_OK);
                for (int c = 0; c < 5; ++c) {
                    const std::string name = "id" + std::to_string(c);
                    ASSERT_EQ(tablet.add_value(index, name, tag.c_str()),
                              common::E_OK);
                }
                for (int c = 0; c < 5; ++c) {
                    const std::string name = "s" + std::to_string(c);
                    ASSERT_EQ(tablet.add_value(index, name, int64_t(device)),
                              common::E_OK);
                }
                ++index;
            }
        }
        ASSERT_EQ(writer.write_table(tablet), common::E_OK);
        // Each flush ends a chunk; with the page limit above every chunk
        // holds a single page, so the planner's decoded times are reused by
        // the lazy decode instead of decoding the page twice.
        ASSERT_EQ(writer.flush(), common::E_OK);
    }
    ASSERT_EQ(writer.close(), common::E_OK);

    TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), common::E_OK);

    std::vector<std::pair<int64_t, int64_t>> all_rows;
    for (int device = 0; device < kDevices; ++device) {
        for (int chunk = 0; chunk < kChunks; ++chunk) {
            for (int row = 0; row < kRowsPerDevice; ++row) {
                all_rows.emplace_back(chunk * kRowsPerDevice + row, device);
            }
        }
    }

    // Selecting several value columns uses the aligned multi-value reader,
    // which is where the page planner and the unbounded shortcut live.
    const std::vector<std::string> query_columns{"s0", "s1", "s2", "s3", "s4"};
    auto collect = [&](int64_t start_time, int64_t end_time, int offset,
                       int limit) {
        ResultSet* result = nullptr;
        EXPECT_EQ(reader.query(table_schema->get_table_name(), query_columns,
                               start_time, end_time, offset, limit, result),
                  common::E_OK);
        if (result == nullptr) {
            ADD_FAILURE() << "query returned no result set";
            return std::vector<std::pair<int64_t, int64_t>>();
        }
        std::vector<std::pair<int64_t, int64_t>> rows;
        bool has_next = false;
        int ret = common::E_OK;
        while ((ret = result->next(has_next)) == common::E_OK && has_next) {
            const int64_t device = result->get_value<int64_t>("s0");
            for (const auto& name : query_columns) {
                EXPECT_EQ(result->get_value<int64_t>(name), device);
            }
            rows.emplace_back(result->get_value<int64_t>(1), device);
        }
        EXPECT_EQ(ret, common::E_OK);
        reader.destroy_query_data_set(result);
        return rows;
    };

    const int64_t min_time = std::numeric_limits<int64_t>::min();
    const int64_t max_time = std::numeric_limits<int64_t>::max();
    EXPECT_EQ(collect(min_time, max_time, 0, -1), all_rows);
    const std::vector<std::pair<int64_t, int64_t>> offset_window(
        all_rows.begin() + 7, all_rows.begin() + 15);
    EXPECT_EQ(collect(min_time, max_time, 7, 8), offset_window);

    std::vector<std::pair<int64_t, int64_t>> in_window;
    for (const auto& row : all_rows) {
        if (row.first >= 5 && row.first <= 14) in_window.push_back(row);
    }
    EXPECT_EQ(collect(5, 14, 0, -1), in_window);
    const std::vector<std::pair<int64_t, int64_t>> offset_in_window(
        in_window.begin() + 3, in_window.begin() + 7);
    EXPECT_EQ(collect(5, 14, 3, 4), offset_in_window);

    EXPECT_TRUE(collect(1000, 2000, 0, -1).empty());

    ASSERT_EQ(reader.close(), common::E_OK);
}

// The unbounded shortcut must only fire for a plain TimeBetween; its negation
// accepts no rows and must stay empty even though the bounds are full-range.
TEST_P(TsFileTableReaderTimeFilterTest, NotBetweenFullRangeReturnsNoRows) {
    std::unique_ptr<TableSchema> table_schema(gen_table_schema(0));
    TsFileTableWriter writer(&write_file_, table_schema.get());
    auto tablet = gen_tablet(table_schema.get(), 0, 1, 10);
    ASSERT_EQ(writer.write_table(tablet), common::E_OK);
    ASSERT_EQ(writer.flush(), common::E_OK);
    ASSERT_EQ(writer.close(), common::E_OK);

    TableQueryTestReader reader;
    ASSERT_EQ(reader.open(file_name_), E_OK);

    const int64_t min_time = std::numeric_limits<int64_t>::min();
    const int64_t max_time = std::numeric_limits<int64_t>::max();
    ResultSet* result = nullptr;
    ASSERT_EQ(reader.query_table(table_schema->get_table_name(),
                                 std::vector<std::string>{"s0", "s1"},
                                 std::unique_ptr<Filter>(new TimeBetween(
                                     min_time, max_time, /*not_between=*/true)),
                                 0, -1, result, nullptr, nullptr, -1),
              common::E_OK);
    ASSERT_NE(nullptr, result);
    bool has_next = false;
    int ret = common::E_OK;
    int rows = 0;
    while ((ret = result->next(has_next)) == common::E_OK && has_next) {
        ++rows;
    }
    EXPECT_EQ(ret, common::E_OK);
    EXPECT_EQ(rows, 0);
    reader.destroy_query_data_set(result);
}

// Regression for #1038: a page whose rows are all rejected by the time filter
// must not end the series.  Requesting the never-written measurement "ghost"
// (and omitting "v" on one device) forces the per-column aligned read path,
// where a decode that produced no rows used to be reported as
// E_NO_MORE_DATA, so the rest of the chunk — including the matching final
// page — was skipped.
TEST_P(TsFileTableReaderTimeFilterTest,
       TimeInContinuesAfterFullyFilteredAlignedPage) {
    g_config_value_.page_writer_max_point_num_ = 5;
    g_config_value_.tsblock_max_memory_ = 4096;

    std::vector<ColumnSchema> columns;
    columns.emplace_back("id", STRING, UNCOMPRESSED, PLAIN,
                         ColumnCategory::TAG);
    for (const char* name : {"v", "w", "ghost"}) {
        columns.emplace_back(name, INT64, UNCOMPRESSED, PLAIN,
                             ColumnCategory::FIELD);
    }
    TableSchema table_schema("t", columns);
    TsFileTableWriter writer(&write_file_, &table_schema);
    for (int chunk = 0; chunk < 3; ++chunk) {
        for (int device = 0; device < 3; ++device) {
            const bool has_v = device != 1;
            std::vector<std::string> names{"id", "w"};
            std::vector<TSDataType> types{STRING, INT64};
            std::vector<ColumnCategory> categories{ColumnCategory::TAG,
                                                   ColumnCategory::FIELD};
            if (has_v) {
                names.emplace_back("v");
                types.push_back(INT64);
                categories.push_back(ColumnCategory::FIELD);
            }
            Tablet tablet("t", names, types, categories, 7);
            for (int row = 0; row < 7; ++row) {
                const int64_t time = chunk * 7 + row;
                ASSERT_EQ(tablet.add_timestamp(row, time), common::E_OK);
                const std::string id = "d" + std::to_string(device);
                ASSERT_EQ(tablet.add_value(row, "id", id.c_str()),
                          common::E_OK);
                if (time % 3 != 0) {
                    ASSERT_EQ(tablet.add_value(row, "w",
                                               int64_t(device * 1000 + time)),
                              common::E_OK);
                }
                if (has_v && time % 4 != 0) {
                    ASSERT_EQ(tablet.add_value(row, "v",
                                               int64_t(device * 100 + time)),
                              common::E_OK);
                }
            }
            ASSERT_EQ(writer.write_table(tablet), common::E_OK);
            // Each flush ends a chunk; the third one has no successor chunk.
            ASSERT_EQ(writer.flush(), common::E_OK);
        }
    }
    ASSERT_EQ(writer.close(), common::E_OK);

    TableQueryTestReader reader;
    ASSERT_EQ(reader.open(file_name_), common::E_OK);
    const std::vector<std::string> query_columns{"v", "ghost", "w", "v"};
    auto collect_times = [&](std::unique_ptr<Filter> time_filter,
                             std::vector<int64_t>& times) {
        ResultSet* result = nullptr;
        ASSERT_EQ(reader.query_table("t", query_columns, std::move(time_filter),
                                     0, -1, result, nullptr, nullptr, -1),
                  common::E_OK);
        bool has_next = false;
        int ret = common::E_OK;
        while ((ret = result->next(has_next)) == common::E_OK && has_next) {
            times.push_back(result->get_value<int64_t>(1));
        }
        EXPECT_EQ(ret, common::E_OK);
        reader.destroy_query_data_set(result);
    };

    const std::vector<std::vector<int64_t>> selected_time_lists{
        // Fully filtered pages in earlier chunks (with successors) and in the
        // final chunk followed by the matching page [19, 20].
        {0, 2, 3, 6, 7, 10, 13, 19, 20},
        // Only the matching page of the final chunk is selected.
        {19, 20},
        // Matching rows in the first chunk only; every later page is empty.
        {0}};
    for (const auto& selected_times : selected_time_lists) {
        SCOPED_TRACE(::testing::Message()
                     << "parallel=" << GetParam() << ", selected_times="
                     << ::testing::PrintToString(selected_times));
        std::vector<int64_t> times;
        collect_times(
            std::unique_ptr<Filter>(new TimeIn(selected_times, false)), times);
        std::vector<int64_t> expected;
        for (int device = 0; device < 3; ++device) {
            expected.insert(expected.end(), selected_times.begin(),
                            selected_times.end());
        }
        EXPECT_EQ(times, expected);
    }

    // All-matching control: every row of every device is returned.
    std::vector<int64_t> times;
    collect_times(nullptr, times);
    EXPECT_EQ(times.size(), 63u);

    // No-matching control: the series is empty and still terminates.
    times.clear();
    collect_times(std::unique_ptr<Filter>(new TimeIn({100}, false)), times);
    EXPECT_TRUE(times.empty());
}

INSTANTIATE_TEST_SUITE_P(SerialAndParallel, TsFileTableReaderTimeFilterTest,
                         ::testing::Bool());

// Regression: single_device_tsblock_reader used to initialise all_outside
// to true, then bail out when the per-device chunk-list loop didn't
// execute (e.g. time-only query where time_series_indexs is empty).  The
// result was an empty resultset whenever a time filter was present, even
// though there might be rows that satisfy it.  Verify that querying only
// the time column with a tight filter still returns the matching rows.
TEST_F(TsFileTableReaderTest, TimeOnlyQueryWithTimeFilterStillReturnsRows) {
    auto table_schema = gen_table_schema(0);
    auto tsfile_table_writer_ =
        std::make_shared<TsFileTableWriter>(&write_file_, table_schema);
    auto tablet = gen_tablet(table_schema, /*start_ts=*/0, /*device_num=*/1,
                             /*per_device=*/10);
    ASSERT_EQ(tsfile_table_writer_->write_table(tablet), common::E_OK);
    ASSERT_EQ(tsfile_table_writer_->flush(), common::E_OK);
    ASSERT_EQ(tsfile_table_writer_->close(), common::E_OK);

    storage::TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), common::E_OK);
    ResultSet* tmp = nullptr;
    // Query with an empty measurement list and a time window covering all
    // 10 timestamps.  Under the bug this returned 0 rows.
    std::vector<std::string> empty_cols;
    ASSERT_EQ(reader.query(table_schema->get_table_name(), empty_cols,
                           /*start_time=*/0, /*end_time=*/9, tmp),
              common::E_OK);
    auto* rs = (TableResultSet*)tmp;
    int rows = 0;
    bool hn = false;
    while (IS_SUCC(rs->next(hn)) && hn) {
        rows++;
    }
    EXPECT_EQ(rows, 10);
    reader.destroy_query_data_set(rs);
    ASSERT_EQ(reader.close(), common::E_OK);
    delete table_schema;
}

TEST_F(TsFileTableReaderTest, TableModelQueryOneSmallPage) {
    int prev_config = g_config_value_.page_writer_max_point_num_;
    g_config_value_.page_writer_max_point_num_ = 5;
    test_table_model_query(g_config_value_.page_writer_max_point_num_);
    g_config_value_.page_writer_max_point_num_ = prev_config;
}

TEST_F(TsFileTableReaderTest, TableModelQueryOneLargePage) {
    int prev_config = g_config_value_.page_writer_max_point_num_;
    g_config_value_.page_writer_max_point_num_ = 10000;
    test_table_model_query(g_config_value_.page_writer_max_point_num_);
    g_config_value_.page_writer_max_point_num_ = prev_config;
}

TEST_F(TsFileTableReaderTest, TableModelQueryMemoryBasedSeal) {
    uint32_t prev_point_num = g_config_value_.page_writer_max_point_num_;
    uint32_t prev_mem_bytes = g_config_value_.page_writer_max_memory_bytes_;
    g_config_value_.page_writer_max_point_num_ = 10000;
    g_config_value_.page_writer_max_memory_bytes_ = 512;
    test_table_model_query(50, 1);
    g_config_value_.page_writer_max_point_num_ = prev_point_num;
    g_config_value_.page_writer_max_memory_bytes_ = prev_mem_bytes;
}

TEST_F(TsFileTableReaderTest, TableModelQueryMultiLargePage) {
    int prev_config = g_config_value_.page_writer_max_point_num_;
    g_config_value_.page_writer_max_point_num_ = 10000;
    test_table_model_query(1000000);
    g_config_value_.page_writer_max_point_num_ = prev_config;
}

TEST_F(TsFileTableReaderTest, TableModelQueryMultiDevices) {
    int prev_config = g_config_value_.page_writer_max_point_num_;
    g_config_value_.page_writer_max_point_num_ = 10000;
    test_table_model_query(g_config_value_.page_writer_max_point_num_, 10);
    g_config_value_.page_writer_max_point_num_ = prev_config;
}

TEST_F(TsFileTableReaderTest, TableModelQueryWithTimeFilter) {
    test_table_model_query(10, 1, 2);
}

TEST_F(TsFileTableReaderTest, InvertedTimeRangeReturnsEmptyResult) {
    auto table_schema = gen_table_schema(0);
    auto tsfile_table_writer =
        std::make_shared<TsFileTableWriter>(&write_file_, table_schema);
    auto tablet = gen_tablet(table_schema, 0, 1, 10);
    ASSERT_EQ(tsfile_table_writer->write_table(tablet), common::E_OK);
    ASSERT_EQ(tsfile_table_writer->flush(), common::E_OK);
    ASSERT_EQ(tsfile_table_writer->close(), common::E_OK);

    storage::TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), common::E_OK);
    ResultSet* result = nullptr;
    ASSERT_EQ(
        reader.query(table_schema->get_table_name(),
                     table_schema->get_measurement_names(), 10, 0, result),
        common::E_OK);
    auto* table_result = static_cast<TableResultSet*>(result);
    bool has_next = false;
    ASSERT_EQ(table_result->next(has_next), common::E_OK);
    EXPECT_FALSE(has_next);
    reader.destroy_query_data_set(table_result);
    ASSERT_EQ(reader.close(), common::E_OK);
    delete table_schema;
}

TEST_F(TsFileTableReaderTest, TableModelResultMetadata) {
    auto table_schema = gen_table_schema(0);
    auto tsfile_table_writer_ =
        std::make_shared<TsFileTableWriter>(&write_file_, table_schema);

    auto tablet = gen_tablet(table_schema, 0, 1);
    ASSERT_EQ(tsfile_table_writer_->write_table(tablet), common::E_OK);
    ASSERT_EQ(tsfile_table_writer_->flush(), common::E_OK);
    ASSERT_EQ(tsfile_table_writer_->close(), common::E_OK);
    storage::TsFileReader reader;
    int ret = reader.open(file_name_);
    ASSERT_EQ(ret, common::E_OK);

    ResultSet* tmp_result_set = nullptr;
    ret = reader.query(table_schema->get_table_name(),
                       table_schema->get_measurement_names(), 0, 1000000000000,
                       tmp_result_set);
    auto* table_result_set = (TableResultSet*)tmp_result_set;
    auto result_set_metadata = table_result_set->get_metadata();
    ASSERT_EQ(result_set_metadata->get_column_count(), 11);
    ASSERT_EQ(result_set_metadata->get_column_name(1), "time");
    ASSERT_EQ(result_set_metadata->get_column_type(1), INT64);
    for (int i = 2; i <= 6; i++) {
        ASSERT_EQ(result_set_metadata->get_column_name(i),
                  "id" + std::to_string(i - 2));
        ASSERT_EQ(result_set_metadata->get_column_type(i), TSDataType::STRING);
    }
    for (int i = 7; i <= 11; i++) {
        ASSERT_EQ(result_set_metadata->get_column_name(i),
                  "s" + std::to_string(i - 7));
        ASSERT_EQ(result_set_metadata->get_column_type(i), TSDataType::INT64);
    }
    reader.destroy_query_data_set(table_result_set);
    ASSERT_EQ(reader.close(), common::E_OK);
    delete table_schema;
}

TEST_F(TsFileTableReaderTest, TableModelGetSchema) {
    auto tmp_table_schema = gen_table_schema(0);
    auto tsfile_table_writer_ =
        std::make_shared<TsFileTableWriter>(&write_file_, tmp_table_schema);
    auto tmp_tablet = gen_tablet(tmp_table_schema, 0, 1);
    ASSERT_EQ(tsfile_table_writer_->write_table(tmp_tablet), common::E_OK);
    for (int i = 1; i < 10; i++) {
        auto table_schema = gen_table_schema(i);
        auto tablet = gen_tablet(table_schema, 0, 1);
        auto table_schema_ptr = std::shared_ptr<TableSchema>(table_schema);
        tsfile_table_writer_->register_table(table_schema_ptr);
        ASSERT_EQ(tsfile_table_writer_->write_table(tablet), common::E_OK);
    }
    ASSERT_EQ(tsfile_table_writer_->flush(), common::E_OK);
    ASSERT_EQ(tsfile_table_writer_->close(), common::E_OK);
    storage::TsFileReader reader;
    int ret = reader.open(file_name_);
    ASSERT_EQ(ret, common::E_OK);

    auto table_schemas = reader.get_all_table_schemas();
    std::sort(table_schemas.begin(), table_schemas.end(),
              [](const std::shared_ptr<TableSchema>& a,
                 const std::shared_ptr<TableSchema>& b) {
                  return a->get_table_name() < b->get_table_name();
              });  // The table_schema returned is not guaranteed to be sorted
                   // by table_name
    ASSERT_EQ(table_schemas.size(), 10);
    for (int i = 0; i < 10; i++) {
        ASSERT_EQ(table_schemas[i]->get_table_name(),
                  "testtable" + std::to_string(i));
        for (int j = 0; j < 5; j++) {
            ASSERT_EQ(table_schemas[i]->get_data_types()[j],
                      TSDataType::STRING);
            ASSERT_EQ(table_schemas[i]->get_column_categories()[j],
                      ColumnCategory::TAG);
        }
        for (int j = 5; j < 10; j++) {
            ASSERT_EQ(table_schemas[i]->get_data_types()[j], TSDataType::INT64);
            ASSERT_EQ(table_schemas[i]->get_column_categories()[j],
                      ColumnCategory::FIELD);
        }
    }

    std::shared_ptr<storage::TableSchema> table_schema;
    ASSERT_EQ(reader.get_table_schema("testtable0", table_schema),
              common::E_OK);
    ASSERT_NE(table_schema, nullptr);
    ASSERT_EQ(table_schema->get_table_name(), "testtable0");
    for (int i = 0; i < 5; i++) {
        ASSERT_EQ(table_schema->get_data_types()[i], TSDataType::STRING);
        ASSERT_EQ(table_schema->get_column_categories()[i],
                  ColumnCategory::TAG);
    }
    for (int i = 5; i < 10; i++) {
        ASSERT_EQ(table_schema->get_data_types()[i], TSDataType::INT64);
        ASSERT_EQ(table_schema->get_column_categories()[i],
                  ColumnCategory::FIELD);
    }

    ASSERT_EQ(reader.close(), common::E_OK);
    delete tmp_table_schema;
}

TEST_F(TsFileTableReaderTest, NonAsciiNamesDoNotDependOnLocale) {
    struct LocaleGuard {
        std::string previous = std::setlocale(LC_CTYPE, nullptr);
        ~LocaleGuard() { std::setlocale(LC_CTYPE, previous.c_str()); }
    } guard;
    if (std::setlocale(LC_CTYPE, "en_US.UTF-8") == nullptr) {
        GTEST_SKIP() << "en_US.UTF-8 is not available";
    }

    // UTF-8 names that each start with an ASCII capital letter.
    const std::string table = "T\xC3\xA9";
    const std::string tag = "G\xC3\x9C";
    const std::string field = "F\xD0\xB3\xD0\xBE\xD1\x80\xD0\xBE\xD0\xB4";
    const std::string stored_table = "t" + table.substr(1);
    const std::string stored_tag = "g" + tag.substr(1);
    const std::string stored_field = "f" + field.substr(1);

    TableSchema schema(
        table, {ColumnSchema(tag, TSDataType::STRING, ColumnCategory::TAG),
                ColumnSchema(field, TSDataType::INT64, ColumnCategory::FIELD)});
    TsFileTableWriter writer(&write_file_, &schema);
    Tablet tablet(schema.get_table_name(), {tag, field},
                  {TSDataType::STRING, TSDataType::INT64},
                  {ColumnCategory::TAG, ColumnCategory::FIELD}, 1);
    ASSERT_EQ(tablet.add_timestamp(0, 1), E_OK);
    ASSERT_EQ(tablet.add_value(0, tag, "a"), E_OK);
    ASSERT_EQ(tablet.add_value(0, field, static_cast<int64_t>(7)), E_OK);
    ASSERT_EQ(writer.write_table(tablet), E_OK);
    ASSERT_EQ(writer.flush(), E_OK);
    ASSERT_EQ(writer.close(), E_OK);

    TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), E_OK);
    auto schemas = reader.get_all_table_schemas();
    ASSERT_EQ(schemas.size(), 1u);
    EXPECT_EQ(schemas[0]->get_table_name(), stored_table);
    EXPECT_EQ(schemas[0]->get_measurement_names(),
              (std::vector<std::string>{stored_tag, stored_field}));

    ResultSet* result = nullptr;
    ASSERT_EQ(reader.query(table, {tag, field}, 0, 10, result), E_OK);
    bool has_next = false;
    ASSERT_EQ(result->next(has_next), E_OK);
    ASSERT_TRUE(has_next);
    EXPECT_EQ(result->get_metadata()->get_column_name(2), stored_tag);
    EXPECT_EQ(result->get_metadata()->get_column_name(3), stored_field);
    EXPECT_EQ(result->get_value<String*>(tag)->to_std_string(), "a");
    EXPECT_EQ(result->get_value<int64_t>(field), 7);
    reader.destroy_query_data_set(result);
    ASSERT_EQ(reader.close(), E_OK);
}

TEST_F(TsFileTableReaderTest, TableModelQueryWithMultiTabletsMultiFlush) {
    auto tmp_table_schema = gen_table_schema(0);
    auto tsfile_table_writer_ =
        std::make_shared<TsFileTableWriter>(&write_file_, tmp_table_schema);
    int max_rows = 100000;
    int tablet_size = 10000;
    int cur_row = 0;
    for (; cur_row < max_rows;) {
        if (cur_row + tablet_size > max_rows) {
            tablet_size = max_rows - cur_row;
        }
        auto tablet = gen_tablet(tmp_table_schema, cur_row, 1, tablet_size);
        ASSERT_EQ(tsfile_table_writer_->write_table(tablet), common::E_OK);
        cur_row += tablet_size;
    }
    ASSERT_EQ(tsfile_table_writer_->flush(), common::E_OK);
    ASSERT_EQ(tsfile_table_writer_->close(), common::E_OK);
    common::init_config_value();
    storage::TsFileReader reader;
    int ret = reader.open(file_name_);
    ASSERT_EQ(ret, common::E_OK);
    storage::ResultSet* tmp_result_set = nullptr;
    ret = reader.query("testtable0", tmp_table_schema->get_measurement_names(),
                       0, 1000000000000, tmp_result_set);
    auto* table_result_set = (storage::TableResultSet*)tmp_result_set;
    bool has_next = false;
    char* literal = new char[std::strlen("device_id") + 1];
    std::strcpy(literal, "device_id");
    String literal_str(literal, std::strlen("device_id"));
    while (IS_SUCC(table_result_set->next(has_next)) && has_next) {
        for (int i = 0; i < 1; i++) {
            auto column_schemas = tmp_table_schema->get_measurement_schemas();
            for (size_t j = 0; j < column_schemas.size(); j++) {
                switch (column_schemas[j]->data_type_) {
                    case TSDataType::INT64:
                        ASSERT_EQ(table_result_set->get_value<int64_t>(j + 2),
                                  i);
                        break;
                    case TSDataType::STRING:
                        ASSERT_EQ(
                            table_result_set->get_value<common::String*>(j + 2)
                                ->compare(literal_str),
                            0);
                        break;
                    default:
                        break;
                }
            }
        }
    }
    reader.destroy_query_data_set(table_result_set);
    delete[] literal;
    delete tmp_table_schema;
}

TEST_F(TsFileTableReaderTest, ReadNonExistColumn) {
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
    std::vector<std::string> column_names = {"non-exist-column"};
    int ret_value = reader.query("test_table", column_names, 0, 50, ret);
    ASSERT_NE(common::E_OK, ret_value);
    ASSERT_EQ(ret, nullptr);
    reader.close();
    delete table_schema;
}

TEST_F(TsFileTableReaderTest, TestDecoder) {
    std::vector<ColumnSchema> column_schema;
    column_schema.emplace_back("value1", TSDataType::INT32);
    auto* schema = new TableSchema("test_table", column_schema);
    auto tsfile_table_writer_ =
        std::make_shared<TsFileTableWriter>(&write_file_, schema);
    std::vector<std::string> columns = {"value1"};
    std::vector<TSDataType> datatypes = {TSDataType::INT32};
    storage::Tablet tablet("test_table", &columns, &datatypes, 5000);
    std::random_device rd;
    std::mt19937 gen(rd());
    std::uniform_int_distribution<> dis(1, 200);
    int64_t timestamp = 0;
    for (int i = 0; i < 5000; i++) {
        // Time will bigger than value after encoding and compression.
        timestamp += dis(gen);
        tablet.add_timestamp(i, timestamp);
        tablet.add_value(i, 0, (int32_t)i);
    }
    int ret_ = tsfile_table_writer_->write_table(tablet);
    ASSERT_EQ(ret_, common::E_OK);
    ret_ = tsfile_table_writer_->flush();
    ASSERT_EQ(ret_, common::E_OK);
    ret_ = tsfile_table_writer_->close();
    ASSERT_EQ(ret_, common::E_OK);
    TsFileReader reader;
    reader.open(write_file_.get_file_path());
    ResultSet* ret = nullptr;
    int ret_value =
        reader.query("test_table", columns, INT64_MIN, INT64_MAX, ret);
    ASSERT_EQ(ret_value, E_OK);
    auto* table_result_set = (storage::TableResultSet*)ret;
    bool has_next = false;
    int cur_lin = 0;
    int64_t prev_time = 0;
    while (IS_SUCC(table_result_set->next(has_next)) && has_next) {
        auto t = table_result_set->get_value<int64_t>(1);
        ASSERT_TRUE(t - prev_time <= 200);
        prev_time = t;
        auto value = table_result_set->get_value<int32_t>(2);
        ASSERT_EQ(value, cur_lin);
        cur_lin++;
    }
    ASSERT_EQ(cur_lin, 5000);
    delete schema;
    reader.destroy_query_data_set(table_result_set);
    reader.close();
}

void test_null_table(WriteFile* write_file, int max_rows,
                     std::function<void(Tablet*, int)> insert_data_into_tablet,
                     std::function<void(TableResultSet*, int)> check) {
    std::string table_name = "t1";
    auto* schema = new storage::TableSchema(
        table_name,
        {
            common::ColumnSchema("id1", common::TSDataType::STRING,
                                 common::CompressionType::UNCOMPRESSED,
                                 common::TSEncoding::PLAIN,
                                 common::ColumnCategory::TAG),
            common::ColumnSchema("id2", common::TSDataType::STRING,
                                 common::CompressionType::UNCOMPRESSED,
                                 common::TSEncoding::PLAIN,
                                 common::ColumnCategory::TAG),
            common::ColumnSchema("s1", common::TSDataType::INT64,
                                 common::CompressionType::UNCOMPRESSED,
                                 common::TSEncoding::PLAIN,
                                 common::ColumnCategory::FIELD),
            common::ColumnSchema("s2", common::TSDataType::INT32,
                                 common::CompressionType::UNCOMPRESSED,
                                 common::TSEncoding::PLAIN,
                                 common::ColumnCategory::FIELD),
            common::ColumnSchema("s3", common::TSDataType::FLOAT,
                                 common::CompressionType::UNCOMPRESSED,
                                 common::TSEncoding::PLAIN,
                                 common::ColumnCategory::FIELD),
            common::ColumnSchema("s4", common::TSDataType::DOUBLE,
                                 common::CompressionType::UNCOMPRESSED,
                                 common::TSEncoding::PLAIN,
                                 common::ColumnCategory::FIELD),
            common::ColumnSchema("s5", common::TSDataType::STRING,
                                 common::CompressionType::UNCOMPRESSED,
                                 common::TSEncoding::PLAIN,
                                 common::ColumnCategory::FIELD),
        });
    uint64_t memory_threshold = 128 * 1024 * 1024;
    auto* writer =
        new storage::TsFileTableWriter(write_file, schema, memory_threshold);
    storage::Tablet tablet(
        {
            "id1",
            "id2",
            "s1",
            "s2",
            "s3",
            "s4",
            "s5",
        },
        {
            common::TSDataType::STRING,
            common::TSDataType::STRING,
            common::TSDataType::INT64,
            common::TSDataType::INT32,
            common::TSDataType::FLOAT,
            common::TSDataType::DOUBLE,
            common::TSDataType::STRING,
        },
        max_rows);
    insert_data_into_tablet(&tablet, max_rows);
    writer->write_table(tablet);
    writer->flush();
    writer->close();
    delete writer;
    delete schema;
    storage::TsFileReader reader;
    reader.open(write_file->get_file_path());
    std::vector<std::string> columns;
    std::int64_t start_time = INT64_MIN;
    std::int64_t end_time = INT64_MAX;
    storage::ResultSet* temp_ret = nullptr;
    reader.query(table_name, {"id1", "id2", "s1", "s2", "s3", "s4", "s5"},
                 start_time, end_time, temp_ret);
    auto ret = dynamic_cast<storage::TableResultSet*>(temp_ret);
    std::cout << std::endl;
    check(ret, max_rows);
    ret->close();
    reader.destroy_query_data_set(ret);
    reader.close();
}

TEST_F(TsFileTableReaderTest, TestNullInTable) {
    // 1. In some rows, all FIELD columns are empty.
    test_null_table(
        &write_file_, 10,
        [](Tablet* tablet, int max_rows) {
            for (int row = 0; row < max_rows; row++) {
                int64_t timestamp = row;
                tablet->add_timestamp(row, timestamp);
                tablet->add_value(row, "id1", "id1");
                tablet->add_value(row, "id2", "id2");
                if (row % 2 == 0) {
                    tablet->add_value(row, "s1", static_cast<int64_t>(row));
                    tablet->add_value(row, "s2", 1);
                    tablet->add_value(row, "s3", 1.1f);
                    tablet->add_value(row, "s4", 1.2);
                    tablet->add_value(row, "s5", "test");
                }
            }
        },
        [](TableResultSet* result, int max_rows) {
            bool has_next = false;
            int line = 0;
            while ((result->next(has_next)) == common::E_OK && has_next) {
                line++;
                if (result->get_value<int64_t>(1) % 2 != 0) {
                    ASSERT_TRUE(result->is_null("s1"));
                    ASSERT_TRUE(result->is_null("s2"));
                    ASSERT_TRUE(result->is_null("s3"));
                    ASSERT_TRUE(result->is_null("s4"));
                    ASSERT_TRUE(result->is_null("s5"));
                }
                ASSERT_FALSE(result->is_null("id1"));
                ASSERT_FALSE(result->is_null("id2"));
            }
            ASSERT_EQ(line, max_rows);
        });
}

TEST_F(TsFileTableReaderTest, TestNullInTable2) {
    // 2. In some rows, the TAG column is entirely empty,
    // and in some rows, all FIELD columns are empty.
    test_null_table(
        &write_file_, 10,
        [](Tablet* tablet, int max_rows) {
            for (int row = 0; row < max_rows; row++) {
                int64_t timestamp = row;
                tablet->add_timestamp(row, timestamp);
                if (row % 2 == 0) {
                    tablet->add_value(row, "id1", "id1");
                    tablet->add_value(row, "id2", "id2");
                } else {
                    tablet->add_value(row, "s1", static_cast<int64_t>(row));
                    tablet->add_value(row, "s2", 1);
                    tablet->add_value(row, "s3", 1.1f);
                    tablet->add_value(row, "s4", 1.2);
                    tablet->add_value(row, "s5", "test");
                }
            }
        },
        [](TableResultSet* result, int max_rows) {
            bool has_next = false;
            int line = 0;
            while ((result->next(has_next)) == common::E_OK && has_next) {
                line++;
                bool even = result->get_value<int64_t>(1) % 2 == 0;
                ASSERT_EQ(result->is_null("s1"), even);
                ASSERT_EQ(result->is_null("s2"), even);
                ASSERT_EQ(result->is_null("s3"), even);
                ASSERT_EQ(result->is_null("s4"), even);
                ASSERT_EQ(result->is_null("s5"), even);
                ASSERT_EQ(result->is_null("id1"), !even);
                ASSERT_EQ(result->is_null("id2"), !even);
            }
            ASSERT_EQ(line, max_rows);
        });
}

TEST_F(TsFileTableReaderTest, TestNullInTable3) {
    // 3. In some rows, the TAG and Field columns are entirely empty,
    test_null_table(
        &write_file_, 10,
        [](Tablet* tablet, int max_rows) {
            for (int row = 0; row < max_rows; row++) {
                int64_t timestamp = row;
                tablet->add_timestamp(row, timestamp);
                if (row % 2 == 0) {
                    tablet->add_value(row, "id1", "id1");
                    tablet->add_value(row, "id2", "id2");
                    tablet->add_value(row, "s1", static_cast<int64_t>(row));
                    tablet->add_value(row, "s2", 1);
                    tablet->add_value(row, "s3", 1.1f);
                    tablet->add_value(row, "s4", 1.2);
                    tablet->add_value(row, "s5", "test");
                }
            }
        },
        [](TableResultSet* result, int max_rows) {
            bool has_next = false;
            int line = 0;
            while ((result->next(has_next)) == common::E_OK && has_next) {
                line++;
                bool odd = result->get_value<int64_t>(1) % 2 != 0;
                ASSERT_EQ(result->is_null("s1"), odd);
                ASSERT_EQ(result->is_null("s2"), odd);
                ASSERT_EQ(result->is_null("s3"), odd);
                ASSERT_EQ(result->is_null("s4"), odd);
                ASSERT_EQ(result->is_null("s5"), odd);
                ASSERT_EQ(result->is_null("id1"), odd);
                ASSERT_EQ(result->is_null("id2"), odd);
            }
            ASSERT_EQ(line, max_rows);
        });
}

TEST_F(TsFileTableReaderTest, TestNullInTable4) {
    // 3. In some rows, the TAG and Field columns are entirely empty,
    test_null_table(
        &write_file_, 1000000,
        [](Tablet* tablet, int max_rows) {
            for (int row = 0; row < max_rows; row++) {
                int64_t timestamp = row;
                tablet->add_timestamp(row, timestamp);
                tablet->add_value(row, "id1", "id1");
                tablet->add_value(row, "id2", "id2");
                if (row < 10) {
                    tablet->add_value(row, "s1", static_cast<int64_t>(row));
                    tablet->add_value(row, "s2", 1);
                    tablet->add_value(row, "s3", 1.1f);
                    tablet->add_value(row, "s4", 1.2);
                    tablet->add_value(row, "s5", "test");
                }
            }
        },
        [](TableResultSet* result, int max_rows) {
            bool has_next = false;
            int line = 0;
            while ((result->next(has_next)) == common::E_OK && has_next) {
                line++;
                bool available = result->get_value<int64_t>(1) < 10;
                ASSERT_EQ(!result->is_null("s1"), available);
                ASSERT_EQ(!result->is_null("s2"), available);
                ASSERT_EQ(!result->is_null("s3"), available);
                ASSERT_EQ(!result->is_null("s4"), available);
                ASSERT_EQ(!result->is_null("s5"), available);
            }
            ASSERT_EQ(line, max_rows);
        });
}

TEST_F(TsFileTableReaderTest, TestTimeColumnReader) {
    std::vector<common::ColumnSchema> column_schemas;
    column_schemas.emplace_back("s0", TSDataType::INT64,
                                CompressionType::UNCOMPRESSED,
                                TSEncoding::PLAIN, ColumnCategory::FIELD);
    column_schemas.emplace_back("S1", TSDataType::DOUBLE,
                                CompressionType::UNCOMPRESSED,
                                TSEncoding::PLAIN, ColumnCategory::FIELD);
    // No need to manually insert data into the time column.
    column_schemas.emplace_back("TIME_D", TSDataType::TIMESTAMP,
                                CompressionType::UNCOMPRESSED,
                                TSEncoding::PLAIN, ColumnCategory::TIME);

    TableSchema table_schema("testTableTime", column_schemas);
    auto tsfile_table_writer_ =
        std::make_shared<TsFileTableWriter>(&write_file_, &table_schema);

    const int num_rows = 20;
    const int64_t base_time = 1000;
    storage::Tablet tablet(table_schema.get_table_name(), {"s0", "s1"},
                           {TSDataType::INT64, TSDataType::DOUBLE},
                           {ColumnCategory::FIELD, ColumnCategory::FIELD},
                           num_rows);

    for (int i = 0; i < num_rows; i++) {
        int64_t t = base_time + i;
        tablet.add_timestamp(i, t);
        tablet.add_value(i, 0, static_cast<int64_t>(i * 10));
        tablet.add_value(i, 1, static_cast<double>(i * 1.5));
    }

    ASSERT_EQ(tsfile_table_writer_->write_table(tablet), common::E_OK);
    ASSERT_EQ(tsfile_table_writer_->flush(), common::E_OK);
    ASSERT_EQ(tsfile_table_writer_->close(), common::E_OK);

    storage::TsFileReader reader;
    int ret = reader.open(file_name_);
    ASSERT_EQ(ret, common::E_OK);

    ResultSet* tmp_result_set = nullptr;
    ret = reader.query(table_schema.get_table_name(), {"s0", "s1", "TIME_D"}, 0,
                       1000000000000, tmp_result_set);
    ASSERT_EQ(ret, common::E_OK);
    ASSERT_NE(tmp_result_set, nullptr);

    auto* table_result_set = dynamic_cast<TableResultSet*>(tmp_result_set);
    ASSERT_NE(table_result_set, nullptr);

    auto result_set_metadata = table_result_set->get_metadata();
    ASSERT_EQ(result_set_metadata->get_column_count(),
              4);  // time + s0 + s1 + TIME_D
    ASSERT_EQ(result_set_metadata->get_column_name(1), "time");
    ASSERT_EQ(result_set_metadata->get_column_type(1), TSDataType::INT64);
    ASSERT_EQ(result_set_metadata->get_column_name(2), "s0");
    ASSERT_EQ(result_set_metadata->get_column_type(2), TSDataType::INT64);
    ASSERT_EQ(result_set_metadata->get_column_name(3), "s1");
    ASSERT_EQ(result_set_metadata->get_column_type(3), TSDataType::DOUBLE);
    ASSERT_EQ(result_set_metadata->get_column_name(4), "time_d");
    ASSERT_EQ(result_set_metadata->get_column_type(4), TSDataType::TIMESTAMP);

    bool has_next = false;
    int row_count = 0;
    while (IS_SUCC(table_result_set->next(has_next)) && has_next) {
        int64_t row_time = base_time + row_count;
        // Column 1 is built-in time
        ASSERT_EQ(table_result_set->get_value<int64_t>(1), row_time);
        // s0, s1
        ASSERT_EQ(table_result_set->get_value<int64_t>(2), row_count * 10);
        ASSERT_DOUBLE_EQ(table_result_set->get_value<double>(3),
                         static_cast<double>(row_count * 1.5));
        // time_d
        ASSERT_EQ(table_result_set->get_value<int64_t>("TIME_D"), row_time);
        ASSERT_EQ(table_result_set->get_value<int64_t>(4), row_time);
        row_count++;
    }
    ASSERT_EQ(row_count, num_rows);

    reader.destroy_query_data_set(table_result_set);
    ASSERT_EQ(reader.close(), common::E_OK);
}

// Regression test: AlignedChunkReader NULL branch overflow drops rows.
// When a TsBlock is full (block_size=1024) and the next row to decode is a
// NULL value in aligned data, the old code consumed the timestamp before
// checking add_row(), silently losing that row on E_OVERFLOW.
TEST_F(TsFileTableReaderTest, AlignedNullAtBlockBoundaryNoRowLoss) {
    // block_size in RETURN_ROW mode is 1024.
    const int32_t block_size = 1024;
    // Write enough rows so that overflow happens multiple times,
    // and place NULLs exactly at every block boundary.
    const int32_t total_rows = block_size * 4;  // 4096 rows

    std::string table_name = "null_boundary";
    auto* schema = new storage::TableSchema(
        table_name,
        {
            common::ColumnSchema("tag1", common::TSDataType::STRING,
                                 common::ColumnCategory::TAG),
            // s_nullable: NULL at every block_size boundary
            common::ColumnSchema("s_nullable", common::TSDataType::INT64,
                                 common::ColumnCategory::FIELD),
            // s_full: always has a value (control group)
            common::ColumnSchema("s_full", common::TSDataType::INT64,
                                 common::ColumnCategory::FIELD),
        });

    auto* writer =
        new storage::TsFileTableWriter(&write_file_, schema, 128 * 1024 * 1024);

    storage::Tablet tablet(
        {"tag1", "s_nullable", "s_full"},
        {common::TSDataType::STRING, common::TSDataType::INT64,
         common::TSDataType::INT64},
        total_rows);

    for (int32_t i = 0; i < total_rows; i++) {
        tablet.add_timestamp(i, static_cast<int64_t>(i));
        tablet.add_value(i, "tag1", "device0");
        tablet.add_value(i, "s_full", static_cast<int64_t>(i));
        // Make row at every block_size boundary NULL for s_nullable.
        // These are exactly the rows that trigger E_OVERFLOW in the decoder.
        if (i % block_size != 0) {
            tablet.add_value(i, "s_nullable", static_cast<int64_t>(i));
        }
        // else: s_nullable is NULL at i=0, 1024, 2048, 3072
    }

    ASSERT_EQ(writer->write_table(tablet), common::E_OK);
    ASSERT_EQ(writer->flush(), common::E_OK);
    ASSERT_EQ(writer->close(), common::E_OK);
    delete writer;
    delete schema;

    storage::TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), common::E_OK);

    // Helper: query a single column and count rows.
    auto count_rows = [&](const std::string& col) -> int64_t {
        storage::ResultSet* rs = nullptr;
        int ret = reader.query(table_name, {col}, 0, INT64_MAX, rs);
        EXPECT_EQ(ret, common::E_OK);
        if (rs == nullptr) return -1;
        auto* trs = dynamic_cast<storage::TableResultSet*>(rs);
        bool hn = false;
        int64_t cnt = 0;
        while (trs->next(hn) == common::E_OK && hn) {
            cnt++;
        }
        reader.destroy_query_data_set(rs);
        return cnt;
    };

    int64_t full_rows = count_rows("s_full");
    int64_t nullable_rows = count_rows("s_nullable");

    // Both columns must return the same number of rows.
    // Before the fix, s_nullable would lose one row per overflow at a NULL
    // boundary, yielding fewer rows than s_full.
    ASSERT_EQ(full_rows, total_rows);
    ASSERT_EQ(nullable_rows, total_rows);

    ASSERT_EQ(reader.close(), common::E_OK);
}

TEST_F(TsFileTableReaderTest, GetTimeseriesMetadataTableModel) {
    std::vector<MeasurementSchema*> schemas;
    std::vector<ColumnCategory> categories;
    schemas.emplace_back(new MeasurementSchema("device", TSDataType::STRING,
                                               TSEncoding::PLAIN,
                                               CompressionType::UNCOMPRESSED));
    categories.emplace_back(ColumnCategory::TAG);
    schemas.emplace_back(new MeasurementSchema("value", TSDataType::INT64,
                                               TSEncoding::PLAIN,
                                               CompressionType::UNCOMPRESSED));
    categories.emplace_back(ColumnCategory::FIELD);
    auto* table_schema = new TableSchema("meta_table", schemas, categories);
    auto writer =
        std::make_shared<TsFileTableWriter>(&write_file_, table_schema);

    int num_devices = 3;
    int points = 10;
    int total_rows = num_devices * points;
    storage::Tablet tablet(table_schema->get_table_name(),
                           table_schema->get_measurement_names(),
                           table_schema->get_data_types(),
                           table_schema->get_column_categories(), total_rows);
    for (int d = 0; d < num_devices; d++) {
        std::string dev = "dev" + std::to_string(d);
        for (int t = 0; t < points; t++) {
            int row = d * points + t;
            tablet.add_timestamp(row, static_cast<int64_t>(t));
            tablet.add_value(row, "device", dev.c_str());
            tablet.add_value(row, "value", static_cast<int64_t>(d * 100 + t));
        }
    }
    ASSERT_EQ(writer->write_table(tablet), common::E_OK);
    ASSERT_EQ(writer->flush(), common::E_OK);
    ASSERT_EQ(writer->close(), common::E_OK);

    storage::TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), common::E_OK);

    auto meta_map = reader.get_timeseries_metadata();
    ASSERT_EQ(meta_map.size(), static_cast<size_t>(num_devices));

    for (auto& entry : meta_map) {
        auto& ts_list = entry.second;
        ASSERT_FALSE(ts_list.empty());
        for (auto& ts_idx : ts_list) {
            ASSERT_NE(ts_idx->get_statistic(), nullptr);
            ASSERT_EQ(ts_idx->get_statistic()->count_, points);
        }
    }

    ASSERT_EQ(reader.close(), common::E_OK);
    delete table_schema;
}

TEST_F(TsFileTableReaderTest, GetTimeseriesMetadataMultiTable) {
    std::vector<MeasurementSchema*> schemas0;
    std::vector<ColumnCategory> cats0;
    schemas0.emplace_back(new MeasurementSchema("tag", TSDataType::STRING,
                                                TSEncoding::PLAIN,
                                                CompressionType::UNCOMPRESSED));
    cats0.emplace_back(ColumnCategory::TAG);
    schemas0.emplace_back(new MeasurementSchema("v0", TSDataType::INT64,
                                                TSEncoding::PLAIN,
                                                CompressionType::UNCOMPRESSED));
    cats0.emplace_back(ColumnCategory::FIELD);
    auto* schema0 = new TableSchema("table_a", schemas0, cats0);
    auto writer = std::make_shared<TsFileTableWriter>(&write_file_, schema0);

    storage::Tablet tablet0(
        schema0->get_table_name(), schema0->get_measurement_names(),
        schema0->get_data_types(), schema0->get_column_categories(), 10);
    for (int d = 0; d < 2; d++) {
        std::string dev = "a_dev" + std::to_string(d);
        for (int t = 0; t < 5; t++) {
            int row = d * 5 + t;
            tablet0.add_timestamp(row, static_cast<int64_t>(t));
            tablet0.add_value(row, "tag", dev.c_str());
            tablet0.add_value(row, "v0", static_cast<int64_t>(t));
        }
    }
    ASSERT_EQ(writer->write_table(tablet0), common::E_OK);

    std::vector<MeasurementSchema*> schemas1;
    std::vector<ColumnCategory> cats1;
    schemas1.emplace_back(new MeasurementSchema("tag", TSDataType::STRING,
                                                TSEncoding::PLAIN,
                                                CompressionType::UNCOMPRESSED));
    cats1.emplace_back(ColumnCategory::TAG);
    schemas1.emplace_back(new MeasurementSchema("v1", TSDataType::INT64,
                                                TSEncoding::PLAIN,
                                                CompressionType::UNCOMPRESSED));
    cats1.emplace_back(ColumnCategory::FIELD);
    auto* schema1 = new TableSchema("table_b", schemas1, cats1);
    auto schema1_ptr = std::shared_ptr<TableSchema>(schema1);
    writer->register_table(schema1_ptr);

    storage::Tablet tablet1(
        schema1->get_table_name(), schema1->get_measurement_names(),
        schema1->get_data_types(), schema1->get_column_categories(), 24);
    for (int d = 0; d < 3; d++) {
        std::string dev = "b_dev" + std::to_string(d);
        for (int t = 0; t < 8; t++) {
            int row = d * 8 + t;
            tablet1.add_timestamp(row, static_cast<int64_t>(t));
            tablet1.add_value(row, "tag", dev.c_str());
            tablet1.add_value(row, "v1", static_cast<int64_t>(t));
        }
    }
    ASSERT_EQ(writer->write_table(tablet1), common::E_OK);

    ASSERT_EQ(writer->flush(), common::E_OK);
    ASSERT_EQ(writer->close(), common::E_OK);

    storage::TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), common::E_OK);

    auto meta_map = reader.get_timeseries_metadata();
    ASSERT_EQ(meta_map.size(), 5u);

    int table_a_count = 0;
    int table_b_count = 0;
    for (auto& entry : meta_map) {
        auto table_name = entry.first->get_table_name();
        if (table_name == "table_a") {
            table_a_count++;
            for (auto& ts : entry.second) {
                ASSERT_EQ(ts->get_statistic()->count_, 5);
            }
        } else if (table_name == "table_b") {
            table_b_count++;
            for (auto& ts : entry.second) {
                ASSERT_EQ(ts->get_statistic()->count_, 8);
            }
        }
    }
    ASSERT_EQ(table_a_count, 2);
    ASSERT_EQ(table_b_count, 3);

    ASSERT_EQ(reader.close(), common::E_OK);
    delete schema0;
}

TEST_F(TsFileTableReaderTest, DirectLookupSingleTagColumn) {
    std::vector<MeasurementSchema*> schemas;
    std::vector<ColumnCategory> categories;
    schemas.emplace_back(new MeasurementSchema("tag", TSDataType::STRING,
                                               TSEncoding::PLAIN,
                                               CompressionType::UNCOMPRESSED));
    categories.emplace_back(ColumnCategory::TAG);
    schemas.emplace_back(new MeasurementSchema("val", TSDataType::INT64,
                                               TSEncoding::PLAIN,
                                               CompressionType::UNCOMPRESSED));
    categories.emplace_back(ColumnCategory::FIELD);
    auto* table_schema =
        new TableSchema("single_tag_table", schemas, categories);
    auto writer =
        std::make_shared<TsFileTableWriter>(&write_file_, table_schema);

    int num_devices = 5;
    int points = 10;
    storage::Tablet tablet(
        table_schema->get_table_name(), table_schema->get_measurement_names(),
        table_schema->get_data_types(), table_schema->get_column_categories(),
        num_devices * points);
    for (int d = 0; d < num_devices; d++) {
        std::string dev_name = "dev" + std::to_string(d);
        for (int t = 0; t < points; t++) {
            int row = d * points + t;
            tablet.add_timestamp(row, static_cast<int64_t>(t));
            tablet.add_value(row, "tag", dev_name.c_str());
            tablet.add_value(row, "val", static_cast<int64_t>(d * 100 + t));
        }
    }
    ASSERT_EQ(writer->write_table(tablet), common::E_OK);
    ASSERT_EQ(writer->flush(), common::E_OK);
    ASSERT_EQ(writer->close(), common::E_OK);

    storage::TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), common::E_OK);

    ResultSet* tmp_result_set = nullptr;
    auto tag_filter = Expression::compare("tag", Expression::CompareOp::EQ,
                                          Expression::Literal::string("dev2"));
    std::vector<std::string> cols = {"tag", "val"};
    int ret = reader.query("single_tag_table", cols, 0, 1000000, tmp_result_set,
                           tag_filter.get(), nullptr);
    ASSERT_EQ(ret, common::E_OK);
    auto* table_result_set = (TableResultSet*)tmp_result_set;

    bool has_next = false;
    int64_t row_num = 0;
    while (IS_SUCC(table_result_set->next(has_next)) && has_next) {
        ASSERT_EQ(table_result_set->get_value<int64_t>(1), row_num % points);
        auto* tag_val = table_result_set->get_value<common::String*>(2);
        std::string expected_tag = "dev2";
        ASSERT_EQ(std::string(tag_val->buf_, tag_val->len_), expected_tag);
        ASSERT_EQ(table_result_set->get_value<int64_t>(3),
                  static_cast<int64_t>(200 + row_num));
        row_num++;
    }
    ASSERT_EQ(row_num, points);

    reader.destroy_query_data_set(table_result_set);
    ASSERT_EQ(reader.close(), common::E_OK);
    delete table_schema;
}

TEST_F(TsFileTableReaderTest, DirectLookupNonExistDevice) {
    std::vector<MeasurementSchema*> schemas;
    std::vector<ColumnCategory> categories;
    schemas.emplace_back(new MeasurementSchema("tag", TSDataType::STRING,
                                               TSEncoding::PLAIN,
                                               CompressionType::UNCOMPRESSED));
    categories.emplace_back(ColumnCategory::TAG);
    schemas.emplace_back(new MeasurementSchema("val", TSDataType::INT64,
                                               TSEncoding::PLAIN,
                                               CompressionType::UNCOMPRESSED));
    categories.emplace_back(ColumnCategory::FIELD);
    auto* table_schema =
        new TableSchema("single_tag_table", schemas, categories);
    auto writer =
        std::make_shared<TsFileTableWriter>(&write_file_, table_schema);

    storage::Tablet tablet(table_schema->get_table_name(),
                           table_schema->get_measurement_names(),
                           table_schema->get_data_types(),
                           table_schema->get_column_categories(), 5);
    for (int t = 0; t < 5; t++) {
        tablet.add_timestamp(t, static_cast<int64_t>(t));
        tablet.add_value(t, "tag", "existing_dev");
        tablet.add_value(t, "val", static_cast<int64_t>(t));
    }
    ASSERT_EQ(writer->write_table(tablet), common::E_OK);
    ASSERT_EQ(writer->flush(), common::E_OK);
    ASSERT_EQ(writer->close(), common::E_OK);

    storage::TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), common::E_OK);

    ResultSet* tmp_result_set = nullptr;
    auto tag_filter =
        Expression::compare("tag", Expression::CompareOp::EQ,
                            Expression::Literal::string("non_exist"));
    std::vector<std::string> cols = {"tag", "val"};
    int ret = reader.query("single_tag_table", cols, 0, 1000000, tmp_result_set,
                           tag_filter.get(), nullptr);
    ASSERT_EQ(ret, common::E_OK);
    auto* table_result_set = (TableResultSet*)tmp_result_set;

    bool has_next = false;
    int64_t row_num = 0;
    while (IS_SUCC(table_result_set->next(has_next)) && has_next) {
        row_num++;
    }
    ASSERT_EQ(row_num, 0);

    reader.destroy_query_data_set(table_result_set);
    ASSERT_EQ(reader.close(), common::E_OK);
    delete table_schema;
}

TEST_F(TsFileTableReaderTest, MultiTagColumnFilterOnSecondTag) {
    std::vector<MeasurementSchema*> schemas;
    std::vector<ColumnCategory> categories;
    schemas.emplace_back(new MeasurementSchema("region", TSDataType::STRING,
                                               TSEncoding::PLAIN,
                                               CompressionType::UNCOMPRESSED));
    categories.emplace_back(ColumnCategory::TAG);
    schemas.emplace_back(new MeasurementSchema("device", TSDataType::STRING,
                                               TSEncoding::PLAIN,
                                               CompressionType::UNCOMPRESSED));
    categories.emplace_back(ColumnCategory::TAG);
    schemas.emplace_back(new MeasurementSchema("val", TSDataType::INT64,
                                               TSEncoding::PLAIN,
                                               CompressionType::UNCOMPRESSED));
    categories.emplace_back(ColumnCategory::FIELD);
    auto* table_schema =
        new TableSchema("multi_tag_table", schemas, categories);
    auto writer =
        std::make_shared<TsFileTableWriter>(&write_file_, table_schema);

    struct DeviceData {
        std::string region;
        std::string device;
        int start;
        int count;
    };
    std::vector<DeviceData> devices = {
        {"north", "dev_a", 0, 5},
        {"north", "dev_b", 5, 5},
        {"south", "dev_c", 10, 5},
        {"east", "dev_d", 15, 5},
    };

    int total = 20;
    storage::Tablet tablet(table_schema->get_table_name(),
                           table_schema->get_measurement_names(),
                           table_schema->get_data_types(),
                           table_schema->get_column_categories(), total);
    int row = 0;
    for (auto& d : devices) {
        for (int t = 0; t < d.count; t++) {
            tablet.add_timestamp(row, static_cast<int64_t>(d.start + t));
            tablet.add_value(row, "region", d.region.c_str());
            tablet.add_value(row, "device", d.device.c_str());
            tablet.add_value(row, "val", static_cast<int64_t>(d.start + t));
            row++;
        }
    }
    ASSERT_EQ(writer->write_table(tablet), common::E_OK);
    ASSERT_EQ(writer->flush(), common::E_OK);
    ASSERT_EQ(writer->close(), common::E_OK);

    storage::TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), common::E_OK);

    ResultSet* tmp_result_set = nullptr;
    auto tag_filter = Expression::compare("device", Expression::CompareOp::EQ,
                                          Expression::Literal::string("dev_c"));
    std::vector<std::string> cols = {"region", "device", "val"};
    int ret = reader.query("multi_tag_table", cols, 0, 1000000, tmp_result_set,
                           tag_filter.get(), nullptr);
    ASSERT_EQ(ret, common::E_OK);
    auto* table_result_set = (TableResultSet*)tmp_result_set;

    bool has_next = false;
    int64_t row_num = 0;
    while (IS_SUCC(table_result_set->next(has_next)) && has_next) {
        row_num++;
    }
    ASSERT_EQ(row_num, 5);

    reader.destroy_query_data_set(table_result_set);
    ASSERT_EQ(reader.close(), common::E_OK);
    delete table_schema;
}

TEST_F(TsFileTableReaderTest,
       TagEqualityIncludesDevicesWithAndWithoutTrailingTag) {
    TableSchema schema("t", {{"site", STRING, ColumnCategory::TAG},
                             {"line", STRING, ColumnCategory::TAG},
                             {"v", INT64, ColumnCategory::FIELD}});
    {
        TsFileTableWriter writer(&write_file_, &schema);
        Tablet partial("t", {"site", "v"}, {STRING, INT64},
                       {ColumnCategory::TAG, ColumnCategory::FIELD}, 1);
        ASSERT_EQ(E_OK, partial.add_timestamp(0, 1));
        ASSERT_EQ(E_OK, partial.add_value(0, "site", "A"));
        ASSERT_EQ(E_OK, partial.add_value(0, "v", int64_t(101)));
        ASSERT_EQ(E_OK, writer.write_table(partial));

        Tablet full("t", schema.get_measurement_names(),
                    schema.get_data_types(), schema.get_column_categories(), 2);
        for (int i = 0; i < 2; ++i) {
            ASSERT_EQ(E_OK, full.add_timestamp(i, i + 2));
            ASSERT_EQ(E_OK, full.add_value(i, "site", i == 0 ? "A" : "C"));
            ASSERT_EQ(E_OK, full.add_value(i, "line", "B"));
            ASSERT_EQ(E_OK, full.add_value(i, "v", int64_t(102 + i)));
        }
        ASSERT_EQ(E_OK, writer.write_table(full));
        ASSERT_EQ(E_OK, writer.close());
    }

    TsFileReader reader;
    ASSERT_EQ(E_OK, reader.open(file_name_));
    auto site = Expression::compare("site", Expression::CompareOp::EQ,
                                    Expression::Literal::string("A"));
    auto line = Expression::compare("line", Expression::CompareOp::EQ,
                                    Expression::Literal::string("B"));
    std::shared_ptr<PreparedSeries> prepared;
    EXPECT_EQ(E_NOT_SUPPORT,
              reader.prepare_table_series("t", "v", site.get(), prepared));
    EXPECT_FALSE(prepared);
    ResultSet* rows = nullptr;
    ASSERT_EQ(E_OK, reader.queryByRow("t", {"v"}, 0, -1, rows, site.get()));
    std::vector<int64_t> values;
    bool more = false;
    int ret;
    while ((ret = rows->next(more)) == E_OK && more)
        values.push_back(rows->get_value<int64_t>(2));
    EXPECT_EQ(E_OK, ret);
    EXPECT_EQ((std::vector<int64_t>{101, 102}), values);
    reader.destroy_query_data_set(rows);
    auto complete = Expression::and_filter(std::move(site), std::move(line));
    EXPECT_EQ(E_OK,
              reader.prepare_table_series("t", "v", complete.get(), prepared));
    EXPECT_TRUE(prepared);
}

namespace {

struct AlignedTestValueSpec {
    std::string name;
    int64_t value;
    bool is_null;
    int row_count;

    AlignedTestValueSpec(const std::string& col_name, int64_t col_value,
                         bool col_is_null, int col_row_count = 1)
        : name(col_name),
          value(col_value),
          is_null(col_is_null),
          row_count(col_row_count) {}
};

void WriteTestAlignedChunkGroup(
    TsFileIOWriter& io, const std::shared_ptr<IDeviceID>& device,
    const std::vector<int64_t>& timestamps,
    const std::vector<AlignedTestValueSpec>& values) {
    ASSERT_EQ(E_OK, io.start_flush_chunk_group(device, true));
    const CompressionType time_codec = g_config_value_.time_compress_type_;
    const CompressionType value_codec =
        g_config_value_.default_compression_type_;
    if (!timestamps.empty()) {
        TimeChunkWriter times;
        std::string time_name;
        ASSERT_EQ(E_OK, times.init(time_name, TS_2DIFF, time_codec));
        for (int64_t ts : timestamps) {
            ASSERT_EQ(E_OK, times.write(ts));
        }
        ASSERT_EQ(E_OK, times.end_encode_chunk());
        ASSERT_EQ(E_OK, io.start_flush_chunk(times.get_chunk_data(), time_name,
                                             VECTOR, TS_2DIFF, time_codec, 1));
        ASSERT_EQ(E_OK, io.flush_chunk(times.get_chunk_data()));
        ASSERT_EQ(E_OK, io.end_flush_chunk(times.get_chunk_statistic()));
    }
    for (const auto& spec : values) {
        ValueChunkWriter writer;
        std::string col_name = spec.name;
        ASSERT_EQ(E_OK, writer.init(col_name, INT64, PLAIN, value_codec));
        const int64_t ts = timestamps.empty() ? 0 : timestamps.front();
        for (int r = 0; r < spec.row_count; ++r) {
            ASSERT_EQ(E_OK, writer.write(ts + r, spec.value, spec.is_null));
        }
        ASSERT_EQ(E_OK, writer.end_encode_chunk());
        ASSERT_EQ(E_OK, io.start_flush_chunk(writer.get_chunk_data(), col_name,
                                             INT64, PLAIN, value_codec, 1));
        ASSERT_EQ(E_OK, io.flush_chunk(writer.get_chunk_data()));
        ASSERT_EQ(E_OK, io.end_flush_chunk(writer.get_chunk_statistic()));
    }
    ASSERT_EQ(E_OK, io.end_flush_chunk_group(true));
}

struct ObservedRow {
    int64_t time;
    bool is_null;
    int64_t value;
    bool operator==(const ObservedRow& other) const {
        return time == other.time && is_null == other.is_null &&
               value == other.value;
    }
};

std::ostream& operator<<(std::ostream& os, const ObservedRow& row) {
    os << "(" << row.time << ", ";
    if (row.is_null) {
        os << "NULL";
    } else {
        os << row.value;
    }
    os << ")";
    return os;
}

int DrainTableQuery(TsFileReader& reader, const std::string& table_name,
                    const std::vector<std::string>& columns, int64_t start_time,
                    int64_t end_time, int batch_size,
                    const Expression* field_filter,
                    std::vector<ObservedRow>& observed_rows) {
    ResultSet* rows = nullptr;
    int rc = reader.query(table_name, columns, start_time, end_time, rows,
                          nullptr, field_filter, batch_size);
    if (rc != E_OK) {
        if (rows != nullptr) reader.destroy_query_data_set(rows);
        return rc;
    }
    if (rows == nullptr) return E_FILE_READ_ERR;
    bool more = false;
    while (rc == E_OK) {
        rc = rows->next(more);
        if (rc != E_OK || !more) break;
        if (batch_size == 0) {
            int64_t ts =
                rows->is_null("time") ? 0 : rows->get_value<int64_t>("time");
            bool is_null = rows->is_null(columns.front());
            int64_t val =
                is_null ? 0 : rows->get_value<int64_t>(columns.front());
            observed_rows.push_back({ts, is_null, val});
        } else {
            TsBlock* block = nullptr;
            rc = rows->get_next_tsblock(block);
            if (rc != E_OK) break;
            if (block != nullptr) {
                RowIterator it(block);
                while (it.has_next()) {
                    uint32_t len = 0;
                    bool ts_is_null = false;
                    bool val_is_null = false;
                    char* ts_data = it.read(0, &len, &ts_is_null);
                    char* val_data = it.read(1, &len, &val_is_null);
                    int64_t ts = 0;
                    if (!ts_is_null && ts_data != nullptr) {
                        std::memcpy(&ts, ts_data, sizeof(ts));
                    }
                    int64_t val = 0;
                    if (!val_is_null && val_data != nullptr) {
                        std::memcpy(&val, val_data, sizeof(val));
                    }
                    observed_rows.push_back(
                        {ts, val_is_null || val_data == nullptr, val});
                    it.next();
                }
            }
        }
    }
    reader.destroy_query_data_set(rows);
    return rc;
}

}  // namespace

TEST_F(TsFileTableReaderTest, AlignedMissingFirstValueChunkReportsError) {
    TsFileIOWriter io;
    ASSERT_EQ(E_OK, io.init(&write_file_));
    auto schema = std::make_shared<TableSchema>(
        "t",
        std::vector<ColumnSchema>{
            {"v", INT64, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
            {"missing", INT64, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD}});
    io.get_schema()->register_table_schema(schema);
    ASSERT_EQ(E_OK, io.start_file());

    std::string table = "t";
    std::vector<std::string*> id{&table};
    auto device = std::make_shared<StringArrayDeviceID>(id);
    // Group 1 has time 1 and omits value chunk "v".
    ASSERT_NO_FATAL_FAILURE(WriteTestAlignedChunkGroup(io, device, {1}, {}));
    // Group 2 has time 2 and the only value chunk for "v".
    ASSERT_NO_FATAL_FAILURE(
        WriteTestAlignedChunkGroup(io, device, {2}, {{"v", 20, false}}));
    ASSERT_EQ(E_OK, io.end_file());

    TsFileReader reader;
    ASSERT_EQ(E_OK, reader.open(file_name_));

    // Multi-column aligned path (row and batch modes) across every overlapping
    // time range must fail without emitting mispaired rows.
    for (int batch_size : {0, 16}) {
        for (const auto& range :
             std::vector<std::pair<int64_t, int64_t>>{{1, 2}, {2, 2}, {1, 1}}) {
            SCOPED_TRACE(::testing::Message()
                         << "batch=" << batch_size << " range=[" << range.first
                         << "," << range.second << "]");
            std::vector<ObservedRow> values;
            EXPECT_EQ(
                E_TSFILE_CORRUPTED,
                DrainTableQuery(reader, "t", {"v"}, range.first, range.second,
                                batch_size, nullptr, values));
            EXPECT_TRUE(values.empty());
        }
    }

    // Structured FIELD filter must also fail rather than match a mispaired row.
    auto eq_20 = Expression::compare("v", Expression::CompareOp::EQ,
                                     Expression::Literal::int64(20));
    {
        std::vector<ObservedRow> values;
        EXPECT_EQ(E_TSFILE_CORRUPTED, DrainTableQuery(reader, "t", {"v"}, 1, 2,
                                                      0, eq_20.get(), values));
        EXPECT_TRUE(values.empty());
    }

    // ResultSetIterator must report the lazy read failure through get_error()
    // instead of aborting in Debug or looking like clean EOF.
    {
        ResultSet* rows = nullptr;
        ASSERT_EQ(E_OK, reader.query("t", {"v"}, 1, 2, rows));
        ASSERT_NE(nullptr, rows);
        ResultSetIterator it = rows->iterator();
        EXPECT_EQ(E_OK, it.get_error());
        EXPECT_FALSE(it.hasNext());
        EXPECT_EQ(E_TSFILE_CORRUPTED, it.get_error());
        EXPECT_FALSE(it.hasNext());
        EXPECT_EQ(nullptr, it.next());
        EXPECT_EQ(E_TSFILE_CORRUPTED, it.get_error());
        reader.destroy_query_data_set(rows);
    }

    // queryByRow (with and without offset) must fail before yielding rows.
    for (int offset : {0, 1}) {
        SCOPED_TRACE(offset);
        ResultSet* rows = nullptr;
        int rc = reader.queryByRow("t", {"v"}, offset, -1, rows);
        bool more = false;
        int emitted = 0;
        while (rc == E_OK) {
            rc = rows->next(more);
            if (rc != E_OK || !more) break;
            ++emitted;
        }
        if (rows != nullptr) reader.destroy_query_data_set(rows);
        EXPECT_EQ(E_TSFILE_CORRUPTED, rc);
        EXPECT_EQ(0, emitted);
    }

    // Selecting an unwritten schema column disables the multi-column fast path
    // and enters the per-column aligned reader directly; every overlapping
    // range must still fail.
    for (const auto& range :
         std::vector<std::pair<int64_t, int64_t>>{{1, 2}, {2, 2}, {1, 1}}) {
        SCOPED_TRACE(::testing::Message() << "per-column range=[" << range.first
                                          << "," << range.second << "]");
        std::vector<ObservedRow> values;
        EXPECT_EQ(E_TSFILE_CORRUPTED,
                  DrainTableQuery(reader, "t", {"v", "missing"}, range.first,
                                  range.second, 0, nullptr, values));
        EXPECT_TRUE(values.empty());
    }

    // Direct single-column aligned scan (tree-view path) must also reject the
    // chunk-count mismatch instead of pairing by position or pruning via value
    // column statistics.
    for (const auto& range :
         std::vector<std::pair<int64_t, int64_t>>{{1, 2}, {2, 2}, {1, 1}}) {
        SCOPED_TRACE(::testing::Message() << "tree range=[" << range.first
                                          << "," << range.second << "]");
        std::vector<std::string> paths{"t.v"};
        ResultSet* rows = nullptr;
        int rc = reader.query(paths, range.first, range.second, rows);
        if (rows != nullptr) reader.destroy_query_data_set(rows);
        EXPECT_EQ(E_TSFILE_CORRUPTED, rc);
        EXPECT_EQ(nullptr, rows);
    }

    // Direct SSI allocation entry points (single- and multi-column) must also
    // reject the mismatch on [1, 1] without leaking iterators.
    {
        TsFileIOReader io_reader;
        ASSERT_EQ(E_OK, io_reader.init(file_name_));
        PageArena pa;
        pa.init(512, MOD_TSFILE_READER);
        TimeBetween range_1(1, 1, false);

        TsFileSeriesScanIterator* ssi = nullptr;
        EXPECT_EQ(E_TSFILE_CORRUPTED,
                  io_reader.alloc_ssi(device, "v", ssi, pa, &range_1));
        EXPECT_EQ(nullptr, ssi);

        TsFileSeriesScanIterator* multi_ssi = nullptr;
        EXPECT_EQ(
            E_TSFILE_CORRUPTED,
            io_reader.alloc_multi_ssi(device, {"v"}, multi_ssi, pa, &range_1));
        EXPECT_EQ(nullptr, multi_ssi);
        io_reader.reset();
    }

    ASSERT_EQ(E_OK, reader.close());
}

TEST_F(TsFileTableReaderTest, AlignedExtraValueChunkReportsError) {
    TsFileIOWriter io;
    ASSERT_EQ(E_OK, io.init(&write_file_));
    auto schema = std::make_shared<TableSchema>(
        "t",
        std::vector<ColumnSchema>{
            {"v", INT64, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
            {"missing", INT64, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD}});
    io.get_schema()->register_table_schema(schema);
    ASSERT_EQ(E_OK, io.start_file());

    std::string table = "t";
    std::vector<std::string*> id{&table};
    auto device = std::make_shared<StringArrayDeviceID>(id);
    // Group 1 has an extra value chunk at timestamp 0 without a time chunk;
    // Groups 2 and 3 have time chunks at 1 and 2 so multi-chunk time stats
    // cover [1, 2] while value stats cover [0, 2] (value > time).
    ASSERT_NO_FATAL_FAILURE(
        WriteTestAlignedChunkGroup(io, device, {}, {{"v", 5, false}}));
    ASSERT_NO_FATAL_FAILURE(
        WriteTestAlignedChunkGroup(io, device, {1}, {{"v", 10, false}}));
    ASSERT_NO_FATAL_FAILURE(
        WriteTestAlignedChunkGroup(io, device, {2}, {{"v", 20, false}}));
    ASSERT_EQ(E_OK, io.end_file());

    TsFileReader reader;
    ASSERT_EQ(E_OK, reader.open(file_name_));

    for (const auto& range :
         std::vector<std::pair<int64_t, int64_t>>{{1, 2}, {0, 0}}) {
        for (const auto& cols :
             std::vector<std::vector<std::string>>{{"v"}, {"v", "missing"}}) {
            SCOPED_TRACE(::testing::Message()
                         << "extra value table range=[" << range.first << ","
                         << range.second << "] cols=" << cols.size());
            std::vector<ObservedRow> values;
            EXPECT_EQ(E_TSFILE_CORRUPTED,
                      DrainTableQuery(reader, "t", cols, range.first,
                                      range.second, 0, nullptr, values));
            EXPECT_TRUE(values.empty());
        }

        SCOPED_TRACE(::testing::Message()
                     << "extra value tree range=[" << range.first << ","
                     << range.second << "]");
        std::vector<std::string> paths{"t.v"};
        ResultSet* rows = nullptr;
        int rc = reader.query(paths, range.first, range.second, rows);
        if (rows != nullptr) reader.destroy_query_data_set(rows);
        EXPECT_EQ(E_TSFILE_CORRUPTED, rc);
        EXPECT_EQ(nullptr, rows);
    }

    ASSERT_EQ(E_OK, reader.close());
}

TEST_F(TsFileTableReaderTest,
       AlignedAllNullFirstValueChunkReadsNormallyAndSiblingMismatchRejects) {
    TsFileIOWriter io;
    ASSERT_EQ(E_OK, io.init(&write_file_));
    auto schema = std::make_shared<TableSchema>(
        "t",
        std::vector<ColumnSchema>{
            {"v", INT64, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
            {"w", INT64, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
            {"missing", INT64, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD}});
    io.get_schema()->register_table_schema(schema);
    ASSERT_EQ(E_OK, io.start_file());

    std::string table = "t";
    std::vector<std::string*> id{&table};
    auto device = std::make_shared<StringArrayDeviceID>(id);
    // Group 1: time 1, all-NULL value chunk for "v", no chunk for "w".
    ASSERT_NO_FATAL_FAILURE(
        WriteTestAlignedChunkGroup(io, device, {1}, {{"v", 0, true}}));
    // Group 2: time 2, value chunks for both "v" (20) and "w" (200).
    ASSERT_NO_FATAL_FAILURE(WriteTestAlignedChunkGroup(
        io, device, {2}, {{"v", 20, false}, {"w", 200, false}}));
    ASSERT_EQ(E_OK, io.end_file());

    TsFileReader reader;
    ASSERT_EQ(E_OK, reader.open(file_name_));

    // "v" has one value chunk per time chunk, so [1, 2] returns both (1, NULL)
    // and (2, 20), and [2, 2] returns (2, 20), in row and batch modes.
    for (int batch_size : {0, 16}) {
        for (int64_t start : {1, 2}) {
            SCOPED_TRACE(::testing::Message()
                         << "batch=" << batch_size << " start=" << start);
            std::vector<ObservedRow> values;
            EXPECT_EQ(E_OK, DrainTableQuery(reader, "t", {"v"}, start, 2,
                                            batch_size, nullptr, values));
            if (start == 1) {
                EXPECT_EQ(
                    (std::vector<ObservedRow>{{1, true, 0}, {2, false, 20}}),
                    values);
            } else {
                EXPECT_EQ((std::vector<ObservedRow>{{2, false, 20}}), values);
            }
        }
    }

    // ResultSetIterator leaves get_error() as E_OK on normal EOF.
    {
        ResultSet* rows = nullptr;
        ASSERT_EQ(E_OK, reader.query("t", {"v"}, 1, 2, rows));
        ASSERT_NE(nullptr, rows);
        ResultSetIterator it = rows->iterator();
        ASSERT_TRUE(it.hasNext());
        RowRecord* first = it.next();
        ASSERT_NE(nullptr, first);
        EXPECT_EQ(1, first->get_field(0)->get_value<int64_t>());
        EXPECT_TRUE(first->get_field(1)->is_type(NULL_TYPE));
        ASSERT_TRUE(it.hasNext());
        RowRecord* second = it.next();
        ASSERT_NE(nullptr, second);
        EXPECT_EQ(2, second->get_field(0)->get_value<int64_t>());
        EXPECT_FALSE(second->get_field(1)->is_type(NULL_TYPE));
        EXPECT_EQ(20, second->get_field(1)->get_value<int64_t>());
        EXPECT_FALSE(it.hasNext());
        EXPECT_EQ(nullptr, it.next());
        EXPECT_EQ(E_OK, it.get_error());
        reader.destroy_query_data_set(rows);
    }

    // "v" paired with an unwritten column also succeeds when chunk counts
    // match.
    {
        std::vector<ObservedRow> values;
        EXPECT_EQ(E_OK, DrainTableQuery(reader, "t", {"v", "missing"}, 1, 2, 0,
                                        nullptr, values));
        EXPECT_EQ((std::vector<ObservedRow>{{1, true, 0}, {2, false, 20}}),
                  values);
    }

    // Selecting "v" alongside mismatched "w" must fail before emitting rows.
    {
        std::vector<ObservedRow> values;
        EXPECT_EQ(
            E_TSFILE_CORRUPTED,
            DrainTableQuery(reader, "t", {"v", "w"}, 1, 2, 0, nullptr, values));
        EXPECT_TRUE(values.empty());
    }

    // Tree-view queries on the same file: valid "v" still prunes [1, 1] as
    // empty, while selecting or filtering on mismatched "w" fails and cleans
    // up already allocated sibling iterators.
    {
        std::vector<std::string> valid_paths{"t.v"};
        ResultSet* rows = nullptr;
        ASSERT_EQ(E_OK, reader.query(valid_paths, 1, 1, rows));
        ASSERT_NE(nullptr, rows);
        bool more = true;
        EXPECT_EQ(E_OK, rows->next(more));
        EXPECT_FALSE(more);
        reader.destroy_query_data_set(rows);
    }
    for (const auto& range :
         std::vector<std::pair<int64_t, int64_t>>{{1, 2}, {1, 1}}) {
        SCOPED_TRACE(::testing::Message()
                     << "tree sibling range=[" << range.first << ","
                     << range.second << "]");
        std::vector<std::string> paths{"t.v", "t.w"};
        ResultSet* rows = nullptr;
        int rc = reader.query(paths, range.first, range.second, rows);
        if (rows != nullptr) reader.destroy_query_data_set(rows);
        EXPECT_EQ(E_TSFILE_CORRUPTED, rc);
        EXPECT_EQ(nullptr, rows);
    }
    {
        std::vector<Path> selected{Path("t.v")};
        Expression* pred = new Expression(SERIES_EXPR, Path("t.w"),
                                          new TimeBetween(1, 1, false));
        QueryExpression* qe = QueryExpression::create(selected, pred);
        ResultSet* rows = nullptr;
        int rc = reader.query(qe, rows);
        if (rows != nullptr) reader.destroy_query_data_set(rows);
        EXPECT_EQ(E_TSFILE_CORRUPTED, rc);
        EXPECT_EQ(nullptr, rows);
    }

    ASSERT_EQ(E_OK, reader.close());
}

TEST_F(TsFileTableReaderTest,
       AlignedMismatchedChunkCountsDefeatDenseOffsetAndAllNullShortcuts) {
    TsFileIOWriter io;
    ASSERT_EQ(E_OK, io.init(&write_file_));
    auto schema = std::make_shared<TableSchema>(
        "t",
        std::vector<ColumnSchema>{
            {"v", INT64, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
            {"all_null", INT64, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
            {"missing", INT64, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD}});
    io.get_schema()->register_table_schema(schema);
    ASSERT_EQ(E_OK, io.start_file());

    std::string table = "t";
    std::vector<std::string*> id{&table};
    auto device = std::make_shared<StringArrayDeviceID>(id);
    // Group 1 has 1 timestamp and no value chunks.
    ASSERT_NO_FATAL_FAILURE(WriteTestAlignedChunkGroup(io, device, {1}, {}));
    // Group 2 has 1 timestamp, a 2-point value chunk for "v" (total value
    // points == total time points == 2 despite chunk-count mismatch), and an
    // all-NULL value chunk for "all_null".
    ASSERT_NO_FATAL_FAILURE(WriteTestAlignedChunkGroup(
        io, device, {2}, {{"v", 20, false, 2}, {"all_null", 0, true, 1}}));
    ASSERT_EQ(E_OK, io.end_file());

    TsFileReader reader;
    ASSERT_EQ(E_OK, reader.open(file_name_));

    // OFFSET >= total time point count must not skip the mismatched device.
    {
        ResultSet* rows = nullptr;
        int rc = reader.queryByRow("t", {"v"}, 2, -1, rows);
        bool more = false;
        while (rc == E_OK) {
            rc = rows->next(more);
            if (rc != E_OK || !more) break;
        }
        if (rows != nullptr) reader.destroy_query_data_set(rows);
        EXPECT_EQ(E_TSFILE_CORRUPTED, rc);
    }

    // Per-column path must reject an all-NULL column whose chunk count differs
    // from the time column instead of skipping it via count_ == 0.
    {
        std::vector<ObservedRow> values;
        EXPECT_EQ(E_TSFILE_CORRUPTED,
                  DrainTableQuery(reader, "t", {"all_null", "missing"}, 1, 2, 0,
                                  nullptr, values));
        EXPECT_TRUE(values.empty());
    }

    ASSERT_EQ(E_OK, reader.close());
}
