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

#include "reader/prepared_series.h"

#include <gtest/gtest.h>
#include <sys/stat.h>

#include <algorithm>
#include <atomic>
#include <cstdio>
#include <cstring>
#include <limits>
#include <thread>
#include <vector>

#include "common/global.h"
#include "common/schema.h"
#include "common/tablet.h"
#include "file/local_random_access_read_file.h"
#include "file/write_file.h"
#include "reader/table_result_set.h"
#include "reader/tsfile_reader.h"
#include "writer/tsfile_table_writer.h"
#include "writer/tsfile_writer.h"

namespace storage {
namespace {

class PagePointGuard {
   public:
    explicit PagePointGuard(uint32_t page_points, uint32_t page_bytes = 0)
        : saved_(common::g_config_value_.page_writer_max_point_num_),
          saved_bytes_(common::g_config_value_.page_writer_max_memory_bytes_) {
        common::g_config_value_.page_writer_max_point_num_ = page_points;
        if (page_bytes != 0) {
            common::g_config_value_.page_writer_max_memory_bytes_ = page_bytes;
        }
    }
    ~PagePointGuard() {
        common::g_config_value_.page_writer_max_point_num_ = saved_;
        common::g_config_value_.page_writer_max_memory_bytes_ = saved_bytes_;
    }

   private:
    uint32_t saved_;
    uint32_t saved_bytes_;
};

class PreparedSeriesBatchTest : public ::testing::Test {
   protected:
    void SetUp() override {
        libtsfile_init();
        const auto* test_info =
            ::testing::UnitTest::GetInstance()->current_test_info();
        file_name_ = std::string("prepared_series_batch_test_") +
                     (test_info == nullptr ? "unknown" : test_info->name()) +
                     ".tsfile";
        std::replace(file_name_.begin(), file_name_.end(), '/', '_');
        std::remove(file_name_.c_str());
    }

    void TearDown() override {
        std::remove(file_name_.c_str());
        libtsfile_destroy();
    }

    void write_nullable_table() {
        PagePointGuard guard(10000);
        WriteFile write_file;
        int flags = O_WRONLY | O_CREAT | O_TRUNC;
#ifdef _WIN32
        flags |= O_BINARY;
#endif
        ASSERT_EQ(common::E_OK, write_file.create(file_name_, flags, 0666));

        std::vector<common::ColumnSchema> columns = {
            common::ColumnSchema("device", common::STRING,
                                 common::ColumnCategory::TAG),
            common::ColumnSchema("value", common::DOUBLE,
                                 common::ColumnCategory::FIELD),
            common::ColumnSchema("value2", common::DOUBLE,
                                 common::ColumnCategory::FIELD),
        };
        auto* schema = new TableSchema("weather", columns);
        TsFileTableWriter writer(&write_file, schema);
        Tablet tablet(
            "weather", {"device", "value", "value2"},
            {common::STRING, common::DOUBLE, common::DOUBLE},
            {common::ColumnCategory::TAG, common::ColumnCategory::FIELD,
             common::ColumnCategory::FIELD},
            70000);
        for (int row = 0; row < 70000; ++row) {
            tablet.add_timestamp(row, row);
            tablet.add_value(row, "device", "d0");
            if (row != 2 && row != 6) {
                tablet.add_value(row, "value", static_cast<double>(row));
            }
            if (row != 4 && row != 8) {
                tablet.add_value(row, "value2", static_cast<double>(row * 10));
            }
        }
        ASSERT_EQ(common::E_OK, writer.write_table(tablet));
        ASSERT_EQ(common::E_OK, writer.flush());
        ASSERT_EQ(common::E_OK, writer.close());
        delete schema;
    }

    std::string file_name_ = "prepared_series_batch_test.tsfile";
};

class NonAlignedPreparedSeriesOffsetTest
    : public PreparedSeriesBatchTest,
      public ::testing::WithParamInterface<uint32_t> {};

TEST_P(NonAlignedPreparedSeriesOffsetTest, AppliesRowOffset) {
    // Include pages larger than the 65536-row output block so the decoder
    // resumes an unfinished page on the next read.
    PagePointGuard guard(GetParam(), 16 * 1024 * 1024);
    const std::string device = "root.offset";
    const std::vector<std::string> names = {"boolean", "int32",  "int64",
                                            "float",   "double", "string"};
    const std::vector<common::TSDataType> types = {
        common::BOOLEAN, common::INT32,  common::INT64,
        common::FLOAT,   common::DOUBLE, common::STRING};
    auto schemas = std::make_shared<std::vector<MeasurementSchema>>();
    TsFileWriter writer;
    ASSERT_EQ(common::E_OK, writer.open(file_name_));
    for (size_t i = 0; i < names.size(); ++i) {
        schemas->emplace_back(names[i], types[i], common::PLAIN,
                              common::UNCOMPRESSED);
        ASSERT_EQ(common::E_OK,
                  writer.register_timeseries(device, schemas->back()));
    }
    // Flush halfway through to exercise both page and chunk skipping.
    for (int start : {0, 70000}) {
        Tablet tablet(device, schemas, 70000);
        for (int row = 0; row < 70000; ++row) {
            const int value = start + row;
            ASSERT_EQ(common::E_OK, tablet.add_timestamp(row, value));
            ASSERT_EQ(common::E_OK, tablet.add_value(row, 0u, value % 2 == 0));
            ASSERT_EQ(common::E_OK, tablet.add_value(row, 1u, int32_t(value)));
            ASSERT_EQ(common::E_OK, tablet.add_value(row, 2u, int64_t(value)));
            ASSERT_EQ(common::E_OK,
                      tablet.add_value(row, 3u, float(value) + 0.5f));
            ASSERT_EQ(common::E_OK,
                      tablet.add_value(row, 4u, double(value) + 0.5));
            const std::string text = std::to_string(value);
            ASSERT_EQ(common::E_OK, tablet.add_value(row, 5u, text.c_str()));
        }
        ASSERT_EQ(common::E_OK, writer.write_tablet(tablet));
        ASSERT_EQ(common::E_OK, writer.flush());
    }
    ASSERT_EQ(common::E_OK, writer.close());

    TsFileReader reader;
    ASSERT_EQ(common::E_OK, reader.open(file_name_));
    FileGeneration generation;
    generation.mapped_index_identity = 1;
    generation.file_id = 0;
    struct stat file_stat {};
    ASSERT_EQ(0, stat(file_name_.c_str(), &file_stat));
    generation.file_size = static_cast<uint64_t>(file_stat.st_size);
    generation.file_fingerprint = 0;

    struct Window {
        int64_t start;
        int64_t end;
        int offset;
        int limit;
    };
    const std::vector<Window> windows = {
        {0, 139999, 30, 10},     // Offset inside the first page.
        {0, 139999, 10003, 1},   // Output capacity below the decode batch size.
        {0, 139999, 70003, 7},   // Whole chunk plus a residual.
        {0, 139999, 13, 65537},  // Resumes decoding a large page.
        {0, 139999, 69995, 10},  // Window crossing a chunk boundary.
        {0, 139999, 139990, -1},  // Unlimited tail.
        {0, 139999, 140001, 5},   // Offset beyond the data.
        {99, 150, 5, 7},          // Count only rows passing the time filter.
        {99, 150, 60, 7},         // Offset beyond the filtered rows.
        {9998, 10005, 3, 4},      // Filter and offset crossing a page boundary.
        {0, 139999, 30, 0},
        {5000, 9999, 0, -1},      // Stops at the end of the first page.
        {0, 9999, 0, -1},         // Ends on a page edge (large pages).
        {10000, 10000, 0, -1},    // One row on a page boundary.
        {20000, 30000, 7, 100},   // Bounded range in the middle of a chunk.
        {69990, 70010, 0, -1},    // Across the chunk boundary.
        {139990, 139999, 0, -1},  // Tail of the last page.
    };
    auto metadata = reader.get_timeseries_metadata();
    ASSERT_EQ(1U, metadata.size());
    ASSERT_EQ(names.size(), metadata.begin()->second.size());
    for (const auto& device_entry : metadata) {
        for (const auto& index : device_entry.second) {
            auto* series_index = dynamic_cast<TimeseriesIndex*>(index.get());
            ASSERT_NE(nullptr, series_index);
            PreparedLocator locator;
            locator.layout = 0;
            locator.value_metadata_offset = series_index->get_metadata_offset();
            locator.value_metadata_length = series_index->get_metadata_length();
            std::shared_ptr<PreparedSeries> prepared;
            ASSERT_EQ(common::E_OK,
                      reader.prepare_series(generation, locator, prepared));
            for (const auto& window : windows) {
                SCOPED_TRACE(index->get_measurement_name().to_std_string());
                SCOPED_TRACE(window.offset);
                ResultSet* result = nullptr;
                ASSERT_EQ(
                    common::E_OK,
                    reader.query_prepared(prepared, window.start, window.end,
                                          window.offset, window.limit, result));
                auto* table = dynamic_cast<TableResultSet*>(result);
                ASSERT_NE(nullptr, table);
                const int available = std::max(
                    0, int(window.end - window.start + 1) - window.offset);
                const int expected_count =
                    window.limit < 0 ? available
                                     : std::min(available, window.limit);
                int count = 0;
                common::TsBlock* block = nullptr;
                int ret = common::E_OK;
                while ((ret = table->get_next_tsblock(block)) == common::E_OK) {
                    common::RowIterator rows(block);
                    while (rows.has_next()) {
                        const int64_t expected =
                            window.start + window.offset + count;
                        uint32_t len = 0;
                        bool is_null = false;
                        const char* time = rows.read(0, &len, &is_null);
                        ASSERT_FALSE(is_null);
                        ASSERT_EQ(expected,
                                  *reinterpret_cast<const int64_t*>(time));
                        const char* value = rows.read(1, &len, &is_null);
                        ASSERT_FALSE(is_null);
                        switch (index->get_data_type()) {
                            case common::BOOLEAN:
                                EXPECT_EQ(
                                    expected % 2 == 0,
                                    *reinterpret_cast<const bool*>(value));
                                break;
                            case common::INT32:
                                EXPECT_EQ(
                                    expected,
                                    *reinterpret_cast<const int32_t*>(value));
                                break;
                            case common::INT64:
                                EXPECT_EQ(
                                    expected,
                                    *reinterpret_cast<const int64_t*>(value));
                                break;
                            case common::FLOAT:
                                EXPECT_FLOAT_EQ(
                                    expected + 0.5f,
                                    *reinterpret_cast<const float*>(value));
                                break;
                            case common::DOUBLE:
                                EXPECT_DOUBLE_EQ(
                                    expected + 0.5,
                                    *reinterpret_cast<const double*>(value));
                                break;
                            case common::STRING:
                                EXPECT_EQ(std::to_string(expected),
                                          std::string(value, len));
                                break;
                            default:
                                FAIL() << "Unexpected type";
                        }
                        ++count;
                        rows.next();
                    }
                }
                EXPECT_EQ(common::E_NO_MORE_DATA, ret);
                EXPECT_EQ(expected_count, count);
                reader.destroy_query_data_set(result);
            }
        }
    }
    EXPECT_EQ(common::E_OK, reader.close());
}

INSTANTIATE_TEST_SUITE_P(PageSizes, NonAlignedPreparedSeriesOffsetTest,
                         ::testing::Values(10000U, 100000U));

TEST_F(PreparedSeriesBatchTest,
       PreparedQueryReturnsDirectTableResultSetBatches) {
    write_nullable_table();

    TsFileReader reader;
    ASSERT_EQ(common::E_OK, reader.open(file_name_));

    ResultSet* fixture_result = nullptr;
    ASSERT_EQ(common::E_OK, reader.query("weather", {"device", "value"}, 0,
                                         69999, fixture_result, 4096));
    auto* fixture_table = dynamic_cast<TableResultSet*>(fixture_result);
    ASSERT_NE(nullptr, fixture_table);
    uint32_t fixture_row_count = 0;
    common::TsBlock* fixture_block = nullptr;
    while (fixture_table->get_next_tsblock(fixture_block) == common::E_OK) {
        ASSERT_NE(nullptr, fixture_block);
        fixture_row_count += fixture_block->get_row_count();
    }
    EXPECT_EQ(70000U, fixture_row_count);
    reader.destroy_query_data_set(fixture_result);

    auto metadata = reader.get_timeseries_metadata();
    AlignedTimeseriesIndex* aligned = nullptr;
    for (const auto& device_entry : metadata) {
        for (const auto& index : device_entry.second) {
            auto* candidate =
                dynamic_cast<AlignedTimeseriesIndex*>(index.get());
            if (candidate != nullptr && candidate->value_ts_idx_ != nullptr &&
                candidate->value_ts_idx_->get_measurement_name()
                        .to_std_string() == "value") {
                aligned = candidate;
                break;
            }
        }
    }
    ASSERT_NE(nullptr, aligned);
    ASSERT_NE(nullptr, aligned->time_ts_idx_);
    ASSERT_NE(nullptr, aligned->value_ts_idx_);

    FileGeneration generation;
    generation.mapped_index_identity = 1;
    generation.file_id = 0;
    struct stat file_stat {};
    ASSERT_EQ(0, stat(file_name_.c_str(), &file_stat));
    generation.file_size = static_cast<uint64_t>(file_stat.st_size);
    generation.file_fingerprint = 0;

    PreparedLocator locator;
    locator.locator_id = 0;
    locator.layout = 1;
    locator.flags = 1;
    locator.value_metadata_offset =
        aligned->value_ts_idx_->get_metadata_offset();
    locator.value_metadata_length =
        aligned->value_ts_idx_->get_metadata_length();
    locator.time_metadata_offset = aligned->time_ts_idx_->get_metadata_offset();
    locator.time_metadata_length = aligned->time_ts_idx_->get_metadata_length();

    std::shared_ptr<PreparedSeries> prepared;
    ASSERT_EQ(common::E_OK,
              reader.prepare_series(generation, locator, prepared));
    ASSERT_NE(nullptr, prepared);
    auto* prepared_aligned =
        dynamic_cast<AlignedTimeseriesIndex*>(prepared->index());
    ASSERT_NE(nullptr, prepared_aligned);
    ASSERT_NE(nullptr, prepared_aligned->time_ts_idx_);
    ASSERT_NE(nullptr, prepared_aligned->value_ts_idx_);
    EXPECT_EQ(70000,
              prepared_aligned->time_ts_idx_->get_statistic()->get_count());
    EXPECT_EQ(aligned->time_ts_idx_->get_chunk_meta_list()->size(),
              prepared_aligned->time_ts_idx_->get_chunk_meta_list()->size());

    ResultSet* result = nullptr;
    ASSERT_EQ(common::E_OK,
              reader.query_prepared(prepared, 0, 9, 1, 7, result));
    auto* table_result = dynamic_cast<TableResultSet*>(result);
    ASSERT_NE(nullptr, table_result);

    std::vector<int64_t> timestamps;
    std::vector<double> values;
    std::vector<bool> nulls;
    int block_count = 0;
    common::TsBlock* block = nullptr;
    int ret = common::E_OK;
    while ((ret = table_result->get_next_tsblock(block)) == common::E_OK) {
        ASSERT_NE(nullptr, block);
        ++block_count;
        common::RowIterator rows(block);
        while (rows.has_next()) {
            uint32_t len = 0;
            bool is_null = false;
            const char* timestamp = rows.read(0, &len, &is_null);
            ASSERT_FALSE(is_null);
            timestamps.push_back(*reinterpret_cast<const int64_t*>(timestamp));

            const char* value = rows.read(1, &len, &is_null);
            nulls.push_back(is_null);
            values.push_back(is_null ? 0.0
                                     : *reinterpret_cast<const double*>(value));
            rows.next();
        }
    }
    EXPECT_EQ(common::E_NO_MORE_DATA, ret);
    EXPECT_EQ(1, block_count);
    ASSERT_EQ(7U, timestamps.size());
    for (int64_t index = 0; index < 7; ++index) {
        EXPECT_EQ(index + 1, timestamps[index]);
        const bool expected_null = index + 1 == 2 || index + 1 == 6;
        EXPECT_EQ(expected_null, nulls[index]);
        if (!expected_null) {
            EXPECT_DOUBLE_EQ(static_cast<double>(index + 1), values[index]);
        }
    }
    reader.destroy_query_data_set(result);

    ResultSet* multi_batch = nullptr;
    ASSERT_EQ(common::E_OK,
              reader.query_prepared(prepared, 0, 69999, 0, 65537, multi_batch));
    auto* multi_batch_table = dynamic_cast<TableResultSet*>(multi_batch);
    ASSERT_NE(nullptr, multi_batch_table);
    uint32_t multi_batch_rows = 0;
    uint32_t multi_batch_count = 0;
    block = nullptr;
    while (multi_batch_table->get_next_tsblock(block) == common::E_OK) {
        ASSERT_NE(nullptr, block);
        ++multi_batch_count;
        multi_batch_rows += block->get_row_count();
    }
    EXPECT_GT(multi_batch_count, 1U);
    EXPECT_EQ(65537U, multi_batch_rows);
    reader.destroy_query_data_set(multi_batch);

    ResultSet* empty = nullptr;
    ASSERT_EQ(common::E_OK,
              reader.query_prepared(prepared, 200000, 100000, 0, -1, empty));
    auto* empty_table = dynamic_cast<TableResultSet*>(empty);
    ASSERT_NE(nullptr, empty_table);
    block = nullptr;
    EXPECT_EQ(common::E_NO_MORE_DATA, empty_table->get_next_tsblock(block));
    EXPECT_EQ(nullptr, block);
    reader.destroy_query_data_set(empty);
    EXPECT_EQ(common::E_OK, reader.close());
}

TEST_F(PreparedSeriesBatchTest,
       MultiPreparedQuerySharesAlignedTimeAxisAndPreservesColumnOrder) {
    write_nullable_table();

    TsFileReader reader;
    ASSERT_EQ(common::E_OK, reader.open(file_name_));
    auto metadata = reader.get_timeseries_metadata();
    AlignedTimeseriesIndex* value_index = nullptr;
    AlignedTimeseriesIndex* value2_index = nullptr;
    for (const auto& device_entry : metadata) {
        for (const auto& index : device_entry.second) {
            auto* aligned = dynamic_cast<AlignedTimeseriesIndex*>(index.get());
            if (aligned == nullptr || aligned->value_ts_idx_ == nullptr) {
                continue;
            }
            const std::string name =
                aligned->value_ts_idx_->get_measurement_name().to_std_string();
            if (name == "value") {
                value_index = aligned;
            } else if (name == "value2") {
                value2_index = aligned;
            }
        }
    }
    ASSERT_NE(nullptr, value_index);
    ASSERT_NE(nullptr, value2_index);

    FileGeneration generation;
    generation.mapped_index_identity = 1;
    generation.file_id = 0;
    struct stat file_stat {};
    ASSERT_EQ(0, stat(file_name_.c_str(), &file_stat));
    generation.file_size = static_cast<uint64_t>(file_stat.st_size);

    auto prepare = [&](uint32_t locator_id, AlignedTimeseriesIndex* aligned,
                       const std::shared_ptr<PreparedSeries>& time_owner) {
        PreparedLocator locator;
        locator.locator_id = locator_id;
        locator.layout = 1;
        locator.flags = 1;
        locator.value_metadata_offset =
            aligned->value_ts_idx_->get_metadata_offset();
        locator.value_metadata_length =
            aligned->value_ts_idx_->get_metadata_length();
        locator.time_metadata_offset =
            aligned->time_ts_idx_->get_metadata_offset();
        locator.time_metadata_length =
            aligned->time_ts_idx_->get_metadata_length();
        std::shared_ptr<PreparedSeries> result;
        EXPECT_EQ(common::E_OK,
                  time_owner == nullptr
                      ? reader.prepare_series(generation, locator, result)
                      : reader.prepare_series(generation, locator, time_owner,
                                              result));
        return result;
    };

    std::shared_ptr<PreparedSeries> prepared_value =
        prepare(0, value_index, nullptr);
    std::shared_ptr<PreparedSeries> prepared_value2 =
        prepare(1, value2_index, prepared_value);
    ASSERT_NE(nullptr, prepared_value);
    ASSERT_NE(nullptr, prepared_value2);
    auto* first_aligned =
        dynamic_cast<AlignedTimeseriesIndex*>(prepared_value->index());
    auto* second_aligned =
        dynamic_cast<AlignedTimeseriesIndex*>(prepared_value2->index());
    ASSERT_NE(nullptr, first_aligned);
    ASSERT_NE(nullptr, second_aligned);
    EXPECT_EQ(first_aligned->time_ts_idx_, second_aligned->time_ts_idx_);

    ResultSet* result = nullptr;
    ASSERT_EQ(common::E_OK,
              reader.query_prepared_multi({prepared_value2, prepared_value}, 0,
                                          9, 0, -1, result));
    auto* table_result = dynamic_cast<TableResultSet*>(result);
    ASSERT_NE(nullptr, table_result);
    auto result_metadata = table_result->get_metadata();
    ASSERT_NE(nullptr, result_metadata);
    EXPECT_EQ("time", result_metadata->get_column_name(1));
    EXPECT_EQ("value2", result_metadata->get_column_name(2));
    EXPECT_EQ("value", result_metadata->get_column_name(3));

    uint32_t row = 0;
    common::TsBlock* block = nullptr;
    while (table_result->get_next_tsblock(block) == common::E_OK) {
        ASSERT_NE(nullptr, block);
        common::RowIterator rows(block);
        while (rows.has_next()) {
            uint32_t len = 0;
            bool is_null = false;
            const char* timestamp = rows.read(0, &len, &is_null);
            ASSERT_FALSE(is_null);
            ASSERT_EQ(row, *reinterpret_cast<const int64_t*>(timestamp));

            const char* value2 = rows.read(1, &len, &is_null);
            EXPECT_EQ(row == 4 || row == 8, is_null);
            if (!is_null) {
                EXPECT_DOUBLE_EQ(static_cast<double>(row * 10),
                                 *reinterpret_cast<const double*>(value2));
            }

            const char* value = rows.read(2, &len, &is_null);
            EXPECT_EQ(row == 2 || row == 6, is_null);
            if (!is_null) {
                EXPECT_DOUBLE_EQ(static_cast<double>(row),
                                 *reinterpret_cast<const double*>(value));
            }
            ++row;
            rows.next();
        }
    }
    EXPECT_EQ(10U, row);
    reader.destroy_query_data_set(result);

    ResultSet* empty_multi = nullptr;
    ASSERT_EQ(common::E_OK,
              reader.query_prepared_multi({prepared_value2, prepared_value}, 9,
                                          0, 0, -1, empty_multi));
    auto* empty_multi_table = dynamic_cast<TableResultSet*>(empty_multi);
    ASSERT_NE(nullptr, empty_multi_table);
    block = nullptr;
    EXPECT_EQ(common::E_NO_MORE_DATA,
              empty_multi_table->get_next_tsblock(block));
    EXPECT_EQ(nullptr, block);
    reader.destroy_query_data_set(empty_multi);
    EXPECT_EQ(common::E_OK, reader.close());
}

// A prepared multi-column query without a time bound uses a TimeBetween
// spanning the full int64 range.  The chunk reader recognises it while
// building the page plan (the prepared path pushes OFFSET down), returns every
// row of a boundary page without evaluating the predicate row by row, and
// still consumes OFFSET from the retained rows.
TEST_F(PreparedSeriesBatchTest, MultiPreparedUnboundedTimeFilterWithOffset) {
    constexpr int kRows = 30;
    constexpr int kRowsPerChunk = 10;
    // The page limit keeps every chunk to a single page, which carries no
    // page statistics; such pages are BOUNDARY pages, the case where the
    // unbounded shortcut has to skip the per-row predicate itself.
    PagePointGuard guard(kRowsPerChunk);
    {
        WriteFile write_file;
        int flags = O_WRONLY | O_CREAT | O_TRUNC;
#ifdef _WIN32
        flags |= O_BINARY;
#endif
        ASSERT_EQ(common::E_OK, write_file.create(file_name_, flags, 0666));
        std::vector<common::ColumnSchema> columns = {
            common::ColumnSchema("device", common::STRING,
                                 common::ColumnCategory::TAG),
            common::ColumnSchema("value", common::DOUBLE,
                                 common::ColumnCategory::FIELD),
            common::ColumnSchema("value2", common::DOUBLE,
                                 common::ColumnCategory::FIELD),
        };
        TableSchema schema("weather", columns);
        TsFileTableWriter writer(&write_file, &schema);
        for (int chunk = 0; chunk < kRows / kRowsPerChunk; ++chunk) {
            Tablet tablet(
                "weather", {"device", "value", "value2"},
                {common::STRING, common::DOUBLE, common::DOUBLE},
                {common::ColumnCategory::TAG, common::ColumnCategory::FIELD,
                 common::ColumnCategory::FIELD},
                kRowsPerChunk);
            for (int row = 0; row < kRowsPerChunk; ++row) {
                const int time = chunk * kRowsPerChunk + row;
                ASSERT_EQ(common::E_OK, tablet.add_timestamp(row, time));
                ASSERT_EQ(common::E_OK, tablet.add_value(row, "device", "d0"));
                ASSERT_EQ(
                    common::E_OK,
                    tablet.add_value(row, "value", static_cast<double>(time)));
                ASSERT_EQ(common::E_OK,
                          tablet.add_value(row, "value2",
                                           static_cast<double>(time * 10)));
            }
            ASSERT_EQ(common::E_OK, writer.write_table(tablet));
            ASSERT_EQ(common::E_OK, writer.flush());
        }
        ASSERT_EQ(common::E_OK, writer.close());
    }

    TsFileReader reader;
    ASSERT_EQ(common::E_OK, reader.open(file_name_));
    std::shared_ptr<PreparedSeries> prepared_value;
    std::shared_ptr<PreparedSeries> prepared_value2;
    auto metadata = reader.get_timeseries_metadata();
    FileGeneration generation;
    generation.mapped_index_identity = 1;
    generation.file_id = 0;
    struct stat file_stat {};
    ASSERT_EQ(0, stat(file_name_.c_str(), &file_stat));
    generation.file_size = static_cast<uint64_t>(file_stat.st_size);
    for (const auto& device_entry : metadata) {
        for (const auto& index : device_entry.second) {
            auto* aligned = dynamic_cast<AlignedTimeseriesIndex*>(index.get());
            if (aligned == nullptr || aligned->value_ts_idx_ == nullptr) {
                continue;
            }
            const std::string name =
                aligned->value_ts_idx_->get_measurement_name().to_std_string();
            PreparedLocator locator;
            locator.locator_id = name == "value" ? 0 : 1;
            locator.layout = 1;
            locator.flags = 1;
            locator.value_metadata_offset =
                aligned->value_ts_idx_->get_metadata_offset();
            locator.value_metadata_length =
                aligned->value_ts_idx_->get_metadata_length();
            locator.time_metadata_offset =
                aligned->time_ts_idx_->get_metadata_offset();
            locator.time_metadata_length =
                aligned->time_ts_idx_->get_metadata_length();
            if (name == "value") {
                ASSERT_EQ(
                    common::E_OK,
                    reader.prepare_series(generation, locator, prepared_value));
            } else if (name == "value2") {
                ASSERT_EQ(common::E_OK,
                          reader.prepare_series(generation, locator,
                                                prepared_value2));
            }
        }
    }
    ASSERT_NE(nullptr, prepared_value);
    ASSERT_NE(nullptr, prepared_value2);

    auto collect = [&](int64_t start_time, int64_t end_time, int offset,
                       int limit) {
        ResultSet* result = nullptr;
        EXPECT_EQ(common::E_OK,
                  reader.query_prepared_multi({prepared_value2, prepared_value},
                                              start_time, end_time, offset,
                                              limit, result));
        if (result == nullptr) {
            ADD_FAILURE() << "query_prepared_multi returned no result set";
            return std::vector<int64_t>();
        }
        auto* table_result = dynamic_cast<TableResultSet*>(result);
        if (table_result == nullptr) {
            ADD_FAILURE() << "query_prepared_multi returned a non-table result";
            reader.destroy_query_data_set(result);
            return std::vector<int64_t>();
        }
        std::vector<int64_t> times;
        common::TsBlock* block = nullptr;
        while (table_result->get_next_tsblock(block) == common::E_OK) {
            common::RowIterator rows(block);
            while (rows.has_next()) {
                uint32_t len = 0;
                bool is_null = false;
                // Values are copied out instead of reinterpret_cast'ing the
                // returned buffer: the row data has no alignment guarantee.
                const char* timestamp = rows.read(0, &len, &is_null);
                EXPECT_FALSE(is_null);
                int64_t time = 0;
                std::memcpy(&time, timestamp, sizeof(time));
                times.push_back(time);
                const char* value2_buf = rows.read(1, &len, &is_null);
                EXPECT_FALSE(is_null);
                double value2 = 0.0;
                std::memcpy(&value2, value2_buf, sizeof(value2));
                EXPECT_DOUBLE_EQ(time * 10.0, value2);
                const char* value_buf = rows.read(2, &len, &is_null);
                EXPECT_FALSE(is_null);
                double value = 0.0;
                std::memcpy(&value, value_buf, sizeof(value));
                EXPECT_DOUBLE_EQ(static_cast<double>(time), value);
                rows.next();
            }
            block = nullptr;
        }
        reader.destroy_query_data_set(result);
        return times;
    };

    std::vector<int64_t> all_rows;
    for (int row = 0; row < kRows; ++row) all_rows.push_back(row);

    const int64_t min_time = std::numeric_limits<int64_t>::min();
    const int64_t max_time = std::numeric_limits<int64_t>::max();
    std::vector<int64_t> in_window;
    for (int row = 5; row <= 22; ++row) in_window.push_back(row);

    // Exercise both decode paths: with the worker pool the page plan is
    // built and decoded in parallel (the planner's prefilled times must be
    // reused by the workers); without it the plan is decoded lazily, which is
    // where the planner's times are handed to decode_page_lazy().
    const bool saved_parallel = common::g_config_value_.parallel_read_enabled_;
    for (bool parallel : {true, false}) {
        SCOPED_TRACE(::testing::Message() << "parallel=" << parallel);
        common::g_config_value_.parallel_read_enabled_ = parallel;

        EXPECT_EQ(collect(min_time, max_time, 0, -1), all_rows);
        for (int offset : {1, 3, 4, 5, 17, 28, 29, 30}) {
            SCOPED_TRACE(::testing::Message() << "offset=" << offset);
            const std::vector<int64_t> expected(all_rows.begin() + offset,
                                                all_rows.end());
            EXPECT_EQ(collect(min_time, max_time, offset, -1), expected);
        }

        EXPECT_EQ(collect(5, 22, 0, -1), in_window);
        const std::vector<int64_t> offset_in_window(in_window.begin() + 6,
                                                    in_window.begin() + 10);
        EXPECT_EQ(collect(5, 22, 6, 4), offset_in_window);
        const std::vector<int64_t> tail_in_window(in_window.begin() + 10,
                                                  in_window.end());
        EXPECT_EQ(collect(5, 22, 10, -1), tail_in_window);
        EXPECT_TRUE(collect(100, 200, 0, -1).empty());
    }
    common::g_config_value_.parallel_read_enabled_ = saved_parallel;

    EXPECT_EQ(common::E_OK, reader.close());
}

// Multi-column prepared reads with a row limit decode the page plan lazily
// instead of pre-decoding every planned page. Whatever the decode strategy
// (worker pool of one or several threads, or no pool), the rows, nulls and
// values must equal the ones that were written.
TEST_F(PreparedSeriesBatchTest, MultiPreparedOffsetLimitAcrossPagesAndChunks) {
    constexpr int kChunkRows = 25000;
    constexpr int kChunks = 2;
    constexpr int kRows = kChunkRows * kChunks;
    constexpr int kPageRows = 4000;
    PagePointGuard guard(kPageRows);
    auto value_is_null = [](int64_t t) { return t % 97 == 5; };
    auto value2_is_null = [](int64_t t) { return t % 89 == 7; };
    {
        WriteFile write_file;
        int flags = O_WRONLY | O_CREAT | O_TRUNC;
#ifdef _WIN32
        flags |= O_BINARY;
#endif
        ASSERT_EQ(common::E_OK, write_file.create(file_name_, flags, 0666));
        std::vector<common::ColumnSchema> columns = {
            common::ColumnSchema("device", common::STRING,
                                 common::ColumnCategory::TAG),
            common::ColumnSchema("value", common::DOUBLE,
                                 common::ColumnCategory::FIELD),
            common::ColumnSchema("value2", common::INT64,
                                 common::ColumnCategory::FIELD),
        };
        TableSchema schema("weather", columns);
        TsFileTableWriter writer(&write_file, &schema);
        for (int chunk = 0; chunk < kChunks; ++chunk) {
            Tablet tablet(
                "weather", {"device", "value", "value2"},
                {common::STRING, common::DOUBLE, common::INT64},
                {common::ColumnCategory::TAG, common::ColumnCategory::FIELD,
                 common::ColumnCategory::FIELD},
                kChunkRows);
            for (int row = 0; row < kChunkRows; ++row) {
                const int64_t t =
                    static_cast<int64_t>(chunk) * kChunkRows + row;
                ASSERT_EQ(common::E_OK, tablet.add_timestamp(row, t));
                ASSERT_EQ(common::E_OK, tablet.add_value(row, "device", "d0"));
                if (!value_is_null(t)) {
                    ASSERT_EQ(common::E_OK,
                              tablet.add_value(row, "value",
                                               static_cast<double>(t) + 0.5));
                }
                if (!value2_is_null(t)) {
                    ASSERT_EQ(common::E_OK,
                              tablet.add_value(row, "value2", t * 10));
                }
            }
            ASSERT_EQ(common::E_OK, writer.write_table(tablet));
            ASSERT_EQ(common::E_OK, writer.flush());
        }
        ASSERT_EQ(common::E_OK, writer.close());
    }

    TsFileReader reader;
    ASSERT_EQ(common::E_OK, reader.open(file_name_));
    FileGeneration generation;
    generation.mapped_index_identity = 1;
    generation.file_id = 0;
    struct stat file_stat {};
    ASSERT_EQ(0, stat(file_name_.c_str(), &file_stat));
    generation.file_size = static_cast<uint64_t>(file_stat.st_size);
    std::shared_ptr<PreparedSeries> prepared_value;
    std::shared_ptr<PreparedSeries> prepared_value2;
    for (const auto& device_entry : reader.get_timeseries_metadata()) {
        for (const auto& index : device_entry.second) {
            auto* aligned = dynamic_cast<AlignedTimeseriesIndex*>(index.get());
            if (aligned == nullptr || aligned->value_ts_idx_ == nullptr) {
                continue;
            }
            const std::string name =
                aligned->value_ts_idx_->get_measurement_name().to_std_string();
            PreparedLocator locator;
            locator.locator_id = name == "value" ? 0 : 1;
            locator.layout = 1;
            locator.flags = 1;
            locator.value_metadata_offset =
                aligned->value_ts_idx_->get_metadata_offset();
            locator.value_metadata_length =
                aligned->value_ts_idx_->get_metadata_length();
            locator.time_metadata_offset =
                aligned->time_ts_idx_->get_metadata_offset();
            locator.time_metadata_length =
                aligned->time_ts_idx_->get_metadata_length();
            auto& slot = name == "value" ? prepared_value : prepared_value2;
            ASSERT_EQ(common::E_OK,
                      reader.prepare_series(generation, locator, slot));
        }
    }
    ASSERT_NE(nullptr, prepared_value);
    ASSERT_NE(nullptr, prepared_value2);

    struct Window {
        int64_t start;
        int64_t end;
        int offset;
        int limit;
    };
    const int64_t min_time = std::numeric_limits<int64_t>::min();
    const int64_t max_time = std::numeric_limits<int64_t>::max();
    const std::vector<Window> windows = {
        {min_time, max_time, 0, -1},
        {min_time, max_time, 5, 10},       // inside the first page
        {min_time, max_time, 3999, 2},     // across a page boundary
        {min_time, max_time, 4000, 100},   // starts on a page boundary
        {min_time, max_time, 24995, 10},   // across the chunk boundary
        {min_time, max_time, 25000, 7},    // starts on the chunk boundary
        {min_time, max_time, 100, 20000},  // limit spans several pages
        {min_time, max_time, 100, 30000},  // limit spans the whole chunk
        {min_time, max_time, 49990, 100},  // limit exceeds the data
        {min_time, max_time, 50000, 5},    // offset at the end
        {min_time, max_time, 60000, 5},    // offset past the end
        {min_time, max_time, 7, 0},        // limit 0
        {min_time, max_time, 7, 1},        // limit 1
        {min_time, max_time, 0, 4001},     // one row past a page
        {0, 3999, 0, -1},                  // ends on a page's last row
        {4000, 7999, 0, 2},                // starts on a page's first row
        {3990, 4010, 5, 10},               // window across a page boundary
        {24000, 26000, 100, 1500},         // window across the chunk
        {10, 60000, 49000, 5000},          // bounded range, tail offset
        {60000, 70000, 0, -1},             // entirely after the data
        {100, 50, 0, -1},                  // inverted range
        {100, 100, 0, -1},                 // one row
        {100, 100, 1, -1},                 // one row, offset consumes it
    };

    // Expected rows come from the generator, not from another read path.
    auto expected_times = [&](const Window& w) {
        std::vector<int64_t> times;
        const int64_t first = std::max<int64_t>(w.start, 0);
        const int64_t last = std::min<int64_t>(w.end, kRows - 1);
        for (int64_t t = first; t <= last; ++t) times.push_back(t);
        if (w.offset >= static_cast<int>(times.size()))
            return std::vector<int64_t>();
        times.erase(times.begin(), times.begin() + w.offset);
        if (w.limit >= 0 && w.limit < static_cast<int>(times.size())) {
            times.resize(w.limit);
        }
        return times;
    };

    auto run = [&](const Window& w, uint32_t block_rows) {
        ResultSet* result = nullptr;
        EXPECT_EQ(common::E_OK,
                  reader.query_prepared_multi({prepared_value, prepared_value2},
                                              w.start, w.end, w.offset, w.limit,
                                              result, block_rows));
        std::vector<int64_t> times;
        auto* table_result = dynamic_cast<TableResultSet*>(result);
        if (table_result == nullptr) {
            ADD_FAILURE() << "no table result";
            reader.destroy_query_data_set(result);
            return times;
        }
        common::TsBlock* block = nullptr;
        int ret = common::E_OK;
        while ((ret = table_result->get_next_tsblock(block)) == common::E_OK) {
            if (block_rows != 0) {
                EXPECT_LE(block->get_row_count(), block_rows);
            }
            common::RowIterator rows(block);
            while (rows.has_next()) {
                uint32_t len = 0;
                bool is_null = false;
                const char* time_buf = rows.read(0, &len, &is_null);
                EXPECT_FALSE(is_null);
                int64_t t = 0;
                std::memcpy(&t, time_buf, sizeof(t));
                times.push_back(t);
                const char* value_buf = rows.read(1, &len, &is_null);
                EXPECT_EQ(value_is_null(t), is_null) << "time " << t;
                if (!is_null) {
                    double value = 0.0;
                    std::memcpy(&value, value_buf, sizeof(value));
                    EXPECT_DOUBLE_EQ(static_cast<double>(t) + 0.5, value);
                }
                const char* value2_buf = rows.read(2, &len, &is_null);
                EXPECT_EQ(value2_is_null(t), is_null) << "time " << t;
                if (!is_null) {
                    int64_t value2 = 0;
                    std::memcpy(&value2, value2_buf, sizeof(value2));
                    EXPECT_EQ(t * 10, value2);
                }
                rows.next();
            }
            block = nullptr;
        }
        EXPECT_EQ(common::E_NO_MORE_DATA, ret);
        reader.destroy_query_data_set(result);
        return times;
    };

    // Worker pool of one thread, of several threads, and no pool at all.
    struct Mode {
        bool parallel;
        int threads;
    };
    const int saved_threads = common::g_config_value_.thread_count_;
    const bool saved_parallel = common::g_config_value_.parallel_read_enabled_;
    for (const Mode& mode : {Mode{true, 1}, Mode{true, 4}, Mode{false, 1}}) {
        ASSERT_EQ(common::E_OK, common::set_thread_count(mode.threads));
        common::g_config_value_.parallel_read_enabled_ = mode.parallel;
        for (uint32_t block_rows : {0u, 700u, 4096u}) {
            for (const Window& w : windows) {
                SCOPED_TRACE(::testing::Message()
                             << "parallel=" << mode.parallel << " threads="
                             << mode.threads << " block_rows=" << block_rows
                             << " range=[" << w.start << "," << w.end
                             << "] offset=" << w.offset
                             << " limit=" << w.limit);
                EXPECT_EQ(expected_times(w), run(w, block_rows));
            }
        }
    }
    common::g_config_value_.parallel_read_enabled_ = saved_parallel;
    ASSERT_EQ(common::E_OK, common::set_thread_count(saved_threads));
    EXPECT_EQ(common::E_OK, reader.close());
}

// A time range that ends before the last page of a chunk must not drop rows
// or leave a later chunk unread: readers stop scanning a chunk once a page
// starts past the range. Compare every read path (regular table query,
// prepared single column, prepared multi column) against the generator for
// ranges before, inside, between and after the pages of a two-chunk series.
TEST_F(PreparedSeriesBatchTest, TimeRangeEndingBeforeLastPageReturnsAllRows) {
    constexpr int kChunkRows = 25000;
    constexpr int kChunks = 2;
    constexpr int kRows = kChunkRows * kChunks;
    constexpr int kPageRows = 4000;
    PagePointGuard guard(kPageRows);
    auto value_is_null = [](int64_t t) { return t % 97 == 5; };
    auto value2_is_null = [](int64_t t) { return t % 89 == 7; };
    {
        WriteFile write_file;
        int flags = O_WRONLY | O_CREAT | O_TRUNC;
#ifdef _WIN32
        flags |= O_BINARY;
#endif
        ASSERT_EQ(common::E_OK, write_file.create(file_name_, flags, 0666));
        std::vector<common::ColumnSchema> columns = {
            common::ColumnSchema("device", common::STRING,
                                 common::ColumnCategory::TAG),
            common::ColumnSchema("value", common::DOUBLE,
                                 common::ColumnCategory::FIELD),
            common::ColumnSchema("value2", common::INT64,
                                 common::ColumnCategory::FIELD),
        };
        TableSchema schema("weather", columns);
        TsFileTableWriter writer(&write_file, &schema);
        for (int chunk = 0; chunk < kChunks; ++chunk) {
            Tablet tablet(
                "weather", {"device", "value", "value2"},
                {common::STRING, common::DOUBLE, common::INT64},
                {common::ColumnCategory::TAG, common::ColumnCategory::FIELD,
                 common::ColumnCategory::FIELD},
                kChunkRows);
            for (int row = 0; row < kChunkRows; ++row) {
                const int64_t t =
                    static_cast<int64_t>(chunk) * kChunkRows + row;
                ASSERT_EQ(common::E_OK, tablet.add_timestamp(row, t));
                ASSERT_EQ(common::E_OK, tablet.add_value(row, "device", "d0"));
                if (!value_is_null(t)) {
                    ASSERT_EQ(common::E_OK,
                              tablet.add_value(row, "value",
                                               static_cast<double>(t) + 0.5));
                }
                if (!value2_is_null(t)) {
                    ASSERT_EQ(common::E_OK,
                              tablet.add_value(row, "value2", t * 10));
                }
            }
            ASSERT_EQ(common::E_OK, writer.write_table(tablet));
            ASSERT_EQ(common::E_OK, writer.flush());
        }
        ASSERT_EQ(common::E_OK, writer.close());
    }

    TsFileReader reader;
    ASSERT_EQ(common::E_OK, reader.open(file_name_));
    auto tag = Expression::compare("device", Expression::CompareOp::EQ,
                                   Expression::Literal::string("d0"));
    std::shared_ptr<PreparedSeries> prepared_value;
    std::shared_ptr<PreparedSeries> prepared_value2;
    ASSERT_EQ(common::E_OK, reader.prepare_table_series(
                                "weather", "value", tag.get(), prepared_value));
    ASSERT_EQ(common::E_OK,
              reader.prepare_table_series("weather", "value2", tag.get(),
                                          prepared_value2));

    struct Range {
        int64_t start;
        int64_t end;
        int offset;
        int limit;
    };
    const std::vector<Range> ranges = {
        {-100, -1, 0, -1},          // before the data
        {-100, 0, 0, -1},           // first row only
        {0, 3999, 0, -1},           // exactly the first page
        {0, 4000, 0, -1},           // one row into the second page
        {4000, 4000, 0, -1},        // first row of a page
        {3999, 4000, 0, -1},        // across a page boundary
        {8100, 8200, 0, -1},        // inside one page
        {8100, 8200, 10, 20},       // inside one page, with offset/limit
        {0, 11999, 7, 100},         // ends on a page's last row
        {12000, 12000, 0, -1},      // starts on a later page
        {20000, 24999, 0, -1},      // last pages of the first chunk
        {24990, 25010, 0, -1},      // across the chunk boundary
        {24990, 25010, 5, 10},      // across the chunk boundary, offset/limit
        {25000, 25000, 0, -1},      // first row of the second chunk
        {26000, 30000, 100, 2000},  // inside the second chunk
        {49999, 70000, 0, -1},      // last row and beyond
        {50000, 70000, 0, -1},      // entirely after the data
        {0, 49999, 0, -1},          // the whole series
        {0, 49999, 48000, -1},      // tail through offset
        {10, 5, 0, -1},             // inverted range
    };

    auto expected_times = [&](const Range& r) {
        std::vector<int64_t> times;
        const int64_t first = std::max<int64_t>(r.start, 0);
        const int64_t last = std::min<int64_t>(r.end, kRows - 1);
        for (int64_t t = first; t <= last; ++t) times.push_back(t);
        if (r.offset >= static_cast<int>(times.size())) {
            return std::vector<int64_t>();
        }
        times.erase(times.begin(), times.begin() + r.offset);
        if (r.limit >= 0 && r.limit < static_cast<int>(times.size())) {
            times.resize(r.limit);
        }
        return times;
    };

    // Reads every block of `result`, checking each value against the
    // generator; `columns` is the number of value columns (1 or 2).
    auto drain = [&](ResultSet* result, int columns) {
        std::vector<int64_t> times;
        auto* table_result = dynamic_cast<TableResultSet*>(result);
        if (table_result == nullptr) {
            ADD_FAILURE() << "no table result";
            return times;
        }
        common::TsBlock* block = nullptr;
        int ret = common::E_OK;
        while ((ret = table_result->get_next_tsblock(block)) == common::E_OK) {
            common::RowIterator rows(block);
            while (rows.has_next()) {
                uint32_t len = 0;
                bool is_null = false;
                const char* time_buf = rows.read(0, &len, &is_null);
                EXPECT_FALSE(is_null);
                int64_t t = 0;
                std::memcpy(&t, time_buf, sizeof(t));
                times.push_back(t);
                const char* value_buf = rows.read(1, &len, &is_null);
                EXPECT_EQ(value_is_null(t), is_null) << "time " << t;
                if (!is_null) {
                    double value = 0.0;
                    std::memcpy(&value, value_buf, sizeof(value));
                    EXPECT_DOUBLE_EQ(static_cast<double>(t) + 0.5, value);
                }
                if (columns > 1) {
                    const char* value2_buf = rows.read(2, &len, &is_null);
                    EXPECT_EQ(value2_is_null(t), is_null) << "time " << t;
                    if (!is_null) {
                        int64_t value2 = 0;
                        std::memcpy(&value2, value2_buf, sizeof(value2));
                        EXPECT_EQ(t * 10, value2);
                    }
                }
                rows.next();
            }
            block = nullptr;
        }
        EXPECT_EQ(common::E_NO_MORE_DATA, ret);
        return times;
    };

    struct Mode {
        bool parallel;
        int threads;
    };
    const int saved_threads = common::g_config_value_.thread_count_;
    const bool saved_parallel = common::g_config_value_.parallel_read_enabled_;
    for (const Mode& mode : {Mode{true, 1}, Mode{true, 4}, Mode{false, 1}}) {
        ASSERT_EQ(common::E_OK, common::set_thread_count(mode.threads));
        common::g_config_value_.parallel_read_enabled_ = mode.parallel;
        for (const Range& r : ranges) {
            SCOPED_TRACE(::testing::Message()
                         << "parallel=" << mode.parallel
                         << " threads=" << mode.threads << " range=[" << r.start
                         << "," << r.end << "] offset=" << r.offset
                         << " limit=" << r.limit);
            const std::vector<int64_t> expected = expected_times(r);
            for (uint32_t block_rows : {0u, 1000u, 4096u}) {
                SCOPED_TRACE(::testing::Message()
                             << "block_rows=" << block_rows);
                ResultSet* result = nullptr;
                ASSERT_EQ(common::E_OK,
                          reader.query_prepared(prepared_value, r.start, r.end,
                                                r.offset, r.limit, result,
                                                block_rows));
                EXPECT_EQ(expected, drain(result, 1));
                reader.destroy_query_data_set(result);

                result = nullptr;
                ASSERT_EQ(common::E_OK,
                          reader.query_prepared_multi(
                              {prepared_value, prepared_value2}, r.start, r.end,
                              r.offset, r.limit, result, block_rows));
                EXPECT_EQ(expected, drain(result, 2));
                reader.destroy_query_data_set(result);
            }
            if (r.offset == 0 && r.limit < 0) {
                // The regular table query (no offset/limit) reads one block of
                // up to batch_size rows at a time.
                for (int batch_size : {1000, 4096}) {
                    ResultSet* result = nullptr;
                    ASSERT_EQ(
                        common::E_OK,
                        reader.query("weather", {"value"}, r.start, r.end,
                                     result, tag.get(), nullptr, batch_size));
                    EXPECT_EQ(expected, drain(result, 1));
                    reader.destroy_query_data_set(result);
                }
            }
        }
    }
    common::g_config_value_.parallel_read_enabled_ = saved_parallel;
    ASSERT_EQ(common::E_OK, common::set_thread_count(saved_threads));
    EXPECT_EQ(common::E_OK, reader.close());
}

// Counts the value-page reads issued by a reader.  The files read through it
// hold two PLAIN, UNCOMPRESSED INT64 columns without NULLs, so a full value
// page is a 4-byte row count, a 500-byte bitmap and 4,000 8-byte values.  Time
// pages (TS_2DIFF) and page header reads never have that size.
class ValuePageCountingReadFile : public RandomAccessReadFile {
   public:
    static constexpr int32_t kValuePageBytes = 4 + 500 + 4000 * 8;

    struct Counters {
        std::atomic<int> value_pages{0};
        std::atomic<int> value_pages_on_caller{0};
        std::thread::id caller = std::this_thread::get_id();
    };

    explicit ValuePageCountingReadFile(std::shared_ptr<Counters> counters)
        : counters_(std::move(counters)) {}

    int open(const std::string& path) { return file_.open(path); }
    bool is_opened() const override { return file_.is_opened(); }
    int64_t file_size() const override { return file_.file_size(); }
    const std::string& file_path() const override { return file_.file_path(); }
    int generation(uint64_t& size, uint64_t& fingerprint) const override {
        return file_.generation(size, fingerprint);
    }
    int read(int64_t offset, char* buffer, int32_t size,
             int32_t& read_size) override {
        if (size == kValuePageBytes) {
            ++counters_->value_pages;
            if (std::this_thread::get_id() == counters_->caller) {
                ++counters_->value_pages_on_caller;
            }
        }
        return file_.read(offset, buffer, size, read_size);
    }
    void close() override { file_.close(); }

   private:
    LocalRandomAccessReadFile file_;
    std::shared_ptr<Counters> counters_;
};

constexpr int32_t ValuePageCountingReadFile::kValuePageBytes;

// Restores the read configuration a test overrides.
class ReadConfigGuard {
   public:
    ReadConfigGuard()
        : parallel_(common::g_config_value_.parallel_read_enabled_),
          cache_(common::g_config_value_.read_cache_enabled_),
          threads_(common::g_config_value_.thread_count_) {}
    ~ReadConfigGuard() {
        common::g_config_value_.parallel_read_enabled_ = parallel_;
        common::g_config_value_.read_cache_enabled_ = cache_;
        common::set_thread_count(threads_);
    }

   private:
    bool parallel_;
    bool cache_;
    int threads_;
};

// Two-column limited prepared reads over chunks of 4,000-row pages, with the
// number of value pages each read fetched.
class PreparedSeriesPageReadTest : public PreparedSeriesBatchTest {
   protected:
    static constexpr int kPageRows = 4000;
    static constexpr int kChunkRows = 5 * kPageRows;

    void write_chunks(int chunks) {
        PagePointGuard guard(kPageRows);
        WriteFile write_file;
        int flags = O_WRONLY | O_CREAT | O_TRUNC;
#ifdef _WIN32
        flags |= O_BINARY;
#endif
        ASSERT_EQ(common::E_OK, write_file.create(file_name_, flags, 0666));
        std::vector<common::ColumnSchema> columns = {
            common::ColumnSchema("device", common::STRING,
                                 common::ColumnCategory::TAG),
            common::ColumnSchema("value", common::INT64, common::UNCOMPRESSED,
                                 common::PLAIN, common::ColumnCategory::FIELD),
            common::ColumnSchema("value2", common::INT64, common::UNCOMPRESSED,
                                 common::PLAIN, common::ColumnCategory::FIELD),
        };
        TableSchema schema("weather", columns);
        TsFileTableWriter writer(&write_file, &schema);
        for (int chunk = 0; chunk < chunks; ++chunk) {
            Tablet tablet(
                "weather", {"device", "value", "value2"},
                {common::STRING, common::INT64, common::INT64},
                {common::ColumnCategory::TAG, common::ColumnCategory::FIELD,
                 common::ColumnCategory::FIELD},
                kChunkRows);
            for (int row = 0; row < kChunkRows; ++row) {
                const int64_t t =
                    static_cast<int64_t>(chunk) * kChunkRows + row;
                ASSERT_EQ(common::E_OK, tablet.add_timestamp(row, t));
                ASSERT_EQ(common::E_OK, tablet.add_value(row, "device", "d0"));
                ASSERT_EQ(common::E_OK, tablet.add_value(row, "value", t));
                ASSERT_EQ(common::E_OK,
                          tablet.add_value(row, "value2", t * 10));
            }
            ASSERT_EQ(common::E_OK, writer.write_table(tablet));
            ASSERT_EQ(common::E_OK, writer.flush());
        }
        ASSERT_EQ(common::E_OK, writer.close());
    }

    // Reads `limit` rows from offset 0 (all rows when negative), checks every
    // returned row and leaves the value-page counts in `counters`.
    void read_rows(
        int limit, uint32_t block_rows, int total_rows,
        std::shared_ptr<ValuePageCountingReadFile::Counters>& counters) {
        counters = std::make_shared<ValuePageCountingReadFile::Counters>();
        std::unique_ptr<ValuePageCountingReadFile> file(
            new ValuePageCountingReadFile(counters));
        ASSERT_EQ(common::E_OK, file->open(file_name_));
        TsFileReader reader;
        ASSERT_EQ(common::E_OK, reader.open(std::move(file)));

        FileGeneration generation;
        generation.mapped_index_identity = 1;
        generation.file_id = 0;
        struct stat file_stat {};
        ASSERT_EQ(0, stat(file_name_.c_str(), &file_stat));
        generation.file_size = static_cast<uint64_t>(file_stat.st_size);
        std::shared_ptr<PreparedSeries> prepared_value;
        std::shared_ptr<PreparedSeries> prepared_value2;
        for (const auto& device_entry : reader.get_timeseries_metadata()) {
            for (const auto& index : device_entry.second) {
                auto* aligned =
                    dynamic_cast<AlignedTimeseriesIndex*>(index.get());
                if (aligned == nullptr || aligned->value_ts_idx_ == nullptr) {
                    continue;
                }
                const std::string name =
                    aligned->value_ts_idx_->get_measurement_name()
                        .to_std_string();
                PreparedLocator locator;
                locator.locator_id = name == "value" ? 0 : 1;
                locator.layout = 1;
                locator.flags = 1;
                locator.value_metadata_offset =
                    aligned->value_ts_idx_->get_metadata_offset();
                locator.value_metadata_length =
                    aligned->value_ts_idx_->get_metadata_length();
                locator.time_metadata_offset =
                    aligned->time_ts_idx_->get_metadata_offset();
                locator.time_metadata_length =
                    aligned->time_ts_idx_->get_metadata_length();
                auto& slot = name == "value" ? prepared_value : prepared_value2;
                ASSERT_EQ(common::E_OK,
                          reader.prepare_series(generation, locator, slot));
            }
        }
        ASSERT_NE(nullptr, prepared_value);
        ASSERT_NE(nullptr, prepared_value2);

        ResultSet* result = nullptr;
        ASSERT_EQ(common::E_OK, reader.query_prepared_multi(
                                    {prepared_value, prepared_value2},
                                    std::numeric_limits<int64_t>::min(),
                                    std::numeric_limits<int64_t>::max(), 0,
                                    limit, result, block_rows));
        auto* table = dynamic_cast<TableResultSet*>(result);
        ASSERT_NE(nullptr, table);
        int64_t rows = 0;
        common::TsBlock* block = nullptr;
        int ret = common::E_OK;
        while ((ret = table->get_next_tsblock(block)) == common::E_OK) {
            ASSERT_NE(nullptr, block);
            common::RowIterator iterator(block);
            while (iterator.has_next()) {
                uint32_t len = 0;
                bool null = false;
                int64_t t = 0;
                int64_t value = 0;
                int64_t value2 = 0;
                char* buf = iterator.read(0, &len, &null);
                ASSERT_FALSE(null);
                std::memcpy(&t, buf, sizeof(t));
                buf = iterator.read(1, &len, &null);
                ASSERT_FALSE(null);
                std::memcpy(&value, buf, sizeof(value));
                buf = iterator.read(2, &len, &null);
                ASSERT_FALSE(null);
                std::memcpy(&value2, buf, sizeof(value2));
                ASSERT_EQ(rows, t);
                ASSERT_EQ(t, value);
                ASSERT_EQ(t * 10, value2);
                ++rows;
                iterator.next();
            }
            block = nullptr;
        }
        EXPECT_EQ(common::E_NO_MORE_DATA, ret);
        EXPECT_EQ(limit < 0 ? total_rows : limit, rows);
        reader.destroy_query_data_set(result);
        EXPECT_EQ(common::E_OK, reader.close());
    }
};

constexpr int PreparedSeriesPageReadTest::kPageRows;
constexpr int PreparedSeriesPageReadTest::kChunkRows;

#ifdef ENABLE_THREADS
// A limited read must not fetch value pages past the last row it returns: not
// when the block fills exactly at a page boundary, and not when a block is
// refilled from the next chunk.
TEST_F(PreparedSeriesPageReadTest, LimitReadsOnlyNeededValuePages) {
    write_chunks(2);
    ReadConfigGuard config;
    ASSERT_EQ(common::E_OK, common::set_thread_count(4));
    common::g_config_value_.parallel_read_enabled_ = true;
    common::g_config_value_.read_cache_enabled_ = false;

    struct Case {
        int limit;
        uint32_t block_rows;
        int value_pages;  // for both columns together
    };
    const Case cases[] = {
        {-1, 0, 20},                    // every page of both chunks
        {kPageRows - 1, 0, 2},          // inside the first page
        {kPageRows, 0, 2},              // ends on a page boundary
        {kPageRows + 1, 0, 4},          // one row into the second page
        {2 * kPageRows, kPageRows, 4},  // blocks that end on page ends
        {kChunkRows, 0, 10},            // ends on the chunk boundary
        {kChunkRows + 1, 0, 12},        // one row into the second chunk
        {kChunkRows + 1, kChunkRows, 12},
    };
    for (const Case& c : cases) {
        SCOPED_TRACE(::testing::Message()
                     << "limit=" << c.limit << " block_rows=" << c.block_rows);
        std::shared_ptr<ValuePageCountingReadFile::Counters> counters;
        ASSERT_NO_FATAL_FAILURE(
            read_rows(c.limit, c.block_rows, 2 * kChunkRows, counters));
        EXPECT_EQ(c.value_pages, counters->value_pages.load());
    }
}

// Lazy, single-threaded decoding only saves work when whole pages at the end of
// the plan are not needed.  A limit that reaches the last planned page needs
// every page, so the value pages must still be decoded on the worker pool.
TEST_F(PreparedSeriesPageReadTest, LimitReachingLastPageDecodesInParallel) {
    write_chunks(1);
    ReadConfigGuard config;
    ASSERT_EQ(common::E_OK, common::set_thread_count(4));
    common::g_config_value_.parallel_read_enabled_ = true;
    common::g_config_value_.read_cache_enabled_ = false;

    struct Case {
        int limit;
        int value_pages;
        int value_pages_on_caller;
    };
    const Case cases[] = {
        {kChunkRows - 1, 10, 0},              // skips one row
        {kChunkRows - kPageRows + 1, 10, 0},  // one row of the last page
        {kChunkRows - kPageRows, 8, 8},       // last page not needed
    };
    for (const Case& c : cases) {
        SCOPED_TRACE(::testing::Message() << "limit=" << c.limit);
        std::shared_ptr<ValuePageCountingReadFile::Counters> counters;
        ASSERT_NO_FATAL_FAILURE(read_rows(c.limit, 0, kChunkRows, counters));
        EXPECT_EQ(c.value_pages, counters->value_pages.load());
        EXPECT_EQ(c.value_pages_on_caller,
                  counters->value_pages_on_caller.load());
    }
}
#endif  // ENABLE_THREADS

}  // namespace
}  // namespace storage
