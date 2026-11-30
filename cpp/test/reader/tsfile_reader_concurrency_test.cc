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

// Concurrency tests for a single TsFileReader shared by several threads.
//
// A TsFileReader owns one file source and a small set of executors; the result
// sets it hands out borrow those objects while they are iterated.  These tests
// drive tree queries, table queries (row and batch mode) and metadata calls
// from many threads on the same reader instance, verify the complete result
// values and cover the lifetime edges: a result set that outlives a second
// query with a different batch size, repeated open/close cycles, and error
// paths followed by a successful query from another thread.  Under
// ThreadSanitizer/AddressSanitizer the same tests exposed the unsynchronized
// access to the reader's shared state.

#include <fcntl.h>
#include <gtest/gtest.h>
#include <sys/stat.h>

#include <atomic>
#include <cstring>
#include <memory>
#include <mutex>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "common/config/config.h"
#include "common/record.h"
#include "common/schema.h"
#include "common/tablet.h"
#include "file/write_file.h"
#include "reader/expression.h"
#include "reader/filter/tag_filter.h"
#include "reader/filter/time_filter.h"
#include "reader/filter/time_operator.h"
#include "reader/prepared_series.h"
#include "reader/table_result_set.h"
#include "reader/tsfile_reader.h"
#include "writer/tsfile_table_writer.h"
#include "writer/tsfile_writer.h"

using namespace storage;
using namespace common;

namespace {

constexpr int kTreeDevices = 4;
constexpr int kTreeRows = 2000;
constexpr int kTableDevices = 4;
constexpr int kTableRows = 1500;
constexpr int kThreads = 8;
constexpr int kIterations = 8;

const char* const kMeasurement = "temperature";
const char* const kTagName = "id0";
const char* const kField0 = "s0";
const char* const kField1 = "s1";

std::string TreeDevice(int device) {
    return "root.sg.d" + std::to_string(device);
}

std::string TreePath(int device) {
    return TreeDevice(device) + "." + kMeasurement;
}

int32_t TreeValue(int device, int64_t time) {
    return static_cast<int32_t>(device * 10000 + time);
}

std::string TableName() { return "concurrency_table"; }

// s0 encodes the device and the row time; s1 is its negation.  Both fields let
// a reader verify that every row came from the right device and timestamp.
int64_t TableValue(int device, int64_t time) {
    return static_cast<int64_t>(device) * 100000 + time;
}

std::string TableTag(int device) { return "device" + std::to_string(device); }

// Collects failures from worker threads without touching gtest from a
// non-main thread.
class ErrorCollector {
   public:
    void Fail(const std::string& message) {
        error_count_.fetch_add(1);
        std::lock_guard<std::mutex> lock(mutex_);
        if (messages_.size() < 16) {
            messages_.push_back(message);
        }
    }

    int ErrorCount() const { return error_count_.load(); }

    std::string JoinMessages() const {
        std::lock_guard<std::mutex> lock(mutex_);
        std::string joined;
        for (const auto& message : messages_) {
            joined += message;
            joined += '\n';
        }
        return joined;
    }

   private:
    std::atomic<int> error_count_{0};
    mutable std::mutex mutex_;
    std::vector<std::string> messages_;
};

// Holds every worker until all of them have been created, so the threads
// really enter the reader at the same time.
void WaitForStart(std::atomic<int>* ready, const std::atomic<bool>* go) {
    ready->fetch_add(1);
    while (!go->load()) {
        std::this_thread::yield();
    }
}

std::string RandomName(int length) {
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

}  // namespace

class TsFileReaderConcurrencyTest : public ::testing::Test {
   protected:
    void SetUp() override {
        saved_config_ = g_config_value_;
        libtsfile_init();
        tree_file_ =
            "tsfile_reader_concurrency_tree_" + RandomName(10) + ".tsfile";
        table_file_ =
            "tsfile_reader_concurrency_table_" + RandomName(10) + ".tsfile";
        remove(tree_file_.c_str());
        remove(table_file_.c_str());
        ASSERT_NO_FATAL_FAILURE(WriteTreeFile());
        ASSERT_NO_FATAL_FAILURE(WriteTableFile());
    }

    void TearDown() override {
        remove(tree_file_.c_str());
        remove(table_file_.c_str());
        g_config_value_ = saved_config_;
        libtsfile_destroy();
    }

    void WriteTreeFile() {
        TsFileWriter writer;
        int flags = O_WRONLY | O_CREAT | O_TRUNC;
#ifdef _WIN32
        flags |= O_BINARY;
#endif
        ASSERT_EQ(writer.open(tree_file_, flags, 0666), E_OK);
        for (int device = 0; device < kTreeDevices; ++device) {
            ASSERT_EQ(
                writer.register_timeseries(
                    TreeDevice(device), MeasurementSchema(kMeasurement, INT32,
                                                          PLAIN, UNCOMPRESSED)),
                E_OK);
            for (int64_t time = 0; time < kTreeRows; ++time) {
                TsRecord record(time, TreeDevice(device));
                record.add_point(kMeasurement, TreeValue(device, time));
                ASSERT_EQ(writer.write_record(record), E_OK);
            }
        }
        ASSERT_EQ(writer.flush(), E_OK);
        ASSERT_EQ(writer.close(), E_OK);
    }

    std::unique_ptr<TableSchema> MakeTableSchema() {
        std::vector<MeasurementSchema*> schemas;
        std::vector<ColumnCategory> categories;
        schemas.emplace_back(
            new MeasurementSchema(kTagName, STRING, PLAIN, UNCOMPRESSED));
        categories.emplace_back(ColumnCategory::TAG);
        schemas.emplace_back(
            new MeasurementSchema(kField0, INT64, PLAIN, UNCOMPRESSED));
        categories.emplace_back(ColumnCategory::FIELD);
        schemas.emplace_back(
            new MeasurementSchema(kField1, INT64, PLAIN, UNCOMPRESSED));
        categories.emplace_back(ColumnCategory::FIELD);
        // The schema takes ownership of the MeasurementSchema objects.
        return std::unique_ptr<TableSchema>(
            new TableSchema(TableName(), schemas, categories));
    }

    void WriteTableFile() {
        std::unique_ptr<TableSchema> schema = MakeTableSchema();
        int flags = O_WRONLY | O_CREAT | O_TRUNC;
#ifdef _WIN32
        flags |= O_BINARY;
#endif
        WriteFile write_file;
        ASSERT_EQ(write_file.create(table_file_, flags, 0666), E_OK);
        {
            TsFileTableWriter writer(&write_file, schema.get());
            ASSERT_EQ(writer.get_error(), E_OK);
            Tablet tablet(
                schema->get_table_name(), schema->get_measurement_names(),
                schema->get_data_types(), schema->get_column_categories(),
                static_cast<uint32_t>(kTableDevices * kTableRows));
            for (int device = 0; device < kTableDevices; ++device) {
                for (int64_t time = 0; time < kTableRows; ++time) {
                    uint32_t row =
                        static_cast<uint32_t>(device * kTableRows + time);
                    ASSERT_EQ(tablet.add_timestamp(row, time), E_OK);
                    ASSERT_EQ(tablet.add_value(row, kTagName, TableTag(device)),
                              E_OK);
                    ASSERT_EQ(tablet.add_value(row, kField0,
                                               TableValue(device, time)),
                              E_OK);
                    ASSERT_EQ(tablet.add_value(row, kField1,
                                               -TableValue(device, time)),
                              E_OK);
                }
            }
            ASSERT_EQ(writer.write_table(tablet), E_OK);
            ASSERT_EQ(writer.flush(), E_OK);
            ASSERT_EQ(writer.close(), E_OK);
        }
    }

    // Consumes the whole tree result set, verifying the merged columns for the
    // given two devices, and returns the number of rows seen.
    int64_t ConsumeTreeResultSet(ResultSet* result, int device0, int device1,
                                 ErrorCollector* errors) {
        int64_t rows = 0;
        bool has_next = false;
        while (true) {
            const int ret = result->next(has_next);
            if (ret != E_OK) {
                errors->Fail("tree next() returned " + std::to_string(ret));
                return rows;
            }
            if (!has_next) {
                break;
            }
            const int64_t time = result->get_value<int64_t>(1);
            const int32_t value0 = result->get_value<int32_t>(2);
            const int32_t value1 = result->get_value<int32_t>(3);
            if (time < 0 || time >= kTreeRows) {
                errors->Fail("tree row time out of range: " +
                             std::to_string(time));
                return rows;
            }
            if (value0 != TreeValue(device0, time) ||
                value1 != TreeValue(device1, time)) {
                errors->Fail("tree row value mismatch at time " +
                             std::to_string(time));
                return rows;
            }
            ++rows;
        }
        return rows;
    }

    // Consumes a QDSWithTimeGenerator result set (time + one value column),
    // verifying that timestamps are at least @p min_time and values match.
    int64_t ConsumeSeriesResultSet(ResultSet* result, int device,
                                   int64_t min_time, ErrorCollector* errors) {
        int64_t rows = 0;
        bool has_next = false;
        while (true) {
            const int ret = result->next(has_next);
            if (ret != E_OK) {
                errors->Fail("series next() returned " + std::to_string(ret));
                return rows;
            }
            if (!has_next) {
                break;
            }
            const int64_t time = result->get_value<int64_t>(1);
            const int32_t value = result->get_value<int32_t>(2);
            if (time < min_time || time >= kTreeRows) {
                errors->Fail("series row time out of range: " +
                             std::to_string(time));
                return rows;
            }
            if (value != TreeValue(device, time)) {
                errors->Fail("series row value mismatch at time " +
                             std::to_string(time));
                return rows;
            }
            ++rows;
        }
        return rows;
    }

    // Consumes a row-mode table result set and verifies every row.
    int64_t ConsumeTableRowResultSet(ResultSet* result,
                                     ErrorCollector* errors) {
        int64_t rows = 0;
        bool has_next = false;
        while (true) {
            const int ret = result->next(has_next);
            if (ret != E_OK) {
                errors->Fail("table next() returned " + std::to_string(ret));
                return rows;
            }
            if (!has_next) {
                break;
            }
            const int64_t s0 = result->get_value<int64_t>(3);
            const int64_t s1 = result->get_value<int64_t>(4);
            common::String* tag = result->get_value<common::String*>(2);
            if (tag == nullptr) {
                errors->Fail("table row has null tag");
                return rows;
            }
            const int device = static_cast<int>(s0 / 100000);
            const int64_t time = s0 % 100000;
            if (device < 0 || device >= kTableDevices || time >= kTableRows) {
                errors->Fail("table row device/time out of range");
                return rows;
            }
            if (s0 != TableValue(device, time) || s1 != -s0) {
                errors->Fail("table row field mismatch");
                return rows;
            }
            if (tag->compare(String(TableTag(device))) != 0) {
                errors->Fail("table row tag mismatch");
                return rows;
            }
            ++rows;
        }
        return rows;
    }

    // Consumes a batch-mode (TsBlock) table result set and verifies the row
    // count of every block.
    int64_t ConsumeTableBatchResultSet(ResultSet* result,
                                       ErrorCollector* errors) {
        int64_t rows = 0;
        common::TsBlock* block = nullptr;
        while (true) {
            const int ret = result->get_next_tsblock(block);
            if (ret == common::E_NO_MORE_DATA) {
                break;
            }
            if (ret != E_OK) {
                errors->Fail("get_next_tsblock() returned " +
                             std::to_string(ret));
                return rows;
            }
            if (block == nullptr) {
                errors->Fail("get_next_tsblock() returned a null block");
                return rows;
            }
            rows += block->get_row_count();
        }
        return rows;
    }

    std::string tree_file_;
    std::string table_file_;
    ConfigValue saved_config_;
};

// Many threads share one reader and repeatedly run complete tree queries.
TEST_F(TsFileReaderConcurrencyTest, ConcurrentTreeQueriesOnSharedReader) {
    TsFileReader reader;
    ASSERT_EQ(reader.open(tree_file_), E_OK);

    std::atomic<int> ready{0};
    std::atomic<bool> go{false};
    ErrorCollector errors;
    std::vector<std::thread> threads;
    threads.reserve(kThreads);
    for (int tid = 0; tid < kThreads; ++tid) {
        threads.emplace_back([&]() {
            WaitForStart(&ready, &go);
            for (int iter = 0; iter < kIterations; ++iter) {
                std::vector<std::string> paths = {TreePath(0), TreePath(1)};
                ResultSet* result = nullptr;
                const int ret = reader.query(paths, 0, kTreeRows - 1, result);
                if (ret != E_OK || result == nullptr) {
                    errors.Fail("tree query() returned " + std::to_string(ret));
                    continue;
                }
                int64_t rows = ConsumeTreeResultSet(result, 0, 1, &errors);
                reader.destroy_query_data_set(result);
                if (rows != kTreeRows) {
                    errors.Fail("tree query returned " + std::to_string(rows) +
                                " rows, expected " + std::to_string(kTreeRows));
                }
            }
        });
    }
    while (ready.load() < kThreads) {
        std::this_thread::yield();
    }
    go.store(true);
    for (auto& thread : threads) {
        thread.join();
    }
    EXPECT_EQ(errors.ErrorCount(), 0) << errors.JoinMessages();
    EXPECT_EQ(reader.close(), E_OK);
}

// Many threads share one reader and request different table batch sizes, which
// forces the reader to switch its table executor on every query.
TEST_F(TsFileReaderConcurrencyTest, ConcurrentTableQueriesOnSharedReader) {
    TsFileReader reader;
    ASSERT_EQ(reader.open(table_file_), E_OK);

    // {batch, row, batch}: consecutive queries by different threads use
    // different batch sizes, so the reader replaces its table executor while
    // other result sets are still alive.
    const int batch_sizes[] = {8, -1, 16};
    const int batch_size_count =
        static_cast<int>(sizeof(batch_sizes) / sizeof(batch_sizes[0]));

    std::atomic<int> ready{0};
    std::atomic<bool> go{false};
    ErrorCollector errors;
    std::vector<std::thread> threads;
    threads.reserve(kThreads);
    for (int tid = 0; tid < kThreads; ++tid) {
        threads.emplace_back([&, tid]() {
            WaitForStart(&ready, &go);
            for (int iter = 0; iter < kIterations; ++iter) {
                const int batch_size =
                    batch_sizes[(tid + iter) % batch_size_count];
                std::vector<std::string> columns = {kTagName, kField0, kField1};
                ResultSet* result = nullptr;
                const int ret = reader.query(TableName(), columns, 0, INT64_MAX,
                                             result, batch_size);
                if (ret != E_OK || result == nullptr) {
                    errors.Fail("table query() returned " +
                                std::to_string(ret));
                    continue;
                }
                int64_t rows = 0;
                if (batch_size > 0) {
                    rows = ConsumeTableBatchResultSet(result, &errors);
                } else {
                    rows = ConsumeTableRowResultSet(result, &errors);
                }
                reader.destroy_query_data_set(result);
                const int64_t expected =
                    static_cast<int64_t>(kTableDevices) * kTableRows;
                if (rows != expected) {
                    errors.Fail("table query returned " + std::to_string(rows) +
                                " rows, expected " + std::to_string(expected));
                }
            }
        });
    }
    while (ready.load() < kThreads) {
        std::this_thread::yield();
    }
    go.store(true);
    for (auto& thread : threads) {
        thread.join();
    }
    EXPECT_EQ(errors.ErrorCount(), 0) << errors.JoinMessages();
    EXPECT_EQ(reader.close(), E_OK);
}

// Metadata calls and queries interleave on one shared reader.  The metadata
// calls use the reader's shared metadata arenas, which used to be reset while
// another thread was still reading from them.
TEST_F(TsFileReaderConcurrencyTest, ConcurrentMetadataCallsAndQueries) {
    TsFileReader reader;
    ASSERT_EQ(reader.open(tree_file_), E_OK);

    std::atomic<int> ready{0};
    std::atomic<bool> go{false};
    ErrorCollector errors;
    std::vector<std::thread> threads;
    threads.reserve(kThreads);
    for (int tid = 0; tid < kThreads; ++tid) {
        threads.emplace_back([&]() {
            WaitForStart(&ready, &go);
            for (int iter = 0; iter < kIterations; ++iter) {
                std::vector<std::shared_ptr<IDeviceID>> devices;
                if (reader.get_all_devices(devices) != E_OK ||
                    static_cast<int>(devices.size()) != kTreeDevices) {
                    errors.Fail("get_all_devices() returned " +
                                std::to_string(devices.size()) +
                                " devices, expected " +
                                std::to_string(kTreeDevices));
                }
                DeviceTimeseriesMetadataMap metadata;
                if (reader.get_timeseries_metadata(devices, metadata) != E_OK) {
                    errors.Fail("get_timeseries_metadata() failed");
                }
                if (!devices.empty()) {
                    std::vector<MeasurementSchema> schemas;
                    if (reader.get_timeseries_schema(devices[0], schemas) !=
                        E_OK) {
                        errors.Fail("get_timeseries_schema() failed");
                    }
                }
                auto table_schemas = reader.get_all_table_schemas();
                (void)table_schemas;
                reader.get_tsfile_properties();

                std::vector<std::string> paths = {TreePath(2), TreePath(3)};
                ResultSet* result = nullptr;
                const int ret = reader.query(paths, 0, kTreeRows - 1, result);
                if (ret != E_OK || result == nullptr) {
                    errors.Fail("tree query() returned " + std::to_string(ret));
                    continue;
                }
                const int64_t rows =
                    ConsumeTreeResultSet(result, 2, 3, &errors);
                reader.destroy_query_data_set(result);
                if (rows != kTreeRows) {
                    errors.Fail("tree query returned " + std::to_string(rows) +
                                " rows, expected " + std::to_string(kTreeRows));
                }
            }
        });
    }
    while (ready.load() < kThreads) {
        std::this_thread::yield();
    }
    go.store(true);
    for (auto& thread : threads) {
        thread.join();
    }
    EXPECT_EQ(errors.ErrorCount(), 0) << errors.JoinMessages();
    EXPECT_EQ(reader.close(), E_OK);
}

// A batch-mode result set must stay usable when a later query switches the
// reader to a different batch size.  The second query used to delete the
// executor (and its metadata querier) that the first result set borrows.
TEST_F(TsFileReaderConcurrencyTest, ResultSetSurvivesExecutorReplacement) {
    TsFileReader reader;
    ASSERT_EQ(reader.open(table_file_), E_OK);

    std::vector<std::string> columns = {kTagName, kField0, kField1};
    ResultSet* batch_result = nullptr;
    ASSERT_EQ(reader.query(TableName(), columns, 0, INT64_MAX, batch_result,
                           /*batch_size=*/8),
              E_OK);
    ASSERT_NE(batch_result, nullptr);

    ResultSet* row_result = nullptr;
    ASSERT_EQ(reader.query(TableName(), columns, 0, INT64_MAX, row_result,
                           /*batch_size=*/-1),
              E_OK);
    ASSERT_NE(row_result, nullptr);

    ErrorCollector errors;
    const int64_t batch_rows =
        ConsumeTableBatchResultSet(batch_result, &errors);
    const int64_t row_rows = ConsumeTableRowResultSet(row_result, &errors);
    const int64_t expected = static_cast<int64_t>(kTableDevices) * kTableRows;
    EXPECT_EQ(errors.ErrorCount(), 0) << errors.JoinMessages();
    EXPECT_EQ(batch_rows, expected);
    EXPECT_EQ(row_rows, expected);

    reader.destroy_query_data_set(batch_result);
    reader.destroy_query_data_set(row_result);
    EXPECT_EQ(reader.close(), E_OK);
}

// Repeated open/close cycles on one reader, driven from several threads under
// an external lock (a caller may serialize its own open/close cycles).  Each
// cycle must leave the reader usable and must not leave its internal lock
// held.
TEST_F(TsFileReaderConcurrencyTest, RepeatedOpenCloseAcrossThreads) {
    TsFileReader reader;
    std::mutex cycle_mutex;
    ErrorCollector errors;
    std::atomic<int> ready{0};
    std::atomic<bool> go{false};
    std::vector<std::thread> threads;
    threads.reserve(kThreads);
    for (int tid = 0; tid < kThreads; ++tid) {
        threads.emplace_back([&, tid]() {
            WaitForStart(&ready, &go);
            for (int iter = 0; iter < kIterations; ++iter) {
                std::lock_guard<std::mutex> lock(cycle_mutex);
                if (reader.open(tree_file_) != E_OK) {
                    errors.Fail("open() failed");
                    continue;
                }
                std::vector<std::string> paths = {TreePath(tid % kTreeDevices)};
                ResultSet* result = nullptr;
                if (reader.query(paths, 0, kTreeRows - 1, result) != E_OK ||
                    result == nullptr) {
                    errors.Fail("query() failed after open");
                    reader.close();
                    continue;
                }
                int64_t rows = 0;
                bool has_next = false;
                while (result->next(has_next) == E_OK && has_next) {
                    ++rows;
                }
                reader.destroy_query_data_set(result);
                if (rows != kTreeRows) {
                    errors.Fail("query after reopen returned " +
                                std::to_string(rows) + " rows");
                }
                if (reader.close() != E_OK) {
                    errors.Fail("close() failed");
                }
            }
        });
    }
    while (ready.load() < kThreads) {
        std::this_thread::yield();
    }
    go.store(true);
    for (auto& thread : threads) {
        thread.join();
    }
    EXPECT_EQ(errors.ErrorCount(), 0) << errors.JoinMessages();
}

// An error return and a closed reader must not leave the reader's internal
// lock held: a query from another thread has to complete afterwards.
TEST_F(TsFileReaderConcurrencyTest, ErrorPathsDoNotLatchTheReaderLock) {
    TsFileReader reader;
    ASSERT_EQ(reader.open(table_file_), E_OK);

    std::vector<std::string> columns = {kTagName, kField0};
    ResultSet* result = nullptr;
    // Negative offset is rejected up front.
    EXPECT_EQ(reader.query(TableName(), columns, 0, INT64_MAX,
                           /*offset=*/-1, /*limit=*/-1, result),
              E_INVALID_ARG);
    // Missing table.
    EXPECT_EQ(reader.query("missing_table", columns, 0, INT64_MAX, result,
                           /*batch_size=*/-1),
              E_TABLE_NOT_EXIST);

    std::atomic<bool> done{false};
    ErrorCollector errors;
    std::thread worker([&]() {
        ResultSet* ok_result = nullptr;
        if (reader.query(TableName(), columns, 0, INT64_MAX, ok_result,
                         /*batch_size=*/-1) != E_OK ||
            ok_result == nullptr) {
            errors.Fail("valid query after error paths failed");
        } else {
            int64_t rows = 0;
            bool has_next = false;
            while (ok_result->next(has_next) == E_OK && has_next) {
                ++rows;
            }
            reader.destroy_query_data_set(ok_result);
            if (rows != static_cast<int64_t>(kTableDevices) * kTableRows) {
                errors.Fail("valid query after error paths returned " +
                            std::to_string(rows) + " rows");
            }
        }
        done.store(true);
    });
    worker.join();
    EXPECT_TRUE(done.load());
    EXPECT_EQ(errors.ErrorCount(), 0) << errors.JoinMessages();

    ASSERT_EQ(reader.close(), E_OK);
    // After close() every query entry point reports a clear error.
    EXPECT_EQ(reader.query(TableName(), columns, 0, INT64_MAX, result,
                           /*batch_size=*/-1),
              E_INVALID_ARG);
}

// Non-global (series) time filters take the QDSWithTimeGenerator path; many
// threads on one reader must still see complete, correct merged rows.
TEST_F(TsFileReaderConcurrencyTest,
       ConcurrentTimeGeneratorQueriesOnSharedReader) {
    TsFileReader reader;
    ASSERT_EQ(reader.open(tree_file_), E_OK);
    constexpr int64_t kMinTime = 500;

    std::atomic<int> ready{0};
    std::atomic<bool> go{false};
    ErrorCollector errors;
    std::vector<std::thread> threads;
    threads.reserve(kThreads);
    for (int tid = 0; tid < kThreads; ++tid) {
        threads.emplace_back([&]() {
            WaitForStart(&ready, &go);
            for (int iter = 0; iter < kIterations; ++iter) {
                std::vector<Path> paths;
                paths.emplace_back(TreePath(0));
                Expression* expression =
                    new Expression(SERIES_EXPR, Path(TreePath(0)),
                                   TimeFilter::gt_eq(kMinTime));
                ResultSet* result = nullptr;
                const int ret = reader.query(
                    QueryExpression::create(paths, expression), result);
                if (ret != E_OK || result == nullptr) {
                    errors.Fail("time-generator query() returned " +
                                std::to_string(ret));
                    continue;
                }
                const int64_t rows =
                    ConsumeSeriesResultSet(result, 0, kMinTime, &errors);
                reader.destroy_query_data_set(result);
                if (rows != kTreeRows - kMinTime) {
                    errors.Fail("time-generator query returned " +
                                std::to_string(rows) + " rows, expected " +
                                std::to_string(kTreeRows - kMinTime));
                }
            }
        });
    }
    while (ready.load() < kThreads) {
        std::this_thread::yield();
    }
    go.store(true);
    for (auto& thread : threads) {
        thread.join();
    }
    EXPECT_EQ(errors.ErrorCount(), 0) << errors.JoinMessages();
    EXPECT_EQ(reader.close(), E_OK);
}

// The table-model queryByRow overload shares the table executor with the other
// table entry points; drive it from several threads.
TEST_F(TsFileReaderConcurrencyTest, ConcurrentTableQueryByRowOnSharedReader) {
    TsFileReader reader;
    ASSERT_EQ(reader.open(table_file_), E_OK);
    constexpr int kOffset = 100;
    constexpr int kLimit = 500;
    std::vector<std::string> columns = {kTagName, kField0, kField1};

    std::atomic<int> ready{0};
    std::atomic<bool> go{false};
    ErrorCollector errors;
    std::vector<std::thread> threads;
    threads.reserve(kThreads);
    for (int tid = 0; tid < kThreads; ++tid) {
        threads.emplace_back([&]() {
            WaitForStart(&ready, &go);
            for (int iter = 0; iter < kIterations; ++iter) {
                ResultSet* result = nullptr;
                const int ret = reader.queryByRow(TableName(), columns, kOffset,
                                                  kLimit, result);
                if (ret != E_OK || result == nullptr) {
                    errors.Fail("queryByRow() returned " + std::to_string(ret));
                    continue;
                }
                const int64_t rows = ConsumeTableRowResultSet(result, &errors);
                reader.destroy_query_data_set(result);
                if (rows != kLimit) {
                    errors.Fail("queryByRow returned " + std::to_string(rows) +
                                " rows, expected " + std::to_string(kLimit));
                }
            }
        });
    }
    while (ready.load() < kThreads) {
        std::this_thread::yield();
    }
    go.store(true);
    for (auto& thread : threads) {
        thread.join();
    }
    EXPECT_EQ(errors.ErrorCount(), 0) << errors.JoinMessages();
    EXPECT_EQ(reader.close(), E_OK);
}

// A prepared series resolved once can be queried from several threads through
// the same shared reader.
TEST_F(TsFileReaderConcurrencyTest, ConcurrentPreparedQueriesOnSharedReader) {
    TsFileReader reader;
    ASSERT_EQ(reader.open(table_file_), E_OK);

    std::unique_ptr<TableSchema> schema = MakeTableSchema();
    Filter* tag_filter =
        TagFilterBuilder(schema.get()).eq(kTagName, TableTag(0));
    ASSERT_NE(tag_filter, nullptr);
    std::shared_ptr<PreparedSeries> prepared;
    ASSERT_EQ(
        reader.prepare_table_series(TableName(), kField0, tag_filter, prepared),
        E_OK);
    ASSERT_NE(prepared, nullptr);
    delete tag_filter;

    std::atomic<int> ready{0};
    std::atomic<bool> go{false};
    ErrorCollector errors;
    std::vector<std::thread> threads;
    threads.reserve(kThreads);
    for (int tid = 0; tid < kThreads; ++tid) {
        threads.emplace_back([&]() {
            WaitForStart(&ready, &go);
            for (int iter = 0; iter < kIterations; ++iter) {
                ResultSet* result = nullptr;
                const int ret = reader.query_prepared(prepared, 0, INT64_MAX, 0,
                                                      -1, result);
                if (ret != E_OK || result == nullptr) {
                    errors.Fail("query_prepared() returned " +
                                std::to_string(ret));
                    continue;
                }
                const int64_t rows =
                    ConsumeTableBatchResultSet(result, &errors);
                reader.destroy_query_data_set(result);
                if (rows != kTableRows) {
                    errors.Fail("prepared query returned " +
                                std::to_string(rows) + " rows, expected " +
                                std::to_string(kTableRows));
                }
            }
        });
    }
    while (ready.load() < kThreads) {
        std::this_thread::yield();
    }
    go.store(true);
    for (auto& thread : threads) {
        thread.join();
    }
    EXPECT_EQ(errors.ErrorCount(), 0) << errors.JoinMessages();
    EXPECT_EQ(reader.close(), E_OK);
}

// Result sets keep the executor they borrow alive, so destroying an
// unclosed result set after close() must not touch the deleted file source.
TEST_F(TsFileReaderConcurrencyTest, DestroyUnclosedTreeResultSetAfterClose) {
    TsFileReader reader;
    ASSERT_EQ(reader.open(tree_file_), E_OK);
    std::vector<std::string> paths = {TreePath(0), TreePath(1)};
    ResultSet* result = nullptr;
    ASSERT_EQ(reader.query(paths, 0, kTreeRows - 1, result), E_OK);
    ASSERT_NE(result, nullptr);
    bool has_next = false;
    ASSERT_EQ(result->next(has_next), E_OK);
    ASSERT_TRUE(has_next);

    ASSERT_EQ(reader.close(), E_OK);
    // No result->close() first: destruction itself must be safe.
    reader.destroy_query_data_set(result);
}

TEST_F(TsFileReaderConcurrencyTest, DestroyUnclosedTableResultSetAfterClose) {
    TsFileReader reader;
    ASSERT_EQ(reader.open(table_file_), E_OK);
    std::vector<std::string> columns = {kTagName, kField0, kField1};
    ResultSet* result = nullptr;
    ASSERT_EQ(reader.query(TableName(), columns, 0, INT64_MAX, result,
                           /*batch_size=*/8),
              E_OK);
    ASSERT_NE(result, nullptr);
    common::TsBlock* block = nullptr;
    ASSERT_EQ(result->get_next_tsblock(block), E_OK);
    ASSERT_NE(block, nullptr);

    ASSERT_EQ(reader.close(), E_OK);
    // No result->close() first: destruction itself must be safe.
    reader.destroy_query_data_set(result);
}
