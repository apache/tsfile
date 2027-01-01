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

#include "reader/qds_with_timegenerator.h"

#include <gtest/gtest.h>

#include <atomic>
#include <cstdio>
#include <memory>
#include <string>
#include <type_traits>
#include <vector>

#include "common/global.h"
#include "common/record.h"
#include "common/schema.h"
#include "file/local_random_access_read_file.h"
#include "reader/expression.h"
#include "reader/filter/time_filter.h"
#include "reader/filter/time_operator.h"
#include "reader/qds_without_timegenerator.h"
#include "reader/tsfile_executor.h"
#include "reader/tsfile_reader.h"
#include "writer/tsfile_writer.h"

#if defined(_WIN32)
#include <process.h>
#define QDS_GETPID _getpid
#else
#include <unistd.h>
#define QDS_GETPID getpid
#endif

namespace storage {
namespace {

using namespace common;

std::string unique_file_name(const char* tag) {
    static std::atomic<uint64_t> counter{0};
    return std::string(tag) + "_" + std::to_string(QDS_GETPID()) + "_" +
           std::to_string(counter.fetch_add(1)) + ".tsfile";
}

Path series_path(const std::string& device, const std::string& measurement) {
    return Path(device + "." + measurement);
}

Expression* series_expr(const std::string& device,
                        const std::string& measurement, Filter* filter) {
    return new Expression(SERIES_EXPR, series_path(device, measurement),
                          filter);
}

struct RowSnapshot {
    int64_t timestamp = 0;
    bool value1_is_null = false;
    int64_t value1 = 0;
    bool value2_is_null = false;
    int64_t value2 = 0;
};

// Collects the value columns present in the result (2 and 3 overall when both
// series are selected).
void collect_rows(ResultSet* result, std::vector<RowSnapshot>& rows) {
    const uint32_t column_count = result->get_metadata()->get_column_count();
    bool has_next = false;
    while (true) {
        ASSERT_EQ(result->next(has_next), E_OK);
        if (!has_next) {
            break;
        }
        RowRecord* record = result->get_row_record();
        ASSERT_NE(record, nullptr);
        RowSnapshot row;
        row.timestamp = record->get_timestamp();
        Field* first = record->get_field(1);
        ASSERT_NE(first, nullptr);
        row.value1_is_null = first->type_ == NULL_TYPE;
        if (!row.value1_is_null) {
            ASSERT_EQ(first->type_, INT64);
            row.value1 = first->value_.lval_;
        }
        if (column_count > 2) {
            Field* second = record->get_field(2);
            ASSERT_NE(second, nullptr);
            row.value2_is_null = second->type_ == NULL_TYPE;
            if (!row.value2_is_null) {
                ASSERT_EQ(second->type_, INT64);
                row.value2 = second->value_.lval_;
            }
        }
        rows.push_back(row);
    }
}

std::vector<int64_t> timestamps(const std::vector<RowSnapshot>& rows) {
    std::vector<int64_t> result;
    result.reserve(rows.size());
    for (const auto& row : rows) {
        result.push_back(row.timestamp);
    }
    return result;
}

class QDSWithTimeGeneratorTest : public ::testing::Test {
   protected:
    void SetUp() override {
        ASSERT_EQ(libtsfile_init(), E_OK);
        file_ = unique_file_name("qds_with_timegenerator_test");
        std::remove(file_.c_str());
        write_file();
        ASSERT_EQ(reader_.open(file_), E_OK);
    }

    void TearDown() override {
        reader_.close();
        std::remove(file_.c_str());
        libtsfile_destroy();
    }

    // s1: [1, 8] -> 10 * t
    // s2: {2, 4, 6} -> 100 * t
    virtual void write_file() {
        TsFileWriter writer;
        ASSERT_EQ(writer.open(file_), E_OK);
        MeasurementSchema s1_schema("s1", INT64);
        MeasurementSchema s2_schema("s2", INT64);
        ASSERT_EQ(writer.register_timeseries(device_, s1_schema), E_OK);
        ASSERT_EQ(writer.register_timeseries(device_, s2_schema), E_OK);
        for (int64_t t = 1; t <= 8; ++t) {
            TsRecord record(t, device_);
            record.add_point("s1", static_cast<int64_t>(10 * t));
            ASSERT_EQ(writer.write_record(record), E_OK);
        }
        for (int64_t t : {2, 4, 6}) {
            TsRecord record(t, device_);
            record.add_point("s2", static_cast<int64_t>(100 * t));
            ASSERT_EQ(writer.write_record(record), E_OK);
        }
        ASSERT_EQ(writer.flush(), E_OK);
        ASSERT_EQ(writer.close(), E_OK);
    }

    ResultSet* query(Expression* expression,
                     const std::vector<std::string>& measurements) {
        std::vector<Path> paths;
        for (const auto& measurement : measurements) {
            paths.push_back(series_path(device_, measurement));
        }
        ResultSet* result = nullptr;
        EXPECT_EQ(
            reader_.query(QueryExpression::create(paths, expression), result),
            E_OK);
        return result;
    }

    const std::string device_ = "root.qds_with_timegenerator";
    std::string file_;
    TsFileReader reader_;
};

class SeriesRowTest : public QDSWithTimeGeneratorTest {
   protected:
    void write_file() override {
        TsFileWriter writer;
        ASSERT_EQ(writer.open(file_), E_OK);
        MeasurementSchema number("n", INT64, PLAIN, UNCOMPRESSED);
        MeasurementSchema upper("N", INT64, PLAIN, UNCOMPRESSED);
        MeasurementSchema str("str", STRING, PLAIN, UNCOMPRESSED);
        MeasurementSchema text("txt", TEXT, PLAIN, UNCOMPRESSED);
        MeasurementSchema blob("bin", BLOB, PLAIN, UNCOMPRESSED);
        for (auto* schema : {&number, &upper, &str, &text, &blob}) {
            ASSERT_EQ(writer.register_timeseries(device_, *schema), E_OK);
        }
        for (int64_t t = -2; t <= 1; ++t) {
            TsRecord row(t, device_);
            row.add_point("n", static_cast<int64_t>(30 + t));
            if (t == -2) {
                row.add_point("N", static_cast<int64_t>(101));
            }
            const std::string payload =
                t == 0 ? "" : "value_" + std::to_string(t);
            if (t != -1) {
                row.add_point("str", common::String(payload));
                row.add_point("txt", common::String(payload));
                row.add_point("bin", common::String("a\0b", 3));
            }
            ASSERT_EQ(writer.write_record(row), E_OK);
            if (t == -1) {
                ASSERT_EQ(writer.flush(), E_OK);
            }
        }
        ASSERT_EQ(writer.close(), E_OK);
    }
};

// ResultSet::iterator() returns this type by value across the ABI boundary.
struct LegacyIteratorLayout {
    ResultSet* result;
    RowRecord* cached;
    bool exhausted;
};
static_assert(sizeof(ResultSetIterator) == sizeof(LegacyIteratorLayout) &&
                  alignof(ResultSetIterator) == alignof(LegacyIteratorLayout),
              "Keep the ABI v1 iterator size and alignment");

// ABI v1 clients access the original map directly from inline getters.
class LegacyIndexReader : public QDSWithTimeGenerator {
   public:
    using LegacyIndex =
        std::unordered_map<std::string, uint32_t, CaseInsensitiveHash,
                           CaseInsensitiveEqual>;
    static_assert(std::is_same<decltype(index_lookup_), LegacyIndex>::value,
                  "The named getter index is part of the C++ ABI");
    static_assert(std::is_empty<CaseInsensitiveHash>::value &&
                      std::is_empty<CaseInsensitiveEqual>::value,
                  "Stateful comparators change the layout of ResultSet");

    int64_t legacy_value(const std::string& name) {
        return get_row_record()
            ->get_field(index_lookup_.at(name))
            ->get_value<int64_t>();
    }
};

TEST_F(SeriesRowTest, PreservesLegacyInlineNameLookup) {
    TsFileIOReader io;
    ASSERT_EQ(io.init(file_), E_OK);
    LegacyIndexReader result;
    bool more = true;
    ASSERT_EQ(result.next(more), E_OK);
    EXPECT_FALSE(more);
    const auto path = series_path(device_, "N");
    ASSERT_EQ(result.init(&io, QueryExpression::create(
                                   {path}, series_expr(device_, "N", nullptr))),
              E_OK);
    ASSERT_EQ(result.next(more), E_OK);
    ASSERT_TRUE(more);
    EXPECT_EQ(result.legacy_value("Time"), -2);
    EXPECT_EQ(result.legacy_value("N"), 101);
    EXPECT_EQ(result.legacy_value("n"), 101);
    EXPECT_TRUE(result.is_null("n"));
    EXPECT_EQ(result.get_value<int64_t>("N"), 101);
}

TEST_F(QDSWithTimeGeneratorTest, LegacyGeneratorEntryPoints) {
    TsFileIOReader io;
    ASSERT_EQ(io.init(file_), E_OK);
    PageArena arena;
    arena.init(512, MOD_TSFILE_READER);
    const auto path = series_path(device_, "s1");
    Node leaf(LEAF_NODE);
    leaf.sss_.io_reader_ = &io;
    ASSERT_EQ(
        io.alloc_ssi(path.device_id_, path.measurement_, leaf.sss_.ssi_, arena),
        E_OK);
    ASSERT_EQ(leaf.sss_.init(), E_OK);
    EXPECT_EQ(leaf.sss_.front(), 1);
    leaf.sss_.pop_front(1);
    EXPECT_EQ(leaf.get_cur_timestamp(), 2);
    leaf.next_timestamp(8);
    EXPECT_EQ(leaf.get_cur_timestamp(), INVALID_NEXT_TIMESTAMP);
    EXPECT_EQ(leaf.sss_.front(), INVALID_NEXT_TIMESTAMP);

    ValueAt series;
    series.io_reader_ = &io;
    ASSERT_EQ(
        io.alloc_ssi(path.device_id_, path.measurement_, series.ssi_, arena),
        E_OK);
    auto* value = static_cast<int64_t*>(series.at(3));
    ASSERT_NE(value, nullptr);
    EXPECT_EQ(*value, 30);
    EXPECT_EQ(series.data_type_, INT64);
    EXPECT_EQ(series.at(9), nullptr);
    series.destroy();
}

TEST_F(SeriesRowTest, PreparedSeriesPreservesNamesAndHandlesEmptyRange) {
    TsFileIOReader io;
    ASSERT_EQ(io.init(file_), E_OK);
    TsFileMeta* metadata = nullptr;
    ASSERT_EQ(io.get_tsfile_meta(metadata), E_OK);
    const auto path = series_path(device_, "N");
    auto prepared =
        std::make_shared<PreparedSeries>(FileGeneration(), PreparedLocator());
    std::vector<ITimeseriesIndex*> indexes(1, nullptr);
    ASSERT_EQ(io.get_timeseries_indexes(path.device_id_, {"N"}, indexes,
                                        prepared->arena()),
              E_OK);
    ASSERT_NE(indexes.front(), nullptr);
    prepared->set_index(indexes.front());

    QDSWithoutTimeGenerator result;
    ASSERT_EQ(result.init_prepared(&io, prepared, nullptr, 0, -1, "N"), E_OK);
    bool more = false;
    ASSERT_EQ(result.next(more), E_OK);
    ASSERT_TRUE(more);
    EXPECT_EQ(result.get_value<int64_t>("TIME"), -2);
    EXPECT_EQ(result.get_value<int64_t>("N"), 101);
    EXPECT_TRUE(result.is_null("n"));

    QDSWithoutTimeGenerator empty;
    ASSERT_EQ(
        empty.init_prepared(&io, prepared, TimeFilter::gt_eq(100), 0, -1, "N"),
        E_OK);
    EXPECT_EQ(empty.get_metadata()->get_column_count(), 1u);
    ASSERT_EQ(empty.next(more), E_OK);
    EXPECT_FALSE(more);
}

TEST_F(SeriesRowTest, TreeColumnNamesAreCaseSensitive) {
    for (bool with_generator : {false, true}) {
        SCOPED_TRACE(with_generator);
        auto* expr =
            with_generator ? series_expr(device_, "n", nullptr) : nullptr;
        auto* result = query(expr, {"N", "n"});
        ASSERT_NE(result, nullptr);
        const auto metadata = result->get_metadata();
        const auto upper = metadata->get_column_name(2);
        const auto lower = metadata->get_column_name(3);
        ASSERT_EQ(upper, device_ + ".N");
        ASSERT_EQ(lower, device_ + ".n");

        bool more = false;
        ASSERT_EQ(result->next(more), E_OK);
        ASSERT_TRUE(more);
        for (const auto* name : {"time", "Time", "TIME", "tImE"}) {
            EXPECT_FALSE(result->is_null(name));
            EXPECT_EQ(result->get_value<int64_t>(name), -2);
        }
        EXPECT_EQ(result->get_value<int64_t>(upper), 101);
        EXPECT_EQ(result->get_value<int64_t>(lower), 28);
        EXPECT_EQ(result->get_value<int64_t>("n"), 28);
        const std::string missing = "ROOT.qds_with_timegenerator.n";
        EXPECT_TRUE(result->is_null(missing));
        EXPECT_EQ(result->get_value<int64_t>(missing), 0);
        EXPECT_TRUE(result->is_null(missing));
        ASSERT_EQ(result->next(more), E_OK);
        ASSERT_TRUE(more);
        EXPECT_TRUE(result->is_null(upper));
        ASSERT_FALSE(result->is_null(lower));
        EXPECT_EQ(result->get_value<int64_t>(lower), 29);
        reader_.destroy_query_data_set(result);
    }
}

TEST_F(SeriesRowTest, BothReadersPreserveBytesNullsAndSignedTimestamps) {
    for (bool with_generator : {false, true}) {
        SCOPED_TRACE(with_generator);
        auto* range = new TimeBetween(-2, 1, false);
        auto* expr = with_generator ? series_expr(device_, "n", range)
                                    : new Expression(GLOBALTIME_EXPR, range);
        auto* result = query(expr, {"n", "str", "txt", "bin"});
        ASSERT_NE(result, nullptr);
        bool more = false;
        for (int64_t t = -2; t <= 1; ++t) {
            SCOPED_TRACE(t);
            ASSERT_EQ(result->next(more), E_OK);
            ASSERT_TRUE(more);
            auto* row = result->get_row_record();
            EXPECT_EQ(row->get_timestamp(), t);
            ASSERT_EQ(row->get_field(1)->type_, INT64);
            EXPECT_EQ(row->get_field(1)->value_.lval_, 30 + t);
            EXPECT_EQ(result->is_null(device_ + ".str"), t == -1);
            for (uint32_t i = 2; i <= 4; ++i) {
                ASSERT_EQ(result->is_null(i + 1), t == -1);
                if (t == -1) continue;
                const auto type = i == 2 ? STRING : (i == 3 ? TEXT : BLOB);
                ASSERT_EQ(row->get_field(i)->type_, type);
                const std::string expected =
                    i == 4 ? std::string("a\0b", 3)
                           : (t == 0 ? "" : "value_" + std::to_string(t));
                EXPECT_EQ(
                    row->get_field(i)->get_string_value()->to_std_string(),
                    expected);
            }
        }
        ASSERT_EQ(result->next(more), E_OK);
        EXPECT_FALSE(more);
        reader_.destroy_query_data_set(result);
    }
}

TEST_F(SeriesRowTest, MinusOneIsAValidIntersectionAndUnion) {
    for (auto op : {AND_EXPR, OR_EXPR}) {
        auto* before = series_expr(device_, "n", new TimeLtEq(-1));
        auto* after = series_expr(device_, "n", new TimeGtEq(-1));
        auto* result = query(new Expression(op, before, after), {"n"});
        ASSERT_NE(result, nullptr);
        std::vector<RowSnapshot> rows;
        collect_rows(result, rows);
        reader_.destroy_query_data_set(result);
        const std::vector<int64_t> expected =
            op == AND_EXPR ? std::vector<int64_t>{-1}
                           : std::vector<int64_t>{-2, -1, 0, 1};
        EXPECT_EQ(timestamps(rows), expected);
    }
}

class FailingChunkFile : public LocalRandomAccessReadFile {
   public:
    int64_t fail_at = -1;
    bool failed = false;

    int read(int64_t offset, char* data, int32_t size, int32_t& len) override {
        if (offset == fail_at && !failed) {
            failed = true;
            len = 0;
            return E_FILE_READ_ERR;
        }
        return LocalRandomAccessReadFile::read(offset, data, size, len);
    }
};

void get_chunk_offsets(const std::string& file, const Path& path,
                       int64_t& first, int64_t& second) {
    TsFileIOReader io;
    ASSERT_EQ(io.init(file), E_OK);
    TsFileMeta* metadata = nullptr;
    ASSERT_EQ(io.get_tsfile_meta(metadata), E_OK);
    PageArena arena;
    arena.init(512, MOD_TSFILE_READER);
    std::vector<ITimeseriesIndex*> indexes(1);
    ASSERT_EQ(io.get_timeseries_indexes(path.device_id_, {path.measurement_},
                                        indexes, arena),
              E_OK);
    ASSERT_NE(indexes.front(), nullptr);
    auto* chunks = indexes.front()->get_chunk_meta_list();
    ASSERT_NE(chunks, nullptr);
    ASSERT_EQ(chunks->size(), 2U);
    first = chunks->begin().get()->offset_of_chunk_header_;
    second = chunks->back()->offset_of_chunk_header_;
}

TEST_F(SeriesRowTest, ReadErrorsAreNotEndOfStreamOrNullValues) {
    reader_.close();
    const auto path = series_path(device_, "n");
    int64_t first, second;
    ASSERT_NO_FATAL_FAILURE(get_chunk_offsets(file_, path, first, second));

    for (int phase = 0; phase < 3; ++phase) {
        SCOPED_TRACE(phase);
        auto* source = new FailingChunkFile();
        std::unique_ptr<RandomAccessReadFile> file(source);
        ASSERT_EQ(source->open(file_), E_OK);
        ASSERT_EQ(reader_.open(std::move(file)), E_OK);
        auto* expression = series_expr(device_, "n", nullptr);
        if (phase == 0) {
            // Fail the initial read after the first child has been opened.
            expression = new Expression(
                OR_EXPR, series_expr(device_, "txt", nullptr), expression);
            source->fail_at = first;
        }
        ResultSet* result = nullptr;
        int rc =
            reader_.query(QueryExpression::create({path}, expression), result);
        if (phase == 0) {
            EXPECT_EQ(rc, E_FILE_READ_ERR);
            EXPECT_EQ(result, nullptr);
        } else {
            ASSERT_EQ(rc, E_OK);
            ASSERT_NE(result, nullptr);
            // Fail the value lookup or the next timestamp block.
            source->fail_at = phase == 1 ? first : second;
            bool more = true;
            do {
                rc = result->next(more);
            } while (rc == E_OK && more);
            EXPECT_EQ(rc, E_FILE_READ_ERR);
            EXPECT_FALSE(more);
            more = true;
            EXPECT_EQ(result->next(more), E_FILE_READ_ERR);
            EXPECT_FALSE(more);
            reader_.destroy_query_data_set(result);
        }
        EXPECT_TRUE(source->failed);
        ASSERT_EQ(reader_.close(), E_OK);
    }
}

TEST_F(SeriesRowTest, OrPropagatesReadErrorsFromEitherChild) {
    reader_.close();
    int64_t first, second;
    ASSERT_NO_FATAL_FAILURE(
        get_chunk_offsets(file_, series_path(device_, "n"), first, second));

    for (bool fail_left : {true, false}) {
        SCOPED_TRACE(fail_left);
        auto* source = new FailingChunkFile();
        std::unique_ptr<RandomAccessReadFile> file(source);
        ASSERT_EQ(source->open(file_), E_OK);
        ASSERT_EQ(reader_.open(std::move(file)), E_OK);

        // AND must advance n past {-2, -1} to meet str at 0. The other
        // OR branch already has a row at -2 and must not mask the error.
        auto* intersection =
            new Expression(AND_EXPR, series_expr(device_, "n", nullptr),
                           series_expr(device_, "str", TimeFilter::gt_eq(0)));
        auto* other = series_expr(device_, "txt", TimeFilter::eq(-2));
        auto* expr = fail_left ? new Expression(OR_EXPR, intersection, other)
                               : new Expression(OR_EXPR, other, intersection);
        auto* result = query(expr, {"txt"});
        ASSERT_NE(result, nullptr);
        source->fail_at = second;
        for (int attempt = 0; attempt < 2; ++attempt) {
            bool more = true;
            EXPECT_EQ(result->next(more), E_FILE_READ_ERR);
            EXPECT_FALSE(more);
        }
        EXPECT_TRUE(source->failed);
        reader_.destroy_query_data_set(result);
        ASSERT_EQ(reader_.close(), E_OK);
    }
}

TEST_F(SeriesRowTest, IteratorRetainsReadErrorAfterReturningARow) {
    reader_.close();
    int64_t first, second;
    ASSERT_NO_FATAL_FAILURE(
        get_chunk_offsets(file_, series_path(device_, "n"), first, second));
    auto* source = new FailingChunkFile();
    std::unique_ptr<RandomAccessReadFile> file(source);
    ASSERT_EQ(source->open(file_), E_OK);
    ASSERT_EQ(reader_.open(std::move(file)), E_OK);
    auto* result = query(series_expr(device_, "n", nullptr), {"n"});
    ASSERT_NE(result, nullptr);
    auto iter = result->iterator();
    source->fail_at = second;
    ASSERT_TRUE(iter.hasNext());
    ASSERT_TRUE(iter.hasNext());
    EXPECT_EQ(iter.getErrorCode(), E_OK);
    auto* row = iter.next();
    ASSERT_NE(row, nullptr);
    EXPECT_EQ(row->get_timestamp(), -2);

    EXPECT_FALSE(iter.hasNext());
    EXPECT_TRUE(source->failed);
    EXPECT_EQ(iter.getErrorCode(), E_FILE_READ_ERR);
    EXPECT_EQ(iter.next(), nullptr);
    EXPECT_FALSE(iter.hasNext());
    EXPECT_EQ(iter.getErrorCode(), E_FILE_READ_ERR);
    reader_.destroy_query_data_set(result);
}

TEST_F(QDSWithTimeGeneratorTest, IteratorReportsSuccessAtEndOfStream) {
    auto* result = query(series_expr(device_, "s1", TimeFilter::eq(3)), {"s1"});
    ASSERT_NE(result, nullptr);
    auto iter = result->iterator();
    auto* row = iter.next();
    ASSERT_NE(row, nullptr);
    EXPECT_EQ(row->get_timestamp(), 3);
    EXPECT_EQ(iter.next(), nullptr);
    EXPECT_FALSE(iter.hasNext());
    EXPECT_EQ(iter.getErrorCode(), E_OK);
    reader_.destroy_query_data_set(result);
}

TEST_F(QDSWithTimeGeneratorTest, PagedExecutionRejectsUnsupportedPredicates) {
    TsFileExecutor executor;
    ASSERT_EQ(executor.init(file_), E_OK);
    const auto path = series_path(device_, "s1");
    auto* mixed =
        new Expression(AND_EXPR, new Expression(GLOBALTIME_EXPR, new TimeGt(3)),
                       series_expr(device_, "s1", new TimeLt(7)));
    ResultSet* result = nullptr;
    EXPECT_EQ(
        executor.execute(QueryExpression::create({path}, mixed), result, 0, 2),
        E_INVALID_ARG);
    EXPECT_EQ(result, nullptr);
    auto* range = new Expression(GLOBALTIME_EXPR, new TimeBetween(4, 6, false));
    ASSERT_EQ(
        executor.execute(QueryExpression::create({path}, range), result, 0, 2),
        E_OK);
    std::vector<RowSnapshot> rows;
    collect_rows(result, rows);
    executor.destroy_query_data_set(result);
    EXPECT_EQ(timestamps(rows), (std::vector<int64_t>{4, 5}));
}

TEST_F(QDSWithTimeGeneratorTest, SingleSeriesWithTimeFilter) {
    ResultSet* result =
        query(series_expr(device_, "s1", TimeFilter::gt_eq(3)), {"s1"});
    ASSERT_NE(result, nullptr);

    std::shared_ptr<ResultSetMetadata> metadata = result->get_metadata();
    ASSERT_NE(metadata, nullptr);
    EXPECT_EQ(metadata->get_column_count(), 2U);
    EXPECT_EQ(metadata->get_column_name(1), "time");
    EXPECT_EQ(metadata->get_column_name(2), device_ + ".s1");
    EXPECT_EQ(metadata->get_column_type(2), INT64);

    std::vector<RowSnapshot> rows;
    bool has_next = false;
    while (true) {
        ASSERT_EQ(result->next(has_next), E_OK);
        if (!has_next) {
            break;
        }
        EXPECT_FALSE(result->is_null("s1"));
        EXPECT_FALSE(result->is_null(2));
        EXPECT_FALSE(result->is_null(1));
        RowRecord* record = result->get_row_record();
        RowSnapshot row;
        row.timestamp = record->get_timestamp();
        row.value1 = record->get_field(1)->value_.lval_;
        rows.push_back(row);
    }
    ASSERT_EQ(rows.size(), 6U);
    for (size_t i = 0; i < rows.size(); ++i) {
        const int64_t expected_time = static_cast<int64_t>(i) + 3;
        EXPECT_EQ(rows[i].timestamp, expected_time);
        EXPECT_EQ(rows[i].value1, 10 * expected_time);
    }
    EXPECT_TRUE(result->is_null("unknown_column"));
    reader_.destroy_query_data_set(result);
}

TEST_F(QDSWithTimeGeneratorTest, AndOfTwoSeriesIntersectsTimestamps) {
    Expression* expression = new Expression(
        AND_EXPR, series_expr(device_, "s1", TimeFilter::gt_eq(2)),
        series_expr(device_, "s2", TimeFilter::lt_eq(5)));
    ResultSet* result = query(expression, {"s1", "s2"});
    ASSERT_NE(result, nullptr);

    std::vector<RowSnapshot> rows;
    collect_rows(result, rows);
    ASSERT_EQ(timestamps(rows), (std::vector<int64_t>{2, 4}));
    EXPECT_EQ(rows[0].value1, 20);
    EXPECT_EQ(rows[0].value2, 200);
    EXPECT_EQ(rows[1].value1, 40);
    EXPECT_EQ(rows[1].value2, 400);
    reader_.destroy_query_data_set(result);
}

TEST_F(QDSWithTimeGeneratorTest, OrOfTwoSeriesUnionsAndMarksMissingNull) {
    Expression* expression =
        new Expression(OR_EXPR, series_expr(device_, "s1", TimeFilter::eq(3)),
                       series_expr(device_, "s2", TimeFilter::eq(4)));
    ResultSet* result = query(expression, {"s1", "s2"});
    ASSERT_NE(result, nullptr);

    std::vector<RowSnapshot> rows;
    collect_rows(result, rows);
    ASSERT_EQ(timestamps(rows), (std::vector<int64_t>{3, 4}));
    EXPECT_EQ(rows[0].value1, 30);
    EXPECT_TRUE(rows[0].value2_is_null);
    EXPECT_EQ(rows[1].value1, 40);
    EXPECT_EQ(rows[1].value2, 400);
    reader_.destroy_query_data_set(result);
}

TEST_F(QDSWithTimeGeneratorTest, AndNodeAdvancesTheRightSeriesFirst) {
    // The left stream starts after the right one, so the AND cursor must
    // advance the right series before the streams can meet.
    Expression* expression = new Expression(
        AND_EXPR, series_expr(device_, "s1", TimeFilter::gt_eq(4)),
        series_expr(device_, "s2", TimeFilter::gt_eq(0)));
    ResultSet* result = query(expression, {"s1", "s2"});
    ASSERT_NE(result, nullptr);

    std::vector<RowSnapshot> rows;
    collect_rows(result, rows);
    ASSERT_EQ(timestamps(rows), (std::vector<int64_t>{4, 6}));
    EXPECT_EQ(rows[0].value1, 40);
    EXPECT_EQ(rows[0].value2, 400);
    EXPECT_EQ(rows[1].value1, 60);
    EXPECT_EQ(rows[1].value2, 600);
    reader_.destroy_query_data_set(result);
}

TEST_F(QDSWithTimeGeneratorTest, OrNodeAdvancesLeftSeriesFirst) {
    Expression* expression = new Expression(
        OR_EXPR, series_expr(device_, "s1", TimeFilter::gt_eq(1)),
        series_expr(device_, "s2", TimeFilter::eq(4)));
    ResultSet* result = query(expression, {"s1", "s2"});
    ASSERT_NE(result, nullptr);

    std::vector<RowSnapshot> rows;
    collect_rows(result, rows);
    ASSERT_EQ(timestamps(rows), (std::vector<int64_t>{1, 2, 3, 4, 5, 6, 7, 8}));
    EXPECT_EQ(rows[0].value1, 10);
    EXPECT_TRUE(rows[0].value2_is_null);
    EXPECT_EQ(rows[1].value2, 200);
    reader_.destroy_query_data_set(result);
}

TEST_F(QDSWithTimeGeneratorTest, OrNodeAdvancesRightSeriesFirst) {
    Expression* expression =
        new Expression(OR_EXPR, series_expr(device_, "s1", TimeFilter::eq(4)),
                       series_expr(device_, "s2", TimeFilter::eq(2)));
    ResultSet* result = query(expression, {"s1", "s2"});
    ASSERT_NE(result, nullptr);

    std::vector<RowSnapshot> rows;
    collect_rows(result, rows);
    ASSERT_EQ(timestamps(rows), (std::vector<int64_t>{2, 4}));
    EXPECT_EQ(rows[0].value1, 20);
    EXPECT_EQ(rows[0].value2, 200);
    EXPECT_EQ(rows[1].value1, 40);
    EXPECT_EQ(rows[1].value2, 400);
    reader_.destroy_query_data_set(result);
}

TEST_F(QDSWithTimeGeneratorTest, ValueAtStopsAfterSeriesIsExhausted) {
    // s1 keeps producing timestamps past s2's last value, so the value lookup
    // for s2 runs past the end of its scan and then short-circuits.
    Expression* expression = new Expression(
        OR_EXPR, series_expr(device_, "s1", TimeFilter::gt_eq(7)),
        series_expr(device_, "s2", TimeFilter::eq(2)));
    ResultSet* result = query(expression, {"s1", "s2"});
    ASSERT_NE(result, nullptr);

    std::vector<RowSnapshot> rows;
    collect_rows(result, rows);
    ASSERT_EQ(timestamps(rows), (std::vector<int64_t>{2, 7, 8}));
    EXPECT_EQ(rows[0].value1, 20);
    EXPECT_EQ(rows[0].value2, 200);
    EXPECT_EQ(rows[1].value1, 70);
    EXPECT_TRUE(rows[1].value2_is_null);
    EXPECT_EQ(rows[2].value1, 80);
    EXPECT_TRUE(rows[2].value2_is_null);
    reader_.destroy_query_data_set(result);
}

TEST_F(QDSWithTimeGeneratorTest, ValueAtBeginsAfterSeriesRange) {
    // s2 is selected but does not appear in the expression: its value lookup
    // starts at a timestamp past its last value, so the first scan attempt is
    // already exhausted.
    Expression* expression = series_expr(device_, "s1", TimeFilter::gt_eq(7));
    ResultSet* result = query(expression, {"s1", "s2"});
    ASSERT_NE(result, nullptr);

    std::vector<RowSnapshot> rows;
    collect_rows(result, rows);
    ASSERT_EQ(timestamps(rows), (std::vector<int64_t>{7, 8}));
    EXPECT_EQ(rows[0].value1, 70);
    EXPECT_TRUE(rows[0].value2_is_null);
    EXPECT_EQ(rows[1].value1, 80);
    EXPECT_TRUE(rows[1].value2_is_null);
    reader_.destroy_query_data_set(result);
}

TEST_F(QDSWithTimeGeneratorTest, StatisticsPrunedFilterReturnsEmptyResult) {
    ResultSet* result =
        query(series_expr(device_, "s1", TimeFilter::gt(1000)), {"s1"});
    ASSERT_NE(result, nullptr);
    bool has_next = true;
    ASSERT_EQ(result->next(has_next), E_OK);
    EXPECT_FALSE(has_next);
    EXPECT_EQ(result->get_metadata()->get_column_count(), 2U);
    reader_.destroy_query_data_set(result);
}

TEST_F(QDSWithTimeGeneratorTest, OrWithPrunedSeriesKeepsOtherSeries) {
    // s2 has no chunk that can satisfy t > 100, so its leaf is an empty
    // stream; the OR must still return s1's rows and pad s2 with NULLs.
    Expression* expression =
        new Expression(OR_EXPR, series_expr(device_, "s1", TimeFilter::eq(2)),
                       series_expr(device_, "s2", TimeFilter::gt(100)));
    ResultSet* result = query(expression, {"s1", "s2"});
    ASSERT_NE(result, nullptr);

    std::vector<RowSnapshot> rows;
    collect_rows(result, rows);
    ASSERT_EQ(timestamps(rows), (std::vector<int64_t>{2}));
    EXPECT_EQ(rows[0].value1, 20);
    EXPECT_EQ(rows[0].value2, 200);
    reader_.destroy_query_data_set(result);
}

TEST_F(QDSWithTimeGeneratorTest, AndWithPrunedSeriesReturnsEmptyResult) {
    Expression* expression =
        new Expression(AND_EXPR, series_expr(device_, "s1", TimeFilter::eq(2)),
                       series_expr(device_, "s2", TimeFilter::gt(100)));
    ResultSet* result = query(expression, {"s1", "s2"});
    ASSERT_NE(result, nullptr);
    bool has_next = true;
    ASSERT_EQ(result->next(has_next), E_OK);
    EXPECT_FALSE(has_next);
    reader_.destroy_query_data_set(result);
}

TEST_F(QDSWithTimeGeneratorTest, RowFilteredSeriesReturnsEmptyResult) {
    // 5 lies inside s2's [2, 6] statistics range, so chunk pruning keeps the
    // series but no row satisfies the filter.
    ResultSet* result =
        query(series_expr(device_, "s2", TimeFilter::eq(5)), {"s2"});
    ASSERT_NE(result, nullptr);
    bool has_next = true;
    ASSERT_EQ(result->next(has_next), E_OK);
    EXPECT_FALSE(has_next);
    reader_.destroy_query_data_set(result);
}

TEST_F(QDSWithTimeGeneratorTest, MissingSeriesFailsTheQuery) {
    ResultSet* result = nullptr;
    std::vector<Path> paths{series_path(device_, "missing")};
    EXPECT_NE(reader_.query(QueryExpression::create(
                                paths, series_expr(device_, "missing",
                                                   TimeFilter::gt_eq(0))),
                            result),
              E_OK);
    EXPECT_EQ(result, nullptr);
}

TEST_F(QDSWithTimeGeneratorTest, OrWithMissingMeasurementKeepsLiveSeries) {
    // A measurement that does not exist in the file yields an empty leaf (no
    // timestamps); the OR must still emit the existing series' rows and the
    // result must remain destroyable.
    Expression* expression =
        new Expression(OR_EXPR, series_expr(device_, "s1", TimeFilter::eq(2)),
                       series_expr(device_, "missing", TimeFilter::gt(0)));
    ResultSet* result = query(expression, {"s1"});
    ASSERT_NE(result, nullptr);

    std::vector<RowSnapshot> rows;
    collect_rows(result, rows);
    ASSERT_EQ(timestamps(rows), (std::vector<int64_t>{2}));
    EXPECT_EQ(rows[0].value1, 20);
    reader_.destroy_query_data_set(result);
}

TEST_F(QDSWithTimeGeneratorTest, AndWithMissingMeasurementReturnsNoRows) {
    // The missing measurement's empty leaf means the AND can never match.
    Expression* expression =
        new Expression(AND_EXPR, series_expr(device_, "s1", TimeFilter::eq(2)),
                       series_expr(device_, "missing", TimeFilter::gt(0)));
    ResultSet* result = query(expression, {"s1"});
    ASSERT_NE(result, nullptr);

    bool has_next = true;
    ASSERT_EQ(result->next(has_next), E_OK);
    EXPECT_FALSE(has_next);
    reader_.destroy_query_data_set(result);
}

TEST_F(QDSWithTimeGeneratorTest, OrWithMissingDeviceKeepsLiveSeries) {
    // A predicate on a device that does not exist also produces an empty leaf.
    Expression* expression = new Expression(
        OR_EXPR, series_expr(device_, "s1", TimeFilter::eq(2)),
        series_expr("root.qds_no_such_device", "x", TimeFilter::gt(0)));
    ResultSet* result = query(expression, {"s1"});
    ASSERT_NE(result, nullptr);

    std::vector<RowSnapshot> rows;
    collect_rows(result, rows);
    ASSERT_EQ(timestamps(rows), (std::vector<int64_t>{2}));
    EXPECT_EQ(rows[0].value1, 20);
    reader_.destroy_query_data_set(result);
}

class QDSWithTimeGeneratorMultiBlockTest : public ::testing::Test {
   protected:
    void SetUp() override {
        saved_block_memory_ = g_config_value_.tsblock_max_memory_;
        config_modified_ = false;
        ASSERT_EQ(libtsfile_init(), E_OK);
        g_config_value_.tsblock_max_memory_ = 2048;
        config_modified_ = true;
        file_ = unique_file_name("qds_with_timegenerator_blocks_test");
        std::remove(file_.c_str());
        write_file();
        ASSERT_EQ(reader_.open(file_), E_OK);
    }

    void TearDown() override {
        reader_.close();
        std::remove(file_.c_str());
        if (config_modified_) {
            g_config_value_.tsblock_max_memory_ = saved_block_memory_;
            config_modified_ = false;
        }
        libtsfile_destroy();
    }

    // 300 rows per series guarantee several TsBlocks per series at 2 KiB.
    void write_file() {
        TsFileWriter writer;
        ASSERT_EQ(writer.open(file_), E_OK);
        MeasurementSchema s1_schema("s1", INT64);
        MeasurementSchema s2_schema("s2", INT64);
        ASSERT_EQ(writer.register_timeseries(device_, s1_schema), E_OK);
        ASSERT_EQ(writer.register_timeseries(device_, s2_schema), E_OK);
        for (int64_t t = 1; t <= 300; ++t) {
            TsRecord record(t, device_);
            record.add_point("s1", static_cast<int64_t>(t));
            ASSERT_EQ(writer.write_record(record), E_OK);
        }
        for (int64_t t = 2; t <= 300; t += 2) {
            TsRecord record(t, device_);
            record.add_point("s2", static_cast<int64_t>(2 * t));
            ASSERT_EQ(writer.write_record(record), E_OK);
        }
        ASSERT_EQ(writer.flush(), E_OK);
        ASSERT_EQ(writer.close(), E_OK);
    }

    const std::string device_ = "root.qds_with_timegenerator_blocks";
    uint32_t saved_block_memory_ = 0;
    bool config_modified_ = false;
    std::string file_;
    TsFileReader reader_;
};

TEST_F(QDSWithTimeGeneratorMultiBlockTest, ScansAcrossMultipleTsBlocks) {
    std::vector<Path> paths{series_path(device_, "s1")};
    ResultSet* result = nullptr;
    ASSERT_EQ(reader_.query(
                  QueryExpression::create(
                      paths, series_expr(device_, "s1", TimeFilter::gt_eq(1))),
                  result),
              E_OK);
    ASSERT_NE(result, nullptr);

    std::vector<RowSnapshot> rows;
    collect_rows(result, rows);
    ASSERT_EQ(rows.size(), 300U);
    for (size_t i = 0; i < rows.size(); ++i) {
        const int64_t expected_time = static_cast<int64_t>(i) + 1;
        EXPECT_EQ(rows[i].timestamp, expected_time);
        EXPECT_EQ(rows[i].value1, expected_time);
    }
    reader_.destroy_query_data_set(result);
}

TEST_F(QDSWithTimeGeneratorMultiBlockTest,
       OrMergesSeriesAcrossBlockBoundaries) {
    Expression* expression = new Expression(
        OR_EXPR, series_expr(device_, "s1", TimeFilter::gt_eq(297)),
        series_expr(device_, "s2", TimeFilter::gt_eq(290)));
    std::vector<Path> paths{series_path(device_, "s1"),
                            series_path(device_, "s2")};
    ResultSet* result = nullptr;
    ASSERT_EQ(reader_.query(QueryExpression::create(paths, expression), result),
              E_OK);
    ASSERT_NE(result, nullptr);

    std::vector<RowSnapshot> rows;
    collect_rows(result, rows);
    // s2 contributes the even timestamps 290..300, s1 adds 297, 298, 299, 300.
    std::vector<int64_t> expected;
    for (int64_t t = 290; t <= 300; ++t) {
        if (t % 2 == 0 || t >= 297) {
            expected.push_back(t);
        }
    }
    EXPECT_EQ(timestamps(rows), expected);
    for (const auto& row : rows) {
        if (row.timestamp % 2 == 0) {
            EXPECT_EQ(row.value2, 2 * row.timestamp);
        } else {
            EXPECT_TRUE(row.value2_is_null);
        }
    }
    reader_.destroy_query_data_set(result);
}

}  // namespace
}  // namespace storage
