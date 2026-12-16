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

#include <atomic>
#include <chrono>
#include <cstdio>
#include <functional>
#include <memory>
#include <regex>

#include "common/config/config.h"
#include "common/statistic.h"
#include "common/tablet.h"
#include "file/write_file.h"
#include "reader/filter/field_filter.h"
#include "reader/filter/tag_filter.h"
#include "reader/filter/time_filter.h"
#include "reader/filter/time_operator.h"
#include "table_query_test_reader.h"
#include "utils/injection.h"
#include "writer/tsfile_table_writer.h"
#include "writer/tsfile_writer.h"

#ifdef _WIN32
#include <process.h>
#else
#include <unistd.h>
#endif

namespace {
using namespace common;
using namespace storage;
class TableFieldFilterTest
    : public ::testing::TestWithParam<std::tuple<bool, int>> {
   protected:
    void SetUp() override {
        libtsfile_init();
        saved_ = g_config_value_;
        g_config_value_.page_writer_max_point_num_ = 3;
        g_config_value_.parallel_read_enabled_ = std::get<0>(GetParam());
        // Parallel CTest processes can seed from the same clock tick.
#ifdef _WIN32
        const auto process_id = static_cast<uint64_t>(_getpid());
#else
        const auto process_id = static_cast<uint64_t>(getpid());
#endif
        static std::atomic<uint64_t> filename_counter{0};
        filename_ =
            "table_field_filter_" +
            std::to_string(
                std::chrono::steady_clock::now().time_since_epoch().count()) +
            "_" + std::to_string(process_id) + "_" +
            std::to_string(filename_counter.fetch_add(1)) + ".tsfile";
        WriteFile file;
        int flags = O_WRONLY | O_CREAT | O_TRUNC;
#ifdef _WIN32
        flags |= O_BINARY;
#endif
        ASSERT_EQ(file.create(filename_, flags, 0666), E_OK);
        std::vector<ColumnSchema> columns;
        columns.emplace_back("id", STRING, UNCOMPRESSED, PLAIN,
                             ColumnCategory::TAG);
        const std::vector<std::string> names{
            "v",     "i",         "flag",          "f",         "d",
            "s",     "text",      "blob",          "date",      "stamp",
            "empty", "tail_null", "nullable_flag", "chunk_null"};
        const std::vector<TSDataType> types{
            INT64, INT32, BOOLEAN,   FLOAT, DOUBLE, STRING,  TEXT,
            BLOB,  DATE,  TIMESTAMP, INT64, INT64,  BOOLEAN, INT64};
        for (size_t i = 0; i < names.size(); ++i)
            columns.emplace_back(names[i], types[i], UNCOMPRESSED, PLAIN,
                                 ColumnCategory::FIELD);
        TableSchema schema("t", columns);
        TsFileTableWriter writer(&file, &schema);
        for (int chunk = 0; chunk < 2; ++chunk) {
            Tablet tablet("t", schema.get_measurement_names(),
                          schema.get_data_types(),
                          schema.get_column_categories(), 14);
            for (int device = 0; device < 2; ++device) {
                for (int row = 0; row < 7; ++row) {
                    int index = device * 7 + row;
                    int t = chunk * 7 + row;
                    ASSERT_EQ(tablet.add_timestamp(index, base_ + t), E_OK);
                    const std::string id = "d" + std::to_string(device);
                    ASSERT_EQ(tablet.add_value(index, "id", id.c_str()), E_OK);
                    ASSERT_EQ(
                        tablet.add_value(index, "v", int64_t(t + device * 100)),
                        E_OK);
                    if (t % 3 != 0)
                        ASSERT_EQ(tablet.add_value(index, "i", int32_t(-t)),
                                  E_OK);
                    ASSERT_EQ(tablet.add_value(index, "flag", bool(t % 2)),
                              E_OK);
                    ASSERT_EQ(tablet.add_value(index, "f", float(t) + 0.25f),
                              E_OK);
                    ASSERT_EQ(tablet.add_value(index, "d", -double(t) - 0.5),
                              E_OK);
                    if (t % 3 == 0)
                        ASSERT_EQ(
                            tablet.add_value(index, "tail_null", int64_t(t)),
                            E_OK);
                    if (t % 3 != 0)
                        ASSERT_EQ(tablet.add_value(index, "nullable_flag",
                                                   bool(t % 2)),
                                  E_OK);
                    if (t < 7)
                        ASSERT_EQ(
                            tablet.add_value(index, "chunk_null", int64_t(t)),
                            E_OK);
                    const std::string bytes =
                        t % 2 ? std::string("a\0b", 3) : std::string();
                    for (const std::string& name : {"s", "text", "blob"})
                        ASSERT_EQ(tablet.add_value(
                                      index, name,
                                      String(bytes.data(), bytes.size())),
                                  E_OK);
                    ASSERT_EQ(
                        tablet.add_value(index, "date", int32_t(20260101 + t)),
                        E_OK);
                    ASSERT_EQ(
                        tablet.add_value(index, "stamp", int64_t(-base_ - t)),
                        E_OK);
                }
            }
            ASSERT_EQ(writer.write_table(tablet), E_OK);
            ASSERT_EQ(writer.flush(), E_OK);
        }
        ASSERT_EQ(writer.close(), E_OK);
    }
    void TearDown() override {
        std::remove(filename_.c_str());
        g_config_value_ = saved_;
        libtsfile_destroy();
    }
    std::vector<int64_t> scan_field(const std::vector<std::string>& columns,
                                    Expression::Ptr expr, int offset = 0,
                                    int limit = -1,
                                    std::unique_ptr<Filter> time = nullptr,
                                    const Expression* tag = nullptr) {
        TableQueryTestReader reader;
        EXPECT_EQ(reader.open(filename_), E_OK);
        ResultSet* result = nullptr;
        EXPECT_EQ(reader.query_table("t", columns, std::move(time), offset,
                                     limit, result, tag, expr.get(),
                                     std::get<1>(GetParam())),
                  E_OK);
        return read_times(reader, result, E_OK);
    }
    std::vector<int64_t> read_times(TsFileReader& reader, ResultSet* result,
                                    int expected_error) {
        std::vector<int64_t> times;
        if (!result) return times;
        bool next = false;
        int ret = E_OK;
        while ((ret = result->next(next)) == E_OK && next) {
            if (std::get<1>(GetParam()) <= 0) {
                times.push_back(result->get_value<int64_t>(1));
            } else {
                // has_next is idempotent until the block is consumed.
                EXPECT_EQ(result->next(next), E_OK);
                EXPECT_TRUE(next);
                TsBlock* block = nullptr;
                EXPECT_EQ(result->get_next_tsblock(block), E_OK);
                if (!block) break;
                RowIterator rows(block);
                while (rows.has_next()) {
                    uint32_t size = 0;
                    bool null = false;
                    int64_t timestamp = 0;
                    std::memcpy(&timestamp, rows.read(0, &size, &null),
                                sizeof(timestamp));
                    times.push_back(timestamp);
                    rows.next();
                }
            }
        }
        EXPECT_EQ(ret, expected_error);
        EXPECT_FALSE(next);
        // EOF and errors stay stable on repeated calls.
        EXPECT_EQ(result->next(next), expected_error);
        EXPECT_FALSE(next);
        reader.destroy_query_data_set(result);
        return times;
    }
    std::vector<int64_t> expected(const std::function<bool(int)>& predicate,
                                  int devices = 2) {
        std::vector<int64_t> out;
        for (int d = 0; d < devices; ++d)
            for (int t = 0; t < 14; ++t)
                if (predicate(t)) out.push_back(base_ + t);
        return out;
    }
    ConfigValue saved_;
    std::string filename_;
    const int64_t base_ = INT64_C(1099511627776);
};

TEST_P(TableFieldFilterTest, ResultOwnsTagAndFieldBindings) {
    TsFileReader reader;
    ASSERT_EQ(E_OK, reader.open(filename_));
    auto field = Expression::compare("v", Expression::CompareOp::EQ,
                                     Expression::Literal::float64(5.0));
    auto tag = Expression::compare("id", Expression::CompareOp::EQ,
                                   Expression::Literal::string("d0"));
    ResultSet* table = nullptr;
    ASSERT_EQ(E_OK, reader.queryByRow("t", {"i"}, 0, -1, table, tag.get(),
                                      field.get()));
    tag.reset();
    field.reset();
    bool next = false;
    ASSERT_EQ(E_OK, table->next(next));
    ASSERT_TRUE(next);
    EXPECT_EQ(base_ + 5, table->get_value<int64_t>(1));
    ASSERT_EQ(E_OK, table->next(next));
    EXPECT_FALSE(next);
    reader.destroy_query_data_set(table);
}

TEST_P(TableFieldFilterTest, LiveResultsSurviveQueriesWithOtherBatchSizes) {
    TsFileReader reader;
    ASSERT_EQ(E_OK, reader.open(filename_));
    ResultSet* raw = nullptr;
    ASSERT_EQ(E_OK, reader.queryByRow("t", {"v"}, 0, 2, raw));
    std::unique_ptr<ResultSet> rows(raw);

    ResultSet* missing = nullptr;
    EXPECT_EQ(E_TABLE_NOT_EXIST,
              reader.queryByRow("missing", {"v"}, 0, -1, missing, nullptr,
                                nullptr, 4));
    EXPECT_EQ(nullptr, missing);
    EXPECT_EQ(E_TABLE_NOT_EXIST,
              reader.query("missing", {"v"}, base_, base_ + 1, missing, nullptr,
                           nullptr, 4));
    EXPECT_EQ(nullptr, missing);

    bool next = false;
    ASSERT_EQ(E_OK, rows->next(next));
    ASSERT_TRUE(next);
    EXPECT_EQ(base_, rows->get_value<int64_t>(1));

    ASSERT_EQ(E_OK, reader.query("t", {"v"}, base_ + 2, base_ + 2, raw, nullptr,
                                 nullptr, 4));
    std::unique_ptr<ResultSet> batches(raw);
    ASSERT_EQ(E_OK, rows->next(next));
    ASSERT_TRUE(next);
    EXPECT_EQ(base_ + 1, rows->get_value<int64_t>(1));
    rows.reset();
    ASSERT_EQ(E_OK, batches->next(next));
    ASSERT_TRUE(next);
    TsBlock* block = nullptr;
    ASSERT_EQ(E_OK, batches->get_next_tsblock(block));
    ASSERT_NE(nullptr, block);
    EXPECT_GT(block->get_row_count(), 0u);
}

TEST(JavaTextTagQueryTest, FiltersDeviceSegmentsByTextTag) {
    // TsFileWriter.writeTable(TableViewTest.genTablet(genTableSchema(0), 0, 2))
    // writes two devices with five TEXT tags and timestamps 0 through 9.
    libtsfile_init();
    TsFileReader reader;
    ASSERT_EQ(E_OK, reader.open(std::string(TSFILE_CPP_SOURCE_DIR) +
                                "/test/reader/fixtures/java_text_tags.tsfile"));
    std::shared_ptr<TableSchema> schema;
    ASSERT_EQ(E_OK, reader.get_table_schema("testTable0", schema));
    ASSERT_EQ(TEXT, schema->get_column_schema("id1").data_type_);
    auto tag = Expression::compare("id1", Expression::CompareOp::EQ,
                                   Expression::Literal::string("1"));
    ResultSet* raw = nullptr;
    ASSERT_EQ(E_OK,
              reader.queryByRow("testTable0", {"s0"}, 0, -1, raw, tag.get()));
    std::unique_ptr<ResultSet> rows(raw);
    for (int64_t t = 0; t < 10; ++t) {
        bool next = false;
        ASSERT_EQ(E_OK, rows->next(next));
        ASSERT_TRUE(next);
        EXPECT_EQ(t, rows->get_value<int64_t>(1));
        EXPECT_EQ(1, rows->get_value<int64_t>(2));
    }
    bool next = true;
    EXPECT_EQ(E_OK, rows->next(next));
    EXPECT_FALSE(next);
    rows.reset();
    reader.close();
    libtsfile_destroy();
}

TEST_P(TableFieldFilterTest, TimeFilterLifetimeOnBindFailureAndResultClose) {
    class CountedTimeFilter : public TimeBetween {
       public:
        CountedTimeFilter(int64_t time, int& destructions)
            : TimeBetween(time, time, false), destructions_(destructions) {}
        ~CountedTimeFilter() override { ++destructions_; }

       private:
        int& destructions_;
    };

    TableQueryTestReader reader;
    ASSERT_EQ(E_OK, reader.open(filename_));
    int destructions = 0;
    auto time_filter = [&]() {
        return std::unique_ptr<Filter>(
            new CountedTimeFilter(base_ + 5, destructions));
    };
    ResultSet* result = nullptr;
    auto wrong_field = Expression::is_null("id");
    EXPECT_EQ(
        E_INVALID_ARG,
        reader.query_table("t", {"v"}, time_filter(), 0, -1, result, nullptr,
                           wrong_field.get(), std::get<1>(GetParam())));
    EXPECT_EQ(nullptr, result);
    EXPECT_EQ(1, destructions);

    ASSERT_EQ(E_OK,
              reader.query_table("t", {"v"}, time_filter(), 0, -1, result,
                                 nullptr, nullptr, std::get<1>(GetParam())));
    std::unique_ptr<ResultSet> rows(result);
    ASSERT_NE(nullptr, rows);
    bool has_next = false;
    ASSERT_EQ(E_OK, rows->next(has_next));
    ASSERT_TRUE(has_next);
    EXPECT_EQ(1, destructions);
    rows->close();
    EXPECT_EQ(2, destructions);
    rows.reset();
    EXPECT_EQ(2, destructions);
}

TEST_P(TableFieldFilterTest, PageAfterTimeRangeAndOptionalFilters) {
    TsFileReader reader;
    ASSERT_EQ(E_OK, reader.open(filename_));
    auto tag = Expression::compare("id", Expression::CompareOp::EQ,
                                   Expression::Literal::string("d1"));
    auto field = Expression::compare("flag", Expression::CompareOp::EQ,
                                     Expression::Literal::boolean(true));
    // In [2, 7] the matching odd timestamps are 3, 5 and 7 on each device.
    auto check = [&](const Expression* tag_filter,
                     const Expression* field_filter, int64_t expected_value) {
        ResultSet* rows = nullptr;
        ASSERT_EQ(E_OK, reader.query("t", {"v"}, base_ + 2, base_ + 7, 1, 1,
                                     rows, tag_filter, field_filter));
        bool next = false;
        ASSERT_EQ(E_OK, rows->next(next));
        ASSERT_TRUE(next);
        EXPECT_EQ(expected_value, rows->get_value<int64_t>(2));
        ASSERT_EQ(E_OK, rows->next(next));
        EXPECT_FALSE(next);
        reader.destroy_query_data_set(rows);
    };
    check(nullptr, nullptr, 3);
    check(tag.get(), nullptr, 103);
    check(nullptr, field.get(), 5);
    check(tag.get(), field.get(), 105);
}

TEST_P(TableFieldFilterTest, BindTagAgainstQuerySchemaAndRejectWrongCategory) {
    TsFileReader reader;
    ASSERT_EQ(E_OK, reader.open(filename_));
    auto tag = Expression::compare("id", Expression::CompareOp::EQ,
                                   Expression::Literal::string("d1"));
    TableSchema schema("other", {{"unused", STRING, ColumnCategory::TAG},
                                 {"id", STRING, ColumnCategory::TAG}});
    std::unique_ptr<TagFilter> bound;
    ASSERT_EQ(E_OK, TagFilter::bind(*tag, schema, bound));
    std::string d0 = "d0", d1 = "d1";
    EXPECT_TRUE(bound->matches({nullptr, &d0, &d1}));
    EXPECT_FALSE(bound->matches({nullptr, &d1, &d0}));
    ResultSet* rows = nullptr;
    ASSERT_EQ(E_OK,
              reader.queryByRow("t", {"v"}, 0, 1, rows, tag.get(), nullptr));
    tag.reset();
    bool next;
    ASSERT_EQ(E_OK, rows->next(next));
    ASSERT_TRUE(next);
    EXPECT_EQ(100, rows->get_value<int64_t>(2));
    reader.destroy_query_data_set(rows);
    auto wrong = Expression::is_null("v");
    EXPECT_EQ(E_COLUMN_NOT_EXIST,
              reader.queryByRow("t", {"v"}, 0, 0, rows, wrong.get(), nullptr));
    EXPECT_EQ(nullptr, rows);
    wrong = Expression::is_null("id");
    EXPECT_EQ(E_INVALID_ARG,
              reader.query("t", {"v"}, 0, 0, rows, nullptr, wrong.get()));
    EXPECT_EQ(nullptr, rows);
}

TEST_P(TableFieldFilterTest, AlignedBatchFilterAndOrUsesFilterOnlyColumns) {
    auto left = Expression::and_filter(
        Expression::compare("i", Expression::CompareOp::LE,
                            Expression::Literal::int32(-4)),
        Expression::compare("flag", Expression::CompareOp::EQ,
                            Expression::Literal::boolean(true)));
    auto right = Expression::is_not_null("tail_null");
    auto filter = Expression::or_filter(std::move(left), std::move(right));

    EXPECT_EQ(scan_field({"v"}, std::move(filter)), expected([](int t) {
                  const bool and_branch = t % 3 != 0 && t >= 4 && (t % 2 == 1);
                  const bool or_branch = t % 3 == 0;
                  return and_branch || or_branch;
              }));
}

TEST_P(TableFieldFilterTest, AlignedBatchFilterSupportsNotAndChunkNulls) {
    auto filter = Expression::not_filter(Expression::is_null("chunk_null"));
    EXPECT_EQ(scan_field({"v"}, std::move(filter)),
              expected([](int t) { return t < 7; }));
}

TEST_P(TableFieldFilterTest, AlignedBatchFilterNotComparisonExcludesNulls) {
    // NOT over a nullable comparison must exclude NULL rows (SQL three-valued
    // logic): NOT(i <= -5) == i > -5, and NULL > -5 is still NULL, not TRUE.
    auto filter = Expression::not_filter(Expression::compare(
        "i", Expression::CompareOp::LE, Expression::Literal::int32(-5)));
    EXPECT_EQ(scan_field({"v"}, std::move(filter)),
              expected([](int t) { return t % 3 != 0 && t < 5; }));
}

TEST_P(TableFieldFilterTest, AlignedBatchFilterAppliesOffsetAfterMask) {
    for (int offset : {0, 1, 3, 8}) {
        for (int limit : {0, 1, 4, -1}) {
            auto filter = Expression::compare("i", Expression::CompareOp::LE,
                                              Expression::Literal::int32(-5));
            auto all = expected([](int t) { return t % 3 != 0 && t >= 5; });
            auto begin = all.begin() + std::min<size_t>(offset, all.size());
            auto end = limit < 0
                           ? all.end()
                           : begin + std::min<size_t>(limit, all.end() - begin);
            std::vector<int64_t> wanted(begin, end);
            EXPECT_EQ(scan_field({"v"}, std::move(filter), offset, limit),
                      wanted);
        }
    }
}

TEST_P(TableFieldFilterTest, AlignedBatchFilterSharedProjectionColumn) {
    auto filter = Expression::compare("i", Expression::CompareOp::LE,
                                      Expression::Literal::int32(-5));
    EXPECT_EQ(scan_field({"i"}, std::move(filter)),
              expected([](int t) { return t % 3 != 0 && t >= 5; }));
}

TEST_P(TableFieldFilterTest, AlignedBatchFilterAllMatchFastPath) {
    auto filter = Expression::compare("v", Expression::CompareOp::GE,
                                      Expression::Literal::int64(0));
    EXPECT_EQ(scan_field({"v"}, std::move(filter)),
              expected([](int) { return true; }));
}

TEST_P(TableFieldFilterTest, AlignedBatchFilterAllNullFilterOnlyColumn) {
    auto filter = Expression::is_null("empty");
    EXPECT_EQ(scan_field({"v"}, std::move(filter)),
              expected([](int) { return true; }));
}

TEST_P(TableFieldFilterTest, AlignedBatchFilterCombinesTimeAndFieldMask) {
    auto filter = Expression::compare("i", Expression::CompareOp::LE,
                                      Expression::Literal::int32(-5));
    EXPECT_EQ(scan_field({"v"}, std::move(filter), 0, -1,
                         std::unique_ptr<Filter>(TimeFilter::between(
                             base_ + 7, base_ + 10, false))),
              expected([](int t) { return t >= 7 && t <= 10 && t % 3 != 0; }));
}

TEST_P(TableFieldFilterTest, AlignedBatchFilterSupportsStringLiterals) {
    auto filter = Expression::compare(
        "s", Expression::CompareOp::EQ,
        Expression::Literal::string(std::string("a\0b", 3)));
    EXPECT_EQ(scan_field({"v"}, std::move(filter)),
              expected([](int t) { return t % 2 == 1; }));
}

TEST_P(TableFieldFilterTest, TimeAndTagFiltersComposeWithFieldFilter) {
    auto tag = Expression::compare("id", Expression::CompareOp::EQ,
                                   Expression::Literal::string("d1"));
    auto field = Expression::compare("flag", Expression::CompareOp::EQ,
                                     Expression::Literal::boolean(false));
    EXPECT_EQ(scan_field({"id", "v"}, std::move(field), 1, 3,
                         std::unique_ptr<Filter>(TimeFilter::gt_eq(base_ + 5)),
                         tag.get()),
              std::vector<int64_t>({base_ + 8, base_ + 10, base_ + 12}));
}

TEST_P(TableFieldFilterTest, NullRowsOutsideValueStatisticsReachPredicate) {
    EXPECT_EQ(scan_field({"tail_null"}, Expression::is_null("tail_null"), 0, -1,
                         std::unique_ptr<Filter>(
                             TimeFilter::between(base_ + 1, base_ + 2, false))),
              expected([](int t) { return t == 1 || t == 2; }));
}

TEST_P(TableFieldFilterTest,
       TypedFieldsSupportFilterOnlyAndDuplicateProjection) {
    using Op = Expression::CompareOp;
    using Literal = Expression::Literal;
    for (const auto& name : {"s", "text", "blob"}) {
        auto predicate = Expression::and_filter(
            Expression::compare(name, Op::EQ,
                                Literal::string(std::string("a\0b", 3))),
            Expression::and_filter(
                Expression::compare("d", Op::LE, Literal::float64(-4.5)),
                Expression::compare("f", Op::LT, Literal::float32(10.25f))));
        EXPECT_EQ(scan_field({"v", "v"}, std::move(predicate)),
                  expected([](int t) { return t % 2 && t >= 4 && t < 10; }));
    }
    auto date = Expression::compare("date", Op::GE, Literal::int32(20260105));
    auto stamp =
        Expression::compare("stamp", Op::GE, Literal::int64(-base_ - 9));
    EXPECT_EQ(scan_field({"id"}, Expression::and_filter(std::move(date),
                                                        std::move(stamp))),
              expected([](int t) { return t >= 4 && t <= 9; }));
}

TEST_P(TableFieldFilterTest, NullOnlyChunksAndAcceptedRowPagination) {
    EXPECT_EQ(scan_field({"chunk_null"}, Expression::is_null("chunk_null")),
              expected([](int t) { return t >= 7; }));
    EXPECT_EQ(scan_field({"empty"}, Expression::is_null("empty"), 15, 2),
              std::vector<int64_t>({base_ + 1, base_ + 2}));
    EXPECT_EQ(scan_field({"empty"}, Expression::is_null("empty"), 1, 2,
                         std::unique_ptr<Filter>(
                             TimeFilter::between(base_ + 1, base_ + 2, false))),
              std::vector<int64_t>({base_ + 2, base_ + 1}));
    EXPECT_TRUE(
        scan_field({"empty"}, Expression::is_not_null("empty")).empty());
}

// REGEXP and NOT_REGEXP on string-valued FIELD columns (STRING, TEXT, BLOB)
// perform substring search over UTF-8 bytes (matching TagFilter's std::regex
// behavior; Unicode code-point alignment with Java is tracked separately),
// exclude NULL rows (including under NOT), and work across time-range and
// row-window queries even when the filtered column is omitted from projection.
TEST_P(TableFieldFilterTest, RegexpFiltersStringFieldsAcrossEntryPoints) {
    // Fixture string/text/blob columns store "a\0b" on odd t and "" on even t;
    // regex search must inspect the full byte range past embedded NUL bytes.
    for (const std::string& name : {"s", "text", "blob"}) {
        EXPECT_EQ(scan_field({"v"}, Expression::regexp(name, "b")),
                  expected([](int t) { return t % 2 == 1; }));
        EXPECT_EQ(scan_field({"v"}, Expression::regexp(name, "b", true)),
                  expected([](int t) { return t % 2 == 0; }));
        EXPECT_EQ(scan_field({"v"}, Expression::not_filter(
                                        Expression::regexp(name, "b"))),
                  expected([](int t) { return t % 2 == 0; }));
        EXPECT_EQ(scan_field({"v"}, Expression::regexp(name, "^b")),
                  std::vector<int64_t>{});
    }

    // Dedicated file covering substring match, non-match, NULL, UTF-8, empty
    // string, and an all-NULL chunk.
    const std::string regex_file = filename_ + ".regexp.tsfile";
    struct Cleanup {
        std::string path;
        ~Cleanup() { std::remove(path.c_str()); }
    } cleanup{regex_file};

    WriteFile file;
    int flags = O_WRONLY | O_CREAT | O_TRUNC;
#ifdef _WIN32
    flags |= O_BINARY;
#endif
    ASSERT_EQ(file.create(regex_file, flags, 0666), E_OK);
    TableSchema schema(
        "readings",
        {{"id", STRING, UNCOMPRESSED, PLAIN, ColumnCategory::TAG},
         {"v", INT32, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
         {"status", STRING, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
         {"note", TEXT, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
         {"raw", BLOB, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD}});
    TsFileTableWriter writer(&file, &schema);
    {
        Tablet tablet("readings", schema.get_measurement_names(),
                      schema.get_data_types(), schema.get_column_categories(),
                      5);
        const std::vector<std::string> statuses{"sensor-42", "offline", "",
                                                "读数2", ""};
        for (int r = 0; r < 5; ++r) {
            ASSERT_EQ(tablet.add_timestamp(r, r), E_OK);
            ASSERT_EQ(tablet.add_value(r, "id", "d0"), E_OK);
            ASSERT_EQ(tablet.add_value(r, "v", int32_t(r * 10)), E_OK);
            if (r != 2) {
                ASSERT_EQ(tablet.add_value(r, "status", statuses[r].c_str()),
                          E_OK);
                ASSERT_EQ(tablet.add_value(r, "note", statuses[r].c_str()),
                          E_OK);
                ASSERT_EQ(tablet.add_value(
                              r, "raw",
                              String(statuses[r].data(), statuses[r].size())),
                          E_OK);
            }
        }
        ASSERT_EQ(writer.write_table(tablet), E_OK);
        ASSERT_EQ(writer.flush(), E_OK);
    }
    // Second chunk leaves status/note/raw completely NULL to exercise
    // all-NULL chunk/page statistics pruning.
    {
        Tablet tablet("readings", schema.get_measurement_names(),
                      schema.get_data_types(), schema.get_column_categories(),
                      2);
        for (int r = 0; r < 2; ++r) {
            ASSERT_EQ(tablet.add_timestamp(r, 10 + r), E_OK);
            ASSERT_EQ(tablet.add_value(r, "id", "d0"), E_OK);
            ASSERT_EQ(tablet.add_value(r, "v", int32_t(100 + r)), E_OK);
        }
        ASSERT_EQ(writer.write_table(tablet), E_OK);
        ASSERT_EQ(writer.flush(), E_OK);
    }
    ASSERT_EQ(writer.close(), E_OK);

    const int batch_size = std::get<1>(GetParam());
    TsFileReader reader;
    ASSERT_EQ(reader.open(regex_file), E_OK);

    auto run_query = [&](bool by_row, const std::vector<std::string>& cols,
                         int64_t start, int64_t end, int offset, int limit,
                         const Expression& expr) {
        ResultSet* result = nullptr;
        const int ret =
            by_row ? reader.queryByRow("readings", cols, offset, limit, result,
                                       nullptr, &expr, batch_size)
                   : reader.query("readings", cols, start, end, offset, limit,
                                  result, nullptr, &expr, batch_size);
        EXPECT_EQ(ret, E_OK);
        return read_times(reader, result, E_OK);
    };

    for (bool by_row : {false, true}) {
        for (const auto& cols : std::vector<std::vector<std::string>>{
                 {"status"}, {"v"}, {"id", "v"}}) {
            // "sor-4" matches "sensor-42" (t=0); NOT_REGEXP and NOT(REGEXP)
            // match non-NULL non-matching rows (t=1,3,4) and exclude NULL rows
            // (t=2,10,11).
            EXPECT_EQ(run_query(by_row, cols, 0, 11, 0, -1,
                                *Expression::regexp("status", "sor-4")),
                      std::vector<int64_t>({0}));
            EXPECT_EQ(run_query(by_row, cols, 0, 11, 0, -1,
                                *Expression::regexp("status", "sor-4", true)),
                      std::vector<int64_t>({1, 3, 4}));
            EXPECT_EQ(run_query(by_row, cols, 0, 11, 0, -1,
                                *Expression::not_filter(
                                    Expression::regexp("status", "sor-4"))),
                      std::vector<int64_t>({1, 3, 4}));
            EXPECT_EQ(run_query(by_row, cols, 0, 11, 0, -1,
                                *Expression::not_filter(Expression::regexp(
                                    "status", "sor-4", true))),
                      std::vector<int64_t>({0}));
            EXPECT_EQ(run_query(by_row, cols, 0, 11, 0, -1,
                                *Expression::or_filter(
                                    Expression::regexp("status", "sor-4"),
                                    Expression::is_null("status"))),
                      std::vector<int64_t>({0, 2, 10, 11}));
            EXPECT_EQ(run_query(by_row, cols, 0, 11, 0, -1,
                                *Expression::regexp("status", "读数")),
                      std::vector<int64_t>({3}));
            // Narrow time/row window + TEXT and BLOB fields outside projection.
            EXPECT_EQ(run_query(by_row, cols, 0, 11, 0, -1,
                                *Expression::regexp("note", "sor-4")),
                      std::vector<int64_t>({0}));
            EXPECT_EQ(run_query(by_row, cols, 0, 11, 0, -1,
                                *Expression::regexp("raw", "sor-4")),
                      std::vector<int64_t>({0}));
            EXPECT_EQ(run_query(by_row, cols, 0, 2, 0, -1,
                                *Expression::regexp("note", "sor-4", true)),
                      by_row ? std::vector<int64_t>({1, 3, 4})
                             : std::vector<int64_t>({1}));
            EXPECT_EQ(run_query(by_row, cols, 0, 11, 1, 2,
                                *Expression::regexp("raw", "sor-4", true)),
                      std::vector<int64_t>({3, 4}));
        }
    }
    reader.close();
}

// Covers bind validation, statistics classification, direct TsBlock
// evaluation, and non-aligned table reads for FIELD REGEXP and NOT_REGEXP.
TEST(TableFieldRegexpTest, BindValidationStatisticsNonAlignedAndTsBlock) {
    struct LibInit {
        LibInit() { libtsfile_init(); }
        ~LibInit() { libtsfile_destroy(); }
    } lib_init;
    TableSchema schema(
        "t", {{"tag", STRING, UNCOMPRESSED, PLAIN, ColumnCategory::TAG},
              {"b", BOOLEAN, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
              {"i32", INT32, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
              {"i64", INT64, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
              {"f32", FLOAT, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
              {"f64", DOUBLE, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
              {"d", DATE, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
              {"ts", TIMESTAMP, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
              {"s", STRING, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
              {"txt", TEXT, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
              {"raw", BLOB, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD}});

    for (bool negated : {false, true}) {
        for (const std::string& ok_col : {"s", "txt", "raw", "S"}) {
            FieldFilter::Ptr bound;
            EXPECT_EQ(E_OK, FieldFilter::bind(
                                *Expression::regexp(ok_col, "sor-4", negated),
                                schema, bound));
            EXPECT_NE(nullptr, bound);
        }
        for (const std::string& bad_type :
             {"b", "i32", "i64", "f32", "f64", "d", "ts"}) {
            FieldFilter::Ptr bound;
            EXPECT_EQ(
                E_NOT_SUPPORT,
                FieldFilter::bind(*Expression::regexp(bad_type, ".*", negated),
                                  schema, bound))
                << bad_type;
            EXPECT_EQ(nullptr, bound);
        }
        FieldFilter::Ptr bound;
        EXPECT_EQ(E_INVALID_ARG,
                  FieldFilter::bind(*Expression::regexp("s", "[", negated),
                                    schema, bound));
        EXPECT_EQ(E_INVALID_ARG,
                  FieldFilter::bind(*Expression::regexp("tag", ".*", negated),
                                    schema, bound));
        EXPECT_EQ(
            E_COLUMN_NOT_EXIST,
            FieldFilter::bind(*Expression::regexp("missing", ".*", negated),
                              schema, bound));

        // Manually constructed REGEXP/NOT_REGEXP node with null pattern.
        Expression missing_pattern(negated ? NOT_REGEXP : REGEXP);
        missing_pattern.operand_.reset(
            new Expression::Operand("s", Expression::CompareOp::EQ, {}, {}));
        EXPECT_EQ(E_INVALID_ARG,
                  FieldFilter::bind(missing_pattern, schema, bound));
    }

    // Statistics classification: all-NULL pages prune to None; non-empty
    // pages stay Possible (never None or All), including with mismatched stats.
    using Match = FieldFilter::StatisticsMatch;
    StringStatistic empty_stat, populated_stat;
    populated_stat.count_ = 3;
    Int64Statistic numeric_stat;
    numeric_stat.update(1, int64_t(42));
    const FieldFilter::Statistics empty_stats{{"s", {&empty_stat, PLAIN}}};
    const FieldFilter::Statistics non_empty_stats{
        {"s", {&populated_stat, PLAIN}}};
    const FieldFilter::Statistics mismatched_stats{
        {"s", {&numeric_stat, PLAIN}}};

    FieldFilter::Ptr re_filter, not_re_filter, negated_re, re_or_null;
    ASSERT_EQ(E_OK, FieldFilter::bind(*Expression::regexp("s", "sor-4"), schema,
                                      re_filter));
    ASSERT_EQ(E_OK, FieldFilter::bind(*Expression::regexp("s", "sor-4", true),
                                      schema, not_re_filter));
    ASSERT_EQ(E_OK, FieldFilter::bind(*Expression::not_filter(
                                          Expression::regexp("s", "sor-4")),
                                      schema, negated_re));
    ASSERT_EQ(E_OK, FieldFilter::bind(
                        *Expression::or_filter(Expression::regexp("s", "sor-4"),
                                               Expression::is_null("s")),
                        schema, re_or_null));
    EXPECT_EQ(Match::None, re_filter->classify(empty_stats, 3));
    EXPECT_EQ(Match::None, not_re_filter->classify(empty_stats, 3));
    EXPECT_EQ(Match::None, negated_re->classify(empty_stats, 3));
    EXPECT_EQ(Match::All, re_or_null->classify(empty_stats, 3));
    EXPECT_EQ(Match::Possible, re_filter->classify(non_empty_stats, 3));
    EXPECT_EQ(Match::Possible, not_re_filter->classify(non_empty_stats, 3));
    EXPECT_EQ(Match::Possible, negated_re->classify(non_empty_stats, 3));
    EXPECT_EQ(Match::Possible, re_filter->classify(mismatched_stats, 1));
    EXPECT_EQ(Match::Possible, not_re_filter->classify(mismatched_stats, 1));

    // Direct TsBlock evaluation path (FieldFilter::evaluate).
    TupleDesc tuple;
    tuple.push_back(g_time_column_schema);
    tuple.push_back(ColumnSchema("s", STRING, UNCOMPRESSED, PLAIN));
    TsBlock block(&tuple, 4);
    ASSERT_EQ(E_OK, block.init());
    RowAppender appender(&block);
    const std::string nul_str("a\0b", 3);
    for (int r = 0; r < 4; ++r) {
        ASSERT_TRUE(appender.add_row());
        int64_t ts = r;
        appender.append(0, reinterpret_cast<const char*>(&ts), sizeof(ts));
        if (r == 0)
            appender.append(1, "sensor-42", 9);
        else if (r == 1)
            appender.append(1, "offline", 7);
        else if (r == 2)
            appender.append_null(1);
        else
            appender.append(1, nul_str.data(), nul_str.size());
    }
    SelectionMask mask;
    ASSERT_EQ(E_OK, re_filter->evaluate(block, {"s"}, mask));
    EXPECT_TRUE(mask.test(0));
    EXPECT_FALSE(mask.test(1));
    EXPECT_FALSE(mask.test(2));
    EXPECT_FALSE(mask.test(3));
    ASSERT_EQ(E_OK, not_re_filter->evaluate(block, {"s"}, mask));
    EXPECT_FALSE(mask.test(0));
    EXPECT_TRUE(mask.test(1));
    EXPECT_FALSE(mask.test(2));
    EXPECT_TRUE(mask.test(3));
    ASSERT_EQ(E_OK, negated_re->evaluate(block, {"s"}, mask));
    EXPECT_FALSE(mask.test(0));
    EXPECT_TRUE(mask.test(1));
    EXPECT_FALSE(mask.test(2));
    EXPECT_TRUE(mask.test(3));
    FieldFilter::Ptr nul_filter;
    ASSERT_EQ(E_OK, FieldFilter::bind(*Expression::regexp("s", "b"), schema,
                                      nul_filter));
    ASSERT_EQ(E_OK, nul_filter->evaluate(block, {"s"}, mask));
    EXPECT_FALSE(mask.test(0));
    EXPECT_FALSE(mask.test(1));
    EXPECT_FALSE(mask.test(2));
    EXPECT_TRUE(mask.test(3));

    // Runtime type guard: evaluating a bound string REGEXP/NOT_REGEXP filter
    // against a non-string column in a TsBlock returns E_NOT_SUPPORT.
    TupleDesc int_tuple;
    int_tuple.push_back(g_time_column_schema);
    int_tuple.push_back(ColumnSchema("s", INT32, UNCOMPRESSED, PLAIN));
    TsBlock int_block(&int_tuple, 1);
    ASSERT_EQ(E_OK, int_block.init());
    RowAppender int_appender(&int_block);
    ASSERT_TRUE(int_appender.add_row());
    int64_t int_ts = 0;
    int32_t int_val = 42;
    int_appender.append(0, reinterpret_cast<const char*>(&int_ts),
                        sizeof(int_ts));
    int_appender.append(1, reinterpret_cast<const char*>(&int_val),
                        sizeof(int_val));
    EXPECT_EQ(E_NOT_SUPPORT, re_filter->evaluate(int_block, {"s"}, mask));
    EXPECT_EQ(E_NOT_SUPPORT, not_re_filter->evaluate(int_block, {"s"}, mask));

    // Non-aligned table path (SingleDeviceTsBlockReader::satisfy_field_filter).
#ifdef _WIN32
    const auto process_id = static_cast<uint64_t>(_getpid());
#else
    const auto process_id = static_cast<uint64_t>(getpid());
#endif
    const std::string nonaligned_path =
        "table_field_regexp_nonaligned_" +
        std::to_string(
            std::chrono::steady_clock::now().time_since_epoch().count()) +
        "_" + std::to_string(process_id) + ".tsfile";
    struct Cleanup {
        std::string path;
        ~Cleanup() { std::remove(path.c_str()); }
    } cleanup{nonaligned_path};
    {
        WriteFile file;
        int flags = O_WRONLY | O_CREAT | O_TRUNC;
#ifdef _WIN32
        flags |= O_BINARY;
#endif
        ASSERT_EQ(E_OK, file.create(nonaligned_path, flags, 0666));
        TsFileWriter writer;
        ASSERT_EQ(E_OK, writer.init(&file));
        writer.set_generate_table_schema(false);
        const std::vector<ColumnSchema> cols{
            {"id", STRING, UNCOMPRESSED, PLAIN, ColumnCategory::TAG},
            {"v", INT32, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
            {"status", STRING, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD}};
        ASSERT_EQ(E_OK, writer.register_table(
                            std::make_shared<TableSchema>("t", cols)));
        std::vector<MeasurementSchema*> measurements{
            new MeasurementSchema("v", INT32, PLAIN, UNCOMPRESSED),
            new MeasurementSchema("status", STRING, PLAIN, UNCOMPRESSED)};
        ASSERT_EQ(E_OK, writer.register_timeseries("t.d0", measurements));
        for (int r = 0; r < 3; ++r) {
            TsRecord rec(r, "t.d0");
            rec.add_point("v", int32_t(r * 10));
            if (r == 0)
                rec.add_point("status", String("sensor-42", 9));
            else if (r == 1)
                rec.add_point("status", String("offline", 7));
            ASSERT_EQ(E_OK, writer.write_record(rec));
        }
        ASSERT_EQ(E_OK, writer.flush());
        ASSERT_EQ(E_OK, writer.close());
    }
    TsFileReader reader;
    ASSERT_EQ(E_OK, reader.open(nonaligned_path));
    for (bool negated : {false, true}) {
        auto expr = Expression::regexp("status", "sor-4", negated);
        for (bool by_row : {false, true}) {
            ResultSet* rs = nullptr;
            ASSERT_EQ(E_OK, by_row ? reader.queryByRow("t", {"v"}, 0, -1, rs,
                                                       nullptr, expr.get())
                                   : reader.query("t", {"v"}, 0, 2, 0, -1, rs,
                                                  nullptr, expr.get()));
            std::vector<int64_t> times;
            bool has_next = false;
            while (rs->next(has_next) == E_OK && has_next)
                times.push_back(rs->get_value<int64_t>(1));
            reader.destroy_query_data_set(rs);
            EXPECT_EQ(times, std::vector<int64_t>(
                                 {negated ? int64_t(1) : int64_t(0)}));
        }
    }
    reader.close();
}

// Runtime std::regex_error during FIELD regex evaluation must fail the query
// with E_INVALID_ARG instead of silently treating the row as matched or
// unmatched.
TEST(TableFieldRegexpTest,
     RuntimeRegexErrorPropagatesFromEvaluationAndQueries) {
    struct LibInit {
        LibInit() { libtsfile_init(); }
        ~LibInit() { libtsfile_destroy(); }
    } lib_init;

    struct InjectionGuard {
        explicit InjectionGuard(const char* point, int count_down = 0)
            : point_(point) {
            common::enable_injection(point_, count_down);
        }
        ~InjectionGuard() { disable(); }
        void disable() {
            if (active_) {
                common::disable_injection(point_);
                active_ = false;
            }
        }
        const char* point_;
        bool active_ = true;
    };

    TableSchema schema(
        "t", {{"id", STRING, UNCOMPRESSED, PLAIN, ColumnCategory::TAG},
              {"v", INT32, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
              {"status", STRING, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD}});

    const std::string pattern = "^ok$";
    const std::string value = "ok";

    std::vector<Expression::Ptr> predicates;
    predicates.push_back(Expression::regexp("status", pattern, false));
    predicates.push_back(Expression::regexp("status", pattern, true));
    predicates.push_back(
        Expression::not_filter(Expression::regexp("status", pattern, false)));
    predicates.push_back(
        Expression::not_filter(Expression::regexp("status", pattern, true)));

    // Direct FieldFilter::evaluate (TsBlock) and evaluate_columns (ColumnView)
    // paths must return E_INVALID_ARG rather than E_OK.
    TupleDesc tuple;
    tuple.push_back(g_time_column_schema);
    tuple.push_back(ColumnSchema("status", STRING, UNCOMPRESSED, PLAIN));
    TsBlock block(&tuple, 1);
    ASSERT_EQ(E_OK, block.init());
    RowAppender appender(&block);
    ASSERT_TRUE(appender.add_row());
    int64_t ts0 = 0;
    appender.append(0, reinterpret_cast<const char*>(&ts0), sizeof(ts0));
    appender.append(1, value.data(), static_cast<uint32_t>(value.size()));

    const uint8_t notnull = 0x80;
    const String string_val(const_cast<char*>(value.data()),
                            static_cast<uint32_t>(value.size()));
    FieldFilter::ColumnView view;
    view.name = "status";
    view.type = STRING;
    view.string_values = &string_val;
    view.notnull_bitmap = &notnull;
    view.notnull_bitmap_size = 1;
    view.value_count = 1;

    // Inject std::regex_error directly instead of relying on STL-specific
    // backtracking limits: libstdc++ has no runtime match limit and MSVC's
    // recursive error_stack probe overflows the 1 MiB stack under Debug+ASan.
    for (const auto& expr : predicates) {
        FieldFilter::Ptr filter;
        ASSERT_EQ(E_OK, FieldFilter::bind(*expr, schema, filter));
        SelectionMask mask;
        {
            InjectionGuard injection("field_filter_regex_error", 0);
            EXPECT_EQ(E_INVALID_ARG, filter->evaluate(block, {"status"}, mask));
            EXPECT_EQ(E_INVALID_ARG, filter->evaluate_columns({view}, 1, mask));
        }
    }

#if defined(_LIBCPP_VERSION)
    // Also exercise an uninjected std::regex_search runtime error on libc++,
    // which enforces a non-recursive complexity limit.
    {
        const std::string complex_pattern = "^(a+)+b$";
        const std::string trigger_value = std::string(16, 'a') + "c";
        bool stdlib_threw = false;
        try {
            const std::regex compiled(complex_pattern);
            (void)std::regex_search(trigger_value.data(),
                                    trigger_value.data() + trigger_value.size(),
                                    compiled);
        } catch (const std::regex_error&) {
            stdlib_threw = true;
        }
        if (stdlib_threw) {
            TsBlock complex_block(&tuple, 1);
            ASSERT_EQ(E_OK, complex_block.init());
            RowAppender complex_appender(&complex_block);
            ASSERT_TRUE(complex_appender.add_row());
            complex_appender.append(0, reinterpret_cast<const char*>(&ts0),
                                    sizeof(ts0));
            complex_appender.append(
                1, trigger_value.data(),
                static_cast<uint32_t>(trigger_value.size()));
            const String trigger_str(
                const_cast<char*>(trigger_value.data()),
                static_cast<uint32_t>(trigger_value.size()));
            FieldFilter::ColumnView complex_view = view;
            complex_view.string_values = &trigger_str;

            FieldFilter::Ptr filter;
            ASSERT_EQ(E_OK,
                      FieldFilter::bind(
                          *Expression::regexp("status", complex_pattern, false),
                          schema, filter));
            SelectionMask mask;
            EXPECT_EQ(E_INVALID_ARG,
                      filter->evaluate(complex_block, {"status"}, mask));
            EXPECT_EQ(E_INVALID_ARG,
                      filter->evaluate_columns({complex_view}, 1, mask));
        }
    }
#endif

#ifdef _WIN32
    const auto process_id = static_cast<uint64_t>(_getpid());
#else
    const auto process_id = static_cast<uint64_t>(getpid());
#endif
    const std::string suffix =
        std::to_string(
            std::chrono::steady_clock::now().time_since_epoch().count()) +
        "_" + std::to_string(process_id) + ".tsfile";
    const std::string aligned_path =
        "table_field_regexp_error_aligned_" + suffix;
    const std::string nonaligned_path =
        "table_field_regexp_error_nonaligned_" + suffix;
    struct Cleanup {
        std::string a;
        std::string b;
        ~Cleanup() {
            std::remove(a.c_str());
            std::remove(b.c_str());
        }
    } cleanup{aligned_path, nonaligned_path};

    // Aligned file with two chunks so both first-read (fail_after=0) and
    // mid-stream chunk 1 (fail_after=1) failures are covered.
    {
        WriteFile file;
        int flags = O_WRONLY | O_CREAT | O_TRUNC;
#ifdef _WIN32
        flags |= O_BINARY;
#endif
        ASSERT_EQ(E_OK, file.create(aligned_path, flags, 0666));
        TsFileTableWriter writer(&file, &schema);
        {
            Tablet tablet("t", schema.get_measurement_names(),
                          schema.get_data_types(),
                          schema.get_column_categories(), 1);
            ASSERT_EQ(E_OK, tablet.add_timestamp(0, 0));
            ASSERT_EQ(E_OK, tablet.add_value(0, "id", "d0"));
            ASSERT_EQ(E_OK, tablet.add_value(0, "v", int32_t(10)));
            ASSERT_EQ(E_OK, tablet.add_value(0, "status", "ok"));
            ASSERT_EQ(E_OK, writer.write_table(tablet));
            ASSERT_EQ(E_OK, writer.flush());
        }
        {
            Tablet tablet("t", schema.get_measurement_names(),
                          schema.get_data_types(),
                          schema.get_column_categories(), 1);
            ASSERT_EQ(E_OK, tablet.add_timestamp(0, 1));
            ASSERT_EQ(E_OK, tablet.add_value(0, "id", "d0"));
            ASSERT_EQ(E_OK, tablet.add_value(0, "v", int32_t(20)));
            ASSERT_EQ(E_OK, tablet.add_value(0, "status", "later"));
            ASSERT_EQ(E_OK, writer.write_table(tablet));
            ASSERT_EQ(E_OK, writer.flush());
        }
        ASSERT_EQ(E_OK, writer.close());
    }

    // Non-aligned file with one row.
    {
        WriteFile file;
        int flags = O_WRONLY | O_CREAT | O_TRUNC;
#ifdef _WIN32
        flags |= O_BINARY;
#endif
        ASSERT_EQ(E_OK, file.create(nonaligned_path, flags, 0666));
        TsFileWriter writer;
        ASSERT_EQ(E_OK, writer.init(&file));
        writer.set_generate_table_schema(false);
        ASSERT_EQ(E_OK,
                  writer.register_table(std::make_shared<TableSchema>(schema)));
        std::vector<MeasurementSchema*> measurements{
            new MeasurementSchema("v", INT32, PLAIN, UNCOMPRESSED),
            new MeasurementSchema("status", STRING, PLAIN, UNCOMPRESSED)};
        ASSERT_EQ(E_OK, writer.register_timeseries("t.d0", measurements));
        TsRecord rec(1, "t.d0");
        rec.add_point("v", int32_t(20));
        rec.add_point("status", String(const_cast<char*>(value.data()),
                                       static_cast<uint32_t>(value.size())));
        ASSERT_EQ(E_OK, writer.write_record(rec));
        ASSERT_EQ(E_OK, writer.flush());
        ASSERT_EQ(E_OK, writer.close());
    }

    auto verify_error = [&](TsFileReader& reader, bool by_row, int batch_size,
                            int64_t start_time, int64_t end_time,
                            const Expression& expr, int fail_after) {
        InjectionGuard injection("field_filter_regex_error", fail_after);
        ResultSet* rs = nullptr;
        ASSERT_EQ(E_OK, by_row
                            ? reader.queryByRow("t", {"v"}, 0, -1, rs, nullptr,
                                                &expr, batch_size)
                            : reader.query("t", {"v"}, start_time, end_time, 0,
                                           -1, rs, nullptr, &expr, batch_size));
        ASSERT_NE(nullptr, rs);
        int ret = E_OK;
        if (batch_size > 0) {
            TsBlock* out = nullptr;
            while ((ret = rs->get_next_tsblock(out)) == E_OK) {
                ASSERT_NE(nullptr, out);
            }
            EXPECT_EQ(E_INVALID_ARG, ret);
            // Disable injection before re-reading to verify error latching.
            injection.disable();
            EXPECT_EQ(E_INVALID_ARG, rs->get_next_tsblock(out));
        } else {
            bool has_next = false;
            while ((ret = rs->next(has_next)) == E_OK && has_next) {
            }
            EXPECT_EQ(E_INVALID_ARG, ret);
            EXPECT_FALSE(has_next);
            // Disable injection before re-reading to verify error latching.
            injection.disable();
            EXPECT_EQ(E_INVALID_ARG, rs->next(has_next));
            EXPECT_FALSE(has_next);
        }
        reader.destroy_query_data_set(rs);
    };

    TsFileReader aligned_reader;
    ASSERT_EQ(E_OK, aligned_reader.open(aligned_path));
    for (const auto& expr : predicates) {
        for (int batch_size : {-1, 1, 4}) {
            for (bool by_row : {false, true}) {
                verify_error(aligned_reader, by_row, batch_size, 0, 1, *expr,
                             1);
                if (!by_row) {
                    // Start directly on chunk 1 (first-read failure).
                    verify_error(aligned_reader, false, batch_size, 1, 1, *expr,
                                 0);
                }
            }
        }
    }
    aligned_reader.close();

    TsFileReader nonaligned_reader;
    ASSERT_EQ(E_OK, nonaligned_reader.open(nonaligned_path));
    for (const auto& expr : predicates) {
        for (int batch_size : {-1, 4}) {
            for (bool by_row : {false, true}) {
                verify_error(nonaligned_reader, by_row, batch_size, 0, 1, *expr,
                             0);
            }
        }
    }
    nonaligned_reader.close();
}

INSTANTIATE_TEST_SUITE_P(RowAndBatchParallelModes, TableFieldFilterTest,
                         ::testing::Combine(::testing::Bool(),
                                            ::testing::Values(-1, 1, 4)));
}  // namespace
