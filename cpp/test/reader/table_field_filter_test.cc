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

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <functional>
#include <memory>

#include "common/config/config.h"
#include "common/tablet.h"
#include "file/write_file.h"
#include "reader/filter/tag_filter.h"
#include "reader/filter/time_filter.h"
#include "reader/filter/time_operator.h"
#include "table_query_test_reader.h"
#include "writer/tsfile_table_writer.h"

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
                                     Expression::Literal::float64(5.9));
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

TEST(UnicodeTagQueryTest, ReadsJavaLeafAndInternalDeviceIndexes) {
    // Java TsFileWriter, t(id STRING TAG, v INT64 FIELD), index degrees 2
    // and 256. NULL or "A" -> 10, U+1F600 -> 11, U+FF21 -> 12.
    // UTF-8 byte order misses a different device in each index shape.
    libtsfile_init();
    for (const char* file :
         {"java_unicode_tags.tsfile", "java_unicode_tags_leaf.tsfile"}) {
        SCOPED_TRACE(file);
        TsFileReader reader;
        ASSERT_EQ(E_OK, reader.open(std::string(TSFILE_CPP_SOURCE_DIR) +
                                    "/test/reader/fixtures/" + file));
        auto check = [&](const Expression* filter,
                         std::vector<int64_t> expected) {
            ResultSet* raw = nullptr;
            ASSERT_EQ(E_OK, reader.queryByRow("t", {"v"}, 0, -1, raw, filter));
            std::unique_ptr<ResultSet> rows(raw);
            std::vector<int64_t> actual;
            bool next = false;
            for (;;) {
                ASSERT_EQ(E_OK, rows->next(next));
                if (!next) break;
                actual.push_back(rows->get_value<int64_t>(2));
            }
            std::sort(actual.begin(), actual.end());
            EXPECT_EQ(expected, actual);
        };
        using E = Expression;
        auto eq = [](const char* tag) {
            return E::compare("id", E::CompareOp::EQ, E::Literal::string(tag));
        };
        check(nullptr, {10, 11, 12});
        check(eq("\U0001F600").get(), {11});
        check(eq("\uFF21").get(), {12});
        check(eq("\U0001F601").get(), {});
        reader.close();
    }
    libtsfile_destroy();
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

INSTANTIATE_TEST_SUITE_P(RowAndBatchParallelModes, TableFieldFilterTest,
                         ::testing::Combine(::testing::Bool(),
                                            ::testing::Values(-1, 1, 4)));
}  // namespace
