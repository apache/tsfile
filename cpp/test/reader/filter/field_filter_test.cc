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

#include "reader/filter/field_filter.h"

#include <gtest/gtest.h>

#include <cmath>
#include <limits>
#include <random>
#include <tuple>

#include "common/schema.h"
#include "common/statistic.h"
#include "reader/filter/bind_expression.h"
#include "reader/filter/selection_mask.h"

namespace storage {
namespace {

FieldFilter::Ptr bind_field(Expression::Ptr expr,
                            common::TSDataType type = common::INT64) {
    std::vector<common::ColumnSchema> columns;
    for (const auto& name : expr->referenced_columns())
        columns.emplace_back(name, type, common::UNCOMPRESSED, common::PLAIN,
                             common::ColumnCategory::FIELD);
    TableSchema schema("t", columns);
    FieldFilter::Ptr filter;
    EXPECT_EQ(common::E_OK, FieldFilter::bind(*expr, schema, filter));
    return filter;
}

TEST(FieldFilterTest, MissingNotOperandsStayInvalidAfterRewriting) {
    using namespace common;
    using A = Expression;
    TableSchema schema(
        "t", {{"v", INT64, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD}});
    for (int shape = 0; shape < 5; ++shape) {
        A::Ptr filter;
        if (shape > 0) {
            auto left = shape % 2 == 0 ? A::Ptr() : A::is_null("v");
            auto right = shape % 2 == 0 ? A::is_null("v") : A::Ptr();
            filter = shape <= 2
                         ? A::and_filter(std::move(left), std::move(right))
                         : A::or_filter(std::move(left), std::move(right));
        }
        for (int depth = 1; depth <= 8; ++depth) {
            SCOPED_TRACE(::testing::Message() << shape << ":" << depth);
            filter = A::not_filter(std::move(filter));
            ASSERT_NE(filter, nullptr);
            FieldFilter::Ptr bound;
            EXPECT_EQ(FieldFilter::bind(*filter, schema, bound), E_INVALID_ARG);
            EXPECT_EQ(bound, nullptr);
        }
    }
}

TEST(FieldFilterTest, AlternatingNotPreservesNullSemanticsAfterBinding) {
    using A = Expression;
    const int levels = 32;
    auto expr = A::is_null("v");
    for (int height = 1; height < levels; ++height) {
        expr = A::not_filter(A::and_filter(std::move(expr), A::is_null("v")));
    }
    TableSchema schema("t", {{"v", common::INT64, common::UNCOMPRESSED,
                              common::PLAIN, common::ColumnCategory::FIELD}});
    FieldFilter::Ptr bound;
    ASSERT_EQ(common::E_OK, FieldFilter::bind(*expr, schema, bound));
    FieldFilter::ColumnView v;
    v.name = "v";
    v.type = common::INT64;
    SelectionMask mask;
    ASSERT_EQ(common::E_OK, bound->evaluate_columns({v}, 1, mask));
    EXPECT_EQ((levels % 2) == 1, mask.test(0));
}

TEST(FieldFilterTest, ColumnViewsRejectTruncatedBuffersAndOffsets) {
    using namespace common;
    using A = Expression;
    const uint8_t bitmap = 0x90;  // rows 0 and 3 have values
    const int64_t values[] = {4, 9};
    const String strings[] = {String("a", 1), String("b", 1)};
    for (bool text : {false, true}) {
        FieldFilter::ColumnView view;
        view.name = "v";
        view.type = text ? STRING : INT64;
        view.notnull_bitmap = &bitmap;
        view.notnull_bitmap_size = 1;
        view.fixed_values = reinterpret_cast<const char*>(values);
        view.string_values = strings;
        view.value_count = 2;
        auto filter = bind_field(A::is_not_null("v"), view.type);
        SelectionMask mask;
        ASSERT_EQ(filter->evaluate_columns({view}, 4, mask), E_OK);
        EXPECT_EQ(mask.count_ones(), 2U);
        view.value_count = 1;
        EXPECT_EQ(filter->evaluate_columns({view}, 4, mask), E_INVALID_ARG);
        view.value_count = 2;
        view.row_offset = 8;
        EXPECT_EQ(filter->evaluate_columns({view}, 1, mask), E_INVALID_ARG);
        view.row_offset = UINT32_MAX;
        EXPECT_EQ(filter->evaluate_columns({view}, 2, mask), E_INVALID_ARG);
        view.row_offset = 3;
        view.nonnull_start = 1;
        ASSERT_EQ(filter->evaluate_columns({view}, 1, mask), E_OK);
        EXPECT_TRUE(mask.test(0));
        view.nonnull_start = 2;
        EXPECT_EQ(filter->evaluate_columns({view}, 1, mask), E_INVALID_ARG);
        view.notnull_bitmap = nullptr;
        view.nonnull_start = 0;
        view.value_count = 0;
        ASSERT_EQ(bind_field(A::is_null("v"), view.type)
                      ->evaluate_columns({view}, 4, mask),
                  E_OK);
        EXPECT_EQ(mask.count_ones(), 4U);
    }
}

TEST(FieldFilterTest, NumericBindingAllowsExactConversionsAndFloatingRounding) {
    using namespace common;
    using A = Expression;
    using L = A::Literal;
    using Case = std::tuple<TSDataType, L, L>;
    const double infinity = std::numeric_limits<double>::infinity();
    const double nan = std::numeric_limits<double>::quiet_NaN();
    const float maximum = std::numeric_limits<float>::max();
    const double overflow = double(maximum) + std::ldexp(1.0, 103);
    const std::vector<Case> cases{
        {INT64, L::int32(10), L::int64(10)},
        {INT32, L::int64(INT32_MIN), L::int32(INT32_MIN)},
        {INT32, L::float64(INT32_MAX), L::int32(INT32_MAX)},
        {INT32, L::float64(1.0), L::int32(1)},
        {INT64, L::float64(-std::ldexp(1.0, 63)), L::int64(INT64_MIN)},
        {INT64, L::float64(std::nextafter(std::ldexp(1.0, 63), 0.0)),
         L::int64(9223372036854774784LL)},
        {DATE, L::int64(1), L::int32(1)},
        {TIMESTAMP, L::int32(10), L::int64(10)},
        {FLOAT, L::int64(16777218), L::float32(16777218)},
        {DOUBLE, L::int64(9007199254740994LL), L::float64(9007199254740994.0)},
        {DOUBLE, L::int64(INT64_MIN), L::float64(-std::ldexp(1.0, 63))},
        {FLOAT, L::float64(0.1), L::float32(0.1F)},
        {FLOAT, L::float64(std::nextafter(double(maximum), infinity)),
         L::float32(maximum)},
        {FLOAT, L::float64(std::nextafter(overflow, 0.0)), L::float32(maximum)},
        {FLOAT, L::float64(infinity), L::float32(infinity)},
        {FLOAT, L::float64(std::nextafter(-overflow, 0.0)),
         L::float32(-maximum)},
        {FLOAT, L::float64(-infinity), L::float32(-infinity)},
        {FLOAT, L::float64(nan), L::float32(nan)},
        {FLOAT, L::float64(-0.0), L::float32(-0.0F)},
        {DOUBLE, L::float32(1.9F), L::float64(1.89999997615814208984375)}};
    for (const auto& item : cases) {
        const TSDataType type = std::get<0>(item);
        const L& input = std::get<1>(item);
        const L& expected = std::get<2>(item);
        SCOPED_TRACE(::testing::Message()
                     << int(type) << ":" << int(input.type));
        L actual = input;
        ASSERT_EQ(detail::bind_literal(actual, type), E_OK);
        ASSERT_EQ(actual.type, expected.type);
        if (actual.type == INT32) {
            EXPECT_EQ(actual.int32_value, expected.int32_value);
        } else if (actual.type == INT64) {
            EXPECT_EQ(actual.int64_value, expected.int64_value);
        } else if (actual.type == FLOAT) {
            if (std::isnan(expected.float_value)) {
                EXPECT_TRUE(std::isnan(actual.float_value));
            } else {
                EXPECT_EQ(actual.float_value, expected.float_value);
                EXPECT_EQ(std::signbit(actual.float_value),
                          std::signbit(expected.float_value));
            }
        } else {
            if (std::isnan(expected.double_value)) {
                EXPECT_TRUE(std::isnan(actual.double_value));
            } else {
                EXPECT_EQ(actual.double_value, expected.double_value);
                EXPECT_EQ(std::signbit(actual.double_value),
                          std::signbit(expected.double_value));
            }
        }
    }
}

TEST(FieldFilterTest, NumericBindingRejectsLossyConversions) {
    using namespace common;
    using L = Expression::Literal;
    const double limit = std::ldexp(1.0, 63);
    const double infinity = std::numeric_limits<double>::infinity();
    const double overflow =
        double(std::numeric_limits<float>::max()) + std::ldexp(1.0, 103);
    const std::vector<std::pair<TSDataType, L>> cases{
        {INT32, L::int64(4294967297LL)},
        {INT32, L::int64(int64_t(INT32_MIN) - 1)},
        {INT32, L::int64(int64_t(INT32_MAX) + 1)},
        {INT32, L::float64(1.5)},
        {INT32, L::float32(-1.9F)},
        {INT32, L::float64(infinity)},
        {INT64, L::float32(-infinity)},
        {INT64, L::float64(std::numeric_limits<double>::quiet_NaN())},
        {INT64, L::float64(limit)},
        {INT64, L::float64(std::nextafter(-limit, -infinity))},
        {DATE, L::int64(4294967297LL)},
        {TIMESTAMP, L::float64(-0.1)},
        {FLOAT, L::int32(16777217)},
        {FLOAT, L::int64(-16777217)},
        {DOUBLE, L::int64(9007199254740993LL)},
        {DOUBLE, L::int64(INT64_MAX)},
        {FLOAT, L::float64(overflow)},
        {FLOAT, L::float64(-overflow)}};
    for (const auto& item : cases) {
        L actual = item.second;
        EXPECT_EQ(detail::bind_literal(actual, item.first), E_TYPE_NOT_MATCH)
            << int(item.first) << ":" << int(actual.type);
    }
}

TEST(SelectionMaskTest, BooleanOperationsAndTrailingBits) {
    SelectionMask left(70);
    SelectionMask right(70);
    for (uint32_t row : {0U, 2U, 63U, 64U, 69U}) left.set_one(row);
    for (uint32_t row : {1U, 2U, 64U}) right.set_one(row);

    left.and_with(right);
    EXPECT_EQ(left.count_ones(), 2U);
    EXPECT_TRUE(left.test(2));
    EXPECT_TRUE(left.test(64));

    left.or_with(right);
    EXPECT_EQ(left.count_ones(), 3U);
    left.invert();
    EXPECT_EQ(left.count_ones(), 67U);
    EXPECT_FALSE(left.test(2));
    EXPECT_TRUE(left.test(69));
}

TEST(SelectionMaskTest, NextSetBitAndClearFrom) {
    SelectionMask mask(130);
    for (uint32_t row : {0U, 63U, 64U, 129U}) mask.set_one(row);
    uint32_t value = 0;
    EXPECT_TRUE(mask.next_set_bit(0, value));
    EXPECT_EQ(value, 0U);
    EXPECT_TRUE(mask.next_set_bit(1, value));
    EXPECT_EQ(value, 63U);
    EXPECT_TRUE(mask.next_set_bit(64, value));
    EXPECT_EQ(value, 64U);
    EXPECT_TRUE(mask.next_set_bit(65, value));
    EXPECT_EQ(value, 129U);
    mask.clear_from(64);
    EXPECT_EQ(mask.count_ones(), 2U);
    EXPECT_FALSE(mask.test(64));
    EXPECT_FALSE(mask.test(129));
}

TEST(SelectionMaskTest, SelectedRunsCrossWordBoundariesAndStopAtRowCount) {
    SelectionMask mask(137);
    for (uint32_t row = 3; row < 130; ++row) mask.set_one(row);
    mask.set_one(136);
    uint32_t begin = 0, end = 0;
    ASSERT_TRUE(mask.next_selected_run(0, begin, end));
    EXPECT_EQ(begin, 3U);
    EXPECT_EQ(end, 130U);
    ASSERT_TRUE(mask.next_selected_run(63, begin, end));
    EXPECT_EQ(begin, 63U);
    EXPECT_EQ(end, 130U);
    ASSERT_TRUE(mask.next_selected_run(end, begin, end));
    EXPECT_EQ(begin, 136U);
    EXPECT_EQ(end, 137U);
    EXPECT_FALSE(mask.next_selected_run(end, begin, end));
    mask.set_all();
    ASSERT_TRUE(mask.next_selected_run(0, begin, end));
    EXPECT_EQ(begin, 0U);
    EXPECT_EQ(end, 137U);
    ASSERT_TRUE(mask.next_selected_run(64, begin, end));
    EXPECT_EQ(begin, 64U);
    EXPECT_EQ(end, 137U);
    mask.invert();
    EXPECT_FALSE(mask.next_selected_run(0, begin, end));
    EXPECT_FALSE(SelectionMask(0).next_selected_run(0, begin, end));
}

TEST(SelectionMaskTest, SelectedRunsMatchScalarOracle) {
    std::mt19937 random(1026);
    for (uint32_t size : {1U, 63U, 64U, 65U, 127U, 130U, 257U, 1025U}) {
        for (int iteration = 0; iteration < 8; ++iteration) {
            SelectionMask mask(size);
            for (uint32_t row = 0; row < size; ++row) {
                if ((random() & 7U) < static_cast<uint32_t>(iteration))
                    mask.set_one(row);
            }
            for (uint32_t from = 0; from <= size; ++from) {
                uint32_t expected_begin = from;
                while (expected_begin < size && !mask.test(expected_begin))
                    ++expected_begin;
                uint32_t expected_end = expected_begin;
                while (expected_end < size && mask.test(expected_end))
                    ++expected_end;
                uint32_t begin = 0, end = 0;
                const bool found = mask.next_selected_run(from, begin, end);
                ASSERT_EQ(found, expected_begin < size);
                if (found) {
                    EXPECT_EQ(begin, expected_begin);
                    EXPECT_EQ(end, expected_end);
                }
            }
        }
    }
}

using Match = FieldFilter::StatisticsMatch;

TEST(FieldFilterTest, PageStatisticsAreConservative) {
    Int64Statistic statistic;
    statistic.count_ = 5;
    statistic.min_value_ = 10;
    statistic.max_value_ = 20;
    const FieldFilter::Statistics stats{{"a", {&statistic, common::PLAIN}}};

    auto below = bind_field(Expression::compare("a", Expression::CompareOp::LT,
                                                Expression::Literal::int64(5)));
    EXPECT_EQ(Match::None, below->classify(stats, 5));

    auto overlap = bind_field(Expression::compare(
        "a", Expression::CompareOp::LE, Expression::Literal::int64(10)));
    EXPECT_NE(Match::None, overlap->classify(stats, 5));

    auto is_null = bind_field(Expression::is_null("a"));
    EXPECT_EQ(Match::None, is_null->classify(stats, 5));
    statistic.count_ = 4;
    EXPECT_NE(Match::None, is_null->classify(stats, 5));

    auto missing = bind_field(Expression::compare(
        "missing", Expression::CompareOp::EQ, Expression::Literal::int64(1)));
    EXPECT_NE(Match::None, missing->classify(stats, 5));
}

TEST(FieldFilterTest, UnknownRowCountCannotProveWholePageMatches) {
    using Field = Expression;
    Int64Statistic empty, values;
    values.update(1, int64_t(5));
    values.update(2, int64_t(15));
    const FieldFilter::Statistics stats{{"a", {&empty, common::PLAIN}},
                                        {"b", {&values, common::PLAIN}}};
    auto filter = bind_field(Field::or_filter(
        Field::is_not_null("a"),
        Field::compare("b", Field::CompareOp::GT, Field::Literal::int64(10))));

    EXPECT_EQ(Match::Possible, filter->classify(stats, 0));
}

TEST(FieldFilterTest, PageStatisticsAllMatchIsConservative) {
    Int64Statistic statistic;
    statistic.count_ = 5;
    statistic.min_value_ = 10;
    statistic.max_value_ = 20;
    const FieldFilter::Statistics stats{{"a", {&statistic, common::PLAIN}}};

    auto ge = bind_field(Expression::compare("a", Expression::CompareOp::GE,
                                             Expression::Literal::int64(10)));
    EXPECT_EQ(Match::All, ge->classify(stats, 5));

    auto lt = bind_field(Expression::compare("a", Expression::CompareOp::LT,
                                             Expression::Literal::int64(21)));
    EXPECT_EQ(Match::All, lt->classify(stats, 5));

    auto strict_lt = bind_field(Expression::compare(
        "a", Expression::CompareOp::LT, Expression::Literal::int64(20)));
    EXPECT_NE(Match::All, strict_lt->classify(stats, 5));

    auto not_null = bind_field(Expression::is_not_null("a"));
    EXPECT_EQ(Match::All, not_null->classify(stats, 5));
    statistic.count_ = 4;
    EXPECT_NE(Match::All, not_null->classify(stats, 5));
    auto is_null = bind_field(Expression::is_null("a"));
    statistic.count_ = 0;
    EXPECT_EQ(Match::All, is_null->classify(stats, 5));

    statistic.count_ = 5;
    auto combined = bind_field(Expression::and_filter(
        Expression::compare("a", Expression::CompareOp::GE,
                            Expression::Literal::int64(10)),
        Expression::is_not_null("a")));
    EXPECT_EQ(Match::All, combined->classify(stats, 5));
}

TEST(FieldFilterTest, CollectsReferencedColumnsOnce) {
    auto left = Expression::compare("a", Expression::CompareOp::EQ,
                                    Expression::Literal::int32(1));
    auto right = Expression::or_filter(
        Expression::is_null("b"),
        Expression::compare("a", Expression::CompareOp::GT,
                            Expression::Literal::int32(3)));
    auto root = Expression::and_filter(std::move(left), std::move(right));
    EXPECT_EQ(root->referenced_columns(), (std::vector<std::string>{"a", "b"}));
}

TEST(FieldFilterTest, NaNStatisticsCannotProvePageMatchesOrExclusion) {
    const auto check = [](Statistic& stat, const Expression::Literal& literal) {
        const FieldFilter::Statistics stats{{"v", {&stat, common::PLAIN}}};
        for (auto op : {Expression::CompareOp::EQ, Expression::CompareOp::NE,
                        Expression::CompareOp::LT, Expression::CompareOp::LE,
                        Expression::CompareOp::GT, Expression::CompareOp::GE}) {
            auto filter =
                bind_field(Expression::compare("v", op, literal), literal.type);
            EXPECT_EQ(Match::Possible, filter->classify(stats, 3));
            auto negated = bind_field(
                Expression::not_filter(Expression::compare("v", op, literal)),
                literal.type);
            EXPECT_EQ(Match::Possible, negated->classify(stats, 3));
        }
    };
    FloatStatistic floats;
    DoubleStatistic doubles;
    for (int r = 0; r < 3; ++r) {
        floats.update(r,
                      r == 1 ? std::numeric_limits<float>::quiet_NaN() : 1.0f);
        doubles.update(r,
                       r == 1 ? std::numeric_limits<double>::quiet_NaN() : 1.0);
    }
    check(floats, Expression::Literal::float32(1));
    check(doubles, Expression::Literal::float64(1));
}

TEST(FieldFilterTest, FiniteFloatingStatisticsRetainFastPaths) {
    FloatStatistic floats;
    DoubleStatistic doubles;
    for (int r = 0; r < 3; ++r) {
        floats.update(r, 1.0f);
        doubles.update(r, 1.0);
    }
    auto f = bind_field(Expression::compare("v", Expression::CompareOp::EQ,
                                            Expression::Literal::float32(1)),
                        common::FLOAT);
    auto d = bind_field(Expression::compare("v", Expression::CompareOp::EQ,
                                            Expression::Literal::float64(1)),
                        common::DOUBLE);
    EXPECT_EQ(Match::All, f->classify({{"v", {&floats, common::PLAIN}}}, 3));
    EXPECT_EQ(Match::All, d->classify({{"v", {&doubles, common::PLAIN}}}, 3));
    auto below =
        bind_field(Expression::compare("v", Expression::CompareOp::LT,
                                       Expression::Literal::float32(0)),
                   common::FLOAT);
    EXPECT_EQ(Match::None,
              below->classify({{"v", {&floats, common::PLAIN}}}, 3));
}

TEST(FieldFilterTest, NegatedFloatingStatisticsPreserveSafeShortcuts) {
    using A = Expression;
    FloatStatistic floats;
    DoubleStatistic doubles;
    for (int value : {10, 15, 20}) {
        floats.update(value, static_cast<float>(value));
        doubles.update(value, static_cast<double>(value));
    }
    for (bool is_float : {true, false}) {
        const FieldFilter::Statistics stats{
            {"v",
             {is_float ? static_cast<Statistic*>(&floats)
                       : static_cast<Statistic*>(&doubles),
              common::PLAIN}}};
        for (auto op : {A::CompareOp::LT, A::CompareOp::LE, A::CompareOp::GT,
                        A::CompareOp::GE}) {
            for (double threshold :
                 {-std::numeric_limits<double>::infinity(), 0.0, 10.0, 15.0,
                  20.0, 30.0, std::numeric_limits<double>::infinity()}) {
                SCOPED_TRACE(::testing::Message()
                             << is_float << ":" << int(op) << ":" << threshold);
                int matches = 0;
                for (double value : {10.0, 15.0, 20.0}) {
                    bool comparison = false;
                    switch (op) {
                        case A::CompareOp::LT:
                            comparison = value < threshold;
                            break;
                        case A::CompareOp::LE:
                            comparison = value <= threshold;
                            break;
                        case A::CompareOp::GT:
                            comparison = value > threshold;
                            break;
                        case A::CompareOp::GE:
                            comparison = value >= threshold;
                            break;
                        default:
                            FAIL() << "unexpected ordered comparison";
                    }
                    matches += !comparison;
                }
                const auto literal =
                    is_float
                        ? A::Literal::float32(static_cast<float>(threshold))
                        : A::Literal::float64(threshold);
                auto filter =
                    bind_field(A::not_filter(A::compare("v", op, literal)),
                               (is_float ? common::FLOAT : common::DOUBLE));
                EXPECT_EQ(filter->classify(stats, 3) != Match::None,
                          matches != 0);
                EXPECT_EQ(filter->classify(stats, 3) == Match::All,
                          matches == 3);
                // The same non-NULL statistics can describe a page with
                // another NULL row, which must never match a comparison.
                EXPECT_EQ(filter->classify(stats, 4) != Match::None,
                          matches != 0);
                EXPECT_NE(Match::All, filter->classify(stats, 4));
                auto original =
                    bind_field(A::compare("v", op, literal),
                               (is_float ? common::FLOAT : common::DOUBLE));
                auto twice = bind_field(
                    A::not_filter(A::not_filter(A::compare("v", op, literal))),
                    (is_float ? common::FLOAT : common::DOUBLE));
                EXPECT_EQ(twice->classify(stats, 3),
                          original->classify(stats, 3));
            }
            const auto nan =
                is_float ? A::Literal::float32(
                               std::numeric_limits<float>::quiet_NaN())
                         : A::Literal::float64(
                               std::numeric_limits<double>::quiet_NaN());
            auto filter =
                bind_field(A::not_filter(A::compare("v", op, nan)),
                           (is_float ? common::FLOAT : common::DOUBLE));
            EXPECT_EQ(Match::Possible, filter->classify(stats, 3));
        }
        auto mismatched =
            bind_field(A::not_filter(A::compare("v", A::CompareOp::LT,
                                                A::Literal::int32(15))),
                       common::INT32);
        EXPECT_EQ(Match::Possible, mismatched->classify(stats, 3));
    }
}

}  // namespace
}  // namespace storage
