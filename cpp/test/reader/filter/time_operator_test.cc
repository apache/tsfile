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

#include "reader/filter/time_operator.h"

#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <limits>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "common/global.h"
#include "common/record.h"
#include "common/schema.h"
#include "common/statistic.h"
#include "reader/expression.h"
#include "reader/filter/and_filter.h"
#include "reader/filter/or_filter.h"
#include "reader/tsfile_reader.h"
#include "writer/tsfile_writer.h"

#if defined(_WIN32)
#include <process.h>
#define TIME_OP_GETPID _getpid
#else
#include <unistd.h>
#define TIME_OP_GETPID getpid
#endif

namespace storage {
namespace {

using namespace common;

using Range = std::pair<int64_t, int64_t>;

Statistic make_stat(int64_t start_time, int64_t end_time) {
    Statistic stat;
    stat.start_time_ = start_time;
    stat.end_time_ = end_time;
    return stat;
}

bool satisfy_stat(Filter& filter, int64_t start_time, int64_t end_time) {
    Statistic stat = make_stat(start_time, end_time);
    return filter.satisfy(&stat);
}

std::vector<Range> collect_time_ranges(Filter& filter) {
    std::unique_ptr<std::vector<TimeRange*>> raw(filter.get_time_ranges());
    std::vector<Range> ranges;
    for (TimeRange* range : *raw) {
        ranges.emplace_back(range->start_time_, range->end_time_);
        delete range;
    }
    return ranges;
}

std::vector<bool> run_batch(Filter& filter, const std::vector<int64_t>& times) {
    std::unique_ptr<bool[]> mask =
        times.empty() ? nullptr
                      : std::unique_ptr<bool[]>(new bool[times.size()]);
    const int pass = filter.satisfy_batch_time(
        times.data(), static_cast<int>(times.size()), mask.get());
    std::vector<bool> result(times.size());
    int counted = 0;
    for (size_t i = 0; i < times.size(); ++i) {
        result[i] = mask[i];
        if (mask[i]) {
            ++counted;
        }
    }
    EXPECT_EQ(pass, counted);
    return result;
}

// Six and five elements exercise both the vector width and the scalar tail on
// every platform (NEON processes pairs, the SSE/AVX2 kernel processes quads).
const std::vector<int64_t> kSixTimes = {1, 2, 3, 4, 5, 6};

TEST(TimeOperatorTest, TimeBetweenBoundarySemantics) {
    TimeBetween between(3, 5, /*not_between=*/false);
    Statistic overlap = make_stat(4, 8);
    Statistic below = make_stat(1, 2);
    Statistic above = make_stat(6, 9);
    EXPECT_TRUE(between.satisfy(&overlap));
    EXPECT_FALSE(between.satisfy(&below));
    EXPECT_FALSE(between.satisfy(&above));

    EXPECT_TRUE(between.satisfy(3, 0));
    EXPECT_TRUE(between.satisfy(5, 0));
    EXPECT_FALSE(between.satisfy(2, 0));
    EXPECT_FALSE(between.satisfy(6, 0));
    EXPECT_TRUE(between.satisfy(4, common::String("ignored")));
    EXPECT_FALSE(between.satisfy(6, common::String("ignored")));

    EXPECT_TRUE(between.satisfy_start_end_time(2, 4));
    EXPECT_FALSE(between.satisfy_start_end_time(6, 8));
    EXPECT_TRUE(between.contain_start_end_time(3, 5));
    EXPECT_FALSE(between.contain_start_end_time(2, 5));

    EXPECT_EQ(collect_time_ranges(between), (std::vector<Range>{{3, 5}}));
    EXPECT_FALSE(between.is_unbounded_time_filter());
    EXPECT_TRUE(between.is_contiguous_time_filter());
    EXPECT_EQ(between.get_filter_type(), TIME_FILTER);

    EXPECT_EQ(run_batch(between, kSixTimes),
              (std::vector<bool>{false, false, true, true, true, false}));
}

TEST(TimeOperatorTest, TimeBetweenNotBetweenSemantics) {
    TimeBetween not_between(3, 5, /*not_between=*/true);
    Statistic inside = make_stat(4, 4);
    Statistic outside = make_stat(6, 9);
    EXPECT_FALSE(not_between.satisfy(&inside));
    EXPECT_TRUE(not_between.satisfy(&outside));

    EXPECT_FALSE(not_between.satisfy(4, 0));
    EXPECT_TRUE(not_between.satisfy(6, 0));
    EXPECT_TRUE(not_between.satisfy(2, common::String("ignored")));

    EXPECT_TRUE(not_between.satisfy_start_end_time(0, 2));
    EXPECT_TRUE(not_between.contain_start_end_time(6, 8));
    EXPECT_FALSE(not_between.contain_start_end_time(4, 5));

    EXPECT_EQ(collect_time_ranges(not_between),
              (std::vector<Range>{{std::numeric_limits<int64_t>::min(), 2},
                                  {6, std::numeric_limits<int64_t>::max()}}));
    EXPECT_FALSE(not_between.is_contiguous_time_filter());
    EXPECT_EQ(run_batch(not_between, kSixTimes),
              (std::vector<bool>{true, true, false, false, false, true}));
}

// Regression (TsFile-191): NOT BETWEEN's statistic-level pruning used to
// keep a page only when it lay entirely outside [value1_, value2_], so a page
// that partially overlapped the interval was silently skipped even though it
// contained out-of-interval times. The correct test is "may contain a time
// outside the interval": start_time_ < value1_ || end_time_ > value2_.
TEST(TimeOperatorTest, TimeBetweenNotBetweenStatisticPartialOverlap) {
    TimeBetween not_between(3, 5, /*not_between=*/true);

    // Pages partially overlapping [3, 5] still contain times outside it (e.g.
    // 2 or 6), so NOT BETWEEN must keep them. The old pruning returned false
    // here and silently dropped matching rows.
    EXPECT_TRUE(satisfy_stat(not_between, 2, 4));
    EXPECT_TRUE(satisfy_stat(not_between, 4, 6));
    EXPECT_TRUE(satisfy_stat(not_between, 2, 6));

    // Pages wholly inside [3, 5] match nothing and are correctly pruned.
    EXPECT_FALSE(satisfy_stat(not_between, 3, 4));
    EXPECT_FALSE(satisfy_stat(not_between, 3, 3));
    EXPECT_FALSE(satisfy_stat(not_between, 5, 5));
    EXPECT_FALSE(satisfy_stat(not_between, 3, 5));

    // Pages wholly outside the interval are kept.
    EXPECT_TRUE(satisfy_stat(not_between, 1, 2));
    EXPECT_TRUE(satisfy_stat(not_between, 6, 9));
}

TEST(TimeOperatorTest, TimeBetweenInvertedRange) {
    TimeBetween inverted(5, 3, /*not_between=*/false);
    Statistic any = make_stat(0, 100);
    EXPECT_FALSE(inverted.satisfy(&any));
    EXPECT_FALSE(inverted.satisfy(4, 0));
    EXPECT_FALSE(inverted.satisfy_start_end_time(0, 100));
    EXPECT_FALSE(inverted.contain_start_end_time(0, 100));
    EXPECT_TRUE(collect_time_ranges(inverted).empty());

    TimeBetween inverted_not(5, 3, /*not_between=*/true);
    EXPECT_TRUE(inverted_not.satisfy(&any));
    EXPECT_TRUE(inverted_not.satisfy(4, 0));
    EXPECT_TRUE(inverted_not.satisfy_start_end_time(0, 100));
    EXPECT_EQ(collect_time_ranges(inverted_not),
              (std::vector<Range>{{std::numeric_limits<int64_t>::min(),
                                   std::numeric_limits<int64_t>::max()}}));

    TimeBetween unbounded(std::numeric_limits<int64_t>::min(),
                          std::numeric_limits<int64_t>::max(),
                          /*not_between=*/false);
    EXPECT_TRUE(unbounded.is_unbounded_time_filter());
}

TEST(TimeOperatorTest, TimeInSemantics) {
    TimeIn in({2, 8}, /*not_in=*/false);
    Statistic any = make_stat(10, 20);
    EXPECT_TRUE(in.satisfy(&any));
    EXPECT_TRUE(in.satisfy(2, 0));
    EXPECT_FALSE(in.satisfy(5, 0));
    EXPECT_TRUE(in.satisfy(8, common::String("ignored")));
    EXPECT_FALSE(in.satisfy(9, common::String("ignored")));
    EXPECT_FALSE(in.satisfy_start_end_time(3, 7));
    EXPECT_EQ(collect_time_ranges(in), (std::vector<Range>{{2, 2}, {8, 8}}));
    EXPECT_EQ(run_batch(in, kSixTimes),
              (std::vector<bool>{false, true, false, false, false, false}));

    TimeIn not_in({2, 8}, /*not_in=*/true);
    EXPECT_FALSE(not_in.satisfy(2, 0));
    EXPECT_TRUE(not_in.satisfy(5, 0));
    EXPECT_FALSE(not_in.satisfy(8, common::String("ignored")));
    EXPECT_EQ(run_batch(not_in, kSixTimes),
              (std::vector<bool>{true, false, true, true, true, true}));
}

TEST(TimeOperatorTest, TimeInEnumeratesSortedDistinctPoints) {
    TimeIn in({8, 2, 8}, /*not_in=*/false);
    TimeEq two(2);
    TimeEq nine(9);
    AndFilter intersection(&in, &two);
    OrFilter either(&in, &nine);

    EXPECT_EQ(collect_time_ranges(in), (std::vector<Range>{{2, 2}, {8, 8}}));
    EXPECT_EQ(collect_time_ranges(intersection), (std::vector<Range>{{2, 2}}));
    EXPECT_EQ(collect_time_ranges(either),
              (std::vector<Range>{{2, 2}, {8, 8}, {9, 9}}));
}

TEST(TimeOperatorTest, TimeNotInEnumeratesComplement) {
    const int64_t min_time = std::numeric_limits<int64_t>::min();
    const int64_t max_time = std::numeric_limits<int64_t>::max();

    TimeIn in_empty({}, /*not_in=*/false);
    TimeIn not_in_empty({}, /*not_in=*/true);
    EXPECT_TRUE(collect_time_ranges(in_empty).empty());
    EXPECT_EQ(collect_time_ranges(not_in_empty),
              (std::vector<Range>{{min_time, max_time}}));

    TimeIn not_four({4}, /*not_in=*/true);
    TimeBetween window(3, 5, /*not_between=*/false);
    AndFilter clipped(&not_four, &window);
    EXPECT_EQ(collect_time_ranges(not_four),
              (std::vector<Range>{{min_time, 3}, {5, max_time}}));
    EXPECT_EQ(collect_time_ranges(clipped),
              (std::vector<Range>{{3, 3}, {5, 5}}));

    TimeIn excluded({max_time, 0, min_time, 1, 0}, /*not_in=*/true);
    EXPECT_EQ(collect_time_ranges(excluded),
              (std::vector<Range>{{min_time + 1, -1}, {2, max_time - 1}}));
}

TEST(TimeOperatorTest, TimeEqSemantics) {
    TimeEq eq(3);
    Statistic containing = make_stat(1, 5);
    Statistic excluding = make_stat(4, 6);
    EXPECT_TRUE(eq.satisfy(&containing));
    EXPECT_FALSE(eq.satisfy(&excluding));
    EXPECT_TRUE(eq.satisfy(3, 0));
    EXPECT_FALSE(eq.satisfy(4, 0));
    EXPECT_TRUE(eq.satisfy(3, common::String("ignored")));
    EXPECT_FALSE(eq.satisfy(2, common::String("ignored")));
    EXPECT_TRUE(eq.satisfy_start_end_time(2, 4));
    EXPECT_FALSE(eq.satisfy_start_end_time(4, 6));
    EXPECT_TRUE(eq.contain_start_end_time(3, 3));
    EXPECT_FALSE(eq.contain_start_end_time(2, 3));
    EXPECT_EQ(collect_time_ranges(eq), (std::vector<Range>{{3, 3}}));
    EXPECT_EQ(run_batch(eq, kSixTimes),
              (std::vector<bool>{false, false, true, false, false, false}));
}

TEST(TimeOperatorTest, TimeNotEqSemantics) {
    TimeNotEq neq(3);
    Statistic single = make_stat(3, 3);
    Statistic range = make_stat(3, 4);
    EXPECT_FALSE(neq.satisfy(&single));
    EXPECT_TRUE(neq.satisfy(&range));
    EXPECT_FALSE(neq.satisfy(3, 0));
    EXPECT_TRUE(neq.satisfy(4, 0));
    EXPECT_FALSE(neq.satisfy(3, common::String("ignored")));
    EXPECT_TRUE(neq.satisfy_start_end_time(1, 2));
    EXPECT_FALSE(neq.satisfy_start_end_time(3, 3));
    EXPECT_TRUE(neq.satisfy_start_end_time(3, 5));
    EXPECT_TRUE(neq.satisfy_start_end_time(1, 3));
    EXPECT_TRUE(neq.contain_start_end_time(4, 5));
    EXPECT_TRUE(neq.contain_start_end_time(1, 2));
    EXPECT_FALSE(neq.contain_start_end_time(1, 4));
    EXPECT_EQ(collect_time_ranges(neq),
              (std::vector<Range>{{std::numeric_limits<int64_t>::min(), 2},
                                  {4, std::numeric_limits<int64_t>::max()}}));
    EXPECT_EQ(run_batch(neq, kSixTimes),
              (std::vector<bool>{true, true, false, true, true, true}));

    TimeNotEq not_min(std::numeric_limits<int64_t>::min());
    EXPECT_EQ(collect_time_ranges(not_min),
              (std::vector<Range>{{std::numeric_limits<int64_t>::min() + 1,
                                   std::numeric_limits<int64_t>::max()}}));
    TimeNotEq not_max(std::numeric_limits<int64_t>::max());
    EXPECT_EQ(collect_time_ranges(not_max),
              (std::vector<Range>{{std::numeric_limits<int64_t>::min(),
                                   std::numeric_limits<int64_t>::max() - 1}}));
}

TEST(TimeOperatorTest, TimeGtSemantics) {
    TimeGt gt(2);
    EXPECT_TRUE(satisfy_stat(gt, 1, 3));
    EXPECT_FALSE(satisfy_stat(gt, 1, 2));
    EXPECT_TRUE(gt.satisfy(3, 0));
    EXPECT_FALSE(gt.satisfy(2, 0));
    EXPECT_TRUE(gt.satisfy(3, common::String("ignored")));
    EXPECT_FALSE(gt.satisfy(1, common::String("ignored")));
    EXPECT_TRUE(gt.satisfy_start_end_time(1, 3));
    EXPECT_FALSE(gt.satisfy_start_end_time(1, 2));
    EXPECT_TRUE(gt.contain_start_end_time(3, 5));
    EXPECT_FALSE(gt.contain_start_end_time(1, 5));
    EXPECT_EQ(collect_time_ranges(gt),
              (std::vector<Range>{{3, std::numeric_limits<int64_t>::max()}}));
    EXPECT_EQ(run_batch(gt, kSixTimes),
              (std::vector<bool>{false, false, true, true, true, true}));

    TimeGt gt_max(std::numeric_limits<int64_t>::max());
    EXPECT_TRUE(collect_time_ranges(gt_max).empty());
}

TEST(TimeOperatorTest, TimeGtEqSemantics) {
    TimeGtEq gt_eq(2);
    EXPECT_TRUE(satisfy_stat(gt_eq, 2, 3));
    EXPECT_TRUE(satisfy_stat(gt_eq, 1, 2));
    EXPECT_FALSE(satisfy_stat(gt_eq, 1, 1));
    EXPECT_TRUE(gt_eq.satisfy(2, 0));
    EXPECT_FALSE(gt_eq.satisfy(1, 0));
    EXPECT_TRUE(gt_eq.satisfy(2, common::String("ignored")));
    EXPECT_FALSE(gt_eq.satisfy(0, common::String("ignored")));
    EXPECT_TRUE(gt_eq.satisfy_start_end_time(1, 2));
    EXPECT_FALSE(gt_eq.satisfy_start_end_time(1, 1));
    EXPECT_TRUE(gt_eq.contain_start_end_time(2, 5));
    EXPECT_TRUE(gt_eq.contain_start_end_time(3, 5));
    EXPECT_FALSE(gt_eq.contain_start_end_time(1, 5));
    EXPECT_EQ(collect_time_ranges(gt_eq),
              (std::vector<Range>{{2, std::numeric_limits<int64_t>::max()}}));
    gt_eq.reset_value(4);
    EXPECT_EQ(run_batch(gt_eq, kSixTimes),
              (std::vector<bool>{false, false, false, true, true, true}));
}

TEST(TimeOperatorTest, TimeLtSemantics) {
    TimeLt lt(5);
    EXPECT_TRUE(satisfy_stat(lt, 4, 9));
    EXPECT_FALSE(satisfy_stat(lt, 5, 9));
    EXPECT_TRUE(lt.satisfy(4, 0));
    EXPECT_FALSE(lt.satisfy(5, 0));
    EXPECT_TRUE(lt.satisfy(4, common::String("ignored")));
    EXPECT_FALSE(lt.satisfy(6, common::String("ignored")));
    EXPECT_TRUE(lt.satisfy_start_end_time(4, 9));
    EXPECT_FALSE(lt.satisfy_start_end_time(5, 9));
    EXPECT_TRUE(lt.contain_start_end_time(0, 4));
    EXPECT_FALSE(lt.contain_start_end_time(0, 6));
    EXPECT_EQ(collect_time_ranges(lt),
              (std::vector<Range>{{std::numeric_limits<int64_t>::min(), 4}}));
    EXPECT_EQ(run_batch(lt, kSixTimes),
              (std::vector<bool>{true, true, true, true, false, false}));

    TimeLt lt_min(std::numeric_limits<int64_t>::min());
    EXPECT_TRUE(collect_time_ranges(lt_min).empty());
}

TEST(TimeOperatorTest, TimeLtEqSemantics) {
    TimeLtEq lt_eq(5);
    EXPECT_TRUE(satisfy_stat(lt_eq, 5, 9));
    EXPECT_FALSE(satisfy_stat(lt_eq, 6, 9));
    EXPECT_TRUE(lt_eq.satisfy(5, 0));
    EXPECT_FALSE(lt_eq.satisfy(6, 0));
    EXPECT_TRUE(lt_eq.satisfy(5, common::String("ignored")));
    EXPECT_FALSE(lt_eq.satisfy(7, common::String("ignored")));
    EXPECT_TRUE(lt_eq.satisfy_start_end_time(5, 9));
    EXPECT_FALSE(lt_eq.satisfy_start_end_time(6, 9));
    EXPECT_TRUE(lt_eq.contain_start_end_time(0, 4));
    EXPECT_TRUE(lt_eq.contain_start_end_time(0, 5));
    EXPECT_FALSE(lt_eq.contain_start_end_time(0, 6));
    EXPECT_EQ(collect_time_ranges(lt_eq),
              (std::vector<Range>{{std::numeric_limits<int64_t>::min(), 5}}));
    EXPECT_EQ(run_batch(lt_eq, kSixTimes),
              (std::vector<bool>{true, true, true, true, true, false}));
}

TEST(TimeOperatorTest, BatchHandlesVectorWidthAndTail) {
    TimeGt gt(3);
    const std::vector<int64_t> five_times = {1, 3, 4, 5, 9};
    EXPECT_EQ(run_batch(gt, five_times),
              (std::vector<bool>{false, false, true, true, true}));
    EXPECT_TRUE(run_batch(gt, {}).empty());

    TimeBetween between(2, 4, /*not_between=*/false);
    EXPECT_EQ(run_batch(between, five_times),
              (std::vector<bool>{false, true, true, false, false}));
}

struct CloneCase {
    const char* name;
    std::shared_ptr<Filter> filter;
};

class TimeFilterCloneTest : public ::testing::TestWithParam<CloneCase> {};

TEST_P(TimeFilterCloneTest, PreservesRangesAndPredicates) {
    Filter& original = *GetParam().filter;
    auto copy = original.clone();
    ASSERT_NE(copy, nullptr);
    ASSERT_NE(copy.get(), &original);
    EXPECT_EQ(collect_time_ranges(original), collect_time_ranges(*copy));
    EXPECT_EQ(original.is_contiguous_time_filter(),
              copy->is_contiguous_time_filter());
    EXPECT_EQ(original.is_unbounded_time_filter(),
              copy->is_unbounded_time_filter());
    const std::vector<int64_t> times = {
        std::numeric_limits<int64_t>::min(), 1, 2, 3, 4, 5, 6,
        std::numeric_limits<int64_t>::max()};
    EXPECT_EQ(run_batch(original, times), run_batch(*copy, times));
    for (int64_t t : times) {
        SCOPED_TRACE(t);
        EXPECT_EQ(original.satisfy(t, 0), copy->satisfy(t, 0));
        EXPECT_EQ(original.satisfy(t, common::String("v")),
                  copy->satisfy(t, common::String("v")));
        for (int64_t end : times) {
            if (end < t) continue;
            SCOPED_TRACE(end);
            EXPECT_EQ(satisfy_stat(original, t, end),
                      satisfy_stat(*copy, t, end));
            EXPECT_EQ(original.satisfy_start_end_time(t, end),
                      copy->satisfy_start_end_time(t, end));
            EXPECT_EQ(original.contain_start_end_time(t, end),
                      copy->contain_start_end_time(t, end));
        }
    }
}

const CloneCase kCloneCases[] = {
    {"In", std::make_shared<TimeIn>(std::vector<int64_t>{5, 2, 5}, false)},
    {"NotIn", std::make_shared<TimeIn>(std::vector<int64_t>{5, 2, 5}, true)},
    {"Eq", std::make_shared<TimeEq>(3)},
    {"NotEq", std::make_shared<TimeNotEq>(3)},
    {"Lt", std::make_shared<TimeLt>(3)},
    {"LtEq", std::make_shared<TimeLtEq>(3)},
    {"Gt", std::make_shared<TimeGt>(3)},
    {"GtEq", std::make_shared<TimeGtEq>(3)},
    {"Between", std::make_shared<TimeBetween>(2, 5, false)},
    {"NotBetween", std::make_shared<TimeBetween>(2, 5, true)},
    {"InvertedBetween", std::make_shared<TimeBetween>(5, 2, false)},
    {"InvertedNotBetween", std::make_shared<TimeBetween>(5, 2, true)},
};

INSTANTIATE_TEST_SUITE_P(Operators, TimeFilterCloneTest,
                         ::testing::ValuesIn(kCloneCases),
                         [](const ::testing::TestParamInfo<CloneCase>& info) {
                             return info.param.name;
                         });

TEST(TimeOperatorTest, AndOrPointAndPagePredicates) {
    TimeBetween left(1, 4, false);
    TimeBetween right(3, 6, false);
    AndFilter both(&left, &right);
    OrFilter either(&left, &right);

    for (int64_t t = 0; t <= 7; ++t) {
        SCOPED_TRACE(t);
        EXPECT_EQ(both.satisfy(t, 0), 3 <= t && t <= 4);
        EXPECT_EQ(either.satisfy(t, 0), 1 <= t && t <= 6);
    }

    struct Page {
        int64_t start, end;
        bool and_overlaps, or_overlaps, and_contains, or_contains;
    };
    const Page pages[] = {
        {0, 0, false, false, false, false}, {0, 1, false, true, false, false},
        {1, 2, false, true, false, true},   {3, 4, true, true, true, true},
        {4, 6, true, true, false, true},    {5, 6, false, true, false, true},
    };
    for (const auto& page : pages) {
        SCOPED_TRACE(::testing::Message() << page.start << ".." << page.end);
        EXPECT_EQ(satisfy_stat(both, page.start, page.end), page.and_overlaps);
        EXPECT_EQ(satisfy_stat(either, page.start, page.end), page.or_overlaps);
        EXPECT_EQ(both.satisfy_start_end_time(page.start, page.end),
                  page.and_overlaps);
        EXPECT_EQ(either.satisfy_start_end_time(page.start, page.end),
                  page.or_overlaps);
        EXPECT_EQ(both.contain_start_end_time(page.start, page.end),
                  page.and_contains);
        EXPECT_EQ(either.contain_start_end_time(page.start, page.end),
                  page.or_contains);
    }
}

TEST(TimeOperatorTest, AndOrBatchMatchesPointPredicates) {
    TimeBetween left(1, 4, false);
    TimeBetween right(3, 6, false);
    AndFilter both(&left, &right);
    OrFilter either(&left, &right);
    for (int count : {0, 7, 256, 257}) {
        SCOPED_TRACE(count);
        std::vector<int64_t> times;
        std::vector<bool> intersection, union_mask;
        for (int i = 0; i < count; ++i) {
            int64_t t = i % 8;
            times.push_back(t);
            intersection.push_back(both.satisfy(t, 0));
            union_mask.push_back(either.satisfy(t, 0));
        }
        EXPECT_EQ(run_batch(both, times), intersection);
        EXPECT_EQ(run_batch(either, times), union_mask);
    }
}

TEST(TimeOperatorTest, AndOrEnumerateClosedTimeRanges) {
    TimeBetween outer(0, 10, false);
    TimeBetween gap(3, 7, /*not_between=*/true);
    AndFilter split(&outer, &gap);
    EXPECT_EQ(collect_time_ranges(split),
              (std::vector<Range>{{0, 2}, {8, 10}}));

    TimeBetween bridge(2, 8, false);
    OrFilter merged(&bridge, &split);
    AndFilter endpoints(&split, &bridge);
    EXPECT_EQ(collect_time_ranges(merged), (std::vector<Range>{{0, 10}}));
    EXPECT_EQ(collect_time_ranges(endpoints),
              (std::vector<Range>{{2, 2}, {8, 8}}));

    TimeEq last_point(10);
    AndFilter last_match(&split, &last_point);
    EXPECT_EQ(collect_time_ranges(last_match), (std::vector<Range>{{10, 10}}));

    TimeEq later(15);
    AndFilter disjoint(&later, &outer);
    OrFilter separated(&later, &outer);
    EXPECT_TRUE(collect_time_ranges(disjoint).empty());
    EXPECT_EQ(collect_time_ranges(separated),
              (std::vector<Range>{{0, 10}, {15, 15}}));
}

TEST(TimeOperatorTest, AndOrEnumerateEmptyOperands) {
    TimeGt empty(std::numeric_limits<int64_t>::max());
    TimeEq point(4);
    AndFilter intersection(&point, &empty);
    OrFilter empty_left(&empty, &point);
    OrFilter empty_right(&point, &empty);
    OrFilter both_empty(&empty, &empty);
    EXPECT_TRUE(collect_time_ranges(intersection).empty());
    EXPECT_EQ(collect_time_ranges(empty_left), (std::vector<Range>{{4, 4}}));
    EXPECT_EQ(collect_time_ranges(empty_right), (std::vector<Range>{{4, 4}}));
    EXPECT_TRUE(collect_time_ranges(both_empty).empty());
}

std::string unique_time_operator_file() {
    static std::atomic<uint64_t> counter{0};
    return "time_operator_query_" + std::to_string(TIME_OP_GETPID()) + "_" +
           std::to_string(counter.fetch_add(1)) + ".tsfile";
}

TEST(TimeOperatorTest, CombinedGlobalTimeFiltersReadStringAndInt64Series) {
    ASSERT_EQ(libtsfile_init(), E_OK);
    const std::string file = unique_time_operator_file();
    const std::string device = "root.combined_time";
    {
        TsFileWriter writer;
        ASSERT_EQ(writer.open(file), E_OK);
        MeasurementSchema text("s", STRING, PLAIN, UNCOMPRESSED);
        MeasurementSchema number("n", INT64, PLAIN, UNCOMPRESSED);
        ASSERT_EQ(writer.register_timeseries(device, text), E_OK);
        ASSERT_EQ(writer.register_timeseries(device, number), E_OK);
        for (int64_t t = 0; t <= 7; ++t) {
            const std::string value = std::to_string(t);
            TsRecord row(t, device);
            row.add_point("s", common::String(value));
            row.add_point("n", t);
            ASSERT_EQ(writer.write_record(row), E_OK);
        }
        ASSERT_EQ(writer.flush(), E_OK);
        ASSERT_EQ(writer.close(), E_OK);
    }

    TsFileReader reader;
    ASSERT_EQ(reader.open(file), E_OK);
    const std::vector<Path> paths{Path(device + ".s"), Path(device + ".n")};
    for (const auto op : {AND_EXPR, OR_EXPR}) {
        SCOPED_TRACE(op);
        auto* predicate = new Expression(
            op, new Expression(GLOBALTIME_EXPR, new TimeBetween(1, 4, false)),
            new Expression(GLOBALTIME_EXPR, new TimeBetween(3, 6, false)));
        ResultSet* result = nullptr;
        ASSERT_EQ(
            reader.query(QueryExpression::create(paths, predicate), result),
            E_OK);
        ASSERT_NE(result, nullptr);
        const std::vector<int64_t> expected =
            op == AND_EXPR ? std::vector<int64_t>{3, 4}
                           : std::vector<int64_t>{1, 2, 3, 4, 5, 6};
        bool has_next = false;
        for (const auto t : expected) {
            ASSERT_EQ(result->next(has_next), E_OK);
            ASSERT_TRUE(has_next);
            RowRecord* row = result->get_row_record();
            ASSERT_EQ(row->get_timestamp(), t);
            ASSERT_EQ(row->get_field(1)->type_, STRING);
            EXPECT_EQ(row->get_field(1)->get_string_value()->to_std_string(),
                      std::to_string(t));
            ASSERT_EQ(row->get_field(2)->type_, INT64);
            EXPECT_EQ(row->get_field(2)->value_.lval_, t);
        }
        ASSERT_EQ(result->next(has_next), E_OK);
        EXPECT_FALSE(has_next);
        reader.destroy_query_data_set(result);
    }
    ASSERT_EQ(reader.close(), E_OK);
    std::remove(file.c_str());
    libtsfile_destroy();
}

// Regression: TimeNotEq::satisfy_start_end_time() used to return false when
// the excluded value was either end of the block range. Chunk readers skip a
// block on false, so `time != 3` dropped every row of the block starting at 3.
TEST(TimeOperatorTest, TimeNotEqDoesNotSkipOverlappingBlocks) {
    ASSERT_EQ(libtsfile_init(), E_OK);
    const std::string file = unique_time_operator_file();
    const std::string device = "root.time_operator";
    const std::string measurement = "v";
    std::remove(file.c_str());

    {
        TsFileWriter writer;
        ASSERT_EQ(writer.open(file), E_OK);
        MeasurementSchema schema(measurement, INT64);
        ASSERT_EQ(writer.register_timeseries(device, schema), E_OK);
        for (int64_t t = 3; t <= 302; ++t) {
            TsRecord record(t, device);
            record.add_point(measurement, static_cast<int64_t>(t));
            ASSERT_EQ(writer.write_record(record), E_OK);
        }
        ASSERT_EQ(writer.flush(), E_OK);
        ASSERT_EQ(writer.close(), E_OK);
    }

    {
        TsFileReader reader;
        ASSERT_EQ(reader.open(file), E_OK);
        Path path(device + "." + measurement);
        std::vector<Path> paths{path};
        ResultSet* result = nullptr;
        ASSERT_EQ(reader.query(QueryExpression::create(
                                   paths, new Expression(SERIES_EXPR, path,
                                                         new TimeNotEq(3))),
                               result),
                  E_OK);
        ASSERT_NE(result, nullptr);

        int64_t expected_time = 4;
        int rows = 0;
        bool has_next = false;
        while (true) {
            ASSERT_EQ(result->next(has_next), E_OK);
            if (!has_next) {
                break;
            }
            RowRecord* record = result->get_row_record();
            ASSERT_NE(record, nullptr);
            ASSERT_EQ(record->get_timestamp(), expected_time);
            ASSERT_EQ(record->get_field(1)->value_.lval_, expected_time);
            ++expected_time;
            ++rows;
        }
        EXPECT_EQ(rows, 299);
        EXPECT_EQ(expected_time, 303);

        reader.destroy_query_data_set(result);
        ASSERT_EQ(reader.close(), E_OK);
    }

    std::remove(file.c_str());
    libtsfile_destroy();
}

}  // namespace
}  // namespace storage
