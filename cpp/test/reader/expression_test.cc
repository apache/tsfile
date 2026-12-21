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

#include "reader/expression.h"

#include <gtest/gtest.h>

#include <memory>
#include <vector>

#include "reader/filter/and_filter.h"
#include "reader/filter/time_operator.h"

namespace storage {

namespace {

// A filter without clone(): pushing it onto several owners must fail instead
// of sharing a single instance (and double-freeing it later).
class StatelessFilter : public Filter {
   public:
    bool satisfy(Statistic*) override { return true; }
    bool satisfy(int64_t, int64_t) override { return true; }
};

class CountedTimeEq : public TimeEq {
   public:
    CountedTimeEq(int64_t value, int& destroyed)
        : TimeEq(value), destroyed_(destroyed) {}
    ~CountedTimeEq() override { ++destroyed_; }

   private:
    int& destroyed_;
};

}  // namespace

TEST(QueryExpressionTest, OptimizeFailsWhenAndCannotCloneTimeFilter) {
    QueryExpression query_expression;
    std::vector<Path> paths{Path("root.sg.d1.s1")};
    Expression* expression = new Expression(
        AND_EXPR, new Expression(GLOBALTIME_EXPR, new StatelessFilter()),
        new Expression(SERIES_EXPR, paths.at(0), new TimeGtEq(0)));

    EXPECT_EQ(query_expression.optimize(expression, paths), nullptr);
}

TEST(QueryExpressionTest, OptimizeFailsWhenOrCannotCloneTimeFilter) {
    QueryExpression query_expression;
    std::vector<Path> paths{Path("root.sg.d1.s1")};
    Expression* expression = new Expression(
        OR_EXPR, new Expression(GLOBALTIME_EXPR, new StatelessFilter()),
        new Expression(SERIES_EXPR, paths.at(0), new TimeGtEq(0)));

    EXPECT_EQ(query_expression.optimize(expression, paths), nullptr);
}

TEST(QueryExpressionTest, FailedNestedCloneClearsOwnedRoot) {
    QueryExpression query;
    query.add_select_series(Path("root.sg.d1.s1"));
    auto* global =
        new Expression(OR_EXPR, new Expression(GLOBALTIME_EXPR, new TimeEq(1)),
                       new Expression(GLOBALTIME_EXPR, new StatelessFilter()));
    query.set_expression(new Expression(
        AND_EXPR,
        new Expression(SERIES_EXPR, query.selected_series_.front(),
                       new TimeGtEq(0)),
        global));

    EXPECT_EQ(query.optimize(query.expression_, query.selected_series_),
              nullptr);
    EXPECT_EQ(query.expression_, nullptr);
    EXPECT_FALSE(query.has_filter_);
}

TEST(QueryExpressionTest, EmptySelectedSeriesReturnsNull) {
    QueryExpression query_expression;
    std::vector<Path> selected_series;
    Expression* expression = new Expression(
        OR_EXPR, new Expression(GLOBALTIME_EXPR, new TimeEq(1)),
        new Expression(SERIES_EXPR, Path(), static_cast<Filter*>(nullptr)));

    EXPECT_EQ(query_expression.optimize(expression, selected_series), nullptr);
}

TEST(QueryExpressionTest, PartialOrCloneFailureReleasesExternalTreeAndCopy) {
    class FailSecondClone : public TimeEq {
       public:
        FailSecondClone(int& calls, int& destroyed)
            : TimeEq(2), calls_(calls), destroyed_(destroyed) {}
        ~FailSecondClone() override { ++destroyed_; }
        std::unique_ptr<Filter> clone() const override {
            if (++calls_ == 2) return nullptr;
            return std::unique_ptr<Filter>(new CountedTimeEq(2, destroyed_));
        }

       private:
        int& calls_;
        int& destroyed_;
    };
    int calls = 0;
    int destroyed = 0;
    QueryExpression query;
    const std::vector<Path> paths{Path("root.sg.d1.s1"), Path("root.sg.d1.s2")};
    auto* global =
        new Expression(GLOBALTIME_EXPR, new FailSecondClone(calls, destroyed));
    auto* first = new Expression(SERIES_EXPR, paths.front(),
                                 new CountedTimeEq(1, destroyed));
    auto* tree = new Expression(OR_EXPR, global, first);
    EXPECT_EQ(query.optimize(tree, paths), nullptr);
    EXPECT_EQ(calls, 2);
    // The first leaf already owned the first copy when the second failed.
    EXPECT_EQ(destroyed, 3);
}

TEST(QueryExpressionTest, RejectsInvalidSeriesBranchBeforePushdown) {
    QueryExpression query;
    const std::vector<Path> paths{Path("root.sg.d1.s1")};
    for (auto op : {AND_EXPR, OR_EXPR}) {
        auto* series = new Expression(SERIES_EXPR, paths.front(), nullptr);
        auto* invalid = new Expression(OR_EXPR, series, new Expression(NOT));
        auto* global = new Expression(GLOBALTIME_EXPR, new TimeEq(1));
        EXPECT_EQ(query.optimize(new Expression(op, global, invalid), paths),
                  nullptr);
    }
}

TEST(QueryExpressionTest, FoldedFilterCopyOutlivesNestedExpression) {
    int destroyed = 0;
    auto point = [&destroyed](int64_t value) {
        return new Expression(GLOBALTIME_EXPR,
                              new CountedTimeEq(value, destroyed));
    };
    {
        AndFilter copy;
        {
            QueryExpression query;
            query.set_expression(new Expression(
                AND_EXPR, new Expression(OR_EXPR, point(1), point(2)),
                new Expression(OR_EXPR, point(2), point(3))));
            Expression* optimized =
                query.optimize(query.expression_, query.selected_series_);
            ASSERT_NE(optimized, nullptr);
            ASSERT_EQ(optimized->type_, GLOBALTIME_EXPR);
            EXPECT_EQ(optimized->left_, nullptr);
            EXPECT_EQ(optimized->right_, nullptr);
            auto* folded = dynamic_cast<AndFilter*>(optimized->filter_);
            ASSERT_NE(folded, nullptr);
            copy = *folded;
        }
        ASSERT_EQ(destroyed, 0);
        EXPECT_FALSE(copy.satisfy(1, 0));
        EXPECT_TRUE(copy.satisfy(2, 0));
        EXPECT_FALSE(copy.satisfy(3, 0));
    }
    EXPECT_EQ(destroyed, 4);
}

}  // namespace storage
