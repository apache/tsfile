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

#include <vector>

#include "reader/filter/time_operator.h"

namespace storage {

TEST(QueryExpressionTest, EmptySelectedSeriesReturnsNull) {
    QueryExpression query_expression;
    std::vector<Path> selected_series;
    Expression* expression = new Expression(
        OR_EXPR, new Expression(GLOBALTIME_EXPR, static_cast<Filter*>(nullptr)),
        new Expression(SERIES_EXPR, Path(), static_cast<Filter*>(nullptr)));

    EXPECT_EQ(query_expression.optimize(expression, selected_series), nullptr);

    delete expression;
}

TEST(QueryExpressionTest, NestedGlobalFiltersOwnTheirOperandsUntilDestruction) {
    class CountedTimeEq : public TimeEq {
       public:
        CountedTimeEq(int64_t value, int& destroyed)
            : TimeEq(value), destroyed_(destroyed) {}
        ~CountedTimeEq() override { ++destroyed_; }

       private:
        int& destroyed_;
    };
    int destroyed = 0;
    auto point = [&destroyed](int64_t value) {
        return new Expression(GLOBALTIME_EXPR,
                              new CountedTimeEq(value, destroyed));
    };
    {
        QueryExpression query;
        query.set_expression(new Expression(
            AND_EXPR, new Expression(OR_EXPR, point(1), point(2)),
            new Expression(OR_EXPR, point(2), point(3))));
        Expression* optimized =
            query.optimize(query.expression_, query.selected_series_);
        ASSERT_NE(optimized, nullptr);
        query.set_expression(optimized);
        ASSERT_EQ(optimized->type_, GLOBALTIME_EXPR);
        EXPECT_FALSE(optimized->filter_->satisfy(1, 0));
        EXPECT_TRUE(optimized->filter_->satisfy(2, 0));
        EXPECT_FALSE(optimized->filter_->satisfy(3, 0));
        EXPECT_EQ(destroyed, 0);
    }
    EXPECT_EQ(destroyed, 4);
}

}  // namespace storage
