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

#include <memory>

#include "reader/filter/and_filter.h"
#include "reader/filter/or_filter.h"
#include "reader/filter/time_operator.h"

namespace storage {
namespace {

TEST(LogicalFilterTest, InheritedCloneDoesNotSliceCustomPredicates) {
    struct CustomEq : TimeEq {
        CustomEq() : TimeEq(3) {}
        bool satisfy(int64_t, int64_t) override { return false; }
    } custom;
    struct CustomAnd : AndFilter {
        using AndFilter::AndFilter;
    };
    TimeEq point(3);
    CustomAnd custom_and(&point, &point);
    OrFilter nested(&point, &custom);
    EXPECT_EQ(custom.clone(), nullptr);
    EXPECT_EQ(custom_and.clone(), nullptr);
    EXPECT_EQ(nested.clone(), nullptr);
}

TEST(LogicalFilterTest, CloneOutlivesBorrowedOperandsAndOriginal) {
    std::unique_ptr<Filter> clone;
    {
        TimeGtEq start(2);
        TimeLt end(5);
        AndFilter window(&start, &end);
        TimeEq point(7);
        OrFilter original(&window, &point);
        clone = original.clone();
        start.reset_value(4);
        EXPECT_FALSE(original.satisfy(2, 0));
    }
    ASSERT_NE(clone, nullptr);
    EXPECT_TRUE(clone->satisfy(2, 0));
    EXPECT_TRUE(clone->satisfy(4, 0));
    EXPECT_FALSE(clone->satisfy(5, 0));
    EXPECT_TRUE(clone->satisfy(7, 0));
}

TEST(LogicalFilterTest, CopyRetainsOwnedOperands) {
    AndFilter copy;
    {
        AndFilter original(std::unique_ptr<Filter>(new TimeGt(1)),
                           std::unique_ptr<Filter>(new TimeLt(4)));
        copy = original;
    }
    EXPECT_TRUE(copy.satisfy(2, 0));
    EXPECT_FALSE(copy.satisfy(4, 0));
}

}  // namespace
}  // namespace storage
