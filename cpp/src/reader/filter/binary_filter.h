/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * License); you may not use this file except in compliance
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
#ifndef READER_FILTER_BASIC_BINARY_FILTER_H
#define READER_FILTER_BASIC_BINARY_FILTER_H

#include <memory>
#include <utility>

#include "filter.h"
#include "filter_type.h"

namespace storage {
class BinaryFilter : public Filter {
   public:
    BinaryFilter() = default;

    // Raw operands are borrowed and may live on the caller's stack. The
    // optimizer transfers ownership explicitly when constructing a new tree.
    BinaryFilter(Filter* left, Filter* right)
        : left_(borrow(left)), right_(borrow(right)) {}
    BinaryFilter(std::unique_ptr<Filter> left, std::unique_ptr<Filter> right)
        : left_(std::move(left)), right_(std::move(right)) {}

    void set_left(Filter* left) { left_ = borrow(left); }
    void set_right(Filter* right) { right_ = borrow(right); }

   protected:
    template <typename LogicalFilter>
    std::unique_ptr<Filter> clone_as() const {
        if (typeid(*this) != typeid(LogicalFilter) || !left_ || !right_) {
            return nullptr;
        }
        auto left = left_->clone();
        if (!left) {
            return nullptr;
        }
        auto right = right_->clone();
        if (!right) {
            return nullptr;
        }
        return std::unique_ptr<Filter>(
            new LogicalFilter(std::move(left), std::move(right)));
    }

    std::shared_ptr<Filter> left_;
    std::shared_ptr<Filter> right_;

   private:
    static std::shared_ptr<Filter> borrow(Filter* filter) {
        // Alias an empty owner so copies never delete the borrowed operand.
        return std::shared_ptr<Filter>(std::shared_ptr<Filter>(), filter);
    }
};

}  // namespace storage

#endif  // READER_FILTER_BASIC_BINARY_FILTER_H
