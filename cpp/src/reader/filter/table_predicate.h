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

#ifndef READER_FILTER_TABLE_PREDICATE_H
#define READER_FILTER_TABLE_PREDICATE_H

#include <memory>
#include <utility>

#include "reader/filter/filter.h"

namespace storage {

// An operator tree for table predicates. The two builders supply different
// bound operands: a device-ID segment for TAG and a typed column for FIELD.
class TablePredicate : public Filter {
   public:
    enum class Kind {
        COMPARISON,
        IS_NULL,
        IS_NOT_NULL,
        AND,
        OR,
        NOT,
        BETWEEN,
        NOT_BETWEEN,
        REGEXP,
        NOT_REGEXP,
        CUSTOM
    };
    enum class CompareOp { EQ, NE, LT, LE, GT, GE };

    Kind kind() const { return kind_; }
    CompareOp compare_op() const { return compare_op_; }
    const TablePredicate* left() const { return left_.get(); }
    const TablePredicate* right() const { return right_.get(); }

   protected:
    explicit TablePredicate(Kind kind, CompareOp op = CompareOp::EQ)
        : kind_(kind), compare_op_(op) {}
    TablePredicate(Kind kind, std::unique_ptr<TablePredicate> left,
                   std::unique_ptr<TablePredicate> right)
        : kind_(kind),
          compare_op_(CompareOp::EQ),
          left_(std::move(left)),
          right_(std::move(right)) {}

    template <typename T>
    static bool compare_values(const T& value, const T& literal, CompareOp op) {
        switch (op) {
            case CompareOp::EQ:
                return value == literal;
            case CompareOp::NE:
                return value != literal;
            case CompareOp::LT:
                return value < literal;
            case CompareOp::LE:
                return value <= literal;
            case CompareOp::GT:
                return value > literal;
            case CompareOp::GE:
                return value >= literal;
        }
        return false;
    }

    Kind kind_;
    CompareOp compare_op_;
    std::unique_ptr<TablePredicate> left_;
    std::unique_ptr<TablePredicate> right_;
};

}  // namespace storage
#endif  // READER_FILTER_TABLE_PREDICATE_H
