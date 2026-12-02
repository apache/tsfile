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

#include "reader/filter/aligned_field_filter.h"

#include <algorithm>
#include <cctype>
#include <cmath>
#include <cstring>
#include <limits>
#include <utility>

#include "common/schema.h"
#include "common/statistic.h"

namespace storage {
namespace {

AlignedFieldFilter::CompareOp negate_comparison(
    AlignedFieldFilter::CompareOp op) {
    using Op = AlignedFieldFilter::CompareOp;
    switch (op) {
        case Op::EQ:
            return Op::NE;
        case Op::NE:
            return Op::EQ;
        case Op::LT:
            return Op::GE;
        case Op::LE:
            return Op::GT;
        case Op::GT:
            return Op::LE;
        case Op::GE:
            return Op::LT;
    }
    return Op::EQ;
}

// NaN values count as non-NULL, but may not change finite min/max values.
// Their presence is retained in the sum, including after statistics merge.
// A NaN sum can also result from opposite infinities; conservatively falling
// back to row evaluation is safe in that case as well.
template <typename S>
bool has_nan_statistics(const S& statistic) {
    return std::isnan(statistic.sum_value_) ||
           std::isnan(statistic.min_value_) || std::isnan(statistic.max_value_);
}

bool is_string_type(common::TSDataType type) {
    return type == common::STRING || type == common::TEXT ||
           type == common::BLOB;
}

bool is_numeric_type(common::TSDataType type) {
    return type == common::INT32 || type == common::INT64 ||
           type == common::FLOAT || type == common::DOUBLE ||
           type == common::DATE || type == common::TIMESTAMP;
}

template <typename T, typename S>
T java_number_cast(S value) {
    return static_cast<T>(value);
}

// Java narrows integral values by retaining the low bits, while narrowing a
// floating-point value saturates and maps NaN to zero. Avoid C++'s undefined
// floating-to-integer overflow and implementation-defined signed narrowing.
template <>
int32_t java_number_cast<int32_t, int64_t>(int64_t value) {
    const uint32_t bits = static_cast<uint32_t>(value);
    int32_t result;
    std::memcpy(&result, &bits, sizeof(result));
    return result;
}

template <typename T, typename S>
T java_floating_to_integer(S value) {
    if (std::isnan(value)) return 0;
    if (value >= static_cast<S>(std::numeric_limits<T>::max()))
        return std::numeric_limits<T>::max();
    if (value <= static_cast<S>(std::numeric_limits<T>::min()))
        return std::numeric_limits<T>::min();
    return static_cast<T>(value);
}

template <>
int32_t java_number_cast<int32_t, float>(float value) {
    return java_floating_to_integer<int32_t>(value);
}
template <>
int32_t java_number_cast<int32_t, double>(double value) {
    return java_floating_to_integer<int32_t>(value);
}
template <>
int64_t java_number_cast<int64_t, float>(float value) {
    return java_floating_to_integer<int64_t>(value);
}
template <>
int64_t java_number_cast<int64_t, double>(double value) {
    return java_floating_to_integer<int64_t>(value);
}

template <>
float java_number_cast<float, double>(double value) {
    const double maximum = std::numeric_limits<float>::max();
    // Round values just above Float.MAX_VALUE back to the maximum; the
    // halfway point to the next exponent rounds to infinity in Java.
    const double overflow =
        maximum + std::ldexp(1.0, std::numeric_limits<float>::max_exponent -
                                      std::numeric_limits<float>::digits - 1);
    if (value > maximum)
        return value >= overflow ? std::numeric_limits<float>::infinity()
                                 : std::numeric_limits<float>::max();
    if (value < -maximum)
        return value <= -overflow ? -std::numeric_limits<float>::infinity()
                                  : -std::numeric_limits<float>::max();
    return static_cast<float>(value);
}

template <typename T>
T java_number_value(const AlignedFieldFilter::Literal& literal) {
    switch (literal.type) {
        case common::DATE:
        case common::INT32:
            return java_number_cast<T>(literal.int32_value);
        case common::TIMESTAMP:
        case common::INT64:
            return java_number_cast<T>(literal.int64_value);
        case common::FLOAT:
            return java_number_cast<T>(literal.float_value);
        case common::DOUBLE:
            return java_number_cast<T>(literal.double_value);
        default:
            ASSERT(false);
            return T();
    }
}

int bind_literal(AlignedFieldFilter::Literal& literal,
                 common::TSDataType column_type) {
    using Literal = AlignedFieldFilter::Literal;
    if (is_numeric_type(column_type) && is_numeric_type(literal.type)) {
        switch (column_type) {
            case common::DATE:
            case common::INT32:
                literal = Literal::int32(java_number_value<int32_t>(literal));
                break;
            case common::TIMESTAMP:
            case common::INT64:
                literal = Literal::int64(java_number_value<int64_t>(literal));
                break;
            case common::FLOAT:
                literal = Literal::float32(java_number_value<float>(literal));
                break;
            case common::DOUBLE:
                literal = Literal::float64(java_number_value<double>(literal));
                break;
            default:
                return common::E_NOT_SUPPORT;
        }
        return common::E_OK;
    }
    if ((column_type == common::BOOLEAN && literal.type == common::BOOLEAN) ||
        (is_string_type(column_type) && is_string_type(literal.type)))
        return common::E_OK;
    return common::E_NOT_SUPPORT;
}

std::string normalize_column_name(const std::string& column) {
    std::string normalized(column);
    for (char& ch : normalized) {
        ch = static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
    }
    return normalized;
}

bool is_integral_column_type(common::TSDataType type) {
    return type == common::INT32 || type == common::INT64 ||
           type == common::DATE || type == common::TIMESTAMP;
}

// True when Java-style narrowing of a floating-point constant into the
// integral column type is value-preserving (no truncation, NaN/inf or
// saturation).
bool floating_fits_integral(double value, common::TSDataType column_type) {
    if (!std::isfinite(value) || std::trunc(value) != value) {
        return false;
    }
    if (column_type == common::INT32 || column_type == common::DATE) {
        return value >=
                   static_cast<double>(std::numeric_limits<int32_t>::min()) &&
               value <=
                   static_cast<double>(std::numeric_limits<int32_t>::max());
    }
    // INT64/TIMESTAMP: [-2^63, 2^63) are the doubles that map exactly.
    constexpr double kInt64Min = -9223372036854775808.0;          // -2^63
    constexpr double kInt64MaxExclusive = 9223372036854775808.0;  // 2^63
    return value >= kInt64Min && value < kInt64MaxExclusive;
}

int check_exact_literal(const AlignedFieldFilter::Literal& literal,
                        common::TSDataType column_type) {
    if (!is_integral_column_type(column_type)) {
        return common::E_OK;
    }
    if (literal.type == common::INT64 || literal.type == common::TIMESTAMP) {
        if ((column_type == common::INT32 || column_type == common::DATE) &&
            (literal.int64_value <
                 static_cast<int64_t>(std::numeric_limits<int32_t>::min()) ||
             literal.int64_value >
                 static_cast<int64_t>(std::numeric_limits<int32_t>::max()))) {
            return common::E_TYPE_NOT_MATCH;
        }
        return common::E_OK;
    }
    if (literal.type == common::DOUBLE) {
        return floating_fits_integral(literal.double_value, column_type)
                   ? common::E_OK
                   : common::E_TYPE_NOT_MATCH;
    }
    if (literal.type == common::FLOAT) {
        return floating_fits_integral(static_cast<double>(literal.float_value),
                                      column_type)
                   ? common::E_OK
                   : common::E_TYPE_NOT_MATCH;
    }
    return common::E_OK;
}

}  // namespace

AlignedFieldFilter::Literal AlignedFieldFilter::Literal::boolean(bool value) {
    Literal literal;
    literal.type = common::BOOLEAN;
    literal.bool_value = value;
    return literal;
}

AlignedFieldFilter::Literal AlignedFieldFilter::Literal::int32(int32_t value) {
    Literal literal;
    literal.type = common::INT32;
    literal.int32_value = value;
    return literal;
}

AlignedFieldFilter::Literal AlignedFieldFilter::Literal::int64(int64_t value) {
    Literal literal;
    literal.type = common::INT64;
    literal.int64_value = value;
    return literal;
}

AlignedFieldFilter::Literal AlignedFieldFilter::Literal::float32(float value) {
    Literal literal;
    literal.type = common::FLOAT;
    literal.float_value = value;
    return literal;
}

AlignedFieldFilter::Literal AlignedFieldFilter::Literal::float64(double value) {
    Literal literal;
    literal.type = common::DOUBLE;
    literal.double_value = value;
    return literal;
}

AlignedFieldFilter::Literal AlignedFieldFilter::Literal::string(
    std::string value) {
    Literal literal;
    literal.type = common::STRING;
    literal.string_value = std::move(value);
    return literal;
}

AlignedFieldFilter::AlignedFieldFilter(Kind kind, std::string column,
                                       CompareOp op, Literal literal)
    : TablePredicate(kind, op),
      column_(std::move(column)),
      literal_(std::move(literal)) {}

AlignedFieldFilter::AlignedFieldFilter(Kind kind, Ptr left, Ptr right)
    : TablePredicate(kind, std::move(left), std::move(right)) {}

AlignedFieldFilter::Ptr AlignedFieldFilter::compare(std::string column,
                                                    CompareOp op,
                                                    Literal literal) {
    return Ptr(new AlignedFieldFilter(Kind::COMPARISON,
                                      normalize_column_name(column), op,
                                      std::move(literal)));
}

AlignedFieldFilter::Ptr AlignedFieldFilter::is_null(std::string column) {
    return Ptr(new AlignedFieldFilter(Kind::IS_NULL,
                                      normalize_column_name(column),
                                      CompareOp::EQ, Literal()));
}

AlignedFieldFilter::Ptr AlignedFieldFilter::is_not_null(std::string column) {
    return Ptr(new AlignedFieldFilter(Kind::IS_NOT_NULL,
                                      normalize_column_name(column),
                                      CompareOp::EQ, Literal()));
}

AlignedFieldFilter::Ptr AlignedFieldFilter::and_filter(Ptr left, Ptr right) {
    return Ptr(
        new AlignedFieldFilter(Kind::AND, std::move(left), std::move(right)));
}

AlignedFieldFilter::Ptr AlignedFieldFilter::or_filter(Ptr left, Ptr right) {
    return Ptr(
        new AlignedFieldFilter(Kind::OR, std::move(left), std::move(right)));
}

AlignedFieldFilter::Ptr AlignedFieldFilter::adopt_binary(
    bool conjunction, AlignedFieldFilter* left, AlignedFieldFilter* right) {
    Ptr parent(new AlignedFieldFilter(conjunction ? Kind::AND : Kind::OR,
                                      nullptr, nullptr));
    parent->left_.reset(left);
    parent->right_.reset(right);
    return parent;
}

AlignedFieldFilter::Ptr AlignedFieldFilter::not_filter(Ptr child) {
    Ptr result = adopt_not(child.get());
    child.release();
    return result;
}

AlignedFieldFilter::Ptr AlignedFieldFilter::adopt_not(
    AlignedFieldFilter* child) {
    if (child && child->kind() == Kind::NOT) {
        // Cancel consecutive NOTs without growing the tree. A missing operand
        // stays invalid even when negated again.
        if (!child->left_) return Ptr(child);
        Ptr wrapper(child);
        return Ptr(static_cast<AlignedFieldFilter*>(wrapper->left_.release()));
    }
    Ptr parent(new AlignedFieldFilter(Kind::NOT, nullptr, nullptr));
    parent->left_.reset(child);
    return parent;
}

AlignedFieldFilter::Ptr AlignedFieldFilter::clone() const {
    Ptr copy(new AlignedFieldFilter(kind_, column_, compare_op_, literal_));
    if (left_) copy->left_ = left_field()->clone();
    if (right_) copy->right_ = right_field()->clone();
    return copy;
}

std::vector<std::string> AlignedFieldFilter::referenced_columns() const {
    std::vector<std::string> columns;
    std::set<std::string> seen_columns;
    std::set<const AlignedFieldFilter*> seen_nodes;
    std::vector<const AlignedFieldFilter*> stack{this};
    while (!stack.empty()) {
        const AlignedFieldFilter* node = stack.back();
        stack.pop_back();
        if (node == nullptr || !seen_nodes.insert(node).second) continue;
        if (node->kind_ == Kind::COMPARISON || node->kind_ == Kind::IS_NULL ||
            node->kind_ == Kind::IS_NOT_NULL) {
            if (seen_columns.insert(node->column_).second) {
                columns.push_back(node->column_);
            }
            continue;
        }
        if (node->right_) stack.push_back(node->right_field());
        if (node->left_) stack.push_back(node->left_field());
    }
    return columns;
}

bool AlignedFieldFilter::is_valid() const {
    switch (kind_) {
        case Kind::COMPARISON:
        case Kind::IS_NULL:
        case Kind::IS_NOT_NULL:
            return true;
        case Kind::NOT:
            return left_ && left_field()->is_valid();
        case Kind::BETWEEN:
        case Kind::NOT_BETWEEN:
        case Kind::REGEXP:
        case Kind::NOT_REGEXP:
        case Kind::CUSTOM:
            return false;
        case Kind::AND:
        case Kind::OR:
            return left_ != nullptr && right_ != nullptr &&
                   left_field()->is_valid() && right_field()->is_valid();
    }
    return false;
}

int AlignedFieldFilter::bind(TableSchema& schema) {
    if (kind_ == Kind::NOT) {
        return left_
                   ? static_cast<AlignedFieldFilter*>(left_.get())->bind(schema)
                   : common::E_INVALID_ARG;
    }
    if (kind_ == Kind::AND || kind_ == Kind::OR) {
        if (!left_ || !right_) return common::E_INVALID_ARG;
        const int ret =
            static_cast<AlignedFieldFilter*>(left_.get())->bind(schema);
        if (ret != common::E_OK) return ret;
        return static_cast<AlignedFieldFilter*>(right_.get())->bind(schema);
    }
    const common::ColumnSchema column = schema.get_column_schema(column_);
    if (!column.is_valid()) return common::E_COLUMN_NOT_EXIST;
    if (column.column_category_ != common::ColumnCategory::FIELD)
        return common::E_INVALID_ARG;
    if (kind_ != Kind::COMPARISON) return common::E_OK;
    return bind_literal(literal_, column.data_type_);
}

int AlignedFieldFilter::check_exact_literals(TableSchema& schema) const {
    // Iterative walk: this check runs on every query, and must not add another
    // recursion level to the tree traversals.
    std::vector<const AlignedFieldFilter*> stack{this};
    while (!stack.empty()) {
        const AlignedFieldFilter* node = stack.back();
        stack.pop_back();
        if (node == nullptr) continue;
        if (node->kind_ == Kind::AND || node->kind_ == Kind::OR ||
            node->kind_ == Kind::NOT) {
            if (node->right_) stack.push_back(node->right_field());
            if (node->left_) stack.push_back(node->left_field());
            continue;
        }
        if (node->kind_ != Kind::COMPARISON) continue;
        const common::ColumnSchema column =
            schema.get_column_schema(node->column_);
        if (!column.is_valid()) {
            return common::E_COLUMN_NOT_EXIST;
        }
        if (column.column_category_ != common::ColumnCategory::FIELD) {
            return common::E_INVALID_ARG;
        }
        const int ret = check_exact_literal(node->literal_, column.data_type_);
        if (ret != common::E_OK) return ret;
    }
    return common::E_OK;
}

int AlignedFieldFilter::height() const {
    struct Entry {
        const AlignedFieldFilter* node;
        int height;
    };
    std::vector<Entry> stack;
    stack.push_back(Entry{this, 1});
    int max_height = 0;
    while (!stack.empty()) {
        Entry entry = stack.back();
        stack.pop_back();
        if (entry.node == nullptr) continue;
        if (entry.height > max_height) max_height = entry.height;
        if (entry.node->right_ != nullptr) {
            stack.push_back(Entry{entry.node->right_field(), entry.height + 1});
        }
        if (entry.node->left_ != nullptr) {
            stack.push_back(
                Entry{entry.node->left_field(),
                      entry.height + (entry.node->kind_ != Kind::NOT)});
        }
    }
    return max_height;
}

bool AlignedFieldFilter::may_match(
    const std::map<std::string, Statistic*>& statistics,
    int64_t row_count) const {
    return page_matches(statistics, row_count, false, false);
}

bool AlignedFieldFilter::all_match(
    const std::map<std::string, Statistic*>& statistics,
    int64_t row_count) const {
    return page_matches(statistics, row_count, true, false);
}

bool AlignedFieldFilter::page_matches(
    const std::map<std::string, Statistic*>& statistics, int64_t row_count,
    bool require_all, bool negated) const {
    if (kind_ == Kind::NOT) {
        return left_ ? left_field()->page_matches(statistics, row_count,
                                                  require_all, !negated)
                     : !require_all;
    }
    if (kind_ == Kind::AND || kind_ == Kind::OR) {
        if (!left_ || !right_) return !require_all;
        const bool lhs = left_field()->page_matches(statistics, row_count,
                                                    require_all, negated);
        if ((kind_ == Kind::AND) != negated) {
            return lhs && right_field()->page_matches(statistics, row_count,
                                                      require_all, negated);
        }
        return lhs || right_field()->page_matches(statistics, row_count,
                                                  require_all, negated);
    }
    return require_all ? leaf_all_match(statistics, row_count, negated)
                       : leaf_may_match(statistics, row_count, negated);
}

bool AlignedFieldFilter::leaf_may_match(
    const std::map<std::string, Statistic*>& statistics, int64_t row_count,
    bool negated) const {
    const auto found = statistics.find(column_);
    if (found == statistics.end() || found->second == nullptr) return true;
    Statistic* statistic = found->second;
    if (kind_ == Kind::IS_NULL || kind_ == Kind::IS_NOT_NULL) {
        const bool selects_null = (kind_ == Kind::IS_NULL) != negated;
        return selects_null ? (row_count <= 0 || statistic->count_ < row_count)
                            : statistic->count_ > 0;
    }
    if (statistic->count_ <= 0) return false;

    if (auto* typed = dynamic_cast<Int32Statistic*>(statistic)) {
        if (literal_.type != common::INT32) return true;
        switch (negated ? negate_comparison(compare_op_) : compare_op_) {
            case CompareOp::EQ:
                return typed->min_value_ <= literal_.int32_value &&
                       literal_.int32_value <= typed->max_value_;
            case CompareOp::NE:
                return !(typed->min_value_ == typed->max_value_ &&
                         typed->min_value_ == literal_.int32_value &&
                         typed->count_ == row_count);
            case CompareOp::LT:
                return typed->min_value_ < literal_.int32_value;
            case CompareOp::LE:
                return typed->min_value_ <= literal_.int32_value;
            case CompareOp::GT:
                return typed->max_value_ > literal_.int32_value;
            case CompareOp::GE:
                return typed->max_value_ >= literal_.int32_value;
        }
    }
    if (auto* typed = dynamic_cast<Int64Statistic*>(statistic)) {
        if (literal_.type != common::INT64) return true;
        switch (negated ? negate_comparison(compare_op_) : compare_op_) {
            case CompareOp::EQ:
                return typed->min_value_ <= literal_.int64_value &&
                       literal_.int64_value <= typed->max_value_;
            case CompareOp::NE:
                return !(typed->min_value_ == typed->max_value_ &&
                         typed->min_value_ == literal_.int64_value &&
                         typed->count_ == row_count);
            case CompareOp::LT:
                return typed->min_value_ < literal_.int64_value;
            case CompareOp::LE:
                return typed->min_value_ <= literal_.int64_value;
            case CompareOp::GT:
                return typed->max_value_ > literal_.int64_value;
            case CompareOp::GE:
                return typed->max_value_ >= literal_.int64_value;
        }
    }
    if (auto* typed = dynamic_cast<FloatStatistic*>(statistic)) {
        if (literal_.type != common::FLOAT || has_nan_statistics(*typed) ||
            (negated && compare_op_ != CompareOp::EQ &&
             compare_op_ != CompareOp::NE && std::isnan(literal_.float_value)))
            return true;
        // Complementing an ordered operator is safe only when neither the
        // page nor the literal can contain NaN.
        const CompareOp op =
            negated ? negate_comparison(compare_op_) : compare_op_;
        switch (op) {
            case CompareOp::EQ:
                return typed->min_value_ <= literal_.float_value &&
                       literal_.float_value <= typed->max_value_;
            case CompareOp::NE:
                return !(typed->min_value_ == typed->max_value_ &&
                         typed->min_value_ == literal_.float_value &&
                         typed->count_ == row_count);
            case CompareOp::LT:
                return typed->min_value_ < literal_.float_value;
            case CompareOp::LE:
                return typed->min_value_ <= literal_.float_value;
            case CompareOp::GT:
                return typed->max_value_ > literal_.float_value;
            case CompareOp::GE:
                return typed->max_value_ >= literal_.float_value;
        }
    }
    if (auto* typed = dynamic_cast<DoubleStatistic*>(statistic)) {
        if (literal_.type != common::DOUBLE || has_nan_statistics(*typed) ||
            (negated && compare_op_ != CompareOp::EQ &&
             compare_op_ != CompareOp::NE && std::isnan(literal_.double_value)))
            return true;
        const CompareOp op =
            negated ? negate_comparison(compare_op_) : compare_op_;
        switch (op) {
            case CompareOp::EQ:
                return typed->min_value_ <= literal_.double_value &&
                       literal_.double_value <= typed->max_value_;
            case CompareOp::NE:
                return !(typed->min_value_ == typed->max_value_ &&
                         typed->min_value_ == literal_.double_value &&
                         typed->count_ == row_count);
            case CompareOp::LT:
                return typed->min_value_ < literal_.double_value;
            case CompareOp::LE:
                return typed->min_value_ <= literal_.double_value;
            case CompareOp::GT:
                return typed->max_value_ > literal_.double_value;
            case CompareOp::GE:
                return typed->max_value_ >= literal_.double_value;
        }
    }
    return true;
}

bool AlignedFieldFilter::leaf_all_match(
    const std::map<std::string, Statistic*>& statistics, int64_t row_count,
    bool negated) const {
    const auto found = statistics.find(column_);
    if (found == statistics.end() || found->second == nullptr) return false;
    Statistic* statistic = found->second;
    if (kind_ == Kind::IS_NULL || kind_ == Kind::IS_NOT_NULL) {
        const bool selects_null = (kind_ == Kind::IS_NULL) != negated;
        return selects_null ? statistic->count_ == 0
                            : statistic->count_ == row_count;
    }
    // Ordinary comparisons do not match NULL. A page-wide match requires that
    // every row has a non-NULL value and that the whole min/max range passes.
    if (statistic->count_ != row_count) return false;

    if (auto* typed = dynamic_cast<Int32Statistic*>(statistic)) {
        if (literal_.type != common::INT32) return false;
        switch (negated ? negate_comparison(compare_op_) : compare_op_) {
            case CompareOp::EQ:
                return typed->min_value_ == literal_.int32_value &&
                       typed->max_value_ == literal_.int32_value;
            case CompareOp::NE:
                return literal_.int32_value < typed->min_value_ ||
                       literal_.int32_value > typed->max_value_;
            case CompareOp::LT:
                return typed->max_value_ < literal_.int32_value;
            case CompareOp::LE:
                return typed->max_value_ <= literal_.int32_value;
            case CompareOp::GT:
                return typed->min_value_ > literal_.int32_value;
            case CompareOp::GE:
                return typed->min_value_ >= literal_.int32_value;
        }
    }
    if (auto* typed = dynamic_cast<Int64Statistic*>(statistic)) {
        if (literal_.type != common::INT64) return false;
        switch (negated ? negate_comparison(compare_op_) : compare_op_) {
            case CompareOp::EQ:
                return typed->min_value_ == literal_.int64_value &&
                       typed->max_value_ == literal_.int64_value;
            case CompareOp::NE:
                return literal_.int64_value < typed->min_value_ ||
                       literal_.int64_value > typed->max_value_;
            case CompareOp::LT:
                return typed->max_value_ < literal_.int64_value;
            case CompareOp::LE:
                return typed->max_value_ <= literal_.int64_value;
            case CompareOp::GT:
                return typed->min_value_ > literal_.int64_value;
            case CompareOp::GE:
                return typed->min_value_ >= literal_.int64_value;
        }
    }
    if (auto* typed = dynamic_cast<FloatStatistic*>(statistic)) {
        if (literal_.type != common::FLOAT || has_nan_statistics(*typed) ||
            (negated && compare_op_ != CompareOp::EQ &&
             compare_op_ != CompareOp::NE && std::isnan(literal_.float_value)))
            return false;
        const CompareOp op =
            negated ? negate_comparison(compare_op_) : compare_op_;
        switch (op) {
            case CompareOp::EQ:
                return typed->min_value_ == literal_.float_value &&
                       typed->max_value_ == literal_.float_value;
            case CompareOp::NE:
                return literal_.float_value < typed->min_value_ ||
                       literal_.float_value > typed->max_value_;
            case CompareOp::LT:
                return typed->max_value_ < literal_.float_value;
            case CompareOp::LE:
                return typed->max_value_ <= literal_.float_value;
            case CompareOp::GT:
                return typed->min_value_ > literal_.float_value;
            case CompareOp::GE:
                return typed->min_value_ >= literal_.float_value;
        }
    }
    if (auto* typed = dynamic_cast<DoubleStatistic*>(statistic)) {
        if (literal_.type != common::DOUBLE || has_nan_statistics(*typed) ||
            (negated && compare_op_ != CompareOp::EQ &&
             compare_op_ != CompareOp::NE && std::isnan(literal_.double_value)))
            return false;
        const CompareOp op =
            negated ? negate_comparison(compare_op_) : compare_op_;
        switch (op) {
            case CompareOp::EQ:
                return typed->min_value_ == literal_.double_value &&
                       typed->max_value_ == literal_.double_value;
            case CompareOp::NE:
                return literal_.double_value < typed->min_value_ ||
                       literal_.double_value > typed->max_value_;
            case CompareOp::LT:
                return typed->max_value_ < literal_.double_value;
            case CompareOp::LE:
                return typed->max_value_ <= literal_.double_value;
            case CompareOp::GT:
                return typed->min_value_ > literal_.double_value;
            case CompareOp::GE:
                return typed->min_value_ >= literal_.double_value;
        }
    }
    return false;
}

int AlignedFieldFilter::evaluate(common::TsBlock& block,
                                 const std::vector<std::string>& column_names,
                                 SelectionMask& mask) const {
    std::map<std::string, uint32_t> column_index;
    for (uint32_t i = 0; i < column_names.size(); ++i) {
        column_index[column_names[i]] = i + 1;
    }

    return evaluate_tree(block.get_row_count(), mask,
                         [&](const AlignedFieldFilter& leaf, bool negated,
                             SelectionMask& result) {
                             return leaf.evaluate_leaf(block, column_index,
                                                       negated, result);
                         });
}

int AlignedFieldFilter::evaluate_columns(const std::vector<ColumnView>& columns,
                                         uint32_t row_count,
                                         SelectionMask& mask) const {
    std::map<std::string, uint32_t> column_index;
    for (uint32_t i = 0; i < columns.size(); ++i) {
        column_index[columns[i].name] = i;
    }

    return evaluate_tree(row_count, mask,
                         [&](const AlignedFieldFilter& leaf, bool negated,
                             SelectionMask& result) -> int {
                             const auto found = column_index.find(leaf.column_);
                             if (found == column_index.end())
                                 return common::E_COLUMN_NOT_EXIST;
                             return leaf.evaluate_leaf(columns[found->second],
                                                       row_count, negated,
                                                       result);
                         });
}

// Carry NOT down to the comparison. Complementing a completed one-bit mask
// would also select NULL rows; only non-null comparisons may be inverted.
template <typename EvaluateLeaf>
int AlignedFieldFilter::evaluate_tree(uint32_t row_count, SelectionMask& mask,
                                      EvaluateLeaf evaluate_leaf) const {
    struct Frame {
        const AlignedFieldFilter* node;
        bool negated;
        bool combine;
    };
    std::vector<Frame> pending{{this, false, false}};
    std::vector<SelectionMask> results;
    while (!pending.empty()) {
        const Frame frame = pending.back();
        pending.pop_back();
        const auto* node = frame.node;
        if (!node) return common::E_INVALID_ARG;
        if (frame.combine) {
            SelectionMask rhs = std::move(results.back());
            results.pop_back();
            if ((node->kind_ == Kind::AND) != frame.negated) {
                results.back().and_with(rhs);
            } else {
                results.back().or_with(rhs);
            }
        } else if (node->kind_ == Kind::NOT) {
            pending.push_back({node->left_field(), !frame.negated, false});
        } else if (node->kind_ == Kind::AND || node->kind_ == Kind::OR) {
            if (!node->left_ || !node->right_) return common::E_INVALID_ARG;
            pending.push_back({node, frame.negated, true});
            pending.push_back({node->right_field(), frame.negated, false});
            pending.push_back({node->left_field(), frame.negated, false});
        } else {
            results.emplace_back(row_count);
            const int ret = evaluate_leaf(*node, frame.negated, results.back());
            if (ret != common::E_OK) return ret;
        }
    }
    mask = std::move(results.back());
    return common::E_OK;
}

int AlignedFieldFilter::evaluate_leaf(const ColumnView& column,
                                      uint32_t row_count, bool negated,
                                      SelectionMask& mask) const {
    if (column.type == common::INVALID_DATATYPE) return common::E_INVALID_ARG;
    if ((column.notnull_bitmap != nullptr &&
         static_cast<uint64_t>(column.row_offset) + row_count >
             static_cast<uint64_t>(column.notnull_bitmap_size) * 8U) ||
        column.nonnull_start > column.value_count) {
        return common::E_INVALID_ARG;
    }
    uint32_t nonnull_index = column.nonnull_start;
    for (uint32_t row = 0; row < row_count; ++row) {
        const uint64_t source_row =
            static_cast<uint64_t>(column.row_offset) + row;
        bool is_null = true;
        if (column.notnull_bitmap != nullptr &&
            source_row <
                static_cast<uint64_t>(column.notnull_bitmap_size) * 8U) {
            is_null = (column.notnull_bitmap[source_row / 8U] &
                       (0x80U >> (source_row % 8U))) == 0;
        }

        const char* data = nullptr;
        uint32_t len = 0;
        if (!is_null) {
            if (nonnull_index >= column.value_count)
                return common::E_INVALID_ARG;
            if (column.type == common::STRING || column.type == common::TEXT ||
                column.type == common::BLOB) {
                if (column.string_values == nullptr) {
                    return common::E_INVALID_ARG;
                }
                data = column.string_values[nonnull_index].buf_;
                len = column.string_values[nonnull_index].len_;
            } else {
                if (column.fixed_values == nullptr) {
                    return common::E_INVALID_ARG;
                }
                const uint32_t elem_size =
                    common::get_data_type_size(column.type);
                data = column.fixed_values +
                       static_cast<size_t>(nonnull_index) * elem_size;
                len = elem_size;
            }
            ++nonnull_index;
        }

        bool satisfied = false;
        if (kind_ == Kind::IS_NULL) {
            satisfied = is_null != negated;
        } else if (kind_ == Kind::IS_NOT_NULL) {
            satisfied = is_null == negated;
        } else if (!is_null) {
            if (column.type == common::BOOLEAN &&
                literal_.type == common::BOOLEAN) {
                bool value;
                std::memcpy(&value, data, sizeof(value));
                satisfied =
                    compare_values(value, literal_.bool_value, compare_op_);
            } else if ((column.type == common::INT32 ||
                        column.type == common::DATE) &&
                       literal_.type == common::INT32) {
                int32_t value;
                std::memcpy(&value, data, sizeof(value));
                satisfied =
                    compare_values(value, literal_.int32_value, compare_op_);
            } else if ((column.type == common::INT64 ||
                        column.type == common::TIMESTAMP) &&
                       literal_.type == common::INT64) {
                int64_t value;
                std::memcpy(&value, data, sizeof(value));
                satisfied =
                    compare_values(value, literal_.int64_value, compare_op_);
            } else if (column.type == common::FLOAT &&
                       literal_.type == common::FLOAT) {
                float value;
                std::memcpy(&value, data, sizeof(value));
                satisfied =
                    compare_values(value, literal_.float_value, compare_op_);
            } else if (column.type == common::DOUBLE &&
                       literal_.type == common::DOUBLE) {
                double value;
                std::memcpy(&value, data, sizeof(value));
                satisfied =
                    compare_values(value, literal_.double_value, compare_op_);
            } else if (is_string_type(column.type) &&
                       is_string_type(literal_.type)) {
                satisfied = compare_values(std::string(data, len),
                                           literal_.string_value, compare_op_);
            } else {
                return common::E_NOT_SUPPORT;
            }
            // NULL never satisfies a comparison, negated or not.
            if (negated) satisfied = !satisfied;
        }
        if (satisfied) mask.set_one(row);
    }
    return common::E_OK;
}

int AlignedFieldFilter::evaluate_leaf(
    common::TsBlock& block, const std::map<std::string, uint32_t>& column_index,
    bool negated, SelectionMask& mask) const {
    const auto found = column_index.find(column_);
    if (found == column_index.end()) return common::E_COLUMN_NOT_EXIST;

    const uint32_t vector_index = found->second;
    if (vector_index >= block.get_column_count()) return common::E_INVALID_ARG;
    common::Vector* vector = block.get_vector(vector_index);
    if (vector == nullptr) return common::E_INVALID_ARG;

    common::ColIterator iter(vector_index, &block);
    const common::TSDataType column_type = vector->get_vector_type();
    for (uint32_t row = 0; row < block.get_row_count(); ++row) {
        uint32_t len = 0;
        bool is_null = false;
        char* data = iter.read(&len, &is_null);

        bool satisfied = false;
        if (kind_ == Kind::IS_NULL) {
            satisfied = is_null != negated;
        } else if (kind_ == Kind::IS_NOT_NULL) {
            satisfied = is_null == negated;
        } else if (!is_null) {
            if (column_type == common::BOOLEAN &&
                literal_.type == common::BOOLEAN) {
                bool value;
                std::memcpy(&value, data, sizeof(value));
                satisfied =
                    compare_values(value, literal_.bool_value, compare_op_);
            } else if ((column_type == common::INT32 ||
                        column_type == common::DATE) &&
                       literal_.type == common::INT32) {
                int32_t value;
                std::memcpy(&value, data, sizeof(value));
                satisfied =
                    compare_values(value, literal_.int32_value, compare_op_);
            } else if ((column_type == common::INT64 ||
                        column_type == common::TIMESTAMP) &&
                       literal_.type == common::INT64) {
                int64_t value;
                std::memcpy(&value, data, sizeof(value));
                satisfied =
                    compare_values(value, literal_.int64_value, compare_op_);
            } else if (column_type == common::FLOAT &&
                       literal_.type == common::FLOAT) {
                float value;
                std::memcpy(&value, data, sizeof(value));
                satisfied =
                    compare_values(value, literal_.float_value, compare_op_);
            } else if (column_type == common::DOUBLE &&
                       literal_.type == common::DOUBLE) {
                double value;
                std::memcpy(&value, data, sizeof(value));
                satisfied =
                    compare_values(value, literal_.double_value, compare_op_);
            } else if (is_string_type(column_type) &&
                       is_string_type(literal_.type)) {
                satisfied = compare_values(std::string(data, len),
                                           literal_.string_value, compare_op_);
            } else {
                return common::E_NOT_SUPPORT;
            }
            // NULL never satisfies a comparison, negated or not.
            if (negated) satisfied = !satisfied;
        }
        if (satisfied) mask.set_one(row);
        iter.next();
    }
    return common::E_OK;
}

}  // namespace storage
