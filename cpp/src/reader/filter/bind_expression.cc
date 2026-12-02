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

#include "reader/filter/bind_expression.h"

#include <cmath>
#include <cstring>
#include <limits>
#include <set>
#include <utility>

#include "common/schema.h"
#include "reader/filter/aligned_field_filter.h"
#include "utils/storage_utils.h"

namespace storage {
namespace {

bool is_numeric_type(common::TSDataType type) {
    return type == common::INT32 || type == common::INT64 ||
           type == common::FLOAT || type == common::DOUBLE ||
           type == common::DATE || type == common::TIMESTAMP;
}

template <typename T, typename S>
T numeric_cast(S value) {
    return static_cast<T>(value);
}

// Narrowing a signed integer keeps its low 32 bits.
template <>
int32_t numeric_cast<int32_t, int64_t>(int64_t value) {
    const uint32_t bits = static_cast<uint32_t>(value);
    int32_t result;
    std::memcpy(&result, &bits, sizeof(result));
    return result;
}

template <typename T, typename S>
T floating_to_integer(S value) {
    // Truncate in range, clamp at the endpoints and map NaN to zero.
    if (std::isnan(value)) return 0;
    if (value >= static_cast<S>(std::numeric_limits<T>::max()))
        return std::numeric_limits<T>::max();
    if (value <= static_cast<S>(std::numeric_limits<T>::min()))
        return std::numeric_limits<T>::min();
    return static_cast<T>(value);
}

template <>
int32_t numeric_cast<int32_t, float>(float value) {
    return floating_to_integer<int32_t>(value);
}
template <>
int32_t numeric_cast<int32_t, double>(double value) {
    return floating_to_integer<int32_t>(value);
}
template <>
int64_t numeric_cast<int64_t, float>(float value) {
    return floating_to_integer<int64_t>(value);
}
template <>
int64_t numeric_cast<int64_t, double>(double value) {
    return floating_to_integer<int64_t>(value);
}

template <>
float numeric_cast<float, double>(double value) {
    const double maximum = std::numeric_limits<float>::max();
    // Above the largest finite float, round to infinity at the halfway
    // point to the next exponent.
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
T numeric_value(const Expression::Literal& literal) {
    switch (literal.type) {
        case common::DATE:
        case common::INT32:
            return numeric_cast<T>(literal.int32_value);
        case common::TIMESTAMP:
        case common::INT64:
            return numeric_cast<T>(literal.int64_value);
        case common::FLOAT:
            return numeric_cast<T>(literal.float_value);
        case common::DOUBLE:
            return numeric_cast<T>(literal.double_value);
        default:
            ASSERT(false);
            return T();
    }
}

}  // namespace

int bind_literal(Expression::Literal& literal, common::TSDataType column_type) {
    using Literal = Expression::Literal;
    if (is_numeric_type(column_type) && is_numeric_type(literal.type)) {
        switch (column_type) {
            case common::DATE:
            case common::INT32:
                literal = Literal::int32(numeric_value<int32_t>(literal));
                break;
            case common::TIMESTAMP:
            case common::INT64:
                literal = Literal::int64(numeric_value<int64_t>(literal));
                break;
            case common::FLOAT:
                literal = Literal::float32(numeric_value<float>(literal));
                break;
            case common::DOUBLE:
                literal = Literal::float64(numeric_value<double>(literal));
                break;
            default:
                return common::E_NOT_SUPPORT;
        }
        return common::E_OK;
    }
    if ((column_type == common::BOOLEAN && literal.type == common::BOOLEAN) ||
        (common::is_string_type(column_type) &&
         common::is_string_type(literal.type)))
        return common::E_OK;
    return common::E_NOT_SUPPORT;
}

AlignedFieldFilter::AlignedFieldFilter(Kind kind, std::string column,
                                       CompareOp op, Literal literal)
    : BoundPredicate(kind, op),
      column_(std::move(column)),
      literal_(std::move(literal)) {}

AlignedFieldFilter::AlignedFieldFilter(Kind kind, Ptr left, Ptr right)
    : BoundPredicate(kind, std::move(left), std::move(right)) {}

AlignedFieldFilter::Ptr AlignedFieldFilter::compare(std::string column,
                                                    CompareOp op,
                                                    Literal literal) {
    return Ptr(new AlignedFieldFilter(Kind::COMPARISON, to_lower(column), op,
                                      std::move(literal)));
}

AlignedFieldFilter::Ptr AlignedFieldFilter::is_null(std::string column) {
    return Ptr(new AlignedFieldFilter(Kind::IS_NULL, to_lower(column),
                                      CompareOp::EQ, Literal()));
}

AlignedFieldFilter::Ptr AlignedFieldFilter::is_not_null(std::string column) {
    return Ptr(new AlignedFieldFilter(Kind::IS_NOT_NULL, to_lower(column),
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

AlignedFieldFilter::Ptr AlignedFieldFilter::not_filter(Ptr child) {
    if (child && child->kind() == Kind::NOT) {
        // Keep NOT(NULL operand) invalid across repeated negations.
        if (!child->left_) return child;
        return Ptr(static_cast<AlignedFieldFilter*>(child->left_.release()));
    }
    return Ptr(new AlignedFieldFilter(Kind::NOT, std::move(child), nullptr));
}

int AlignedFieldFilter::from_expression(const Expression& expr, Ptr& out,
                                        bool table_columns) {
    auto leaf = [&](ExpressionType type, const Expression::Operand& operand,
                    Ptr& result) -> int {
        std::string name =
            table_columns ? to_lower(operand.reference) : operand.reference;
        switch (type) {
            case Kind::IS_NULL:
            case Kind::IS_NOT_NULL:
            case Kind::COMPARISON:
                break;
            case ExpressionType::BETWEEN:
            case ExpressionType::NOT_BETWEEN: {
                Ptr lower(new AlignedFieldFilter(
                    Kind::COMPARISON, name, CompareOp::GE, operand.literal));
                Ptr upper(new AlignedFieldFilter(Kind::COMPARISON, name,
                                                 CompareOp::LE, operand.upper));
                result = and_filter(std::move(lower), std::move(upper));
                if (type == ExpressionType::NOT_BETWEEN)
                    result = not_filter(std::move(result));
                return common::E_OK;
            }
            default:
                return common::E_NOT_SUPPORT;
        }
        result.reset(new AlignedFieldFilter(
            type, std::move(name), operand.comparison, operand.literal));
        return common::E_OK;
    };
    return bind_expression(
        expr, out, leaf, [](ExpressionType type, Ptr left, Ptr right) {
            if (type == ExpressionType::NOT) return not_filter(std::move(left));
            if (type == AND_EXPR)
                return and_filter(std::move(left), std::move(right));
            return or_filter(std::move(left), std::move(right));
        });
}

int AlignedFieldFilter::bind_series(const SeriesBindings& bindings) {
    if (left_) {
        int ret = static_cast<AlignedFieldFilter*>(left_.get())
                      ->bind_series(bindings);
        if (ret != common::E_OK || !right_) return ret;
        return static_cast<AlignedFieldFilter*>(right_.get())
            ->bind_series(bindings);
    }
    auto it = bindings.find(column_);
    if (it == bindings.end()) return common::E_COLUMN_NOT_EXIST;
    series_index_ = it->second.first;
    return kind_ == Kind::COMPARISON ? bind_literal(literal_, it->second.second)
                                     : common::E_OK;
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
        case SERIES_EXPR:
        case GLOBALTIME_EXPR:
        case INVALID_EXPR:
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

}  // namespace storage
