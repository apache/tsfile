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
#include <limits>
#include <utility>

#include "common/schema.h"
#include "reader/filter/field_filter.h"
#include "utils/storage_utils.h"

namespace storage {
namespace {

using Literal = Expression::Literal;

// Use an exclusive upper bound. INT64_MAX rounds up to 2^63 as a double.
template <typename T>
bool fits_integer(double value) {
    const double limit = std::ldexp(1.0, std::numeric_limits<T>::digits);
    return value >= -limit && value < limit && std::trunc(value) == value;
}

bool represents_integer(double converted, int64_t value) {
    return fits_integer<int64_t>(converted) &&
           static_cast<int64_t>(converted) == value;
}

int bind_integer(Literal& literal, int64_t value, common::TSDataType target) {
    switch (target) {
        case common::DATE:
        case common::INT32:
            if (value < INT32_MIN || value > INT32_MAX)
                return common::E_TYPE_NOT_MATCH;
            literal = Literal::int32(static_cast<int32_t>(value));
            break;
        case common::TIMESTAMP:
        case common::INT64:
            literal = Literal::int64(value);
            break;
        case common::FLOAT: {
            const float converted = static_cast<float>(value);
            if (!represents_integer(converted, value))
                return common::E_TYPE_NOT_MATCH;
            literal = Literal::float32(converted);
            break;
        }
        case common::DOUBLE: {
            const double converted = static_cast<double>(value);
            if (!represents_integer(converted, value))
                return common::E_TYPE_NOT_MATCH;
            literal = Literal::float64(converted);
            break;
        }
        default:
            return common::E_NOT_SUPPORT;
    }
    return common::E_OK;
}

int bind_floating(Literal& literal, double value, common::TSDataType target) {
    switch (target) {
        case common::DATE:
        case common::INT32:
            if (!fits_integer<int32_t>(value)) return common::E_TYPE_NOT_MATCH;
            literal = Literal::int32(static_cast<int32_t>(value));
            break;
        case common::TIMESTAMP:
        case common::INT64:
            if (!fits_integer<int64_t>(value)) return common::E_TYPE_NOT_MATCH;
            literal = Literal::int64(static_cast<int64_t>(value));
            break;
        case common::FLOAT: {
            // Finite values just past FLT_MAX can still round to FLT_MAX.
            const double maximum = std::numeric_limits<float>::max();
            if (std::isfinite(value) && std::abs(value) > maximum) {
                const double half_ulp =
                    std::ldexp(1.0, std::numeric_limits<float>::max_exponent -
                                        std::numeric_limits<float>::digits - 1);
                if (std::abs(value) >= maximum + half_ulp)
                    return common::E_TYPE_NOT_MATCH;
                value = std::copysign(maximum, value);
            }
            literal = Literal::float32(static_cast<float>(value));
            break;
        }
        case common::DOUBLE:
            literal = Literal::float64(value);
            break;
        default:
            return common::E_NOT_SUPPORT;
    }
    return common::E_OK;
}

}  // namespace

int detail::bind_literal(Expression::Literal& literal,
                         common::TSDataType column_type) {
    switch (literal.type) {
        case common::INT32:
        case common::DATE:
            return bind_integer(literal, literal.int32_value, column_type);
        case common::INT64:
        case common::TIMESTAMP:
            return bind_integer(literal, literal.int64_value, column_type);
        case common::FLOAT:
            return bind_floating(literal, literal.float_value, column_type);
        case common::DOUBLE:
            return bind_floating(literal, literal.double_value, column_type);
        default:
            break;
    }
    if ((column_type == common::BOOLEAN && literal.type == common::BOOLEAN) ||
        (common::is_string_type(column_type) &&
         common::is_string_type(literal.type)))
        return common::E_OK;
    return common::E_NOT_SUPPORT;
}

namespace {
int bind_value_leaf(Expression& node, common::TSDataType type) {
    auto& operand = *node.operand_;
    switch (node.type_) {
        case IS_NULL:
        case IS_NOT_NULL:
            return common::E_OK;
        case REGEXP:
        case NOT_REGEXP:
            if (!operand.pattern) return common::E_INVALID_ARG;
            return common::is_string_type(type) ? common::E_OK
                                                : common::E_NOT_SUPPORT;
        case BETWEEN:
        case NOT_BETWEEN: {
            const int ret = detail::bind_literal(operand.upper, type);
            if (ret != common::E_OK) return ret;
            break;
        }
        case COMPARISON:
            break;
        default:
            return common::E_NOT_SUPPORT;
    }
    return detail::bind_literal(operand.literal, type);
}
}  // namespace

int FieldFilter::bind(const Expression& expr, TableSchema& schema,
                      Ptr& result) {
    result.reset();
    Expression::Ptr bound;
    const int ret = detail::bind_expression(
        expr, bound,
        [&](const Expression& source, Expression::Ptr left,
            Expression::Ptr right, Expression::Ptr& out) -> int {
            Expression::Ptr node(new Expression(source.type_));
            if (source.operand_) {
                node->operand_.reset(new Expression::Operand(*source.operand_));
                auto& name = node->operand_->reference;
                to_lowercase_inplace(name);
                const auto column = schema.get_column_schema(name);
                if (!column.is_valid()) return common::E_COLUMN_NOT_EXIST;
                if (column.column_category_ != common::ColumnCategory::FIELD)
                    return common::E_INVALID_ARG;
                const int status = bind_value_leaf(*node, column.data_type_);
                if (status != common::E_OK) return status;
            }
            node->left_ = left.release();
            node->right_ = right.release();
            out = std::move(node);
            return common::E_OK;
        });
    if (ret == common::E_OK) result.reset(new FieldFilter(std::move(bound)));
    return ret;
}

}  // namespace storage
