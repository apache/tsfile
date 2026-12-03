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

int detail::bind_literal(Expression::Literal& literal,
                         common::TSDataType column_type) {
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

namespace {
int bind_value_leaf(Expression& node, common::TSDataType type) {
    auto& operand = *node.operand_;
    switch (node.type_) {
        case IS_NULL:
        case IS_NOT_NULL:
            return common::E_OK;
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

int AlignedFieldFilter::bind(const Expression& expr, TableSchema& schema,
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
    if (ret == common::E_OK)
        result.reset(new AlignedFieldFilter(std::move(bound)));
    return ret;
}

}  // namespace storage
