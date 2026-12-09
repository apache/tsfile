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

#include "reader/filter/tag_filter.h"

#include <algorithm>

#include "common/tag_order.h"
#include "reader/filter/bind_expression.h"

namespace storage {

int TagFilter::bind(const Expression& expression, TableSchema& schema,
                    Ptr& result) {
    result.reset();
    int ret = detail::bind_expression(
        expression, result,
        [&](const Expression& source, Ptr left, Ptr right, Ptr& out) -> int {
            Ptr node(new TagFilter(source.type_));
            if (source.operand_) {
                const int status = node->bind_operand(*source.operand_, schema);
                if (status != common::E_OK) return status;
            }
            node->left_ = std::move(left);
            node->right_ = std::move(right);
            out = std::move(node);
            return common::E_OK;
        });
    if (ret == common::E_OK && result->type_ == COMPARISON &&
        result->comparison_ == Expression::CompareOp::EQ) {
        const auto categories = schema.get_column_categories();
        if (std::count(categories.begin(), categories.end(),
                       common::ColumnCategory::TAG) == 1) {
            result->exact_device_id_ =
                std::make_shared<StringArrayDeviceID>(std::vector<std::string>{
                    schema.get_table_name(), result->value_});
        }
    }
    return ret;
}

int TagFilter::bind_operand(const Expression::Operand& operand,
                            TableSchema& schema) {
    const int order = schema.find_id_column_order(operand.reference);
    if (order < 0) return common::E_COLUMN_NOT_EXIST;
    const auto type = schema.get_column_schema(operand.reference).data_type_;
    if (type != common::STRING && type != common::TEXT)
        return common::E_NOT_SUPPORT;
    segment_ = static_cast<size_t>(order) + 1;
    if (type_ == IS_NULL || type_ == IS_NOT_NULL) return common::E_OK;
    if (type_ == REGEXP || type_ == NOT_REGEXP) {
        pattern_ = operand.pattern;
        return common::E_OK;
    }
    if (operand.literal.type != common::STRING) return common::E_NOT_SUPPORT;
    value_ = operand.literal.string_value;
    switch (type_) {
        case COMPARISON:
            comparison_ = operand.comparison;
            break;
        case BETWEEN:
        case NOT_BETWEEN:
            if (operand.upper.type != common::STRING)
                return common::E_NOT_SUPPORT;
            upper_ = operand.upper.string_value;
            break;
        default:
            return common::E_NOT_SUPPORT;
    }
    return common::E_OK;
}

bool TagFilter::matches(const std::vector<std::string*>& segments) const {
    switch (type_) {
        case AND_EXPR:
            return left_->matches(segments) && right_->matches(segments);
        case OR_EXPR:
            return left_->matches(segments) || right_->matches(segments);
        case NOT:
            return !left_->matches(segments);
        default:
            break;
    }
    const auto* value =
        segment_ < segments.size() ? segments[segment_] : nullptr;
    if (type_ == IS_NULL) return value == nullptr;
    if (type_ == IS_NOT_NULL) return value != nullptr;
    if (!value) return false;
    if (type_ == COMPARISON) {
        if (comparison_ == Expression::CompareOp::EQ) return *value == value_;
        if (comparison_ == Expression::CompareOp::NE) return *value != value_;
        return Expression::compare_values(compare_tag_values(*value, value_), 0,
                                          comparison_);
    }
    if (type_ == BETWEEN || type_ == NOT_BETWEEN)
        return (compare_tag_values(value_, *value) <= 0 &&
                compare_tag_values(*value, upper_) <= 0) == (type_ == BETWEEN);
    if (!pattern_) return false;
    try {
        return std::regex_search(*value, *pattern_) == (type_ == REGEXP);
    } catch (const std::regex_error&) {
        return type_ == NOT_REGEXP;
    }
}

}  // namespace storage
