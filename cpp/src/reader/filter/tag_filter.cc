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

#include "tag_filter.h"

#include <utility>

#include "reader/filter/bind_expression.h"

namespace storage {

namespace {
bool matches_segment(ExpressionType type, Expression::CompareOp op,
                     size_t index, const std::string& literal,
                     const std::string& upper,
                     const std::vector<std::string*>& segments) {
    const auto* value = index < segments.size() ? segments[index] : nullptr;
    if (type == IS_NULL) return value == nullptr;
    if (type == IS_NOT_NULL) return value != nullptr;
    if (!value) return false;
    if (type == COMPARISON)
        return Expression::compare_values(*value, literal, op);
    if (type == BETWEEN || type == NOT_BETWEEN)
        return (literal <= *value && *value <= upper) == (type == BETWEEN);
    ASSERT(false);
    return false;
}

bool matches_device(const Expression& expr,
                    const std::vector<std::string*>& segments) {
    switch (expr.type_) {
        case AND_EXPR:
            return matches_device(*expr.left_, segments) &&
                   matches_device(*expr.right_, segments);
        case OR_EXPR:
            return matches_device(*expr.left_, segments) ||
                   matches_device(*expr.right_, segments);
        case NOT:
            return !matches_device(*expr.left_, segments);
        case REGEXP:
        case NOT_REGEXP:
            return expr.filter_->satisfyRow(0, segments);
        default: {
            const auto& leaf = *expr.operand_;
            return matches_segment(expr.type_, leaf.comparison, leaf.index,
                                   leaf.literal.string_value,
                                   leaf.upper.string_value, segments);
        }
    }
}
}  // namespace

int TagFilter::bind(const Expression& expr, TableSchema& schema,
                    std::unique_ptr<TagFilter>& out) {
    Expression::Ptr bound;
    const int ret = bind_expression(expr, bound, [&](Expression& node) -> int {
        auto& operand = *node.operand_;
        const int order = schema.find_id_column_order(operand.reference);
        if (order < 0) return common::E_COLUMN_NOT_EXIST;
        if (schema.get_column_schema(operand.reference).data_type_ !=
            common::STRING)
            return common::E_NOT_SUPPORT;
        operand.index = order + 1;
        if (node.type_ == IS_NULL || node.type_ == IS_NOT_NULL)
            return common::E_OK;
        if (operand.literal.type != common::STRING)
            return common::E_NOT_SUPPORT;
        switch (node.type_) {
            case COMPARISON:
                return common::E_OK;
            case BETWEEN:
            case NOT_BETWEEN:
                return operand.upper.type == common::STRING
                           ? common::E_OK
                           : common::E_NOT_SUPPORT;
            case REGEXP:
                node.filter_ =
                    new TagRegExp(order + 1, operand.literal.string_value);
                return common::E_OK;
            case NOT_REGEXP:
                node.filter_ =
                    new TagNotRegExp(order + 1, operand.literal.string_value);
                return common::E_OK;
            default:
                return common::E_NOT_SUPPORT;
        }
    });
    if (ret == common::E_OK) out.reset(new TagFilter(std::move(bound)));
    return ret;
}

TagFilter::TagFilter(Expression::Ptr expression) : TagFilter(-1, "") {
    expression_ = std::move(expression);
}

TagFilter::TagFilter(int col_idx, std::string value)
    : TagFilter(INVALID_EXPR, col_idx, std::move(value)) {}

TagFilter::TagFilter(ExpressionType type, int col_idx, std::string value,
                     Expression::CompareOp op)
    : value_(std::move(value)),
      col_idx_(col_idx),
      type_(type),
      comparison_(op) {}

TagFilter::~TagFilter() = default;

const std::string* TagFilter::exact_device_id_segment() const {
    if (expression_) {
        const auto* leaf = expression_->operand_.get();
        if (expression_->type_ == COMPARISON &&
            leaf->comparison == Expression::CompareOp::EQ && leaf->index == 1)
            return &leaf->literal.string_value;
    } else if (typeid(*this) == typeid(TagEq) && col_idx_ == 1) {
        return &value_;
    }
    return nullptr;
}

bool TagFilter::satisfyRow(int time, std::vector<std::string*> segments) const {
    return satisfyRow(std::move(segments));
}

bool TagFilter::satisfyRow(std::vector<std::string*> segments) const {
    if (expression_) return matches_device(*expression_, segments);
    return matches_segment(type_, comparison_, col_idx_, value_, value2_,
                           segments);
}

TagEq::TagEq(int col_idx, std::string value)
    : TagFilter(ExpressionType::COMPARISON, col_idx, std::move(value),
                Expression::CompareOp::EQ) {}

TagNeq::TagNeq(int col_idx, std::string value)
    : TagFilter(ExpressionType::COMPARISON, col_idx, std::move(value),
                Expression::CompareOp::NE) {}

TagLt::TagLt(int col_idx, std::string value)
    : TagFilter(ExpressionType::COMPARISON, col_idx, std::move(value),
                Expression::CompareOp::LT) {}

TagLteq::TagLteq(int col_idx, std::string value)
    : TagFilter(ExpressionType::COMPARISON, col_idx, std::move(value),
                Expression::CompareOp::LE) {}

TagGt::TagGt(int col_idx, std::string value)
    : TagFilter(ExpressionType::COMPARISON, col_idx, std::move(value),
                Expression::CompareOp::GT) {}

TagGteq::TagGteq(int col_idx, std::string value)
    : TagFilter(ExpressionType::COMPARISON, col_idx, std::move(value),
                Expression::CompareOp::GE) {}

// TagRegExp implementation
TagRegExp::TagRegExp(int col_idx, std::string tag_value)
    : TagFilter(ExpressionType::REGEXP, col_idx, std::move(tag_value)) {
    try {
        pattern_ = std::regex(value_);
        is_valid_pattern_ = true;
    } catch (const std::regex_error& e) {
        is_valid_pattern_ = false;
    }
}

bool TagRegExp::satisfyRow(std::vector<std::string*> segments) const {
    if (col_idx_ >= segments.size() || segments[col_idx_] == nullptr ||
        !is_valid_pattern_)
        return false;
    try {
        return std::regex_search(*segments[col_idx_], pattern_);
    } catch (const std::regex_error&) {
        return false;
    }
}

// TagNotRegExp implementation
TagNotRegExp::TagNotRegExp(int col_idx, std::string tag_value)
    : TagFilter(ExpressionType::NOT_REGEXP, col_idx, std::move(tag_value)) {
    try {
        pattern_ = std::regex(value_);
        is_valid_pattern_ = true;
    } catch (const std::regex_error& e) {
        is_valid_pattern_ = false;
    }
}

bool TagNotRegExp::satisfyRow(std::vector<std::string*> segments) const {
    if (col_idx_ >= segments.size() || segments[col_idx_] == nullptr ||
        !is_valid_pattern_)
        return false;
    try {
        return !std::regex_search(*segments[col_idx_], pattern_);
    } catch (const std::regex_error&) {
        return true;
    }
}

TagIsNull::TagIsNull(int col_idx)
    : TagFilter(ExpressionType::IS_NULL, col_idx, "") {}
TagIsNotNull::TagIsNotNull(int col_idx)
    : TagFilter(ExpressionType::IS_NOT_NULL, col_idx, "") {}

// TagBetween implementation
TagBetween::TagBetween(int col_idx, std::string lower_value,
                       std::string upper_value)
    : TagFilter(ExpressionType::BETWEEN, col_idx, std::move(lower_value)) {
    value2_ = std::move(upper_value);
}

// TagNotBetween implementation
TagNotBetween::TagNotBetween(int col_idx, std::string lower_value,
                             std::string upper_value)
    : TagFilter(ExpressionType::NOT_BETWEEN, col_idx, std::move(lower_value)) {
    value2_ = std::move(upper_value);
}

TagAnd::TagAnd(TagFilter* left, TagFilter* right)
    : TagFilter(-1, ""), left_(left), right_(right) {}
bool TagAnd::satisfyRow(std::vector<std::string*> segments) const {
    return left_->satisfyRow(segments) &&
           right_->satisfyRow(std::move(segments));
}
TagOr::TagOr(TagFilter* left, TagFilter* right)
    : TagFilter(-1, ""), left_(left), right_(right) {}
bool TagOr::satisfyRow(std::vector<std::string*> segments) const {
    return left_->satisfyRow(segments) ||
           right_->satisfyRow(std::move(segments));
}
TagNot::TagNot(TagFilter* child) : TagFilter(-1, ""), left_(child) {}
bool TagNot::satisfyRow(std::vector<std::string*> segments) const {
    return !left_->satisfyRow(std::move(segments));
}

}  // namespace storage
