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

#include <algorithm>
#include <utility>

#include "reader/filter/bind_expression.h"

namespace storage {

int TagFilter::bind(const Expression& expr, TableSchema& schema,
                    std::unique_ptr<TagFilter>& out) {
    using Ptr = std::unique_ptr<TagFilter>;
    auto leaf = [&](ExpressionType type, const Expression::Operand& operand,
                    Ptr& result) -> int {
        const int order = schema.find_id_column_order(operand.reference);
        if (order < 0) return common::E_COLUMN_NOT_EXIST;
        const int index = order + 1;
        if (type == ExpressionType::IS_NULL ||
            type == ExpressionType::IS_NOT_NULL) {
            result.reset(new TagFilter(type, index, ""));
            return common::E_OK;
        }
        if (operand.literal.type != common::STRING)
            return common::E_NOT_SUPPORT;
        const auto& value = operand.literal.string_value;
        if ((type == Kind::BETWEEN || type == Kind::NOT_BETWEEN) &&
            operand.upper.type != common::STRING)
            return common::E_NOT_SUPPORT;
        switch (type) {
            case ExpressionType::COMPARISON:
                result.reset(new TagFilter(Kind::COMPARISON, index, value,
                                           operand.comparison));
                break;
            case ExpressionType::BETWEEN:
                result.reset(
                    new TagBetween(index, value, operand.upper.string_value));
                break;
            case ExpressionType::NOT_BETWEEN:
                result.reset(new TagNotBetween(index, value,
                                               operand.upper.string_value));
                break;
            case ExpressionType::REGEXP:
                result.reset(new TagRegExp(index, value));
                break;
            case ExpressionType::NOT_REGEXP:
                result.reset(new TagNotRegExp(index, value));
                break;
            default:
                return common::E_NOT_SUPPORT;
        }
        return common::E_OK;
    };
    return bind_expression(
        expr, out, leaf, [](ExpressionType type, Ptr left, Ptr right) {
            return Ptr(new TagFilter(type, left.release(), right.release()));
        });
}

TagFilter::TagFilter(int col_idx, std::string value)
    : TagFilter(Kind::CUSTOM, col_idx, std::move(value)) {}

TagFilter::TagFilter(Kind kind, int col_idx, std::string value, CompareOp op)
    : BoundPredicate(kind, op), value_(std::move(value)), col_idx_(col_idx) {}

TagFilter::TagFilter(Kind kind, TagFilter* left, TagFilter* right)
    : BoundPredicate(kind, std::unique_ptr<TagFilter>(left),
                     std::unique_ptr<TagFilter>(right)),
      col_idx_(-1) {}

TagFilter::~TagFilter() = default;

bool TagFilter::satisfyRow(int time, std::vector<std::string*> segments) const {
    return satisfyRow(std::move(segments));
}

bool TagFilter::satisfyRow(std::vector<std::string*> segments) const {
    switch (kind_) {
        case Kind::AND:
            return left_tag()->satisfyRow(segments) &&
                   right_tag()->satisfyRow(std::move(segments));
        case Kind::OR:
            return left_tag()->satisfyRow(segments) ||
                   right_tag()->satisfyRow(std::move(segments));
        case Kind::NOT:
            return !left_tag()->satisfyRow(std::move(segments));
        case Kind::IS_NULL:
            return col_idx_ >= segments.size() || !segments[col_idx_];
        case Kind::IS_NOT_NULL:
            return col_idx_ < segments.size() && segments[col_idx_];
        case Kind::COMPARISON:
            return col_idx_ < segments.size() && segments[col_idx_] &&
                   compare_values(*segments[col_idx_], value_, compare_op_);
        case Kind::BETWEEN:
        case Kind::NOT_BETWEEN: {
            if (col_idx_ >= segments.size() || !segments[col_idx_])
                return false;
            const auto& value = *segments[col_idx_];
            const bool between = compare_values(value, value_, CompareOp::GE) &&
                                 compare_values(value, value2_, CompareOp::LE);
            return kind_ == Kind::BETWEEN ? between : !between;
        }
        case Kind::REGEXP:
        case Kind::NOT_REGEXP:
        case Kind::CUSTOM:
        case SERIES_EXPR:
        case GLOBALTIME_EXPR:
        case INVALID_EXPR:
            ASSERT(false);
            return false;
    }
    return false;
}

TagEq::TagEq(int col_idx, std::string value)
    : TagFilter(Kind::COMPARISON, col_idx, std::move(value), CompareOp::EQ) {}

TagNeq::TagNeq(int col_idx, std::string value)
    : TagFilter(Kind::COMPARISON, col_idx, std::move(value), CompareOp::NE) {}

TagLt::TagLt(int col_idx, std::string value)
    : TagFilter(Kind::COMPARISON, col_idx, std::move(value), CompareOp::LT) {}

TagLteq::TagLteq(int col_idx, std::string value)
    : TagFilter(Kind::COMPARISON, col_idx, std::move(value), CompareOp::LE) {}

TagGt::TagGt(int col_idx, std::string value)
    : TagFilter(Kind::COMPARISON, col_idx, std::move(value), CompareOp::GT) {}

TagGteq::TagGteq(int col_idx, std::string value)
    : TagFilter(Kind::COMPARISON, col_idx, std::move(value), CompareOp::GE) {}

// TagRegExp implementation
TagRegExp::TagRegExp(int col_idx, std::string tag_value)
    : TagFilter(Kind::REGEXP, col_idx, std::move(tag_value)) {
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
    : TagFilter(Kind::NOT_REGEXP, col_idx, std::move(tag_value)) {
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

TagIsNull::TagIsNull(int col_idx) : TagFilter(Kind::IS_NULL, col_idx, "") {}
TagIsNotNull::TagIsNotNull(int col_idx)
    : TagFilter(Kind::IS_NOT_NULL, col_idx, "") {}

// TagBetween implementation
TagBetween::TagBetween(int col_idx, std::string lower_value,
                       std::string upper_value)
    : TagFilter(Kind::BETWEEN, col_idx, std::move(lower_value)) {
    value2_ = std::move(upper_value);
}

// TagNotBetween implementation
TagNotBetween::TagNotBetween(int col_idx, std::string lower_value,
                             std::string upper_value)
    : TagFilter(Kind::NOT_BETWEEN, col_idx, std::move(lower_value)) {
    value2_ = std::move(upper_value);
}

TagAnd::TagAnd(TagFilter* left, TagFilter* right)
    : TagFilter(Kind::AND, left, right) {}
TagOr::TagOr(TagFilter* left, TagFilter* right)
    : TagFilter(Kind::OR, left, right) {}
TagNot::TagNot(TagFilter* child) : TagFilter(Kind::NOT, child, nullptr) {}

// TagFilterBuilder implementation
TagFilterBuilder::TagFilterBuilder(TableSchema* schema)
    : table_schema_(schema) {}

Filter* TagFilterBuilder::build(Expression::Ptr expression) {
    // The legacy builder also returns an immediately evaluable Filter.
    // Keep the named operand for readers that bind against a different schema.
    std::unique_ptr<TagFilter> bound;
    if (bind_for_standalone_use_) {
        if (TagFilter::bind(*expression, *table_schema_, bound) != common::E_OK)
            return nullptr;
    } else {
        if (table_schema_->find_id_column_order(
                expression->operand()->reference) < 0)
            return nullptr;
        bound.reset(new TagFilter(-1, ""));
    }
    bound->source_ = std::move(expression);
    return bound.release();
}

Filter* TagFilterBuilder::eq(const std::string& columnName,
                             const std::string& value) {
    return build(Expression::compare(columnName, Expression::CompareOp::EQ,
                                     Expression::Literal::string(value)));
}

Filter* TagFilterBuilder::neq(const std::string& columnName,
                              const std::string& value) {
    return build(Expression::compare(columnName, Expression::CompareOp::NE,
                                     Expression::Literal::string(value)));
}

Filter* TagFilterBuilder::lt(const std::string& columnName,
                             const std::string& value) {
    return build(Expression::compare(columnName, Expression::CompareOp::LT,
                                     Expression::Literal::string(value)));
}

Filter* TagFilterBuilder::lteq(const std::string& columnName,
                               const std::string& value) {
    return build(Expression::compare(columnName, Expression::CompareOp::LE,
                                     Expression::Literal::string(value)));
}

Filter* TagFilterBuilder::gt(const std::string& columnName,
                             const std::string& value) {
    return build(Expression::compare(columnName, Expression::CompareOp::GT,
                                     Expression::Literal::string(value)));
}

Filter* TagFilterBuilder::gteq(const std::string& columnName,
                               const std::string& value) {
    return build(Expression::compare(columnName, Expression::CompareOp::GE,
                                     Expression::Literal::string(value)));
}

Filter* TagFilterBuilder::reg_exp(const std::string& columnName,
                                  const std::string& value) {
    return build(Expression::regexp(columnName, value, false));
}

Filter* TagFilterBuilder::not_reg_exp(const std::string& columnName,
                                      const std::string& value) {
    return build(Expression::regexp(columnName, value, true));
}

Filter* TagFilterBuilder::is_null(const std::string& columnName) {
    return build(Expression::is_null(columnName));
}

Filter* TagFilterBuilder::is_not_null(const std::string& columnName) {
    return build(Expression::is_not_null(columnName));
}

Filter* TagFilterBuilder::between_and(const std::string& columnName,
                                      const std::string& lower,
                                      const std::string& upper) {
    return build(
        Expression::between(columnName, Expression::Literal::string(lower),
                            Expression::Literal::string(upper), false));
}

Filter* TagFilterBuilder::not_between_and(const std::string& columnName,
                                          const std::string& lower,
                                          const std::string& upper) {
    return build(Expression::between(columnName,
                                     Expression::Literal::string(lower),
                                     Expression::Literal::string(upper), true));
}

Filter* TagFilterBuilder::and_filter(Filter* left, Filter* right) {
    auto* lhs = dynamic_cast<TagFilter*>(left);
    auto* rhs = dynamic_cast<TagFilter*>(right);
    if (!lhs || !rhs || lhs == rhs) return nullptr;
    return new TagAnd(lhs, rhs);
}

Filter* TagFilterBuilder::or_filter(Filter* left, Filter* right) {
    auto* lhs = dynamic_cast<TagFilter*>(left);
    auto* rhs = dynamic_cast<TagFilter*>(right);
    if (!lhs || !rhs || lhs == rhs) return nullptr;
    return new TagOr(lhs, rhs);
}

Filter* TagFilterBuilder::not_filter(Filter* filter) {
    auto* child = dynamic_cast<TagFilter*>(filter);
    return child ? new TagNot(child) : nullptr;
}

namespace {
class BorrowedTagChild : public TagFilter {
   public:
    explicit BorrowedTagChild(const TagFilter* child)
        : TagFilter(-1, ""), child_(child) {}
    bool satisfyRow(std::vector<std::string*> segments) const override {
        return child_->satisfyRow(std::move(segments));
    }

   private:
    const TagFilter* child_;
};
}  // namespace

int TagFilter::bind_for_query(const Filter* filter, TableSchema& schema,
                              std::unique_ptr<TagFilter>& bound) {
    const auto* tag = dynamic_cast<const TagFilter*>(filter);
    if (!tag) return common::E_OK;
    if (tag->source_) return bind(*tag->source_, schema, bound);
    // Only rebuild built-in logical nodes. Custom and explicitly indexed
    // leaves retain their original segment overload and borrowing contract.
    if (typeid(*tag) != typeid(TagAnd) && typeid(*tag) != typeid(TagOr) &&
        typeid(*tag) != typeid(TagNot))
        return common::E_OK;
    std::unique_ptr<TagFilter> left, right;
    int ret = bind_for_query(tag->left_tag(), schema, left);
    if (ret != common::E_OK) return ret;
    ret = bind_for_query(tag->right_tag(), schema, right);
    if (ret != common::E_OK || (!left && !right)) return ret;
    if (!left) left.reset(new BorrowedTagChild(tag->left_tag()));
    if (!right && tag->right_tag())
        right.reset(new BorrowedTagChild(tag->right_tag()));
    bound.reset(new TagFilter(tag->kind(), left.release(), right.release()));
    return common::E_OK;
}

}  // namespace storage