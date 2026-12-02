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

namespace storage {

TagFilter::TagFilter(int col_idx, std::string value)
    : TagFilter(Kind::CUSTOM, col_idx, std::move(value)) {}

TagFilter::TagFilter(Kind kind, int col_idx, std::string value, CompareOp op)
    : TablePredicate(kind, op), value_(std::move(value)), col_idx_(col_idx) {}

TagFilter::TagFilter(Kind kind, TagFilter* left, TagFilter* right)
    : TablePredicate(kind, std::unique_ptr<TagFilter>(left),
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

Filter* TagFilterBuilder::eq(const std::string& columnName,
                             const std::string& value) {
    auto idx = get_tag_column_index(columnName);
    if (idx < 0) return nullptr;
    return new TagEq(idx, value);
}

Filter* TagFilterBuilder::neq(const std::string& columnName,
                              const std::string& value) {
    auto idx = get_tag_column_index(columnName);
    if (idx < 0) return nullptr;
    return new TagNeq(idx, value);
}

Filter* TagFilterBuilder::lt(const std::string& columnName,
                             const std::string& value) {
    auto idx = get_tag_column_index(columnName);
    if (idx < 0) return nullptr;
    return new TagLt(idx, value);
}

Filter* TagFilterBuilder::lteq(const std::string& columnName,
                               const std::string& value) {
    auto idx = get_tag_column_index(columnName);
    if (idx < 0) return nullptr;
    return new TagLteq(idx, value);
}

Filter* TagFilterBuilder::gt(const std::string& columnName,
                             const std::string& value) {
    auto idx = get_tag_column_index(columnName);
    if (idx < 0) return nullptr;
    return new TagGt(idx, value);
}

Filter* TagFilterBuilder::gteq(const std::string& columnName,
                               const std::string& value) {
    auto idx = get_tag_column_index(columnName);
    if (idx < 0) return nullptr;
    return new TagGteq(idx, value);
}

Filter* TagFilterBuilder::reg_exp(const std::string& columnName,
                                  const std::string& value) {
    auto idx = get_tag_column_index(columnName);
    if (idx < 0) return nullptr;
    return new TagRegExp(idx, value);
}

Filter* TagFilterBuilder::not_reg_exp(const std::string& columnName,
                                      const std::string& value) {
    auto idx = get_tag_column_index(columnName);
    if (idx < 0) return nullptr;
    return new TagNotRegExp(idx, value);
}

Filter* TagFilterBuilder::is_null(const std::string& columnName) {
    auto idx = get_tag_column_index(columnName);
    if (idx < 0) return nullptr;
    return new TagIsNull(idx);
}

Filter* TagFilterBuilder::is_not_null(const std::string& columnName) {
    auto idx = get_tag_column_index(columnName);
    if (idx < 0) return nullptr;
    return new TagIsNotNull(idx);
}

Filter* TagFilterBuilder::between_and(const std::string& columnName,
                                      const std::string& lower,
                                      const std::string& upper) {
    auto idx = get_tag_column_index(columnName);
    if (idx < 0) return nullptr;
    return new TagBetween(idx, lower, upper);
}

Filter* TagFilterBuilder::not_between_and(const std::string& columnName,
                                          const std::string& lower,
                                          const std::string& upper) {
    auto idx = get_tag_column_index(columnName);
    if (idx < 0) return nullptr;
    return new TagNotBetween(idx, lower, upper);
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

int TagFilterBuilder::get_tag_column_index(const std::string& columnName) {
    int idColumnOrder = table_schema_->find_id_column_order(columnName);
    if (idColumnOrder == -1) {
        return -1;
    }
    return idColumnOrder + 1;
}

}  // namespace storage