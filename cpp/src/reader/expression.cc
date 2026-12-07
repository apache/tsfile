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

#include "expression.h"

#include <set>

#include "reader/filter/and_filter.h"
#include "reader/filter/or_filter.h"

namespace storage {
namespace {

// std::regex runs on bytes. Keep the wildcard a single non-capturing atom
// so quantifiers and captures count UTF-8 code points. Exclude CR, LF, NEL,
// LINE SEPARATOR and PARAGRAPH SEPARATOR.
const char UTF8_REGEXP_DOT[] =
    R"((?:[^\x80-\xff\r\n]|(?!\xc2\x85)[\xc2-\xdf][\x80-\xbf]|)"
    R"((?!\xe2\x80[\xa8\xa9])[\xe0-\xef][\x80-\xbf]{2}|)"
    R"([\xf0-\xf4][\x80-\xbf]{3}))";

std::string expand_regexp_dots(const std::string& pattern) {
    if (pattern.find('.') == std::string::npos) return pattern;
    std::string result;
    bool in_class = false;
    for (size_t i = 0; i < pattern.size(); ++i) {
        const char ch = pattern[i];
        if (ch == '.' && !in_class) {
            result += UTF8_REGEXP_DOT;
            continue;
        }
        result += ch;
        if (ch == '\\' && i + 1 < pattern.size()) {
            result += pattern[++i];
        } else if (ch == '[' && !in_class) {
            in_class = true;
        } else if (ch == '[' && i + 1 < pattern.size() &&
                   (pattern[i + 1] == ':' || pattern[i + 1] == '.' ||
                    pattern[i + 1] == '=')) {
            // A POSIX bracket element such as [:digit:] has its own closing ].
            const std::string end = std::string(1, pattern[i + 1]) + ']';
            const size_t pos = pattern.find(end, i + 2);
            if (pos == std::string::npos) return pattern;
            result.append(pattern, i + 1, pos + 1 - i);
            i = pos + 1;
        } else if (ch == ']') {
            in_class = false;
        }
    }
    return result;
}

}  // namespace

Expression::Literal Expression::Literal::boolean(bool value) {
    Literal literal;
    literal.type = common::BOOLEAN;
    literal.bool_value = value;
    return literal;
}

Expression::Literal Expression::Literal::int32(int32_t value) {
    Literal literal;
    literal.type = common::INT32;
    literal.int32_value = value;
    return literal;
}

Expression::Literal Expression::Literal::int64(int64_t value) {
    Literal literal;
    literal.type = common::INT64;
    literal.int64_value = value;
    return literal;
}

Expression::Literal Expression::Literal::float32(float value) {
    Literal literal;
    literal.type = common::FLOAT;
    literal.float_value = value;
    return literal;
}

Expression::Literal Expression::Literal::float64(double value) {
    Literal literal;
    literal.type = common::DOUBLE;
    literal.double_value = value;
    return literal;
}

Expression::Literal Expression::Literal::string(std::string value) {
    Literal literal;
    literal.type = common::STRING;
    literal.string_value = std::move(value);
    return literal;
}

namespace {
Expression::Ptr named(ExpressionType type, std::string reference,
                      Expression::CompareOp op = Expression::CompareOp::EQ,
                      Expression::Literal value = {},
                      Expression::Literal upper = {}) {
    Expression::Ptr node(new Expression(type));
    node->operand_.reset(new Expression::Operand(
        std::move(reference), op, std::move(value), std::move(upper)));
    return node;
}
Expression::Ptr logical(ExpressionType type, Expression::Ptr left,
                        Expression::Ptr right) {
    Expression::Ptr node(new Expression(type));
    node->left_ = left.release();
    node->right_ = right.release();
    return node;
}
}  // namespace

Expression::Ptr Expression::compare(std::string reference, CompareOp op,
                                    Literal literal) {
    return named(ExpressionType::COMPARISON, std::move(reference), op,
                 std::move(literal));
}
Expression::Ptr Expression::is_null(std::string reference) {
    return named(ExpressionType::IS_NULL, std::move(reference));
}
Expression::Ptr Expression::is_not_null(std::string reference) {
    return named(ExpressionType::IS_NOT_NULL, std::move(reference));
}
Expression::Ptr Expression::and_filter(Ptr left, Ptr right) {
    return logical(AND_EXPR, std::move(left), std::move(right));
}
Expression::Ptr Expression::or_filter(Ptr left, Ptr right) {
    return logical(OR_EXPR, std::move(left), std::move(right));
}
Expression::Ptr Expression::not_filter(Ptr child) {
    return logical(ExpressionType::NOT, std::move(child), nullptr);
}
Expression::Ptr Expression::between(std::string reference, Literal lower,
                                    Literal upper, bool negated) {
    return named(
        negated ? ExpressionType::NOT_BETWEEN : ExpressionType::BETWEEN,
        std::move(reference), CompareOp::EQ, std::move(lower),
        std::move(upper));
}
Expression::Ptr Expression::regexp(std::string reference, std::string pattern,
                                   bool negated) {
    try {
        auto compiled =
            std::make_shared<const std::regex>(expand_regexp_dots(pattern));
        auto expr = named(negated ? NOT_REGEXP : REGEXP, std::move(reference));
        expr->operand_->pattern = std::move(compiled);
        return expr;
    } catch (const std::regex_error&) {
        // A null expression pointer would request an unfiltered query.
        return Ptr(new Expression(INVALID_EXPR));
    }
}

std::vector<std::string> Expression::referenced_columns() const {
    std::vector<std::string> columns;
    std::set<std::string> seen;
    std::vector<const Expression*> pending{this};
    while (!pending.empty()) {
        const auto* node = pending.back();
        pending.pop_back();
        if (node->operand_ && seen.insert(node->operand_->reference).second)
            columns.push_back(node->operand_->reference);
        if (node->right_) pending.push_back(node->right_);
        if (node->left_) pending.push_back(node->left_);
    }
    return columns;
}

void QueryExpression::add_time_filter_to_series_filter(
    Filter* time_filter, Expression* single_series_expr) {
    Filter* filter = new AndFilter(single_series_expr->filter_, time_filter);
    single_series_expr->filter_ = filter;
    my_filters_.push_back(filter);
}

void QueryExpression::add_time_filter_to_query_filter(Filter* time_filter,
                                                      Expression* expression) {
    if (expression->type_ == SERIES_EXPR) {
        add_time_filter_to_series_filter(time_filter, expression);
    } else if ((expression->type_ == AND_EXPR) ||
               (expression->type_ == OR_EXPR)) {
        add_time_filter_to_query_filter(time_filter, expression->left_);
        add_time_filter_to_query_filter(time_filter, expression->right_);
    } else {
        std::cout << "Expression should contains only SingleSeriesExpression "
                     "but other type is found"
                  << std::endl;
    }
}

Expression* QueryExpression::combine_two_global_time_filter(
    Expression* left, Expression* right, ExpressionType type) {
    if (type == AND_EXPR) {
        Filter* filter = new AndFilter(left->filter_, right->filter_);
        Expression* expr = new Expression(GLOBALTIME_EXPR, filter);
        my_filters_.push_back(filter);
        my_exprs_.push_back(expr);
        return expr;
    } else if (type == OR_EXPR) {
        Filter* filter = new OrFilter(left->filter_, right->filter_);
        Expression* expr = new Expression(GLOBALTIME_EXPR, filter);
        my_filters_.push_back(filter);
        my_exprs_.push_back(expr);
        return expr;
    }
    std::cout << "unrecognized QueryFilterOperatorType :" << type << std::endl;
    return nullptr;
}

bool QueryExpression::update_filter_with_or(Expression* expression,
                                            Filter* filter, Path& path) {
    if (expression->type_ == SERIES_EXPR && expression->series_path_ == path) {
        Filter* node_filter = expression->filter_;
        node_filter = new OrFilter(node_filter, filter);
        my_filters_.push_back(node_filter);
        expression->filter_ = node_filter;
        return true;
    } else if (expression->type_ == OR_EXPR) {
        Expression* left = expression->left_;
        Expression* right = expression->right_;
        return update_filter_with_or(left, filter, path) ||
               update_filter_with_or(right, filter, path);
    } else {
        return false;
    }
}

Expression* QueryExpression::merge_second_tree_to_first_tree(
    Expression* left_expression, Expression* right_expression) {
    if (right_expression->type_ == SERIES_EXPR) {
        Expression* leaf = right_expression;
        update_filter_with_or(left_expression, leaf->filter_,
                              leaf->series_path_);
        return left_expression;
    } else if (right_expression->type_ == OR_EXPR) {
        Expression* left_child = right_expression->left_;
        Expression* right_child = right_expression->right_;
        left_expression =
            merge_second_tree_to_first_tree(left_expression, left_child);
        left_expression =
            merge_second_tree_to_first_tree(left_expression, right_child);
        return left_expression;
    } else {
        Expression* expr =
            new Expression(OR_EXPR, left_expression, right_expression);
        my_exprs_.push_back(expr);
        return expr;
    }
}

Expression* QueryExpression::push_global_time_filter_to_all_series(
    Expression* time_filter, std::vector<Path>& selected_series) {
    if (selected_series.empty()) {
        std::cout << "size of selectSeries could not be 0" << std::endl;
        return nullptr;
    }

    Expression* expression = new Expression(SERIES_EXPR, selected_series.at(0),
                                            time_filter->filter_);
    my_exprs_.push_back(expression);
    for (uint32_t i = 1; i < selected_series.size(); i++) {
        Expression* r = new Expression(SERIES_EXPR, selected_series.at(i),
                                       time_filter->filter_);
        expression = new Expression(OR_EXPR, expression, r);
        my_exprs_.push_back(r);
        my_exprs_.push_back(expression);
    }
    return expression;
}

Expression* QueryExpression::handle_one_global_time_filter(
    Expression* left, Expression* expression,
    std::vector<Path>& selected_series, ExpressionType type) {
    Expression* expr = optimize(expression, selected_series);
    if (expr == nullptr) {
        return nullptr;
    }

    if (expr->type_ == GLOBALTIME_EXPR) {
        return combine_two_global_time_filter(left, expr, type);
    }

    if (type == AND_EXPR) {
        add_time_filter_to_query_filter(left->filter_, expr);
        return expr;
    } else if (type == OR_EXPR) {
        Expression* after_transform =
            push_global_time_filter_to_all_series(left, selected_series);
        if (after_transform == nullptr) {
            return nullptr;
        }
        return merge_second_tree_to_first_tree(after_transform, expr);
    }
    std::cout << "unknown relation in Expression:" << type << std::endl;
    return nullptr;
}

Expression* QueryExpression::optimize(Expression* expression,
                                      std::vector<Path>& series_paths) {
    ExpressionType type = expression->type_;
    if (type == GLOBALTIME_EXPR || type == SERIES_EXPR) {
        return expression;
    } else if (type == AND_EXPR || type == OR_EXPR) {
        Expression* left = expression->left_;
        Expression* right = expression->right_;
        if (left->type_ == GLOBALTIME_EXPR && right->type_ == GLOBALTIME_EXPR) {
            return combine_two_global_time_filter(left, right, type);
        } else if (left->type_ == GLOBALTIME_EXPR &&
                   right->type_ != GLOBALTIME_EXPR) {
            return handle_one_global_time_filter(left, right, series_paths,
                                                 type);
        } else if (left->type_ != GLOBALTIME_EXPR &&
                   right->type_ == GLOBALTIME_EXPR) {
            return handle_one_global_time_filter(right, left, series_paths,
                                                 type);
        } else if (left->type_ != GLOBALTIME_EXPR &&
                   right->type_ != GLOBALTIME_EXPR) {
            Expression* regular_left = optimize(left, series_paths);
            Expression* regular_right = optimize(right, series_paths);
            if (regular_left == nullptr || regular_right == nullptr) {
                return nullptr;
            }
            // Reuse the node being optimized instead of allocating a second
            // node wrapping the same children: the result becomes
            // QueryExpression::expression_ and must be owned exactly once.
            expression->left_ = regular_left;
            expression->right_ = regular_right;

            if (regular_left->type_ == GLOBALTIME_EXPR ||
                regular_right->type_ == GLOBALTIME_EXPR) {
                return optimize(expression, series_paths);
            } else {
                return expression;
            }
        }
    } else {
        std::cout << "unknown Expression type:" << type << std::endl;
    }
    return nullptr;
}

void QueryExpression::destory() {
    for (size_t i = 0; i < my_exprs_.size(); i++) {
        delete my_exprs_[i];
        my_exprs_[i] = nullptr;
    }
    my_exprs_.clear();
    for (size_t i = 0; i < my_filters_.size(); i++) {
        delete my_filters_[i];
        my_filters_[i] = nullptr;
    }
    if (expression_ != nullptr) {
        delete expression_;
        expression_ = nullptr;
    }
    my_filters_.clear();
}

}  // namespace storage
