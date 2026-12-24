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
Expression::Ptr Expression::regexp(
    std::string reference,
    // NOLINTNEXTLINE(performance-unnecessary-value-param)  // public ABI
    std::string pattern, bool negated) {
    try {
        auto compiled = std::make_shared<const std::regex>(pattern);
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

namespace {

template <typename T>
std::unique_ptr<T> take(T*& pointer) {
    std::unique_ptr<T> owner(pointer);
    pointer = nullptr;
    return owner;
}

bool push_time_and(Expression& node, const Filter& time_filter) {
    if (node.type_ != SERIES_EXPR) {
        ASSERT((node.type_ == AND_EXPR || node.type_ == OR_EXPR) &&
               node.left_ && node.right_);
        return push_time_and(*node.left_, time_filter) &&
               push_time_and(*node.right_, time_filter);
    }
    auto copy = time_filter.clone();
    if (!copy) {
        return false;
    }
    if (node.filter_) {
        node.filter_ = new AndFilter(take(node.filter_), std::move(copy));
    } else {
        node.filter_ = copy.release();
    }
    return true;
}

// A global OR can be folded into a matching disjunct, but never into just
// one side of a conjunction. Keep predicates on unselected paths intact.
Expression* find_disjunct(Expression& node, const Path& path) {
    if (node.type_ == SERIES_EXPR && node.series_path_ == path) {
        return &node;
    }
    if (node.type_ != OR_EXPR) {
        return nullptr;
    }
    ASSERT(node.left_ && node.right_);
    // An unfiltered disjunct covers the whole path, even if a filtered
    // occurrence came first. In that case no time filter copy is needed.
    auto* left = find_disjunct(*node.left_, path);
    if (left && !left->filter_) {
        return left;
    }
    auto* right = find_disjunct(*node.right_, path);
    return !left || (right && !right->filter_) ? right : left;
}

Expression::Ptr push_time_or(Expression::Ptr series, const Filter& time_filter,
                             const std::vector<Path>& paths) {
    if (paths.empty()) {
        return nullptr;
    }
    Expression::Ptr extra;
    for (const auto& path : paths) {
        auto* leaf = find_disjunct(*series, path);
        if (leaf && !leaf->filter_) {
            // An unfiltered leaf already matches every timestamp on this path.
            continue;
        }
        auto copy = time_filter.clone();
        if (!copy) {
            return nullptr;
        }
        if (leaf) {
            leaf->filter_ = new OrFilter(take(leaf->filter_), std::move(copy));
        } else {
            Expression::Ptr added(new Expression(SERIES_EXPR, path, nullptr));
            added->filter_ = copy.release();
            extra = extra ? Expression::or_filter(std::move(extra),
                                                  std::move(added))
                          : std::move(added);
        }
    }
    if (extra) {
        return Expression::or_filter(std::move(series), std::move(extra));
    }
    return series;
}

struct Disjunction {
    Expression::Ptr global;
    Expression::Ptr series;
};

// Delay pushdown until all alternatives in this OR have been seen. An
// unfiltered path can make a copy unnecessary even in a sibling subtree.
bool collect_disjuncts(Expression::Ptr node, const std::vector<Path>& paths,
                       Disjunction& out) {
    if (!node) {
        return false;
    }
    if (node->type_ != OR_EXPR) {
        // An AND subtree has its own scope for time predicates.
        auto term = QueryExpression::optimize(std::move(node), paths);
        if (!term) {
            return false;
        }
        if (term->type_ == GLOBALTIME_EXPR) {
            if (!term->filter_) {
                return false;
            }
            out.global = std::move(term);
        } else {
            out.series = std::move(term);
        }
        return true;
    }

    Disjunction left, right;
    if (!collect_disjuncts(take(node->left_), paths, left) ||
        !collect_disjuncts(take(node->right_), paths, right)) {
        return false;
    }
    if (left.global && right.global) {
        left.global->filter_ = new OrFilter(take(left.global->filter_),
                                            take(right.global->filter_));
    }
    out.global = left.global ? std::move(left.global) : std::move(right.global);
    if (left.series && right.series) {
        node->left_ = left.series.release();
        node->right_ = right.series.release();
        out.series = std::move(node);
    } else {
        out.series =
            left.series ? std::move(left.series) : std::move(right.series);
    }
    return true;
}

}  // namespace

Expression::Ptr QueryExpression::optimize(Expression::Ptr node,
                                          const std::vector<Path>& paths) {
    if (!node || node->type_ == GLOBALTIME_EXPR || node->type_ == SERIES_EXPR) {
        return node;
    }
    if (node->type_ == OR_EXPR) {
        Disjunction terms;
        if (!collect_disjuncts(std::move(node), paths, terms)) {
            return nullptr;
        }
        if (!terms.global) {
            return std::move(terms.series);
        }
        if (!terms.series) {
            return std::move(terms.global);
        }
        return push_time_or(std::move(terms.series), *terms.global->filter_,
                            paths);
    }
    if (node->type_ != AND_EXPR) {
        return nullptr;
    }

    auto left = optimize(take(node->left_), paths);
    auto right = optimize(take(node->right_), paths);
    if (!left || !right) {
        return nullptr;
    }
    const bool left_global = left->type_ == GLOBALTIME_EXPR;
    const bool right_global = right->type_ == GLOBALTIME_EXPR;
    if (!left_global && !right_global) {
        node->left_ = left.release();
        node->right_ = right.release();
        return node;
    }
    if ((left_global && !left->filter_) || (right_global && !right->filter_)) {
        return nullptr;
    }
    if (left_global && right_global) {
        node->filter_ =
            new AndFilter(take(left->filter_), take(right->filter_));
        node->type_ = GLOBALTIME_EXPR;
        return node;
    }

    if (right_global) {
        std::swap(left, right);
    }
    if (!push_time_and(*right, *left->filter_)) {
        return nullptr;
    }
    return right;
}

bool QueryExpression::optimize() {
    if (!has_filter_) {
        return true;
    }
    expression_ = optimize(take(expression_), selected_series_).release();
    // A failed optimization consumes the root, but the query still requires
    // a predicate. A retry must fail until set_expression supplies one.
    return expression_ != nullptr;
}

void QueryExpression::destory() {
    delete expression_;
    expression_ = nullptr;
    has_filter_ = false;
}

}  // namespace storage
