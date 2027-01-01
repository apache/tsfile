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

#include "reader/filter/field_filter.h"

#include <cmath>
#include <cstring>
#include <regex>
#include <utility>

#include "common/arrow_batch.h"
#include "common/statistic.h"
#ifdef ENABLE_TEST
#include "utils/injection.h"
#endif

namespace storage {
namespace {

using Op = Expression::CompareOp;
using Literal = Expression::Literal;
using ColumnView = FieldFilter::ColumnView;

Op negate_comparison(Op op) {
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

// NOT is applied only to non-null comparisons. A range uses both bounds
// directly, including for NaN values and reversed endpoints.
template <typename Compare>
bool matches_comparison(const Expression& leaf, bool negated, Compare compare) {
    const auto& operand = *leaf.operand_;
    if (leaf.type_ == COMPARISON)
        return compare(operand.comparison, operand.literal, negated);
    const bool outside = leaf.type_ == NOT_BETWEEN;
    const bool lower =
        compare(outside ? Op::LT : Op::GE, operand.literal, negated);
    const auto upper_op = outside ? Op::GT : Op::LE;
    if (outside != negated)
        return lower || compare(upper_op, operand.upper, negated);
    return lower && compare(upper_op, operand.upper, negated);
}

template <typename T>
bool range_matches(T min, T max, T literal, Op op, bool all, bool no_nulls) {
    switch (op) {
        case Op::EQ:
            return all ? min == literal && max == literal
                       : min <= literal && literal <= max;
        case Op::NE:
            return all ? literal < min || literal > max
                       : !(min == literal && max == literal && no_nulls);
        case Op::LT:
            return (all ? max : min) < literal;
        case Op::LE:
            return (all ? max : min) <= literal;
        case Op::GT:
            return (all ? min : max) > literal;
        case Op::GE:
            return (all ? min : max) >= literal;
    }
    return !all;
}

template <typename S, typename T>
bool statistics_comparison(const S& stat, const Expression& leaf, bool negated,
                           bool all, bool no_nulls, common::TSDataType type,
                           T Literal::*member) {
    return matches_comparison(
        leaf, negated, [&](Op op, const Literal& literal, bool invert) {
            if (literal.type != type) return !all;
            const T value = literal.*member;
            if (invert && op != Op::EQ && op != Op::NE &&
                std::isnan(static_cast<double>(value)))
                return !all;
            return range_matches(stat.min_value_, stat.max_value_, value,
                                 invert ? negate_comparison(op) : op, all,
                                 no_nulls);
        });
}

// Min/max describe values before encoding. Only use them for floating-point
// comparisons when the physical encoding preserves the decoded values.
bool has_exact_float_bounds(common::TSEncoding encoding) {
    if (common::is_numeric_block_encoding(encoding)) return true;
    switch (encoding) {
        case common::PLAIN:
        case common::GORILLA:
        case common::GORILLA_V1:
        case common::CHIMP:
        case common::SPRINTZ:
        case common::RLBE:
        case common::ALP:
            return true;
        default:
            return false;
    }
}

bool statistics_match(const Expression& expr,
                      const FieldFilter::Statistics& statistics, int64_t rows,
                      bool all, bool negated) {
    if (expr.type_ == NOT)
        return statistics_match(*expr.left_, statistics, rows, all, !negated);
    if (expr.type_ == AND_EXPR || expr.type_ == OR_EXPR) {
        const bool lhs =
            statistics_match(*expr.left_, statistics, rows, all, negated);
        if ((expr.type_ == AND_EXPR) != negated)
            return lhs && statistics_match(*expr.right_, statistics, rows, all,
                                           negated);
        return lhs ||
               statistics_match(*expr.right_, statistics, rows, all, negated);
    }
    const auto it = statistics.find(expr.operand_->reference);
    if (it == statistics.end() || !it->second.statistic) return !all;
    const auto* stat = it->second.statistic;
    const bool no_nulls = stat->count_ == rows;
    if (expr.type_ == IS_NULL || expr.type_ == IS_NOT_NULL) {
        const bool selects_null = (expr.type_ == IS_NULL) != negated;
        if (all) return selects_null ? stat->count_ == 0 : no_nulls;
        return selects_null ? rows <= 0 || stat->count_ < rows
                            : stat->count_ > 0;
    }
    if (stat->count_ == 0 || (all && !no_nulls)) return false;
    if (expr.type_ == REGEXP || expr.type_ == NOT_REGEXP) return !all;
    if (auto* typed = dynamic_cast<const Int32Statistic*>(stat))
        return statistics_comparison(*typed, expr, negated, all, no_nulls,
                                     common::INT32, &Literal::int32_value);
    if (auto* typed = dynamic_cast<const Int64Statistic*>(stat))
        return statistics_comparison(*typed, expr, negated, all, no_nulls,
                                     common::INT64, &Literal::int64_value);
    if (auto* typed = dynamic_cast<const FloatStatistic*>(stat)) {
        if (!has_exact_float_bounds(it->second.encoding) ||
            has_nan_statistics(*typed))
            return !all;
        return statistics_comparison(*typed, expr, negated, all, no_nulls,
                                     common::FLOAT, &Literal::float_value);
    }
    if (auto* typed = dynamic_cast<const DoubleStatistic*>(stat)) {
        if (!has_exact_float_bounds(it->second.encoding) ||
            has_nan_statistics(*typed))
            return !all;
        return statistics_comparison(*typed, expr, negated, all, no_nulls,
                                     common::DOUBLE, &Literal::double_value);
    }
    return !all;
}

// Carry NOT down to the comparison. Complementing a completed one-bit mask
// would also select NULL rows; only non-null comparisons may be inverted.
template <typename EvaluateLeaf>
int evaluate_tree(const Expression& expr, uint32_t row_count,
                  SelectionMask& mask, EvaluateLeaf evaluate_leaf) {
    struct Frame {
        const Expression* node;
        bool negated;
        bool combine;
    };
    std::vector<Frame> pending{{&expr, false, false}};
    std::vector<SelectionMask> results;
    while (!pending.empty()) {
        const Frame frame = pending.back();
        pending.pop_back();
        const auto* node = frame.node;
        if (!node) return common::E_INVALID_ARG;
        if (frame.combine) {
            SelectionMask rhs = std::move(results.back());
            results.pop_back();
            if ((node->type_ == AND_EXPR) != frame.negated) {
                results.back().and_with(rhs);
            } else {
                results.back().or_with(rhs);
            }
        } else if (node->type_ == NOT) {
            pending.push_back({node->left_, !frame.negated, false});
        } else if (node->type_ == AND_EXPR || node->type_ == OR_EXPR) {
            if (!node->left_ || !node->right_) return common::E_INVALID_ARG;
            pending.push_back({node, frame.negated, true});
            pending.push_back({node->right_, frame.negated, false});
            pending.push_back({node->left_, frame.negated, false});
        } else {
            results.emplace_back(row_count);
            const int ret = evaluate_leaf(*node, frame.negated, results.back());
            if (ret != common::E_OK) return ret;
        }
    }
    mask = std::move(results.back());
    return common::E_OK;
}

template <typename T>
bool matches_value(const Expression& expr, bool negated, const T& value,
                   T Literal::*member) {
    return matches_comparison(
        expr, negated, [&](Op op, const Literal& literal, bool invert) {
            return Expression::compare_values(value, literal.*member, op) !=
                   invert;
        });
}

template <typename T>
bool matches_fixed_value(const Expression& expr, bool negated, const char* data,
                         T Literal::*member) {
    T value;
    std::memcpy(&value, data, sizeof(value));
    return matches_value(expr, negated, value, member);
}

int evaluate_value(const Expression& expr, common::TSDataType type,
                   const char* data, uint32_t len, bool is_null, bool negated,
                   bool& satisfied) {
    if (expr.type_ == IS_NULL || expr.type_ == IS_NOT_NULL) {
        satisfied = (expr.type_ == IS_NULL) == (is_null != negated);
        return common::E_OK;
    }
    satisfied = false;
    if (is_null) return common::E_OK;
    if (expr.type_ == REGEXP || expr.type_ == NOT_REGEXP) {
        if (!common::is_string_type(type)) return common::E_NOT_SUPPORT;
        const char* begin = data != nullptr ? data : "";
        const char* end = begin + (data != nullptr ? len : 0);
        const bool expect_match = (expr.type_ == REGEXP) != negated;
        try {
#ifdef ENABLE_TEST
            using common::g_all_inject_points;
            using common::InjectPoint;
            DBUG_EXECUTE_IF("field_filter_regex_error",
                            throw std::regex_error(
                                std::regex_constants::error_complexity););
#endif
            satisfied =
                std::regex_search(begin, end, *expr.operand_->pattern) ==
                expect_match;
        } catch (const std::regex_error&) {
            return common::E_INVALID_ARG;
        }
        return common::E_OK;
    }
    const auto literal_type = expr.operand_->literal.type;
    if (type == common::BOOLEAN && literal_type == common::BOOLEAN)
        satisfied =
            matches_fixed_value(expr, negated, data, &Literal::bool_value);
    else if ((type == common::INT32 || type == common::DATE) &&
             literal_type == common::INT32)
        satisfied =
            matches_fixed_value(expr, negated, data, &Literal::int32_value);
    else if ((type == common::INT64 || type == common::TIMESTAMP) &&
             literal_type == common::INT64)
        satisfied =
            matches_fixed_value(expr, negated, data, &Literal::int64_value);
    else if (type == common::FLOAT && literal_type == common::FLOAT)
        satisfied =
            matches_fixed_value(expr, negated, data, &Literal::float_value);
    else if (type == common::DOUBLE && literal_type == common::DOUBLE)
        satisfied =
            matches_fixed_value(expr, negated, data, &Literal::double_value);
    else if (common::is_string_type(type) &&
             common::is_string_type(literal_type))
        satisfied =
            matches_value(expr, negated, std::string(data ? data : "", len),
                          &Literal::string_value);
    else
        return common::E_NOT_SUPPORT;
    return common::E_OK;
}

int evaluate_leaf(const Expression& expr, const ColumnView& column,
                  uint32_t row_count, bool negated, SelectionMask& mask) {
    if (column.type == common::INVALID_DATATYPE) return common::E_INVALID_ARG;
    if (column.arrow_column != nullptr &&
        static_cast<uint64_t>(column.row_offset) + row_count >
            column.arrow_column->capacity())
        return common::E_INVALID_ARG;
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
        char arrow_scratch[8];
        if (column.arrow_column != nullptr) {
            data = column.arrow_column->native_value(source_row, arrow_scratch,
                                                     len);
            is_null = data == nullptr;
        } else if (!is_null) {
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

        bool satisfied;
        const int ret = evaluate_value(expr, column.type, data, len, is_null,
                                       negated, satisfied);
        if (ret != common::E_OK) return ret;
        if (satisfied) mask.set_one(row);
    }
    return common::E_OK;
}

int evaluate_leaf(const Expression& expr, common::TsBlock& block,
                  const std::map<std::string, uint32_t>& column_index,
                  bool negated, SelectionMask& mask) {
    const auto found = column_index.find(expr.operand_->reference);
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

        bool satisfied;
        const int ret = evaluate_value(expr, column_type, data, len, is_null,
                                       negated, satisfied);
        if (ret != common::E_OK) return ret;
        if (satisfied) mask.set_one(row);
        iter.next();
    }
    return common::E_OK;
}

}  // namespace

FieldFilter::StatisticsMatch FieldFilter::classify(
    const FieldFilter::Statistics& statistics, int64_t rows) const {
    if (!statistics_match(*expression_, statistics, rows, false, false))
        return StatisticsMatch::None;
    if (rows > 0 &&
        statistics_match(*expression_, statistics, rows, true, false))
        return StatisticsMatch::All;
    return StatisticsMatch::Possible;
}

int FieldFilter::evaluate(common::TsBlock& block,
                          const std::vector<std::string>& column_names,
                          SelectionMask& mask) const {
    std::map<std::string, uint32_t> column_index;
    for (uint32_t i = 0; i < column_names.size(); ++i) {
        column_index[column_names[i]] = i + 1;
    }

    return evaluate_tree(
        *expression_, block.get_row_count(), mask,
        [&](const Expression& leaf, bool negated, SelectionMask& result) {
            return evaluate_leaf(leaf, block, column_index, negated, result);
        });
}

int FieldFilter::evaluate_columns(const std::vector<ColumnView>& columns,
                                  uint32_t row_count,
                                  SelectionMask& mask) const {
    std::map<std::string, uint32_t> column_index;
    for (uint32_t i = 0; i < columns.size(); ++i) {
        column_index[columns[i].name] = i;
    }

    return evaluate_tree(*expression_, row_count, mask,
                         [&](const Expression& leaf, bool negated,
                             SelectionMask& result) -> int {
                             const auto found =
                                 column_index.find(leaf.operand_->reference);
                             if (found == column_index.end())
                                 return common::E_COLUMN_NOT_EXIST;
                             return evaluate_leaf(leaf, columns[found->second],
                                                  row_count, negated, result);
                         });
}

}  // namespace storage
