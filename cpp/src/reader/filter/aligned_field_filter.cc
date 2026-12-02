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

#include "reader/filter/aligned_field_filter.h"

#include <cmath>
#include <cstring>
#include <utility>

#include "common/row_record.h"
#include "common/statistic.h"

namespace storage {
namespace {

AlignedFieldFilter::CompareOp negate_comparison(
    AlignedFieldFilter::CompareOp op) {
    using Op = AlignedFieldFilter::CompareOp;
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

}  // namespace

bool AlignedFieldFilter::may_match(
    const std::map<std::string, Statistic*>& statistics,
    int64_t row_count) const {
    return page_matches(statistics, row_count, false, false);
}

bool AlignedFieldFilter::all_match(
    const std::map<std::string, Statistic*>& statistics,
    int64_t row_count) const {
    if (row_count <= 0) return false;
    return page_matches(statistics, row_count, true, false);
}

bool AlignedFieldFilter::page_matches(
    const std::map<std::string, Statistic*>& statistics, int64_t row_count,
    bool require_all, bool negated) const {
    if (kind_ == Kind::NOT) {
        return left_ ? left_field()->page_matches(statistics, row_count,
                                                  require_all, !negated)
                     : !require_all;
    }
    if (kind_ == Kind::AND || kind_ == Kind::OR) {
        if (!left_ || !right_) return !require_all;
        const bool lhs = left_field()->page_matches(statistics, row_count,
                                                    require_all, negated);
        if ((kind_ == Kind::AND) != negated) {
            return lhs && right_field()->page_matches(statistics, row_count,
                                                      require_all, negated);
        }
        return lhs || right_field()->page_matches(statistics, row_count,
                                                  require_all, negated);
    }
    return require_all ? leaf_all_match(statistics, row_count, negated)
                       : leaf_may_match(statistics, row_count, negated);
}

bool AlignedFieldFilter::leaf_may_match(
    const std::map<std::string, Statistic*>& statistics, int64_t row_count,
    bool negated) const {
    const auto found = statistics.find(column_);
    if (found == statistics.end() || found->second == nullptr) return true;
    Statistic* statistic = found->second;
    if (kind_ == Kind::IS_NULL || kind_ == Kind::IS_NOT_NULL) {
        const bool selects_null = (kind_ == Kind::IS_NULL) != negated;
        return selects_null ? (row_count <= 0 || statistic->count_ < row_count)
                            : statistic->count_ > 0;
    }
    if (statistic->count_ <= 0) return false;

    if (auto* typed = dynamic_cast<Int32Statistic*>(statistic)) {
        if (literal_.type != common::INT32) return true;
        switch (negated ? negate_comparison(compare_op_) : compare_op_) {
            case CompareOp::EQ:
                return typed->min_value_ <= literal_.int32_value &&
                       literal_.int32_value <= typed->max_value_;
            case CompareOp::NE:
                return !(typed->min_value_ == typed->max_value_ &&
                         typed->min_value_ == literal_.int32_value &&
                         typed->count_ == row_count);
            case CompareOp::LT:
                return typed->min_value_ < literal_.int32_value;
            case CompareOp::LE:
                return typed->min_value_ <= literal_.int32_value;
            case CompareOp::GT:
                return typed->max_value_ > literal_.int32_value;
            case CompareOp::GE:
                return typed->max_value_ >= literal_.int32_value;
        }
    }
    if (auto* typed = dynamic_cast<Int64Statistic*>(statistic)) {
        if (literal_.type != common::INT64) return true;
        switch (negated ? negate_comparison(compare_op_) : compare_op_) {
            case CompareOp::EQ:
                return typed->min_value_ <= literal_.int64_value &&
                       literal_.int64_value <= typed->max_value_;
            case CompareOp::NE:
                return !(typed->min_value_ == typed->max_value_ &&
                         typed->min_value_ == literal_.int64_value &&
                         typed->count_ == row_count);
            case CompareOp::LT:
                return typed->min_value_ < literal_.int64_value;
            case CompareOp::LE:
                return typed->min_value_ <= literal_.int64_value;
            case CompareOp::GT:
                return typed->max_value_ > literal_.int64_value;
            case CompareOp::GE:
                return typed->max_value_ >= literal_.int64_value;
        }
    }
    if (auto* typed = dynamic_cast<FloatStatistic*>(statistic)) {
        if (literal_.type != common::FLOAT || has_nan_statistics(*typed) ||
            (negated && compare_op_ != CompareOp::EQ &&
             compare_op_ != CompareOp::NE && std::isnan(literal_.float_value)))
            return true;
        // Complementing an ordered operator is safe only when neither the
        // page nor the literal can contain NaN.
        const CompareOp op =
            negated ? negate_comparison(compare_op_) : compare_op_;
        switch (op) {
            case CompareOp::EQ:
                return typed->min_value_ <= literal_.float_value &&
                       literal_.float_value <= typed->max_value_;
            case CompareOp::NE:
                return !(typed->min_value_ == typed->max_value_ &&
                         typed->min_value_ == literal_.float_value &&
                         typed->count_ == row_count);
            case CompareOp::LT:
                return typed->min_value_ < literal_.float_value;
            case CompareOp::LE:
                return typed->min_value_ <= literal_.float_value;
            case CompareOp::GT:
                return typed->max_value_ > literal_.float_value;
            case CompareOp::GE:
                return typed->max_value_ >= literal_.float_value;
        }
    }
    if (auto* typed = dynamic_cast<DoubleStatistic*>(statistic)) {
        if (literal_.type != common::DOUBLE || has_nan_statistics(*typed) ||
            (negated && compare_op_ != CompareOp::EQ &&
             compare_op_ != CompareOp::NE && std::isnan(literal_.double_value)))
            return true;
        const CompareOp op =
            negated ? negate_comparison(compare_op_) : compare_op_;
        switch (op) {
            case CompareOp::EQ:
                return typed->min_value_ <= literal_.double_value &&
                       literal_.double_value <= typed->max_value_;
            case CompareOp::NE:
                return !(typed->min_value_ == typed->max_value_ &&
                         typed->min_value_ == literal_.double_value &&
                         typed->count_ == row_count);
            case CompareOp::LT:
                return typed->min_value_ < literal_.double_value;
            case CompareOp::LE:
                return typed->min_value_ <= literal_.double_value;
            case CompareOp::GT:
                return typed->max_value_ > literal_.double_value;
            case CompareOp::GE:
                return typed->max_value_ >= literal_.double_value;
        }
    }
    return true;
}

bool AlignedFieldFilter::leaf_all_match(
    const std::map<std::string, Statistic*>& statistics, int64_t row_count,
    bool negated) const {
    const auto found = statistics.find(column_);
    if (found == statistics.end() || found->second == nullptr) return false;
    Statistic* statistic = found->second;
    if (kind_ == Kind::IS_NULL || kind_ == Kind::IS_NOT_NULL) {
        const bool selects_null = (kind_ == Kind::IS_NULL) != negated;
        return selects_null ? statistic->count_ == 0
                            : statistic->count_ == row_count;
    }
    // Ordinary comparisons do not match NULL. A page-wide match requires that
    // every row has a non-NULL value and that the whole min/max range passes.
    if (statistic->count_ != row_count) return false;

    if (auto* typed = dynamic_cast<Int32Statistic*>(statistic)) {
        if (literal_.type != common::INT32) return false;
        switch (negated ? negate_comparison(compare_op_) : compare_op_) {
            case CompareOp::EQ:
                return typed->min_value_ == literal_.int32_value &&
                       typed->max_value_ == literal_.int32_value;
            case CompareOp::NE:
                return literal_.int32_value < typed->min_value_ ||
                       literal_.int32_value > typed->max_value_;
            case CompareOp::LT:
                return typed->max_value_ < literal_.int32_value;
            case CompareOp::LE:
                return typed->max_value_ <= literal_.int32_value;
            case CompareOp::GT:
                return typed->min_value_ > literal_.int32_value;
            case CompareOp::GE:
                return typed->min_value_ >= literal_.int32_value;
        }
    }
    if (auto* typed = dynamic_cast<Int64Statistic*>(statistic)) {
        if (literal_.type != common::INT64) return false;
        switch (negated ? negate_comparison(compare_op_) : compare_op_) {
            case CompareOp::EQ:
                return typed->min_value_ == literal_.int64_value &&
                       typed->max_value_ == literal_.int64_value;
            case CompareOp::NE:
                return literal_.int64_value < typed->min_value_ ||
                       literal_.int64_value > typed->max_value_;
            case CompareOp::LT:
                return typed->max_value_ < literal_.int64_value;
            case CompareOp::LE:
                return typed->max_value_ <= literal_.int64_value;
            case CompareOp::GT:
                return typed->min_value_ > literal_.int64_value;
            case CompareOp::GE:
                return typed->min_value_ >= literal_.int64_value;
        }
    }
    if (auto* typed = dynamic_cast<FloatStatistic*>(statistic)) {
        if (literal_.type != common::FLOAT || has_nan_statistics(*typed) ||
            (negated && compare_op_ != CompareOp::EQ &&
             compare_op_ != CompareOp::NE && std::isnan(literal_.float_value)))
            return false;
        const CompareOp op =
            negated ? negate_comparison(compare_op_) : compare_op_;
        switch (op) {
            case CompareOp::EQ:
                return typed->min_value_ == literal_.float_value &&
                       typed->max_value_ == literal_.float_value;
            case CompareOp::NE:
                return literal_.float_value < typed->min_value_ ||
                       literal_.float_value > typed->max_value_;
            case CompareOp::LT:
                return typed->max_value_ < literal_.float_value;
            case CompareOp::LE:
                return typed->max_value_ <= literal_.float_value;
            case CompareOp::GT:
                return typed->min_value_ > literal_.float_value;
            case CompareOp::GE:
                return typed->min_value_ >= literal_.float_value;
        }
    }
    if (auto* typed = dynamic_cast<DoubleStatistic*>(statistic)) {
        if (literal_.type != common::DOUBLE || has_nan_statistics(*typed) ||
            (negated && compare_op_ != CompareOp::EQ &&
             compare_op_ != CompareOp::NE && std::isnan(literal_.double_value)))
            return false;
        const CompareOp op =
            negated ? negate_comparison(compare_op_) : compare_op_;
        switch (op) {
            case CompareOp::EQ:
                return typed->min_value_ == literal_.double_value &&
                       typed->max_value_ == literal_.double_value;
            case CompareOp::NE:
                return literal_.double_value < typed->min_value_ ||
                       literal_.double_value > typed->max_value_;
            case CompareOp::LT:
                return typed->max_value_ < literal_.double_value;
            case CompareOp::LE:
                return typed->max_value_ <= literal_.double_value;
            case CompareOp::GT:
                return typed->min_value_ > literal_.double_value;
            case CompareOp::GE:
                return typed->min_value_ >= literal_.double_value;
        }
    }
    return false;
}

int AlignedFieldFilter::evaluate(common::TsBlock& block,
                                 const std::vector<std::string>& column_names,
                                 SelectionMask& mask) const {
    std::map<std::string, uint32_t> column_index;
    for (uint32_t i = 0; i < column_names.size(); ++i) {
        column_index[column_names[i]] = i + 1;
    }

    return evaluate_tree(block.get_row_count(), mask,
                         [&](const AlignedFieldFilter& leaf, bool negated,
                             SelectionMask& result) {
                             return leaf.evaluate_leaf(block, column_index,
                                                       negated, result);
                         });
}

int AlignedFieldFilter::evaluate_columns(const std::vector<ColumnView>& columns,
                                         uint32_t row_count,
                                         SelectionMask& mask) const {
    std::map<std::string, uint32_t> column_index;
    for (uint32_t i = 0; i < columns.size(); ++i) {
        column_index[columns[i].name] = i;
    }

    return evaluate_tree(row_count, mask,
                         [&](const AlignedFieldFilter& leaf, bool negated,
                             SelectionMask& result) -> int {
                             const auto found = column_index.find(leaf.column_);
                             if (found == column_index.end())
                                 return common::E_COLUMN_NOT_EXIST;
                             return leaf.evaluate_leaf(columns[found->second],
                                                       row_count, negated,
                                                       result);
                         });
}

// Carry NOT down to the comparison. Complementing a completed one-bit mask
// would also select NULL rows; only non-null comparisons may be inverted.
template <typename EvaluateLeaf>
int AlignedFieldFilter::evaluate_tree(uint32_t row_count, SelectionMask& mask,
                                      EvaluateLeaf evaluate_leaf) const {
    struct Frame {
        const AlignedFieldFilter* node;
        bool negated;
        bool combine;
    };
    std::vector<Frame> pending{{this, false, false}};
    std::vector<SelectionMask> results;
    while (!pending.empty()) {
        const Frame frame = pending.back();
        pending.pop_back();
        const auto* node = frame.node;
        if (!node) return common::E_INVALID_ARG;
        if (frame.combine) {
            SelectionMask rhs = std::move(results.back());
            results.pop_back();
            if ((node->kind_ == Kind::AND) != frame.negated) {
                results.back().and_with(rhs);
            } else {
                results.back().or_with(rhs);
            }
        } else if (node->kind_ == Kind::NOT) {
            pending.push_back({node->left_field(), !frame.negated, false});
        } else if (node->kind_ == Kind::AND || node->kind_ == Kind::OR) {
            if (!node->left_ || !node->right_) return common::E_INVALID_ARG;
            pending.push_back({node, frame.negated, true});
            pending.push_back({node->right_field(), frame.negated, false});
            pending.push_back({node->left_field(), frame.negated, false});
        } else {
            results.emplace_back(row_count);
            const int ret = evaluate_leaf(*node, frame.negated, results.back());
            if (ret != common::E_OK) return ret;
        }
    }
    mask = std::move(results.back());
    return common::E_OK;
}

int AlignedFieldFilter::evaluate_value(common::TSDataType column_type,
                                       const char* data, uint32_t len,
                                       bool is_null, bool negated,
                                       bool& satisfied) const {
    satisfied = false;
    if (kind_ == Kind::IS_NULL) {
        satisfied = is_null != negated;
    } else if (kind_ == Kind::IS_NOT_NULL) {
        satisfied = is_null == negated;
    } else if (!is_null) {
        if (column_type == common::BOOLEAN &&
            literal_.type == common::BOOLEAN) {
            bool value;
            std::memcpy(&value, data, sizeof(value));
            satisfied = compare_values(value, literal_.bool_value, compare_op_);
        } else if ((column_type == common::INT32 ||
                    column_type == common::DATE) &&
                   literal_.type == common::INT32) {
            int32_t value;
            std::memcpy(&value, data, sizeof(value));
            satisfied =
                compare_values(value, literal_.int32_value, compare_op_);
        } else if ((column_type == common::INT64 ||
                    column_type == common::TIMESTAMP) &&
                   literal_.type == common::INT64) {
            int64_t value;
            std::memcpy(&value, data, sizeof(value));
            satisfied =
                compare_values(value, literal_.int64_value, compare_op_);
        } else if (column_type == common::FLOAT &&
                   literal_.type == common::FLOAT) {
            float value;
            std::memcpy(&value, data, sizeof(value));
            satisfied =
                compare_values(value, literal_.float_value, compare_op_);
        } else if (column_type == common::DOUBLE &&
                   literal_.type == common::DOUBLE) {
            double value;
            std::memcpy(&value, data, sizeof(value));
            satisfied =
                compare_values(value, literal_.double_value, compare_op_);
        } else if (common::is_string_type(column_type) &&
                   common::is_string_type(literal_.type)) {
            satisfied = compare_values(std::string(data ? data : "", len),
                                       literal_.string_value, compare_op_);
        } else {
            return common::E_NOT_SUPPORT;
        }
        // NULL never satisfies a comparison, negated or not.
        if (negated) satisfied = !satisfied;
    }
    return common::E_OK;
}

int AlignedFieldFilter::evaluate_row(const std::vector<Field*>& fields,
                                     bool& accepted, bool negated) const {
    if (kind_ == Kind::NOT)
        return left_field()->evaluate_row(fields, accepted, !negated);
    if (kind_ == Kind::AND || kind_ == Kind::OR) {
        int ret = left_field()->evaluate_row(fields, accepted, negated);
        const bool conjunction = (kind_ == Kind::AND) != negated;
        if (ret != common::E_OK || accepted != conjunction) return ret;
        return right_field()->evaluate_row(fields, accepted, negated);
    }
    const auto& field = *fields[series_index_];
    const char* data = reinterpret_cast<const char*>(&field.value_);
    uint32_t len = 0;
    if (common::is_string_type(field.type_)) {
        data = field.value_.strval_->buf_;
        len = field.value_.strval_->len_;
    }
    return evaluate_value(field.type_, data, len,
                          field.type_ == common::NULL_TYPE, negated, accepted);
}

int AlignedFieldFilter::evaluate_leaf(const ColumnView& column,
                                      uint32_t row_count, bool negated,
                                      SelectionMask& mask) const {
    if (column.type == common::INVALID_DATATYPE) return common::E_INVALID_ARG;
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
        if (!is_null) {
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
        const int ret =
            evaluate_value(column.type, data, len, is_null, negated, satisfied);
        if (ret != common::E_OK) return ret;
        if (satisfied) mask.set_one(row);
    }
    return common::E_OK;
}

int AlignedFieldFilter::evaluate_leaf(
    common::TsBlock& block, const std::map<std::string, uint32_t>& column_index,
    bool negated, SelectionMask& mask) const {
    const auto found = column_index.find(column_);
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
        const int ret =
            evaluate_value(column_type, data, len, is_null, negated, satisfied);
        if (ret != common::E_OK) return ret;
        if (satisfied) mask.set_one(row);
        iter.next();
    }
    return common::E_OK;
}

}  // namespace storage
