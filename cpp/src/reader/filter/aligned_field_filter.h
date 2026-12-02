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

#ifndef READER_FILTER_ALIGNED_FIELD_FILTER_H
#define READER_FILTER_ALIGNED_FIELD_FILTER_H

#include <cstdint>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <vector>

#include "common/tsblock/tsblock.h"
#include "reader/filter/bound_predicate.h"
#include "reader/filter/selection_mask.h"

namespace storage {
class TableSchema;
struct Field;

// Column-aware FIELD predicate. Aligned sources use batch evaluation and page
// pruning when possible; non-aligned sources use the table reader's timestamp
// merge and typed row evaluation. Mixed-device files may use both paths.
// It deliberately does not implement TableFieldFilter::satisfy_row().
class AlignedFieldFilter : public BoundPredicate {
   public:
    struct ColumnView {
        std::string name;
        common::TSDataType type = common::INVALID_DATATYPE;
        const char* fixed_values = nullptr;
        const common::String* string_values = nullptr;
        const uint8_t* notnull_bitmap = nullptr;
        uint32_t notnull_bitmap_size = 0;
        uint32_t row_offset = 0;
        uint32_t nonnull_start = 0;
        // Number of accessible non-NULL entries in the value buffer.
        uint32_t value_count = 0;
    };

    using Literal = Expression::Literal;

    using Ptr = std::unique_ptr<AlignedFieldFilter>;

    static int from_expression(const Expression& expr, Ptr& out,
                               bool table_columns);
    ~AlignedFieldFilter() override = default;

    static Ptr compare(std::string column, CompareOp op, Literal literal);
    static Ptr is_null(std::string column);
    static Ptr is_not_null(std::string column);
    // Logical operands must be non-null. A missing operand remains an invalid
    // non-null tree, rejected with E_INVALID_ARG when bound or queried.
    static Ptr and_filter(Ptr left, Ptr right);
    static Ptr or_filter(Ptr left, Ptr right);
    static Ptr not_filter(Ptr child);

    const std::string& column() const { return column_; }
    const Literal& literal() const { return literal_; }
    std::vector<std::string> referenced_columns() const;

    // False when a composite node is missing one of its operands. Callers use
    // this to reject a malformed tree before page statistics can classify it
    // as a full-page match and skip evaluation.
    bool is_valid() const;

    // Bind once before execution: validate FIELD references and literal types,
    // and convert numeric constants to the declared column type using Java's
    // Number.intValue/longValue/floatValue/doubleValue rules. Comparisons and
    // statistics pruning then use the same normalized constant, even on empty
    // or all-NULL inputs.
    int bind(TableSchema& schema);

    // Conservatively decides whether any row in a page can satisfy the filter.
    // Missing or unsupported statistics always return true.
    bool may_match(const std::map<std::string, Statistic*>& statistics,
                   int64_t row_count) const;
    bool all_match(const std::map<std::string, Statistic*>& statistics,
                   int64_t row_count) const;

    // Evaluates against block.get_vector(0) as time and column_names[i] as
    // block.get_vector(i + 1). The mask is reset to block row count.
    int evaluate(common::TsBlock& block,
                 const std::vector<std::string>& column_names,
                 SelectionMask& mask) const;
    int evaluate_columns(const std::vector<ColumnView>& columns,
                         uint32_t row_count, SelectionMask& mask) const;

   private:
    friend class QDSWithoutTimeGenerator;
    using SeriesBindings =
        std::map<std::string, std::pair<size_t, common::TSDataType>>;
    int bind_series(const SeriesBindings& bindings);
    int evaluate_row(const std::vector<Field*>& fields, bool& accepted,
                     bool negated = false) const;

    AlignedFieldFilter(Kind kind, std::string column, CompareOp op,
                       Literal literal);
    AlignedFieldFilter(Kind kind, Ptr left, Ptr right);
    const AlignedFieldFilter* left_field() const {
        return static_cast<const AlignedFieldFilter*>(left());
    }
    const AlignedFieldFilter* right_field() const {
        return static_cast<const AlignedFieldFilter*>(right());
    }

    bool page_matches(const std::map<std::string, Statistic*>& statistics,
                      int64_t row_count, bool require_all, bool negated) const;
    bool leaf_may_match(const std::map<std::string, Statistic*>& statistics,
                        int64_t row_count, bool negated) const;
    bool leaf_all_match(const std::map<std::string, Statistic*>& statistics,
                        int64_t row_count, bool negated) const;

    template <typename EvaluateLeaf>
    int evaluate_tree(uint32_t row_count, SelectionMask& mask,
                      EvaluateLeaf evaluate_leaf) const;

    int evaluate_leaf(common::TsBlock& block,
                      const std::map<std::string, uint32_t>& column_index,
                      bool negated, SelectionMask& mask) const;
    int evaluate_leaf(const ColumnView& column, uint32_t row_count,
                      bool negated, SelectionMask& mask) const;
    int evaluate_value(common::TSDataType column_type, const char* data,
                       uint32_t len, bool is_null, bool negated,
                       bool& satisfied) const;
    size_t series_index_ = 0;
    std::string column_;
    Literal literal_;
};

}  // namespace storage

#endif  // READER_FILTER_ALIGNED_FIELD_FILTER_H
