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

#ifndef READER_FILTER_FIELD_FILTER_H
#define READER_FILTER_FIELD_FILTER_H

#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "common/tsblock/tsblock.h"
#include "reader/expression.h"
#include "reader/filter/selection_mask.h"

namespace common {
class ArrowColumn;
}

namespace storage {
class TableSchema;

// Column-aware FIELD predicate. Aligned sources use batch evaluation and page
// pruning when possible; non-aligned sources use the table reader's timestamp
// merge and typed row evaluation. Mixed-device files may use both paths.
class FieldFilter {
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
        const common::ArrowColumn* arrow_column = nullptr;
    };

    using Ptr = std::unique_ptr<FieldFilter>;
    const std::vector<std::string>& referenced_columns() const {
        return columns_;
    }
    static int bind(const Expression& expr, TableSchema& schema, Ptr& result);

    struct ColumnStatistics {
        const Statistic* statistic;
        common::TSEncoding encoding;
    };
    using Statistics = std::map<std::string, ColumnStatistics>;
    enum class StatisticsMatch { None, Possible, All };
    // Classify the rows in an aligned chunk or page using its shared time
    // count.
    StatisticsMatch classify(const Statistics& statistics,
                             int64_t row_count) const;

    // Evaluates against block.get_vector(0) as time and column_names[i] as
    // block.get_vector(i + 1). The mask is reset to block row count.
    int evaluate(common::TsBlock& block,
                 const std::vector<std::string>& column_names,
                 SelectionMask& mask) const;
    int evaluate_columns(const std::vector<ColumnView>& columns,
                         uint32_t row_count, SelectionMask& mask) const;

   private:
    explicit FieldFilter(Expression::Ptr expr)
        : expression_(std::move(expr)),
          columns_(expression_->referenced_columns()) {}
    Expression::Ptr expression_;
    std::vector<std::string> columns_;
};

}  // namespace storage

#endif  // READER_FILTER_FIELD_FILTER_H
