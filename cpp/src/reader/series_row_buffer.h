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

#ifndef READER_SERIES_ROW_BUFFER_H
#define READER_SERIES_ROW_BUFFER_H

#include <unordered_map>

#include "common/row_record.h"
#include "common/tsblock/tsblock.h"

namespace storage {

// The existing row pointer owns tree-only state so neither reader grows.
// Always destroy this object through its concrete type.
class SeriesRowBuffer final : public RowRecord {
   public:
    explicit SeriesRowBuffer(uint32_t columns) : RowRecord(columns) {
        arena_.init(512, common::MOD_TSFILE_READER);
    }

    void reset() {
        RowRecord::reset();
        arena_.reset();
    }

    void set_value(uint32_t column, common::TSDataType type, void* value,
                   uint32_t len) {
        if (value) {
            get_field(column)->set_value(type, value, len, arena_);
        }
    }

    static void* read_value(common::ColIterator& values, uint32_t& len) {
        bool is_null = false;
        auto* value = values.read(&len, &is_null);
        return is_null ? nullptr : value;
    }

    void read(common::ColIterator& values, uint32_t column) {
        uint32_t len = 0;
        void* value = read_value(values, len);
        set_value(column, values.get_data_type(), value, len);
    }

    // Only distinct spellings that collide in the legacy index need entries.
    std::unordered_map<std::string, uint32_t> case_variants_;
    int read_error_ = common::E_OK;

   private:
    common::PageArena arena_;
};

}  // namespace storage

#endif  // READER_SERIES_ROW_BUFFER_H
