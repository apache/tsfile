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

#include "common/row_record.h"
#include "common/tsblock/tsblock.h"

namespace storage {

// Both tree readers reuse a RowRecord. Keep variable-length payloads alive
// for the current row without retaining them in the query's metadata arena.
class SeriesRowBuffer {
   public:
    SeriesRowBuffer() { arena_.init(512, common::MOD_TSFILE_READER); }

    void reset(RowRecord& row) {
        row.reset();
        arena_.reset();
    }

    void read(common::ColIterator& values, Field& field) {
        uint32_t len = 0;
        bool is_null = false;
        auto* value = values.read(&len, &is_null);
        if (!is_null) {
            field.set_value(values.get_data_type(), value, len, arena_);
        }
    }

   private:
    common::PageArena arena_;
};

}  // namespace storage

#endif  // READER_SERIES_ROW_BUFFER_H
