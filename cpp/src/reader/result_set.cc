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

#include "reader/result_set.h"

#include "reader/qds_with_timegenerator.h"
#include "reader/qds_without_timegenerator.h"
#include "reader/series_row_buffer.h"

namespace storage {

void ResultSet::add_series_column(const std::string& name, uint32_t index) {
    const auto inserted = index_lookup_.emplace(name, index);
    if (!inserted.second && inserted.first->first != name) {
        auto* row = static_cast<SeriesRowBuffer*>(row_record_);
        row->case_variants_.emplace(name, index);
    }
}

uint32_t ResultSet::find_column_index(const std::string& name) const {
    const auto it = index_lookup_.find(name);
    if (!row_record_ || it == index_lookup_.end()) {
        return 0;
    }
    // The built-in time column always ignores case. Table queries keep
    // the original case-insensitive lookup, as do other ResultSet subclasses.
    if (it->second == 0 || it->first == name ||
        !(dynamic_cast<const QDSWithTimeGenerator*>(this) ||
          dynamic_cast<const QDSWithoutTimeGenerator*>(this))) {
        return it->second + 1;
    }
    const auto& variants =
        static_cast<const SeriesRowBuffer*>(row_record_)->case_variants_;
    const auto exact = variants.find(name);
    return exact == variants.end() ? 0 : exact->second + 1;
}

}  // namespace storage
