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
#ifndef READER_FILTER_BASIC_FILTER_H
#define READER_FILTER_BASIC_FILTER_H

#include <cstdint>
#include <limits>
#include <memory>
#include <typeinfo>
#include <vector>

#include "common/allocator/my_string.h"
#include "common/db_common.h"

namespace storage {

struct TimeRange;
class Statistic;

class Filter {
   public:
    Filter() {}
    virtual ~Filter() {}

    virtual bool satisfy(Statistic* statistic) {
        ASSERT(false);
        return false;
    }
    virtual bool satisfy(int64_t time, int64_t value) {
        ASSERT(false);
        return false;
    }
    virtual bool satisfy(int64_t time, common::String value) {
        ASSERT(false);
        return false;
    }
    virtual bool satisfy_start_end_time(int64_t start_time, int64_t end_time) {
        ASSERT(false);
        return false;
    }
    virtual bool contain_start_end_time(int64_t start_time, int64_t end_time) {
        ASSERT(false);
        return false;
    }
    // Time filters return disjoint closed intervals in ascending order.
    // The caller owns the vector and each interval.
    virtual std::vector<TimeRange*>* get_time_ranges() {
        ASSERT(false);
        return nullptr;
    }

    // True when the predicate accepts every timestamp (e.g. TimeBetween over
    // the full int64 range). Callers may then skip per-row evaluation.
    virtual bool is_unbounded_time_filter() const { return false; }
    // True when this time filter selects one contiguous interval: inside a
    // BOUNDARY page's [row_begin, row_end) range every timestamp matches (e.g.
    // TimeBetween, one-sided Gt/Lt), so the range can be bulk-copied. Discrete
    // sets (TimeIn) or negated forms (NOT BETWEEN / NotEq) may contain holes
    // and must still be checked per value. Defaults to false; only explicitly
    // contiguous time filters override it to true.
    virtual bool is_contiguous_time_filter() const { return false; }

    // True when no timestamp >= start_time can satisfy this filter. Only
    // filters that declare one contiguous time range can answer; all others
    // return false. A chunk's pages are in ascending time order, so a reader
    // may stop scanning a chunk once a page starts past that range.
    bool excludes_times_from(int64_t start_time) {
        return is_contiguous_time_filter() &&
               !satisfy_start_end_time(start_time,
                                       std::numeric_limits<int64_t>::max());
    }

    // Batch time filter: evaluate time filter on an array of timestamps.
    // Writes true/false into @mask for each element.
    // Returns the number of elements that passed (mask[i] == true).
    // Default: scalar fallback using satisfy_start_end_time.
    virtual int satisfy_batch_time(const int64_t* times, int count,
                                   bool* mask) {
        int pass = 0;
        for (int i = 0; i < count; ++i) {
            mask[i] = satisfy_start_end_time(times[i], times[i]);
            if (mask[i]) ++pass;
        }
        return pass;
    }

    // Global time pushdown needs an independent copy for each series.
    // Custom predicates must override clone() to participate. A null result
    // makes pushdown fail with E_INVALID_ARG.
    virtual std::unique_ptr<Filter> clone() const { return nullptr; }

   protected:
    template <typename T>
    static std::unique_ptr<Filter> clone_leaf(const T& leaf) {
        // An inherited clone must never discard a subclass's predicate.
        if (typeid(leaf) != typeid(T)) {
            return nullptr;
        }
        return std::unique_ptr<Filter>(new T(leaf));
    }

    struct TimeRangesDeleter {
        void operator()(std::vector<TimeRange*>* ranges) const {
            for (auto* range : *ranges) {
                delete range;
            }
            delete ranges;
        }
    };
    using OwnedTimeRanges =
        std::unique_ptr<std::vector<TimeRange*>, TimeRangesDeleter>;

    static void append_time_range(std::vector<TimeRange*>& ranges,
                                  int64_t start, int64_t end) {
        // Grow the owning vector before allocating the interval.
        ranges.push_back(nullptr);
        ranges.back() = new TimeRange(start, end);
    }
};

}  // namespace storage

#endif  // READER_FILTER_BASIC_FILTER_H
