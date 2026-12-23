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
#ifndef READER_FILTER_OPERATOR_OR_FILTER_H
#define READER_FILTER_OPERATOR_OR_FILTER_H

#include <memory>

#include "binary_filter.h"
// #include "storage/storage_utils.h"

namespace storage {

class OrFilter : public BinaryFilter {
   public:
    using BinaryFilter::BinaryFilter;

    std::unique_ptr<Filter> clone() const override {
        return clone_as<OrFilter>();
    }

    bool satisfy(Statistic* statistic) override {
        return left_->satisfy(statistic) || right_->satisfy(statistic);
    }

    bool satisfy(int64_t time, int64_t value) override {
        return left_->satisfy(time, value) || right_->satisfy(time, value);
    }

    bool satisfy(int64_t time, common::String value) override {
        return left_->satisfy(time, value) || right_->satisfy(time, value);
    }

    bool satisfy_start_end_time(int64_t start_time, int64_t end_time) override {
        return left_->satisfy_start_end_time(start_time, end_time) ||
               right_->satisfy_start_end_time(start_time, end_time);
    }

    bool contain_start_end_time(int64_t start_time, int64_t end_time) override {
        return left_->contain_start_end_time(start_time, end_time) ||
               right_->contain_start_end_time(start_time, end_time);
    }

    int satisfy_batch_time(const int64_t* times, int count,
                           bool* mask) override {
        // Inline buffer covers the common per-page BATCH=129 callers; only
        // out-of-spec larger counts fall back to a heap allocation.
        constexpr int kInlineCap = 256;
        bool inline_buf[kInlineCap];
        std::unique_ptr<bool[]> heap_buf;
        bool* mask_right = inline_buf;
        if (count > kInlineCap) {
            heap_buf.reset(new bool[count]);
            mask_right = heap_buf.get();
        }
        left_->satisfy_batch_time(times, count, mask);
        right_->satisfy_batch_time(times, count, mask_right);
        int pass = 0;
        for (int i = 0; i < count; ++i) {
            mask[i] = mask[i] || mask_right[i];
            if (mask[i]) ++pass;
        }
        return pass;
    }

    std::vector<TimeRange*>* get_time_ranges() override {
        OwnedTimeRanges left_time_ranges(left_->get_time_ranges());
        OwnedTimeRanges right_time_ranges(right_->get_time_ranges());
        OwnedTimeRanges result(new std::vector<TimeRange*>());

        size_t left_index = 0, right_index = 0;
        while (left_index < left_time_ranges->size() ||
               right_index < right_time_ranges->size()) {
            const TimeRange* next;
            if (right_index == right_time_ranges->size() ||
                (left_index < left_time_ranges->size() &&
                 (*left_time_ranges)[left_index]->start_time_ <=
                     (*right_time_ranges)[right_index]->start_time_)) {
                next = (*left_time_ranges)[left_index++];
            } else {
                next = (*right_time_ranges)[right_index++];
            }

            if (result->empty() ||
                result->back()->end_time_ < next->start_time_) {
                append_time_range(*result, next->start_time_, next->end_time_);
            } else {
                auto* last = result->back();
                last->end_time_ = std::max(last->end_time_, next->end_time_);
            }
        }
        return result.release();
    }
};

}  // namespace storage

#endif  // READER_FILTER_OPERATOR_OR_FILTER_H
