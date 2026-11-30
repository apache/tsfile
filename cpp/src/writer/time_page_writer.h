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
#ifndef WRITER_PAGE_TIME_WRITER_H
#define WRITER_PAGE_TIME_WRITER_H

#include <algorithm>

#include "common/allocator/byte_stream.h"
#include "common/global.h"
#include "common/statistic.h"
#include "compress/compressor.h"
#include "encoding/encoder.h"
#include "utils/db_utils.h"

namespace storage {

struct TimePageData {
    uint32_t time_buf_size_;
    uint32_t uncompressed_size_;
    uint32_t compressed_size_;
    char* uncompressed_buf_;
    char* compressed_buf_;
    Compressor* compressor_;

    TimePageData()
        : time_buf_size_(0),
          uncompressed_size_(0),
          compressed_size_(0),
          uncompressed_buf_(nullptr),
          compressed_buf_(nullptr),
          compressor_(nullptr) {}
    int init(common::ByteStream& time_bs, Compressor* compressor);
    void destroy() {
        if (uncompressed_buf_ != nullptr) {
            common::mem_free(uncompressed_buf_);
            uncompressed_buf_ = nullptr;
        }
        if (compressed_buf_ != nullptr && compressor_ != nullptr) {
            compressor_->after_compress(compressed_buf_);
            compressed_buf_ = nullptr;
        }
    }
};

class TimePageWriter {
   public:
    TimePageWriter()
        : data_type_(common::VECTOR),
          time_encoder_(nullptr),
          statistic_(nullptr),
          time_out_stream_(OUT_STREAM_PAGE_SIZE,
                           common::MOD_PAGE_WRITER_OUTPUT_STREAM),
          cur_page_data_(),
          compressor_(nullptr),
          is_inited_(false) {}
    ~TimePageWriter() { destroy(); }
    int init(common::TSEncoding encoding, common::CompressionType compression);
    void reset();
    void destroy();

    FORCE_INLINE int write(int64_t timestamp) {
        int ret = common::E_OK;
        if (statistic_->count_ != 0 && is_inited_ &&
            is_out_of_order(timestamp, statistic_->end_time_)) {
            return common::E_OUT_OF_ORDER;
        }
        if (RET_FAIL(time_encoder_->encode(timestamp, time_out_stream_))) {
        } else {
            statistic_->update(timestamp);
        }
        return ret;
    }

    // Reject a timestamp only when it is strictly less than the previous one
    // (allow_non_decreasing_timestamps_ enabled), or at most equal to it
    // (flag disabled, the historical behavior).
    FORCE_INLINE static bool is_out_of_order(int64_t time, int64_t last_time) {
        return common::g_config_value_.allow_non_decreasing_timestamps_
                   ? time < last_time
                   : time <= last_time;
    }

    static bool is_batch_in_order(const int64_t* times, uint32_t count) {
        return common::g_config_value_.allow_non_decreasing_timestamps_
                   ? batch_in_order<true>(times, count)
                   : batch_in_order<false>(times, count);
    }

    int write_batch(const int64_t* timestamps, uint32_t count) {
        if (count == 0) return common::E_OK;
        // Check order: first timestamp vs existing end_time
        if (statistic_->count_ != 0 && is_inited_ &&
            is_out_of_order(timestamps[0], statistic_->end_time_)) {
            return common::E_OUT_OF_ORDER;
        }
        if (!is_batch_in_order(timestamps, count)) {
            return common::E_OUT_OF_ORDER;
        }
        return encode_ordered_batch(timestamps, count);
    }

    FORCE_INLINE uint32_t get_point_numer() const { return statistic_->count_; }
    FORCE_INLINE uint32_t get_time_out_stream_size() const {
        return time_out_stream_.total_size();
    }
    // Logical bytes written — used by the page-seal-when-full heuristic.
    FORCE_INLINE uint32_t get_page_memory_size() const {
        return time_out_stream_.total_size();
    }
    // Allocated 64 KiB-page footprint — used by chunk-group memory pressure
    // accounting.  See PageWriter::estimate_max_mem_size.
    FORCE_INLINE uint32_t estimate_max_mem_size() const {
        return static_cast<uint32_t>(time_out_stream_.allocated_bytes()) +
               time_encoder_->get_max_byte_size();
    }
    int write_to_chunk(common::ByteStream& pages_data, bool write_header,
                       bool write_statistic, bool write_data_to_chunk_data);
    FORCE_INLINE common::ByteStream& get_time_data() {
        return time_out_stream_;
    }
    FORCE_INLINE Statistic* get_statistic() { return statistic_; }
    TimePageData get_cur_page_data() { return cur_page_data_; }
    // See ValuePageWriter::release_cur_page_data for rationale.
    void release_cur_page_data() {
        cur_page_data_.uncompressed_buf_ = nullptr;
        cur_page_data_.compressed_buf_ = nullptr;
    }
    void destroy_page_data() { cur_page_data_.destroy(); }

   private:
    friend class TimeChunkWriter;

    int encode_ordered_batch(const int64_t* timestamps, uint32_t count) {
        int ret =
            time_encoder_->encode_batch(timestamps, count, time_out_stream_);
        if (ret == common::E_OK) {
            statistic_->update_time_batch(timestamps, count);
        }
        return ret;
    }

    template <bool AllowEqual>
    static bool batch_in_order(const int64_t* times, uint32_t count) {
        // Compare directly to avoid signed overflow. Reduce comparisons in
        // blocks so long ordered ranges vectorize and bad input fails early.
        while (count > 1) {
            const uint32_t pairs = std::min<uint32_t>(count - 1, 256);
            bool invalid = false;
            for (uint32_t i = 0; i < pairs; ++i) {
                invalid |= AllowEqual ? times[i + 1] < times[i]
                                      : times[i + 1] <= times[i];
            }
            if (invalid) return false;
            times += pairs;
            count -= pairs;
        }
        return true;
    }

    FORCE_INLINE int prepare_end_page() {
        int ret = common::E_OK;
        if (RET_FAIL(time_encoder_->flush(time_out_stream_))) {
        }
        return ret;
    }
    int copy_page_data_to(common::ByteStream& my_page_data,
                          common::ByteStream& pages_data);

   private:
    static const uint32_t OUT_STREAM_PAGE_SIZE = 1024;

   private:
    common::TSDataType data_type_;
    Encoder* time_encoder_;
    Statistic* statistic_;
    common::ByteStream time_out_stream_{common::MOD_PAGE_WRITER_OUTPUT_STREAM};
    TimePageData cur_page_data_;
    Compressor* compressor_;
    bool is_inited_;
};

}  // end namespace storage

#endif  // WRITER_PAGE_TIME_WRITER_H
