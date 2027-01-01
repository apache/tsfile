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

#ifndef WRITER_CHUNK_TIME_WRITER_H
#define WRITER_CHUNK_TIME_WRITER_H

#include "common/allocator/byte_stream.h"
#include "common/global.h"
#include "common/statistic.h"
#include "common/tsfile_common.h"
#include "time_page_writer.h"

namespace storage {

// TODO: TimeChunkWriter, ValueChunkWriter, ChunkWriter can be further
// abstracted.
class TimeChunkWriter {
   public:
    static const int32_t PAGES_DATA_PAGE_SIZE = 1024;

   public:
    TimeChunkWriter()
        : time_page_writer_(),
          chunk_statistic_(nullptr),
          chunk_data_(PAGES_DATA_PAGE_SIZE, common::MOD_CW_PAGES_DATA),
          first_page_data_(),
          first_page_pending_(false),
          chunk_header_(),
          num_of_pages_(0) {}
    ~TimeChunkWriter() { destroy(); }
    int init(const common::ColumnSchema& col_schema);
    int init(const std::string& measurement_name, common::TSEncoding encoding,
             common::CompressionType compression_type);
    void reset();
    void destroy();

    storage::ChunkHeader get_chunk_header() const { return chunk_header_; }

    FORCE_INLINE int write(int64_t timestamp) {
        // The page writer forgets the preceding timestamp when a page seals.
        if (num_of_pages_ > 0 && !has_current_page_data() &&
            TimePageWriter::is_out_of_order(timestamp,
                                            chunk_statistic_->get_end_time())) {
            return common::E_OUT_OF_ORDER;
        }
        int ret = common::E_OK;
        if (RET_FAIL(time_page_writer_.write(timestamp))) {
            return ret;
        }
        if (RET_FAIL(seal_cur_page_if_full())) {
            return ret;
        }
        return ret;
    }

    int write_batch(const int64_t* timestamps, uint32_t count) {
        if (count == 0) return common::E_OK;
        // Check the entire batch before sealing any page. Otherwise a later
        // error can leave a prefix of times with no corresponding values.
        if ((hasData() &&
             TimePageWriter::is_out_of_order(timestamps[0], get_last_time())) ||
            !TimePageWriter::is_batch_in_order(timestamps, count)) {
            return common::E_OUT_OF_ORDER;
        }
        int ret = common::E_OK;
        uint32_t offset = 0;
        const uint32_t page_cap =
            common::g_config_value_.page_writer_max_point_num_;
        while (offset < count) {
            uint32_t cur_points = time_page_writer_.get_point_numer();
            // Seal whenever cur_points is at or past the cap; the counter is
            // size_ (rows including the just-written batch) and may exceed
            // page_cap, so a plain subtraction would underflow uint32_t.
            if (cur_points >= page_cap) {
                if (RET_FAIL(seal_cur_page(false))) {
                    return ret;
                }
                cur_points = 0;
            }
            uint32_t page_remaining = page_cap - cur_points;
            uint32_t batch_size = std::min(count - offset, page_remaining);
            if (RET_FAIL(write_ordered_page_batch(timestamps + offset,
                                                  batch_size))) {
                return ret;
            }
            offset += batch_size;
            if (RET_FAIL(seal_cur_page_if_full())) {
                return ret;
            }
        }
        return ret;
    }

    int end_encode_chunk();
    common::ByteStream& get_chunk_data() { return chunk_data_; }
    Statistic* get_chunk_statistic() { return chunk_statistic_; }
    FORCE_INLINE int32_t num_of_pages() const { return num_of_pages_; }

    bool hasData();

    // Highest timestamp written so far (sealed pages plus the current
    // unsealed page).  Only meaningful when hasData() is true; returns the
    // minimum int64 value when nothing has been written.
    int64_t get_last_time();

    int64_t estimate_max_series_mem_size();

    // Current (unsealed) page point count.
    FORCE_INLINE uint32_t get_point_numer() const {
        return time_page_writer_.get_point_numer();
    }

    /** True if the current (unsealed) page has at least one point. */
    bool has_current_page_data() const {
        return time_page_writer_.get_point_numer() > 0;
    }

    /** Force seal the current page. */
    int seal_current_page() { return seal_cur_page(false); }

    // Allow disabling the automatic page-size/point-number check so the
    // caller can seal pages at chosen boundaries.
    FORCE_INLINE void set_enable_page_seal_if_full(bool enable) {
        enable_page_seal_if_full_ = enable;
    }

   private:
    friend class TsFileWriter;

    // The caller has checked the full range before splitting it into pages.
    int write_ordered_page_batch(const int64_t* timestamps, uint32_t count) {
        return time_page_writer_.encode_ordered_batch(timestamps, count);
    }

    FORCE_INLINE bool is_cur_page_full() const {
        // FIXME
        return (time_page_writer_.get_point_numer() >=
                common::g_config_value_.page_writer_max_point_num_) ||
               (time_page_writer_.get_page_memory_size() >=
                common::g_config_value_.page_writer_max_memory_bytes_);
    }
    FORCE_INLINE int seal_cur_page_if_full() {
        if (UNLIKELY(enable_page_seal_if_full_ && is_cur_page_full())) {
            return seal_cur_page(false);
        }
        return seal_status_;
    }
    void clear_first_page() {
        first_page_data_.destroy();
        first_page_pending_ = false;
    }
    int seal_cur_page(bool end_chunk);
    int write_page(bool end_chunk);
    int write_first_page_data(bool with_statistic);

   private:
    TimePageWriter time_page_writer_;
    Statistic* chunk_statistic_;
    common::ByteStream chunk_data_{common::MOD_CW_PAGES_DATA};

    // The first page payload is deferred until the page count is known.
    TimePageData first_page_data_;
    bool first_page_pending_;
    int seal_status_ = common::E_OK;

    ChunkHeader chunk_header_;
    int32_t num_of_pages_;
    bool enable_page_seal_if_full_ = true;
};

}  // end namespace storage

#endif  // WRITER_CHUNK_TIME_WRITER_H
