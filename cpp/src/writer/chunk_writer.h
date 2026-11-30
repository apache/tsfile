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

#ifndef WRITER_CHUNK_WRITER_H
#define WRITER_CHUNK_WRITER_H

#include "common/allocator/byte_stream.h"
#include "common/global.h"
#include "common/statistic.h"
#include "common/tsfile_common.h"
#include "page_writer.h"

namespace storage {

#define CW_DO_WRITE_FOR_TYPE()                                \
    {                                                         \
        int ret = common::E_OK;                               \
        if (UNLIKELY(timestamp_order_violated(timestamp))) {  \
            return common::E_OUT_OF_ORDER;                    \
        }                                                     \
        if (RET_FAIL(page_writer_.write(timestamp, value))) { \
            return ret;                                       \
        }                                                     \
        last_timestamp_ = timestamp;                          \
        has_last_timestamp_ = true;                           \
        if (RET_FAIL(seal_cur_page_if_full())) {              \
            return ret;                                       \
        }                                                     \
        return ret;                                           \
    }

class ChunkWriter {
   public:
    static const int32_t PAGES_DATA_PAGE_SIZE = 1024;

   public:
    ChunkWriter()
        : data_type_(common::VECTOR),
          page_writer_(),
          chunk_statistic_(nullptr),
          chunk_data_(PAGES_DATA_PAGE_SIZE, common::MOD_CW_PAGES_DATA),
          first_page_data_(),
          first_page_statistic_(nullptr),
          chunk_header_(),
          num_of_pages_(0) {}
    ~ChunkWriter() { destroy(); }
    int init(const common::ColumnSchema& col_schema);
    int init(const std::string& measurement_name, common::TSDataType data_type,
             common::TSEncoding encoding,
             common::CompressionType compression_type);
    void reset();
    void destroy();

    FORCE_INLINE int write(int64_t timestamp, bool value) {
        if (UNLIKELY(data_type_ != common::BOOLEAN)) {
            return common::E_TYPE_NOT_MATCH;
        }
        CW_DO_WRITE_FOR_TYPE();
    }
    FORCE_INLINE int write(int64_t timestamp, int32_t value) {
        if (UNLIKELY(data_type_ != common::INT32 &&
                     data_type_ != common::DATE)) {
            return common::E_TYPE_NOT_MATCH;
        }
        CW_DO_WRITE_FOR_TYPE();
    }
    FORCE_INLINE int write(int64_t timestamp, int64_t value) {
        if (UNLIKELY(data_type_ != common::INT64 &&
                     data_type_ != common::TIMESTAMP)) {
            return common::E_TYPE_NOT_MATCH;
        }
        CW_DO_WRITE_FOR_TYPE();
    }
    FORCE_INLINE int write(int64_t timestamp, float value) {
        if (UNLIKELY(data_type_ != common::FLOAT)) {
            return common::E_TYPE_NOT_MATCH;
        }
        CW_DO_WRITE_FOR_TYPE();
    }
    FORCE_INLINE int write(int64_t timestamp, double value) {
        if (UNLIKELY(data_type_ != common::DOUBLE)) {
            return common::E_TYPE_NOT_MATCH;
        }
        CW_DO_WRITE_FOR_TYPE();
    }
    FORCE_INLINE int write(int64_t timestamp, common::String value) {
        if (UNLIKELY(data_type_ != common::STRING &&
                     data_type_ != common::TEXT &&
                     data_type_ != common::BLOB)) {
            return common::E_TYPE_NOT_MATCH;
        }
        CW_DO_WRITE_FOR_TYPE();
    }

    template <typename T>
    int write_batch(const int64_t* timestamps, const T* values,
                    uint32_t count) {
        int ret = common::E_OK;
        if (count == 0) return ret;
        // Validate the whole batch before touching a page so an order
        // violation never leaves a partially written batch behind.
        if (RET_FAIL(check_batch_timestamp_order(timestamps, count))) {
            return ret;
        }
        uint32_t offset = 0;
        const uint32_t page_cap =
            common::g_config_value_.page_writer_max_point_num_;
        while (offset < count) {
            uint32_t cur_points = page_writer_.get_point_numer();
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
            if (RET_FAIL(page_writer_.write_batch(
                    timestamps + offset, values + offset, batch_size))) {
                return ret;
            }
            // Remember the last point appended; the page statistic is reset
            // on every page seal, so it cannot carry this across pages.
            last_timestamp_ = timestamps[offset + batch_size - 1];
            has_last_timestamp_ = true;
            offset += batch_size;
            if (RET_FAIL(seal_cur_page_if_full())) {
                return ret;
            }
        }
        return ret;
    }

    int write_string_batch(const int64_t* timestamps, const char* buffer,
                           const uint32_t* offsets, uint32_t start_idx,
                           uint32_t count) {
        int ret = common::E_OK;
        if (count == 0) return ret;
        // See write_batch: reject the whole batch before writing anything.
        if (RET_FAIL(check_batch_timestamp_order(timestamps, count))) {
            return ret;
        }
        uint32_t offset = 0;
        const uint32_t page_cap =
            common::g_config_value_.page_writer_max_point_num_;
        while (offset < count) {
            uint32_t cur_points = page_writer_.get_point_numer();
            if (cur_points >= page_cap) {
                if (RET_FAIL(seal_cur_page(false))) {
                    return ret;
                }
                cur_points = 0;
            }
            uint32_t page_remaining = page_cap - cur_points;
            uint32_t batch_size = std::min(count - offset, page_remaining);
            // TODO: for variable-length types (STRING/TEXT/BLOB), batch_size is
            // capped by row count alone; a single sub-batch can push the page
            // memory far past page_writer_max_memory_bytes_ before
            // seal_cur_page_if_full() runs.  Add byte-budget tracking here:
            // estimate bytes remaining in the current page and cap batch_size
            // so that one write cannot exceed the memory limit by more than one
            // value.
            if (RET_FAIL(page_writer_.write_string_batch(
                    timestamps + offset, buffer, offsets, start_idx + offset,
                    batch_size))) {
                return ret;
            }
            last_timestamp_ = timestamps[offset + batch_size - 1];
            has_last_timestamp_ = true;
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
    // True when appending `timestamp` to this chunk would violate the
    // configured order (strictly increasing by default, non-decreasing when
    // allow_non_decreasing_timestamps_ is enabled).  Unlike the per-page
    // statistic this state survives page seals and chunk flushes, so callers
    // can also pre-validate a multi-column row/tablet before writing any
    // column.
    FORCE_INLINE bool timestamp_order_violated(int64_t timestamp) const {
        return has_last_timestamp_ &&
               is_out_of_order(timestamp, last_timestamp_);
    }
    bool hasData() {
        return num_of_pages_ > 0 || (page_writer_.get_statistic() != nullptr &&
                                     page_writer_.get_statistic()->count_ > 0);
    }
    FORCE_INLINE int32_t num_of_pages() const { return num_of_pages_; }

    FORCE_INLINE bool is_full() const {
        // Currently, chunk will never full when flush memtable
        // This is also true in Java IoTDB.
        // In Java IoTDB, compaction may generate multi chunks (for reuse chunk
        // etc)
        return false;
    }

    int64_t estimate_max_series_mem_size();

   private:
    FORCE_INLINE static bool is_out_of_order(int64_t time, int64_t last_time) {
        return common::timestamp_out_of_order(time, last_time);
    }
    // Validates `count` timestamps both against the last timestamp already
    // held by this chunk and among themselves.
    FORCE_INLINE int check_batch_timestamp_order(const int64_t* timestamps,
                                                 uint32_t count) const {
        if (count == 0) {
            return common::E_OK;
        }
        if (timestamp_order_violated(timestamps[0])) {
            return common::E_OUT_OF_ORDER;
        }
        for (uint32_t i = 1; i < count; i++) {
            if (is_out_of_order(timestamps[i], timestamps[i - 1])) {
                return common::E_OUT_OF_ORDER;
            }
        }
        return common::E_OK;
    }
    FORCE_INLINE bool is_cur_page_full() const {
        // FIXME
        return (page_writer_.get_point_numer() >=
                common::g_config_value_.page_writer_max_point_num_) ||
               (page_writer_.get_page_memory_size() >=
                common::g_config_value_.page_writer_max_memory_bytes_);
    }
    FORCE_INLINE int seal_cur_page_if_full() {
        if (UNLIKELY(is_cur_page_full())) {
            return seal_cur_page(false);
        }
        return common::E_OK;
    }
    FORCE_INLINE void free_first_writer_data() {
        // free memory
        first_page_data_.destroy();
        first_page_statistic_->reset();
    }
    int seal_cur_page(bool end_chunk);
    void save_first_page_data(PageWriter& first_page_writer);
    int write_first_page_data(common::ByteStream& pages_data,
                              bool with_statistic = true);

   private:
    common::TSDataType data_type_;
    PageWriter page_writer_;
    Statistic* chunk_statistic_;
    common::ByteStream chunk_data_{common::MOD_CW_PAGES_DATA};

    // to save first page data
    PageData first_page_data_;
    Statistic* first_page_statistic_;

    ChunkHeader chunk_header_;
    int32_t num_of_pages_;
    // Last timestamp appended to this chunk.  Kept across page seals (the
    // PageWriter statistic is reset per page) and across chunk flushes
    // (reset()), so ordering is enforced for the whole series in this writer.
    int64_t last_timestamp_ = 0;
    bool has_last_timestamp_ = false;
};

}  // end namespace storage

#endif  // WRITER_CHUNK_WRITER_H
