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

#ifndef WRITER_CHUNK_VALUE_WRITER_H
#define WRITER_CHUNK_VALUE_WRITER_H

#include "common/allocator/byte_stream.h"
#include "common/global.h"
#include "common/statistic.h"
#include "common/tsfile_common.h"
#include "value_page_writer.h"

namespace storage {

struct MeasurementSchema;

#define VCW_DO_WRITE_FOR_TYPE(ISNULL)                                       \
    {                                                                       \
        int ret = common::E_OK;                                             \
        if (enable_page_seal_if_full_ &&                                    \
            RET_FAIL(prepare_first_page_statistic())) {                     \
            return ret;                                                     \
        }                                                                   \
        if (RET_FAIL(value_page_writer_.write(timestamp, value, ISNULL))) { \
            return ret;                                                     \
        }                                                                   \
        if (RET_FAIL(seal_cur_page_if_full())) {                            \
            return ret;                                                     \
        }                                                                   \
        return ret;                                                         \
    }

class ValueChunkWriter {
   public:
    static const int32_t PAGES_DATA_PAGE_SIZE = 1024;

   public:
    ValueChunkWriter()
        : data_type_(common::VECTOR),
          value_page_writer_(),
          chunk_statistic_(nullptr),
          chunk_data_(PAGES_DATA_PAGE_SIZE, common::MOD_CW_PAGES_DATA),
          first_page_data_(),
          first_page_statistic_(nullptr),
          chunk_header_(),
          num_of_pages_(0) {}
    ~ValueChunkWriter() { destroy(); }
    int init(const common::ColumnSchema& col_schema);
    int init(const std::string& measurement_name, common::TSDataType data_type,
             common::TSEncoding encoding,
             common::CompressionType compression_type);
    int init(const MeasurementSchema& schema);
    void reset();
    void destroy();

    FORCE_INLINE int write(int64_t timestamp, bool value, bool isnull) {
        if (UNLIKELY(data_type_ != common::BOOLEAN)) {
            return common::E_TYPE_NOT_MATCH;
        }
        VCW_DO_WRITE_FOR_TYPE(isnull);
    }

    FORCE_INLINE int write(int64_t timestamp, int32_t value, bool isnull) {
        if (UNLIKELY(data_type_ != common::INT32 &&
                     data_type_ != common::DATE)) {
            return common::E_TYPE_NOT_MATCH;
        }
        VCW_DO_WRITE_FOR_TYPE(isnull);
    }

    FORCE_INLINE int write(int64_t timestamp, int64_t value, bool isnull) {
        if (UNLIKELY(data_type_ != common::INT64 &&
                     data_type_ != common::TIMESTAMP)) {
            return common::E_TYPE_NOT_MATCH;
        }
        VCW_DO_WRITE_FOR_TYPE(isnull);
    }

    FORCE_INLINE int write(int64_t timestamp, float value, bool isnull) {
        if (UNLIKELY(data_type_ != common::FLOAT)) {
            return common::E_TYPE_NOT_MATCH;
        }
        VCW_DO_WRITE_FOR_TYPE(isnull);
    }

    FORCE_INLINE int write(int64_t timestamp, double value, bool isnull) {
        if (UNLIKELY(data_type_ != common::DOUBLE)) {
            return common::E_TYPE_NOT_MATCH;
        }
        VCW_DO_WRITE_FOR_TYPE(isnull);
    }

    FORCE_INLINE int write(int64_t timestamp, common::String value,
                           bool isnull) {
        if (UNLIKELY(data_type_ != common::STRING &&
                     data_type_ != common::TEXT &&
                     data_type_ != common::BLOB)) {
            return common::E_TYPE_NOT_MATCH;
        }
        VCW_DO_WRITE_FOR_TYPE(isnull);
    }

    template <typename T>
    int write_batch(const int64_t* timestamps, const T* values,
                    const common::BitMap& col_notnull_bitmap,
                    uint32_t start_idx, uint32_t count) {
        int ret = common::E_OK;
        // Batches can seal at a page boundary even with auto-seal disabled.
        if (count != 0 && RET_FAIL(prepare_first_page_statistic())) {
            return ret;
        }
        uint32_t offset = 0;
        const uint32_t page_cap =
            common::g_config_value_.page_writer_max_point_num_;
        while (offset < count) {
            uint32_t cur_points = value_page_writer_.get_point_numer();
            // get_point_numer() now returns size_ (rows including nulls and
            // the just-written batch), so it can momentarily exceed page_cap;
            // seal whenever we are at or past the cap to avoid uint32 wrap.
            if (cur_points >= page_cap) {
                if (RET_FAIL(seal_cur_page(false))) {
                    return ret;
                }
                cur_points = 0;
            }
            uint32_t page_remaining = page_cap - cur_points;
            uint32_t batch_size = std::min(count - offset, page_remaining);
            if (RET_FAIL(value_page_writer_.write_batch(
                    timestamps, values, col_notnull_bitmap, start_idx + offset,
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

    int write_string_batch(const int64_t* timestamps, const char* buffer,
                           const uint32_t* offsets,
                           const common::BitMap& col_notnull_bitmap,
                           uint32_t start_idx, uint32_t count) {
        int ret = common::E_OK;
        if (count != 0 && RET_FAIL(prepare_first_page_statistic())) {
            return ret;
        }
        uint32_t offset = 0;
        const uint32_t page_cap =
            common::g_config_value_.page_writer_max_point_num_;
        while (offset < count) {
            uint32_t cur_points = value_page_writer_.get_point_numer();
            if (cur_points >= page_cap) {
                if (RET_FAIL(seal_cur_page(false))) {
                    return ret;
                }
                cur_points = 0;
            }
            uint32_t page_remaining = page_cap - cur_points;
            uint32_t batch_size = std::min(count - offset, page_remaining);
            if (RET_FAIL(value_page_writer_.write_string_batch(
                    timestamps, buffer, offsets, col_notnull_bitmap,
                    start_idx + offset, batch_size))) {
                return ret;
            }
            offset += batch_size;
            if (RET_FAIL(seal_cur_page_if_full())) {
                return ret;
            }
        }
        return ret;
    }

    /**
     * Advance this column by `count` all-NULL rows.
     *
     * Aligned chunk groups keep every value column row-aligned with the time
     * column, so a column whose row has no value still has to consume one row
     * (with a null bit) for that timestamp.  Page boundaries follow the same
     * `page_writer_max_point_num_` rule as write_batch() so the page lists of
     * the time column and of every value column stay in step.
     */
    int write_null_batch(uint32_t count) {
        int ret = common::E_OK;
        if (count != 0 && RET_FAIL(prepare_first_page_statistic())) {
            return ret;
        }
        uint32_t offset = 0;
        const uint32_t page_cap =
            common::g_config_value_.page_writer_max_point_num_;
        while (offset < count) {
            uint32_t cur_points = value_page_writer_.get_point_numer();
            if (cur_points >= page_cap) {
                if (RET_FAIL(seal_cur_page(false))) {
                    return ret;
                }
                cur_points = 0;
            }
            uint32_t batch_size =
                std::min(count - offset, page_cap - cur_points);
            if (RET_FAIL(value_page_writer_.write_null_rows(batch_size))) {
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

    int64_t estimate_max_series_mem_size();

    bool hasData();

    /** True if the current (unsealed) page has at least one write
     *  (including NULLs). */
    bool has_current_page_data() const {
        return value_page_writer_.get_point_numer() > 0;
    }

    FORCE_INLINE uint32_t get_point_numer() const {
        return value_page_writer_.get_point_numer();
    }

    // Prepare the value column before the aligned writer advances time.
    int prepare_first_page_statistic() {
        if (num_of_pages_ != 0 || first_page_statistic_ != nullptr) {
            return common::E_OK;
        }
        return StatisticFactory::alloc_statistic(data_type_,
                                                 first_page_statistic_);
    }

    /** Force seal the current page. */
    int seal_current_page() { return seal_cur_page(false); }

    // Allow disabling the automatic page-size/point-number check so the
    // caller can seal pages at chosen boundaries.
    FORCE_INLINE void set_enable_page_seal_if_full(bool enable) {
        enable_page_seal_if_full_ = enable;
    }

   private:
    FORCE_INLINE bool is_cur_page_full() const {
        // FIXME
        return (value_page_writer_.get_point_numer() >=
                common::g_config_value_.page_writer_max_point_num_) ||
               (value_page_writer_.get_page_memory_size() >=
                common::g_config_value_.page_writer_max_memory_bytes_);
    }
    FORCE_INLINE int seal_cur_page_if_full() {
        if (UNLIKELY(!enable_page_seal_if_full_)) {
            return common::E_OK;
        }
        if (UNLIKELY(is_cur_page_full())) {
            return seal_cur_page(false);
        }
        return common::E_OK;
    }
    FORCE_INLINE void free_first_writer_data() {
        first_page_data_.destroy();
        if (first_page_statistic_ != nullptr) {
            StatisticFactory::free(first_page_statistic_);
            first_page_statistic_ = nullptr;
        }
    }
    int seal_cur_page(bool end_chunk);
    void save_first_page_data(ValuePageWriter& first_page_writer);
    int write_first_page_data(common::ByteStream& pages_data,
                              bool with_statistic = true);

   private:
    common::TSDataType data_type_;
    ValuePageWriter value_page_writer_;
    Statistic* chunk_statistic_;
    common::ByteStream chunk_data_{common::MOD_CW_PAGES_DATA};

    // to save first page data
    ValuePageData first_page_data_;
    Statistic* first_page_statistic_;

    ChunkHeader chunk_header_;
    int32_t num_of_pages_;
    bool enable_page_seal_if_full_ = true;
};

}  // end namespace storage

#endif  // WRITER_CHUNK_WRITER_H
