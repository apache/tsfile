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
#ifndef WRITER_PAGE_VALUE_WRITER_H
#define WRITER_PAGE_VALUE_WRITER_H

#include <vector>

#include "common/allocator/byte_stream.h"
#include "common/container/bit_map.h"
#include "common/statistic.h"
#include "compress/compressor.h"
#include "encoding/encoder.h"
#include "utils/db_utils.h"

namespace storage {

struct MeasurementSchema;

struct ValuePageData {
    uint32_t col_notnull_bitmap_buf_size_;
    uint32_t value_buf_size_;
    uint32_t uncompressed_size_;
    uint32_t compressed_size_;
    char* uncompressed_buf_;
    char* compressed_buf_;
    Compressor* compressor_;

    ValuePageData()
        : col_notnull_bitmap_buf_size_(0),
          value_buf_size_(0),
          uncompressed_size_(0),
          compressed_size_(0),
          uncompressed_buf_(nullptr),
          compressed_buf_(nullptr),
          compressor_(nullptr) {}
    int init(common::ByteStream& col_notnull_bitmap_bs,
             common::ByteStream& value_bs, Compressor* compressor,
             uint32_t size);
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

#define VPW_DO_WRITE_FOR_TYPE(ISNULL)                                     \
    {                                                                     \
        int ret = common::E_OK;                                           \
        if ((size_ / 8) + 1 > col_notnull_bitmap_.size()) {               \
            col_notnull_bitmap_.push_back(0);                             \
        }                                                                 \
        if (!ISNULL) {                                                    \
            col_notnull_bitmap_[size_ / 8] |= (MASK >> (size_ % 8));      \
        }                                                                 \
        size_++;                                                          \
        if (ISNULL) {                                                     \
            return ret;                                                   \
        }                                                                 \
        if (RET_FAIL(value_encoder_->encode(value, value_out_stream_))) { \
        } else {                                                          \
            statistic_->update(timestamp, value);                         \
        }                                                                 \
        return ret;                                                       \
    }

class ValuePageWriter {
   public:
    ValuePageWriter()
        : data_type_(common::VECTOR),
          value_encoder_(nullptr),
          statistic_(nullptr),
          col_notnull_bitmap_out_stream_(OUT_STREAM_PAGE_SIZE,
                                         common::MOD_PAGE_WRITER_OUTPUT_STREAM),
          value_out_stream_(OUT_STREAM_PAGE_SIZE,
                            common::MOD_PAGE_WRITER_OUTPUT_STREAM),
          cur_page_data_(),
          compressor_(nullptr),
          is_inited_(false),
          col_notnull_bitmap_(),
          size_(0) {}
    ~ValuePageWriter() { destroy(); }
    int init(common::TSDataType data_type, common::TSEncoding encoding,
             common::CompressionType compression);
    int init(const MeasurementSchema& schema);
    void reset();
    void destroy();

    FORCE_INLINE int write(int64_t timestamp, bool value, bool isnull) {
        if (UNLIKELY(data_type_ != common::BOOLEAN)) {
            return common::E_TYPE_NOT_MATCH;
        }
        VPW_DO_WRITE_FOR_TYPE(isnull);
    }

    FORCE_INLINE int write(int64_t timestamp, int32_t value, bool isnull) {
        if (UNLIKELY(data_type_ != common::INT32 &&
                     data_type_ != common::DATE)) {
            return common::E_TYPE_NOT_MATCH;
        }
        VPW_DO_WRITE_FOR_TYPE(isnull);
    }

    FORCE_INLINE int write(int64_t timestamp, int64_t value, bool isnull) {
        if (UNLIKELY(data_type_ != common::INT64 &&
                     data_type_ != common::TIMESTAMP)) {
            return common::E_TYPE_NOT_MATCH;
        }
        VPW_DO_WRITE_FOR_TYPE(isnull);
    }

    FORCE_INLINE int write(int64_t timestamp, float value, bool isnull) {
        if (UNLIKELY(data_type_ != common::FLOAT)) {
            return common::E_TYPE_NOT_MATCH;
        }
        VPW_DO_WRITE_FOR_TYPE(isnull);
    }

    FORCE_INLINE int write(int64_t timestamp, double value, bool isnull) {
        if (UNLIKELY(data_type_ != common::DOUBLE)) {
            return common::E_TYPE_NOT_MATCH;
        }
        VPW_DO_WRITE_FOR_TYPE(isnull);
    }

    FORCE_INLINE int write(int64_t timestamp, common::String value,
                           bool isnull) {
        if (UNLIKELY(data_type_ != common::STRING &&
                     data_type_ != common::TEXT &&
                     data_type_ != common::BLOB)) {
            return common::E_TYPE_NOT_MATCH;
        }
        VPW_DO_WRITE_FOR_TYPE(isnull);
    }

    // Batch write for aligned/table model.
    // In the tablet bitmap: bit=1 means null, bit=0 means not null.
    // In VPW_DO_WRITE_FOR_TYPE: ISNULL=true skips encoding.
    // So: tablet bitmap.test(r)=true -> isnull=true (null value)
    //     tablet bitmap.test(r)=false -> isnull=false (valid value)
    template <typename T>
    int write_batch(const int64_t* timestamps, const T* values,
                    const common::BitMap& col_notnull_bitmap,
                    uint32_t start_idx, uint32_t count) {
        int ret = common::E_OK;
        if (count == 0) return ret;

        // Encode first and commit size_ / col_notnull_bitmap_ only after all
        // of it succeeds, so that a failed encode does not leave the page
        // claiming rows that value_out_stream_ does not hold.
        //
        // Scan the null bitmap one byte (8 rows) at a time. Rows of bytes
        // without nulls accumulate into a run that is encoded with one
        // encode_batch call; rows of other bytes are encoded one by one.
        auto& bitmap = const_cast<common::BitMap&>(col_notnull_bitmap);
        const uint8_t* null_bytes =
            reinterpret_cast<const uint8_t*>(bitmap.get_bitmap());
        const uint32_t end = start_idx + count;
        uint32_t run_start = start_idx;
        uint32_t row = start_idx;
        while (row < end) {
            const uint32_t byte_end = std::min(end, (row | 7) + 1);
            // The bits of this byte that belong to the slice.
            const uint32_t mask = ((1u << (byte_end - row)) - 1) << (row & 7);
            const uint32_t nulls = null_bytes[row >> 3] & mask;
            if (nulls == 0) {
                row = byte_end;
                continue;
            }
            if (RET_FAIL(
                    encode_run(timestamps, values, run_start, row, false))) {
                return ret;
            }
            if (nulls != mask) {
                for (; row < byte_end; row++) {
                    if (nulls & (1u << (row & 7))) continue;
                    if (RET_FAIL(value_encoder_->encode(values[row],
                                                        value_out_stream_))) {
                        return ret;
                    }
                    statistic_->update(timestamps[row], values[row]);
                }
            }
            row = byte_end;
            run_start = row;
        }
        if (RET_FAIL(encode_run(timestamps, values, run_start, end,
                                run_start == start_idx))) {
            return ret;
        }

        // Commit size_ + page bitmap now that all encoding succeeded.
        for (uint32_t i = 0; i < count; i++) {
            uint32_t row = start_idx + i;
            if ((size_ / 8) + 1 > col_notnull_bitmap_.size()) {
                col_notnull_bitmap_.push_back(0);
            }
            if (!const_cast<common::BitMap&>(col_notnull_bitmap).test(row)) {
                col_notnull_bitmap_[size_ / 8] |= (MASK >> (size_ % 8));
            }
            size_++;
        }
        return ret;
    }

    // Batch write strings from Arrow-style offset+buffer layout with null
    // bitmap.  See write_batch above for the encode-before-commit rationale.
    int write_string_batch(const int64_t* timestamps, const char* buffer,
                           const uint32_t* offsets,
                           const common::BitMap& col_notnull_bitmap,
                           uint32_t start_idx, uint32_t count) {
        int ret = common::E_OK;
        if (count == 0) return ret;

        // Count valid rows up-front without mutating size_ / page bitmap.
        uint32_t valid_count = 0;
        for (uint32_t i = 0; i < count; i++) {
            uint32_t row = start_idx + i;
            if (!const_cast<common::BitMap&>(col_notnull_bitmap).test(row)) {
                valid_count++;
            }
        }

        if (valid_count == 0) {
            // Advance size_ so the trailing null rows still count.
            for (uint32_t i = 0; i < count; i++) {
                if ((size_ / 8) + 1 > col_notnull_bitmap_.size()) {
                    col_notnull_bitmap_.push_back(0);
                }
                size_++;
            }
            return ret;
        }

        // Phase 2: encode non-null strings (no page-state mutation yet).
        if (valid_count == count) {
            // All valid — batch encode directly
            if (RET_FAIL(value_encoder_->encode_string_batch(
                    buffer, offsets, start_idx, count, value_out_stream_))) {
                return ret;
            }
        } else {
            // Mixed — encode only non-null strings one by one
            for (uint32_t i = 0; i < count; i++) {
                uint32_t row = start_idx + i;
                if (!const_cast<common::BitMap&>(col_notnull_bitmap)
                         .test(row)) {
                    uint32_t len = offsets[row + 1] - offsets[row];
                    common::String val(buffer + offsets[row], len);
                    if (RET_FAIL(
                            value_encoder_->encode(val, value_out_stream_))) {
                        return ret;
                    }
                }
            }
        }

        // Phase 3: update statistics for non-null rows.
        for (uint32_t i = 0; i < count; i++) {
            uint32_t row = start_idx + i;
            if (!const_cast<common::BitMap&>(col_notnull_bitmap).test(row)) {
                uint32_t len = offsets[row + 1] - offsets[row];
                common::String val(buffer + offsets[row], len);
                statistic_->update(timestamps[row], val);
            }
        }

        // Phase 4: commit page-level state (bitmap + size_) only after the
        // encoder calls all succeeded.
        for (uint32_t i = 0; i < count; i++) {
            uint32_t row = start_idx + i;
            if ((size_ / 8) + 1 > col_notnull_bitmap_.size()) {
                col_notnull_bitmap_.push_back(0);
            }
            if (!const_cast<common::BitMap&>(col_notnull_bitmap).test(row)) {
                col_notnull_bitmap_[size_ / 8] |= (MASK >> (size_ % 8));
            }
            size_++;
        }
        return ret;
    }

    // Rows in the current page including NULLs (NULLs advance size_ but not
    // statistic_->count_).  This is the count the page-seal logic uses so
    // value-column page boundaries stay aligned with the time column.
    FORCE_INLINE uint32_t get_point_numer() const { return size_; }
    FORCE_INLINE uint32_t get_col_notnull_bitmap_out_stream_size() const {
        return col_notnull_bitmap_out_stream_.total_size();
    }
    // Logical bytes written — used by the page-seal-when-full heuristic.
    // Memory-pressure accounting uses estimate_max_mem_size() below, which
    // counts the real 64 KiB-page footprint.
    FORCE_INLINE uint32_t get_page_memory_size() const {
        return col_notnull_bitmap_out_stream_.total_size() +
               value_out_stream_.total_size();
    }
    /**
     * calculate max possible memory size it occupies, including time
     * outputStream and value outputStream, because size outputStream is never
     * used until flushing.
     *
     * Reports the *allocated* stream footprint — see PageWriter::
     * estimate_max_mem_size for rationale.
     *
     * @return allocated size in time, value and outputStream
     */
    FORCE_INLINE uint32_t estimate_max_mem_size() const {
        return sizeof(int32_t) + 1 +
               static_cast<uint32_t>(
                   col_notnull_bitmap_out_stream_.allocated_bytes() +
                   value_out_stream_.allocated_bytes()) +
               value_encoder_->get_max_byte_size();
    }
    /**
     * Append `count` all-NULL rows to the current page: one zero bit per row
     * in the not-null bitmap, no value bytes, no statistic update.
     *
     * Used to keep a value column row-aligned with the time column when a row
     * carries no value for that column.  The null bit has to be recorded for
     * that row, otherwise the column's bitmap would start at the wrong row
     * index and every later value would be paired with the wrong timestamp on
     * read.
     */
    int write_null_rows(uint32_t count) {
        for (uint32_t i = 0; i < count; i++) {
            if ((size_ / 8) + 1 > col_notnull_bitmap_.size()) {
                col_notnull_bitmap_.push_back(0);
            }
            size_++;
        }
        return common::E_OK;
    }

    int write_to_chunk(common::ByteStream& pages_data, bool write_header,
                       bool write_statistic, bool write_data_to_chunk_data);
    FORCE_INLINE common::ByteStream& get_col_notnull_bitmap_data() {
        return col_notnull_bitmap_out_stream_;
    }
    FORCE_INLINE common::ByteStream& get_value_data() {
        return value_out_stream_;
    }
    FORCE_INLINE Statistic* get_statistic() { return statistic_; }
    ValuePageData get_cur_page_data() { return cur_page_data_; }
    // Transfer ownership of cur_page_data_'s heap buffers (uncompressed_buf_
    // and compressed_buf_) out of this writer. Callers use this together with
    // get_cur_page_data() to keep a long-lived copy of the data (e.g. as the
    // first-page snapshot) without leaving an alias here that would cause a
    // double free on destroy.
    void release_cur_page_data() {
        cur_page_data_.uncompressed_buf_ = nullptr;
        cur_page_data_.compressed_buf_ = nullptr;
    }
    void destroy_page_data() { cur_page_data_.destroy(); }

   private:
    FORCE_INLINE int prepare_end_page() {
        int ret = common::E_OK;
        if (RET_FAIL(value_encoder_->flush(value_out_stream_))) {
        }
        for (auto col_notnull_bitmap_byte : col_notnull_bitmap_) {
            col_notnull_bitmap_out_stream_.write_buf(&col_notnull_bitmap_byte,
                                                     1);
        }
        return ret;
    }
    int copy_page_data_to(common::ByteStream& my_page_data,
                          common::ByteStream& pages_data);

   private:
    static const uint32_t OUT_STREAM_PAGE_SIZE = 1024;

   private:
    // Encode the non-null rows [begin, end) with one batch call.
    template <typename T>
    int encode_run(const int64_t* timestamps, const T* values, uint32_t begin,
                   uint32_t end, bool whole_slice) {
        int ret = common::E_OK;
        if (begin == end) return ret;
        if (RET_FAIL(value_encoder_->encode_batch(values + begin, end - begin,
                                                  value_out_stream_))) {
            return ret;
        }
        if (whole_slice) {
            statistic_->update_batch(timestamps + begin, values + begin,
                                     end - begin);
        } else {
            // Row by row, so floating-point sum order and NaN handling are
            // the same as for single writes.
            for (uint32_t row = begin; row < end; row++) {
                statistic_->update(timestamps[row], values[row]);
            }
        }
        return ret;
    }

   private:
    common::TSDataType data_type_;
    Encoder* value_encoder_;
    Statistic* statistic_;
    common::ByteStream col_notnull_bitmap_out_stream_{
        common::MOD_PAGE_WRITER_OUTPUT_STREAM};
    common::ByteStream value_out_stream_{common::MOD_PAGE_WRITER_OUTPUT_STREAM};
    ValuePageData cur_page_data_;
    Compressor* compressor_;
    bool is_inited_;
    std::vector<uint8_t> col_notnull_bitmap_;
    uint32_t size_;

    static TSFILE_API uint32_t MASK;
};

}  // end namespace storage

#endif  // WRITER_PAGE_VALUE_WRITER_H
