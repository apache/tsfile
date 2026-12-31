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

#ifndef ENCODING_INT32RLE_ENCODER_H
#define ENCODING_INT32RLE_ENCODER_H

#include <vector>

#include "common/allocator/alloc_base.h"
#include "encoder.h"
#include "encoding/encode_utils.h"
#include "encoding/int32_packer.h"
#include "utils/errno_define.h"

namespace storage {

class Int32RleEncoder : public Encoder {
   private:
    int bitpacked_group_count_;
    int num_buffered_values_;
    int bit_width_;
    Int32Packer packer_;
    common::ByteStream byte_cache_{common::MOD_ENCODER_OBJ};
    std::vector<int32_t> values_;  // all data tobe encoded
    int32_t buffered_values_[8];   // encode each 8 values
    std::vector<unsigned char> bytes_buffer_;

   public:
    // BitPackEncoder() :byte_cache_(1024,common::MOD_ENCODER_OBJ){}
    Int32RleEncoder()
        : bitpacked_group_count_(0),
          num_buffered_values_(0),
          bit_width_(0),
          packer_(1),
          byte_cache_(1024, common::MOD_ENCODER_OBJ) {}
    ~Int32RleEncoder() override { destroy(); }

    using Encoder::encode_batch;

    int encode(bool value, common::ByteStream& out_stream) override {
        int32_t bool_value = value == true ? 1 : 0;
        return encode(bool_value, out_stream);
    }
    int encode(float value, common::ByteStream& out_stream) override {
        return common::E_TYPE_NOT_MATCH;
    }
    int encode(double value, common::ByteStream& out_stream) override {
        return common::E_TYPE_NOT_MATCH;
    }
    int encode(common::String value, common::ByteStream& out_stream) override {
        return common::E_TYPE_NOT_MATCH;
    }

    void init() { reset(); }

    void destroy() override {}

    void reset() override {
        num_buffered_values_ = 0;
        bitpacked_group_count_ = 0;
        bit_width_ = 0;
        bytes_buffer_.clear();
        byte_cache_.reset();
        values_.clear();
        memset(buffered_values_, 0, sizeof(buffered_values_));
    }

    FORCE_INLINE int encode(int64_t value, common::ByteStream& out) override {
        return common::E_TYPE_NOT_MATCH;
    }

    FORCE_INLINE int encode(int32_t value, common::ByteStream& out) override {
        values_.push_back(value);
        // The current_bit_width must be at least 1, even if value is 0.
        int current_bit_width =
            std::max(1, 32 - number_of_leading_zeros(value));
        if (current_bit_width > bit_width_) {
            bit_width_ = current_bit_width;
        }
        return common::E_OK;
    }

    int encode_batch(const int32_t* values, uint32_t count,
                     common::ByteStream& out) override {
        if (count == 0) return common::E_OK;
        if (UNLIKELY(values == nullptr)) return common::E_INVALID_ARG;
        values_.reserve(values_.size() + count);
        uint32_t or_acc = 0;
        for (uint32_t i = 0; i < count; ++i) {
            const int32_t v = values[i];
            values_.push_back(v);
            or_acc |= static_cast<uint32_t>(v);
        }
        int current_bit_width = std::max(
            1, 32 - number_of_leading_zeros(static_cast<int32_t>(or_acc)));
        if (current_bit_width > bit_width_) {
            bit_width_ = current_bit_width;
        }
        return common::E_OK;
    }

    int flush(common::ByteStream& out) override {
        int ret = rle_detail::flush_bitpacked_runs(
            values_, bit_width_, packer_, buffered_values_, bytes_buffer_,
            byte_cache_, out);
        reset();
        return ret;
    }

    int get_max_byte_size() override {
        if (values_.empty()) {
            return 0;
        }
        int totalValues = values_.size();
        int fullGroups = totalValues / 8;
        int remainingValues = totalValues % 8;
        int bytesPerGroup = (bit_width_ * 8 + 7) / 8;
        int maxSize = 0;
        maxSize += fullGroups * bytesPerGroup;
        if (remainingValues > 0) {
            maxSize += bytesPerGroup;
        }

        // Add additional bytes, because each bitpack group has a header of 1
        // byte and a tail of 1 byte.
        maxSize += fullGroups * (1 + 1) + (remainingValues > 0 ? (1 + 1) : 0);
        return maxSize;
    }
};

}  // end namespace storage
#endif  // ENCODING_BITPACK_ENCODER_H
