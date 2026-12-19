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

#ifndef FLOAT_SPRINTZ_DECODER_H
#define FLOAT_SPRINTZ_DECODER_H

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <string>
#include <vector>

#include "common/allocator/byte_stream.h"
#include "encoding/fire.h"
#include "gorilla_decoder.h"
#include "int32_packer.h"
#include "sprintz_decoder.h"

namespace storage {

class FloatSprintzDecoder : public SprintzDecoder {
   public:
    FloatSprintzDecoder()
        : pre_value_(0),
          current_value_(0.0f),
          current_buffer_(block_size_ + 1),
          convert_buffer_(block_size_),
          packer_(0),
          pack_buf_(block_size_ * sizeof(int32_t) + 8, 0),
          fire_pred_(2),
          predict_scheme_("fire") {
        SprintzDecoder::reset();
        std::fill(current_buffer_.begin(), current_buffer_.end(), 0.0f);
        std::fill(convert_buffer_.begin(), convert_buffer_.end(), 0);
        fire_pred_.reset();
    }

    ~FloatSprintzDecoder() override = default;

    void set_predict_method(const std::string& method) {
        predict_scheme_ = method;
    }

    int read_boolean(bool& ret_value, common::ByteStream& in) override {
        return common::E_TYPE_NOT_MATCH;
    }
    int read_int32(int32_t& ret_value, common::ByteStream& in) override {
        return common::E_TYPE_NOT_MATCH;
    }
    int read_int64(int64_t& ret_value, common::ByteStream& in) override {
        return common::E_TYPE_NOT_MATCH;
    }
    int read_double(double& ret_value, common::ByteStream& in) override {
        return common::E_TYPE_NOT_MATCH;
    }
    int read_String(common::String& ret_value, common::PageArena& pa,
                    common::ByteStream& in) override {
        return common::E_TYPE_NOT_MATCH;
    }

    int skip_float(int count, int& skipped, common::ByteStream& in) override {
        return batch_skip(count, skipped, in, false, sizeof(uint32_t) + 1);
    }

    void reset() override {
        SprintzDecoder::reset();
        pre_value_ = 0;
        current_value_ = 0.0f;
        current_count_ = 0;
        decode_size_ = 0;
        is_block_read_ = false;
        std::fill(current_buffer_.begin(), current_buffer_.end(), 0.0f);
        std::fill(convert_buffer_.begin(), convert_buffer_.end(), 0);
        fire_pred_.reset();
    }

    bool has_remaining(const common::ByteStream& input) override {
        size_t min_length = sizeof(uint32_t) + 1;
        return (is_block_read_ && current_count_ < decode_size_) ||
               input.remaining_size() >= min_length;
    }

    int read_float(float& ret_value, common::ByteStream& input) override {
        int ret = common::E_OK;
        if (!is_block_read_) {
            if (RET_FAIL(decode_block(input))) {
                return ret;
            }
        }
        ret_value = current_buffer_[current_count_++];
        if (current_count_ == decode_size_) {
            is_block_read_ = false;
            current_count_ = 0;
        }
        return ret;
    }

    int read_batch_float(float* out, int capacity, int& actual,
                         common::ByteStream& in) override {
        // has_remaining() compares current_count_ against decode_size_, so a
        // pending block is readable to its end and needs no data gate.
        return batch_read(out, capacity, actual, current_buffer_.data(), in,
                          false, sizeof(uint32_t) + 1);
    }

   protected:
    bool try_skip_block(common::ByteStream& in, bool gate_tail,
                        uint64_t min_block_bytes) override {
        return try_skip_regular_block(in, gate_tail, min_block_bytes, 32,
                                      sizeof(float), false, predict_scheme_);
    }

    int decode_block(common::ByteStream& input) override {
        // read header bitWidth
        int ret = common::E_OK;
        uint8_t byte;
        uint32_t bit_width = 0, read_len = 0;
        ret = input.read_buf(&byte, 1, read_len);
        if (ret != common::E_OK || read_len != 1) {
            return common::E_DECODE_ERR;
        }
        bit_width |= static_cast<uint32_t>(byte);
        bit_width_ = static_cast<int32_t>(bit_width);

        if ((bit_width_ & (1 << 7)) != 0) {
            // A special block stores its value count in the low 7 bits of the
            // header byte. Encoders write 1..block_size; any other count
            // would either index past current_buffer_ (block_size_ + 1
            // entries) or describe a block no encoder can produce.
            decode_size_ = bit_width_ & ~(1 << 7);
            if (decode_size_ == 0 || decode_size_ > block_size_) {
                return common::E_TSFILE_CORRUPTED;
            }
            FloatGorillaDecoder decoder;
            for (int i = 0; i < decode_size_; ++i) {
                if (RET_FAIL(decoder.read_float(current_buffer_[i], input))) {
                    return ret;
                }
            }
        } else {
            if (bit_width_ > 32) {
                // Int32Packer supports at most 32 bits per value; the header
                // byte is not otherwise validated.
                return common::E_DECODE_ERR;
            }
            // packed block
            decode_size_ = block_size_ + 1;
            common::SerializationUtil::read_float(pre_value_, input);
            current_buffer_[0] = pre_value_;
            // read packed data
            uint32_t read_len = 0;
            input.read_buf(reinterpret_cast<char*>(pack_buf_.data()),
                           bit_width_, read_len);
            // The SIMD unpack gathers 8 bytes per value and may read up to 7
            // bytes past the packed group. Zero everything the read did not
            // fill so a reused buffer never carries a previous block's bytes
            // into the padding or into a short read's tail.
            if (read_len < pack_buf_.size()) {
                std::memset(pack_buf_.data() + read_len, 0,
                            pack_buf_.size() - read_len);
            }
            packer_.set_width(bit_width_);
            packer_.unpack_8values(pack_buf_.data(), 0, convert_buffer_.data());
            ret = recalculate();
        }
        is_block_read_ = true;
        return ret;
    }

    int recalculate() override {
        int ret = common::E_OK;
        for (int i = 0; i < block_size_; ++i) {
            // Mapped residuals use the full unsigned range; undo the
            // mapping without signed overflow.
            uint32_t v = static_cast<uint32_t>(convert_buffer_[i]);
            convert_buffer_[i] = (v % 2 == 0)
                                     ? static_cast<int32_t>(uint32_t(0) - v / 2)
                                     : static_cast<int32_t>(v / 2 + 1);
        }

        const int32_t base_bits =
            common::float_to_int_canonical(current_buffer_[0]);
        if (predict_scheme_ == "delta") {
            // Java: convertBuffer[0] = convertBuffer[0] +
            // Float.floatToIntBits(preValue);
            int32_t corrected0 =
                static_cast<int32_t>(static_cast<uint32_t>(convert_buffer_[0]) +
                                     static_cast<uint32_t>(base_bits));
            convert_buffer_[0] = corrected0;
            // Java: currentBuffer[1] = Float.intBitsToFloat(convertBuffer[0]);
            float f0;
            std::memcpy(&f0, &corrected0, sizeof(corrected0));
            current_buffer_[1] = f0;

            for (int i = 1; i < block_size_; ++i) {
                // Java: convertBuffer[i] += convertBuffer[i - 1];
                convert_buffer_[i] = static_cast<int32_t>(
                    static_cast<uint32_t>(convert_buffer_[i]) +
                    static_cast<uint32_t>(convert_buffer_[i - 1]));
                int32_t bits = convert_buffer_[i];
                float fi;
                std::memcpy(&fi, &bits, sizeof(bits));
                current_buffer_[i + 1] = fi;
            }

        } else if (predict_scheme_ == "fire") {
            fire_pred_.reset();
            // Java: int p = firePred.predict(Float.floatToIntBits(preValue));
            int32_t p = fire_pred_.predict(base_bits);
            int32_t e0 = convert_buffer_[0];
            int32_t corrected0 = static_cast<int32_t>(
                static_cast<uint32_t>(p) + static_cast<uint32_t>(e0));
            convert_buffer_[0] = corrected0;
            float f0;
            std::memcpy(&f0, &corrected0, sizeof(corrected0));
            current_buffer_[1] = f0;
            // Java: firePred.train(Float.floatToIntBits(preValue),
            // convertBuffer[0], e);
            fire_pred_.train(base_bits, corrected0, e0);

            for (int i = 1; i < block_size_; ++i) {
                uint32_t prev_bits_i;
                std::memcpy(&prev_bits_i, &current_buffer_[i],
                            sizeof(prev_bits_i));
                int32_t err = convert_buffer_[i];
                int32_t pred = fire_pred_.predict(prev_bits_i);
                int32_t corrected = static_cast<int32_t>(
                    static_cast<uint32_t>(pred) + static_cast<uint32_t>(err));
                convert_buffer_[i] = corrected;
                float fi;
                std::memcpy(&fi, &corrected, sizeof(corrected));
                current_buffer_[i + 1] = fi;
                // Java: firePred.train(convertBuffer[i - 1], convertBuffer[i],
                // err);
                fire_pred_.train(prev_bits_i, corrected, err);
            }

        } else {
            ret = common::E_DECODE_ERR;
        }
        return ret;
    }

   private:
    float pre_value_;
    float current_value_;

    std::vector<float> current_buffer_;
    std::vector<int32_t> convert_buffer_;
    Int32Packer packer_;
    std::vector<uint8_t> pack_buf_;
    IntFire fire_pred_;
    std::string predict_scheme_;
};

}  // namespace storage

#endif  // FLOAT_SPRINTZ_DECODER_H