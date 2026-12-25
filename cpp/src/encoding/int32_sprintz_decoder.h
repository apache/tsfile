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

#ifndef INT32_SPRINTZ_DECODER_H
#define INT32_SPRINTZ_DECODER_H

#include <cstring>
#include <iostream>
#include <istream>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

#include "encode_utils.h"
#include "encoding/fire.h"
#include "encoding/int32_rle_decoder.h"
#include "int32_packer.h"
#include "sprintz_decoder.h"

namespace storage {

class Int32SprintzDecoder : public SprintzDecoder {
   public:
    Int32SprintzDecoder()
        : packer_(0),
          fire_pred_(2),
          pre_value_(0),
          current_value_(0),
          current_buffer_(block_size_ + 1),
          pack_buf_(block_size_ * sizeof(int32_t) + 8, 0),
          predict_scheme_("fire") {
        SprintzDecoder::reset();
        current_value_ = 0;
        pre_value_ = 0;
        current_count_ = 0;
        std::fill(current_buffer_.begin(), current_buffer_.end(), 0);
    }

    ~Int32SprintzDecoder() override = default;

    void set_predict_method(const std::string& method) {
        predict_scheme_ = method;
    }

    bool has_remaining(const common::ByteStream& in) override {
        uint32_t min_len = sizeof(int32_t) + 1;
        return (is_block_read_ && current_count_ < block_size_) ||
               in.remaining_size() >= min_len;
    }

    int read_boolean(bool& ret_value, common::ByteStream& in) override {
        return common::E_TYPE_NOT_MATCH;
    }

    int read_int64(int64_t& ret_value, common::ByteStream& in) override {
        return common::E_TYPE_NOT_MATCH;
    }
    int read_float(float& ret_value, common::ByteStream& in) override {
        return common::E_TYPE_NOT_MATCH;
    }
    int read_double(double& ret_value, common::ByteStream& in) override {
        return common::E_TYPE_NOT_MATCH;
    }
    int read_String(common::String& ret_value, common::PageArena& pa,
                    common::ByteStream& in) override {
        return common::E_TYPE_NOT_MATCH;
    }

    int read_int32(int32_t& ret_value, common::ByteStream& in) override {
        int ret = common::E_OK;
        if (!is_block_read_) {
            if (RET_FAIL(decode_block(in))) {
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

    int read_batch_int32(int32_t* out, int capacity, int& actual,
                         common::ByteStream& in) override {
        return batch_read(out, capacity, actual, current_buffer_.data(), in,
                          true, sizeof(int32_t) + 1);
    }

    int skip_int32(int count, int& skipped, common::ByteStream& in) override {
        return batch_skip(count, skipped, in, true, sizeof(int32_t) + 1);
    }

    void reset() override {
        SprintzDecoder::reset();
        current_value_ = 0;
        pre_value_ = 0;
        current_count_ = 0;
        std::fill(current_buffer_.begin(), current_buffer_.end(), 0);
    }

    bool has_next(common::ByteStream& input) {
        uint32_t min_length = sizeof(int32_t) + 1;
        return (is_block_read_ && current_count_ < block_size_) ||
               input.remaining_size() >= min_length;
    }

   protected:
    bool try_skip_block(common::ByteStream& in, bool gate_tail,
                        uint64_t min_block_bytes) override {
        return try_skip_regular_block(in, gate_tail, min_block_bytes, 32, 0,
                                      true, predict_scheme_);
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
            Int32RleDecoder decoder;
            for (int i = 0; i < decode_size_; ++i) {
                if (RET_FAIL(decoder.read_int(current_buffer_[i], input))) {
                    return ret;
                }
            }
        } else {
            if (bit_width_ > 32) {
                // Int32Packer supports at most 32 bits per value; the header
                // byte is not otherwise validated.
                return common::E_DECODE_ERR;
            }
            decode_size_ = block_size_ + 1;
            uint32_t tmp_prev_value;
            ret =
                common::SerializationUtil::read_var_uint(tmp_prev_value, input);
            if (ret != common::E_OK) {
                return ret;
            }
            pre_value_ = tmp_prev_value;
            current_buffer_[0] = pre_value_;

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
            packer_.unpack_8values(pack_buf_.data(), 0,
                                   current_buffer_.data() + 1);

            ret = recalculate();
        }
        is_block_read_ = true;
        return ret;
    }

    int recalculate() override {
        const bool delta = predict_scheme_ == "delta";
        if (!delta && predict_scheme_ != "fire") {
            return common::E_DECODE_ERR;
        }
        for (int i = 1; i <= block_size_; ++i) {
            // Inverse of the encoder's ZigZag. Unsigned arithmetic decodes a
            // residual whose encoded form has bit 31 set (which arrives as a
            // negative int32), and maps the encoder's 0xFFFFFFFF sentinel for
            // INT32_MIN back to INT32_MIN.
            uint32_t z = static_cast<uint32_t>(current_buffer_[i]);
            uint32_t residual = (z & 1u) == 0 ? 0U - (z >> 1) : (z >> 1) + 1U;
            current_buffer_[i] = int32_from_bits(residual);
        }

        // Reconstruct into a local block and copy it back once. Updating
        // current_buffer_ and the member predictor in place makes the compiler
        // keep the running value and the predictor state in memory (the
        // buffer stores may alias them), which puts a store-to-load forward on
        // the loop-carried dependency chain.
        int32_t block[kBlockSize];
        int32_t prev = current_buffer_[0];
        if (delta) {
            for (int i = 0; i < block_size_; ++i) {
                prev = int32_from_bits(
                    static_cast<uint32_t>(current_buffer_[i + 1]) +
                    static_cast<uint32_t>(prev));
                block[i] = prev;
            }
        } else {
            IntFire fire = fire_pred_;
            fire.reset();
            for (int i = 0; i < block_size_; ++i) {
                int32_t err = current_buffer_[i + 1];
                int32_t cur =
                    int32_from_bits(static_cast<uint32_t>(fire.predict(prev)) +
                                    static_cast<uint32_t>(err));
                fire.train(prev, cur, err);
                block[i] = cur;
                prev = cur;
            }
        }
        std::memcpy(current_buffer_.data() + 1, block, sizeof(block));
        return common::E_OK;
    }

   private:
    Int32Packer packer_;
    IntFire fire_pred_;
    int32_t pre_value_;
    int32_t current_value_;
    std::vector<int32_t> current_buffer_;
    std::vector<uint8_t> pack_buf_;
    std::string predict_scheme_;
};

}  // namespace storage

#endif  // INT32_SPRINTZ_DECODER_H
