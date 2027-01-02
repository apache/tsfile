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

#ifndef INT32SPRINTZENCODER_H
#define INT32SPRINTZENCODER_H

#include <cstdint>
#include <cstring>
#include <string>

#include "common/allocator/byte_stream.h"
#include "encoding/encode_utils.h"
#include "encoding/fire.h"
#include "encoding/int32_rle_encoder.h"
#include "int32_packer.h"
#include "sprintz_encoder.h"

namespace storage {
class Int32SprintzEncoder : public SprintzEncoder {
   public:
    Int32SprintzEncoder() : SprintzEncoder(), packer_(0), fire_pred_(2) {}

    ~Int32SprintzEncoder() override = default;

    void reset() override {
        SprintzEncoder::reset();
        values_count_ = 0;
    }

    void destroy() override {}

    int encode(bool value, common::ByteStream& out_stream) override {
        return common::E_TYPE_NOT_MATCH;
    }

    int encode(int64_t value, common::ByteStream& out_stream) override {
        return common::E_TYPE_NOT_MATCH;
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

    int get_one_item_max_size() override {
        return 1 + (1 + block_size_) * sizeof(int32_t);
    }

    int get_max_byte_size() override {
        return 1 + (values_count_ + 1) * sizeof(int32_t);
    }

    int encode(int32_t value, common::ByteStream& out_stream) override {
        values_[values_count_++] = value;
        is_first_cached_ = true;
        if (values_count_ == kFullBlockSize) {
            int ret = emit_full_block(values_, out_stream);
            values_count_ = 0;
            is_first_cached_ = false;
            return ret;
        }
        return common::E_OK;
    }

    using Encoder::encode_batch;

    int encode_batch(const int32_t* values, uint32_t count,
                     common::ByteStream& out_stream) override {
        return batch_encode_integer(
            values, count, values_, values_count_, out_stream,
            [this](const int32_t* block, common::ByteStream& out) {
                return emit_full_block(block, out);
            });
    }

    int flush(common::ByteStream& out_stream) override {
        int ret = common::E_OK;
        if (RET_FAIL(flush_cached_bytes(out_stream))) {
            return ret;
        }

        if (values_count_ > 0) {
            int size = values_count_ | (1 << 7);  // set MSB

            common::SerializationUtil::
                write_int_little_endian_padded_on_bit_width(size, out_stream,
                                                            1);
            Int32RleEncoder encoder;
            for (int i = 0; i < values_count_; ++i) {
                encoder.encode(values_[i], out_stream);
            }
            encoder.flush(out_stream);
        }

        reset();
        return ret;
    }

   protected:
    void bit_pack() override { pack_block(values_); }

    void pack_block(const int32_t* block) {
        int32_t prev = block[0];
        fire_pred_.reset();
        if (predict_method_ == "fire") {
            for (int i = 0; i < kBlockSize; ++i) {
                int32_t cur = block[1 + i];
                residuals_[i] = zigzag(fire(cur, prev));
                prev = cur;
            }
        } else if (predict_method_ == "delta") {
            for (int i = 0; i < kBlockSize; ++i) {
                int32_t cur = block[1 + i];
                residuals_[i] = zigzag(delta(cur, prev));
                prev = cur;
            }
        } else {
            ASSERT(false);
            for (int i = 0; i < kBlockSize; ++i) {
                residuals_[i] = 0;
            }
        }

        bit_width_ = get_int32_max_bit_width(residuals_, kBlockSize);
        packer_.set_width(bit_width_);
        packer_.pack_8values(residuals_, 0, packed_bytes_);

        common::SerializationUtil::write_int_little_endian_padded_on_bit_width(
            bit_width_, byte_cache_, 1);
        common::SerializationUtil::write_var_uint(block[0], byte_cache_);
        byte_cache_.write_buf(reinterpret_cast<const char*>(packed_bytes_),
                              static_cast<uint32_t>(bit_width_));
    }

    int emit_full_block(const int32_t* block, common::ByteStream& out_stream) {
        pack_block(block);
        group_num_++;
        if (group_num_ == group_max_) {
            return flush_cached_bytes(out_stream);
        }
        return common::E_OK;
    }

    int32_t zigzag(int32_t pred) const {
        // ZigZag-encode the residual without signed overflow. The classic
        // SPRINTZ mapping ((pred <= 0) ? -2 * pred : 2 * pred - 1) overflows
        // at INT32_MIN (it would yield 2^32, which needs 33 bits and would
        // collide with 0). Map INT32_MIN to 0xFFFFFFFF instead — a value the
        // classic mapping never emits — so the mapping stays a bijection over
        // 32 bits and the bit-packer never truncates a residual.
        if (pred == INT32_MIN) {
            return -1;  // 0xFFFFFFFF
        }
        // The classic mapping in 32-bit unsigned arithmetic, then the bit
        // pattern reinterpreted as the signed residual.
        uint32_t zigzag = (pred <= 0) ? 0U - 2U * static_cast<uint32_t>(pred)
                                      : 2U * static_cast<uint32_t>(pred) - 1U;
        return int32_from_bits(zigzag);
    }

    int32_t delta(int32_t value, int32_t prev) {
        // value - prev modulo 2^32, well-defined on unsigned arithmetic.
        return int32_from_bits(static_cast<uint32_t>(value) -
                               static_cast<uint32_t>(prev));
    }

    int32_t fire(int32_t value, int32_t prev) {
        int32_t pred = fire_pred_.predict(prev);
        int32_t err = int32_from_bits(static_cast<uint32_t>(value) -
                                      static_cast<uint32_t>(pred));
        fire_pred_.train(prev, value, err);
        return err;
    }

   private:
    int32_t values_[kFullBlockSize]{};
    int values_count_ = 0;
    int32_t residuals_[kBlockSize]{};
    uint8_t packed_bytes_[kBlockSize * sizeof(int32_t)]{};
    Int32Packer packer_;
    IntFire fire_pred_;
};
}  // namespace storage

#endif  // INT32_SPRINTZ_ENCODER_H
