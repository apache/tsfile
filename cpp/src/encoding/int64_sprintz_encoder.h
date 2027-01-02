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

#ifndef INT64_SPRINTZ_ENCODER_H
#define INT64_SPRINTZ_ENCODER_H

#include <cstdint>
#include <cstring>

#include "common/allocator/byte_stream.h"
#include "encoding/encode_utils.h"
#include "encoding/fire.h"
#include "encoding/int64_packer.h"
#include "encoding/int64_rle_encoder.h"
#include "sprintz_encoder.h"

namespace storage {

class Int64SprintzEncoder : public SprintzEncoder {
   public:
    Int64SprintzEncoder() : SprintzEncoder(), packer_(0), fire_pred_(3) {}

    ~Int64SprintzEncoder() override = default;

    void reset() override {
        SprintzEncoder::reset();
        values_count_ = 0;
    }

    void destroy() override {}

    int encode(int32_t value, common::ByteStream& out_stream) override {
        return common::E_TYPE_NOT_MATCH;
    }

    int encode(float value, common::ByteStream& out_stream) override {
        return common::E_TYPE_NOT_MATCH;
    }

    int encode(double value, common::ByteStream& out_stream) override {
        return common::E_TYPE_NOT_MATCH;
    }

    int encode(bool value, common::ByteStream& out_stream) override {
        return common::E_TYPE_NOT_MATCH;
    }

    int encode(common::String value, common::ByteStream& out_stream) override {
        return common::E_TYPE_NOT_MATCH;
    }

    int encode(int64_t value, common::ByteStream& out_stream) override {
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

    int encode_batch(const int64_t* values, uint32_t count,
                     common::ByteStream& out_stream) override {
        return batch_encode_integer(
            values, count, values_, values_count_, out_stream,
            [this](const int64_t* block, common::ByteStream& out) {
                return emit_full_block(block, out);
            });
    }

    int flush(common::ByteStream& out_stream) override {
        int ret = common::E_OK;

        if (RET_FAIL(flush_cached_bytes(out_stream))) {
            return ret;
        }

        if (values_count_ > 0) {
            int size = values_count_ | (1 << 7);

            common::SerializationUtil::
                write_int_little_endian_padded_on_bit_width(size, out_stream,
                                                            1);

            Int64RleEncoder encoder;
            for (int i = 0; i < values_count_; ++i) {
                encoder.encode(values_[i], out_stream);
            }
            encoder.flush(out_stream);
        }

        reset();
        return ret;
    }

    int get_one_item_max_size() override {
        return 1 + (1 + block_size_) * sizeof(int64_t);
    }

    int get_max_byte_size() override {
        return 1 + (values_count_ + 1) * sizeof(int64_t);
    }

   protected:
    void bit_pack() override { pack_block(values_); }

    void pack_block(const int64_t* block) {
        int64_t prev = block[0];
        fire_pred_.reset();
        if (predict_method_ == "fire") {
            for (int i = 0; i < kBlockSize; ++i) {
                int64_t cur = block[1 + i];
                residuals_[i] = zigzag(fire(cur, prev));
                prev = cur;
            }
        } else if (predict_method_ == "delta") {
            for (int i = 0; i < kBlockSize; ++i) {
                int64_t cur = block[1 + i];
                residuals_[i] = zigzag(delta(cur, prev));
                prev = cur;
            }
        } else {
            ASSERT(false);
            for (int i = 0; i < kBlockSize; ++i) {
                residuals_[i] = 0;
            }
        }

        bit_width_ = get_int64_max_bit_width(residuals_, kBlockSize);
        packer_.set_width(bit_width_);
        packer_.pack_8values(residuals_, 0, packed_bytes_);

        common::SerializationUtil::write_int_little_endian_padded_on_bit_width(
            bit_width_, byte_cache_, 1);
        common::SerializationUtil::write_i64(block[0], byte_cache_);
        byte_cache_.write_buf(reinterpret_cast<const char*>(packed_bytes_),
                              static_cast<uint32_t>(bit_width_));
    }

    int emit_full_block(const int64_t* block, common::ByteStream& out_stream) {
        pack_block(block);
        group_num_++;
        if (group_num_ == group_max_) {
            return flush_cached_bytes(out_stream);
        }
        return common::E_OK;
    }

    int64_t zigzag(int64_t pred) const {
        // ZigZag-encode the residual without signed overflow. The classic
        // SPRINTZ mapping ((pred <= 0) ? -2 * pred : 2 * pred - 1) overflows
        // at INT64_MIN (it would yield 2^64, which needs 65 bits and would
        // collide with 0). Map INT64_MIN to 0xFFFFFFFFFFFFFFFF instead so the
        // mapping stays a bijection over 64 bits.
        if (pred == INT64_MIN) {
            return -1;  // 0xFFFFFFFFFFFFFFFF
        }
        if (pred <= 0) {
            // -2 * pred, in [0, 2^64-2]; -pred fits in uint64 here.
            uint64_t magnitude = static_cast<uint64_t>(-pred);
            return int64_from_bits(magnitude << 1);
        }
        return int64_from_bits((static_cast<uint64_t>(pred) << 1) - 1);
    }

    int64_t delta(int64_t value, int64_t prev) {
        // value - prev modulo 2^64, well-defined on unsigned arithmetic.
        return int64_from_bits(static_cast<uint64_t>(value) -
                               static_cast<uint64_t>(prev));
    }

    int64_t fire(int64_t value, int64_t prev) {
        int64_t pred = fire_pred_.predict(prev);
        int64_t err = int64_from_bits(static_cast<uint64_t>(value) -
                                      static_cast<uint64_t>(pred));
        fire_pred_.train(prev, value, err);
        return err;
    }

   private:
    int64_t values_[kFullBlockSize]{};
    int values_count_ = 0;
    int64_t residuals_[kBlockSize]{};
    uint8_t packed_bytes_[kBlockSize * sizeof(int64_t)]{};
    Int64Packer packer_;
    LongFire fire_pred_;
};

}  // namespace storage

#endif  // INT64_SPRINTZ_ENCODER_H
