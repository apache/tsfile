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

#ifndef SPRINTZ_DECODER_H
#define SPRINTZ_DECODER_H

#include <cstdint>
#include <cstring>
#include <iostream>
#include <istream>
#include <memory>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>

#include "common/container/bit_map.h"
#include "decoder.h"

namespace storage {

class SprintzDecoder : public Decoder {
   public:
    ~SprintzDecoder() override = default;

    // Reset decoder state
    void reset() override {
        is_block_read_ = false;
        current_count_ = 0;
    }

    // Decode a compressed block (to be implemented by subclasses)
    virtual int decode_block(common::ByteStream& in) = 0;

    // Update predictor based on decoded data (to be implemented by subclasses)
    virtual int recalculate() = 0;

   protected:
    // Values per packed block (the packers unpack exactly 8 at a time).
    enum { kBlockSize = 8 };

    SprintzDecoder()
        : bit_width_(0),
          block_size_(kBlockSize),
          is_block_read_(false),
          current_count_(0),
          decode_size_(0) {}

   protected:
    // Copy already-reconstructed values into `out`, decoding further blocks as
    // needed. The state machine is the per-value one, so a batch emits exactly
    // the values (and leaves exactly the residual block state) that the same
    // number of read_*() calls would: no value is emitted that the per-value
    // has_remaining() gate would have stopped at, and a partially consumed
    // block is left pending.
    //
    // `buffer` is the subclass's decoded-block buffer. A full block holds
    // block_size_ + 1 values: buffer[0] is the block's first value, stored
    // verbatim, and buffer[1 .. block_size_] are the reconstructed rest. A
    // short block holds decode_size_ values.
    //
    // `min_block_bytes` is how much unread data the subclass's has_remaining()
    // needs before a new block may be started. `gate_tail` mirrors the other
    // half of that check: INT32/INT64 has_remaining() reports a pending block
    // as readable only while current_count_ < block_size_, so a full block's
    // last value is returned only when the stream still has data; FLOAT/DOUBLE
    // compare against decode_size_ and return it unconditionally.
    template <typename T>
    int batch_read(T* out, int capacity, int& actual, T* buffer,
                   common::ByteStream& in, bool gate_tail,
                   uint64_t min_block_bytes) {
        actual = 0;
        if (capacity <= 0) {
            return common::E_OK;
        }
        if (out == nullptr) {
            return common::E_INVALID_ARG;
        }
        int ret = common::E_OK;
        while (actual < capacity) {
            if (!is_block_read_) {
                if (in.remaining_size() < min_block_bytes) {
                    break;
                }
                if (RET_FAIL(decode_block(in))) {
                    return ret;
                }
            }
            int usable = decode_size_ - current_count_;
            if (usable > 0 && current_count_ + usable > block_size_) {
                // The full block's last value (index block_size_) is the one
                // the per-value gate only returns while more data follows.
                usable = block_size_ - current_count_;
                if (!gate_tail || in.remaining_size() >= min_block_bytes) {
                    ++usable;
                }
            }
            if (usable <= 0) {
                break;
            }
            const int n =
                usable < capacity - actual ? usable : capacity - actual;
            std::memcpy(out + actual, buffer + current_count_,
                        static_cast<size_t>(n) * sizeof(T));
            actual += n;
            current_count_ += n;
            if (current_count_ == decode_size_) {
                is_block_read_ = false;
                current_count_ = 0;
            }
        }
        return common::E_OK;
    }

    // Advance through encoded blocks without unpacking or reconstructing
    // skipped complete blocks on wrapped streams, falling back to decode_block
    // when short, paged, special, truncated, or near a gated integer tail.
    // The thresholds mirror each subclass's has_remaining() so mixed reads
    // and skips leave the same residual state as the scalar path.
    int batch_skip(int count, int& skipped, common::ByteStream& in,
                   bool gate_tail, uint64_t min_block_bytes) {
        skipped = 0;
        int ret = common::E_OK;
        while (skipped < count) {
            if (!is_block_read_) {
                if (in.remaining_size() < min_block_bytes) {
                    break;
                }
                if (count - skipped >= block_size_ + 1 && in.is_wrapped() &&
                    try_skip_block(in, gate_tail, min_block_bytes)) {
                    skipped += block_size_ + 1;
                    continue;
                }
                if (RET_FAIL(decode_block(in))) {
                    return ret;
                }
            }
            int usable = decode_size_ - current_count_;
            if (usable > 0 && current_count_ + usable > block_size_) {
                usable = block_size_ - current_count_;
                if (!gate_tail || in.remaining_size() >= min_block_bytes) {
                    ++usable;
                }
            }
            if (usable <= 0) {
                break;
            }
            const int n = usable < count - skipped ? usable : count - skipped;
            skipped += n;
            current_count_ += n;
            if (current_count_ == decode_size_) {
                is_block_read_ = false;
                current_count_ = 0;
            }
        }
        return common::E_OK;
    }

    // Attempt to advance `in` over one complete regular block (block_size_ + 1
    // values) without unpacking or reconstructing values. Subclasses must leave
    // `in` and decoder state untouched when returning false.
    virtual bool try_skip_block(common::ByteStream& in, bool gate_tail,
                                uint64_t min_block_bytes) {
        return false;
    }

    static bool scan_bounded_var_uint(const uint8_t* buf, uint64_t len,
                                      uint64_t& varint_len) {
        if (len >= 4) {
            // Load 4 bytes in little-endian order; bit 7 of byte i lands at
            // bit (i * 8 + 7), so `(~word) & 0x80808080u` marks every byte
            // whose continuation bit is 0.
            const uint32_t word = static_cast<uint32_t>(buf[0]) |
                                  (static_cast<uint32_t>(buf[1]) << 8) |
                                  (static_cast<uint32_t>(buf[2]) << 16) |
                                  (static_cast<uint32_t>(buf[3]) << 24);
            const uint32_t term_mask = (~word) & 0x80808080u;
            if (term_mask != 0) {
                varint_len =
                    static_cast<uint64_t>(
                        common::bitops::ctz_nonzero(term_mask) >> 3) +
                    1;
                return true;
            }
            if (len >= 5 && buf[4] <= 0x0Fu) {
                varint_len = 5;
                return true;
            }
            return false;
        }
        for (uint64_t i = 0; i < len; ++i) {
            if ((buf[i] & 0x80u) == 0) {
                varint_len = i + 1;
                return true;
            }
        }
        return false;
    }

    bool try_skip_regular_block(common::ByteStream& in, bool gate_tail,
                                uint64_t min_block_bytes,
                                uint32_t max_bit_width,
                                uint64_t fixed_first_bytes, bool varint_first,
                                const std::string& predict_scheme) const {
        if (predict_scheme != "fire" && predict_scheme != "delta") {
            return false;
        }
        const char* wrapped = in.get_wrapped_buf();
        const uint64_t rem = in.remaining_size();
        if (wrapped == nullptr || rem == 0) {
            return false;
        }
        const uint8_t* ptr =
            reinterpret_cast<const uint8_t*>(wrapped) + in.read_pos();
        const uint8_t header = ptr[0];
        if ((header & 0x80u) != 0) {
            return false;
        }
        const uint32_t bit_width = static_cast<uint32_t>(header);
        if (bit_width > max_bit_width) {
            return false;
        }
        uint64_t first_bytes = fixed_first_bytes;
        if (varint_first) {
            if (rem <= 1 ||
                !scan_bounded_var_uint(ptr + 1, rem - 1, first_bytes)) {
                return false;
            }
        }
        // A full Sprintz block packs kBlockSize (8) values at bit_width bits
        // each, so the bit-packed payload is (8 * bit_width) / 8 = bit_width
        // bytes.
        static_assert(kBlockSize == 8,
                      "Sprintz block payload size assumes 8 packed values");
        const uint64_t block_bytes = 1 + first_bytes + bit_width;
        if (rem < block_bytes) {
            return false;
        }
        // INT32/INT64 gate a full block's last value on remaining_size() >=
        // min_block_bytes; decode the block instead if skipping it would cross
        // below that gate.
        if (gate_tail && (rem - block_bytes) < min_block_bytes) {
            return false;
        }
        in.wrapped_buf_advance_read_pos(block_bytes);
        return true;
    }

   protected:
    int bit_width_;       // Current bit width being used
    int block_size_;      // Default is 8
    bool is_block_read_;  // Whether current block has been read
    int current_count_;   // Current decoding position
    int decode_size_;     // Number of valid data items in current decoded block
};

}  // namespace storage

#endif  // SPRINTZ_DECODER_H