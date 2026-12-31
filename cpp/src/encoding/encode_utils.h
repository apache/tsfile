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
#ifndef ENCODING_ENCODE_UTILS_H
#define ENCODING_ENCODE_UTILS_H

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <limits>
#include <vector>

#include "common/allocator/byte_stream.h"
#include "utils/util_define.h"

namespace storage {

// Truncate towards zero, saturating at the signed 64-bit limits. Check
// against 2^63 before casting because INT64_MAX rounds up to 2^63 as a
// double. NaN maps to zero, including zero scaled by an infinite factor.
inline int64_t saturating_trunc_to_int64(double x) {
    if (x >= 9223372036854775808.0) {  // 2^63
        return std::numeric_limits<int64_t>::max();
    }
    if (x <= -9223372036854775808.0) {  // -2^63
        return std::numeric_limits<int64_t>::min();
    }
    if (std::isnan(x)) return 0;
    return static_cast<int64_t>(x);
}

// Round to the nearest integer with ties towards positive infinity
// (1.5 -> 2, -1.5 -> -1). Use the significand directly because adding
// 0.5 can lose information near a tie or change a large integral value.
inline int64_t round_ties_up_to_int64(double x) {
    uint64_t bits = 0;
    std::memcpy(&bits, &x, sizeof(bits));
    const uint64_t kExpMask = UINT64_C(0x7FF0000000000000);
    const uint64_t kSignifMask = UINT64_C(0x000FFFFFFFFFFFFF);
    const uint64_t kSignBit = UINT64_C(0x8000000000000000);
    const int kSignificandWidth = 53;
    const int kExpBias = 1023;
    const int64_t biased_exp =
        static_cast<int64_t>((bits & kExpMask) >> (kSignificandWidth - 1));
    const int64_t shift = (kSignificandWidth - 2 + kExpBias) - biased_exp;
    if ((shift & -64) == 0) {  // 0 <= shift < 64
        int64_t r =
            static_cast<int64_t>((bits & kSignifMask) | (kSignifMask + 1));
        if ((bits & kSignBit) != 0) {
            r = -r;
        }
        return ((r >> shift) + 1) >> 1;
    }
    return saturating_trunc_to_int64(x);
}

template <typename Int>
inline Int round_ties_up(double x) {
    const int64_t r = round_ties_up_to_int64(x);
    if (sizeof(Int) < 8) {
        if (r > static_cast<int64_t>(std::numeric_limits<Int>::max())) {
            return std::numeric_limits<Int>::max();
        }
    }
    if (r < static_cast<int64_t>(std::numeric_limits<Int>::min())) {
        return std::numeric_limits<Int>::min();
    }
    return static_cast<Int>(r);
}

// Reinterpret a ZigZag bit pattern as the signed residual it encodes without
// relying on implementation-defined out-of-range narrowing: when the sign bit
// is set, build the value as INT32_MIN + (bits - 2^31), which stays in range.
FORCE_INLINE int32_t int32_from_bits(uint32_t bits) {
    if (bits <= 0x7FFFFFFFU) {
        return static_cast<int32_t>(bits);
    }
    return static_cast<int32_t>(INT32_MIN) +
           static_cast<int32_t>(bits - 0x80000000U);
}

FORCE_INLINE int64_t int64_from_bits(uint64_t bits) {
    if (bits <= 0x7FFFFFFFFFFFFFFFULL) {
        return static_cast<int64_t>(bits);
    }
    return static_cast<int64_t>(INT64_MIN) +
           static_cast<int64_t>(bits - 0x8000000000000000ULL);
}

// TS_2DIFF stores differences modulo the width of the input type.
FORCE_INLINE int32_t wrapping_sub(int32_t value, int32_t base) {
    return int32_from_bits(static_cast<uint32_t>(value) -
                           static_cast<uint32_t>(base));
}

FORCE_INLINE int64_t wrapping_sub(int64_t value, int64_t base) {
    return int64_from_bits(static_cast<uint64_t>(value) -
                           static_cast<uint64_t>(base));
}

FORCE_INLINE int32_t number_of_leading_zeros(int32_t i) {
    if (i == 0) {
        return 32;
    }
    int32_t n = 1;
    if (((uint32_t)i) >> 16 == 0) {
        n += 16;
        i <<= 16;
    }
    if (((uint32_t)i) >> 24 == 0) {
        n += 8;
        i <<= 8;
    }
    if (((uint32_t)i) >> 28 == 0) {
        n += 4;
        i <<= 4;
    }
    if (((uint32_t)i) >> 30 == 0) {
        n += 2;
        i <<= 2;
    }
    n -= ((uint32_t)i) >> 31;
    return n;
}

FORCE_INLINE int32_t number_of_trailing_zeros(int32_t i) {
    if (i == 0) {
        return 32;
    }
    uint32_t x = static_cast<uint32_t>(i);
    int32_t n = 31;
    uint32_t y;
    y = x << 16;
    if (y != 0) {
        n -= 16;
        x = y;
    }

    y = x << 8;
    if (y != 0) {
        n -= 8;
        x = y;
    }

    y = x << 4;
    if (y != 0) {
        n -= 4;
        x = y;
    }

    y = x << 2;
    if (y != 0) {
        n -= 2;
        x = y;
    }
    return n - static_cast<int32_t>((x << 1) >> 31);
}

FORCE_INLINE int get_int32_max_bit_width(const std::vector<int32_t>& nums) {
    int ret = 1;
    for (auto num : nums) {
        int bit_width = 32 - number_of_leading_zeros(num);
        ret = std::max(ret, bit_width);
    }
    return ret;
}

FORCE_INLINE int32_t number_of_leading_zeros(int64_t i) {
    if (i == 0) {
        return 64;
    }
    int32_t n = 1;
    int32_t x = (int32_t)(((uint64_t)i) >> 32);
    if (x == 0) {
        n += 32;
        x = (int32_t)i;
    }
    if (((uint32_t)x) >> 16 == 0) {
        n += 16;
        x <<= 16;
    }
    if (((uint32_t)x) >> 24 == 0) {
        n += 8;
        x <<= 8;
    }
    if (((uint32_t)x) >> 28 == 0) {
        n += 4;
        x <<= 4;
    }
    if (((uint32_t)x) >> 30 == 0) {
        n += 2;
        x <<= 2;
    }
    n -= ((uint32_t)x) >> 31;
    return n;
}

FORCE_INLINE int32_t number_of_trailing_zeros(int64_t i) {
    if (i == 0) return 64;
    uint32_t x, y;
    int32_t n = 63;
    y = static_cast<uint32_t>(i);
    if (y != 0) {
        n -= 32;
        x = y;
    } else {
        x = static_cast<uint32_t>(static_cast<uint64_t>(i) >> 32);
    }
    y = x << 16;
    if (y) {
        n -= 16;
        x = y;
    }
    y = x << 8;
    if (y) {
        n -= 8;
        x = y;
    }
    y = x << 4;
    if (y) {
        n -= 4;
        x = y;
    }
    y = x << 2;
    if (y) {
        n -= 2;
        x = y;
    }
    return n - static_cast<int32_t>((x << 1) >> 31);
}

FORCE_INLINE int get_int64_max_bit_width(const std::vector<int64_t>& nums) {
    int ret = 1;
    for (auto num : nums) {
        int bit_width = 64 - number_of_leading_zeros(num);
        ret = std::max(ret, bit_width);
    }
    return ret;
}

namespace rle_detail {

// Packs `values` into runs of at most 63 eight-value bit-packed groups using
// reusable run storage (2-byte header + contiguous payload) and writes each run
// in bulk to `byte_cache` before prefixing total cache size into `out`.
template <typename IntT, typename PackerT>
inline int flush_bitpacked_runs(const std::vector<IntT>& values, int bit_width,
                                PackerT& packer, IntT buffered_values[8],
                                std::vector<unsigned char>& bytes_buffer,
                                common::ByteStream& byte_cache,
                                common::ByteStream& out) {
    if (bit_width == 0 || values.empty()) {
        return common::E_OK;
    }
    packer.set_width(bit_width);
    int ret = common::SerializationUtil::write_i8(
        static_cast<int8_t>(bit_width), byte_cache);
    if (UNLIKELY(ret != common::E_OK)) {
        return ret;
    }

    const size_t total_values = values.size();
    const size_t full_groups = total_values / 8;
    const size_t rem = total_values % 8;
    const size_t total_groups = full_groups + (rem > 0 ? 1 : 0);
    const size_t max_run_groups = std::min<size_t>(63, total_groups);
    bytes_buffer.resize(2 + max_run_groups * static_cast<size_t>(bit_width));

    size_t value_idx = 0;
    size_t groups_left = total_groups;
    while (groups_left > 0) {
        const size_t run_groups = std::min<size_t>(63, groups_left);
        const bool is_last_run = (groups_left == run_groups);
        const uint8_t last_num =
            (is_last_run && rem > 0) ? static_cast<uint8_t>(rem) : 8;
        bytes_buffer[0] = static_cast<unsigned char>((run_groups << 1) | 1);
        bytes_buffer[1] = last_num;

        size_t byte_pos = 2;
        for (size_t g = 0; g < run_groups; ++g) {
            if (value_idx + 8 <= total_values) {
                packer.pack_8values(values.data(), static_cast<int>(value_idx),
                                    bytes_buffer.data() + byte_pos);
                value_idx += 8;
            } else {
                for (size_t j = 0; j < rem; ++j) {
                    buffered_values[j] = values[value_idx + j];
                }
                for (size_t j = rem; j < 8; ++j) {
                    buffered_values[j] = 0;
                }
                packer.pack_8values(buffered_values, 0,
                                    bytes_buffer.data() + byte_pos);
                value_idx += rem;
            }
            byte_pos += static_cast<size_t>(bit_width);
        }
        if (RET_FAIL(byte_cache.write_buf(bytes_buffer.data(),
                                          static_cast<uint32_t>(byte_pos)))) {
            return ret;
        }
        groups_left -= run_groups;
    }

    const uint64_t b_length = byte_cache.total_size();
    if (UNLIKELY(b_length > UINT32_MAX)) {
        return common::E_OVERFLOW;
    }
    if (RET_FAIL(common::SerializationUtil::write_var_uint(
            static_cast<uint32_t>(b_length), out))) {
        return ret;
    }
    return common::merge_byte_stream(out, byte_cache);
}

}  // namespace rle_detail

}  // end namespace storage
#endif  // ENCODING_ENCODE_UTILS_H
