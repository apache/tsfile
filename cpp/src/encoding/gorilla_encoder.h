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
#ifndef ENCODING_GORILLA_ENCODER_H
#define ENCODING_GORILLA_ENCODER_H

#include <climits>
#include <cmath>
#include <cstring>

#if defined(_MSC_VER)
#include <intrin.h>
#endif

#include "common/allocator/byte_stream.h"
#include "encode_utils.h"
#include "encoder.h"
#include "utils/db_utils.h"
#include "utils/util_define.h"

#define VALUE_BITS_LENGTH_32BIT 32
#define LEADING_ZERO_BITS_LENGTH_32BIT 5
#define MEANINGFUL_XOR_BITS_LENGTH_32BIT 5

#define VALUE_BITS_LENGTH_64BIT 64
#define LEADING_ZERO_BITS_LENGTH_64BIT 6
#define MEANINGFUL_XOR_BITS_LENGTH_64BIT 6

#define INT32_ONE_ITEM_MAX_SIZE                                              \
    (2 + LEADING_ZERO_BITS_LENGTH_32BIT + MEANINGFUL_XOR_BITS_LENGTH_32BIT + \
     VALUE_BITS_LENGTH_32BIT) /                                              \
            8 +                                                              \
        1

#define INT64_ONE_ITEM_MAX_SIZE                                              \
    (2 + LEADING_ZERO_BITS_LENGTH_64BIT + MEANINGFUL_XOR_BITS_LENGTH_64BIT + \
     VALUE_BITS_LENGTH_64BIT) /                                              \
            8 +                                                              \
        1

#define GORILLA_ENCODING_ENDING_INTEGER INT32_MIN
#define GORILLA_ENCODING_ENDING_LONG INT64_MIN
#define GORILLA_ENCODING_ENDING_FLOAT nanf("")
#define GORILLA_ENCODING_ENDING_DOUBLE nan("")

namespace storage {

FORCE_INLINE int gorilla_clz32_nz(uint32_t value) {
#if defined(__GNUC__) || defined(__clang__)
    return __builtin_clz(value);
#elif defined(_MSC_VER)
    unsigned long index;
    _BitScanReverse(&index, value);
    return 31 - static_cast<int>(index);
#else
    return number_of_leading_zeros(static_cast<int32_t>(value));
#endif
}

FORCE_INLINE int gorilla_ctz32_nz(uint32_t value) {
#if defined(__GNUC__) || defined(__clang__)
    return __builtin_ctz(value);
#elif defined(_MSC_VER)
    unsigned long index;
    _BitScanForward(&index, value);
    return static_cast<int>(index);
#else
    return number_of_trailing_zeros(static_cast<int32_t>(value));
#endif
}

FORCE_INLINE int gorilla_clz64_nz(uint64_t value) {
#if defined(__GNUC__) || defined(__clang__)
    return __builtin_clzll(value);
#elif defined(_MSC_VER)
    unsigned long index;
    _BitScanReverse64(&index, value);
    return 63 - static_cast<int>(index);
#else
    return number_of_leading_zeros(static_cast<int64_t>(value));
#endif
}

FORCE_INLINE int gorilla_ctz64_nz(uint64_t value) {
#if defined(__GNUC__) || defined(__clang__)
    return __builtin_ctzll(value);
#elif defined(_MSC_VER)
    unsigned long index;
    _BitScanForward64(&index, value);
    return static_cast<int>(index);
#else
    return number_of_trailing_zeros(static_cast<int64_t>(value));
#endif
}

template <typename T>
class GorillaEncoder : public Encoder {
   public:
    static constexpr int kDrainBufBytes = 64;

    GorillaEncoder() { reset(); }
    ~GorillaEncoder() {}
    void destroy() {}

    void reset() {
        type_ = common::GORILLA;
        stored_leading_zeros_ = INT32_MAX;
        stored_trailing_zeros_ = 0;
        first_value_was_written_ = false;
        bit_buffer_ = 0;
        bit_count_ = 0;
        drain_len_ = 0;
        stored_value_ = 0;
    }

    FORCE_INLINE static void store_be64(uint8_t* dst, uint64_t v) {
        dst[0] = static_cast<uint8_t>(v >> 56);
        dst[1] = static_cast<uint8_t>(v >> 48);
        dst[2] = static_cast<uint8_t>(v >> 40);
        dst[3] = static_cast<uint8_t>(v >> 32);
        dst[4] = static_cast<uint8_t>(v >> 24);
        dst[5] = static_cast<uint8_t>(v >> 16);
        dst[6] = static_cast<uint8_t>(v >> 8);
        dst[7] = static_cast<uint8_t>(v);
    }

    FORCE_INLINE int flush_drain_buf(common::ByteStream& out) {
        if (drain_len_ == 0) {
            return common::E_OK;
        }
        int ret = out.write_buf(drain_buf_, static_cast<uint32_t>(drain_len_));
        if (UNLIKELY(ret != common::E_OK)) {
            return ret;
        }
        drain_len_ = 0;
        return common::E_OK;
    }

    // Appends the lowest `bits` (1..64) of `value` into the 64-bit reservoir,
    // draining full 8-byte blocks into `drain` and flushing to `out` every
    // kDrainBufBytes. `bit_cnt` stays in [0, 63] and `d_len` in {0, 8, ...,
    // 56}.
    FORCE_INLINE static int append_bits_to(uint64_t value, int bits,
                                           uint64_t& bit_buf, int& bit_cnt,
                                           uint8_t* drain, int& d_len,
                                           common::ByteStream& out) {
        if (UNLIKELY(bits <= 0)) {
            return common::E_OK;
        }
        const uint64_t masked =
            (bits == 64) ? value : (value & ((UINT64_C(1) << bits) - 1));
        const int space = 64 - bit_cnt;
        if (bits < space) {
            bit_buf |= (masked << (space - bits));
            bit_cnt += bits;
            return common::E_OK;
        }
        const int rem = bits - space;
        bit_buf |= (masked >> rem);
        store_be64(drain + d_len, bit_buf);
        d_len += 8;
        if (rem == 0) {
            bit_buf = 0;
            bit_cnt = 0;
        } else {
            bit_buf = masked << (64 - rem);
            bit_cnt = rem;
        }
        if (UNLIKELY(d_len == kDrainBufBytes)) {
            int ret = out.write_buf(drain, kDrainBufBytes);
            if (UNLIKELY(ret != common::E_OK)) {
                return ret;
            }
            d_len = 0;
        }
        return common::E_OK;
    }

    FORCE_INLINE int write_bits(int64_t value, int bits,
                                common::ByteStream& out) {
        return append_bits_to(static_cast<uint64_t>(value), bits, bit_buffer_,
                              bit_count_, drain_buf_, drain_len_, out);
    }

    FORCE_INLINE int write_bit_zero(common::ByteStream& out) {
        return append_bits_to(0, 1, bit_buffer_, bit_count_, drain_buf_,
                              drain_len_, out);
    }

    FORCE_INLINE int write_bit_one(common::ByteStream& out) {
        return append_bits_to(1, 1, bit_buffer_, bit_count_, drain_buf_,
                              drain_len_, out);
    }

    FORCE_INLINE int flush_bits(common::ByteStream& out) {
        // Write all remaining complete/partial bytes plus the mandatory final
        // byte when byte-aligned: (bit_count_ / 8) + 1 is in [1, 8].
        const int tail_bytes = (bit_count_ / 8) + 1;
        if (drain_len_ + tail_bytes > kDrainBufBytes) {
            int ret = flush_drain_buf(out);
            if (UNLIKELY(ret != common::E_OK)) {
                return ret;
            }
        }
        uint64_t val = bit_buffer_;
        for (int i = 0; i < tail_bytes; ++i) {
            drain_buf_[drain_len_++] = static_cast<uint8_t>(val >> 56);
            val <<= 8;
        }
        bit_buffer_ = 0;
        bit_count_ = 0;
        return flush_drain_buf(out);
    }

    FORCE_INLINE static int compress_step_32(int32_t value, int32_t& prev,
                                             int& lead, int& trail,
                                             uint64_t& bit_buf, int& bit_cnt,
                                             uint8_t* drain, int& d_len,
                                             common::ByteStream& out) {
        const uint32_t xor_u =
            static_cast<uint32_t>(prev) ^ static_cast<uint32_t>(value);
        prev = value;
        if (xor_u == 0) {
            if (LIKELY(bit_cnt < 63)) {
                ++bit_cnt;
                return common::E_OK;
            }
            return append_bits_to(0, 1, bit_buf, bit_cnt, drain, d_len, out);
        }
        const int leading = gorilla_clz32_nz(xor_u);
        const int trailing = gorilla_ctz32_nz(xor_u);
        if (leading >= lead && trailing >= trail) {
            const int sig = VALUE_BITS_LENGTH_32BIT - lead - trail;
            const uint64_t payload = static_cast<uint64_t>(xor_u >> trail);
            return append_bits_to((UINT64_C(2) << sig) | payload, 2 + sig,
                                  bit_buf, bit_cnt, drain, d_len, out);
        }
        lead = leading;
        trail = trailing;
        const int sig = VALUE_BITS_LENGTH_32BIT - leading - trailing;
        const uint64_t header = (UINT64_C(3) << 10) |
                                (static_cast<uint64_t>(leading) << 5) |
                                static_cast<uint64_t>(sig - 1);
        const uint64_t payload = static_cast<uint64_t>(xor_u >> trailing);
        return append_bits_to((header << sig) | payload, 12 + sig, bit_buf,
                              bit_cnt, drain, d_len, out);
    }

    FORCE_INLINE static int compress_step_64(int64_t value, int64_t& prev,
                                             int& lead, int& trail,
                                             uint64_t& bit_buf, int& bit_cnt,
                                             uint8_t* drain, int& d_len,
                                             common::ByteStream& out) {
        const uint64_t xor_u =
            static_cast<uint64_t>(prev) ^ static_cast<uint64_t>(value);
        prev = value;
        if (xor_u == 0) {
            if (LIKELY(bit_cnt < 63)) {
                ++bit_cnt;
                return common::E_OK;
            }
            return append_bits_to(0, 1, bit_buf, bit_cnt, drain, d_len, out);
        }
        const int leading = gorilla_clz64_nz(xor_u);
        const int trailing = gorilla_ctz64_nz(xor_u);
        if (leading >= lead && trailing >= trail) {
            const int sig = VALUE_BITS_LENGTH_64BIT - lead - trail;
            const uint64_t payload = xor_u >> trail;
            if (sig <= 62) {
                return append_bits_to((UINT64_C(2) << sig) | payload, 2 + sig,
                                      bit_buf, bit_cnt, drain, d_len, out);
            }
            int ret = append_bits_to(2, 2, bit_buf, bit_cnt, drain, d_len, out);
            if (UNLIKELY(ret != common::E_OK)) return ret;
            return append_bits_to(payload, sig, bit_buf, bit_cnt, drain, d_len,
                                  out);
        }
        lead = leading;
        trail = trailing;
        const int sig = VALUE_BITS_LENGTH_64BIT - leading - trailing;
        const uint64_t header = (UINT64_C(3) << 12) |
                                (static_cast<uint64_t>(leading) << 6) |
                                static_cast<uint64_t>(sig - 1);
        const uint64_t payload = xor_u >> trailing;
        if (sig <= 50) {
            return append_bits_to((header << sig) | payload, 14 + sig, bit_buf,
                                  bit_cnt, drain, d_len, out);
        }
        int ret =
            append_bits_to(header, 14, bit_buf, bit_cnt, drain, d_len, out);
        if (UNLIKELY(ret != common::E_OK)) return ret;
        return append_bits_to(payload, sig, bit_buf, bit_cnt, drain, d_len,
                              out);
    }

    int get_max_byte_size() override;
    int write_first(T value, common::ByteStream& out);
    int compress_value(T value, common::ByteStream& out);
    int do_encode(T value, common::ByteStream& out);
    int flush(common::ByteStream& out) override;

    using Encoder::encode_batch;
    int encode(bool value, common::ByteStream& out_stream) override;
    int encode(int32_t value, common::ByteStream& out_stream) override;
    int encode(int64_t value, common::ByteStream& out_stream) override;
    int encode(float value, common::ByteStream& out_stream) override;
    int encode(double value, common::ByteStream& out_stream) override;
    int encode(common::String value, common::ByteStream& out_stream) override;

   public:
    common::TSEncoding type_;  // for debug
    T stored_value_;
    int stored_leading_zeros_;
    int stored_trailing_zeros_;
    bool first_value_was_written_;
    uint64_t bit_buffer_;
    int bit_count_;
    int drain_len_;
    uint8_t drain_buf_[kDrainBufBytes];
};

template <>
FORCE_INLINE int GorillaEncoder<int32_t>::get_max_byte_size() {
    return drain_len_ + ((bit_count_ + 7) / 8) + INT32_ONE_ITEM_MAX_SIZE;
}
template <>
FORCE_INLINE int GorillaEncoder<int64_t>::get_max_byte_size() {
    return drain_len_ + ((bit_count_ + 7) / 8) + INT64_ONE_ITEM_MAX_SIZE;
}

template <>
FORCE_INLINE int GorillaEncoder<int32_t>::write_first(int32_t value,
                                                      common::ByteStream& out) {
    stored_value_ = value;
    return append_bits_to(static_cast<uint32_t>(value), VALUE_BITS_LENGTH_32BIT,
                          bit_buffer_, bit_count_, drain_buf_, drain_len_, out);
}

template <>
FORCE_INLINE int GorillaEncoder<int64_t>::write_first(int64_t value,
                                                      common::ByteStream& out) {
    stored_value_ = value;
    return append_bits_to(static_cast<uint64_t>(value), VALUE_BITS_LENGTH_64BIT,
                          bit_buffer_, bit_count_, drain_buf_, drain_len_, out);
}

template <>
FORCE_INLINE int GorillaEncoder<int32_t>::compress_value(
    int32_t value, common::ByteStream& out) {
    return compress_step_32(value, stored_value_, stored_leading_zeros_,
                            stored_trailing_zeros_, bit_buffer_, bit_count_,
                            drain_buf_, drain_len_, out);
}

template <>
FORCE_INLINE int GorillaEncoder<int64_t>::compress_value(
    int64_t value, common::ByteStream& out) {
    return compress_step_64(value, stored_value_, stored_leading_zeros_,
                            stored_trailing_zeros_, bit_buffer_, bit_count_,
                            drain_buf_, drain_len_, out);
}

template <typename T>
FORCE_INLINE int GorillaEncoder<T>::do_encode(T value,
                                              common::ByteStream& out) {
    if (LIKELY(first_value_was_written_)) {
        return compress_value(value, out);
    }
    int ret = write_first(value, out);
    if (LIKELY(ret == common::E_OK)) {
        first_value_was_written_ = true;
    }
    return ret;
}

template <>
FORCE_INLINE int GorillaEncoder<int32_t>::flush(common::ByteStream& out) {
    // ending stream
    int ret = do_encode(GORILLA_ENCODING_ENDING_INTEGER, out);
    if (LIKELY(ret == common::E_OK)) {
        ret = flush_bits(out);
    }
    // the encoder may be reused, so let us reset it
    reset();
    return ret;
}

template <>
FORCE_INLINE int GorillaEncoder<int64_t>::flush(common::ByteStream& out) {
    // ending stream
    int ret = do_encode(GORILLA_ENCODING_ENDING_LONG, out);
    if (LIKELY(ret == common::E_OK)) {
        ret = flush_bits(out);
    }
    // the encoder may be reused, so let us reset it
    reset();
    return ret;
}

class FloatGorillaEncoder : public GorillaEncoder<int32_t> {
   public:
    using GorillaEncoder<int32_t>::encode_batch;

    int do_encode(float value, common::ByteStream& out) {
        int32_t value_int = common::float_to_int(value);
        return GorillaEncoder<int32_t>::do_encode(value_int, out);
    }

    int encode_batch(const float* values, uint32_t count,
                     common::ByteStream& out_stream) override {
        if (count == 0) return common::E_OK;
        if (UNLIKELY(values == nullptr)) return common::E_INVALID_ARG;
        uint32_t i = 0;
        if (UNLIKELY(!first_value_was_written_)) {
            const int32_t first_bits = common::float_to_int(values[0]);
            int ret = write_first(first_bits, out_stream);
            if (UNLIKELY(ret != common::E_OK)) {
                return ret;
            }
            first_value_was_written_ = true;
            i = 1;
        }
        int32_t prev = stored_value_;
        int lead = stored_leading_zeros_;
        int trail = stored_trailing_zeros_;
        uint64_t bit_buf = bit_buffer_;
        int bit_cnt = bit_count_;
        int d_len = drain_len_;
        int ret = common::E_OK;
        for (; i < count; ++i) {
            const int32_t cur = common::float_to_int(values[i]);
            ret = compress_step_32(cur, prev, lead, trail, bit_buf, bit_cnt,
                                   drain_buf_, d_len, out_stream);
            if (UNLIKELY(ret != common::E_OK)) {
                break;
            }
        }
        stored_value_ = prev;
        stored_leading_zeros_ = lead;
        stored_trailing_zeros_ = trail;
        bit_buffer_ = bit_buf;
        bit_count_ = bit_cnt;
        drain_len_ = d_len;
        return ret;
    }

    int flush(common::ByteStream& out) override {
        // ending stream
        float f = GORILLA_ENCODING_ENDING_FLOAT;
        int ret = do_encode(f, out);
        if (LIKELY(ret == common::E_OK)) {
            ret = flush_bits(out);
        }
        // the encoder may be reused, so let us reset it
        reset();
        return ret;
    }

    int encode(bool value, common::ByteStream& out_stream) override;
    int encode(int32_t value, common::ByteStream& out_stream) override;
    int encode(int64_t value, common::ByteStream& out_stream) override;
    int encode(float value, common::ByteStream& out_stream) override;
    int encode(double value, common::ByteStream& out_stream) override;
};

class DoubleGorillaEncoder : public GorillaEncoder<int64_t> {
   public:
    using GorillaEncoder<int64_t>::encode_batch;

    int do_encode(double value, common::ByteStream& out) {
        int64_t value_long = common::double_to_long(value);
        return GorillaEncoder<int64_t>::do_encode(value_long, out);
    }

    int encode_batch(const double* values, uint32_t count,
                     common::ByteStream& out_stream) override {
        if (count == 0) return common::E_OK;
        if (UNLIKELY(values == nullptr)) return common::E_INVALID_ARG;
        uint32_t i = 0;
        if (UNLIKELY(!first_value_was_written_)) {
            const int64_t first_bits = common::double_to_long(values[0]);
            int ret = write_first(first_bits, out_stream);
            if (UNLIKELY(ret != common::E_OK)) {
                return ret;
            }
            first_value_was_written_ = true;
            i = 1;
        }
        int64_t prev = stored_value_;
        int lead = stored_leading_zeros_;
        int trail = stored_trailing_zeros_;
        uint64_t bit_buf = bit_buffer_;
        int bit_cnt = bit_count_;
        int d_len = drain_len_;
        int ret = common::E_OK;
        for (; i < count; ++i) {
            const int64_t cur = common::double_to_long(values[i]);
            ret = compress_step_64(cur, prev, lead, trail, bit_buf, bit_cnt,
                                   drain_buf_, d_len, out_stream);
            if (UNLIKELY(ret != common::E_OK)) {
                break;
            }
        }
        stored_value_ = prev;
        stored_leading_zeros_ = lead;
        stored_trailing_zeros_ = trail;
        bit_buffer_ = bit_buf;
        bit_count_ = bit_cnt;
        drain_len_ = d_len;
        return ret;
    }

    int flush(common::ByteStream& out) override {
        // ending stream
        double d = GORILLA_ENCODING_ENDING_DOUBLE;
        int ret = do_encode(d, out);
        if (LIKELY(ret == common::E_OK)) {
            ret = flush_bits(out);
        }
        // the encoder may be reused, so let us reset it
        reset();
        return ret;
    }

    int encode(bool value, common::ByteStream& out_stream) override;
    int encode(int32_t value, common::ByteStream& out_stream) override;
    int encode(int64_t value, common::ByteStream& out_stream) override;
    int encode(float value, common::ByteStream& out_stream) override;
    int encode(double value, common::ByteStream& out_stream) override;
};

typedef GorillaEncoder<int32_t> IntGorillaEncoder;
typedef GorillaEncoder<int64_t> LongGorillaEncoder;

template <>
FORCE_INLINE int IntGorillaEncoder::encode(bool value,
                                           common::ByteStream& out_stream) {
    ASSERT(false);
    return common::E_TYPE_NOT_MATCH;
}
template <>
FORCE_INLINE int IntGorillaEncoder::encode(int32_t value,
                                           common::ByteStream& out_stream) {
    return do_encode(value, out_stream);
}
template <>
FORCE_INLINE int IntGorillaEncoder::encode(int64_t value,
                                           common::ByteStream& out_stream) {
    ASSERT(false);
    return common::E_TYPE_NOT_MATCH;
}
template <>
FORCE_INLINE int IntGorillaEncoder::encode(float value,
                                           common::ByteStream& out_stream) {
    ASSERT(false);
    return common::E_TYPE_NOT_MATCH;
}
template <>
FORCE_INLINE int IntGorillaEncoder::encode(double value,
                                           common::ByteStream& out_stream) {
    ASSERT(false);
    return common::E_TYPE_NOT_MATCH;
}
template <>
FORCE_INLINE int IntGorillaEncoder::encode(common::String value,
                                           common::ByteStream& out_stream) {
    ASSERT(false);
    return common::E_TYPE_NOT_MATCH;
}

template <>
FORCE_INLINE int LongGorillaEncoder::encode(bool value,
                                            common::ByteStream& out_stream) {
    ASSERT(false);
    return common::E_TYPE_NOT_MATCH;
}
template <>
FORCE_INLINE int LongGorillaEncoder::encode(int32_t value,
                                            common::ByteStream& out_stream) {
    ASSERT(false);
    return common::E_TYPE_NOT_MATCH;
}
template <>
FORCE_INLINE int LongGorillaEncoder::encode(int64_t value,
                                            common::ByteStream& out_stream) {
    return do_encode(value, out_stream);
}
template <>
FORCE_INLINE int LongGorillaEncoder::encode(float value,
                                            common::ByteStream& out_stream) {
    ASSERT(false);
    return common::E_TYPE_NOT_MATCH;
}
template <>
FORCE_INLINE int LongGorillaEncoder::encode(double value,
                                            common::ByteStream& out_stream) {
    ASSERT(false);
    return common::E_TYPE_NOT_MATCH;
}
template <>
FORCE_INLINE int LongGorillaEncoder::encode(common::String value,
                                            common::ByteStream& out_stream) {
    ASSERT(false);
    return common::E_TYPE_NOT_MATCH;
}

FORCE_INLINE int FloatGorillaEncoder::encode(bool value,
                                             common::ByteStream& out_stream) {
    ASSERT(false);
    return common::E_TYPE_NOT_MATCH;
}
FORCE_INLINE int FloatGorillaEncoder::encode(int32_t value,
                                             common::ByteStream& out_stream) {
    ASSERT(false);
    return common::E_TYPE_NOT_MATCH;
}
FORCE_INLINE int FloatGorillaEncoder::encode(int64_t value,
                                             common::ByteStream& out_stream) {
    ASSERT(false);
    return common::E_TYPE_NOT_MATCH;
}
FORCE_INLINE int FloatGorillaEncoder::encode(float value,
                                             common::ByteStream& out_stream) {
    return do_encode(value, out_stream);
}
FORCE_INLINE int FloatGorillaEncoder::encode(double value,
                                             common::ByteStream& out_stream) {
    ASSERT(false);
    return common::E_TYPE_NOT_MATCH;
}

FORCE_INLINE int DoubleGorillaEncoder::encode(bool value,
                                              common::ByteStream& out_stream) {
    ASSERT(false);
    return common::E_TYPE_NOT_MATCH;
}
FORCE_INLINE int DoubleGorillaEncoder::encode(int32_t value,
                                              common::ByteStream& out_stream) {
    ASSERT(false);
    return common::E_TYPE_NOT_MATCH;
}
FORCE_INLINE int DoubleGorillaEncoder::encode(int64_t value,
                                              common::ByteStream& out_stream) {
    ASSERT(false);
    return common::E_TYPE_NOT_MATCH;
}
FORCE_INLINE int DoubleGorillaEncoder::encode(float value,
                                              common::ByteStream& out_stream) {
    ASSERT(false);
    return common::E_TYPE_NOT_MATCH;
}
FORCE_INLINE int DoubleGorillaEncoder::encode(double value,
                                              common::ByteStream& out_stream) {
    return do_encode(value, out_stream);
}

}  // end namespace storage
#endif  // ENCODING_GORILLA_ENCODER_H
