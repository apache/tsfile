/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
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

#ifndef TSFILE_ENCODING_NUMERIC_BLOCK_H
#define TSFILE_ENCODING_NUMERIC_BLOCK_H

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <vector>
#ifdef _MSC_VER
#include <intrin.h>
#endif

#include "common/db_common.h"

namespace storage {
namespace numeric {

using Bytes = std::vector<uint8_t>;
using Words = std::vector<uint64_t>;

constexpr size_t CAPACITY = 1024;
constexpr size_t HEADER = 6;
constexpr uint8_t VERSION = 1;

inline int width(common::TSDataType type) {
    return type == common::FLOAT || type == common::INT32 ||
                   type == common::DATE
               ? 4
               : 8;
}

inline uint64_t zigzag(uint64_t x) { return (x << 1) ^ (0 - (x >> 63)); }
inline uint64_t unzigzag(uint64_t x) { return (x >> 1) ^ (0 - (x & 1)); }

inline uint64_t sign_extend32(uint64_t word) {
    const uint64_t sign = UINT64_C(1) << 31;
    return ((word & UINT32_MAX) ^ sign) - sign;
}

inline bool little_endian() {
    const uint16_t one = 1;
    return *reinterpret_cast<const unsigned char*>(&one) == 1;
}

inline int bits(uint64_t x) {
    if (!x) return 0;
#ifdef _MSC_VER
    unsigned long index;
    if (_BitScanReverse(&index, static_cast<uint32_t>(x >> 32))) {
        return 33 + static_cast<int>(index);
    }
    _BitScanReverse(&index, static_cast<uint32_t>(x));
    return 1 + static_cast<int>(index);
#else
    return 64 - __builtin_clzll(x);
#endif
}

inline uint64_t mask(int n) {
    return n == 64 ? UINT64_MAX : (UINT64_C(1) << n) - 1;
}

template <typename To, typename From>
inline To copy_bits(From value) {
    static_assert(sizeof(To) == sizeof(From), "Mismatched word widths");
    To result;
    std::memcpy(&result, &value, sizeof(result));
    return result;
}

// Propagated only within a block, caught at the Decoder API boundary.
struct InvalidBlock {};
inline void require(bool ok) {
    if (!ok) throw InvalidBlock();
}

class Writer {
   public:
    explicit Writer(size_t capacity = 0) : offset_(0) {
        data_.reserve(capacity);
    }
    const Bytes& bytes() const { return data_; }
    size_t size() const { return data_.size(); }

    void put(uint64_t value, int width) {
        while (width > 0) {
            if (!offset_) data_.push_back(0);
            int take = std::min(width, 8 - offset_);
            data_.back() |=
                static_cast<uint8_t>((value & mask(take)) << offset_);
            value >>= take;
            offset_ = (offset_ + take) & 7;
            width -= take;
        }
    }

    void octet(uint8_t value) {
        if (offset_ == 0) {
            data_.push_back(value);
        } else {
            put(value, 8);
        }
    }
    void varint(uint64_t value) {
        while (value >= 128) {
            octet(static_cast<uint8_t>(value | 128));
            value >>= 7;
        }
        octet(static_cast<uint8_t>(value));
    }

    void append(const Bytes& payload) {
        if (!offset_) {
            data_.insert(data_.end(), payload.begin(), payload.end());
        } else {
            for (uint8_t b : payload) octet(b);
        }
    }

    // The raw body begins on a byte boundary immediately after the header.
    void raw(const Words& values, int width) {
        require(!offset_);
        if (!little_endian()) {
            for (uint64_t value : values) put(value, width * 8);
            return;
        }
        size_t start = data_.size();
        data_.resize(start + values.size() * width);
        if (width == 8) {
            std::memcpy(data_.data() + start, values.data(), values.size() * 8);
        } else {
            for (size_t i = 0; i < values.size(); ++i) {
                std::memcpy(data_.data() + start + 4 * i, &values[i], 4);
            }
        }
    }

   private:
    int offset_;
    Bytes data_;
};

class Reader {
   public:
    explicit Reader(const Bytes& data) : data_(data), offset_(0) {}
    uint64_t get(int width) {
        require(width >= 0 && width <= 64 &&
                static_cast<size_t>(width) <= data_.size() * 8 - offset_);
        size_t at = offset_ >> 3;
        if (little_endian() && data_.size() - at >= 8) {
            int bit = static_cast<int>(offset_ & 7);
            uint64_t word;
            std::memcpy(&word, data_.data() + at, sizeof(word));
            word >>= bit;
            // The bounds check above also covers the optional ninth byte.
            if (bit + width > 64) {
                word |= static_cast<uint64_t>(data_[at + 8]) << (64 - bit);
            }
            offset_ += width;
            return word & mask(width);
        }
        uint64_t v = 0;
        for (int shift = 0; shift < width;) {
            int offset = static_cast<int>(offset_ & 7);
            int take = std::min(width - shift, 8 - offset);
            v |= ((data_[offset_ >> 3] >> offset) & mask(take)) << shift;
            offset_ += take;
            shift += take;
        }
        return v;
    }

    uint8_t octet() {
        if (offset_ & 7) return static_cast<uint8_t>(get(8));
        size_t index = offset_ >> 3;
        require(index < data_.size());
        offset_ += 8;
        return data_[index];
    }
    uint64_t varint() {
        uint64_t v = 0;
        for (int shift = 0;; shift += 7) {
            uint8_t part = octet();
            require(shift < 63 || part == 1);
            v |= static_cast<uint64_t>(part & 127) << shift;
            if (part < 128) {
                require(!shift || part);
                return v;
            }
        }
    }

    size_t bounded(size_t limit) {
        uint64_t v = varint();
        require(v <= limit);
        return static_cast<size_t>(v);
    }

    void finish() {
        size_t remaining = data_.size() * 8 - offset_;
        require(remaining < 8 && get(static_cast<int>(remaining)) == 0);
    }

   private:
    const Bytes& data_;
    size_t offset_;
};

void encode_integer(common::TSEncoding, const Words&, int, Writer&);
void decode_integer(common::TSEncoding, Reader&, Words&, int);
void encode_floating(common::TSEncoding, const Words&, Writer&);
void decode_floating(common::TSEncoding, Reader&, Words&);
void encode_corad(const Words&, Writer&);
void decode_corad(Reader&, Words&);
void encode_prediction(common::TSEncoding, const Words&, Writer&);
void decode_prediction(common::TSEncoding, Reader&, Words&);
void encode_fpzip(const Words&, Writer&);
void decode_fpzip(Reader&, Words&);
void encode_fpcompress(const Words&, bool, Writer&);
void decode_fpcompress(Reader&, Words&, bool);
void encode_adaptive(common::TSEncoding, const Words&, common::TSDataType,
                     Writer&);
void decode_adaptive(common::TSEncoding, Reader&, Words&, common::TSDataType);
void encode_bos(const Words&, Writer&);
void decode_bos(Reader&, Words&);
bool encode_rans(const Words&, Writer&, size_t budget);
void decode_rans(Reader&, Words&);

}  // namespace numeric
}  // namespace storage
#endif  // TSFILE_ENCODING_NUMERIC_BLOCK_H
