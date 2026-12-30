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

#include <array>

#include "encoding/numeric/block.h"

namespace storage {
namespace numeric {
namespace {

constexpr uint64_t TOP = UINT64_C(1) << 32;
constexpr uint64_t HALF = TOP / 2;
constexpr uint64_t QUARTER = TOP / 4;
constexpr int ZERO = 64;

uint64_t ordered(uint64_t word) {
    return word ^ ((word >> 63) ? UINT64_MAX : (UINT64_C(1) << 63));
}

// Full-precision 1D FPZIP. With at most 1024 samples, the adaptive model
// starts at 129 and never needs rescaling. The 32-bit interval has room for
// a uniform alphabet of up to 16 bits at every renormalization point.
class Interval {
   public:
    Interval() { frequency.fill(1); }

    void start(Reader& in) {
        for (int i = 0; i < 32; i++) code_ = (code_ << 1) | in.get(1);
    }
    void finish(Writer& out) {
        pending_++;
        emit(out, low_ < QUARTER ? 0 : 1);
        out.put(0, 30);
    }
    void check_end() const {
        require(code_ == (low_ < QUARTER ? QUARTER : HALF));
    }
    int point(int scale) const {
        require(low_ <= code_ && code_ <= high_);
        return static_cast<int>(((code_ - low_ + 1) * scale - 1) /
                                (high_ - low_ + 1));
    }

    void write(Writer& out, int start, int freq, int scale) {
        shrink(start, freq, scale);
        for (uint64_t base = offset(); base != TOP; base = offset()) {
            if (base == QUARTER) {
                pending_++;
            } else {
                emit(out, base == 0 ? 0 : 1);
            }
            normalize(base);
        }
    }

    void read(Reader& in, int start, int freq, int scale) {
        shrink(start, freq, scale);
        for (uint64_t base = offset(); base != TOP; base = offset()) {
            normalize(base);
            code_ = ((code_ - base) << 1) | in.get(1);
        }
    }

    std::array<int, 129> frequency;
    int total = 129;

   private:
    void shrink(int start, int freq, int scale) {
        const uint64_t span = high_ - low_ + 1;
        high_ = low_ + span * (start + freq) / scale - 1;
        low_ += span * start / scale;
    }
    uint64_t offset() const {
        if (high_ < HALF) return 0;
        if (low_ >= HALF) return HALF;
        if (low_ >= QUARTER && high_ < 3 * QUARTER) return QUARTER;
        return TOP;
    }
    void normalize(uint64_t base) {
        low_ = (low_ - base) << 1;
        high_ = ((high_ - base) << 1) | 1;
    }
    void emit(Writer& out, int bit) {
        out.put(bit, 1);
        while (pending_ > 0) {
            out.put(bit ^ 1, 1);
            pending_--;
        }
    }
    uint64_t low_ = 0;
    uint64_t high_ = TOP - 1;
    uint64_t code_ = 0;
    int pending_ = 0;
};
}  // namespace

void encode_fpzip(const Words& words, Writer& out) {
    Interval model;
    uint64_t prediction = ordered(0);
    for (uint64_t word : words) {
        uint64_t value = ordered(word);
        bool smaller = value < prediction;
        uint64_t delta = smaller ? prediction - value : value - prediction;
        int width = bits(delta);
        int symbol = smaller ? ZERO - width : ZERO + width;
        int start = 0;
        for (int s = 0; s < symbol; s++) start += model.frequency[s];
        model.write(out, start, model.frequency[symbol]++, model.total++);
        for (int shift = 0; shift < width - 1; shift += 16) {
            int scale = 1 << std::min(16, width - 1 - shift);
            model.write(out, static_cast<int>((delta >> shift) & (scale - 1)),
                        1, scale);
        }
        prediction = value;
    }
    model.finish(out);
}

void decode_fpzip(Reader& in, Words& words) {
    Interval model;
    model.start(in);
    uint64_t prediction = ordered(0);
    for (uint64_t& word : words) {
        int point = model.point(model.total);
        int symbol = 0, start = 0;
        while (start + model.frequency[symbol] <= point) {
            start += model.frequency[symbol++];
        }
        model.read(in, start, model.frequency[symbol]++, model.total++);
        int width = std::abs(symbol - ZERO);
        uint64_t delta = width == 0 ? 0 : UINT64_C(1) << (width - 1);
        for (int shift = 0; shift < width - 1; shift += 16) {
            int scale = 1 << std::min(16, width - 1 - shift);
            int part = model.point(scale);
            model.read(in, part, 1, scale);
            delta |= static_cast<uint64_t>(part) << shift;
        }
        uint64_t value =
            symbol < ZERO ? prediction - delta : prediction + delta;
        require((symbol < ZERO && value < prediction) ||
                (symbol > ZERO && value > prediction) ||
                (symbol == ZERO && value == prediction));
        word = value >> 63 ? value ^ (UINT64_C(1) << 63) : ~value;
        prediction = value;
    }
    model.check_end();
}

}  // namespace numeric
}  // namespace storage
