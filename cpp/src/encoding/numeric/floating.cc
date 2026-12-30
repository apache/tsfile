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

#include "encoding/numeric/decimal.h"

namespace storage {
namespace numeric {
namespace {

using decimal::EXCEPTION;
using decimal::LIMIT;
using decimal::POWERS;

constexpr int LEADING[] = {0, 8, 12, 16, 18, 20, 22, 24};
constexpr uint64_t INVALID = UINT64_C(1) << 63;
constexpr int BUFF_SCALE = 10000;

// Decompose fixed-point offsets into big-endian byte planes. The top plane
// may be partial. A bitmap and literal words preserve all out-of-grid values.
void buff(const Words& x, Writer& out) {
    std::vector<int64_t> scaled(x.size());
    int64_t base = LIMIT, largest = -LIMIT;
    size_t exceptions = 0;
    for (size_t i = 0; i < x.size(); i++) {
        int64_t s = decimal::exact(x[i], BUFF_SCALE, false);
        scaled[i] = s;
        if (s == EXCEPTION) {
            exceptions++;
        } else {
            base = std::min(base, s);
            largest = std::max(largest, s);
        }
    }
    if (exceptions == x.size()) base = largest = 0;
    int b = bits(static_cast<uint64_t>(largest - base));
    out.varint(zigzag(static_cast<uint64_t>(base)));
    out.octet(static_cast<uint8_t>(b | (exceptions == 0 ? 0 : 128)));
    if (exceptions) {
        for (int64_t v : scaled) out.put(v == EXCEPTION ? 1 : 0, 1);
        for (size_t i = 0; i < x.size(); i++) {
            if (scaled[i] == EXCEPTION) out.put(x[i], 64);
        }
    }
    for (int shift = ((b + 7) / 8 - 1) * 8; shift >= 0; shift -= 8) {
        for (int64_t v : scaled) {
            if (v != EXCEPTION)
                out.put(static_cast<uint64_t>(v - base) >> shift,
                        std::min(8, b - shift));
        }
    }
}

void unbuff(Reader& in, Words& x) {
    int64_t base = copy_bits<int64_t>(unzigzag(in.varint()));
    int tag = in.octet();
    int b = tag & 127;
    require(base >= -LIMIT && base <= LIMIT && b <= 54);
    Bytes exception(x.size());
    std::fill(x.begin(), x.end(), 0);
    if ((tag & 128) != 0) {
        for (uint8_t& e : exception) e = static_cast<uint8_t>(in.get(1));
        for (size_t i = 0; i < x.size(); i++) {
            if (exception[i]) x[i] = in.get(64);
        }
    }
    for (int shift = ((b + 7) / 8 - 1) * 8; shift >= 0; shift -= 8) {
        for (size_t i = 0; i < x.size(); i++) {
            if (!exception[i]) x[i] |= in.get(std::min(8, b - shift)) << shift;
        }
    }
    for (size_t i = 0; i < x.size(); i++) {
        if (!exception[i]) {
            int64_t coordinate = base + static_cast<int64_t>(x[i]);
            require(coordinate <= LIMIT);
            x[i] = decimal::restore(coordinate, BUFF_SCALE, false);
        }
    }
}

int exponent(uint64_t word) {
    return static_cast<int>((word >> 52) & 2047) - 1023;
}

int decimal_order(double value) {
    int order = 0;
    while (order < 16 && value >= static_cast<double>(POWERS[order + 1]))
        order++;
    if (order > 0) return order;
    while (order > -16 && value < 1.0 / static_cast<double>(POWERS[-order]))
        order--;
    return order;
}

uint64_t reverse(uint64_t value, int width) {
    constexpr uint64_t odd = UINT64_C(0x5555555555555555);
    constexpr uint64_t pairs = UINT64_C(0x3333333333333333);
    constexpr uint64_t nibbles = UINT64_C(0x0f0f0f0f0f0f0f0f);
    constexpr uint64_t bytes = UINT64_C(0x00ff00ff00ff00ff);
    constexpr uint64_t halves = UINT64_C(0x0000ffff0000ffff);
    value = ((value & odd) << 1) | ((value >> 1) & odd);
    value = ((value & pairs) << 2) | ((value >> 2) & pairs);
    value = ((value & nibbles) << 4) | ((value >> 4) & nibbles);
    value = ((value & bytes) << 8) | ((value >> 8) & bytes);
    value = ((value & halves) << 16) | ((value >> 16) & halves);
    value = (value << 32) | (value >> 32);
    return value >> (64 - width);
}

uint64_t restore_pongo(uint64_t prime, int zeros) {
    int available = 52 - std::max(0, exponent(prime));
    if (available <= 0) return INVALID;
    uint64_t fraction = reverse(prime, available);
    if (fraction == 0) return INVALID;
    int d = 1;
    while (d < 16 && fraction >= POWERS[d]) d++;
    d += zeros;
    if (d > 16) return INVALID;
    uint64_t integral =
        static_cast<uint64_t>(std::fabs(copy_bits<double>(prime)));
    if (integral > (LIMIT - fraction) / POWERS[d]) return INVALID;
    int64_t coordinate = static_cast<int64_t>(integral * POWERS[d] + fraction);
    return decimal::restore(prime >> 63 ? -coordinate : coordinate, POWERS[d],
                            false);
}

uint64_t restore_elf(uint64_t prime, int beta) {
    double magnitude = std::fabs(copy_bits<double>(prime));
    if (!(magnitude > 0 && magnitude < static_cast<double>(POWERS[16])))
        return INVALID;
    int alpha = beta - decimal_order(magnitude) - 1;
    if (alpha < 0 || alpha > 16) return INVALID;
    double scale = static_cast<double>(POWERS[alpha]);
    double restored =
        beta == 0 ? 1.0 / scale : std::ceil(magnitude * scale) / scale;
    return copy_bits<uint64_t>(prime >> 63 ? -restored : restored);
}

int pongo(uint64_t word, int d, uint64_t& prime) {
    int64_t coordinate = decimal::exact(word, POWERS[d], false);
    if (coordinate == EXCEPTION) return -1;
    uint64_t fraction =
        static_cast<uint64_t>(coordinate < 0 ? -coordinate : coordinate) %
        POWERS[d];
    int available = 52 - std::max(0, exponent(word));
    if (fraction == 0 || bits(fraction) > available) return -1;
    int zeros = 0;
    while (zeros < d - 1 && fraction < POWERS[d - zeros - 1]) zeros++;
    uint64_t candidate =
        (word & ~mask(available)) | reverse(fraction, available);
    if (restore_pongo(candidate, zeros) != word) return -1;
    prime = candidate;
    return zeros;
}

int elf(uint64_t word, int d, uint64_t& prime) {
    int erase = 52 - exponent(word) - bits(POWERS[d] - 1);
    if (erase <= 4 || erase > 52) return -1;
    uint64_t candidate = word & ~mask(erase);
    int beta = d + decimal_order(std::fabs(copy_bits<double>(word))) + 1;
    if (candidate == word || beta < 1 || beta > 15) return -1;
    if (restore_elf(candidate, beta) != word) {
        beta = 0;
        if (restore_elf(candidate, beta) != word) return -1;
    }
    prime = candidate;
    return beta;
}

// Chimp leading buckets for Elf, reusable significant windows for Elf+,
// exact (unbucketed) leading/trailing boundaries for Pongo.
class Window {
   public:
    explicit Window(common::TSEncoding codec) : codec_(codec) {}

    void write(uint64_t diff, Writer& out) {
        if (diff == 0) {
            out.put(0, 2);
            return;
        }
        int l = 64 - bits(diff);
        int t = bits(diff & (0 - diff)) - 1;
        int bucket = 7;
        while (LEADING[bucket] > l) bucket--;
        if (codec_ != common::PONGO) l = LEADING[bucket];
        if (leading_ >= 0 && t >= trailing_ &&
            (codec_ == common::PONGO
                 ? l >= leading_
                 : l == leading_ && (codec_ == common::ELF_PLUS ||
                                     (trailing_ == 0 && t <= 6)))) {
            out.put(1, 2);
        } else {
            leading_ = l;
            trailing_ = codec_ == common::ELF && t <= 6 ? 0 : t;
            out.put(trailing_ == 0 ? 2 : 3, 2);
            if (codec_ == common::PONGO)
                out.put(l, 6);
            else
                out.put(bucket, 3);
            if (trailing_ != 0) out.put(64 - leading_ - trailing_, 6);
        }
        out.put(diff >> trailing_, 64 - leading_ - trailing_);
    }
    uint64_t read(Reader& in) {
        int mode = static_cast<int>(in.get(2));
        if (mode == 0) return 0;
        if (mode == 1) {
            require(leading_ >= 0);
        } else {
            leading_ = codec_ == common::PONGO ? static_cast<int>(in.get(6))
                                               : LEADING[in.get(3)];
            trailing_ = 0;
            if (mode == 3) {
                int b = static_cast<int>(in.get(6));
                require(b > 0 && b + leading_ < 64);
                trailing_ = 64 - b - leading_;
            }
        }
        uint64_t diff = in.get(64 - leading_ - trailing_) << trailing_;
        require(diff != 0);
        return diff;
    }

   private:
    common::TSEncoding codec_;
    int leading_ = -1;
    int trailing_ = 0;
};

void transform(common::TSEncoding codec, const Words& x, Writer& out) {
    Window window(codec);
    uint64_t previous = 0;
    int previous_tag = -1;
    for (size_t i = 0; i < x.size(); i++) {
        uint64_t word = x[i], prime = word;
        int d = decimal::places(word);
        int tag = -1;
        if (d > 0) {
            tag = codec == common::PONGO ? pongo(word, d, prime)
                                         : elf(word, d, prime);
        }
        out.put(tag < 0 ? 0 : 1, 1);
        if (tag >= 0) {
            bool reuse = codec == common::ELF_PLUS && tag == previous_tag;
            if (codec == common::ELF_PLUS) out.put(reuse ? 1 : 0, 1);
            if (!reuse) out.put(tag, 4);
            previous_tag = tag;
        }
        if (i == 0)
            out.put(prime, 64);
        else
            window.write(prime ^ previous, out);
        previous = prime;
    }
}

void inverse(common::TSEncoding codec, Reader& in, Words& x) {
    Window window(codec);
    uint64_t previous = 0;
    int previous_tag = -1;
    for (size_t i = 0; i < x.size(); i++) {
        bool changed = in.get(1) != 0;
        if (changed) {
            if (codec != common::ELF_PLUS || in.get(1) == 0)
                previous_tag = static_cast<int>(in.get(4));
            require(previous_tag >= 0);
        }
        uint64_t prime = i == 0 ? in.get(64) : previous ^ window.read(in);
        previous = prime;
        if (changed) {
            x[i] = codec == common::PONGO ? restore_pongo(prime, previous_tag)
                                          : restore_elf(prime, previous_tag);
            require(x[i] != INVALID);
        } else {
            x[i] = prime;
        }
    }
}

}  // namespace

void encode_floating(common::TSEncoding codec, const Words& x, Writer& out) {
    decimal::ScopedEnvironment environment;
    switch (codec) {
        case common::BUFF:
            return buff(x, out);
        case common::CORAD:
            return encode_corad(x, out);
        case common::PONGO:
        case common::ELF:
        case common::ELF_PLUS:
            return transform(codec, x, out);
        default:
            throw InvalidBlock();
    }
}

void decode_floating(common::TSEncoding codec, Reader& in, Words& x) {
    decimal::ScopedEnvironment environment;
    switch (codec) {
        case common::BUFF:
            return unbuff(in, x);
        case common::CORAD:
            return decode_corad(in, x);
        case common::PONGO:
        case common::ELF:
        case common::ELF_PLUS:
            return inverse(codec, in, x);
        default:
            throw InvalidBlock();
    }
}

}  // namespace numeric
}  // namespace storage
