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

#include "encoding/numeric/block.h"

namespace storage {
namespace numeric {
namespace {

constexpr int PFOR_GROUP = 128;
constexpr int MODEL_GROUP = 512;
constexpr int COUNTS[] = {240, 120, 60, 30, 20, 15, 12, 10,
                          8,   7,   6,  5,  4,  3,  2,  1};
constexpr int WIDTHS[] = {0, 0, 1, 2, 3, 4, 5, 6, 7, 8, 10, 12, 15, 20, 30, 60};

// Interpret the modular difference as a signed word of the original width.
// Signed overflow must not participate in the prediction or reconstruction.
uint64_t difference(uint64_t x, uint64_t y, int w) {
    uint64_t d = x - y;
    return w == 4 ? sign_extend32(d) : d;
}

int64_t nearest(int64_t v, int divisor) {
    return (v + (v < 0 ? -divisor / 2 : divisor / 2)) / divisor;
}

uint64_t prediction(uint64_t base, int64_t rise, int i, int n) {
    return base + static_cast<uint64_t>(nearest(rise * i, std::max(1, n - 1)));
}

// Quantize the intercept and total rise of the least-squares line. Both
// implementations use the same centered sums and round ties away from zero.
void fit(const uint64_t* x, int n, int w, Writer& out) {
    int64_t sum = 0, covariance = 0;
    for (int i = 0; i < n; i++) {
        int64_t y = copy_bits<int64_t>(difference(x[i], x[0], w));
        if (y < -(INT64_C(1) << 40) || y > (INT64_C(1) << 40)) {
            // Constant model for ranges that would overflow the centered sum.
            sum = covariance = 0;
            break;
        }
        sum += y;
        covariance += (2 * i - n + 1) * y;
    }
    int64_t rise = nearest(6 * covariance, n * (n + 1));
    uint64_t base =
        x[0] + static_cast<uint64_t>(nearest(2 * sum - n * rise, 2 * n));
    out.put(base, w * 8);
    out.varint(zigzag(static_cast<uint64_t>(rise)));
    uint64_t residuals = 0;
    for (int i = 0; i < n; i++) {
        residuals |= zigzag(difference(x[i], prediction(base, rise, i, n), w));
    }
    int b = bits(residuals);
    out.octet(static_cast<uint8_t>(b));
    for (int i = 0; i < n; i++) {
        out.put(zigzag(difference(x[i], prediction(base, rise, i, n), w)), b);
    }
}

void reconstruct(Reader& in, uint64_t* x, int n, int w) {
    uint64_t base = in.get(w * 8);
    int64_t rise = copy_bits<int64_t>(unzigzag(in.varint()));
    int b = in.octet();
    require(b <= w * 8 && rise >= -(INT64_C(1) << 42) &&
            rise <= (INT64_C(1) << 42));
    for (int i = 0; i < n; i++) {
        x[i] =
            (prediction(base, rise, i, n) + unzigzag(in.get(b))) & mask(w * 8);
    }
}

// FastPFOR groups the low bits of 128 values, positions and high bits in
// three streams. The high bit is implicit if the exception width is one.
void patch(const Words& v, Writer& out) {
    size_t start = 0;
    for (; start + PFOR_GROUP <= v.size(); start += PFOR_GROUP) {
        int histogram[33] = {};
        int max_width = 0;
        for (size_t i = start; i < start + PFOR_GROUP; i++) {
            int b = bits(v[i]);
            histogram[b]++;
            max_width = std::max(max_width, b);
        }
        int best = max_width, cost = max_width * PFOR_GROUP, exceptions = 0,
            above = 0;
        for (int b = max_width - 1; b >= 0; b--) {
            above += histogram[b + 1];
            int patch_bits = max_width - b == 1 ? 0 : max_width - b;
            int trial = b * PFOR_GROUP + 8 + above * (8 + patch_bits);
            if (trial < cost) {
                cost = trial;
                best = b;
                exceptions = above;
            }
        }
        out.octet(static_cast<uint8_t>(best));
        out.octet(static_cast<uint8_t>(exceptions));
        for (int i = 0; i < PFOR_GROUP; i++) out.put(v[start + i], best);
        if (exceptions) {
            out.octet(static_cast<uint8_t>(max_width - best));
            for (int i = 0; i < PFOR_GROUP; i++) {
                if ((v[start + i] >> best) != 0)
                    out.octet(static_cast<uint8_t>(i));
            }
            if (max_width - best > 1) {
                for (int i = 0; i < PFOR_GROUP; i++) {
                    uint64_t high = v[start + i] >> best;
                    if (high) out.put(high, max_width - best);
                }
            }
        }
    }
    for (; start < v.size(); start++) out.varint(v[start]);
}

void unpatch(Reader& in, Words& x, int shift) {
    size_t start = 0;
    uint8_t positions[PFOR_GROUP];
    for (; start + PFOR_GROUP <= x.size(); start += PFOR_GROUP) {
        int b = in.octet();
        int exceptions = in.octet();
        require(b <= 32 && exceptions <= PFOR_GROUP);
        for (int i = 0; i < PFOR_GROUP; i++) x[start + i] |= in.get(b) << shift;
        if (exceptions) {
            int extra = in.octet();
            require(extra > 0 && b + extra <= 32);
            for (int i = 0; i < exceptions; i++) {
                uint8_t p = in.octet();
                require(p < PFOR_GROUP && (i == 0 || p > positions[i - 1]));
                positions[i] = p;
            }
            for (int i = 0; i < exceptions; i++) {
                uint64_t high = extra == 1 ? 1 : in.get(extra);
                require(high != 0);
                x[start + positions[i]] |= high << (shift + b);
            }
        }
    }
    for (; start < x.size(); start++) {
        uint64_t value = in.varint();
        require(value <= UINT32_MAX);
        x[start] |= value << shift;
    }
}

void simple(const Words& v, Writer& out) {
    for (size_t i = 0; i < v.size();) {
        int selector = 0;
        while (selector < 15) {
            size_t n = std::min<size_t>(COUNTS[selector], v.size() - i);
            size_t j = 0;
            while (j < n && bits(v[i + j]) <= WIDTHS[selector]) j++;
            if (j == n) break;
            selector++;
        }
        size_t n = std::min<size_t>(COUNTS[selector], v.size() - i);
        int b = WIDTHS[selector];
        uint64_t word = static_cast<uint64_t>(selector) << 60;
        for (size_t j = 0; j < n; j++) word |= v[i + j] << (b * j);
        out.put(word, 64);
        i += n;
    }
}

void unsimple(Reader& in, Words& x, int shift) {
    for (size_t i = 0; i < x.size();) {
        uint64_t word = in.get(64);
        int selector = static_cast<int>(word >> 60);
        word &= mask(60);
        size_t count = std::min<size_t>(COUNTS[selector], x.size() - i);
        int b = WIDTHS[selector];
        for (size_t j = 0; j < count; j++) {
            uint64_t value = word & mask(b);
            require(value <= UINT32_MAX);
            x[i++] |= value << shift;
            word >>= b;
        }
        require(word == 0);
    }
}

void stream(Words& v, Writer& out) {
    Bytes control((v.size() + 3) / 4);
    for (size_t i = v.size(); i-- > 0;) {
        if (i != 0) v[i] = static_cast<uint32_t>(v[i] - v[i - 1]);
        int code = std::max(0, bits(v[i]) - 1) / 8;
        control[i / 4] |= static_cast<uint8_t>(code << (2 * (i % 4)));
    }
    out.append(control);
    for (size_t i = 0; i < v.size(); i++) {
        int code = (control[i / 4] >> (2 * (i % 4))) & 3;
        out.put(v[i], 8 * (code + 1));
    }
}

void unstream(Reader& in, Words& x, int shift) {
    Bytes control((x.size() + 3) / 4);
    for (uint8_t& b : control) b = in.octet();
    if (x.size() % 4 != 0)
        require((control.back() >> (2 * (x.size() % 4))) == 0);
    uint64_t v = 0;
    for (size_t i = 0; i < x.size(); i++) {
        int code = (control[i / 4] >> (2 * (i % 4))) & 3;
        v = static_cast<uint32_t>(v + in.get(8 * (code + 1)));
        x[i] |= v << shift;
    }
}

void encode_limbs(common::TSEncoding codec, const Words& x, int w, bool mapped,
                  Writer& out) {
    Words limb(x.size());
    for (int shift = 0; shift < w * 8; shift += 32) {
        for (size_t i = 0; i < x.size(); i++) {
            // Map the signed value before splitting it into 32-bit limbs.
            uint64_t word = mapped ? zigzag(difference(x[i], 0, w)) : x[i];
            limb[i] = (word >> shift) & UINT32_MAX;
        }
        switch (codec) {
            case common::FASTPFOR:
                patch(limb, out);
                break;
            case common::SIMPLE8B:
                simple(limb, out);
                break;
            case common::SVB:
                stream(limb, out);
                break;
            default:
                throw InvalidBlock();
        }
    }
}
}  // namespace

void encode_integer(common::TSEncoding codec, const Words& x, int w,
                    Writer& out) {
    if (codec == common::DBP) {
        out.put(x[0], w * 8);
        for (size_t i = 1; i < x.size(); i++) {
            out.varint(zigzag(difference(x[i], x[i - 1], w)));
        }
    } else if (codec == common::LECO) {
        for (size_t start = 0; start < x.size(); start += MODEL_GROUP) {
            fit(&x[start],
                std::min(MODEL_GROUP, static_cast<int>(x.size() - start)), w,
                out);
        }
    } else if (codec == common::SVB) {
        encode_limbs(codec, x, w, false, out);
    } else {
        uint64_t sign = UINT64_C(1) << (8 * w - 1);
        if (std::none_of(x.begin(), x.end(),
                         [sign](uint64_t v) { return (v & sign) != 0; })) {
            out.octet(0);
            encode_limbs(codec, x, w, false, out);
            return;
        }
        Writer direct, mapped;
        encode_limbs(codec, x, w, false, direct);
        encode_limbs(codec, x, w, true, mapped);
        const bool use_mapping = mapped.size() < direct.size();
        out.octet(use_mapping ? 1 : 0);
        out.append(use_mapping ? mapped.bytes() : direct.bytes());
    }
}

void decode_integer(common::TSEncoding codec, Reader& in, Words& x, int w) {
    if (codec == common::DBP) {
        x[0] = in.get(w * 8);
        for (size_t i = 1; i < x.size(); i++) {
            uint64_t delta = in.varint();
            require(w == 8 || delta <= UINT32_MAX);
            x[i] = (x[i - 1] + unzigzag(delta)) & mask(w * 8);
        }
    } else if (codec == common::LECO) {
        for (size_t start = 0; start < x.size(); start += MODEL_GROUP) {
            reconstruct(
                in, &x[start],
                std::min(MODEL_GROUP, static_cast<int>(x.size() - start)), w);
        }
    } else {
        int mapping = codec == common::SVB ? 0 : in.octet();
        require(mapping <= 1);
        std::fill(x.begin(), x.end(), 0);
        for (int shift = 0; shift < w * 8; shift += 32) {
            switch (codec) {
                case common::FASTPFOR:
                    unpatch(in, x, shift);
                    break;
                case common::SIMPLE8B:
                    unsimple(in, x, shift);
                    break;
                case common::SVB:
                    unstream(in, x, shift);
                    break;
                default:
                    throw InvalidBlock();
            }
        }
        if (mapping) {
            for (uint64_t& word : x) {
                word = unzigzag(word) & mask(w * 8);
            }
        }
    }
}

}  // namespace numeric
}  // namespace storage
