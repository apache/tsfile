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

#include <cmath>

#include "encoding/numeric/block.h"

namespace storage {
namespace numeric {
namespace {

constexpr size_t SEGMENT = 40;
constexpr size_t ATOMS = 4;

// Store the fitted center/scale, and explicitly round multiplication before
// addition. A fused operation would make the XOR repair platform dependent.
uint64_t prediction(uint64_t z, double center, double scale) {
    volatile double product = copy_bits<double>(z) * scale;
    double value = product + center;
    return std::isfinite(value) ? copy_bits<uint64_t>(value) : 0;
}

uint64_t reference(const Words& z, size_t i, size_t selector) {
    if (!selector) return i == 0 ? 0 : z[i - 1];
    size_t distance = (selector + 1) / 2;
    uint64_t sign = (selector & 1) == 0 ? UINT64_C(1) << 63 : 0;
    return z[i - distance * SEGMENT] ^ sign;
}

void sparse(uint64_t value, Writer& out) {
    int b = bits(value);
    out.put(b ? 1 : 0, 1);
    if (b > 0) {
        out.put(b - 1, 6);
        out.put(value, b - 1);
    }
}

uint64_t residual(Reader& in) {
    if (in.get(1) == 0) return 0;
    int b = static_cast<int>(in.get(6));
    return (UINT64_C(1) << b) | in.get(b);
}

}  // namespace

void encode_corad(const Words& words, Writer& out) {
    bool constant = true;
    double magnitude = 0;
    size_t finite = 0;
    for (uint64_t word : words) {
        constant = constant && word == words[0];
        double value = copy_bits<double>(word);
        if (std::isfinite(value)) {
            magnitude = std::max(magnitude, std::fabs(value));
            finite++;
        }
    }
    if (constant) {
        out.octet(0);
        out.put(words[0], 64);
        return;
    }

    double center = 0, scale = 1;
    if (magnitude > 0) {
        for (uint64_t word : words) {
            double v = copy_bits<double>(word);
            if (std::isfinite(v)) center += v / magnitude;
        }
        center /= static_cast<double>(finite);
        double sum = 0;
        for (uint64_t word : words) {
            double v = copy_bits<double>(word);
            if (std::isfinite(v)) {
                double diff = v / magnitude - center;
                volatile double square = diff * diff;
                sum += square;
            }
        }
        center *= magnitude;
        if (!std::isfinite(center)) center = 0;
        double deviation =
            std::sqrt(sum / static_cast<double>(finite)) * magnitude;
        if (std::isfinite(deviation) && deviation > 0) scale = deviation;
    }
    out.octet(1);
    out.put(copy_bits<uint64_t>(center), 64);
    out.put(copy_bits<uint64_t>(scale), 64);

    Words z(words.size());
    for (size_t i = 0; i < words.size(); i++) {
        double v = (copy_bits<double>(words[i]) - center) / scale;
        if (std::isfinite(v)) z[i] = copy_bits<uint64_t>(v);
    }
    // Pick a sparse signed projection onto a dictionary of the four most
    // recent segments. Selector 0 predicts from the preceding sample.
    for (size_t start = 0; start < words.size(); start += SEGMENT) {
        size_t end = std::min(words.size(), start + SEGMENT);
        int best = INT32_MAX;
        size_t selector = 0;
        for (size_t s = 0; s <= 2 * std::min(ATOMS, start / SEGMENT); s++) {
            int cost = 0;
            for (size_t i = start; i < end; i++) {
                int b = bits(z[i] ^ reference(z, i, s));
                cost += b == 0 ? 1 : b + 6;
            }
            if (cost < best) {
                best = cost;
                selector = s;
            }
        }
        out.put(selector, 4);
        for (size_t i = start; i < end; i++)
            sparse(z[i] ^ reference(z, i, selector), out);
    }
    for (size_t i = 0; i < words.size(); i++) {
        sparse(words[i] ^ prediction(z[i], center, scale), out);
    }
}

void decode_corad(Reader& in, Words& x) {
    int mode = in.octet();
    if (mode == 0) {
        std::fill(x.begin(), x.end(), in.get(64));
        return;
    }
    require(mode == 1);
    double center = copy_bits<double>(in.get(64));
    double scale = copy_bits<double>(in.get(64));
    require(std::isfinite(center) && std::isfinite(scale) && scale > 0);
    for (size_t start = 0; start < x.size(); start += SEGMENT) {
        size_t selector = static_cast<size_t>(in.get(4));
        require(selector <= 2 * std::min(ATOMS, start / SEGMENT));
        for (size_t i = start; i < std::min(x.size(), start + SEGMENT); i++) {
            x[i] = reference(x, i, selector) ^ residual(in);
            require(std::isfinite(copy_bits<double>(x[i])));
        }
    }
    for (uint64_t& v : x) v = prediction(v, center, scale) ^ residual(in);
}

}  // namespace numeric
}  // namespace storage
