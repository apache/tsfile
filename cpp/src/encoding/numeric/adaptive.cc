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

enum Representation { WORDS = 0, GRID = 1, DICTIONARY = 2 };
constexpr int FACTORS[] = {2, 3, 4, 5, 6, 7, 8, 9, 12, 15, 24, 36, 48, 72};

bool pack(const Words& words, bool ans, Writer& out, size_t budget) {
    if (ans) return encode_rans(words, out, budget);
    encode_bos(words, out);
    return out.size() <= budget;
}

int cost(const Words& x, bool single, uint64_t den, int samples) {
    int bad = 0;
    for (int i = 0; i < samples; i++) {
        if (decimal::exact(x[i * x.size() / samples], den, single) ==
                decimal::EXCEPTION &&
            ++bad * 4 > samples) {
            return INT32_MAX;
        }
    }
    return bits(den) * samples + bad * (single ? 48 : 80);
}

// The sample selects a denominator. Every word, including each unsampled
// word, must still pass the exact inverse check before entering the grid.
uint64_t denominator(const Words& x, bool single, bool rational) {
    int samples = std::min(static_cast<int>(x.size()), 64);
    int best = INT32_MAX;
    uint64_t result = 0;
    for (uint64_t power : decimal::POWERS) {
        int trial = cost(x, single, power, samples);
        if (trial < best) {
            best = trial;
            result = power;
        }
        if (best <= bits(power) * samples) break;
    }
    if (rational && best > samples) {
        for (int mul = 1; mul <= 100000; mul *= 10) {
            if (bits(mul) * samples >= best) break;
            for (int factor : FACTORS) {
                uint64_t den = static_cast<uint64_t>(mul * factor);
                int trial = cost(x, single, den, samples);
                if (trial < best) {
                    best = trial;
                    result = den;
                }
            }
        }
        for (int b = 4; b <= 21 && b * samples < best; b++) {
            int trial = cost(x, single, UINT64_C(1) << b, samples);
            if (trial < best) {
                best = trial;
                result = UINT64_C(1) << b;
            }
        }
    }
    return result;
}

bool grid(const Words& x, Words& words, bool single, uint64_t den,
          Writer& out) {
    Writer exceptions;
    size_t count = 0, next = 0;
    for (size_t i = 0; i < x.size(); i++) {
        int64_t coordinate = decimal::exact(x[i], den, single);
        if (coordinate == decimal::EXCEPTION) {
            if (++count * 4 > x.size()) return false;
            exceptions.varint(i - next);
            exceptions.put(x[i], single ? 32 : 64);
            next = i + 1;
            words[i] = i == 0 ? 0 : words[i - 1];
        } else {
            words[i] = static_cast<uint64_t>(coordinate);
        }
    }
    out.octet(GRID);
    out.varint(den);
    out.varint(count);
    out.append(exceptions.bytes());
    return true;
}

bool dictionary(const Words& x, Words& indices, Writer& out) {
    Words sorted = x;
    std::sort(sorted.begin(), sorted.end());
    sorted.erase(std::unique(sorted.begin(), sorted.end()), sorted.end());
    if (sorted.size() < 2 || sorted.size() > 2 * x.size() / 5) return false;
    out.octet(DICTIONARY);
    out.varint(sorted.size());
    uint64_t prev = 0;
    for (uint64_t word : sorted) {
        out.varint(word - prev);
        prev = word;
    }
    for (size_t i = 0; i < x.size(); i++) {
        indices[i] = std::lower_bound(sorted.begin(), sorted.end(), x[i]) -
                     sorted.begin();
    }
    return true;
}
}  // namespace

void encode_adaptive(common::TSEncoding codec, const Words& x,
                     common::TSDataType type, Writer& out) {
    bool single = type == common::FLOAT;
    bool floating = single || type == common::DOUBLE;
    bool ans = codec == common::RANS8_NATIVE;
    Words words(x.size());
    // Use the size of a grid or dictionary to bound the raw word search.
    // Ties still prefer WORDS, then GRID.
    Writer best;
    if (floating) {
        decimal::ScopedEnvironment environment;
        uint64_t den = denominator(x, single, ans);
        Writer candidate;
        if (den != 0 && grid(x, words, single, den, candidate)) {
            pack(words, ans, candidate, SIZE_MAX);
            best = std::move(candidate);
        }
    }
    if (ans && x.size() >= 8) {
        Writer candidate;
        if (dictionary(x, words, candidate) &&
            pack(words, true, candidate,
                 best.size() ? best.size() - 1 : SIZE_MAX)) {
            best = std::move(candidate);
        }
    }
    uint64_t all = 0;
    for (uint64_t word : x) all |= word;
    int shift = floating && all != 0 ? bits(all & (0 - all)) - 1 : 0;
    // Keep differences small across zero. The dictionary still stores
    // unsigned source words and the float paths retain their exact bits.
    bool signed32 = !floating && width(type) == 4;
    for (size_t i = 0; i < x.size(); i++) {
        words[i] = signed32 ? sign_extend32(x[i]) : x[i] >> shift;
    }
    Writer raw(x.size());
    raw.octet(WORDS);
    raw.octet(static_cast<uint8_t>(shift));
    bool fits = pack(words, ans, raw, best.size() ? best.size() : SIZE_MAX);
    out.append(fits ? raw.bytes() : best.bytes());
}

void decode_adaptive(common::TSEncoding codec, Reader& in, Words& x,
                     common::TSDataType type) {
    bool ans = codec == common::RANS8_NATIVE;
    bool single = type == common::FLOAT;
    bool floating = single || type == common::DOUBLE;
    int w = width(type) * 8;
    int mode = in.octet();
    uint64_t den = 0;
    int shift = 0;
    std::vector<size_t> positions;
    Words literals;
    Words dict;
    switch (mode) {
        case WORDS:
            shift = in.octet();
            require(shift < w && (floating || shift == 0));
            break;
        case GRID: {
            require(floating);
            den = in.varint();
            require(den > 0 && den <= decimal::POWERS[16]);
            size_t exceptions = in.bounded(x.size() / 4);
            size_t next = 0;
            for (size_t i = 0; i < exceptions; i++) {
                require(next < x.size());
                size_t position = next + in.bounded(x.size() - 1 - next);
                positions.push_back(position);
                literals.push_back(in.get(w));
                next = position + 1;
            }
            break;
        }
        case DICTIONARY: {
            require(ans);
            size_t count = in.bounded(2 * x.size() / 5);
            require(count >= 2);
            dict.resize(count);
            for (size_t i = 0; i < count; i++) {
                uint64_t delta = in.varint();
                dict[i] = i == 0 ? delta : dict[i - 1] + delta;
                require((i == 0 || dict[i] > dict[i - 1]) &&
                        bits(dict[i]) <= w);
            }
            break;
        }
        default:
            throw InvalidBlock();
    }
    if (ans)
        decode_rans(in, x);
    else
        decode_bos(in, x);
    if (mode == WORDS) {
        for (uint64_t& word : x) {
            if (!floating && w == 32) {
                require(word == sign_extend32(word));
                word &= UINT32_MAX;
            }
            require(bits(word) <= w - shift);
            word <<= shift;
        }
    } else if (mode == GRID) {
        decimal::ScopedEnvironment environment;
        for (uint64_t& word : x) {
            int64_t coordinate = copy_bits<int64_t>(word);
            require(coordinate >= -decimal::LIMIT &&
                    coordinate <= decimal::LIMIT);
            word = decimal::restore(coordinate, den, single);
        }
        for (size_t i = 0; i < positions.size(); i++)
            x[positions[i]] = literals[i];
    } else {
        for (uint64_t& word : x) {
            require(word < dict.size());
            word = dict[static_cast<size_t>(word)];
        }
    }
}

}  // namespace numeric
}  // namespace storage
