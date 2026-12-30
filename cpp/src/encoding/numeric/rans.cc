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

constexpr size_t LANES = 8;
constexpr uint64_t ESCAPE = 31;
constexpr int PATCHED = 65;
constexpr int PLANES = 66;
constexpr int ENTROPY = 128;

using Model = std::array<int, 32>;

struct Scratch {
    Bytes symbols;
    Bytes stack;
};

// Assign each present symbol one slot and apportion the remaining slots by
// largest remainder. A stable tie break avoids floating-point cost estimates.
Model frequencies(const Bytes& symbols) {
    Model freq = {};
    int used = 0;
    for (uint8_t s : symbols) {
        if (freq[s]++ == 0) used++;
    }
    Model remainder;
    remainder.fill(-1);
    int remaining = 256;
    int n = static_cast<int>(symbols.size());
    for (size_t s = 0; s < freq.size(); s++) {
        if (!freq[s]) continue;
        int weight = (256 - used) * freq[s];
        freq[s] = 1 + weight / n;
        remainder[s] = weight % n;
        remaining -= freq[s];
    }
    while (remaining-- > 0) {
        auto best = std::max_element(remainder.begin(), remainder.end());
        freq[best - remainder.begin()]++;
        *best = -1;
    }
    return freq;
}

bool entropy(const Bytes& symbols, Writer& out, size_t limit, Bytes& stack) {
    if (out.size() + 4 + 1 + 2 * LANES > limit) return false;
    Model freq = frequencies(symbols);
    Model start = {};
    uint32_t present = 0;
    for (size_t s = 0; s < freq.size(); s++) {
        if (freq[s] > 0) present |= UINT32_C(1) << s;
        if (s > 0) start[s] = start[s - 1] + freq[s - 1];
    }
    out.put(present, 32);
    for (int f : freq) {
        if (f != 0) out.octet(static_cast<uint8_t>(f - 1));
    }
    // The model, final states and emitted bytes can only grow. Stop
    // renormalizing when this candidate can no longer fit.
    if (out.size() + 2 * LANES > limit) return false;
    size_t available = limit - out.size() - 2 * LANES;
    std::array<int, LANES> states;
    states.fill(256);
    stack.clear();
    stack.reserve(std::min(symbols.size(), available));
    for (size_t i = symbols.size(); i-- > 0;) {
        uint8_t s = symbols[i];
        int f = freq[s];
        int& state = states[i % LANES];
        if (state >= 256 * f) {
            if (stack.size() == available) return false;
            stack.push_back(static_cast<uint8_t>(state));
            state >>= 8;
        }
        state = (state / f) * 256 + state % f + start[s];
    }
    for (int state : states) out.put(state, 16);
    for (auto it = stack.rbegin(); it != stack.rend(); ++it) out.octet(*it);
    return true;
}

Bytes read_symbols(Reader& in, size_t n) {
    uint64_t present = in.get(32);
    Model start = {};
    Model freq = {};
    uint8_t table[256];
    int used = 0;
    for (size_t s = 0; s < freq.size(); s++) {
        if (!(present & (UINT32_C(1) << s))) continue;
        freq[s] = in.octet() + 1;
        start[s] = used;
        used += freq[s];
        require(used <= 256);
        std::fill(table + start[s], table + used, static_cast<uint8_t>(s));
    }
    require(used == 256);
    std::array<int, LANES> states;
    for (int& state : states) {
        state = static_cast<int>(in.get(16));
        require(state >= 256);
    }
    Bytes result(n);
    for (size_t i = 0; i < n; i++) {
        int& state = states[i % LANES];
        int slot = state & 255;
        uint8_t s = table[slot];
        result[i] = s;
        state = (state >> 8) * freq[s] + slot - start[s];
        if (state < 256) state = (state << 8) | in.octet();
    }
    for (int state : states) require(state == 256);
    return result;
}

Writer quotients(const Words& codes, int low, size_t limit, Scratch& scratch) {
    Writer out(codes.size());
    out.octet(static_cast<uint8_t>(ENTROPY + low));
    Bytes& symbols = scratch.symbols;
    symbols.resize(codes.size());
    size_t tail = low * codes.size();
    for (size_t i = 0; i < codes.size(); i++) {
        uint64_t q = codes[i] >> low;
        symbols[i] = static_cast<uint8_t>(std::min(q, ESCAPE));
        if (q >= ESCAPE) {
            tail += 8 * std::max(1, (bits(q - ESCAPE) + 6) / 7);
        }
    }
    size_t bytes = (tail + 7) / 8;
    if (bytes >= limit || !entropy(symbols, out, limit - bytes, scratch.stack))
        return Writer();
    for (size_t i = 0; i < codes.size(); i++) {
        out.put(codes[i], low);
        if (symbols[i] == ESCAPE) out.varint((codes[i] >> low) - ESCAPE);
    }
    return out;
}

Writer patched(const Words& codes, size_t limit) {
    if (limit < 1 + (codes.size() + 127) / 128) return Writer();
    Writer out(codes.size());
    out.octet(PATCHED);
    for (size_t start = 0; start < codes.size(); start += 128) {
        size_t end = std::min(codes.size(), start + 128);
        int histogram[65] = {};
        int largest = 0;
        for (size_t i = start; i < end; i++) {
            int n = bits(codes[i]);
            histogram[n]++;
            largest = std::max(largest, n);
        }
        int length = static_cast<int>(end - start);
        int width = largest, cost = largest * length, patches = 0, high = 0,
            tail = 0;
        for (int b = largest - 1; b >= 0; b--) {
            high += histogram[b + 1];
            for (int k = b + 1; k <= largest; k += 7) tail += histogram[k];
            int trial = b * length + 8 * (1 + high + tail);
            if (trial < cost) {
                width = b;
                cost = trial;
                patches = high;
            }
        }
        if (out.size() + 1 + (cost + 7) / 8 > limit) return Writer();
        out.octet(static_cast<uint8_t>(width | (patches == 0 ? 0 : 128)));
        for (size_t i = start; i < end; i++) out.put(codes[i], width);
        if (patches != 0) {
            out.octet(static_cast<uint8_t>(patches));
            for (size_t i = start; i < end; i++) {
                uint64_t patch = codes[i] >> width;
                if (patch != 0) {
                    out.octet(static_cast<uint8_t>(i - start));
                    out.varint(patch);
                }
            }
        }
    }
    return out;
}

// An empty writer marks a candidate that could not fit the byte budget.
Writer choose(const Words& codes, size_t budget, Scratch& scratch) {
    size_t histogram[65] = {};
    uint64_t all = 0;
    for (uint64_t v : codes) {
        histogram[bits(v)]++;
        all |= v;
    }
    int width = bits(all);
    // Preserve the plane heuristic's one-byte-per-value threshold even
    // when the best model so far is smaller.
    size_t limit = std::max(codes.size(), budget);
    Writer best;
    size_t size = 1 + (width * codes.size() + 7) / 8;
    if (size <= limit) {
        best = Writer(size);
        best.octet(static_cast<uint8_t>(width));
        for (uint64_t v : codes) best.put(v, width);
        limit = size - 1;
    }
    Writer trial = patched(codes, limit);
    if (trial.size()) {
        best = std::move(trial);
        limit = best.size() - 1;
    }
    if (codes.size() < 64 || limit < 22) {
        if (best.size() > budget) return Writer();
        return best;
    }

    int median = 0;
    size_t count = histogram[0];
    while (count < codes.size() / 2) count += histogram[++median];
    for (int cut = 3; cut >= 0; cut--) {
        int low = median - cut;
        if (low < 0 || low >= 64 || 22 + low * codes.size() / 8 > limit)
            continue;
        trial = quotients(codes, low, limit, scratch);
        if (trial.size()) {
            best = std::move(trial);
            limit = best.size() - 1;
        }
    }
    // Keep the plane alternative independent of optional compression libraries.
    limit = std::min(limit, budget);
    if (width > 8 && limit >= 23 &&
        (!best.size() || best.size() > codes.size())) {
        int planes = (width + 7) / 8;
        Bytes& symbols = scratch.symbols;
        symbols.clear();
        symbols.reserve(codes.size() * 2 * planes);
        for (int b = 0; b < planes * 8; b += 4) {
            for (uint64_t v : codes)
                symbols.push_back(static_cast<uint8_t>((v >> b) & 15));
        }
        Writer plane(codes.size());
        plane.octet(PLANES);
        plane.octet(static_cast<uint8_t>(planes));
        if (entropy(symbols, plane, limit, scratch.stack))
            best = std::move(plane);
    }
    if (best.size() > budget) return Writer();
    return best;
}

void unpatch(Reader& in, Words& x) {
    for (size_t start = 0; start < x.size(); start += 128) {
        size_t end = std::min(x.size(), start + 128);
        int tag = in.octet(), width = tag & 127;
        for (size_t i = start; i < end; i++) x[i] = in.get(width);
        if ((tag & 128) != 0) {
            size_t patches = in.octet();
            require(width < 64 && patches > 0 && patches <= end - start);
            size_t next = 0;
            for (size_t j = 0; j < patches; j++) {
                size_t p = in.octet();
                uint64_t high = in.varint();
                require(p >= next && p < end - start && high != 0 &&
                        bits(high) <= 64 - width);
                x[start + p] |= high << width;
                next = p + 1;
            }
        }
    }
}

}  // namespace

bool encode_rans(const Words& x, Writer& out, size_t budget) {
    if (out.size() >= budget) return false;
    uint64_t minimum = *std::min_element(x.begin(), x.end());
    if (std::all_of(x.begin(), x.end(),
                    [minimum](uint64_t v) { return v == minimum; })) {
        out.octet(4);
        out.varint(minimum);
        return out.size() <= budget;
    }
    Writer best;
    Words codes(x.size());
    Scratch scratch;
    size_t limit = budget - out.size();
    for (int predictor = 0; predictor <= 3; predictor++) {
        uint64_t seed = predictor == 0 ? minimum : predictor == 3 ? 0 : x[0];
        uint64_t last = seed, stride = 0;
        for (size_t i = 0; i < x.size(); i++) {
            uint64_t delta = x[i] - last;
            switch (predictor) {
                case 0:
                    codes[i] = x[i] - seed;
                    break;
                case 1:
                    codes[i] = zigzag(delta);
                    break;
                case 2:
                    codes[i] = zigzag(delta - stride);
                    break;
                default:
                    codes[i] = zigzag(x[i]);
                    break;
            }
            last = x[i];
            stride = delta;
        }
        Writer candidate(x.size());
        candidate.octet(static_cast<uint8_t>(predictor));
        candidate.varint(seed);
        if (candidate.size() >= limit) continue;
        Writer payload = choose(codes, limit - candidate.size(), scratch);
        if (payload.size()) {
            candidate.append(payload.bytes());
            limit = candidate.size() - 1;
            best = std::move(candidate);
        }
    }
    if (!best.size()) return false;
    out.append(best.bytes());
    return true;
}

void decode_rans(Reader& in, Words& x) {
    int pred = in.octet();
    uint64_t seed = in.varint();
    require(pred <= 4 && (pred != 3 || seed == 0));
    if (pred == 4) {
        std::fill(x.begin(), x.end(), seed);
        return;
    }
    int tag = in.octet();
    if (tag <= 64) {
        for (uint64_t& v : x) v = in.get(tag);
    } else if (tag == PATCHED) {
        unpatch(in, x);
    } else if (tag == PLANES) {
        int planes = in.octet();
        require(planes >= 1 && planes <= 8);
        Bytes symbols = read_symbols(in, x.size() * 2 * planes);
        std::fill(x.begin(), x.end(), 0);
        for (size_t k = 0; k < symbols.size(); k++) {
            require(symbols[k] < 16);
            x[k % x.size()] |= static_cast<uint64_t>(symbols[k])
                               << (4 * (k / x.size()));
        }
    } else {
        require(tag >= ENTROPY && tag < ENTROPY + 64);
        int low = tag - ENTROPY;
        Bytes symbols = read_symbols(in, x.size());
        for (size_t i = 0; i < x.size(); i++) {
            uint64_t lower = in.get(low);
            uint64_t high = symbols[i];
            if (high == ESCAPE) {
                high += in.varint();
                require(high >= ESCAPE);
            }
            require(bits(high) <= 64 - low);
            x[i] = (high << low) | lower;
        }
    }

    uint64_t stride = 0;
    for (uint64_t& v : x) {
        switch (pred) {
            case 0:
                v += seed;
                break;
            case 1:
                seed += unzigzag(v);
                v = seed;
                break;
            case 2:
                stride += unzigzag(v);
                seed += stride;
                v = seed;
                break;
            case 3:
                v = unzigzag(v);
                break;
            default:
                throw InvalidBlock();
        }
    }
}

}  // namespace numeric
}  // namespace storage
