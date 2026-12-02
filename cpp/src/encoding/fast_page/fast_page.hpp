/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

// Fast Page Predict encodes up to 4096 dense binary32 words per page.
#pragma once
#include <zstd.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <cstring>
#include <span>
#include <stdexcept>
#include <vector>
#ifdef __AVX2__
#include <immintrin.h>
#endif

namespace page_fast {
static_assert(std::endian::native == std::endian::little);
enum class Ablation {
    full,
    no_dictionary,
    no_coordinates,
    no_integer_deltas,
    no_integer_zstd
};
using Bytes = std::vector<uint8_t>;
using View = std::span<const uint8_t>;
using Words = std::span<const uint32_t>;
using Output = std::span<uint32_t>;
enum class Mode : uint8_t { coordinates = 1, dictionary = 2 };
inline void need(bool ok) {
    if (!ok) throw std::runtime_error("Invalid Fast Page Predict stream");
}
inline void append(Bytes &out, const void *src, size_t n) {
    if (!n) return;
    auto pos = out.size();
    out.resize(pos + n);
    std::memcpy(out.data() + pos, src, n);
}
template <class T>
inline void put(Bytes &out, T v) {
    append(out, &v, sizeof(T));
}
template <class T>
inline T read(View in, size_t pos) {
    need(pos <= in.size() && sizeof(T) <= in.size() - pos);
    T v;
    std::memcpy(&v, in.data() + pos, sizeof(T));
    return v;
}
inline Bytes compress(View input) {
    Bytes b(ZSTD_compressBound(input.size()));
    auto n = ZSTD_compress(b.data(), b.size(), input.data(), input.size(), 3);
    need(!ZSTD_isError(n));
    b.resize(n);
    return b;
}
inline uint32_t zig(uint32_t x) { return (x << 1) ^ (0u - (x >> 31)); }
inline uint32_t unzig(uint32_t x) { return (x >> 1) ^ (0u - (x & 1)); }
#ifdef __AVX2__
inline __m256i prefix_eight(__m256i x) {
    x = _mm256_add_epi32(x, _mm256_slli_si256(x, 4));
    x = _mm256_add_epi32(x, _mm256_slli_si256(x, 8));
    auto carry = _mm256_permute2x128_si256(x, x, 0x08);
    return _mm256_add_epi32(x, _mm256_shuffle_epi32(carry, 0xff));
}
#endif
inline void prefix_words(Output out) {
    uint32_t previous = 0;
    size_t i = 0;
#ifdef __AVX2__
    __m256i carry = _mm256_setzero_si256();
    for (; i + 8 <= out.size(); i += 8) {
        auto sums = prefix_eight(_mm256_loadu_si256(
            reinterpret_cast<const __m256i *>(out.data() + i)));
        sums = _mm256_add_epi32(sums, carry);
        _mm256_storeu_si256(reinterpret_cast<__m256i *>(out.data() + i), sums);
        carry = _mm256_permutevar8x32_epi32(sums, _mm256_set1_epi32(7));
    }
    previous = uint32_t(_mm256_extract_epi32(carry, 0));
#endif
    for (; i < out.size(); ++i) {
        previous += out[i];
        out[i] = previous;
    }
}
inline Bytes byte_planes(Words words, unsigned width) {
    Bytes planes(width * words.size());
    for (unsigned k = 0; k < width; ++k)
        for (size_t i = 0; i < words.size(); ++i)
            planes[k * words.size() + i] = uint8_t(words[i] >> (8 * k));
    return planes;
}
inline void restore_planes(View input, unsigned width, Output out) {
    need(width >= 1 && width <= 4 && input.size() == width * out.size());
    size_t n = out.size();
    for (size_t i = 0; i < n; ++i) out[i] = input[i];
    for (unsigned k = 1; k < width; ++k)
        for (size_t i = 0; i < n; ++i)
            out[i] |= uint32_t(input[k * n + i]) << (8 * k);
}

struct Bits {
    Bytes data;
    uint64_t buffer = 0;
    unsigned count = 0;
    void write(uint32_t v, unsigned bits) {
        buffer |= uint64_t(v & ((1u << bits) - 1)) << count;
        count += bits;
        while (count >= 8) {
            data.push_back(uint8_t(buffer));
            buffer >>= 8;
            count -= 8;
        }
    }
    void finish() {
        if (count) data.push_back(uint8_t(buffer));
    }
};
inline Bytes assemble(Mode mode, View extra, const std::vector<Bytes> &blocks) {
    Bytes frame{uint8_t(mode)};
    need(extra.size() <= UINT16_MAX);
    put(frame, uint16_t(extra.size()));
    append(frame, extra.data(), extra.size());
    size_t p = 0;
    for (auto &b : blocks) {
        need(p <= UINT16_MAX);
        put(frame, uint16_t(p));
        p += b.size();
    }
    need(p <= UINT16_MAX);
    put(frame, uint16_t(p));
    for (auto &b : blocks) append(frame, b.data(), b.size());
    return frame;
}
inline void decompress(View input, std::span<uint8_t> dest) {
    struct Context {
        ZSTD_DCtx_s *ptr = ZSTD_createDCtx();
        ~Context() { ZSTD_freeDCtx(ptr); }
    };
    static thread_local Context context;
    need(context.ptr &&
         ZSTD_decompressDCtx(context.ptr, dest.data(), dest.size(),
                             input.data(), input.size()) == dest.size());
}
// Each independently coded high-coordinate or dictionary-rank stream stores
// either raw signed ranks, their first differences or their second differences.
inline Bytes pack_groups(Words residual, unsigned order) {
    Bytes dst{uint8_t(3 + order)};
    for (size_t a = 0; a < residual.size(); a += 32) {
        auto group =
            residual.subspan(a, std::min<size_t>(32, residual.size() - a));
        uint32_t mask = 0;
        for (auto v : group) mask |= v;
        unsigned w = std::bit_width(mask);
        need(w <= 24);
        dst.push_back(uint8_t(w));
        uint64_t acc = 0;
        unsigned held = 0;
        for (auto v : group) {
            acc |= uint64_t(v) << held;
            held += w;
            while (held >= 8) {
                dst.push_back(uint8_t(acc));
                acc >>= 8;
                held -= 8;
            }
        }
        if (held) dst.push_back(uint8_t(acc));
    }
    return dst;
}
#ifdef __AVX2__
struct BitGroupPlan {
    __m256i shuffle, shift, mask;
};
inline const auto &group_plans() {
    static const std::array<BitGroupPlan, 25> plans = [] {
        std::array<BitGroupPlan, 25> a{};
        for (unsigned w = 1; w <= 24; ++w) {
            alignas(32) uint8_t shuffle[32];
            alignas(32) uint32_t shift[8];
            for (unsigned k = 0; k < 8; ++k) {
                unsigned byte = k * w / 8 - (k >= 4 ? w / 2 : 0);
                for (unsigned j = 0; j < 4; ++j)
                    shuffle[4 * k + j] = uint8_t(byte + j);
                shift[k] = k * w % 8;
            }
            a[w] = {
                _mm256_load_si256(reinterpret_cast<const __m256i *>(shuffle)),
                _mm256_load_si256(reinterpret_cast<const __m256i *>(shift)),
                _mm256_set1_epi32((1u << w) - 1)};
        }
        return a;
    }();
    return plans;
}
#endif
inline void unpack_groups(View data, Output out) {
    size_t p = 0;
    for (size_t a = 0; a < out.size(); a += 32) {
        size_t n = std::min<size_t>(32, out.size() - a);
        need(p < data.size());
        unsigned w = data[p++];
        need(w <= 24);
        if (!w) {
            std::fill_n(out.data() + a, n, 0);
            continue;
        }
        size_t bytes = (w * n + 7) / 8;
        need(bytes <= data.size() - p);
        auto *group = data.data() + p;
        size_t i = 0;
#ifdef __AVX2__
        const auto &plan = group_plans()[w];
        for (; i + 8 <= n; i += 8) {
            auto *source = group + (i / 8) * w;
            alignas(16) uint8_t end[32]{};
            if (size_t(data.data() + data.size() - source) < 16 + w / 2) {
                std::memcpy(end, source, w);
                source = end;
            }
            auto lo =
                _mm_loadu_si128(reinterpret_cast<const __m128i *>(source));
            auto hi = _mm_loadu_si128(
                reinterpret_cast<const __m128i *>(source + w / 2));
            auto v = _mm256_inserti128_si256(_mm256_castsi128_si256(lo), hi, 1);
            v = _mm256_and_si256(
                plan.mask,
                _mm256_srlv_epi32(_mm256_shuffle_epi8(v, plan.shuffle),
                                  plan.shift));
            _mm256_storeu_si256(reinterpret_cast<__m256i *>(out.data() + a + i),
                                v);
        }
#endif
        for (; i < n; ++i) {
            auto byte = i * w / 8;
            uint32_t raw = 0;
            std::memcpy(&raw, group + byte, std::min<size_t>(4, bytes - byte));
            out[a + i] = (raw >> ((i * w) % 8)) & ((1u << w) - 1);
        }
        p += bytes;
    }
    need(p == data.size());
}
inline Bytes pack_ranks(Words ranks, Ablation setting, unsigned allowance) {
    std::vector<uint32_t> residual(ranks.size());
    Bytes best, fast;
    const unsigned last_order =
        setting == Ablation::no_integer_deltas ? 0u : 2u;
    for (unsigned order = 0; order <= last_order; ++order) {
        uint32_t previous = 0, previous_diff = 0, all_bits = 0;
        for (size_t i = 0; i < ranks.size(); ++i) {
            uint32_t v = ranks[i], diff = v - previous;
            residual[i] = zig(order == 0   ? v
                              : order == 1 ? diff
                                           : diff - previous_diff);
            all_bits |= residual[i];
            previous = v;
            previous_diff = diff;
        }
        unsigned width =
            std::max(1u, (unsigned(std::bit_width(all_bits)) + 7u) / 8u);
        auto groups = pack_groups(residual, order);
        if (fast.empty() || fast.size() > groups.size())
            fast = std::move(groups);
        if (setting == Ablation::no_integer_zstd) continue;
        auto encoded = compress(byte_planes(residual, width));
        if (!best.empty() && encoded.size() + 2 >= best.size()) continue;
        best = {uint8_t(order), uint8_t(width)};
        append(best, encoded.data(), encoded.size());
    }
    if (setting == Ablation::no_integer_zstd) return fast;
    return fast.size() <= best.size() + ranks.size() * allowance / 100
               ? std::move(fast)
               : std::move(best);
}
inline void unpack_ranks(View input, Output ranks, Bytes &temp) {
    need(input.size() >= 2 && input[0] <= 5);
    unsigned order = input[0];
    if (order >= 3) {
        order -= 3;
        unpack_groups(input.subspan(1), ranks);
    } else {
        unsigned width = input[1];
        need(width >= 1 && width <= 4);
        temp.resize(width * ranks.size());
        decompress(input.subspan(2), temp);
        restore_planes(temp, width, ranks);
    }
    for (auto &v : ranks) v = unzig(v);
    for (unsigned pass = 0; pass < order; ++pass) prefix_words(ranks);
}
inline Bytes coordinate_block(Words w, Ablation setting, unsigned allowance) {
    Bytes best{0};
    append(best, w.data(), w.size_bytes());
    if (setting == Ablation::no_coordinates) return best;
    unsigned mx = 0;
    for (auto word : w) mx = std::max(mx, (word >> 23) & 255u);
    if (!mx || mx == 255) return best;
    std::vector<uint32_t> ranks(w.size());
    for (unsigned b : {7u, 11u, 15u}) {
        const int base = int(mx) - int(b);
        Bits tail;
        Bytes exceptions;
        for (size_t i = 0; i < w.size(); ++i) {
            uint32_t word = w[i];
            int e = (word >> 23) & 255;
            if (e < base || e == 0) {
                ranks[i] = 0;
                put(exceptions, word);
                continue;
            }
            unsigned shift = unsigned(23 + base - e);
            uint32_t q = ((word & 0x7fffff) | 0x800000u) >> shift;
            ranks[i] = (word >> 31) ? 0u - q : q;
            tail.write(word, shift);
        }
        if (10 * exceptions.size() > 4 * w.size()) continue;
        tail.finish();
        auto packed = pack_ranks(ranks, setting, allowance);
        if (5 + packed.size() + tail.data.size() + exceptions.size() >=
            best.size())
            continue;
        need(packed.size() <= UINT16_MAX);
        best = {1, uint8_t(b), uint8_t(mx)};
        put(best, uint16_t(packed.size()));
        append(best, packed.data(), packed.size());
        append(best, tail.data.data(), tail.data.size());
        append(best, exceptions.data(), exceptions.size());
    }
    return best;
}
inline Bytes encode(Words w, unsigned width = 1024,
                    Ablation setting = Ablation::full,
                    unsigned allowance = 10) {
    need(!w.empty() && w.size() <= 4096 && width >= 1 && width <= 4096);
    std::vector<Bytes> coordinate;
    for (size_t a = 0; a < w.size(); a += width) {
        auto subset = w.subspan(a, std::min<size_t>(width, w.size() - a));
        coordinate.push_back(coordinate_block(subset, setting, allowance));
    }
    auto best = assemble(Mode::coordinates, {}, coordinate);
    if (setting == Ablation::no_dictionary) return best;
    std::vector<uint32_t> table(w.begin(), w.end());
    std::sort(table.begin(), table.end());
    table.erase(std::unique(table.begin(), table.end()), table.end());
    std::vector<uint32_t> gaps(table.size());
    uint32_t prev = 0;
    for (size_t i = 0; i < table.size(); ++i) {
        gaps[i] = table[i] - prev;
        prev = table[i];
    }
    auto compressed_table = compress(byte_planes(gaps, 4));
    Bytes extra;
    put(extra, uint16_t(table.size()));
    append(extra, compressed_table.data(), compressed_table.size());
    if (extra.size() >= best.size()) return best;
    std::vector<Bytes> ranks;
    for (size_t a = 0; a < w.size(); a += width) {
        auto subset = w.subspan(a, std::min<size_t>(width, w.size() - a));
        std::vector<uint32_t> vals(subset.size());
        for (size_t k = 0; k < vals.size(); ++k)
            vals[k] = uint32_t(
                std::lower_bound(table.begin(), table.end(), subset[k]) -
                table.begin());
        ranks.push_back(pack_ranks(vals, setting, allowance));
    }
    auto dict = assemble(Mode::dictionary, extra, ranks);
    return dict.size() < best.size() ? std::move(dict) : std::move(best);
}

struct DecodeScratch {
    Bytes planes;
    std::vector<uint32_t> loc;
};
inline thread_local DecodeScratch scratch;
inline void decode_coordinates(View block, Output out) {
    need(!block.empty());
    if (!block[0]) {
        need(block.size() == 1 + out.size_bytes());
        std::memcpy(out.data(), block.data() + 1, out.size_bytes());
        return;
    }
    need(block[0] == 1 && block.size() >= 5);
    const unsigned b = block[1], mx = block[2];
    need((b == 7 || b == 11 || b == 15) && mx && mx < 255);
    const int base = int(mx) - int(b);
    size_t payload = read<uint16_t>(block, 3);
    need(payload <= block.size() - 5);
    unpack_ranks(block.subspan(5, payload), out, scratch.planes);
    View tail = block.subspan(5 + payload);
    size_t bit = 0, i = 0;
    auto &missing = scratch.loc;
    missing.clear();
#ifdef __AVX2__
    // The bounded coordinate is exactly representable in binary32. Its
    // float exponent yields all eight residual widths without a vector CLZ.
    // A prefix sum gives each lane the location of its first packed bit.
    const auto zero = _mm256_setzero_si256(), ones = _mm256_set1_epi32(1);
    for (; i + 8 <= out.size() && bit / 8 + 27 <= tail.size(); i += 8) {
        auto q = _mm256_loadu_si256(
            reinterpret_cast<const __m256i *>(out.data() + i));
        auto mag = _mm256_abs_epi32(q), empty = _mm256_cmpeq_epi32(mag, zero);
        auto h = _mm256_sub_epi32(
            _mm256_srli_epi32(_mm256_castps_si256(_mm256_cvtepi32_ps(mag)), 23),
            _mm256_set1_epi32(127));
        auto exponent = _mm256_add_epi32(h, _mm256_set1_epi32(base));
        auto bad = _mm256_or_si256(_mm256_cmpgt_epi32(h, _mm256_set1_epi32(b)),
                                   _mm256_cmpgt_epi32(ones, exponent));
        need(_mm256_testz_si256(_mm256_andnot_si256(empty, bad),
                                _mm256_set1_epi32(-1)));
        auto bits = _mm256_andnot_si256(
            empty, _mm256_sub_epi32(_mm256_set1_epi32(23), h));
        auto ends = prefix_eight(bits);
        auto starts = _mm256_add_epi32(_mm256_sub_epi32(ends, bits),
                                       _mm256_set1_epi32(int(bit)));
        auto packed =
            _mm256_i32gather_epi32(reinterpret_cast<const int *>(tail.data()),
                                   _mm256_srli_epi32(starts, 3), 1);
        auto mask = _mm256_sub_epi32(_mm256_sllv_epi32(ones, bits), ones);
        auto lo = _mm256_and_si256(
            mask, _mm256_srlv_epi32(
                      packed, _mm256_and_si256(starts, _mm256_set1_epi32(7))));
        auto frac = _mm256_and_si256(_mm256_sllv_epi32(mag, bits),
                                     _mm256_set1_epi32(0x7fffff));
        auto word = _mm256_or_si256(
            lo, _mm256_or_si256(frac, _mm256_slli_epi32(exponent, 23)));
        word = _mm256_or_si256(
            word, _mm256_and_si256(q, _mm256_set1_epi32(int(0x80000000u))));
        _mm256_storeu_si256(reinterpret_cast<__m256i *>(out.data() + i), word);
        bit += unsigned(_mm256_extract_epi32(ends, 7));
        unsigned zeroes =
            unsigned(_mm256_movemask_ps(_mm256_castsi256_ps(empty)));
        while (zeroes) {
            missing.push_back(uint32_t(i + std::countr_zero(zeroes)));
            zeroes &= zeroes - 1;
        }
    }
#endif
    for (; i < out.size(); ++i) {
        uint32_t q = out[i], sign = q & 0x80000000u, mag = sign ? 0u - q : q;
        if (!mag) {
            missing.push_back(uint32_t(i));
            continue;
        }
        unsigned high = std::bit_width(mag) - 1;
        need(high <= b && base + int(high) >= 1);
        unsigned width = 23 - high;
        size_t pos = bit / 8;
        need((bit + width + 7) / 8 <= tail.size());
        uint32_t lo = 0;
        std::memcpy(&lo, tail.data() + pos,
                    std::min<size_t>(4, tail.size() - pos));
        lo = (lo >> (bit % 8)) & ((1u << width) - 1);
        bit += width;
        out[i] = sign | (uint32_t(base + int(high)) << 23) |
                 ((mag << width) & 0x7fffffu) | lo;
    }
    auto literals = tail.subspan((bit + 7) / 8);
    need(literals.size() == 4 * missing.size());
    for (size_t t = 0; t < missing.size(); ++t)
        out[missing[t]] = read<uint32_t>(literals, 4 * t);
}
class PageView {
    Mode mode;
    View body;
    size_t n;
    unsigned width;
    size_t blocks, payload, offsets;
    std::vector<uint32_t> table;
    size_t offset(size_t b) const {
        return read<uint16_t>(body, offsets + 2 * b);
    }

   public:
    PageView(View bytes, size_t rows, unsigned block_width)
        : body(bytes), n(rows), width(block_width) {
        need(!body.empty() && n && n <= 4096 && width && width <= 4096);
        mode = Mode(body[0]);
        blocks = (n + width - 1) / width;
        {
            need(mode == Mode::coordinates || mode == Mode::dictionary);
            size_t extra = read<uint16_t>(body, 1);
            offsets = 3 + extra;
            payload = offsets + 2 * (blocks + 1);
            need(payload <= body.size());
            if (mode == Mode::dictionary) {
                need(extra >= 3);
                size_t count = read<uint16_t>(body, 3);
                need(count && count <= n);
                table.resize(count);
                scratch.planes.resize(4 * count);
                decompress(body.subspan(5, extra - 2), scratch.planes);
                restore_planes(scratch.planes, 4, table);
                prefix_words(table);
            } else
                need(extra == 0);
        }
        need(payload <= body.size() && offset(0) == 0 &&
             offset(blocks) == body.size() - payload);
    }
    void decode_block(size_t block, Output out) const {
        need(block < blocks &&
             out.size() == std::min<size_t>(width, n - block * width));
        size_t a = offset(block), b = offset(block + 1);
        need(a < b && b <= body.size() - payload);
        auto bytes = body.subspan(payload + a, b - a);
        if (mode == Mode::coordinates) {
            decode_coordinates(bytes, out);
            return;
        }
        unpack_ranks(bytes, out, scratch.planes);
        for (auto &v : out) {
            need(v < table.size());
            v = table[v];
        }
    }
};
}  // namespace page_fast
