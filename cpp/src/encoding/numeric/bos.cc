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

struct Range {
    uint64_t base;
    uint64_t end;
    int width;
    uint64_t other_base = 0;
    int other_width = 0;
    size_t outliers = 0;

    // Every window contains the ordinary codes, and the two tails share
    // a second frame of reference. Both sets are ordered as unsigned words.
    explicit Range(const Words& sorted) {
        size_t size = sorted.size();
        base = sorted.front();
        end = sorted.back();
        width = bits(end - base);
        size_t best = size * width;
        int max_width = width;
        for (int b = 0; b < max_width; b++) {
            size_t right = 0;
            for (size_t left = 0; left <= size / 2; left++) {
                if (left > 0 && sorted[left] == sorted[left - 1]) continue;
                while (right < size && sorted[right] - sorted[left] <= mask(b))
                    right++;
                size_t count = right - left;
                size_t outside = size - count;
                if (outside == 0 || outside > size / 2) continue;
                uint64_t lo = left == 0 ? sorted[right] : sorted.front();
                uint64_t hi = right == size ? sorted[left - 1] : sorted.back();
                int extra = bits(hi - lo);
                size_t cost = b * count + extra * outside +
                              std::min(size, 10 * outside) + 8 +
                              8 * std::max(1, (bits(lo) + 6) / 7);
                if (cost < best) {
                    best = cost;
                    base = sorted[left];
                    end = sorted[right - 1];
                    width = b;
                    other_base = lo;
                    other_width = extra;
                    outliers = outside;
                }
            }
        }
    }
};

}  // namespace

void encode_bos(const Words& x, Writer& out) {
    out.varint(x[0]);
    if (x.size() == 1) return;
    size_t size = x.size() - 1;
    Words codes(size);
    for (size_t i = 0; i < size; i++) codes[i] = zigzag(x[i + 1] - x[i]);
    Words sorted = codes;
    std::sort(sorted.begin(), sorted.end());
    Range range(sorted);
    out.varint(range.outliers);
    out.varint(range.base);
    out.octet(static_cast<uint8_t>(range.width));
    Bytes outside(size);
    if (range.outliers > 0) {
        out.varint(range.other_base);
        out.octet(static_cast<uint8_t>(range.other_width));
        size_t next = 0;
        for (size_t i = 0; i < size; i++) {
            outside[i] = codes[i] < range.base || codes[i] > range.end;
            if (10 * range.outliers < size) {
                if (outside[i]) {
                    out.varint(i - next);
                    next = i + 1;
                }
            } else {
                out.put(outside[i], 1);
            }
        }
    }
    for (size_t i = 0; i < size; i++) {
        if (outside[i])
            out.put(codes[i] - range.other_base, range.other_width);
        else
            out.put(codes[i] - range.base, range.width);
    }
}

void decode_bos(Reader& in, Words& x) {
    x[0] = in.varint();
    if (x.size() == 1) return;
    size_t size = x.size() - 1;
    size_t outliers = in.bounded(size / 2);
    uint64_t base = in.varint();
    int width = in.octet();
    require(width <= 64);
    Bytes outside(size);
    uint64_t other_base = 0;
    int other_width = 0;
    if (outliers > 0) {
        other_base = in.varint();
        other_width = in.octet();
        require(other_width <= 64);
        if (10 * outliers < size) {
            size_t next = 0;
            for (size_t k = 0; k < outliers; k++) {
                require(next < size);
                size_t p = next + in.bounded(size - 1 - next);
                outside[p] = 1;
                next = p + 1;
            }
        } else {
            size_t count = 0;
            for (uint8_t& flag : outside) {
                flag = static_cast<uint8_t>(in.get(1));
                count += flag;
            }
            require(count == outliers);
        }
    }
    for (size_t i = 0; i < size; i++) {
        uint64_t minimum = outside[i] ? other_base : base;
        uint64_t code = minimum + in.get(outside[i] ? other_width : width);
        require(code >= minimum);
        x[i + 1] = x[i] + unzigzag(code);
    }
}

}  // namespace numeric
}  // namespace storage
