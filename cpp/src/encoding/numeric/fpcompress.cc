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

#include <unordered_map>

#include "encoding/numeric/block.h"

namespace storage {
namespace numeric {
namespace {

// FCMp: the reference stream is a backward distance to a matching word
// among the four most recent occurrences of the same three-word context.
Words context_matches(const Words& x) {
    Words result(x.size() * 2);
    std::vector<size_t> previous(x.size());
    std::unordered_map<uint32_t, size_t> heads;
    for (size_t i = 0; i < x.size(); i++) {
        uint64_t context = 0;
        for (size_t k = 1; k <= 3 && k <= i; k++) context ^= x[i - k];
        uint32_t key = static_cast<uint32_t>(context ^ (context >> 32));
        previous[i] = heads[key];
        heads[key] = i + 1;
        result[i] = x[i];
        size_t pos = previous[i];
        for (int k = 0; k < 4 && pos != 0; k++, pos = previous[pos - 1]) {
            if (x[pos - 1] == x[i]) {
                result[i] = 0;
                result[x.size() + i] = i - (pos - 1);
                break;
            }
        }
    }
    return result;
}

// RAZE and RARE share the split selector, with zero or the preceding word
// as the prediction for the high bits. A literal carries all 64 bits.
void eliminate(const Words& v, bool repeat, Writer& out) {
    int histogram[65] = {};
    for (size_t i = 0; i < v.size(); i++) {
        histogram[bits(v[i] ^ (repeat && i > 0 ? v[i - 1] : 0))]++;
    }
    int keep = 64, best = 0, fit = 0;
    for (int b = 0; b < 64; b++) {
        fit += histogram[b];
        int saving = (64 - b) * fit - static_cast<int>(v.size());
        if (saving > best) {
            keep = b;
            best = saving;
        }
    }
    out.octet(static_cast<uint8_t>(keep));
    for (size_t i = 0; i < v.size(); i++) {
        if (keep == 64) {
            out.put(v[i], 64);
        } else {
            uint64_t prev = repeat && i > 0 ? v[i - 1] : 0;
            bool literal = ((v[i] ^ prev) >> keep) != 0;
            out.put(literal ? 1 : 0, 1);
            out.put(v[i], literal ? 64 : keep);
        }
    }
}

Words expand(Reader& in, size_t n, bool repeat) {
    int keep = in.octet();
    require(keep <= 64);
    Words v(n);
    for (size_t i = 0; i < n; i++) {
        if (keep == 64 || in.get(1) != 0) {
            v[i] = in.get(64);
        } else {
            uint64_t prev = repeat && i > 0 ? v[i - 1] : 0;
            v[i] = (prev & ~mask(keep)) | in.get(keep);
        }
    }
    return v;
}

void hclog(const Words& v, Writer& out) {
    for (size_t group = 0; group < 32; group++) {
        size_t from = group * v.size() / 32;
        size_t end = (group + 1) * v.size() / 32;
        if (from == end) continue;
        uint64_t direct = 0, mapped = 0;
        for (size_t i = from; i < end; i++) {
            direct |= v[i];
            mapped |= zigzag(v[i]);
        }
        bool remap = bits(mapped) < bits(direct);
        int b = bits(remap ? mapped : direct);
        out.octet(static_cast<uint8_t>(b | (remap ? 128 : 0)));
        for (size_t i = from; i < end; i++)
            out.put(remap ? zigzag(v[i]) : v[i], b);
    }
}

void unhclog(Reader& in, Words& x) {
    for (size_t group = 0; group < 32; group++) {
        size_t from = group * x.size() / 32;
        size_t end = (group + 1) * x.size() / 32;
        if (from == end) continue;
        int tag = in.octet();
        for (size_t i = from; i < end; i++) {
            uint64_t v = in.get(tag & 127);
            x[i] = unzigzag((tag & 128) ? unzigzag(v) : v);
        }
    }
}
}  // namespace

void encode_fpcompress(const Words& x, bool ratio, Writer& out) {
    Words v = ratio ? context_matches(x) : x;
    for (size_t i = v.size(); i-- > 0;)
        v[i] = zigzag(v[i] - (i == 0 ? 0 : v[i - 1]));
    if (!ratio) {
        hclog(v, out);
        return;
    }
    Writer first(x.size() * 8);
    eliminate(v, false, first);
    const Bytes& data = first.bytes();
    Words words((data.size() + 7) / 8);
    for (size_t i = 0; i < data.size(); i++) {
        words[i / 8] |= static_cast<uint64_t>(data[i]) << (8 * (i % 8));
    }
    out.varint(data.size());
    eliminate(words, true, out);
}

void decode_fpcompress(Reader& in, Words& x, bool ratio) {
    if (!ratio) {
        unhclog(in, x);
        for (size_t i = 1; i < x.size(); i++) x[i] += x[i - 1];
        return;
    }
    size_t len = in.bounded(1 + 16 * x.size());
    require(len > 0);
    Words words = expand(in, (len + 7) / 8, true);
    Bytes data(len);
    for (size_t i = 0; i < len; i++)
        data[i] = static_cast<uint8_t>(words[i / 8] >> (8 * (i % 8)));
    if (len % 8 != 0) require((words.back() >> (8 * (len % 8))) == 0);
    Reader first(data);
    Words v = expand(first, 2 * x.size(), false);
    first.finish();
    uint64_t last = 0;
    for (uint64_t& item : v) {
        last += unzigzag(item);
        item = last;
    }
    for (size_t i = 0; i < x.size(); i++) {
        uint64_t distance = v[i + x.size()];
        require(distance <= i && (!distance || v[i] == 0));
        x[i] = distance == 0 ? v[i] : x[i - static_cast<size_t>(distance)];
    }
}

}  // namespace numeric
}  // namespace storage
