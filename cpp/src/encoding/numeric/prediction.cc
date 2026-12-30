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

struct Predictor {
    static constexpr size_t TABLE_MASK = 4095;
    Words values;
    Words strides;
    size_t history = 0;
    size_t deltas = 0;
    uint64_t last = 0;

    Predictor() : values(TABLE_MASK + 1), strides(TABLE_MASK + 1) {}

    uint64_t value(bool differential) const {
        return differential ? last + strides[deltas] : values[history];
    }

    void update(uint64_t word) {
        uint64_t delta = word - last;
        values[history] = word;
        strides[deltas] = delta;
        history = ((history << 6) ^ (word >> 48)) & TABLE_MASK;
        deltas = ((deltas << 2) ^ (delta >> 40)) & TABLE_MASK;
        last = word;
    }

    void reset() {
        std::fill(values.begin(), values.end(), 0);
        std::fill(strides.begin(), strides.end(), 0);
        history = deltas = 0;
        last = 0;
    }
};

// A separate stream of nibbles identifies the predictor and byte count.
// pFPC chunks are restartable, with a length for independently locating them.
void fpc(const Words& x, bool partitioned, Writer& out) {
    Predictor state;
    for (size_t start = 0; start < x.size();) {
        size_t end = partitioned ? std::min(x.size(), start + 256) : x.size();
        if (start != 0) state.reset();
        Writer codes((end - start + 1) / 2);
        Writer residuals(end - start);
        for (size_t i = start; i < end; i++) {
            uint64_t a = x[i] ^ state.value(false);
            uint64_t b = x[i] ^ state.value(true);
            uint64_t residual = std::min(a, b);
            int bytes = (bits(residual) + 7) / 8;
            int code = bytes > 4 ? bytes - 1 : bytes;
            codes.put((b < a ? 8 : 0) | code, 4);
            residuals.put(residual, (code + (code >> 2)) * 8);
            state.update(x[i]);
        }
        if (partitioned) out.put(residuals.size(), 16);
        out.append(codes.bytes());
        out.append(residuals.bytes());
        start = end;
    }
}

void unfpc(Reader& in, Words& x, bool partitioned) {
    Predictor state;
    for (size_t start = 0; start < x.size();) {
        size_t end = partitioned ? std::min(x.size(), start + 256) : x.size();
        if (start != 0) state.reset();
        uint64_t length = partitioned ? in.get(16) : 0;
        Bytes codes(end - start);
        for (uint8_t& code : codes) code = static_cast<uint8_t>(in.get(4));
        if (codes.size() % 2) require(in.get(4) == 0);
        size_t consumed = 0;
        for (size_t i = start; i < end; i++) {
            int tag = codes[i - start];
            int code = tag & 7;
            int bytes = code + (code >> 2);
            x[i] = state.value((tag & 8) != 0) ^ in.get(bytes * 8);
            consumed += bytes;
            state.update(x[i]);
        }
        require(!partitioned || consumed == length);
        start = end;
    }
}

bool same_context(const Bytes& plane, size_t a, size_t b) {
    return a >= 6 && a < b &&
           std::equal(plane.begin() + a - 6, plane.begin() + a,
                      plane.begin() + b - 6);
}

constexpr size_t SPDP_TABLE = 1 << 14;

void spdp(const Words& x, Writer& out) {
    Bytes plane(x.size() * 8);
    uint8_t prev = 0;
    for (int b = 0; b < 8; b++) {
        for (size_t i = 0; i < x.size(); i++) {
            uint64_t delta = x[i] - (i < 2 ? 0 : x[i - 2]);
            uint8_t value = static_cast<uint8_t>(delta >> (8 * b));
            plane[b * x.size() + i] = static_cast<uint8_t>(value - prev);
            prev = value;
        }
    }
    std::vector<uint16_t> table(SPDP_TABLE);
    size_t hash = 0;
    for (size_t i = 0; i < plane.size();) {
        size_t ref = table[hash];
        size_t count = 0;
        if (same_context(plane, ref, i)) {
            while (count < 255 && i + count + 1 < plane.size() &&
                   plane[i + count] == plane[ref + count])
                count++;
            out.octet(static_cast<uint8_t>(count));
        }
        out.octet(plane[i + count]);
        for (size_t k = 0; k <= count; k++) {
            table[hash] = static_cast<uint16_t>(i);
            hash = ((hash << 2) ^ plane[i++]) & (SPDP_TABLE - 1);
        }
    }
}

void unspdp(Reader& in, Words& x) {
    Bytes plane(8 * x.size());
    std::vector<uint16_t> table(SPDP_TABLE);
    size_t hash = 0;
    for (size_t i = 0; i < plane.size();) {
        size_t ref = table[hash];
        size_t count = same_context(plane, ref, i) ? in.octet() : 0;
        require(i + count < plane.size());
        for (size_t k = 0; k <= count; k++) {
            plane[i] = k == count ? in.octet() : plane[ref + k];
            table[hash] = static_cast<uint16_t>(i);
            hash = ((hash << 2) ^ plane[i++]) & (SPDP_TABLE - 1);
        }
    }
    std::fill(x.begin(), x.end(), 0);
    uint8_t prev = 0;
    for (int b = 0; b < 8; b++) {
        for (size_t i = 0; i < x.size(); i++) {
            prev = static_cast<uint8_t>(prev + plane[b * x.size() + i]);
            x[i] |= static_cast<uint64_t>(prev) << (8 * b);
        }
    }
    for (size_t i = 2; i < x.size(); i++) x[i] += x[i - 2];
}
}  // namespace

void encode_prediction(common::TSEncoding codec, const Words& x, Writer& out) {
    switch (codec) {
        case common::FPC:
        case common::PFPC:
            return fpc(x, codec == common::PFPC, out);
        case common::FPCMP_R:
        case common::FPCMP_S:
            return encode_fpcompress(x, codec == common::FPCMP_R, out);
        case common::FPZIP:
            return encode_fpzip(x, out);
        case common::SPDP:
            return spdp(x, out);
        default:
            throw InvalidBlock();
    }
}

void decode_prediction(common::TSEncoding codec, Reader& in, Words& x) {
    switch (codec) {
        case common::FPC:
        case common::PFPC:
            return unfpc(in, x, codec == common::PFPC);
        case common::FPCMP_R:
        case common::FPCMP_S:
            return decode_fpcompress(in, x, codec == common::FPCMP_R);
        case common::FPZIP:
            return decode_fpzip(in, x);
        case common::SPDP:
            return unspdp(in, x);
        default:
            throw InvalidBlock();
    }
}

}  // namespace numeric
}  // namespace storage
