/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * License); you may not use this file except in compliance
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

#include "common/variant_array.h"

#include <algorithm>
#include <cmath>
#include <cstring>

namespace common {
namespace {
template <typename T>
T load_native(const void* p) {
    T v;
    memcpy(&v, p, sizeof(v));
    return v;
}
const uint32_t widths[] = {1, 4, 8, 4, 8};
}  // namespace

TSDataType VariantType::group(TSDataType type) {
    switch (type) {
        case DATE:
            return INT32;
        case TIMESTAMP:
            return INT64;
        case BLOB:
        case STRING:
        case OBJECT:
            return TEXT;
        default:
            return type <= TEXT ? type : INVALID_DATATYPE;
    }
}

void VariantArray::ensure_capacity(uint32_t n) {
    if (n <= capacity()) return;
    slots_.resize(n);
    types_.resize(n, NULL_TYPE);
}

void VariantArray::reset() {
    std::fill(types_.begin(), types_.begin() + size_, NULL_TYPE);
    size_ = 0;
    booleans_.reset();
    ints_.reset();
    longs_.reset();
    floats_.reset();
    doubles_.reset();
    binaries_.reset();
}

int VariantArray::clear(uint32_t row) {
    if (row >= capacity()) return E_OUT_OF_RANGE;
    switch (VariantType::group(types_[row])) {
        case BOOLEAN:
            booleans_.erase(slots_[row], slots_);
            break;
        case INT32:
            ints_.erase(slots_[row], slots_);
            break;
        case INT64:
            longs_.erase(slots_[row], slots_);
            break;
        case FLOAT:
            floats_.erase(slots_[row], slots_);
            break;
        case DOUBLE:
            doubles_.erase(slots_[row], slots_);
            break;
        case TEXT:
            binaries_.erase(slots_[row], slots_);
            break;
        default:
            break;
    }
    types_[row] = NULL_TYPE;
    size_ = std::max(size_, row + 1);
    return E_OK;
}

int VariantArray::set(uint32_t row, TSDataType type, const void* bytes,
                      uint32_t length) {
    if (row >= capacity()) return E_OUT_OF_RANGE;
    TSDataType g = VariantType::group(type);
    if (g == INVALID_DATATYPE) return E_TYPE_NOT_MATCH;
    if ((!bytes && length) || (g != TEXT && length != widths[g]) ||
        length > INT32_MAX)
        return E_INVALID_ARG;
    if (g == BOOLEAN && *static_cast<const uint8_t*>(bytes) > 1)
        return E_INVALID_ARG;
    // Materialize the input before releasing a slot: bytes can alias this
    // array.
    switch (g) {
        case BOOLEAN: {
            auto value = BooleanValue{*static_cast<const uint8_t*>(bytes) != 0};
            clear(row);
            booleans_.add(row, std::move(value), slots_);
            break;
        }
        case INT32: {
            auto value = load_native<int32_t>(bytes);
            clear(row);
            ints_.add(row, std::move(value), slots_);
            break;
        }
        case INT64: {
            auto value = load_native<int64_t>(bytes);
            clear(row);
            longs_.add(row, std::move(value), slots_);
            break;
        }
        case FLOAT: {
            auto value = load_native<float>(bytes);
            clear(row);
            floats_.add(row, std::move(value), slots_);
            break;
        }
        case DOUBLE: {
            auto value = load_native<double>(bytes);
            clear(row);
            doubles_.add(row, std::move(value), slots_);
            break;
        }
        case TEXT: {
            auto value = std::string(
                bytes ? static_cast<const char*>(bytes) : "", length);
            clear(row);
            binaries_.add(row, std::move(value), slots_);
            break;
        }
        default:
            return E_TYPE_NOT_MATCH;
    }
    types_[row] = type;
    return E_OK;
}

const char* VariantArray::data(uint32_t row, uint32_t& length) const {
    length = 0;
    if (row >= size_) return nullptr;
    uint32_t s = slots_[row];
    switch (VariantType::group(types_[row])) {
        case BOOLEAN:
            length = sizeof(bool);
            return reinterpret_cast<const char*>(&booleans_.values[s].value);
        case INT32:
            length = sizeof(int32_t);
            return reinterpret_cast<const char*>(&ints_.values[s]);
        case INT64:
            length = sizeof(int64_t);
            return reinterpret_cast<const char*>(&longs_.values[s]);
        case FLOAT:
            length = sizeof(float);
            return reinterpret_cast<const char*>(&floats_.values[s]);
        case DOUBLE:
            length = sizeof(double);
            return reinterpret_cast<const char*>(&doubles_.values[s]);
        case TEXT:
            length = static_cast<uint32_t>(binaries_.values[s].size());
            return binaries_.values[s].c_str();
        default:
            return nullptr;
    }
}

void VariantArray::rebind(uint32_t row) {
    switch (VariantType::group(types_[row])) {
        case BOOLEAN:
            booleans_.owners[slots_[row]] = row;
            break;
        case INT32:
            ints_.owners[slots_[row]] = row;
            break;
        case INT64:
            longs_.owners[slots_[row]] = row;
            break;
        case FLOAT:
            floats_.owners[slots_[row]] = row;
            break;
        case DOUBLE:
            doubles_.owners[slots_[row]] = row;
            break;
        case TEXT:
            binaries_.owners[slots_[row]] = row;
            break;
        default:
            break;
    }
}

int VariantArray::swap_rows(uint32_t a, uint32_t b) {
    if (a >= size_ || b >= size_) return E_OUT_OF_RANGE;
    std::swap(types_[a], types_[b]);
    std::swap(slots_[a], slots_[b]);
    rebind(a);
    rebind(b);
    return E_OK;
}

int VariantArray::copy_from(const VariantArray& src, uint32_t start,
                            uint32_t dest, uint32_t count) {
    if (start > src.size_ || count > src.size_ - start ||
        count > UINT32_MAX - dest)
        return E_OUT_OF_RANGE;
    if (!count) return E_OK;
    ensure_capacity(dest + count);
    for (uint32_t i = 0; i < count; ++i) {
        uint32_t k = (&src == this && dest > start) ? count - 1 - i : i;
        uint32_t len;
        auto bytes = src.data(start + k, len);
        int ret = bytes ? set(dest + k, src.type_at(start + k), bytes, len)
                        : clear(dest + k);
        if (ret != E_OK) return ret;
    }
    return E_OK;
}

int VariantArray::select(const std::vector<uint32_t>& positions,
                         VariantArray& result) const {
    if (positions.size() > UINT32_MAX) return E_OUT_OF_RANGE;
    VariantArray tmp(static_cast<uint32_t>(positions.size()));
    for (auto row : positions) {
        int ret = tmp.append_from(*this, row, 1);
        if (ret != E_OK) return ret;
    }
    result = std::move(tmp);
    return E_OK;
}

bool VariantArray::equals(uint32_t row, const VariantArray& other,
                          uint32_t pos) const {
    if (row >= size_ || pos >= other.size_ || types_[row] != other.types_[pos])
        return false;
    uint32_t a, b;
    auto x = data(row, a);
    auto y = other.data(pos, b);
    if (types_[row] == FLOAT && std::isnan(load_native<float>(x)) &&
        std::isnan(load_native<float>(y)))
        return true;
    if (types_[row] == DOUBLE && std::isnan(load_native<double>(x)) &&
        std::isnan(load_native<double>(y)))
        return true;
    return a == b && (!a || memcmp(x, y, a) == 0);
}

namespace {
template <typename Buffer>
void emit(Buffer& out, uint64_t bits, uint32_t width) {
    while (width) out.push_back(static_cast<uint8_t>(bits >> (8 * --width)));
}
uint64_t take(const uint8_t* src, uint32_t width) {
    uint64_t value = 0;
    for (uint32_t i = 0; i < width; i++) value = (value << 8) | src[i];
    return value;
}
}  // namespace

int VariantArray::serialized_size(uint32_t start, uint32_t count, size_t& bytes,
                                  const uint8_t* nulls) const {
    if (start > capacity() || count > capacity() - start) return E_OUT_OF_RANGE;
    size_t size = static_cast<size_t>(count) + 1;  // tags and terminator
    unsigned groups = 0;
    for (uint32_t row = start; row < start + count; ++row) {
        auto type = output_type(row, nulls);
        if (type == NULL_TYPE) continue;
        auto group = VariantType::group(type);
        if (!(groups & (1u << group))) {
            groups |= 1u << group;
            ++size;
        }
        size += group == TEXT ? 4 + binaries_.values[slots_[row]].size()
                              : widths[group];
    }
    bytes = size;
    return E_OK;
}

int VariantArray::serialize(uint32_t start, uint32_t count,
                            std::vector<uint8_t>& out,
                            const uint8_t* nulls) const {
    return serialize_into(start, count, out, nulls);
}

int VariantArray::serialize(uint32_t start, uint32_t count, std::string& out,
                            const uint8_t* nulls) const {
    return serialize_into(start, count, out, nulls);
}

// Java encodes logical tags (0xff for null), then nonempty groups in
// physical type order. Each group's values follow logical row order.
template <typename Buffer>
int VariantArray::serialize_into(uint32_t start, uint32_t count, Buffer& out,
                                 const uint8_t* nulls) const {
    if (start > capacity() || count > capacity() - start) return E_OUT_OF_RANGE;
    const size_t tags = out.size();
    for (uint32_t i = start; i < start + count; ++i) {
        auto type = output_type(i, nulls);
        out.push_back(static_cast<typename Buffer::value_type>(
            type == NULL_TYPE ? 0xff : static_cast<uint8_t>(type)));
    }
    for (uint8_t g = 0; g <= TEXT; ++g) {
        bool header = false;
        for (uint32_t i = start; i < start + count; ++i) {
            auto tag = static_cast<uint8_t>(out[tags + i - start]);
            if (VariantType::group(static_cast<TSDataType>(tag)) != g) continue;
            if (!header) {
                out.push_back(g);
                header = true;
            }
            uint32_t len;
            auto p = data(i, len);
            if (g == TEXT) {
                emit(out, len, 4);
                out.insert(out.end(), p, p + len);
            } else if (g == BOOLEAN)
                out.push_back(*p ? 1 : 0);
            else if (len == 4)
                emit(out, load_native<uint32_t>(p), 4);
            else
                emit(out, load_native<uint64_t>(p), 8);
        }
    }
    out.push_back(static_cast<typename Buffer::value_type>(0xfe));
    return E_OK;
}

int VariantArray::deserialize(const uint8_t* bytes, size_t length,
                              uint32_t count, VariantArray& out,
                              size_t& consumed) {
    if (!bytes || length <= count) return E_INVALID_ARG;
    unsigned pending = 0;
    for (uint32_t i = 0; i < count; i++) {
        if (bytes[i] == 0xff) continue;
        auto g = VariantType::group(static_cast<TSDataType>(bytes[i]));
        if (g == INVALID_DATATYPE) return E_INVALID_ARG;
        pending |= 1u << g;
    }
    VariantArray tmp(count);
    tmp.size_ = count;
    size_t cursor = count;
    while (cursor < length) {
        uint8_t g = bytes[cursor++];
        if (g == 0xfe) {
            if (pending) return E_INVALID_ARG;
            out = std::move(tmp);
            consumed = cursor;
            return E_OK;
        }
        if (g > TEXT || !(pending & (1u << g))) return E_INVALID_ARG;
        pending &= ~(1u << g);
        for (uint32_t i = 0; i < count; i++) {
            auto type = static_cast<TSDataType>(bytes[i]);
            if (VariantType::group(type) != g) continue;
            uint32_t n = g == TEXT ? 4 : widths[g];
            if (n > length - cursor) return E_INVALID_ARG;
            int ret;
            if (g == TEXT) {
                n = static_cast<uint32_t>(take(bytes + cursor, 4));
                cursor += 4;
                if (n > length - cursor) return E_INVALID_ARG;
                ret = tmp.set(i, type, bytes + cursor, n);
            } else if (n == 1)
                ret = tmp.set(i, type, bytes + cursor, 1);
            else if (n == 4) {
                uint32_t v = static_cast<uint32_t>(take(bytes + cursor, n));
                ret = tmp.set(i, type, &v, n);
            } else {
                uint64_t v = take(bytes + cursor, n);
                ret = tmp.set(i, type, &v, n);
            }
            if (ret != E_OK) return ret;
            cursor += n;
        }
    }
    return E_INVALID_ARG;
}
}  // namespace common
