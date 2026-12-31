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

#ifndef COMMON_VARIANT_ARRAY_H
#define COMMON_VARIANT_ARRAY_H

#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "common/ts_data_type.h"
#include "utils/errno_define.h"

namespace common {

// These are logical capabilities, not a total ordering across physical groups.
struct VariantType {
    static constexpr TSDataType type() { return VARIANT; }
    static constexpr bool is_comparable() { return true; }
    static constexpr bool is_orderable() { return true; }
    static TSDataType group(TSDataType type);
};

// Logical tags keep DATE/TIMESTAMP and binary subtypes distinct. Dense
// physical groups use the inverse row mapping to reclaim slots in O(1).
class VariantArray {
   public:
    explicit VariantArray(uint32_t capacity = 0)
        : types_(capacity, NULL_TYPE), slots_(capacity) {}

    uint32_t capacity() const { return static_cast<uint32_t>(types_.size()); }
    uint32_t size() const { return size_; }
    void ensure_capacity(uint32_t n);
    void reset();
    TSDataType type_at(uint32_t row) const {
        return row < size_ ? types_[row] : NULL_TYPE;
    }
    // Native fixed-width bytes or the binary payload, including embedded
    // zeros. Returned storage is borrowed until the next mutation.
    const char* data(uint32_t row, uint32_t& length) const;
    int set(uint32_t row, TSDataType type, const void* bytes, uint32_t length);
    // Match Java numeric getters, including saturating floating-to-integral
    // conversions. Preserve the original logical tag.
    template <typename T>
    int get_number(uint32_t row, T& result) const {
        static_assert(std::is_same<T, int32_t>::value ||
                          std::is_same<T, int64_t>::value ||
                          std::is_same<T, float>::value ||
                          std::is_same<T, double>::value,
                      "Unsupported numeric target");
        if (row >= size_) return E_OUT_OF_RANGE;
        uint32_t slot = slots_[row];
        switch (VariantType::group(types_[row])) {
            case INT32:
                result = static_cast<T>(ints_.values[slot]);
                break;
            case INT64:
                result = static_cast<T>(longs_.values[slot]);
                break;
            case FLOAT:
                result = cast_float<T>(floats_.values[slot]);
                break;
            case DOUBLE:
                result = cast_float<T>(doubles_.values[slot]);
                break;
            default:
                return E_TYPE_NOT_MATCH;
        }
        return E_OK;
    }
    int clear(uint32_t row);
    int swap_rows(uint32_t a, uint32_t b);
    int copy_from(const VariantArray& src, uint32_t start, uint32_t dest,
                  uint32_t count);
    int append_from(const VariantArray& src, uint32_t start, uint32_t count) {
        return copy_from(src, start, size_, count);
    }
    int select(const std::vector<uint32_t>& positions,
               VariantArray& result) const;
    bool equals(uint32_t row, const VariantArray& other, uint32_t pos) const;
    // Java VariantArray single block. The enclosing column supplies the row
    // count. On failure the destination and consumed byte count are unchanged.
    // An optional bitmap uses absolute row indexes, low bit first. A set
    // bit hides the stored value without modifying the array.
    int serialized_size(uint32_t start, uint32_t count, size_t& bytes,
                        const uint8_t* nulls = nullptr) const;
    int serialize(uint32_t start, uint32_t count, std::vector<uint8_t>& out,
                  const uint8_t* nulls = nullptr) const;
    int serialize(uint32_t start, uint32_t count, std::string& out,
                  const uint8_t* nulls = nullptr) const;
    static int deserialize(const uint8_t* bytes, size_t length, uint32_t count,
                           VariantArray& out, size_t& consumed);

   private:
    template <typename Buffer>
    int serialize_into(uint32_t start, uint32_t count, Buffer& out,
                       const uint8_t* nulls) const;
    TSDataType output_type(uint32_t row, const uint8_t* nulls) const {
        return nulls && (nulls[row / 8] & (1u << (row % 8))) ? NULL_TYPE
                                                             : types_[row];
    }
    template <typename T>
    static T cast_float(double value) {
        if (std::is_integral<T>::value) {
            if (std::isnan(value)) return 0;
            if (value >= static_cast<double>((std::numeric_limits<T>::max)()))
                return (std::numeric_limits<T>::max)();
            if (value <=
                static_cast<double>((std::numeric_limits<T>::lowest)()))
                return (std::numeric_limits<T>::lowest)();
        }
        return static_cast<T>(value);
    }
    // Avoid vector<bool>'s proxy references.
    struct BooleanValue {
        bool value;
    };
    template <typename T>
    struct Group {
        std::vector<T> values;
        std::vector<uint32_t> owners;
        void reset() {
            values.clear();
            owners.clear();
        }
        void erase(uint32_t slot, std::vector<uint32_t>& slots) {
            if (slot + 1 != values.size()) {
                values[slot] = std::move(values.back());
                owners[slot] = owners.back();
                slots[owners[slot]] = slot;
            }
            values.pop_back();
            owners.pop_back();
        }
        void add(uint32_t row, T value, std::vector<uint32_t>& slots) {
            slots[row] = static_cast<uint32_t>(values.size());
            values.push_back(std::move(value));
            owners.push_back(row);
        }
    };
    void rebind(uint32_t row);
    uint32_t size_ = 0;
    std::vector<TSDataType> types_;
    std::vector<uint32_t> slots_;
    Group<BooleanValue> booleans_;
    Group<int32_t> ints_;
    Group<int64_t> longs_;
    Group<float> floats_;
    Group<double> doubles_;
    Group<std::string> binaries_;
};
}  // namespace common
#endif  // COMMON_VARIANT_ARRAY_H
