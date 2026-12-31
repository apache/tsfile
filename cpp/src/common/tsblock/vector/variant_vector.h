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

#ifndef COMMON_TSBLOCK_VECTOR_VARIANT_VECTOR_H
#define COMMON_TSBLOCK_VECTOR_VARIANT_VECTOR_H

#include <memory>
#include <stdexcept>

#include "common/tsblock/vector/vector.h"
#include "common/variant_array.h"

namespace common {

// Read-only region. Nullness is represented by a vacant logical slot, so
// both an overwrite and a null update remain visible through existing views.
class VariantView {
   public:
    VariantView(std::shared_ptr<const VariantArray> values, uint32_t offset,
                uint32_t count)
        : values_(std::move(values)), offset_(offset), count_(count) {}
    uint32_t size() const { return count_; }
    TSDataType type_at(uint32_t row) const {
        return row < count_ ? values_->type_at(offset_ + row) : NULL_TYPE;
    }
    const char* data(uint32_t row, uint32_t& len) const {
        if (row >= count_) {
            len = 0;
            return nullptr;
        }
        return values_->data(offset_ + row, len);
    }
    bool is_null(uint32_t row) const { return type_at(row) == NULL_TYPE; }
    int serialize(std::vector<uint8_t>& out) const {
        return values_->serialize(offset_, count_, out);
    }

   private:
    std::shared_ptr<const VariantArray> values_;
    uint32_t offset_, count_;
};

class VariantVector final : public Vector {
   public:
    VariantVector(uint32_t capacity, TsBlock* block)
        : Vector(VariantType::type(), capacity, block),
          array_(std::make_shared<VariantArray>(capacity)) {}
    const VariantArray& values() const { return *array_; }
    TSDataType type_at(uint32_t row) const { return array_->type_at(row); }
    std::shared_ptr<VariantView> region(uint32_t start, uint32_t count) const {
        if (start > row_num_ || count > row_num_ - start) return nullptr;
        return std::make_shared<VariantView>(array_, start, count);
    }
    int set(uint32_t row, TSDataType type, const void* data, uint32_t length) {
        if (row >= max_row_num_) return E_OUT_OF_RANGE;
        int ret = array_->set(row, type, data, length);
        if (ret != E_OK) return ret;
        while (row_num_ < row) set_null(row_num_);
        nulls_.clear(row);
        if (row_num_ == row) ++row_num_;
        return E_OK;
    }
    void set_null(uint32_t row) override {
        if (row >= max_row_num_) return;
        while (row_num_ < row) Vector::set_null(row_num_++);
        if (row_num_ == row) ++row_num_;
        Vector::set_null(row);
        array_->clear(row);
    }
    int copy_from(const VariantArray& src, uint32_t start, uint32_t dest,
                  uint32_t count) {
        if (dest > max_row_num_ || count > max_row_num_ - dest)
            return E_OUT_OF_RANGE;
        int ret = array_->copy_from(src, start, dest, count);
        if (ret != E_OK || count == 0) return ret;
        while (row_num_ < dest) set_null(row_num_);
        for (uint32_t i = dest; i < dest + count; ++i) {
            if (type_at(i) == NULL_TYPE)
                Vector::set_null(i);
            else
                nulls_.clear(i);
        }
        row_num_ = std::max(row_num_, dest + count);
        return E_OK;
    }
    int copy_positions(const std::vector<uint32_t>& positions,
                       VariantVector& result) const {
        if (positions.size() > result.max_row_num_) return E_OUT_OF_RANGE;
        VariantArray tmp;
        int ret = array_->select(positions, tmp);
        if (ret != E_OK) return ret;
        result.reset();
        return result.copy_from(tmp, 0, 0, tmp.size());
    }
    int deserialize(const uint8_t* data, size_t length, uint32_t count,
                    size_t& consumed) {
        if (count > max_row_num_) return E_OUT_OF_RANGE;
        VariantArray decoded;
        int ret =
            VariantArray::deserialize(data, length, count, decoded, consumed);
        if (ret != E_OK) return ret;
        decoded.ensure_capacity(max_row_num_);
        reset();
        *array_ = std::move(decoded);
        row_num_ = count;
        for (uint32_t i = 0; i < count; ++i)
            if (type_at(i) == NULL_TYPE) Vector::set_null(i);
        return E_OK;
    }
    void reverse() {
        for (uint32_t i = 0; i < row_num_ / 2; i++) {
            uint32_t j = row_num_ - 1 - i;
            array_->swap_rows(i, j);
            if (type_at(i) == NULL_TYPE)
                Vector::set_null(i);
            else
                nulls_.clear(i);
            if (type_at(j) == NULL_TYPE)
                Vector::set_null(j);
            else
                nulls_.clear(j);
        }
    }
    // Raw vector writes cannot infer a type from byte width. Use set()
    // or the typed RowAppender / ColAppender overload.
    void append(const char*, uint32_t) override {
        throw std::invalid_argument("VARIANT append requires a logical type");
    }
    int fill_repeated(const char*, uint32_t, uint32_t) override {
        return E_TYPE_NOT_MATCH;
    }
    char* read(uint32_t* len, bool* null, uint32_t row) override {
        *null = type_at(row) == NULL_TYPE;
        return const_cast<char*>(array_->data(row, *len));
    }
    char* read(uint32_t* len) override {
        return const_cast<char*>(array_->data(offset_, *len));
    }
    void reset() override {
        offset_ = row_num_ = 0;
        has_null_ = false;
        nulls_.reset();
        array_->reset();
    }
    void update_offset() override { ++offset_; }

   private:
    std::shared_ptr<VariantArray> array_;
};
}  // namespace common
#endif  // COMMON_TSBLOCK_VECTOR_VARIANT_VECTOR_H
