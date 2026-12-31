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

#include "tablet.h"

#include <cstdlib>
#include <limits>

#include "allocator/alloc_base.h"
#include "container/bit_map.h"
#include "datatype/date_converter.h"
#include "utils/errno_define.h"

using namespace common;

namespace storage {

bool Tablet::has_variant() const {
    for (const auto& schema : *schema_vec_) {
        if (schema.data_type_ == VARIANT) return true;
    }
    return false;
}

int Tablet::init(bool table_model) {
    ASSERT(timestamps_ == nullptr);
    timestamps_ = static_cast<int64_t*>(
        common::mem_alloc(sizeof(int64_t) * max_row_num_, common::MOD_TABLET));
    if (timestamps_ == nullptr) return E_OOM;
    cur_row_size_ = 0;

    size_t schema_count = schema_vec_->size();
    std::pair<std::map<std::string, int>::iterator, bool> ins_res;
    for (size_t c = 0; c < schema_count; c++) {
        if (!table_model && schema_vec_->at(c).data_type_ == VARIANT) {
            return E_INVALID_ARG;
        }
        ins_res = schema_map_.insert(
            std::make_pair(to_lower(schema_vec_->at(c).measurement_name_), c));
        if (!ins_res.second) {
            return E_INVALID_ARG;
        }
    }
    ASSERT(schema_map_.size() == schema_count);
    value_matrix_ = static_cast<ValueMatrixEntry*>(common::mem_alloc(
        sizeof(ValueMatrixEntry) * schema_count, common::MOD_TABLET));
    if (value_matrix_ == nullptr) return E_OOM;
    memset(value_matrix_, 0, sizeof(ValueMatrixEntry) * schema_count);
    for (size_t c = 0; c < schema_count; ++c) {
        const MeasurementSchema& schema = schema_vec_->at(c);

        switch (schema.data_type_) {
            case VARIANT:
                value_matrix_[c].variant_data =
                    new (std::nothrow) VariantColumn(max_row_num_);
                if (!value_matrix_[c].variant_data) return E_OOM;
                break;
            case BOOLEAN: {
                size_t sz = sizeof(bool) * max_row_num_;
                value_matrix_[c].bool_data = static_cast<bool*>(
                    common::mem_alloc(sz, common::MOD_TABLET));
                if (value_matrix_[c].bool_data == nullptr) return E_OOM;
                memset(value_matrix_[c].bool_data, 0, sz);
                break;
            }
            case DATE:
            case INT32: {
                size_t sz = sizeof(int32_t) * max_row_num_;
                value_matrix_[c].int32_data = static_cast<int32_t*>(
                    common::mem_alloc(sz, common::MOD_TABLET));
                if (value_matrix_[c].int32_data == nullptr) return E_OOM;
                memset(value_matrix_[c].int32_data, 0, sz);
                break;
            }
            case TIMESTAMP:
            case INT64: {
                size_t sz = sizeof(int64_t) * max_row_num_;
                value_matrix_[c].int64_data = static_cast<int64_t*>(
                    common::mem_alloc(sz, common::MOD_TABLET));
                if (value_matrix_[c].int64_data == nullptr) return E_OOM;
                memset(value_matrix_[c].int64_data, 0, sz);
                break;
            }
            case FLOAT: {
                size_t sz = sizeof(float) * max_row_num_;
                value_matrix_[c].float_data = static_cast<float*>(
                    common::mem_alloc(sz, common::MOD_TABLET));
                if (value_matrix_[c].float_data == nullptr) return E_OOM;
                memset(value_matrix_[c].float_data, 0, sz);
                break;
            }
            case DOUBLE: {
                size_t sz = sizeof(double) * max_row_num_;
                value_matrix_[c].double_data = static_cast<double*>(
                    common::mem_alloc(sz, common::MOD_TABLET));
                if (value_matrix_[c].double_data == nullptr) return E_OOM;
                memset(value_matrix_[c].double_data, 0, sz);
                break;
            }
            case BLOB:
            case TEXT:
            case STRING: {
                void* mem =
                    common::mem_alloc(sizeof(StringColumn), common::MOD_TABLET);
                if (mem == nullptr) {
                    return E_OOM;
                }
                auto* sc = new (mem) StringColumn();
                sc->init(max_row_num_, max_row_num_ * 32);
                value_matrix_[c].string_col = sc;
                break;
            }
            default:
                ASSERT(false);
                return E_INVALID_ARG;
        }
    }

    bitmaps_ = static_cast<BitMap*>(
        common::mem_alloc(sizeof(BitMap) * schema_count, common::MOD_TABLET));
    if (bitmaps_ == nullptr) return E_OOM;
    for (size_t c = 0; c < schema_count; c++) {
        new (&bitmaps_[c]) BitMap();
        bitmaps_[c].init(max_row_num_, false, common::MOD_TABLET);
    }

    return E_OK;
}

void Tablet::destroy() {
    if (timestamps_ != nullptr) {
        common::mem_free(timestamps_);
        timestamps_ = nullptr;
    }

    if (value_matrix_ != nullptr) {
        for (size_t c = 0; c < schema_vec_->size(); c++) {
            const MeasurementSchema& schema = (*schema_vec_)[c];
            switch (schema.data_type_) {
                case VARIANT:
                    delete value_matrix_[c].variant_data;
                    break;
                case DATE:
                case INT32:
                    if (value_matrix_[c].int32_data)
                        common::mem_free(value_matrix_[c].int32_data);
                    break;
                case TIMESTAMP:
                case INT64:
                    if (value_matrix_[c].int64_data)
                        common::mem_free(value_matrix_[c].int64_data);
                    break;
                case FLOAT:
                    if (value_matrix_[c].float_data)
                        common::mem_free(value_matrix_[c].float_data);
                    break;
                case DOUBLE:
                    if (value_matrix_[c].double_data)
                        common::mem_free(value_matrix_[c].double_data);
                    break;
                case BOOLEAN:
                    if (value_matrix_[c].bool_data)
                        common::mem_free(value_matrix_[c].bool_data);
                    break;
                case BLOB:
                case TEXT:
                case STRING:
                    if (!value_matrix_[c].string_col) break;
                    value_matrix_[c].string_col->destroy();
                    common::mem_free(value_matrix_[c].string_col);
                    break;
                default:
                    break;
            }
        }
        common::mem_free(value_matrix_);
        value_matrix_ = nullptr;
    }

    if (bitmaps_ != nullptr) {
        size_t schema_count = schema_vec_->size();
        for (size_t c = 0; c < schema_count; c++) {
            bitmaps_[c].~BitMap();
        }
        common::mem_free(bitmaps_);
        bitmaps_ = nullptr;
    }
}

int Tablet::add_timestamp(uint32_t row_index, int64_t timestamp) {
    if (err_code_ != E_OK) {
        return err_code_;
    }
    ASSERT(timestamps_ != NULL);
    if (UNLIKELY(row_index >= static_cast<uint32_t>(max_row_num_))) {
        ASSERT(false);
        return E_OUT_OF_RANGE;
    }
    timestamps_[row_index] = timestamp;
    cur_row_size_ = std::max(row_index + 1, cur_row_size_);

    return E_OK;
}

int Tablet::set_timestamps(const int64_t* timestamps, uint32_t count) {
    if (err_code_ != E_OK) return err_code_;
    ASSERT(timestamps_ != NULL);
    if (UNLIKELY(count > static_cast<uint32_t>(max_row_num_))) {
        return E_OUT_OF_RANGE;
    }
    std::memcpy(timestamps_, timestamps, count * sizeof(int64_t));
    cur_row_size_ = std::max(count, cur_row_size_);
    return E_OK;
}

int Tablet::set_column_values(uint32_t schema_index, const void* data,
                              const uint8_t* bitmap, uint32_t count) {
    if (err_code_ != E_OK) return err_code_;
    if (UNLIKELY(schema_index >= schema_vec_->size())) return E_OUT_OF_RANGE;
    if (UNLIKELY(count > static_cast<uint32_t>(max_row_num_)))
        return E_OUT_OF_RANGE;

    const MeasurementSchema& schema = schema_vec_->at(schema_index);
    size_t elem_size = 0;
    void* dst = nullptr;
    switch (schema.data_type_) {
        case BOOLEAN:
            elem_size = sizeof(bool);
            dst = value_matrix_[schema_index].bool_data;
            break;
        case DATE:
        case INT32:
            elem_size = sizeof(int32_t);
            dst = value_matrix_[schema_index].int32_data;
            break;
        case TIMESTAMP:
        case INT64:
            elem_size = sizeof(int64_t);
            dst = value_matrix_[schema_index].int64_data;
            break;
        case FLOAT:
            elem_size = sizeof(float);
            dst = value_matrix_[schema_index].float_data;
            break;
        case DOUBLE:
            elem_size = sizeof(double);
            dst = value_matrix_[schema_index].double_data;
            break;
        default:
            return E_TYPE_NOT_SUPPORTED;
    }

    std::memcpy(dst, data, count * elem_size);
    if (bitmap == nullptr) {
        bitmaps_[schema_index].clear_all();
    } else {
        // copy_from also refreshes has_set_bits_; a plain memcpy into
        // get_bitmap() would leave the flag stale (e.g. cleared by a prior
        // clear_all()) and downstream may_have_set_bits() checks would skip
        // null-mask handling for the column.
        uint32_t bm_bytes = (count + 7) / 8;
        bitmaps_[schema_index].copy_from(reinterpret_cast<const char*>(bitmap),
                                         bm_bytes);
    }
    cur_row_size_ = std::max(count, cur_row_size_);
    return E_OK;
}

int Tablet::set_column_string_values(uint32_t schema_index,
                                     const int32_t* offsets, const char* data,
                                     const uint8_t* bitmap, uint32_t count) {
    if (err_code_ != E_OK) {
        return err_code_;
    }
    if (UNLIKELY(schema_index >= schema_vec_->size())) {
        return E_OUT_OF_RANGE;
    }
    if (UNLIKELY(count > static_cast<uint32_t>(max_row_num_))) {
        return E_OUT_OF_RANGE;
    }

    // Reject non-string types: the union member is StringColumn*, but for
    // numeric columns the same slot holds the numeric buffer pointer.
    // Interpreting it as StringColumn* and writing into ->buffer/->offsets
    // would corrupt the numeric buffer.
    const TSDataType dt = schema_vec_->at(schema_index).data_type_;
    if (dt != STRING && dt != TEXT && dt != BLOB) {
        return E_TYPE_NOT_MATCH;
    }
    StringColumn* sc = value_matrix_[schema_index].string_col;
    if (sc == nullptr) {
        return E_INVALID_ARG;
    }

    // offsets is the Arrow-style "offsets" array (count + 1 entries).  All
    // downstream code assumes offsets[0] == 0, offsets are non-negative,
    // and offsets[i] <= offsets[i+1].  Skipping these checks would let a
    // caller pass e.g. {0, 10, 5} and trigger an unsigned underflow on
    // (offsets[i+1] - offsets[i]) at serialize time, plus a wild memcpy.
    if (UNLIKELY(offsets == nullptr)) return E_INVALID_ARG;
    if (UNLIKELY(offsets[0] != 0)) return E_INVALID_ARG;
    for (uint32_t i = 0; i < count; i++) {
        if (UNLIKELY(offsets[i + 1] < offsets[i])) return E_INVALID_ARG;
    }
    if (UNLIKELY(offsets[count] < 0)) return E_INVALID_ARG;
    uint32_t total_bytes = static_cast<uint32_t>(offsets[count]);
    if (total_bytes > sc->buf_capacity) {
        char* new_buf = (char*)mem_realloc(sc->buffer, total_bytes);
        if (UNLIKELY(new_buf == nullptr)) return E_OOM;
        sc->buffer = new_buf;
        sc->buf_capacity = total_bytes;
    }

    if (total_bytes > 0) {
        std::memcpy(sc->buffer, data, total_bytes);
    }
    std::memcpy(sc->offsets, offsets, (count + 1) * sizeof(int32_t));
    sc->buf_used = total_bytes;

    if (bitmap == nullptr) {
        bitmaps_[schema_index].clear_all();
    } else {
        uint32_t bm_bytes = (count + 7) / 8;
        bitmaps_[schema_index].copy_from(reinterpret_cast<const char*>(bitmap),
                                         bm_bytes);
    }
    cur_row_size_ = std::max(count, cur_row_size_);
    return E_OK;
}

int Tablet::set_column_string_repeated(uint32_t schema_index, const char* str,
                                       uint32_t str_len, uint32_t count) {
    if (err_code_ != E_OK) return err_code_;
    if (UNLIKELY(schema_index >= schema_vec_->size())) return E_OUT_OF_RANGE;
    if (UNLIKELY(count > static_cast<uint32_t>(max_row_num_)))
        return E_OUT_OF_RANGE;

    // See set_column_string_values: the union member is only valid as
    // StringColumn* when the schema column is a variable-width type.
    const TSDataType dt = schema_vec_->at(schema_index).data_type_;
    if (dt != STRING && dt != TEXT && dt != BLOB) {
        return E_TYPE_NOT_MATCH;
    }
    StringColumn* sc = value_matrix_[schema_index].string_col;
    if (sc == nullptr) return E_INVALID_ARG;

    // str_len * count can overflow uint32_t; do the multiply in uint64_t and
    // reject anything that wouldn't fit, otherwise the subsequent loop would
    // walk past the truncated buf_capacity allocation.
    uint64_t total_bytes_64 =
        static_cast<uint64_t>(str_len) * static_cast<uint64_t>(count);
    if (total_bytes_64 > std::numeric_limits<uint32_t>::max()) {
        return E_OVERFLOW;
    }
    uint32_t total_bytes = static_cast<uint32_t>(total_bytes_64);
    if (total_bytes > sc->buf_capacity) {
        char* new_buf = (char*)mem_realloc(sc->buffer, total_bytes);
        if (UNLIKELY(new_buf == nullptr)) return E_OOM;
        sc->buffer = new_buf;
        sc->buf_capacity = total_bytes;
    }

    for (uint32_t i = 0; i < count; i++) {
        sc->offsets[i] = i * str_len;
        memcpy(sc->buffer + i * str_len, str, str_len);
    }
    sc->offsets[count] = total_bytes;
    sc->buf_used = total_bytes;

    bitmaps_[schema_index].clear_all();
    cur_row_size_ = std::max(count, cur_row_size_);
    return E_OK;
}

void Tablet::reset(uint32_t row_count) {
    if (err_code_ != E_OK) return;
    ASSERT(row_count <= max_row_num_);
    cur_row_size_ = row_count;
    reset_string_columns();
    // Bitmaps init to all-null (bit=1); writes flip bits to mark non-null.
    // Without resetting them here, a reused Tablet would inherit cleared
    // bits from the previous batch, causing stale values to be reported as
    // non-null and written out again.
    if (bitmaps_ != nullptr) {
        const size_t schema_count = schema_vec_->size();
        for (size_t c = 0; c < schema_count; c++) {
            if (schema_vec_->at(c).data_type_ == VARIANT) {
                value_matrix_[c].variant_data->values.reset();
            }
            bitmaps_[c].reset();
        }
    }
}

void* Tablet::get_value(int row_index, uint32_t schema_index,
                        common::TSDataType& data_type) const {
    if (err_code_ != E_OK || row_index < 0 ||
        static_cast<uint32_t>(row_index) >= max_row_num_ ||
        schema_index >= schema_vec_->size()) {
        return nullptr;
    }
    const MeasurementSchema& schema = schema_vec_->at(schema_index);

    ValueMatrixEntry column_values = value_matrix_[schema_index];
    data_type = schema.data_type_;
    if (schema.data_type_ == VARIANT) {
        auto& col = *column_values.variant_data;
        data_type = col.values.type_at(row_index);
        if (bitmaps_[schema_index].test(row_index)) return nullptr;
        uint32_t len;
        auto bytes = col.values.data(row_index, len);
        if (is_string_type(data_type) || data_type == OBJECT) {
            col.view = String(bytes, len);
            return &col.view;
        }
        return const_cast<char*>(bytes);
    }
    if (bitmaps_[schema_index].test(row_index)) {
        return nullptr;
    }
    switch (schema.data_type_) {
        case BOOLEAN: {
            bool* bool_values = column_values.bool_data;
            return &bool_values[row_index];
        }
        case INT32: {
            int32_t* int32_values = column_values.int32_data;
            return &int32_values[row_index];
        }
        case INT64: {
            int64_t* int64_values = column_values.int64_data;
            return &int64_values[row_index];
        }
        case FLOAT: {
            float* float_values = column_values.float_data;
            return &float_values[row_index];
        }
        case DOUBLE: {
            double* double_values = column_values.double_data;
            return &double_values[row_index];
        }
        case TEXT:
        case BLOB:
        case STRING: {
            return &column_values.string_col->get_string_view(row_index);
        }
        default:
            return nullptr;
    }
}

const VariantArray* Tablet::get_variant_array(uint32_t column) const {
    if (err_code_ != E_OK || column >= schema_vec_->size() ||
        schema_vec_->at(column).data_type_ != VARIANT)
        return nullptr;
    return &value_matrix_[column].variant_data->values;
}

int Tablet::copy_variant(uint32_t column, uint32_t dest,
                         const VariantArray& source, uint32_t start,
                         uint32_t count) {
    if (err_code_ != E_OK) return err_code_;
    if (column >= schema_vec_->size() || dest > max_row_num_ ||
        count > max_row_num_ - dest)
        return E_OUT_OF_RANGE;
    if (schema_vec_->at(column).data_type_ != VARIANT) return E_TYPE_NOT_MATCH;
    auto& array = value_matrix_[column].variant_data->values;
    int ret = array.copy_from(source, start, dest, count);
    if (ret != E_OK) return ret;
    for (uint32_t i = dest; i < dest + count; ++i) {
        if (array.type_at(i) == NULL_TYPE)
            bitmaps_[column].set(i);
        else
            bitmaps_[column].clear(i);
    }
    return E_OK;
}

int Tablet::set_null(uint32_t row, uint32_t column) {
    if (err_code_ != E_OK) return err_code_;
    if (column >= schema_vec_->size() || row >= max_row_num_)
        return E_OUT_OF_RANGE;
    if (schema_vec_->at(column).data_type_ == VARIANT) {
        value_matrix_[column].variant_data->values.clear(row);
    }
    bitmaps_[column].set(row);
    return E_OK;
}

int Tablet::add_object_chunk(uint32_t row, uint32_t column, bool last,
                             int64_t offset, const String& payload) {
    if ((!payload.buf_ && payload.len_) || payload.len_ > INT32_MAX - 9)
        return E_INVALID_ARG;
    std::string bytes(9, '\0');
    bytes[0] = last ? 1 : 0;
    for (unsigned i = 0; i < 8; ++i)
        bytes[8 - i] =
            static_cast<char>(static_cast<uint64_t>(offset) >> (8 * i));
    if (payload.len_) bytes.append(payload.buf_, payload.len_);
    return add_object_path(row, column, String(bytes));
}

int Tablet::put_variant(uint32_t row, uint32_t column, TSDataType type,
                        TSDataType carrier, const void* value) {
    // Allow the same widening writes as the Java Tablet overloads. In
    // particular INT32 cannot implicitly become a TIMESTAMP.
    if (carrier == INT32 && type == INT64)
        return add_value(
            row, column, type,
            static_cast<int64_t>(*static_cast<const int32_t*>(value)));
    if (carrier == INT32 && type == FLOAT)
        return add_value(
            row, column, type,
            static_cast<float>(*static_cast<const int32_t*>(value)));
    if (type == DOUBLE) {
        if (carrier == INT32)
            return add_value(
                row, column, type,
                static_cast<double>(*static_cast<const int32_t*>(value)));
        if (carrier == INT64)
            return add_value(
                row, column, type,
                static_cast<double>(*static_cast<const int64_t*>(value)));
        if (carrier == FLOAT)
            return add_value(
                row, column, type,
                static_cast<double>(*static_cast<const float*>(value)));
    }
    TSDataType expected = type;
    if (type == DATE) expected = INT32;
    if (type == TIMESTAMP) expected = INT64;
    if (type == TEXT || type == BLOB || type == OBJECT) expected = STRING;
    if (carrier != expected) return E_TYPE_NOT_MATCH;

    if (carrier == STRING) {
        const auto& src = *static_cast<const String*>(value);
        return set_variant_cell(row, column, type, src.buf_, src.len_);
    }
    if (carrier > DOUBLE) return E_TYPE_NOT_MATCH;
    return set_variant_cell(row, column, type, value,
                            static_cast<uint32_t>(get_data_type_size(carrier)));
}

int Tablet::set_variant_cell(uint32_t row, uint32_t column, TSDataType type,
                             const void* bytes, uint32_t length) {
    if (err_code_ != E_OK) return err_code_;
    if (column >= schema_vec_->size() || row >= max_row_num_)
        return E_OUT_OF_RANGE;
    if (schema_vec_->at(column).data_type_ != VARIANT) return E_TYPE_NOT_MATCH;
    auto& array = value_matrix_[column].variant_data->values;
    int ret = array.set(row, type, bytes, length);
    if (ret != E_OK) return ret;
    bitmaps_[column].clear(row);
    return E_OK;
}

template <>
int Tablet::process_val(uint32_t row_index, uint32_t schema_index,
                        common::String str) {
    int ret = value_matrix_[schema_index].string_col->append(
        row_index, str.buf_, str.len_);
    if (ret != E_OK) {
        return ret;
    }
    bitmaps_[schema_index].clear(row_index); /* mark as non-null */
    return E_OK;
}

template <typename T>
int Tablet::process_val(uint32_t row_index, uint32_t schema_index, T val) {
    switch (schema_vec_->at(schema_index).data_type_) {
        case common::BOOLEAN:
            (value_matrix_[schema_index].bool_data)[row_index] =
                static_cast<bool>(val);
            break;
        case common::DATE:
        case common::INT32:
            value_matrix_[schema_index].int32_data[row_index] =
                static_cast<int32_t>(val);
            break;
        case common::TIMESTAMP:
        case common::INT64:
            value_matrix_[schema_index].int64_data[row_index] =
                static_cast<int64_t>(val);
            break;
        case common::FLOAT:
            value_matrix_[schema_index].float_data[row_index] =
                static_cast<float>(val);
            break;
        case common::DOUBLE:
            value_matrix_[schema_index].double_data[row_index] =
                static_cast<double>(val);
            break;
        default:
            ASSERT(false);
    }
    bitmaps_[schema_index].clear(row_index); /* mark as non-null */
    return E_OK;
}

template <typename T>
int Tablet::add_value(uint32_t row_index, uint32_t schema_index, T val) {
    if (err_code_ != E_OK) {
        return err_code_;
    }
    int ret = common::E_OK;
    if (UNLIKELY(schema_index >= schema_vec_->size() ||
                 row_index >= max_row_num_)) {
        ret = common::E_OUT_OF_RANGE;
    } else {
        const MeasurementSchema& schema = schema_vec_->at(schema_index);
        if (schema.data_type_ == VARIANT) {
            return add_value(row_index, schema_index,
                             GetDataTypeFromTemplateType<T>(), val);
        }
        if (UNLIKELY(!TypeMatch<T>(schema.data_type_))) {
            return E_TYPE_NOT_MATCH;
        }
        ret = process_val(row_index, schema_index, val);
    }
    return ret;
}

template <>
int Tablet::add_value(uint32_t row_index, uint32_t schema_index, std::tm val) {
    if (err_code_ != E_OK) {
        return err_code_;
    }
    if (UNLIKELY(schema_index >= schema_vec_->size())) {
        return common::E_OUT_OF_RANGE;
    }
    int32_t date_int;
    int ret = common::DateConverter::date_to_int(val, date_int);
    if (ret != common::E_OK) {
        return ret;
    }
    if (schema_vec_->at(schema_index).data_type_ == VARIANT) {
        return add_value(row_index, schema_index, DATE, date_int);
    }
    return process_val(row_index, schema_index, date_int);
}

template <>
int Tablet::add_value(uint32_t row_index, uint32_t schema_index,
                      const char* val) {
    if (!val) return set_null(row_index, schema_index);
    return add_value(row_index, schema_index, String(val));
}

template <typename T>
int Tablet::add_value(uint32_t row_index, const std::string& measurement_name,
                      T val) {
    int ret = common::E_OK;
    if (err_code_ != E_OK) {
        return err_code_;
    }
    SchemaMapIterator find_iter = schema_map_.find(to_lower(measurement_name));
    if (LIKELY(find_iter == schema_map_.end())) {
        ret = E_INVALID_ARG;
    } else {
        ret = add_value(row_index, find_iter->second, val);
    }
    return ret;
}

template <>
int Tablet::add_value(
    uint32_t row_index, uint32_t schema_index,
    std::string val) {  // NOLINT(performance-unnecessary-value-param)
    return add_value(row_index, schema_index, String(val));
}

template <>
int Tablet::add_value(uint32_t row_index, const std::string& measurement_name,
                      const char* val) {
    if (!val) {
        auto it = schema_map_.find(to_lower(measurement_name));
        if (it == schema_map_.end()) return E_INVALID_ARG;
        return set_null(row_index, it->second);
    }
    return add_value(row_index, measurement_name, String(val));
}

template <>
int Tablet::add_value(
    uint32_t row_index, const std::string& measurement_name,
    // Signature must match the primary template (T val).
    std::string val) {  // NOLINT(performance-unnecessary-value-param)
    return add_value(row_index, measurement_name, String(val));
}

template int Tablet::add_value(uint32_t row_index, uint32_t schema_index,
                               bool val);
template int Tablet::add_value(uint32_t row_index, uint32_t schema_index,
                               int32_t val);
template int Tablet::add_value(uint32_t row_index, uint32_t schema_index,
                               int64_t val);
template int Tablet::add_value(uint32_t row_index, uint32_t schema_index,
                               float val);
template int Tablet::add_value(uint32_t row_index, uint32_t schema_index,
                               double val);
template int Tablet::add_value(uint32_t row_index, uint32_t schema_index,
                               String val);

template int Tablet::add_value(uint32_t row_index,
                               const std::string& measurement_name, bool val);
template int Tablet::add_value(uint32_t row_index,
                               const std::string& measurement_name,
                               int32_t val);
template int Tablet::add_value(uint32_t row_index,
                               const std::string& measurement_name,
                               int64_t val);
template int Tablet::add_value(uint32_t row_index,
                               const std::string& measurement_name, float val);
template int Tablet::add_value(uint32_t row_index,
                               const std::string& measurement_name, double val);
template int Tablet::add_value(uint32_t row_index,
                               const std::string& measurement_name, String val);
template int Tablet::add_value(uint32_t row_index,
                               const std::string& measurement_name,
                               std::tm val);

void Tablet::set_column_categories(
    const std::vector<ColumnCategory>& column_categories) {
    for (size_t i = 0; i < schema_vec_->size(); ++i) {
        if (schema_vec_->at(i).data_type_ == VARIANT &&
            !column_categories.empty() &&
            (i >= column_categories.size() ||
             column_categories[i] != ColumnCategory::FIELD)) {
            err_code_ = E_INVALID_ARG;
            return;
        }
    }
    column_categories_ = column_categories;
    id_column_indexes_.clear();
    for (size_t i = 0; i < column_categories_.size(); i++) {
        ColumnCategory columnCategory = column_categories_[i];
        if (columnCategory == ColumnCategory::TAG) {
            id_column_indexes_.push_back(i);
        }
    }
}

void Tablet::reset_string_columns() {
    size_t schema_count = schema_vec_->size();
    for (size_t c = 0; c < schema_count; c++) {
        const MeasurementSchema& schema = schema_vec_->at(c);
        if (schema.data_type_ == STRING || schema.data_type_ == TEXT ||
            schema.data_type_ == BLOB) {
            value_matrix_[c].string_col->reset();
        }
    }
}

std::vector<uint32_t> Tablet::find_all_device_boundaries() const {
    const uint32_t row_count = get_cur_row_size();
    if (row_count <= 1) return {};

    // Use uint64_t bitmap instead of vector<bool> for faster set/test/scan.
    const uint32_t nwords = (row_count + 63) / 64;
    std::vector<uint64_t> boundary(nwords, 0);

    // Walk id columns RIGHT to LEFT.  In time-series tag systems the rightmost
    // tags (sensor_id, metric_name, etc.) typically have the highest
    // cardinality and change most often.  By processing them first we mark most
    // of the boundary bitmap early; subsequent (lower-cardinality) columns then
    // short- circuit on `boundary[i] already set` for the bulk of their rows.
    // Reverse order also lets us bail out of the entire scan as soon as every
    // possible boundary is marked.
    uint32_t boundary_count = 0;
    const uint32_t max_boundaries = row_count - 1;
    for (auto it = id_column_indexes_.rbegin(); it != id_column_indexes_.rend();
         ++it) {
        if (*it == -1) {
            // A TAG omitted from the tablet is null for every row.
            continue;
        }
        const StringColumn& sc = *value_matrix_[*it].string_col;
        const int32_t* off = sc.offsets;
        const char* buf = sc.buffer;
        common::BitMap& bitmap = const_cast<common::BitMap&>(bitmaps_[*it]);
        for (uint32_t i = 1; i < row_count; i++) {
            if (boundary[i >> 6] & (1ULL << (i & 63))) {
                continue;
            }
            const bool prev_null = bitmap.test(i - 1);
            const bool curr_null = bitmap.test(i);
            if (prev_null != curr_null) {
                boundary[i >> 6] |= (1ULL << (i & 63));
                if (++boundary_count >= max_boundaries) {
                    break;
                }
                continue;
            }
            if (prev_null) {
                continue;
            }
            // Signed int32 widths so an offset-array corruption that would
            // otherwise underflow to a huge unsigned value surfaces as
            // len < 0 instead.  memcmp's size_t param needs an explicit cast,
            // guarded by `len_a > 0`.
            int32_t len_a = off[i] - off[i - 1];
            int32_t len_b = off[i + 1] - off[i];
            if (len_a != len_b ||
                (len_a > 0 && memcmp(buf + off[i - 1], buf + off[i],
                                     static_cast<size_t>(len_a)) != 0)) {
                boundary[i >> 6] |= (1ULL << (i & 63));
                if (++boundary_count >= max_boundaries) {
                    break;
                }
            }
        }
        if (boundary_count >= max_boundaries) {
            break;
        }
    }

    // Collect boundary positions using bitscan
    std::vector<uint32_t> result;
    for (uint32_t w = 0; w < nwords; w++) {
        uint64_t bits = boundary[w];
        while (bits) {
            uint32_t bit =
                static_cast<uint32_t>(common::bitops::ctz_nonzero(bits));
            uint32_t idx = w * 64 + bit;
            if (idx > 0 && idx < row_count) {
                result.push_back(idx);
            }
            bits &= bits - 1;  // clear lowest set bit
        }
    }
    return result;
}

std::shared_ptr<IDeviceID> Tablet::get_device_id(int i) const {
    std::vector<std::string*> id_array;
    id_array.push_back(new std::string(insert_target_name_));
    for (auto id_column_idx : id_column_indexes_) {
        common::TSDataType data_type = INVALID_DATATYPE;
        void* value_ptr = id_column_idx == -1
                              ? nullptr
                              : get_value(i, id_column_idx, data_type);
        if (value_ptr == nullptr) {
            id_array.push_back(nullptr);
            continue;
        }
        common::String str;
        switch (data_type) {
            case STRING:
                str = *static_cast<common::String*>(value_ptr);
                if (str.buf_ == nullptr || str.len_ == 0) {
                    id_array.push_back(new std::string());
                } else {
                    id_array.push_back(new std::string(str.buf_, str.len_));
                }
                break;
            default:
                break;
        }
    }
    auto res = std::make_shared<StringArrayDeviceID>(id_array);
    res->trim_trailing_null_tags();
    for (auto& id : id_array) {
        if (id != nullptr) {
            delete id;
        }
    }
    return res;
}

}  // end namespace storage
