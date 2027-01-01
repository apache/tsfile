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

#include "format/arrow_ipc_writer.h"

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <ctime>
#include <limits>
#include <utility>
#include <vector>

#include "format/output_format.h"
#include "utils/errno_define.h"

namespace tsfile_cli {
namespace {

// Minimal bottom-up FlatBuffers builder (little-endian) sufficient for Arrow
// IPC Schema and RecordBatch metadata messages.
class MiniFlatBuffer {
   public:
    MiniFlatBuffer() { buf_.reserve(1024); }

    uint32_t size() const { return static_cast<uint32_t>(buf_.size()); }

    void pad(size_t alignment) {
        const size_t rem = buf_.size() % alignment;
        if (rem != 0) {
            const size_t pad_bytes = alignment - rem;
            for (size_t i = 0; i < pad_bytes; ++i) {
                buf_.push_back(0);
            }
        }
    }

    // Reserve bytes at the front (we build from back to front in buf_, then
    // reverse-index via offset-from-end, matching FlatBuffers' standard
    // back-to-front layout).
    void prep(size_t size_bytes, size_t additional_bytes) {
        if (size_bytes > min_align_) {
            min_align_ = size_bytes;
        }
        const size_t align_size =
            (~(buf_.size() + additional_bytes) + 1) & (size_bytes - 1);
        for (size_t i = 0; i < align_size; ++i) {
            buf_.push_back(0);
        }
    }

    template <typename T>
    void push_le(T v) {
        uint8_t bytes[sizeof(T)];
        std::memcpy(bytes, &v, sizeof(T));
        // Store in reverse order because buf_ grows from the end backwards and
        // is reversed once at finish().
        for (size_t i = sizeof(T); i > 0; --i) {
            buf_.push_back(bytes[i - 1]);
        }
    }

    void push_bytes(const void* data, size_t len) {
        const uint8_t* p = static_cast<const uint8_t*>(data);
        for (size_t i = len; i > 0; --i) {
            buf_.push_back(p[i - 1]);
        }
    }

    void push_uoffset(uint32_t target_off) {
        prep(4, 0);
        const uint32_t rel = size() - target_off + 4;
        push_le<uint32_t>(rel);
    }

    uint32_t create_string(const std::string& s) {
        push_le<uint8_t>(0);
        prep(4, s.size() + 1);
        // Back up the null byte alignment cleanly: actually push padding first
        // before string bytes. Let's do standard back-to-front string layout:
        // [length:u32][bytes...]['\0'][padding]
        buf_.pop_back();
        const size_t total = s.size() + 1;
        prep(4, total);
        push_le<uint8_t>(0);
        push_bytes(s.data(), s.size());
        push_le<uint32_t>(static_cast<uint32_t>(s.size()));
        return size();
    }

    uint32_t create_offset_vector(const std::vector<uint32_t>& offsets) {
        prep(4, offsets.size() * 4);
        for (size_t i = offsets.size(); i > 0; --i) {
            push_uoffset(offsets[i - 1]);
        }
        push_le<uint32_t>(static_cast<uint32_t>(offsets.size()));
        return size();
    }

    // Inline 16-byte struct { int64_t a; int64_t b; } (FieldNode or Buffer).
    uint32_t create_i64_pair_vector(
        const std::vector<std::pair<int64_t, int64_t>>& items) {
        prep(8, items.size() * 16);
        // Also ensure vector length (u32) + body is aligned to 8 after length.
        for (size_t i = items.size(); i > 0; --i) {
            push_le<int64_t>(items[i - 1].second);
            push_le<int64_t>(items[i - 1].first);
        }
        push_le<uint32_t>(static_cast<uint32_t>(items.size()));
        return size();
    }

    struct FieldSlot {
        uint16_t id;
        uint32_t pos;  // buf_.size() after pushing this field
    };

    void start_table() {
        current_fields_.clear();
        table_start_ = size();
    }

    void add_u8(uint16_t id, uint8_t v, uint8_t def = 0) {
        if (v == def) return;
        prep(1, 0);
        push_le<uint8_t>(v);
        current_fields_.push_back({id, size()});
    }

    void add_i16(uint16_t id, int16_t v, int16_t def = 0) {
        if (v == def) return;
        prep(2, 0);
        push_le<int16_t>(v);
        current_fields_.push_back({id, size()});
    }

    void add_i32(uint16_t id, int32_t v, int32_t def = 0) {
        if (v == def) return;
        prep(4, 0);
        push_le<int32_t>(v);
        current_fields_.push_back({id, size()});
    }

    void add_i64(uint16_t id, int64_t v, int64_t def = 0) {
        if (v == def) return;
        prep(8, 0);
        push_le<int64_t>(v);
        current_fields_.push_back({id, size()});
    }

    void add_offset(uint16_t id, uint32_t off) {
        if (off == 0) return;
        push_uoffset(off);
        current_fields_.push_back({id, size()});
    }

    uint32_t end_table() {
        prep(4, 0);
        push_le<int32_t>(0);  // placeholder for soffset to vtable
        const uint32_t table_pos = size();

        uint16_t max_id = 0;
        bool has_fields = !current_fields_.empty();
        for (size_t i = 0; i < current_fields_.size(); ++i) {
            if (current_fields_[i].id > max_id) {
                max_id = current_fields_[i].id;
            }
        }
        const uint16_t num_slots = has_fields ? static_cast<uint16_t>(max_id + 1) : 0;
        std::vector<uint16_t> vtable(num_slots, 0);
        for (size_t i = 0; i < current_fields_.size(); ++i) {
            vtable[current_fields_[i].id] =
                static_cast<uint16_t>(table_pos - current_fields_[i].pos);
        }

        // Write vtable immediately before the table (in forward byte order).
        // Because we build backwards, pushing vtable now places it at a lower
        // address in the final buffer, so soffset = table_pos - vtable_pos > 0.
        for (size_t i = vtable.size(); i > 0; --i) {
            push_le<uint16_t>(vtable[i - 1]);
        }
        const uint16_t obj_size = static_cast<uint16_t>(table_pos - table_start_);
        const uint16_t vtable_size =
            static_cast<uint16_t>(4 + vtable.size() * 2);
        push_le<uint16_t>(obj_size);
        push_le<uint16_t>(vtable_size);
        const uint32_t vtable_pos = size();

        // Patch soffset at table_pos (recall buf_ is reversed!).
        // Byte index in reversed buf_ for table_pos is (table_pos - 4) .. (table_pos - 1).
        // In our push_le, the LSB of the int32 was pushed last (highest index = table_pos - 1).
        const int32_t soffset = static_cast<int32_t>(vtable_pos - table_pos);
        uint8_t sbytes[4];
        std::memcpy(sbytes, &soffset, 4);
        for (size_t k = 0; k < 4; ++k) {
            buf_[table_pos - 1 - k] = sbytes[k];
        }
        current_fields_.clear();
        return table_pos;
    }

    std::vector<uint8_t> finish(uint32_t root_table) {
        prep(std::max<size_t>(min_align_, 8), 4);
        push_uoffset(root_table);
        std::vector<uint8_t> out(buf_.size());
        for (size_t i = 0; i < buf_.size(); ++i) {
            out[i] = buf_[buf_.size() - 1 - i];
        }
        return out;
    }

   private:
    std::vector<uint8_t> buf_;
    size_t min_align_ = 1;
    uint32_t table_start_ = 0;
    std::vector<FieldSlot> current_fields_;
};

// Howard Hinnant's civil-to-days algorithm: days since 1970-01-01.
int32_t days_from_civil(int y, unsigned m, unsigned d) {
    y -= (m <= 2) ? 1 : 0;
    const int era = (y >= 0 ? y : y - 399) / 400;
    const unsigned yoe = static_cast<unsigned>(y - era * 400);
    const unsigned doy = (153 * (m + (m > 2 ? -3 : 9)) + 2) / 5 + d - 1;
    const unsigned doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    return static_cast<int32_t>(era * 146097 + static_cast<int>(doe) - 719468);
}

inline size_t align8(size_t n) { return (n + 7u) & ~static_cast<size_t>(7u); }

bool write_u32_le(std::ostream& out, uint32_t v) {
    uint8_t b[4];
    b[0] = static_cast<uint8_t>(v & 0xFFu);
    b[1] = static_cast<uint8_t>((v >> 8) & 0xFFu);
    b[2] = static_cast<uint8_t>((v >> 16) & 0xFFu);
    b[3] = static_cast<uint8_t>((v >> 24) & 0xFFu);
    out.write(reinterpret_cast<const char*>(b), 4);
    return out.good();
}

bool write_encapsulated_message(std::ostream& out,
                                const std::vector<uint8_t>& flatbuf) {
    const uint32_t kContinuation = 0xFFFFFFFFu;
    const size_t padded_len = align8(flatbuf.size());
    if (!write_u32_le(out, kContinuation) ||
        !write_u32_le(out, static_cast<uint32_t>(padded_len))) {
        return false;
    }
    if (!flatbuf.empty()) {
        out.write(reinterpret_cast<const char*>(flatbuf.data()),
                  static_cast<std::streamsize>(flatbuf.size()));
    }
    const size_t pad = padded_len - flatbuf.size();
    if (pad > 0) {
        const char zeros[8] = {0, 0, 0, 0, 0, 0, 0, 0};
        out.write(zeros, static_cast<std::streamsize>(pad));
    }
    return out.good();
}

bool write_padded_buffer(std::ostream& out, const std::vector<uint8_t>& buf) {
    if (!buf.empty()) {
        out.write(reinterpret_cast<const char*>(buf.data()),
                  static_cast<std::streamsize>(buf.size()));
    }
    const size_t pad = align8(buf.size()) - buf.size();
    if (pad > 0) {
        const char zeros[8] = {0, 0, 0, 0, 0, 0, 0, 0};
        out.write(zeros, static_cast<std::streamsize>(pad));
    }
    return out.good();
}

void set_bit(std::vector<uint8_t>& bitmap, int64_t row_idx, bool val) {
    const size_t byte_idx = static_cast<size_t>(row_idx >> 3);
    if (bitmap.size() <= byte_idx) {
        bitmap.resize(byte_idx + 1, 0);
    }
    if (val) {
        bitmap[byte_idx] =
            static_cast<uint8_t>(bitmap[byte_idx] | (1u << (row_idx & 7)));
    }
}

template <typename T>
void append_raw(std::vector<uint8_t>& buf, T value) {
    const size_t old = buf.size();
    buf.resize(old + sizeof(T));
    std::memcpy(buf.data() + old, &value, sizeof(T));
}

// Arrow FlatBuffer Type union enum values (Schema.fbs).
enum ArrowTypeUnion : uint8_t {
    kArrowInt = 2,
    kArrowFloatingPoint = 3,
    kArrowBinary = 4,
    kArrowUtf8 = 5,
    kArrowBool = 6,
    kArrowDate = 8,
};

// Arrow MessageHeader union enum values (Message.fbs).
enum ArrowMessageHeader : uint8_t {
    kMsgSchema = 1,
    kMsgRecordBatch = 3,
};

constexpr int16_t kArrowVersionV5 = 4;

std::vector<uint8_t> build_schema_message(
    const std::vector<std::string>& names,
    const std::vector<common::TSDataType>& types) {
    MiniFlatBuffer fb;
    std::vector<uint32_t> field_offsets;
    field_offsets.reserve(names.size());

    for (size_t i = 0; i < names.size(); ++i) {
        const uint32_t name_off = fb.create_string(names[i]);
        const uint32_t empty_children = fb.create_offset_vector({});
        uint8_t type_union = kArrowUtf8;
        uint32_t type_off = 0;

        switch (types[i]) {
            case common::BOOLEAN:
                type_union = kArrowBool;
                fb.start_table();
                type_off = fb.end_table();
                break;
            case common::INT32:
                type_union = kArrowInt;
                fb.start_table();
                fb.add_i32(0, 32, 0);
                fb.add_u8(1, 1, 0);  // is_signed = true
                type_off = fb.end_table();
                break;
            case common::INT64:
            case common::TIMESTAMP:
                type_union = kArrowInt;
                fb.start_table();
                fb.add_i32(0, 64, 0);
                fb.add_u8(1, 1, 0);  // is_signed = true
                type_off = fb.end_table();
                break;
            case common::FLOAT:
                type_union = kArrowFloatingPoint;
                fb.start_table();
                fb.add_i16(0, 1, 0);  // SINGLE = 1
                type_off = fb.end_table();
                break;
            case common::DOUBLE:
                type_union = kArrowFloatingPoint;
                fb.start_table();
                fb.add_i16(0, 2, 0);  // DOUBLE = 2
                type_off = fb.end_table();
                break;
            case common::DATE:
                type_union = kArrowDate;
                fb.start_table();
                // DateUnit::DAY = 0 (default in Arrow Schema.fbs; omit or write
                // explicitly — default is MILLISECOND=1 in Schema.fbs! So we
                // MUST write 0 explicitly by passing def=1!).
                fb.add_i16(0, 0, 1);
                type_off = fb.end_table();
                break;
            case common::BLOB:
                type_union = kArrowBinary;
                fb.start_table();
                type_off = fb.end_table();
                break;
            case common::STRING:
            case common::TEXT:
            default:
                type_union = kArrowUtf8;
                fb.start_table();
                type_off = fb.end_table();
                break;
        }

        fb.start_table();
        fb.add_offset(0, name_off);
        fb.add_u8(1, 1, 0);  // nullable = true
        fb.add_u8(2, type_union, 0);
        fb.add_offset(3, type_off);
        fb.add_offset(5, empty_children);
        field_offsets.push_back(fb.end_table());
    }

    const uint32_t fields_vec = fb.create_offset_vector(field_offsets);
    fb.start_table();
    // endianness = Little (0, default)
    fb.add_offset(1, fields_vec);
    const uint32_t schema_off = fb.end_table();

    fb.start_table();
    fb.add_i16(0, kArrowVersionV5, 0);
    fb.add_u8(1, kMsgSchema, 0);
    fb.add_offset(2, schema_off);
    fb.add_i64(3, 0, 0);
    const uint32_t msg_off = fb.end_table();

    return fb.finish(msg_off);
}

std::vector<uint8_t> build_record_batch_message(
    int64_t row_count,
    const std::vector<std::pair<int64_t, int64_t>>& field_nodes,
    const std::vector<std::pair<int64_t, int64_t>>& buffers,
    int64_t body_length) {
    MiniFlatBuffer fb;
    const uint32_t buffers_vec = fb.create_i64_pair_vector(buffers);
    const uint32_t nodes_vec = fb.create_i64_pair_vector(field_nodes);

    fb.start_table();
    fb.add_i64(0, row_count, 0);
    fb.add_offset(1, nodes_vec);
    fb.add_offset(2, buffers_vec);
    const uint32_t rb_off = fb.end_table();

    fb.start_table();
    fb.add_i16(0, kArrowVersionV5, 0);
    fb.add_u8(1, kMsgRecordBatch, 0);
    fb.add_offset(2, rb_off);
    fb.add_i64(3, body_length, 0);
    const uint32_t msg_off = fb.end_table();

    return fb.finish(msg_off);
}

bool is_varlen_type(common::TSDataType t) {
    return t == common::STRING || t == common::TEXT || t == common::BLOB;
}

}  // namespace

struct ArrowIpcStreamWriter::ColumnBuilder {
    common::TSDataType type = common::STRING;
    int64_t null_count = 0;
    std::vector<uint8_t> validity;
    std::vector<uint8_t> offsets;  // for STRING/TEXT/BLOB (int32 offsets)
    std::vector<uint8_t> data;

    void reset(common::TSDataType t) {
        type = t;
        null_count = 0;
        validity.clear();
        offsets.clear();
        data.clear();
        if (is_varlen_type(type)) {
            append_raw<int32_t>(offsets, 0);
        }
    }

    void append_null(int64_t row_idx) {
        ++null_count;
        set_bit(validity, row_idx, false);
        switch (type) {
            case common::BOOLEAN:
                set_bit(data, row_idx, false);
                break;
            case common::INT32:
            case common::DATE:
                append_raw<int32_t>(data, 0);
                break;
            case common::INT64:
            case common::TIMESTAMP:
                append_raw<int64_t>(data, 0);
                break;
            case common::FLOAT:
                append_raw<float>(data, 0.0f);
                break;
            case common::DOUBLE:
                append_raw<double>(data, 0.0);
                break;
            case common::STRING:
            case common::TEXT:
            case common::BLOB:
            default:
                append_raw<int32_t>(offsets, static_cast<int32_t>(data.size()));
                break;
        }
    }

    void append_from_result_set(storage::ResultSet* rs, uint32_t col_idx,
                                int64_t row_idx) {
        if (rs->is_null(col_idx)) {
            append_null(row_idx);
            return;
        }
        set_bit(validity, row_idx, true);
        switch (type) {
            case common::BOOLEAN:
                set_bit(data, row_idx, rs->get_value<bool>(col_idx));
                break;
            case common::INT32:
                append_raw<int32_t>(data, rs->get_value<int32_t>(col_idx));
                break;
            case common::INT64:
            case common::TIMESTAMP:
                append_raw<int64_t>(data, rs->get_value<int64_t>(col_idx));
                break;
            case common::FLOAT:
                append_raw<float>(data, rs->get_value<float>(col_idx));
                break;
            case common::DOUBLE:
                append_raw<double>(data, rs->get_value<double>(col_idx));
                break;
            case common::DATE: {
                std::tm d = rs->get_value<std::tm>(col_idx);
                const int32_t days = days_from_civil(
                    d.tm_year + 1900, static_cast<unsigned>(d.tm_mon + 1),
                    static_cast<unsigned>(d.tm_mday));
                append_raw<int32_t>(data, days);
                break;
            }
            case common::STRING:
            case common::TEXT: {
                common::String* s = rs->get_value<common::String*>(col_idx);
                const std::string utf8 =
                    s == nullptr ? std::string()
                                 : replace_invalid_utf8(s->to_std_string());
                if (!utf8.empty()) {
                    const size_t old = data.size();
                    data.resize(old + utf8.size());
                    std::memcpy(data.data() + old, utf8.data(), utf8.size());
                }
                append_raw<int32_t>(offsets, static_cast<int32_t>(data.size()));
                break;
            }
            case common::BLOB: {
                common::String* s = rs->get_value<common::String*>(col_idx);
                if (s != nullptr && s->len_ > 0 && s->buf_ != nullptr) {
                    const size_t old = data.size();
                    data.resize(old + s->len_);
                    std::memcpy(data.data() + old, s->buf_, s->len_);
                }
                append_raw<int32_t>(offsets, static_cast<int32_t>(data.size()));
                break;
            }
            default: {
                append_raw<int32_t>(offsets, static_cast<int32_t>(data.size()));
                break;
            }
        }
    }
};

ArrowIpcStreamWriter::ArrowIpcStreamWriter(
    std::ostream& out, std::vector<std::string> column_names,
    std::vector<common::TSDataType> column_types, int32_t batch_rows)
    : out_(out),
      column_names_(std::move(column_names)),
      column_types_(std::move(column_types)),
      batch_rows_(batch_rows > 0 ? batch_rows : 4096) {
    builders_.resize(column_types_.size());
    for (size_t i = 0; i < column_types_.size(); ++i) {
        builders_[i].reset(column_types_[i]);
    }
}

ArrowIpcStreamWriter::~ArrowIpcStreamWriter() = default;

bool ArrowIpcStreamWriter::write_schema() {
    if (schema_written_) {
        return true;
    }
    const std::string name_err = validate_column_names(column_names_);
    if (!name_err.empty()) {
        error_ = name_err;
        return false;
    }
    std::vector<std::string> clean_names;
    clean_names.reserve(column_names_.size());
    for (size_t i = 0; i < column_names_.size(); ++i) {
        clean_names.push_back(replace_invalid_utf8(column_names_[i]));
    }
    const std::vector<uint8_t> msg =
        build_schema_message(clean_names, column_types_);
    if (!write_encapsulated_message(out_, msg)) {
        error_ = "failed to write Arrow IPC schema message";
        return false;
    }
    schema_written_ = true;
    return true;
}

bool ArrowIpcStreamWriter::flush_batch() {
    if (buffered_rows_ == 0) {
        return true;
    }
    if (!write_schema()) {
        return false;
    }

    std::vector<std::pair<int64_t, int64_t>> field_nodes;
    std::vector<std::pair<int64_t, int64_t>> buffers;
    field_nodes.reserve(builders_.size());
    int64_t body_offset = 0;

    auto register_buf = [&](const std::vector<uint8_t>& b) {
        const int64_t len = static_cast<int64_t>(b.size());
        buffers.push_back(std::make_pair(body_offset, len));
        body_offset += static_cast<int64_t>(align8(b.size()));
    };

    for (size_t i = 0; i < builders_.size(); ++i) {
        field_nodes.push_back(
            std::make_pair(buffered_rows_, builders_[i].null_count));
        register_buf(builders_[i].validity);
        if (is_varlen_type(builders_[i].type)) {
            register_buf(builders_[i].offsets);
            register_buf(builders_[i].data);
        } else {
            register_buf(builders_[i].data);
        }
    }

    const std::vector<uint8_t> msg = build_record_batch_message(
        buffered_rows_, field_nodes, buffers, body_offset);
    if (!write_encapsulated_message(out_, msg)) {
        error_ = "failed to write Arrow IPC record batch header";
        return false;
    }

    for (size_t i = 0; i < builders_.size(); ++i) {
        if (!write_padded_buffer(out_, builders_[i].validity)) {
            error_ = "failed to write Arrow IPC validity buffer";
            return false;
        }
        if (is_varlen_type(builders_[i].type)) {
            if (!write_padded_buffer(out_, builders_[i].offsets) ||
                !write_padded_buffer(out_, builders_[i].data)) {
                error_ = "failed to write Arrow IPC variable-length buffer";
                return false;
            }
        } else {
            if (!write_padded_buffer(out_, builders_[i].data)) {
                error_ = "failed to write Arrow IPC data buffer";
                return false;
            }
        }
        builders_[i].reset(column_types_[i]);
    }

    buffered_rows_ = 0;
    return out_.good();
}

int ArrowIpcStreamWriter::append_result_set(storage::ResultSet* rs,
                                            long long& remaining_offset,
                                            long long& remaining_limit,
                                            long long& emitted_rows) {
    if (!write_schema()) {
        return common::E_INVALID_ARG;
    }
    const uint32_t ncol = static_cast<uint32_t>(column_types_.size());
    bool has_next = false;
    int code = common::E_OK;
    while ((code = rs->next(has_next)) == common::E_OK && has_next) {
        if (remaining_offset > 0) {
            --remaining_offset;
            continue;
        }
        if (remaining_limit == 0) {
            break;
        }
        for (uint32_t i = 1; i <= ncol; ++i) {
            builders_[i - 1].append_from_result_set(rs, i, buffered_rows_);
        }
        ++buffered_rows_;
        ++emitted_rows;
        if (remaining_limit > 0) {
            --remaining_limit;
        }
        if (buffered_rows_ >= batch_rows_) {
            if (!flush_batch()) {
                return common::E_FILE_WRITE_ERR;
            }
        }
    }
    return code;
}

bool ArrowIpcStreamWriter::finish() {
    if (finished_) {
        return true;
    }
    if (!write_schema()) {
        return false;
    }
    if (!flush_batch()) {
        return false;
    }
    // Arrow IPC end-of-stream marker: 0xFFFFFFFF followed by 0x00000000.
    if (!write_u32_le(out_, 0xFFFFFFFFu) || !write_u32_le(out_, 0u)) {
        error_ = "failed to write Arrow IPC end-of-stream marker";
        return false;
    }
    out_.flush();
    finished_ = true;
    return out_.good();
}

int emit_result_set_arrow_ipc(storage::ResultSet* rs, std::ostream& out,
                              long long offset, long long limit,
                              long long* emitted_rows,
                              std::string* output_error,
                              const std::string& strip_device_prefix,
                              int32_t batch_rows) {
    if (output_error != nullptr) {
        output_error->clear();
    }
    auto meta = rs->get_metadata();
    const uint32_t ncol = meta->get_column_count();
    const std::string device_prefix =
        strip_device_prefix.empty() ? std::string() : strip_device_prefix + ".";
    std::vector<std::string> names;
    std::vector<common::TSDataType> types;
    names.reserve(ncol);
    types.reserve(ncol);
    for (uint32_t i = 1; i <= ncol; ++i) {
        std::string name = meta->get_column_name(i);
        if (!device_prefix.empty() && name.size() > device_prefix.size() &&
            name.compare(0, device_prefix.size(), device_prefix) == 0) {
            name = name.substr(device_prefix.size());
        }
        names.push_back(std::move(name));
        types.push_back(meta->get_column_type(i));
    }

    ArrowIpcStreamWriter writer(out, std::move(names), std::move(types),
                                batch_rows);
    long long rem_offset = offset;
    long long rem_limit = limit;
    long long emitted = 0;
    const int code =
        writer.append_result_set(rs, rem_offset, rem_limit, emitted);
    if (!writer.error().empty()) {
        if (output_error != nullptr) {
            *output_error = writer.error();
        }
        return common::E_INVALID_ARG;
    }
    if (code == common::E_OK && rem_offset > 0) {
        return common::E_OUT_OF_RANGE;
    }
    if (code != common::E_OK) {
        return code;
    }
    if (!writer.finish()) {
        if (output_error != nullptr) {
            *output_error = writer.error();
        }
        return common::E_FILE_WRITE_ERR;
    }
    if (emitted_rows != nullptr) {
        *emitted_rows = emitted;
    }
    return common::E_OK;
}

}  // namespace tsfile_cli
