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

#ifndef READER_READ_CHUNK_HEADER_H
#define READER_READ_CHUNK_HEADER_H

#include <algorithm>
#include <limits>
#include <memory>

#include "common/allocator/alloc_base.h"
#include "common/allocator/byte_stream.h"
#include "common/tsfile_common.h"

namespace storage {

struct ChunkBufferDeleter {
    void operator()(char* buf) const { common::mem_free(buf); }
};
using ChunkBuffer = std::unique_ptr<char, ChunkBufferDeleter>;

// Keep the initial read-ahead for ordinary headers. For a long measurement
// name, use the serialized byte length to read the rest of the header.
template <typename ReadFileT>
inline int read_chunk_header(ReadFileT* read_file, int64_t offset,
                             ChunkHeader& header, ChunkBuffer& buf,
                             int32_t& buf_size, int32_t& read_len) {
    if (read_file == nullptr || buf == nullptr ||
        buf_size < ChunkHeader::MIN_SERIALIZED_SIZE || offset < 0) {
        return common::E_INVALID_ARG;
    }
    const int64_t file_size = read_file->file_size();
    if (offset >= file_size) {
        return common::E_TSFILE_CORRUPTED;
    }
    const int64_t remaining = file_size - offset;
    const int32_t initial =
        static_cast<int32_t>(std::min<int64_t>(buf_size, remaining));
    if (initial < ChunkHeader::MIN_SERIALIZED_SIZE) {
        return common::E_TSFILE_CORRUPTED;
    }
    int ret = read_file->read(offset, buf.get(), initial, read_len);
    if (ret != common::E_OK) {
        return ret;
    }
    if (read_len != initial) {
        return common::E_FILE_READ_ERR;
    }

    // The marker is followed by a signed varint byte length. Even the
    // smallest initial window contains the whole length prefix.
    common::ByteStream stream;
    stream.wrap_from(buf.get() + 1, initial - 1);
    int32_t name_len = 0;
    if (RET_FAIL(common::SerializationUtil::read_var_int(name_len, stream))) {
        return ret;
    }
    if (name_len < 0) {
        return common::E_TSFILE_CORRUPTED;
    }
    const int64_t name_end =
        1 + static_cast<int64_t>(stream.read_pos()) + name_len;
    // The suffix is a 1–5 byte data size followed by three one-byte fields.
    if (remaining < name_end + 4) {
        return common::E_PARTIAL_READ;
    }
    const int32_t max_read = std::numeric_limits<int32_t>::max();
    if (name_end + 4 > max_read) {
        return common::E_OVERFLOW;
    }
    int64_t header_end = name_end + 8;
    if (name_end < initial && initial < header_end) {
        // The initial window ends near the suffix. Use the actual varint width
        // when available so an already complete header needs no second read.
        stream.wrap_from(buf.get() + name_end, initial - name_end);
        uint32_t data_size = 0;
        ret = common::SerializationUtil::read_var_uint(data_size, stream);
        if (ret == common::E_OK) {
            header_end = name_end + stream.read_pos() + 3;
        } else if (!common::deserialize_buf_not_enough(ret)) {
            return ret;
        }
    }
    const int32_t target = static_cast<int32_t>(
        std::min<int64_t>(std::min(remaining, header_end), max_read));
    if (target > initial) {
        char* resized =
            static_cast<char*>(common::mem_realloc(buf.get(), target));
        if (resized == nullptr) {
            return common::E_OOM;
        }
        // realloc consumed the old allocation.
        buf.release();
        buf.reset(resized);
        buf_size = target;
        const int32_t needed = target - initial;
        int32_t extra = 0;
        if (RET_FAIL(read_file->read(offset + initial, buf.get() + initial,
                                     needed, extra))) {
            return ret;
        }
        if (extra != needed) {
            return common::E_FILE_READ_ERR;
        }
        read_len = target;
    }
    stream.wrap_from(buf.get(), read_len);
    header.reset();
    ret = header.deserialize_from(stream);
    if (common::deserialize_buf_not_enough(ret) && read_len == max_read &&
        remaining > max_read) {
        return common::E_OVERFLOW;
    }
    return ret;
}

}  // namespace storage

#endif  // READER_READ_CHUNK_HEADER_H
