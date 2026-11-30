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

#include <limits>

#include "common/allocator/alloc_base.h"
#include "common/allocator/byte_stream.h"
#include "common/tsfile_common.h"

namespace storage {

// Upper bound for a chunk-header read window. A valid header embeds the
// measurement name, so the window has to grow with the name; this cap keeps a
// corrupt length field from driving an arbitrarily large read/allocation. It
// matches the CLI sketch-layout probe limit (kMaxHeaderProbeBytes in
// cpp/tools/commands/sketch_layout.cc).
constexpr int32_t kMaxChunkHeaderWindow = 1 << 20;

// A serialized chunk header embeds the measurement name verbatim
// (chunk_type, var_str measurement_name, data_size, data_type, compression,
// encoding), so the header grows with the name and a long name can exceed any
// fixed read window. This reads and deserializes the chunk header at @p offset,
// starting from @p buf_size bytes and doubling the window while deserialization
// reports that more bytes are needed, up to the end of the file and to
// kMaxChunkHeaderWindow. A header that does not fit is reported as truncated
// rather than read into an unbounded buffer.
//
// @p buf is a caller-owned, non-null buffer of @p buf_size (> 0) bytes.
// mem_realloc() may move it, so the helper writes the final pointer back; the
// caller keeps ownership and must mem_free() it. On success @p read_len holds
// the bytes read into the window and @p header holds the parsed header; the
// caller wraps @p buf with @p read_len and then advances its stream by
// @p header.serialized_size_ so that the cursor lands on the first page header.
// On failure the caller must free @p buf as well.
template <typename ReadFileT>
inline int read_chunk_header(ReadFileT* read_file, int64_t offset,
                             ChunkHeader& header, char*& buf, int32_t& buf_size,
                             int32_t& read_len) {
    if (read_file == nullptr || buf == nullptr || buf_size <= 0) {
        return common::E_INVALID_ARG;
    }
    const int64_t file_size = read_file->file_size();
    if (offset < 0) {
        return common::E_INVALID_ARG;
    }
    if (offset >= file_size) {
        // Mirrors the old fixed-window read: an offset at or beyond EOF yields
        // no bytes at all, which is a corrupt chunk reference.
        return common::E_TSFILE_CORRUPTED;
    }
    const int64_t remaining = file_size - offset;
    const int64_t max_window =
        UTIL_MIN(static_cast<int64_t>(std::numeric_limits<int32_t>::max()),
                 static_cast<int64_t>(kMaxChunkHeaderWindow));
    int64_t want = buf_size;
    int ret = common::E_OK;
    while (true) {
        int64_t window = UTIL_MIN(UTIL_MIN(want, remaining), max_window);
        if (window < ChunkHeader::MIN_SERIALIZED_SIZE) {
            return common::E_TSFILE_CORRUPTED;
        }
        if (buf_size < window) {
            char* resized = static_cast<char*>(
                common::mem_realloc(buf, static_cast<uint32_t>(window)));
            if (resized == nullptr) {
                return common::E_OOM;
            }
            buf = resized;
            buf_size = static_cast<int32_t>(window);
        }
        read_len = 0;
        if (RET_FAIL(read_file->read(offset, buf, static_cast<int32_t>(window),
                                     read_len))) {
            return ret;
        } else if (read_len < window) {
            return common::E_FILE_READ_ERR;
        }
        common::ByteStream bs;
        bs.wrap_from(buf, read_len);
        header.reset();
        ret = header.deserialize_from(bs);
        if (!common::deserialize_buf_not_enough(ret)) {
            return ret;
        }
        // The header needs more bytes than this window holds. If the window
        // already covers the rest of the file or the window cap, it cannot be
        // a complete header: report it as truncated instead of reading more.
        if (window >= remaining || window >= max_window) {
            return ret;
        }
        want = window * 2;
    }
}

}  // namespace storage

#endif  // READER_READ_CHUNK_HEADER_H
