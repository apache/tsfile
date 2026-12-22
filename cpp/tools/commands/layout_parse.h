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

#ifndef TSFILE_CLI_LAYOUT_PARSE_H
#define TSFILE_CLI_LAYOUT_PARSE_H

#include <cstdint>
#include <memory>

#include "common/device_id.h"
#include "common/tsfile_common.h"

namespace tsfile_cli {

// Stateless decoders for the physical TsFile data area, shared by `sketch` and
// `analyze`. They only look at the bytes they are given and never touch the
// file, so callers stay in charge of buffering and I/O limits.

// True for a chunk-header marker byte, including the time/value column masks.
bool is_chunk_marker(unsigned char marker);

// True when the chunk type byte marks a chunk that holds exactly one page.
bool is_one_page_chunk(char chunk_type);

// Decodes a chunk header from buf[0, len). On success returns E_OK and sets
// the header and its serialized length in bytes. `name_end`, when given, is set
// to the end of the measurement name as soon as its length is known, even if
// buf[0, len) stops before the end of the header.
int decode_chunk_header(const char* buf, int32_t len,
                        storage::ChunkHeader* header, uint32_t* header_size,
                        int64_t* name_end = nullptr);

// Decodes the device ID that follows a chunk group marker from buf[0, len).
// `id_size` excludes the marker byte.
int decode_chunk_group_id(const char* buf, int32_t len,
                          std::shared_ptr<storage::IDeviceID>* device_id,
                          uint32_t* id_size);

// True for the data types a chunk can be written with, including VECTOR for
// time chunks. Their statistics can be decoded; asking the statistics factory
// for any other type aborts the process, which a damaged chunk header must not
// be able to trigger.
bool is_column_data_type(common::TSDataType type);

// Facts from one page header, using the real unsigned var-int lengths found on
// disk.
struct PageHeaderInfo {
    uint32_t uncompressed_size = 0;
    uint32_t compressed_size = 0;
    uint32_t header_size = 0;
    // True when the header carries statistics, in which case `count` is the
    // number of non-null values stored in the page.
    bool has_statistic = false;
    int64_t count = 0;
};

// Decodes a page header from buf[0, len). `with_statistic` is false for the
// single page of a one-page chunk, which stores no statistics. A data type
// that has no statistics is reported as E_TSFILE_CORRUPTED.
int decode_page_header(const char* buf, int32_t len, bool with_statistic,
                       common::TSDataType data_type, PageHeaderInfo* info);

}  // namespace tsfile_cli

#endif  // TSFILE_CLI_LAYOUT_PARSE_H
