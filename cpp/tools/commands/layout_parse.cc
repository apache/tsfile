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

#include "commands/layout_parse.h"

#include "common/allocator/byte_stream.h"
#include "utils/errno_define.h"

namespace tsfile_cli {

bool is_chunk_marker(unsigned char marker) {
    const unsigned char marker_type = marker & 0x3F;
    return marker == static_cast<unsigned char>(storage::CHUNK_HEADER_MARKER) ||
           marker == static_cast<unsigned char>(
                         storage::ONLY_ONE_PAGE_CHUNK_HEADER_MARKER) ||
           marker_type ==
               static_cast<unsigned char>(storage::CHUNK_HEADER_MARKER) ||
           marker_type == static_cast<unsigned char>(
                              storage::ONLY_ONE_PAGE_CHUNK_HEADER_MARKER);
}

bool is_one_page_chunk(char chunk_type) {
    return (static_cast<unsigned char>(chunk_type) & 0x3F) ==
           static_cast<unsigned char>(
               storage::ONLY_ONE_PAGE_CHUNK_HEADER_MARKER);
}

int decode_chunk_header(const char* buf, int32_t len,
                        storage::ChunkHeader* header, uint32_t* header_size) {
    common::ByteStream bs;
    bs.wrap_from(const_cast<char*>(buf), len);
    storage::ChunkHeader decoded;
    const int ret = decoded.deserialize_from(bs);
    if (ret != common::E_OK) {
        return ret;
    }
    *header = decoded;
    *header_size = bs.read_pos();
    return common::E_OK;
}

int decode_chunk_group_id(const char* buf, int32_t len,
                          std::shared_ptr<storage::IDeviceID>* device_id,
                          uint32_t* id_size) {
    common::ByteStream bs;
    bs.wrap_from(const_cast<char*>(buf), len);
    std::shared_ptr<storage::IDeviceID> decoded =
        std::make_shared<storage::StringArrayDeviceID>();
    const int ret = decoded->deserialize(bs);
    if (ret != common::E_OK) {
        return ret;
    }
    *device_id = decoded;
    *id_size = bs.read_pos();
    return common::E_OK;
}

namespace {

// Data types for which the page header statistics can be decoded. Asking the
// statistics factory for any other type aborts the process, which a damaged
// chunk header must not be able to trigger.
bool has_page_statistic_type(common::TSDataType type) {
    switch (type) {
        case common::BOOLEAN:
        case common::DATE:
        case common::INT32:
        case common::INT64:
        case common::FLOAT:
        case common::DOUBLE:
        case common::STRING:
        case common::TEXT:
        case common::BLOB:
        case common::TIMESTAMP:
        case common::VECTOR:
            return true;
        default:
            return false;
    }
}

}  // namespace

int decode_page_header(const char* buf, int32_t len, bool with_statistic,
                       common::TSDataType data_type, PageHeaderInfo* info) {
    if (with_statistic && !has_page_statistic_type(data_type)) {
        return common::E_TSFILE_CORRUPTED;
    }
    common::ByteStream bs;
    bs.wrap_from(const_cast<char*>(buf), len);
    storage::PageHeader header;
    const int ret = header.deserialize_from(bs, with_statistic, data_type);
    if (ret != common::E_OK) {
        return ret;
    }
    info->uncompressed_size = header.uncompressed_size_;
    info->compressed_size = header.compressed_size_;
    info->header_size = bs.read_pos();
    info->has_statistic = header.statistic_ != nullptr;
    info->count = info->has_statistic ? header.statistic_->get_count() : 0;
    return common::E_OK;
}

}  // namespace tsfile_cli
