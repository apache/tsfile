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

// Unit tests for read_chunk_header(): a serialized chunk header embeds the
// measurement name, so the read window must grow with the name, but it must
// stay bounded when a corrupt length field claims an enormous name.

#include "reader/read_chunk_header.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstring>
#include <string>
#include <vector>

#include "common/allocator/alloc_base.h"
#include "common/allocator/byte_stream.h"
#include "common/tsfile_common.h"
#include "file/random_access_read_file.h"

using namespace common;
using namespace storage;

namespace {

class MemoryReadFile : public RandomAccessReadFile {
   public:
    explicit MemoryReadFile(std::vector<char> bytes)
        : bytes_(std::move(bytes)) {}
    bool is_opened() const override { return true; }
    int64_t file_size() const override {
        return static_cast<int64_t>(bytes_.size());
    }
    const std::string& file_path() const override { return path_; }
    int generation(uint64_t& size, uint64_t& fingerprint) const override {
        size = bytes_.size();
        fingerprint = 0;
        return E_OK;
    }
    int read(int64_t offset, char* buffer, int32_t size,
             int32_t& read_size) override {
        ++read_count;
        read_size = 0;
        if (offset < 0 || size < 0 ||
            offset >= static_cast<int64_t>(bytes_.size())) {
            return E_OK;
        }
        read_size = static_cast<int32_t>(
            std::min<int64_t>(size, bytes_.size() - offset));
        std::memcpy(buffer, bytes_.data() + offset, read_size);
        return E_OK;
    }
    void close() override {}
    int read_count = 0;

   private:
    std::vector<char> bytes_;
    std::string path_;
};

std::vector<char> take_stream_bytes(ByteStream& stream) {
    const int32_t size = static_cast<int32_t>(stream.total_size());
    char* raw = get_bytes_from_bytestream(stream);
    std::vector<char> bytes(raw, raw + size);
    mem_free(raw);
    return bytes;
}

ChunkHeader make_header(const std::string& name) {
    ChunkHeader header;
    header.measurement_name_ = name;
    header.data_size_ = 16;
    header.data_type_ = INT64;
    header.compression_type_ = UNCOMPRESSED;
    header.encoding_type_ = PLAIN;
    header.num_of_pages_ = 1;
    header.chunk_type_ = ONLY_ONE_PAGE_CHUNK_HEADER_MARKER;
    return header;
}

class ReadChunkHeaderTest : public ::testing::Test {};

TEST_F(ReadChunkHeaderTest, GrowsWindowForLongMeasurementName) {
    std::string name((1 << 20) + 1, 'n');
    ChunkHeader source = make_header(name);
    ByteStream out(1024, MOD_DEFAULT);  // owning stream, copied out below
    ASSERT_EQ(E_OK, source.serialize_to(out));
    std::vector<char> bytes = take_stream_bytes(out);
    MemoryReadFile file(bytes);

    int32_t buf_size = 1024;
    int32_t read_len = 0;
    ChunkBuffer buf(static_cast<char*>(mem_alloc(buf_size, MOD_CHUNK_READER)));
    ASSERT_NE(buf, nullptr);
    ChunkHeader parsed;
    ASSERT_EQ(E_OK,
              read_chunk_header(&file, 0, parsed, buf, buf_size, read_len));
    EXPECT_EQ(parsed.measurement_name_, name);
    EXPECT_EQ(parsed.data_size_, source.data_size_);
    // The helper parses the one header the stream holds, and reports its full
    // serialized length (ChunkHeader::serialize_to does not fill it in).
    EXPECT_EQ(parsed.serialized_size_, static_cast<int32_t>(bytes.size()));
    EXPECT_GT(parsed.serialized_size_, 1024);
    EXPECT_GT(buf_size, 1024);
    EXPECT_GE(read_len, parsed.serialized_size_);
}

TEST_F(ReadChunkHeaderTest, ReadsAgainOnlyWhenTheActualHeaderCrossesWindow) {
    for (const uint32_t data_size : {16u, 128u, 16384u}) {
        for (int name_len = 1014; name_len <= 1018; ++name_len) {
            SCOPED_TRACE(::testing::Message() << name_len << ", " << data_size);
            ChunkHeader source = make_header(std::string(name_len, 'x'));
            source.data_size_ = data_size;
            ByteStream out(1024, MOD_DEFAULT);
            ASSERT_EQ(E_OK, source.serialize_to(out));
            auto bytes = take_stream_bytes(out);
            const int header_size = static_cast<int>(bytes.size());
            bytes.resize(bytes.size() + data_size);
            MemoryReadFile file(std::move(bytes));
            int32_t buf_size = 1024;
            int32_t read_len = 0;
            ChunkBuffer buf(
                static_cast<char*>(mem_alloc(buf_size, MOD_CHUNK_READER)));
            ChunkHeader parsed;
            ASSERT_EQ(E_OK, read_chunk_header(&file, 0, parsed, buf, buf_size,
                                              read_len));
            EXPECT_EQ(header_size, parsed.serialized_size_);
            EXPECT_EQ(data_size, parsed.data_size_);
            EXPECT_EQ(header_size <= 1024 ? 1 : 2, file.read_count);
        }
    }
}

TEST_F(ReadChunkHeaderTest, RejectsNameBeyondFileBeforeGrowingBuffer) {
    ByteStream out(1024, MOD_DEFAULT);
    ASSERT_EQ(E_OK, SerializationUtil::write_char(
                        ONLY_ONE_PAGE_CHUNK_HEADER_MARKER, out));
    ASSERT_EQ(E_OK, SerializationUtil::write_var_int(2 * 1024 * 1024, out));
    const char tail[] = "abcd";
    ASSERT_EQ(E_OK, out.write_buf(tail, 4));
    std::vector<char> bytes = take_stream_bytes(out);
    bytes.resize(8192, 0);
    MemoryReadFile file(bytes);

    int32_t buf_size = 1024;
    int32_t read_len = 0;
    ChunkBuffer buf(static_cast<char*>(mem_alloc(buf_size, MOD_CHUNK_READER)));
    ASSERT_NE(buf, nullptr);
    ChunkHeader parsed;
    EXPECT_EQ(E_PARTIAL_READ,
              read_chunk_header(&file, 0, parsed, buf, buf_size, read_len));
    EXPECT_EQ(buf_size, 1024);
}

TEST_F(ReadChunkHeaderTest, RejectsUnrepresentableLengthPrefix) {
    std::vector<char> bytes(1024, static_cast<char>(0x80));
    MemoryReadFile file(bytes);
    int32_t buf_size = 1024;
    int32_t read_len = 0;
    ChunkBuffer buf(static_cast<char*>(mem_alloc(buf_size, MOD_CHUNK_READER)));
    ASSERT_NE(buf, nullptr);
    ChunkHeader parsed;
    EXPECT_EQ(E_TSFILE_CORRUPTED,
              read_chunk_header(&file, 0, parsed, buf, buf_size, read_len));
}

TEST_F(ReadChunkHeaderTest, RejectsOffsetAtOrBeyondEof) {
    ChunkHeader source = make_header("s");
    ByteStream out(1024, MOD_DEFAULT);
    ASSERT_EQ(E_OK, source.serialize_to(out));
    std::vector<char> bytes = take_stream_bytes(out);
    MemoryReadFile file(bytes);
    const int64_t file_size = file.file_size();

    int32_t buf_size = 1024;
    int32_t read_len = 0;
    ChunkBuffer buf(static_cast<char*>(mem_alloc(buf_size, MOD_CHUNK_READER)));
    ASSERT_NE(buf, nullptr);
    ChunkHeader parsed;
    EXPECT_EQ(E_TSFILE_CORRUPTED, read_chunk_header(&file, file_size, parsed,
                                                    buf, buf_size, read_len));
}

}  // namespace
