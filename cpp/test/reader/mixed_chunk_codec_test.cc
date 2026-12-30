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

#include <fcntl.h>
#include <gtest/gtest.h>

#include <chrono>
#include <cstdio>
#include <cstring>
#include <memory>
#include <string>
#include <vector>

#include "common/global.h"
#include "common/tsblock/tsblock.h"
#include "file/tsfile_io_reader.h"
#include "file/tsfile_io_writer.h"
#include "file/write_file.h"
#include "reader/tsfile_reader.h"
#include "reader/tsfile_series_scan_iterator.h"
#include "writer/chunk_writer.h"
#include "writer/time_chunk_writer.h"
#include "writer/value_chunk_writer.h"

namespace storage {
namespace {
using namespace common;

// A physical measurement can change encoding and compression across flushes.
// Use the low-level writer to construct such a series without changing a
// measurement schema while it is registered with the high-level writer.
class MixedChunkCodecTest : public ::testing::Test {
   protected:
    static constexpr int kRows = 2053;
    static constexpr int kChunks = 5;

    void SetUp() override {
        ASSERT_EQ(E_OK, libtsfile_init());
        previous_parallel_ = get_parallel_read_enabled();
        previous_page_size_ = g_config_value_.page_writer_max_point_num_;
        g_config_value_.page_writer_max_point_num_ = 513;
        path_ =
            "mixed_chunk_codec_" +
            std::to_string(
                std::chrono::steady_clock::now().time_since_epoch().count()) +
            ".tsfile";
        device_ = std::make_shared<StringArrayDeviceID>("root.sg.d1");
    }
    void TearDown() override {
        set_parallel_read_enabled(previous_parallel_);
        g_config_value_.page_writer_max_point_num_ = previous_page_size_;
        std::remove(path_.c_str());
        libtsfile_destroy();
    }

    template <typename Writer>
    static void finish(TsFileIOWriter& io, Writer& chunk, std::string name,
                       TSDataType type, TSEncoding encoding,
                       CompressionType compression) {
        ASSERT_EQ(E_OK, chunk.end_encode_chunk());
        ASSERT_EQ(E_OK, io.start_flush_chunk(chunk.get_chunk_data(), name, type,
                                             encoding, compression,
                                             chunk.num_of_pages()));
        ASSERT_EQ(E_OK, io.flush_chunk(chunk.get_chunk_data()));
        ASSERT_EQ(E_OK, io.end_flush_chunk(chunk.get_chunk_statistic()));
    }

    void write_file(bool aligned, int invalid_chunk = -1) {
        WriteFile file;
        int flags = O_WRONLY | O_CREAT | O_TRUNC;
#ifdef _WIN32
        flags |= O_BINARY;
#endif
        ASSERT_EQ(E_OK, file.create(path_, flags, 0666));
        TsFileIOWriter io;
        ASSERT_EQ(E_OK, io.init(&file));
        ASSERT_EQ(E_OK, io.start_file());
        const TSEncoding codecs[kChunks] = {DBP, SVB, PLAIN, FASTPFOR,
                                            FASTPFOR};
        for (int k = 0; k < kChunks; k++) {
            ASSERT_EQ(E_OK, io.start_flush_chunk_group(device_, aligned));
            int64_t base = k * kRows;
            // Include an encoding-only switch and a compression-only switch.
            CompressionType compression =
                (k == 2 || k == 4) ? get_default_compressor() : UNCOMPRESSED;
            if (aligned) {
                TimeChunkWriter time;
                auto time_encoding = k % 2 ? PLAIN : TS_2DIFF;
                ASSERT_EQ(E_OK, time.init("", time_encoding, compression));
                for (int i = 0; i < kRows; i++)
                    ASSERT_EQ(E_OK, time.write(base + i));
                ASSERT_NO_FATAL_FAILURE(
                    finish(io, time, "", VECTOR, time_encoding, compression));
                for (int col = 0; col < 2; col++) {
                    const auto code = codecs[col == 0 ? k : kChunks - 1 - k];
                    std::string name = col == 0 ? "v" : "w";
                    ValueChunkWriter value;
                    ASSERT_EQ(E_OK, value.init(name, INT64, code, compression));
                    for (int i = 0; i < kRows; i++) {
                        ASSERT_EQ(E_OK, value.write(base + i,
                                                    base + i + (col + 1) * 100,
                                                    false));
                    }
                    // Simulate an invalid physical header on a later chunk.
                    const auto label =
                        k == invalid_chunk && col == 0 ? ELF : code;
                    ASSERT_NO_FATAL_FAILURE(
                        finish(io, value, name, INT64, label, compression));
                }
            } else {
                ChunkWriter value;
                ASSERT_EQ(E_OK, value.init("v", INT64, codecs[k], compression));
                for (int i = 0; i < kRows; i++)
                    ASSERT_EQ(E_OK, value.write(base + i, base + i + 100));
                ASSERT_NO_FATAL_FAILURE(
                    finish(io, value, "v", INT64, codecs[k], compression));
            }
            ASSERT_EQ(E_OK, io.end_flush_chunk_group(aligned));
        }
        ASSERT_EQ(E_OK, io.end_file());
    }

    void check_file(bool multi, int invalid_chunk = -1) {
        TsFileIOReader io;
        ASSERT_EQ(E_OK, io.init(path_));
        PageArena arena;
        arena.init(512, MOD_TSFILE_READER);
        TsFileSeriesScanIterator* scan = nullptr;
        if (multi) {
            ASSERT_EQ(E_OK,
                      io.alloc_multi_ssi(device_, {"v", "w"}, scan, arena));
        } else {
            ASSERT_EQ(E_OK, io.alloc_ssi(device_, "v", scan, arena));
        }
        ASSERT_NE(nullptr, scan);
        auto release = [&io](TsFileSeriesScanIterator* s) { io.revert_ssi(s); };
        std::unique_ptr<TsFileSeriesScanIterator, decltype(release)> guard(
            scan, release);
        int rows = 0;
        bool saw_error = false;
        while (true) {
            TsBlock* block = nullptr;
            int result = scan->get_next(block, true);
            if (result == E_NO_MORE_DATA) break;
            if (invalid_chunk >= 0 && rows == invalid_chunk * kRows &&
                !saw_error) {
                ASSERT_EQ(E_INVALID_ARG, result);
                saw_error = true;
                rows += kRows;
                continue;
            }
            ASSERT_EQ(E_OK, result) << "at row " << rows;
            ASSERT_NE(nullptr, block);
            ASSERT_GT(block->get_row_count(), 0U);
            RowIterator it(block);
            while (it.has_next()) {
                for (int c = 0; c < (multi ? 3 : 2); c++) {
                    bool is_null = false;
                    uint32_t size = 0;
                    char* data = it.read(c, &size, &is_null);
                    ASSERT_FALSE(is_null);
                    ASSERT_EQ(sizeof(int64_t), size);
                    int64_t x = 0;
                    std::memcpy(&x, data, sizeof(x));
                    ASSERT_EQ(rows + c * 100, x);
                }
                it.next();
                rows++;
            }
            scan->revert_tsblock();
        }
        EXPECT_EQ(kRows * kChunks, rows);
        EXPECT_EQ(invalid_chunk >= 0, saw_error);
    }

    std::string path_;
    std::shared_ptr<IDeviceID> device_;
    bool previous_parallel_ = false;
    uint32_t previous_page_size_ = 0;
};

TEST_F(MixedChunkCodecTest, NonAlignedValues) {
    ASSERT_NO_FATAL_FAILURE(write_file(false));
    check_file(false);
}

TEST_F(MixedChunkCodecTest, AlignedTimeAndValues) {
    ASSERT_NO_FATAL_FAILURE(write_file(true));
    set_parallel_read_enabled(false);
    ASSERT_NO_FATAL_FAILURE(check_file(false));
    ASSERT_NO_FATAL_FAILURE(check_file(true));
#ifdef ENABLE_THREADS
    set_parallel_read_enabled(true);
    ASSERT_NO_FATAL_FAILURE(check_file(true));
#endif
}

TEST_F(MixedChunkCodecTest, RetryAfterInvalidValueHeaderSkipsOnlyBrokenPair) {
    ASSERT_NO_FATAL_FAILURE(write_file(true, 1));
    set_parallel_read_enabled(false);
    ASSERT_NO_FATAL_FAILURE(check_file(false, 1));
    ASSERT_NO_FATAL_FAILURE(check_file(true, 1));
#ifdef ENABLE_THREADS
    set_parallel_read_enabled(true);
    ASSERT_NO_FATAL_FAILURE(check_file(true, 1));
#endif
}

}  // namespace
}  // namespace storage
