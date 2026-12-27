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
#include "compress/lz4_compressor.h"

#include <gtest/gtest.h>

#include <chrono>
#include <iostream>
#include <random>
#include <string>
#include <vector>

#include "compress/compressor_factory.h"

namespace {

class LZ4Test : public ::testing::Test {
   protected:
    void SetUp() override {}

    void TearDown() override {}

    std::string RandomString(int length) {
        static std::random_device rd;
        static std::mt19937 generator(rd());
        static std::uniform_int_distribution<> dis(33, 127);

        std::string result;
        result.reserve(length);
        for (int i = 0; i < length; ++i) {
            result.push_back(static_cast<char>(dis(generator)));
        }
        return result;
    }
};

TEST_F(LZ4Test, TestBytes1) {
    std::string input = RandomString(2000000);
    std::vector<char> uncompressed(input.begin(), input.end());

    storage::LZ4Compressor compressor;
    ASSERT_EQ(compressor.reset(true), common::E_OK);

    char* compressed_buf = nullptr;
    uint32_t compressed_buf_len = 0;
    auto start_time = std::chrono::high_resolution_clock::now();
    int ret = compressor.compress(uncompressed.data(), uncompressed.size(),
                                  compressed_buf, compressed_buf_len);
    auto end_time = std::chrono::high_resolution_clock::now();
    ASSERT_EQ(ret, common::E_OK);
    ASSERT_NE(compressed_buf, nullptr);
    auto compression_duration =
        std::chrono::duration_cast<std::chrono::milliseconds>(end_time -
                                                              start_time)
            .count();

    std::cout << "Compression time cost: " << compression_duration << " ms"
              << std::endl;
    std::cout << "Ratio: "
              << static_cast<double>(compressed_buf_len) / uncompressed.size()
              << std::endl;

    char* decompressed_buf = nullptr;
    uint32_t decompressed_buf_len = uncompressed.size();
    ASSERT_EQ(compressor.reset(false), common::E_OK);
    start_time = std::chrono::high_resolution_clock::now();
    ret = compressor.uncompress(compressed_buf, compressed_buf_len,
                                decompressed_buf, decompressed_buf_len);
    end_time = std::chrono::high_resolution_clock::now();
    ASSERT_EQ(ret, common::E_OK);
    ASSERT_NE(decompressed_buf, nullptr);
    auto decompression_duration =
        std::chrono::duration_cast<std::chrono::milliseconds>(end_time -
                                                              start_time)
            .count();

    std::cout << "Decompression time cost: " << decompression_duration << " ms"
              << std::endl;
    std::vector<char> decompressed(decompressed_buf,
                                   decompressed_buf + decompressed_buf_len);
    EXPECT_EQ(uncompressed, decompressed);

    compressor.after_compress(compressed_buf);
    compressor.after_uncompress(decompressed_buf);
}

TEST_F(LZ4Test, TestBytes2) {
    storage::LZ4Compressor compressor;

    int n = 500000;
    std::string input = RandomString(n);
    std::vector<char> uncompressed(input.begin(), input.end());

    char* compressed_buf = nullptr;
    uint32_t compressed_buf_len = 0;
    uint32_t compressed_buf_len_new = 0;
    ASSERT_EQ(compressor.reset(true), common::E_OK);
    ASSERT_EQ(compressor.compress(uncompressed.data(), uncompressed.size(),
                                  compressed_buf, compressed_buf_len),
              common::E_OK);
    ASSERT_NE(compressed_buf, nullptr);
    compressor.after_compress(compressed_buf);
    compressed_buf = nullptr;

    ASSERT_EQ(compressor.compress(uncompressed.data(), uncompressed.size(),
                                  compressed_buf, compressed_buf_len_new),
              common::E_OK);
    ASSERT_NE(compressed_buf, nullptr);
    EXPECT_EQ(compressed_buf_len_new, compressed_buf_len);

    char* decompressed_buf = nullptr;
    uint32_t decompressed_buf_len = uncompressed.size();
    ASSERT_EQ(compressor.reset(false), common::E_OK);
    ASSERT_EQ(compressor.uncompress(compressed_buf, compressed_buf_len,
                                    decompressed_buf, decompressed_buf_len),
              common::E_OK);
    ASSERT_NE(decompressed_buf, nullptr);

    std::vector<char> decompressed(decompressed_buf,
                                   decompressed_buf + decompressed_buf_len);
    EXPECT_EQ(uncompressed, decompressed);

    compressor.after_compress(compressed_buf);
    compressor.after_uncompress(decompressed_buf);
}

TEST_F(LZ4Test, AfterUncompressFreesParamNotMember) {
    storage::LZ4Compressor compressor;
    std::string input_a(1024, 'A');
    std::string input_b(2048, 'B');
    char* compressed_a = nullptr;
    char* compressed_b = nullptr;
    uint32_t compressed_a_len = 0;
    uint32_t compressed_b_len = 0;

    ASSERT_EQ(compressor.compress(&input_a[0], input_a.size(), compressed_a,
                                  compressed_a_len),
              common::E_OK);
    ASSERT_EQ(compressor.compress(&input_b[0], input_b.size(), compressed_b,
                                  compressed_b_len),
              common::E_OK);

    char* uncompressed_a = nullptr;
    char* uncompressed_b = nullptr;
    uint32_t uncompressed_a_len = 0;
    uint32_t uncompressed_b_len = 0;
    ASSERT_EQ(compressor.uncompress(compressed_a, compressed_a_len,
                                    uncompressed_a, uncompressed_a_len),
              common::E_OK);
    ASSERT_EQ(compressor.uncompress(compressed_b, compressed_b_len,
                                    uncompressed_b, uncompressed_b_len),
              common::E_OK);

    compressor.after_uncompress(uncompressed_a);
    EXPECT_EQ(uncompressed_b_len, input_b.size());
    EXPECT_EQ(memcmp(uncompressed_b, input_b.data(), uncompressed_b_len), 0);

    compressor.after_uncompress(uncompressed_b);
    compressor.after_compress(compressed_a);
    compressor.after_compress(compressed_b);
}

TEST_F(LZ4Test, UncompressReusesBufferAcrossDifferentPageSizes) {
    storage::LZ4Compressor compressor;
    // Small page, then a much larger one, then a small one again: the reused
    // buffer must grow for the large page (new allocation) and must be handed
    // out again, unchanged, for the following smaller page.
    const std::vector<std::string> payloads = {std::string(1024, 'a'),
                                               std::string(200000, 'b'),
                                               std::string(4096, 'c')};

    char* out_ptr[3] = {nullptr, nullptr, nullptr};
    for (size_t i = 0; i < payloads.size(); ++i) {
        std::string input = payloads[i];
        char* compressed = nullptr;
        uint32_t compressed_len = 0;
        ASSERT_EQ(compressor.reset(true), common::E_OK);
        ASSERT_EQ(compressor.compress(&input[0], input.size(), compressed,
                                      compressed_len),
                  common::E_OK);

        char* uncompressed = nullptr;
        uint32_t uncompressed_len = 0;
        ASSERT_EQ(compressor.reset(false), common::E_OK);
        ASSERT_EQ(compressor.uncompress(compressed, compressed_len,
                                        uncompressed, uncompressed_len),
                  common::E_OK);
        ASSERT_NE(uncompressed, nullptr);
        EXPECT_EQ(uncompressed_len, input.size());
        EXPECT_EQ(std::string(uncompressed, uncompressed_len), input);
        out_ptr[i] = uncompressed;

        compressor.after_uncompress(uncompressed);
        compressor.after_compress(compressed);
    }

    // Growth frees the old buffer and allocates a new one; the allocator may
    // reuse the same address, so only the guaranteed reuse for the smaller
    // page is asserted.
    EXPECT_EQ(out_ptr[1], out_ptr[2]);
}

// CompressorFactory::free() must run ~Compressor(): compressors are
// placement-new'd into mem_alloc() storage, and LZ4 retains its decompression
// buffer there.  Before the fix the buffer leaked on every recovered chunk
// (LeakSanitizer caught it in the file-recovery tests).
TEST_F(LZ4Test, FactoryFreeReleasesRetainedBuffer) {
    storage::Compressor* compressor = nullptr;
    ASSERT_EQ(common::E_OK, storage::CompressorFactory::alloc_compressor(
                                common::LZ4, compressor));
    ASSERT_NE(nullptr, compressor);

    std::string input(100000, 'z');
    char* compressed = nullptr;
    uint32_t compressed_len = 0;
    ASSERT_EQ(compressor->reset(true), common::E_OK);
    ASSERT_EQ(compressor->compress(&input[0], input.size(), compressed,
                                   compressed_len),
              common::E_OK);
    char* uncompressed = nullptr;
    uint32_t uncompressed_len = 0;
    ASSERT_EQ(compressor->reset(false), common::E_OK);
    ASSERT_EQ(compressor->uncompress(compressed, compressed_len, uncompressed,
                                     uncompressed_len),
              common::E_OK);
    EXPECT_EQ(std::string(uncompressed, uncompressed_len), input);
    compressor->after_uncompress(uncompressed);
    compressor->after_compress(compressed);
    storage::CompressorFactory::free(compressor);
}

TEST_F(LZ4Test, UncompressAfterPreviousPageNoLongerInvalidated) {
    storage::LZ4Compressor compressor;
    std::string input_a(2048, 'x');
    std::string input_b(8192, 'y');
    char* compressed_a = nullptr;
    char* compressed_b = nullptr;
    uint32_t compressed_a_len = 0;
    uint32_t compressed_b_len = 0;
    ASSERT_EQ(compressor.reset(true), common::E_OK);
    ASSERT_EQ(compressor.compress(&input_a[0], input_a.size(), compressed_a,
                                  compressed_a_len),
              common::E_OK);
    ASSERT_EQ(compressor.compress(&input_b[0], input_b.size(), compressed_b,
                                  compressed_b_len),
              common::E_OK);

    char* out_a = nullptr;
    uint32_t out_a_len = 0;
    ASSERT_EQ(compressor.reset(false), common::E_OK);
    ASSERT_EQ(
        compressor.uncompress(compressed_a, compressed_a_len, out_a, out_a_len),
        common::E_OK);
    // after_uncompress() releases ownership back to the compressor but must
    // leave the compressor usable for the next page.
    compressor.after_uncompress(out_a);

    char* out_b = nullptr;
    uint32_t out_b_len = 0;
    ASSERT_EQ(
        compressor.uncompress(compressed_b, compressed_b_len, out_b, out_b_len),
        common::E_OK);
    ASSERT_EQ(out_b_len, input_b.size());
    EXPECT_EQ(std::string(out_b, out_b_len), input_b);

    compressor.after_uncompress(out_b);
    compressor.after_compress(compressed_a);
    compressor.after_compress(compressed_b);
}

}  // namespace
