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
#include "compress/gzip_compressor.h"

#include <gtest/gtest.h>

#include <chrono>
#include <iostream>
#include <random>
#include <string>
#include <vector>

namespace {

class GZIPTest : public ::testing::Test {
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

TEST_F(GZIPTest, TestBytes1) {
    std::string input = RandomString(2000000);
    std::vector<char> uncompressed(input.begin(), input.end());

    storage::GZIPCompressor compressor;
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

TEST_F(GZIPTest, TestBytes2) {
    storage::GZIPCompressor compressor;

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

    ASSERT_EQ(compressor.reset(true), common::E_OK);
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
}  // namespace
