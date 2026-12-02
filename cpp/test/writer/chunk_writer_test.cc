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
#include "writer/chunk_writer.h"

#include <gtest/gtest.h>

#include "common/allocator/byte_stream.h"
#include "common/config/config.h"
#include "common/statistic.h"
#include "compress/compressor.h"
#include "encoding/encoder.h"

using namespace storage;
using namespace common;

class ChunkWriterTest : public ::testing::Test {
   protected:
    ChunkWriter chunk_writer;
    ColumnSchema col_schema;

    void SetUp() override {
        col_schema.column_name_ = "test_measurement";
        col_schema.data_type_ = TSDataType::DOUBLE;
        col_schema.encoding_ = TSEncoding::PLAIN;
        col_schema.compression_ = CompressionType::UNCOMPRESSED;

        ASSERT_EQ(chunk_writer.init(col_schema), E_OK);
    }

    void TearDown() override { chunk_writer.destroy(); }
};

TEST_F(ChunkWriterTest, InitWithParameters) {
    ChunkWriter writer;
    EXPECT_EQ(writer.init("test_measurement", TSDataType::DOUBLE,
                          TSEncoding::PLAIN, CompressionType::UNCOMPRESSED),
              E_OK);
    writer.destroy();
}

TEST_F(ChunkWriterTest, WriteBoolean) {
    EXPECT_EQ(chunk_writer.write(1234567890, true), E_TYPE_NOT_MATCH);
}

TEST_F(ChunkWriterTest, WriteInt32) {
    EXPECT_EQ(chunk_writer.write(1234567890, int32_t(42)), E_TYPE_NOT_MATCH);
}

TEST_F(ChunkWriterTest, WriteInt64) {
    EXPECT_EQ(chunk_writer.write(1234567890, int64_t(42)), E_TYPE_NOT_MATCH);
}

TEST_F(ChunkWriterTest, WriteFloat) {
    EXPECT_EQ(chunk_writer.write(1234567890, float(42.0)), E_TYPE_NOT_MATCH);
}

TEST_F(ChunkWriterTest, WriteDouble) {
    EXPECT_EQ(chunk_writer.write(1234567890, double(42.0)), E_OK);
}

TEST_F(ChunkWriterTest, WriteLargeDataSet) {
    for (int i = 0; i < 10000; ++i) {
        chunk_writer.write(i, double(i * 0.1));
    }
    EXPECT_EQ(chunk_writer.get_chunk_statistic()->count_, 10000);
}

TEST_F(ChunkWriterTest, EndEncodeChunk) {
    chunk_writer.write(1234567890, double(42.0));
    EXPECT_EQ(chunk_writer.end_encode_chunk(), E_OK);
    EXPECT_GT(chunk_writer.get_chunk_data().total_size(), 0);
}

TEST_F(ChunkWriterTest, DestroyChunkWriter) {
    chunk_writer.write(1234567890, double(42.0));
    chunk_writer.destroy();
    EXPECT_EQ(chunk_writer.get_chunk_statistic(), nullptr);
    EXPECT_EQ(chunk_writer.get_chunk_data().total_size(), 0);
}

namespace {
struct PagePointCapGuard {
    explicit PagePointCapGuard(uint32_t cap)
        : saved_(common::g_config_value_.page_writer_max_point_num_) {
        common::g_config_value_.page_writer_max_point_num_ = cap;
    }
    ~PagePointCapGuard() {
        common::g_config_value_.page_writer_max_point_num_ = saved_;
    }

   private:
    uint32_t saved_;
};
}  // namespace

// A string batch must be rejected as a whole when it does not follow the
// timestamps already appended, and a rejected batch must not advance the
// chunk's last timestamp.
TEST_F(ChunkWriterTest, WriteStringBatchRejectsOutOfOrder) {
    PagePointCapGuard page_guard(3);
    common::set_allow_non_decreasing_timestamps(false);
    ChunkWriter writer;
    ASSERT_EQ(writer.init("string_measurement", TSDataType::STRING,
                          TSEncoding::PLAIN, CompressionType::UNCOMPRESSED),
              E_OK);
    const char* buffer = "aabbccdd";
    const uint32_t offsets[5] = {0, 2, 4, 6, 8};
    const int64_t first[3] = {10, 11, 13};
    ASSERT_EQ(writer.write_string_batch(first, buffer, offsets, 0, 3), E_OK);

    // Equal to the last timestamp: rejected under the default policy.
    const int64_t equal[1] = {13};
    EXPECT_EQ(writer.write_string_batch(equal, buffer, offsets, 0, 1),
              E_OUT_OF_ORDER);
    // Strictly decreasing.
    const int64_t older[1] = {12};
    EXPECT_EQ(writer.write_string_batch(older, buffer, offsets, 0, 1),
              E_OUT_OF_ORDER);
    // A decrease inside the batch rejects the whole batch.
    const int64_t unordered[3] = {14, 16, 15};
    EXPECT_EQ(writer.write_string_batch(unordered, buffer, offsets, 0, 3),
              E_OUT_OF_ORDER);

    // Nothing from the rejected batches advanced the last timestamp.
    const int64_t next[1] = {14};
    EXPECT_EQ(writer.write_string_batch(next, buffer, offsets, 0, 1), E_OK);
    EXPECT_EQ(writer.write_string_batch(equal, buffer, offsets, 0, 1),
              E_OUT_OF_ORDER);
    writer.destroy();
}

// The last appended timestamp survives page seals for batched writes too.
TEST_F(ChunkWriterTest, WriteBatchOrderCheckSurvivesPageSeal) {
    common::set_allow_non_decreasing_timestamps(false);
    PagePointCapGuard page_guard(3);
    ChunkWriter writer;
    ASSERT_EQ(writer.init("int64_measurement", TSDataType::INT64,
                          TSEncoding::PLAIN, CompressionType::UNCOMPRESSED),
              E_OK);
    int64_t values[6] = {0, 1, 2, 3, 4, 5};
    int64_t timestamps[6] = {10, 11, 12, 13, 14, 15};
    ASSERT_EQ(writer.write_batch(timestamps, values, 6), E_OK);
    ASSERT_GE(writer.num_of_pages(), 2);

    int64_t older_ts[1] = {12};
    int64_t older_val[1] = {9};
    EXPECT_EQ(writer.write_batch(older_ts, older_val, 1), E_OUT_OF_ORDER);

    int64_t next_ts[1] = {16};
    int64_t next_val[1] = {16};
    EXPECT_EQ(writer.write_batch(next_ts, next_val, 1), E_OK);
    writer.destroy();
}