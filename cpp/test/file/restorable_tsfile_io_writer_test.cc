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

/**
 * Unit tests for RestorableTsFileIOWriter.
 * Covers: empty/invalid/complete file open, truncate recovery, continued write
 * with TsFileWriter/TsFileTreeWriter/TsFileTableWriter, and read-back verify.
 */

#include "file/restorable_tsfile_io_writer.h"

#include <gtest/gtest.h>

#include <fstream>
#include <random>

#include "common/record.h"
#include "common/schema.h"
#include "common/tablet.h"
#include "common/tsfile_common.h"
#include "file/tsfile_io_writer.h"
#include "file/write_file.h"
#include "reader/tsfile_reader.h"
#include "reader/tsfile_tree_reader.h"
#include "writer/time_chunk_writer.h"
#include "writer/tsfile_table_writer.h"
#include "writer/tsfile_tree_writer.h"
#include "writer/tsfile_writer.h"
#include "writer/value_chunk_writer.h"

namespace storage {
class ResultSet;
}

using namespace storage;
using namespace common;

// -----------------------------------------------------------------------------
// Helpers used by multiple tests (file flags, file size, corrupt tail)
// -----------------------------------------------------------------------------

static int GetWriteCreateFlags() {
    int flags = O_WRONLY | O_CREAT | O_TRUNC;
#ifdef _WIN32
    flags |= O_BINARY;
#endif
    return flags;
}

static int64_t GetFileSize(const std::string& path) {
    std::ifstream f(path, std::ios::binary | std::ios::ate);
    return static_cast<int64_t>(f.tellg());
}

/** Overwrite the last num_bytes of the file with zeros to simulate corruption.
 */
static void CorruptFileTail(const std::string& path, int num_bytes) {
    const int64_t full_size = GetFileSize(path);
    std::ofstream out(path, std::ios::binary | std::ios::in);
    out.seekp(full_size - static_cast<std::streamoff>(num_bytes));
    for (int i = 0; i < num_bytes; ++i) {
        out.put(0);
    }
    out.close();
}

/** Query tree reader and return row count; destroys query result. */
static int CountTreeReaderRows(
    TsFileTreeReader& reader, const std::vector<std::string>& measurement_ids) {
    auto device_ids = reader.get_all_device_ids();
    ResultSet* result = nullptr;
    int ret =
        reader.query(device_ids, measurement_ids, INT64_MIN, INT64_MAX, result);
    if (ret != E_OK || result == nullptr) {
        return -1;
    }
    int count = 0;
    for (auto it = result->iterator(); it.hasNext(); it.next()) {
        ++count;
    }
    reader.destroy_query_data_set(result);
    return count;
}

// -----------------------------------------------------------------------------
// Test fixture
// -----------------------------------------------------------------------------

class RestorableTsFileIOWriterTest : public ::testing::Test {
   protected:
    void SetUp() override {
        libtsfile_init();
        file_name_ = std::string("restorable_tsfile_io_writer_test_") +
                     generate_random_string(10) + std::string(".tsfile");
        remove(file_name_.c_str());
    }

    void TearDown() override {
        remove(file_name_.c_str());
        libtsfile_destroy();
    }

    int64_t GetCurrentFileSize() const { return GetFileSize(file_name_); }
    void CorruptCurrentFileTail(int num_bytes) {
        CorruptFileTail(file_name_, num_bytes);
    }

    // Flush one page without a footer so recovery has to decode its statistics.
    void WriteUnfinishedInt64Chunk(bool aligned,
                                   TSEncoding header_encoding = PLAIN) {
        TsFileWriter writer;
        ASSERT_EQ(writer.open(file_name_, GetWriteCreateFlags(), 0666), E_OK);
        std::vector<MeasurementSchema*> schemas{
            new MeasurementSchema("s1", INT64, PLAIN, UNCOMPRESSED)};
        TsRecord row(1, "d1");
        ASSERT_EQ(row.add_point("s1", int64_t{11}), E_OK);
        if (aligned) {
            ASSERT_EQ(writer.register_aligned_timeseries("d1", schemas), E_OK);
            ASSERT_EQ(writer.write_record_aligned(row), E_OK);
        } else {
            ASSERT_EQ(writer.register_timeseries("d1", schemas), E_OK);
            ASSERT_EQ(writer.write_record(row), E_OK);
        }
        // Override only the header to test invalid codec pairs on read.
        schemas.front()->encoding_ = header_encoding;
        ASSERT_EQ(writer.flush(), E_OK);
    }

    std::string file_name_;

    static std::string generate_random_string(int length) {
        std::random_device rd;
        std::mt19937 gen(rd());
        std::uniform_int_distribution<> dis(0, 61);
        const std::string chars =
            "0123456789"
            "abcdefghijklmnopqrstuvwxyz"
            "ABCDEFGHIJKLMNOPQRSTUVWXYZ";
        std::string s;
        s.reserve(static_cast<size_t>(length));
        for (int i = 0; i < length; ++i) {
            s += chars[static_cast<size_t>(dis(gen))];
        }
        return s;
    }
};

// -----------------------------------------------------------------------------
// Open behavior: empty file, bad magic, complete file, truncated file,
// header-only
// -----------------------------------------------------------------------------

TEST_F(RestorableTsFileIOWriterTest, ScanRetainsLongMeasurementName) {
    const std::string name((1 << 20) + 1, 'n');
    // Leave the flushed chunk on disk without writing a footer.
    {
        TsFileWriter writer;
        ASSERT_EQ(writer.open(file_name_, GetWriteCreateFlags(), 0666), E_OK);
        ASSERT_EQ(
            writer.register_timeseries("d1", MeasurementSchema(name, INT64)),
            E_OK);
        TsRecord row(1, "d1");
        ASSERT_EQ(row.add_point(name, int64_t(11)), E_OK);
        ASSERT_EQ(writer.write_record(row), E_OK);
        ASSERT_EQ(writer.flush(), E_OK);
    }
    const auto data_end = GetCurrentFileSize();

    RestorableTsFileIOWriter recovery;
    ASSERT_EQ(recovery.open(file_name_, false), E_OK);
    EXPECT_EQ(recovery.get_truncated_size(), data_end);
    const auto& groups = recovery.get_recovered_chunk_group_metas();
    ASSERT_EQ(groups.size(), 1u);
    auto& chunks = groups.front()->chunk_meta_list_;
    ASSERT_EQ(chunks.size(), 1u);
    EXPECT_EQ(chunks.front()->measurement_name_.to_std_string(), name);
}

TEST_F(RestorableTsFileIOWriterTest, FailedDecoderInitDoesNotTruncateFile) {
    ASSERT_NO_FATAL_FAILURE(WriteUnfinishedInt64Chunk(false));
    const auto data_end = GetCurrentFileSize();
    const auto saved = g_config_value_.time_encoding_type_;
    g_config_value_.time_encoding_type_ = ALP;
    RestorableTsFileIOWriter failed;
    const int ret = failed.open(file_name_, true);
    g_config_value_.time_encoding_type_ = saved;
    EXPECT_EQ(ret, E_INVALID_ARG);
    EXPECT_EQ(GetCurrentFileSize(), data_end);

    RestorableTsFileIOWriter retry;
    ASSERT_EQ(retry.open(file_name_, true), E_OK);
    EXPECT_EQ(retry.get_recovered_chunk_group_metas().size(), 1u);
    EXPECT_EQ(retry.get_truncated_size(), data_end);
}

TEST_F(RestorableTsFileIOWriterTest, AlignedCodecAllocationFailureAllowsRetry) {
    ASSERT_NO_FATAL_FAILURE(WriteUnfinishedInt64Chunk(true));
    const auto data_end = GetCurrentFileSize();
    for (auto mod : {MOD_COMPRESSOR_OBJ, MOD_DECODER_OBJ}) {
        SCOPED_TRACE(mod);
        RestorableTsFileIOWriter failed;
        TEST_fail_next_mem_alloc(mod);
        EXPECT_EQ(failed.open(file_name_, true), E_OOM);
        EXPECT_EQ(GetCurrentFileSize(), data_end);
    }
    RestorableTsFileIOWriter retry;
    ASSERT_EQ(retry.open(file_name_, true), E_OK);
    EXPECT_EQ(retry.get_recovered_chunk_group_metas().size(), 1u);
    EXPECT_EQ(retry.get_truncated_size(), data_end);
}

TEST_F(RestorableTsFileIOWriterTest, InvalidValueEncodingDoesNotTruncateFile) {
    ASSERT_NO_FATAL_FAILURE(WriteUnfinishedInt64Chunk(false, DICTIONARY));
    const auto data_end = GetCurrentFileSize();
    RestorableTsFileIOWriter failed;
    EXPECT_EQ(failed.open(file_name_, true), E_INVALID_ARG);
    EXPECT_EQ(GetCurrentFileSize(), data_end);
}

TEST_F(RestorableTsFileIOWriterTest, OpenEmptyFile) {
    RestorableTsFileIOWriter writer;
    ASSERT_EQ(writer.open(file_name_, true), E_OK);
    EXPECT_TRUE(writer.can_write());
    EXPECT_TRUE(writer.has_crashed());
    EXPECT_EQ(writer.get_truncated_size(), 0);
    EXPECT_NE(writer.get_tsfile_io_writer(), nullptr);
    writer.close();
}

TEST_F(RestorableTsFileIOWriterTest, OpenBadMagicFile) {
    std::ofstream f(file_name_);
    f.write("BadFile", 7);
    f.close();

    RestorableTsFileIOWriter writer;
    EXPECT_NE(writer.open(file_name_, true), E_OK);
    EXPECT_EQ(writer.get_truncated_size(), TSFILE_CHECK_INCOMPATIBLE);
    writer.close();
}

TEST_F(RestorableTsFileIOWriterTest, OpenCompleteFile) {
    TsFileWriter tw;
    ASSERT_EQ(tw.open(file_name_, GetWriteCreateFlags(), 0666), E_OK);
    tw.register_timeseries(
        "d1",
        MeasurementSchema("s1", FLOAT, GORILLA, CompressionType::UNCOMPRESSED));
    TsRecord record(1, "d1");
    record.add_point("s1", 1.0f);
    tw.write_record(record);
    record.timestamp_ = 2;
    tw.write_record(record);
    tw.flush();
    tw.close();

    RestorableTsFileIOWriter writer;
    ASSERT_EQ(writer.open(file_name_, true), E_OK);
    EXPECT_FALSE(writer.can_write());
    EXPECT_FALSE(writer.has_crashed());
    EXPECT_EQ(writer.get_truncated_size(), TSFILE_CHECK_COMPLETE);
    EXPECT_EQ(writer.get_tsfile_io_writer(), nullptr);
    writer.close();
}

TEST_F(RestorableTsFileIOWriterTest, OpenTruncatedFile) {
    TsFileWriter tw;
    ASSERT_EQ(tw.open(file_name_, GetWriteCreateFlags(), 0666), E_OK);
    tw.register_timeseries(
        "d1",
        MeasurementSchema("s1", FLOAT, RLE, CompressionType::UNCOMPRESSED));
    TsRecord record(1, "d1");
    record.add_point("s1", 1.0f);
    tw.write_record(record);
    tw.flush();
    tw.close();

    const int64_t full_size = GetCurrentFileSize();
    CorruptCurrentFileTail(5);

    RestorableTsFileIOWriter writer;
    ASSERT_EQ(writer.open(file_name_, true), E_OK);
    EXPECT_TRUE(writer.can_write());
    EXPECT_TRUE(writer.has_crashed());
    EXPECT_GE(writer.get_truncated_size(),
              static_cast<int64_t>(MAGIC_STRING_TSFILE_LEN + 1));
    EXPECT_LE(writer.get_truncated_size(), full_size);
    EXPECT_NE(writer.get_tsfile_io_writer(), nullptr);
    writer.close();
}

TEST_F(RestorableTsFileIOWriterTest, OpenFileWithOnlyHeader) {
    int flags = O_RDWR | O_CREAT | O_TRUNC;
#ifdef _WIN32
    flags |= O_BINARY;
#endif
    WriteFile wf;
    ASSERT_EQ(wf.create(file_name_, flags, 0666), E_OK);
    wf.write(MAGIC_STRING_TSFILE, MAGIC_STRING_TSFILE_LEN);
    wf.write(&VERSION_NUM_BYTE, 1);
    wf.close();

    RestorableTsFileIOWriter writer;
    ASSERT_EQ(writer.open(file_name_, true), E_OK);
    EXPECT_TRUE(writer.can_write());
    EXPECT_TRUE(writer.has_crashed());
    EXPECT_EQ(writer.get_truncated_size(), MAGIC_STRING_TSFILE_LEN + 1);
    writer.close();
}

// -----------------------------------------------------------------------------
// Recovery + continued write: TsFileWriter::init(rw) rebuilds schemas_ from
// recovered chunk group metas using actual device_id from file (not
// table_name), so both tree and table model get correct lookups.
// -----------------------------------------------------------------------------

TEST_F(RestorableTsFileIOWriterTest, TruncateRecoversAndProvidesWriter) {
    TsFileWriter tw;
    ASSERT_EQ(tw.open(file_name_, GetWriteCreateFlags(), 0666), E_OK);
    tw.register_timeseries(
        "d1",
        MeasurementSchema("s1", FLOAT, GORILLA, CompressionType::UNCOMPRESSED));
    TsRecord record(1, "d1");
    record.add_point("s1", 1.0f);
    tw.write_record(record);
    record.timestamp_ = 2;
    tw.write_record(record);
    tw.flush();
    tw.close();

    CorruptCurrentFileTail(3);

    RestorableTsFileIOWriter rw;
    ASSERT_EQ(rw.open(file_name_, true), E_OK);
    ASSERT_TRUE(rw.can_write());
    ASSERT_NE(rw.get_tsfile_io_writer(), nullptr);
    ASSERT_NE(rw.get_write_file(), nullptr);
    EXPECT_EQ(rw.get_file_path(), file_name_);

    TsFileWriter tw2;
    ASSERT_EQ(tw2.init(&rw), E_OK);
    TsRecord record2(3, "d1");
    record2.add_point("s1", 3.0f);
    ASSERT_EQ(tw2.write_record(record2), E_OK);
    tw2.close();
    rw.close();
}

// Multi-segment device path: recovery must use actual device_id from file so
// that subsequent write to the same path finds the schema (no table_name key).
TEST_F(RestorableTsFileIOWriterTest,
       TreeModelMultiSegmentDeviceRecoverAndWrite) {
    TsFileWriter tw;
    ASSERT_EQ(tw.open(file_name_, GetWriteCreateFlags(), 0666), E_OK);
    tw.register_timeseries(
        "root.d1",
        MeasurementSchema("s1", FLOAT, GORILLA, CompressionType::UNCOMPRESSED));
    TsRecord record(1, "root.d1");
    record.add_point("s1", 1.0f);
    ASSERT_EQ(tw.write_record(record), E_OK);
    tw.flush();
    tw.close();

    CorruptCurrentFileTail(3);

    RestorableTsFileIOWriter rw;
    ASSERT_EQ(rw.open(file_name_, true), E_OK);
    ASSERT_TRUE(rw.can_write());

    TsFileWriter tw2;
    ASSERT_EQ(tw2.init(&rw), E_OK);
    TsRecord record2(2, "root.d1");
    record2.add_point("s1", 2.0f);
    ASSERT_EQ(tw2.write_record(record2), E_OK);
    tw2.flush();
    tw2.close();
    rw.close();

    TsFileTreeReader reader;
    reader.open(file_name_);
    ASSERT_EQ(reader.get_all_device_ids().size(), 1u);
    ASSERT_EQ(CountTreeReaderRows(reader, {"s1"}), 2);
    reader.close();
}

// -----------------------------------------------------------------------------
// Recovery + continued write with TsFileTreeWriter, then read-back verify
// -----------------------------------------------------------------------------

TEST_F(RestorableTsFileIOWriterTest, MultiDeviceRecoverAndWriteWithTreeWriter) {
    TsFileWriter tw;
    ASSERT_EQ(tw.open(file_name_, GetWriteCreateFlags(), 0666), E_OK);
    tw.register_timeseries("d1", MeasurementSchema("s1", FLOAT));
    tw.register_timeseries("d1", MeasurementSchema("s2", INT32));
    tw.register_timeseries("d2", MeasurementSchema("s1", FLOAT));
    tw.register_timeseries("d2", MeasurementSchema("s2", DOUBLE));

    TsRecord r1(1, "d1");
    r1.add_point("s1", 1.0f);
    r1.add_point("s2", 10);
    ASSERT_EQ(tw.write_record(r1), E_OK);
    TsRecord r2(2, "d2");
    r2.add_point("s1", 2.0f);
    r2.add_point("s2", 20.0);
    ASSERT_EQ(tw.write_record(r2), E_OK);
    tw.flush();
    tw.close();

    CorruptCurrentFileTail(3);

    RestorableTsFileIOWriter rw;
    ASSERT_EQ(rw.open(file_name_, true), E_OK);
    ASSERT_TRUE(rw.can_write());

    TsFileTreeWriter tree_writer(&rw);
    TsRecord r3(3, "d1");
    r3.add_point("s1", 3.0f);
    r3.add_point("s2", 30);
    ASSERT_EQ(tree_writer.write(r3), E_OK);
    TsRecord r4(4, "d2");
    r4.add_point("s1", 4.0f);
    r4.add_point("s2", 40.0);
    ASSERT_EQ(tree_writer.write(r4), E_OK);
    tree_writer.flush();
    tree_writer.close();

    TsFileTreeReader reader;
    reader.open(file_name_);
    ASSERT_EQ(reader.get_all_device_ids().size(), 2u);
    ASSERT_EQ(CountTreeReaderRows(reader, {"s1", "s2"}), 4);
    reader.close();
}

TEST_F(RestorableTsFileIOWriterTest,
       MultiDeviceRecoverAndWriteWithTreeWriterMultipleTimes) {
    TsFileWriter tw;
    ASSERT_EQ(tw.open(file_name_, GetWriteCreateFlags(), 0666), E_OK);
    tw.register_timeseries("d1", MeasurementSchema("s1", FLOAT));
    tw.register_timeseries("d1", MeasurementSchema("s2", INT32));
    tw.register_timeseries("d2", MeasurementSchema("s1", FLOAT));
    tw.register_timeseries("d2", MeasurementSchema("s2", DOUBLE));

    TsRecord r1(1, "d1");
    r1.add_point("s1", 1.0f);
    r1.add_point("s2", 10);
    ASSERT_EQ(tw.write_record(r1), E_OK);
    TsRecord r2(2, "d2");
    r2.add_point("s1", 2.0f);
    r2.add_point("s2", 20.0);
    ASSERT_EQ(tw.write_record(r2), E_OK);
    tw.flush();
    tw.close();

    for (int i = 0; i < 3; ++i) {
        CorruptCurrentFileTail(3 + i);

        RestorableTsFileIOWriter rw;
        ASSERT_EQ(rw.open(file_name_, true), E_OK);
        ASSERT_TRUE(rw.can_write());
        ASSERT_TRUE(rw.has_crashed());
        ASSERT_GE(rw.get_truncated_size(),
                  static_cast<int64_t>(MAGIC_STRING_TSFILE_LEN + 1));

        TsFileTreeWriter tree_writer(&rw);
        TsRecord r3(3 + 2 * i, "d1");
        r3.add_point("s1", static_cast<float>(3 + 2 * i));
        r3.add_point("s2", 30 + 20 * i);
        ASSERT_EQ(tree_writer.write(r3), E_OK);
        TsRecord r4(4 + 2 * i, "d2");
        r4.add_point("s1", static_cast<float>(4 + 2 * i));
        r4.add_point("s2", 40.0 + 20.0 * i);
        ASSERT_EQ(tree_writer.write(r4), E_OK);
        ASSERT_EQ(tree_writer.flush(), E_OK);
        ASSERT_EQ(tree_writer.close(), E_OK);
    }

    TsFileTreeReader reader;
    ASSERT_EQ(reader.open(file_name_), E_OK);
    ASSERT_EQ(reader.get_all_device_ids().size(), 2u);
    // The initial pair and all three recovered pairs must remain in order.
    ResultSet* rows = nullptr;
    ASSERT_EQ(E_OK, reader.query(reader.get_all_device_ids(), {"s1", "s2"},
                                 INT64_MIN, INT64_MAX, rows));
    auto it = rows->iterator();
    for (int64_t timestamp = 1; timestamp <= 8; ++timestamp) {
        ASSERT_TRUE(it.hasNext());
        EXPECT_EQ(timestamp, it.next()->get_timestamp());
    }
    EXPECT_FALSE(it.hasNext());
    reader.destroy_query_data_set(rows);
    reader.close();
}

TEST_F(RestorableTsFileIOWriterTest,
       TreeWriterRepeatedWriteAfterRecoveryShouldRejectDuplicateTimestamps) {
    TsFileWriter tw;
    ASSERT_EQ(tw.open(file_name_, GetWriteCreateFlags(), 0666), E_OK);
    tw.register_timeseries(
        "root.d1",
        MeasurementSchema("s1", FLOAT, GORILLA, CompressionType::UNCOMPRESSED));
    TsRecord record(1, "root.d1");
    record.add_point("s1", 1.0f);
    ASSERT_EQ(tw.write_record(record), E_OK);
    record.timestamp_ = 2;
    ASSERT_EQ(tw.write_record(record), E_OK);
    tw.flush();
    tw.close();

    for (int round = 0; round < 2; ++round) {
        CorruptCurrentFileTail(3);

        RestorableTsFileIOWriter rw;
        ASSERT_EQ(rw.open(file_name_, true), E_OK);
        ASSERT_TRUE(rw.can_write());

        TsFileTreeWriter tree_writer(&rw);
        TsRecord record2(3, "root.d1");
        record2.add_point("s1", 3.0f);
        if (round == 0) {
            ASSERT_EQ(tree_writer.write(record2), E_OK);
            ASSERT_EQ(tree_writer.flush(), E_OK);
        } else {
            ASSERT_EQ(tree_writer.write(record2), E_OUT_OF_ORDER);
        }
        ASSERT_EQ(tree_writer.close(), E_OK);
    }
}

TEST_F(RestorableTsFileIOWriterTest,
       NonAlignedTabletChecksEachRecoveredSeriesAtItsFirstValue) {
    TsFileWriter tw;
    ASSERT_EQ(tw.open(file_name_, GetWriteCreateFlags(), 0666), E_OK);
    ASSERT_EQ(
        tw.register_timeseries(
            "root.d1", MeasurementSchema("s1", INT64, PLAIN, UNCOMPRESSED)),
        E_OK);
    ASSERT_EQ(
        tw.register_timeseries(
            "root.d1", MeasurementSchema("s2", INT64, PLAIN, UNCOMPRESSED)),
        E_OK);
    // Both device IDs have the same table-name prefix.
    std::vector<MeasurementSchema*> aligned_schemas{
        new MeasurementSchema("s1", INT64, PLAIN, UNCOMPRESSED)};
    ASSERT_EQ(tw.register_aligned_timeseries("root.d2", aligned_schemas), E_OK);
    TsRecord aligned(30, "root.d2");
    aligned.add_point("s1", int64_t(30));
    ASSERT_EQ(tw.write_tree(aligned), E_OK);
    TsRecord earlier(5, "root.d1");
    earlier.add_point("s2", static_cast<int64_t>(5));
    ASSERT_EQ(tw.write_record(earlier), E_OK);
    TsRecord record(15, "root.d1");
    record.add_point("s1", static_cast<int64_t>(15));
    ASSERT_EQ(tw.write_record(record), E_OK);
    ASSERT_EQ(tw.flush(), E_OK);
    ASSERT_EQ(tw.close(), E_OK);

    CorruptCurrentFileTail(3);

    RestorableTsFileIOWriter rw;
    ASSERT_EQ(rw.open(file_name_, true), E_OK);
    ASSERT_TRUE(rw.can_write());

    TsFileWriter tw2;
    ASSERT_EQ(tw2.init(&rw), E_OK);

    std::vector<MeasurementSchema> schema_vec;
    schema_vec.emplace_back("s1", INT64, PLAIN, UNCOMPRESSED);
    schema_vec.emplace_back("s2", INT64, PLAIN, UNCOMPRESSED);
    Tablet tablet("root.d1",
                  std::make_shared<std::vector<MeasurementSchema>>(schema_vec),
                  2);
    ASSERT_EQ(tablet.add_timestamp(0, 7), E_OK);
    ASSERT_EQ(tablet.add_timestamp(1, 10), E_OK);
    const int64_t values[2] = {0, 10};  // row 0 is null for s1
    const uint8_t nulls[1] = {0x01};
    ASSERT_EQ(tablet.set_column_values(0u, values, nulls, 2), E_OK);

    ASSERT_EQ(tablet.add_value(0, 1u, static_cast<int64_t>(7)), E_OK);
    // s2 can take 7, but s1 cannot take 10 after 15.
    EXPECT_EQ(tw2.write_tablet(tablet), E_OUT_OF_ORDER);
    record.timestamp_ = 12;
    EXPECT_EQ(tw2.write_record(record), E_OUT_OF_ORDER);

    ASSERT_EQ(tablet.add_timestamp(1, 16), E_OK);
    ASSERT_EQ(tw2.write_tree(tablet), E_OK);
    ASSERT_EQ(tw2.flush(), E_OK);
    TsRecord next(8, "root.d1");
    next.add_point("s2", static_cast<int64_t>(8));
    ASSERT_EQ(tw2.write_tree(next), E_OK);
    EXPECT_EQ(tw2.write_tree(aligned), E_OUT_OF_ORDER);
    aligned.timestamp_ = 31;
    ASSERT_EQ(tw2.write_tree(aligned), E_OK);
    ASSERT_EQ(tw2.close(), E_OK);

    TsFileTreeReader reader;
    ASSERT_EQ(reader.open(file_name_), E_OK);
    ASSERT_EQ(CountTreeReaderRows(reader, {"s1", "s2"}), 7);
    reader.close();
}

// -----------------------------------------------------------------------------
// Tree model + Recovery + continued write with aligned timeseries, then
// read-back verify
// -----------------------------------------------------------------------------

TEST_F(RestorableTsFileIOWriterTest, AlignedRecoveryUsesTimeChunkEncoding) {
    struct Restore {
        TSEncoding saved = g_config_value_.time_encoding_type_;
        ~Restore() { g_config_value_.time_encoding_type_ = saved; }
    } restore;
    for (auto encoding : {PLAIN, TS_2DIFF}) {
        SCOPED_TRACE(get_encoding_name(encoding));
        std::remove(file_name_.c_str());
        constexpr int64_t base = 1700000000000LL;
        ASSERT_EQ(E_OK, set_global_time_encoding(encoding));
        {
            TsFileWriter writer;
            ASSERT_EQ(E_OK,
                      writer.open(file_name_, GetWriteCreateFlags(), 0666));
            std::vector<MeasurementSchema*> schemas{
                new MeasurementSchema("s1", INT64, DBP, UNCOMPRESSED)};
            ASSERT_EQ(E_OK, writer.register_aligned_timeseries("d1", schemas));
            for (int i = 0; i < 100; ++i) {
                TsRecord row(base + 17 * i, "d1");
                ASSERT_EQ(E_OK, row.add_point("s1", static_cast<int64_t>(i)));
                ASSERT_EQ(E_OK, writer.write_record_aligned(row));
            }
            ASSERT_EQ(E_OK, writer.flush());
        }
        ASSERT_EQ(E_OK, set_global_time_encoding(encoding == PLAIN ? TS_2DIFF
                                                                   : PLAIN));
        {
            RestorableTsFileIOWriter recovery;
            ASSERT_EQ(E_OK, recovery.open(file_name_, true));
            const auto& groups = recovery.get_recovered_chunk_group_metas();
            ASSERT_EQ(1U, groups.size());
            auto& chunks = groups.front()->chunk_meta_list_;
            ASSERT_EQ(2U, chunks.size());
            for (auto it = chunks.begin(); it != chunks.end(); it++) {
                auto* stats = it.get()->statistic_;
                ASSERT_NE(nullptr, stats);
                EXPECT_EQ(100, stats->count_);
                EXPECT_EQ(base, stats->start_time_);
                EXPECT_EQ(base + 17 * 99, stats->end_time_);
            }
            TsFileTreeWriter writer(&recovery);
            TsRecord late(base + 1, "d1");
            ASSERT_EQ(E_OK, late.add_point("s1", int64_t{0}));
            EXPECT_EQ(E_OUT_OF_ORDER, writer.write(late));
            TsRecord next(base + 17 * 100, "d1");
            ASSERT_EQ(E_OK, next.add_point("s1", int64_t{100}));
            ASSERT_EQ(E_OK, writer.write(next));
            ASSERT_EQ(E_OK, writer.close());
        }
        TsFileTreeReader reader;
        ASSERT_EQ(E_OK, reader.open(file_name_));
        EXPECT_EQ(101, CountTreeReaderRows(reader, {"s1"}));
        reader.close();
    }
}

TEST_F(RestorableTsFileIOWriterTest, AlignedTimeseriesRecoverAndWrite) {
    TsFileWriter tw;
    ASSERT_EQ(tw.open(file_name_, GetWriteCreateFlags(), 0666), E_OK);
    std::vector<MeasurementSchema*> aligned_schemas;
    aligned_schemas.push_back(new MeasurementSchema("s1", FLOAT));
    aligned_schemas.push_back(new MeasurementSchema("s2", FLOAT));
    tw.register_aligned_timeseries("d1", aligned_schemas);

    TsRecord r1(1, "d1");
    r1.add_point("s1", 1.0f);
    r1.add_point("s2", 2.0f);
    ASSERT_EQ(tw.write_record_aligned(r1), E_OK);
    TsRecord r2(2, "d1");
    r2.add_point("s1", 3.0f);
    r2.add_point("s2", 4.0f);
    ASSERT_EQ(tw.write_record_aligned(r2), E_OK);
    tw.flush();
    tw.close();

    CorruptCurrentFileTail(3);

    RestorableTsFileIOWriter rw;
    ASSERT_EQ(rw.open(file_name_, true), E_OK);
    ASSERT_TRUE(rw.can_write());

    TsFileTreeWriter tw2(&rw);
    TsRecord r3(3, "d1");
    r3.add_point("s1", 5.0f);
    r3.add_point("s2", 6.0f);
    ASSERT_EQ(tw2.write(r3), E_OK);
    tw2.flush();
    tw2.close();

    TsFileTreeReader reader;
    reader.open(file_name_);
    ASSERT_EQ(reader.get_all_device_ids().size(), 1u);
    ASSERT_EQ(CountTreeReaderRows(reader, {"s1", "s2"}), 3);
    reader.close();
}

TEST_F(RestorableTsFileIOWriterTest,
       RecoveredAlignedDeviceRejectsMeasurementRegistration) {
    std::string device = "d1";
    {
        TsFileWriter writer;
        ASSERT_EQ(writer.open(file_name_, GetWriteCreateFlags(), 0666), E_OK);
        std::vector<MeasurementSchema*> schemas{
            new MeasurementSchema("s0", INT64, PLAIN, UNCOMPRESSED),
            new MeasurementSchema("s1", INT64, PLAIN, UNCOMPRESSED)};
        ASSERT_EQ(writer.register_aligned_timeseries(device, schemas), E_OK);
        TsRecord record(0, device);
        record.add_point("s0", int64_t(100));
        // s1 is registered but entirely NULL before recovery.
        ASSERT_EQ(writer.write_record_aligned(record), E_OK);
        ASSERT_EQ(writer.flush(), E_OK);
        ASSERT_EQ(writer.close(), E_OK);
    }
    CorruptCurrentFileTail(3);

    RestorableTsFileIOWriter recovery;
    ASSERT_EQ(recovery.open(file_name_, true), E_OK);
    ASSERT_TRUE(recovery.can_write());
    {
        TsFileTreeWriter writer(&recovery);
        for (const std::string& name : {"extra", "s0"}) {
            auto* schema =
                new MeasurementSchema(name, INT64, PLAIN, UNCOMPRESSED);
            int ret = writer.register_timeseries(
                device, std::vector<MeasurementSchema*>{schema});
            EXPECT_EQ(ret, E_INVALID_ARG);
            if (ret != E_OK) {
                delete schema;
            }
        }
        MeasurementSchema schema("nonaligned_extra", INT64, PLAIN,
                                 UNCOMPRESSED);
        EXPECT_EQ(writer.register_timeseries(device, &schema), E_INVALID_ARG);
        TsRecord record(1, device);
        record.add_point("s0", int64_t(101));
        record.add_point("s1", int64_t(201));
        ASSERT_EQ(writer.write(record), E_OK);

        // The restriction belongs to the recovered device, not the whole file.
        std::string other_device = "d2";
        std::vector<MeasurementSchema*> schemas{
            new MeasurementSchema("s0", INT64, PLAIN, UNCOMPRESSED)};
        ASSERT_EQ(writer.register_timeseries(other_device, schemas), E_OK);
        TsRecord other(2, other_device);
        other.add_point("s0", int64_t(302));
        ASSERT_EQ(writer.write(other), E_OK);
        ASSERT_EQ(writer.flush(), E_OK);
        ASSERT_EQ(writer.close(), E_OK);
    }

    TsFileTreeReader reader;
    ASSERT_EQ(reader.open(file_name_), E_OK);
    ResultSet* result = nullptr;
    ASSERT_EQ(reader.query({device}, {"s0", "s1"}, 0, 10, result), E_OK);
    auto it = result->iterator();
    int row = 0;
    while (it.hasNext()) {
        RowRecord* record = it.next();
        EXPECT_EQ(record->get_timestamp(), row);
        EXPECT_EQ(record->get_field(1)->type_, INT64);
        EXPECT_EQ(record->get_field(1)->value_.lval_, 100 + row);
        if (row == 0) {
            EXPECT_EQ(record->get_field(2)->type_, NULL_TYPE);
        } else {
            EXPECT_EQ(record->get_field(2)->type_, INT64);
            EXPECT_EQ(record->get_field(2)->value_.lval_, 201);
        }
        row++;
    }
    EXPECT_EQ(row, 2);
    reader.destroy_query_data_set(result);
    ASSERT_EQ(reader.close(), E_OK);
}

// -----------------------------------------------------------------------------
// Recovery + continued write with TsFileTableWriter (table model), then
// read-back
// -----------------------------------------------------------------------------

TEST_F(RestorableTsFileIOWriterTest, TableWriterRecoverAndWrite) {
    std::vector<MeasurementSchema*> measurement_schemas;
    measurement_schemas.push_back(new MeasurementSchema("device", STRING));
    measurement_schemas.push_back(new MeasurementSchema("value", DOUBLE));
    std::vector<ColumnCategory> column_categories = {ColumnCategory::TAG,
                                                     ColumnCategory::FIELD};
    TableSchema table_schema("test_table", measurement_schemas,
                             column_categories);

    WriteFile write_file;
    write_file.create(file_name_, GetWriteCreateFlags(), 0666);
    TsFileTableWriter table_writer(&write_file, &table_schema);
    const std::string table_name = "test_table";

    {
        Tablet tablet(table_schema.get_measurement_names(),
                      table_schema.get_data_types(), 10);
        tablet.set_table_name(table_name);
        for (int i = 0; i < 10; i++) {
            tablet.add_timestamp(i, static_cast<int64_t>(i));
            tablet.add_value(i, "device", "device0");
            tablet.add_value(i, "value", i * 1.1);
        }
        ASSERT_EQ(table_writer.write_table(tablet), E_OK);
        ASSERT_EQ(table_writer.flush(), E_OK);
    }
    {
        Tablet tablet(table_schema.get_measurement_names(),
                      table_schema.get_data_types(), 10);
        tablet.set_table_name(table_name);
        for (int i = 0; i < 10; i++) {
            tablet.add_timestamp(i, static_cast<int64_t>(i + 10));
            tablet.add_value(i, "device", "device1");
            tablet.add_value(i, "value", i * 1.1);
        }
        ASSERT_EQ(table_writer.write_table(tablet), E_OK);
        ASSERT_EQ(table_writer.flush(), E_OK);
    }

    table_writer.close();
    write_file.close();

    CorruptCurrentFileTail(3);

    RestorableTsFileIOWriter rw;
    ASSERT_EQ(rw.open(file_name_, true), E_OK);
    ASSERT_TRUE(rw.can_write());

    TsFileTableWriter table_writer2(&rw);
    std::vector<std::string> value_col = {"__level1", "value"};
    std::vector<TSDataType> value_types = {STRING, DOUBLE};
    {
        Tablet tablet2(value_col, value_types, 10);
        tablet2.set_table_name(table_name);
        for (int i = 0; i < 10; i++) {
            tablet2.add_timestamp(i, static_cast<int64_t>(i + 20));
            tablet2.add_value(i, "__level1", "device0");
            tablet2.add_value(i, "value", (i + 10) * 1.1);
        }
        ASSERT_EQ(table_writer2.write_table(tablet2), E_OK);
        table_writer2.flush();
    }
    {
        Tablet tablet2(value_col, value_types, 10);
        tablet2.set_table_name(table_name);
        for (int i = 0; i < 10; i++) {
            tablet2.add_timestamp(i, static_cast<int64_t>(i + 30));
            tablet2.add_value(i, "__level1", "device1");
            tablet2.add_value(i, "value", (i + 10) * 1.1);
        }
        ASSERT_EQ(table_writer2.write_table(tablet2), E_OK);
        table_writer2.flush();
    }

    table_writer2.close();

    TsFileReader table_reader;
    ASSERT_EQ(table_reader.open(file_name_), E_OK);
    ResultSet* tmp_result_set = nullptr;
    table_reader.query("test_table", {"__level1", "value"}, 0, 10000,
                       tmp_result_set, nullptr);
    auto* table_result_set = static_cast<TableResultSet*>(tmp_result_set);
    bool has_next = false;
    int64_t row_num = 0;
    while (IS_SUCC(table_result_set->next(has_next)) && has_next) {
        (void)table_result_set->get_row_record();
        row_num++;
    }
    ASSERT_EQ(row_num, 40);
    table_reader.destroy_query_data_set(tmp_result_set);
    table_reader.close();
}

static void WriteAlignedGroup(TsFileIOWriter& writer,
                              const std::vector<std::string*>& segments,
                              int64_t timestamp) {
    auto device = std::make_shared<StringArrayDeviceID>(segments);
    ASSERT_EQ(E_OK, writer.start_flush_chunk_group(device, true));

    TimeChunkWriter times;
    std::string time_name;
    const auto time_compression = g_config_value_.time_compress_type_;
    ASSERT_EQ(E_OK, times.init(time_name, TS_2DIFF, time_compression));
    ASSERT_EQ(E_OK, times.write(timestamp));
    ASSERT_EQ(E_OK, times.end_encode_chunk());
    ASSERT_EQ(E_OK, writer.start_flush_chunk(times.get_chunk_data(), time_name,
                                             VECTOR, TS_2DIFF, time_compression,
                                             times.num_of_pages()));
    ASSERT_EQ(E_OK, writer.flush_chunk(times.get_chunk_data()));
    ASSERT_EQ(E_OK, writer.end_flush_chunk(times.get_chunk_statistic()));

    ValueChunkWriter values;
    std::string value_name = "v";
    ASSERT_EQ(E_OK, values.init(value_name, INT64, PLAIN, UNCOMPRESSED));
    ASSERT_EQ(E_OK, values.write(timestamp, timestamp * 10, false));
    ASSERT_EQ(E_OK, values.end_encode_chunk());
    ASSERT_EQ(E_OK, writer.start_flush_chunk(
                        values.get_chunk_data(), value_name, INT64, PLAIN,
                        UNCOMPRESSED, values.num_of_pages()));
    ASSERT_EQ(E_OK, writer.flush_chunk(values.get_chunk_data()));
    ASSERT_EQ(E_OK, writer.end_flush_chunk(values.get_chunk_statistic()));
    ASSERT_EQ(E_OK, writer.end_flush_chunk_group(true));
}

// Older writers omitted a missing TAG but stored an explicit null. Write
// both representations of one device and leave the file without a footer.
static void WriteLegacyTrailingNullGroups(const std::string& file_name) {
    WriteFile file;
    ASSERT_EQ(E_OK, file.create(file_name, GetWriteCreateFlags(), 0666));
    TsFileIOWriter writer;
    ASSERT_EQ(E_OK, writer.init(&file));
    ASSERT_EQ(E_OK, writer.start_file());
    std::string table = "t";
    std::string site = "A";
    ASSERT_NO_FATAL_FAILURE(WriteAlignedGroup(writer, {&table, &site}, 8));
    ASSERT_NO_FATAL_FAILURE(
        WriteAlignedGroup(writer, {&table, &site, nullptr}, 10));
    ASSERT_EQ(E_OK, file.close());
}

TEST_F(RestorableTsFileIOWriterTest, LegacyTrailingNullRejectsOlderTime) {
    ASSERT_NO_FATAL_FAILURE(WriteLegacyTrailingNullGroups(file_name_));
    RestorableTsFileIOWriter recovery;
    ASSERT_EQ(E_OK, recovery.open(file_name_, true));
    ASSERT_TRUE(recovery.can_write());
    TsFileTableWriter writer(&recovery);
    // The trailing null is the only evidence of a second TAG in this file.
    auto schema = writer.get_table_schema();
    ASSERT_NE(nullptr, schema);
    ASSERT_EQ(1, schema->find_id_column_order("__level2"));

    Tablet row({"__level1", "__level2", "v"}, {STRING, STRING, INT64}, 1);
    ASSERT_EQ(E_OK, row.add_timestamp(0, 9));
    ASSERT_EQ(E_OK, row.add_value(0, "__level1", "A"));
    ASSERT_EQ(E_OK, row.add_value(0, "v", int64_t(99)));
    EXPECT_EQ(E_OUT_OF_ORDER, writer.write_table(row));
    EXPECT_EQ(E_OK, writer.close());
}

TEST_F(RestorableTsFileIOWriterTest, LegacyTrailingNullKeepsOneDeviceOnAppend) {
    ASSERT_NO_FATAL_FAILURE(WriteLegacyTrailingNullGroups(file_name_));
    {
        RestorableTsFileIOWriter recovery;
        ASSERT_EQ(E_OK, recovery.open(file_name_, true));
        ASSERT_TRUE(recovery.can_write());
        TsFileTableWriter writer(&recovery);
        Tablet row({"__level1", "v"}, {STRING, INT64}, 1);
        ASSERT_EQ(E_OK, row.add_timestamp(0, 12));
        ASSERT_EQ(E_OK, row.add_value(0, "__level1", "A"));
        ASSERT_EQ(E_OK, row.add_value(0, "v", int64_t(202)));
        ASSERT_EQ(E_OK, writer.write_table(row));
        ASSERT_EQ(E_OK, writer.close());
    }

    TsFileReader reader;
    ASSERT_EQ(E_OK, reader.open(file_name_));
    std::vector<std::shared_ptr<IDeviceID>> devices;
    ASSERT_EQ(E_OK, reader.get_all_devices("t", devices));
    ASSERT_EQ(1u, devices.size());
    DeviceTimeseriesMetadataMap metadata;
    ASSERT_EQ(E_OK, reader.get_timeseries_metadata(devices, metadata));
    ASSERT_EQ(1u, metadata.size());
    const auto& fields = metadata.begin()->second;
    ASSERT_EQ(1u, fields.size());
    EXPECT_EQ("v", fields.front()->get_measurement_name().to_std_string());
    const auto* stats = fields.front()->get_statistic();
    ASSERT_NE(nullptr, stats);
    EXPECT_EQ(3, stats->count_);
    EXPECT_EQ(8, stats->start_time_);
    EXPECT_EQ(12, stats->end_time_);

    ResultSet* rows = nullptr;
    ASSERT_EQ(E_OK, reader.query("t", {"v"}, 0, 20, rows));
    bool has_next = false;
    for (int64_t timestamp : {8, 10, 12}) {
        ASSERT_EQ(E_OK, rows->next(has_next));
        ASSERT_TRUE(has_next);
        EXPECT_EQ(timestamp, rows->get_value<int64_t>(1));
    }
    ASSERT_EQ(E_OK, rows->next(has_next));
    EXPECT_FALSE(has_next);
    reader.destroy_query_data_set(rows);
    EXPECT_EQ(E_OK, reader.close());
}

TEST_F(RestorableTsFileIOWriterTest, TableWriterRecoverAndWrite1) {
    using namespace std;
    string table_name = "test_table";
    vector<string> column_names = {"t1", "f1", "f2", "f3", "f4", "f5",
                                   "f6", "f7", "f8", "f9", "f10"};
    vector<TSDataType> data_types = {STRING, BOOLEAN, INT32,    INT64,
                                     FLOAT,  DOUBLE,  TEXT,     STRING,
                                     BLOB,   DATE,    TIMESTAMP};
    std::vector<MeasurementSchema*> column_schemas;
    for (int i = 0; i < column_names.size(); i++) {
        column_schemas.push_back(
            new MeasurementSchema(column_names[i], data_types[i]));
    }
    std::vector<ColumnCategory> column_categories = {
        ColumnCategory::TAG,   ColumnCategory::FIELD, ColumnCategory::FIELD,
        ColumnCategory::FIELD, ColumnCategory::FIELD, ColumnCategory::FIELD,
        ColumnCategory::FIELD, ColumnCategory::FIELD, ColumnCategory::FIELD,
        ColumnCategory::FIELD, ColumnCategory::FIELD};
    TableSchema table_schema(table_name, column_schemas, column_categories);

    WriteFile write_file;
    write_file.create(file_name_, GetWriteCreateFlags(), 0666);
    TsFileTableWriter table_writer(&write_file, &table_schema);
    uint32_t max_rows = 10;
    Tablet tablet(table_schema.get_measurement_names(),
                  table_schema.get_data_types(), max_rows);
    tablet.set_table_name(table_name);
    for (int row = 0; row < max_rows; row++) {
        ASSERT_EQ(tablet.add_timestamp(row, static_cast<int64_t>(row)), E_OK);
        if (row % 2 == 0) {
            ASSERT_EQ(tablet.add_value(row, column_names[0], "device0"), E_OK);
            ASSERT_EQ(tablet.add_value(row, column_names[1], row % 2 == 0),
                      E_OK);
            ASSERT_EQ(tablet.add_value(row, column_names[2],
                                       static_cast<int32_t>(row)),
                      E_OK);
            ASSERT_EQ(tablet.add_value(row, column_names[3],
                                       static_cast<int64_t>(row)),
                      E_OK);
            ASSERT_EQ(tablet.add_value(row, column_names[4],
                                       static_cast<float>(row * 1.1)),
                      E_OK);
            ASSERT_EQ(tablet.add_value(row, column_names[5],
                                       static_cast<double>(row * 1.1)),
                      E_OK);
            ASSERT_EQ(tablet.add_value(row, column_names[6],
                                       ("text" + to_string(row)).c_str()),
                      E_OK);
            ASSERT_EQ(tablet.add_value(row, column_names[7],
                                       ("string" + to_string(row)).c_str()),
                      E_OK);
            ASSERT_EQ(tablet.add_value(row, column_names[8],
                                       ("blob" + to_string(row)).c_str()),
                      E_OK);
            ASSERT_EQ(tablet.add_value(row, column_names[9],
                                       static_cast<int32_t>(row)),
                      E_OK);
            ASSERT_EQ(tablet.add_value(row, column_names[10],
                                       static_cast<int64_t>(row)),
                      E_OK);
        }
    }
    ASSERT_EQ(table_writer.write_table(tablet), E_OK);
    ASSERT_EQ(table_writer.flush(), E_OK);
    ASSERT_EQ(table_writer.close(), E_OK);
    ASSERT_EQ(write_file.close(), E_OK);

    CorruptCurrentFileTail(10);
    RestorableTsFileIOWriter rw;
    ASSERT_EQ(rw.open(file_name_, true), E_OK);
    ASSERT_TRUE(rw.can_write());

    TsFileTableWriter table_writer2(&rw);
    vector<string> column_names2 = {"__level1", "f1", "f2", "f3", "f4", "f5",
                                    "f6",       "f7", "f8", "f9", "f10"};
    vector<TSDataType> data_types2 = {STRING, BOOLEAN, INT32,    INT64,
                                      FLOAT,  DOUBLE,  TEXT,     STRING,
                                      BLOB,   DATE,    TIMESTAMP};
    uint32_t max_rows2 = 10;
    Tablet tablet2(column_names2, data_types2, max_rows2);
    tablet2.set_table_name(table_name);
    for (int row = 0; row < max_rows; row++) {
        ASSERT_EQ(
            tablet2.add_timestamp(row, static_cast<int64_t>(row + max_rows)),
            E_OK);
        if (row % 2 == 0) {
            ASSERT_EQ(tablet2.add_value(row, column_names2[0], "device1"),
                      E_OK);
            ASSERT_EQ(tablet2.add_value(row, column_names2[1], row % 2 == 0),
                      E_OK);
            ASSERT_EQ(tablet2.add_value(row, column_names2[2],
                                        static_cast<int32_t>(row)),
                      E_OK);
            ASSERT_EQ(tablet2.add_value(row, column_names2[3],
                                        static_cast<int64_t>(row)),
                      E_OK);
            ASSERT_EQ(tablet2.add_value(row, column_names2[4],
                                        static_cast<float>(row * 1.1)),
                      E_OK);
            ASSERT_EQ(tablet2.add_value(row, column_names2[5],
                                        static_cast<double>(row * 1.1)),
                      E_OK);
            ASSERT_EQ(tablet2.add_value(row, column_names2[6],
                                        ("text" + to_string(row)).c_str()),
                      E_OK);
            ASSERT_EQ(tablet2.add_value(row, column_names2[7],
                                        ("string" + to_string(row)).c_str()),
                      E_OK);
            ASSERT_EQ(tablet2.add_value(row, column_names2[8],
                                        ("blob" + to_string(row)).c_str()),
                      E_OK);
            ASSERT_EQ(tablet2.add_value(row, column_names2[9],
                                        static_cast<int32_t>(row)),
                      E_OK);
            ASSERT_EQ(tablet2.add_value(row, column_names2[10],
                                        static_cast<int64_t>(row)),
                      E_OK);
        }
    }
    ASSERT_EQ(table_writer2.write_table(tablet2), E_OK);
    ASSERT_EQ(table_writer2.flush(), E_OK);
    ASSERT_EQ(table_writer2.close(), E_OK);

    TsFileReader table_reader;
    ASSERT_EQ(table_reader.open(file_name_), E_OK);
    DeviceTimeseriesMetadataMap metadata =
        table_reader.get_timeseries_metadata();
    ASSERT_EQ(metadata.size(), 3u);

    storage::ResultSet* temp_ret = nullptr;
    ASSERT_EQ(table_reader.query(table_name, column_names2, 0, 100, temp_ret),
              E_OK);
    auto* table_result_set = dynamic_cast<storage::TableResultSet*>(temp_ret);
    ASSERT_NE(table_result_set, nullptr);
    bool has_next = false;
    int64_t row_num = 0;
    while (IS_SUCC(table_result_set->next(has_next)) && has_next) {
        (void)table_result_set->get_row_record();
        row_num++;
    }
    // 两次写入各 10 行：奇数行仅时间（null 设备）+ 偶数行带 device，共 20
    // 行可查
    ASSERT_EQ(row_num, 20);
    table_result_set->close();
    table_reader.destroy_query_data_set(temp_ret);
    table_reader.close();
}

TEST_F(RestorableTsFileIOWriterTest,
       TableWriterRecoverAndWriteNullTagFloatDoubleStatistics) {
    using namespace std;
    const string table_name = "test_table";
    vector<string> column_names = {"t1", "t2", "t3", "f1", "f2", "f3", "f4",
                                   "f5", "f6", "f7", "f8", "f9", "f10"};
    vector<TSDataType> data_types = {STRING, STRING, STRING,   BOOLEAN, INT32,
                                     INT64,  FLOAT,  DOUBLE,   TEXT,    STRING,
                                     BLOB,   DATE,   TIMESTAMP};
    std::vector<MeasurementSchema*> column_schemas;
    for (size_t i = 0; i < column_names.size(); i++) {
        column_schemas.push_back(
            new MeasurementSchema(column_names[i], data_types[i]));
    }
    std::vector<ColumnCategory> column_categories = {
        ColumnCategory::TAG,   ColumnCategory::TAG,   ColumnCategory::TAG,
        ColumnCategory::FIELD, ColumnCategory::FIELD, ColumnCategory::FIELD,
        ColumnCategory::FIELD, ColumnCategory::FIELD, ColumnCategory::FIELD,
        ColumnCategory::FIELD, ColumnCategory::FIELD, ColumnCategory::FIELD,
        ColumnCategory::FIELD};
    TableSchema table_schema(table_name, column_schemas, column_categories);

    WriteFile write_file;
    ASSERT_EQ(write_file.create(file_name_, GetWriteCreateFlags(), 0666), E_OK);
    TsFileTableWriter table_writer(&write_file, &table_schema);
    constexpr uint32_t max_rows = 10;
    Tablet tablet(table_schema.get_measurement_names(),
                  table_schema.get_data_types(), max_rows);
    tablet.set_table_name(table_name);
    for (int row = 0; row < static_cast<int>(max_rows); row++) {
        ASSERT_EQ(tablet.add_timestamp(row, static_cast<int64_t>(row)), E_OK);
        if (row % 2 == 0) {
            ASSERT_EQ(tablet.add_value(row, "t1", "device1"), E_OK);
            ASSERT_EQ(tablet.add_value(row, "t2", "device2"), E_OK);
            ASSERT_EQ(tablet.add_value(row, "t3", "device3"), E_OK);
            ASSERT_EQ(tablet.add_value(row, "f1", row % 2 == 0), E_OK);
            ASSERT_EQ(tablet.add_value(row, "f2", static_cast<int32_t>(row)),
                      E_OK);
            ASSERT_EQ(tablet.add_value(row, "f3", static_cast<int64_t>(row)),
                      E_OK);
            ASSERT_EQ(
                tablet.add_value(row, "f4", static_cast<float>(row * 1.1)),
                E_OK);
            ASSERT_EQ(
                tablet.add_value(row, "f5", static_cast<double>(row * 1.1)),
                E_OK);
            ASSERT_EQ(
                tablet.add_value(row, "f6", ("text" + to_string(row)).c_str()),
                E_OK);
            ASSERT_EQ(tablet.add_value(row, "f7",
                                       ("string" + to_string(row)).c_str()),
                      E_OK);
            ASSERT_EQ(
                tablet.add_value(row, "f8", ("blob" + to_string(row)).c_str()),
                E_OK);
            ASSERT_EQ(tablet.add_value(row, "f9", static_cast<int32_t>(row)),
                      E_OK);
            ASSERT_EQ(tablet.add_value(row, "f10", static_cast<int64_t>(row)),
                      E_OK);
        }
    }
    ASSERT_EQ(table_writer.write_table(tablet), E_OK);
    ASSERT_EQ(table_writer.flush(), E_OK);
    ASSERT_EQ(table_writer.close(), E_OK);
    ASSERT_EQ(write_file.close(), E_OK);

    CorruptCurrentFileTail(10);

    RestorableTsFileIOWriter rw;
    ASSERT_EQ(rw.open(file_name_, true), E_OK);
    ASSERT_TRUE(rw.can_write());

    TsFileTableWriter table_writer2(&rw);
    vector<string> column_names2 = {
        "__level1", "__level2", "__level3", "f1", "f2", "f3", "f4",
        "f5",       "f6",       "f7",       "f8", "f9", "f10"};
    Tablet tablet2(column_names2, data_types, max_rows);
    tablet2.set_table_name(table_name);
    for (int row = 0; row < static_cast<int>(max_rows); row++) {
        ASSERT_EQ(
            tablet2.add_timestamp(row, static_cast<int64_t>(row + max_rows)),
            E_OK);
        ASSERT_EQ(tablet2.add_value(row, "__level1", "device1"), E_OK);
        ASSERT_EQ(tablet2.add_value(row, "__level2", "device2"), E_OK);
        ASSERT_EQ(tablet2.add_value(row, "__level3", "device3"), E_OK);
        ASSERT_EQ(tablet2.add_value(row, "f1", row % 2 == 0), E_OK);
        ASSERT_EQ(tablet2.add_value(row, "f2", static_cast<int32_t>(row)),
                  E_OK);
        ASSERT_EQ(tablet2.add_value(row, "f3", static_cast<int64_t>(row)),
                  E_OK);
        ASSERT_EQ(tablet2.add_value(row, "f4", static_cast<float>(row * 1.1)),
                  E_OK);
        ASSERT_EQ(tablet2.add_value(row, "f5", static_cast<double>(row * 1.1)),
                  E_OK);
        ASSERT_EQ(
            tablet2.add_value(row, "f6", ("text" + to_string(row)).c_str()),
            E_OK);
        ASSERT_EQ(
            tablet2.add_value(row, "f7", ("string" + to_string(row)).c_str()),
            E_OK);
        ASSERT_EQ(
            tablet2.add_value(row, "f8", ("blob" + to_string(row)).c_str()),
            E_OK);
        ASSERT_EQ(tablet2.add_value(row, "f9", static_cast<int32_t>(row)),
                  E_OK);
        ASSERT_EQ(tablet2.add_value(row, "f10", static_cast<int64_t>(row)),
                  E_OK);
    }
    ASSERT_EQ(table_writer2.write_table(tablet2), E_OK);
    ASSERT_EQ(table_writer2.flush(), E_OK);
    ASSERT_EQ(table_writer2.close(), E_OK);

    TsFileReader table_reader;
    ASSERT_EQ(table_reader.open(file_name_), E_OK);
    DeviceTimeseriesMetadataMap metadata =
        table_reader.get_timeseries_metadata();

    bool checked_null_tag_group = false;
    for (const auto& entry : metadata) {
        const auto& device_id = entry.first;
        if (device_id == nullptr) {
            continue;
        }
        const std::string device_name = device_id->get_device_name();
        if (device_name != table_name) {
            continue;
        }
        bool checked_f4 = false;
        bool checked_f5 = false;
        for (const auto& field : entry.second) {
            const auto field_name =
                field->get_measurement_name().to_std_string();
            if (field_name == "f4" || field_name == "f5") {
                ASSERT_NE(field->get_statistic(), nullptr);
                EXPECT_EQ(field->get_statistic()->count_, 0);
                EXPECT_EQ(field->get_statistic()->start_time_, 0);
                EXPECT_EQ(field->get_statistic()->end_time_, 0);
                if (field_name == "f4") {
                    checked_f4 = true;
                } else {
                    checked_f5 = true;
                }
            }
        }
        EXPECT_TRUE(checked_f4);
        EXPECT_TRUE(checked_f5);
        checked_null_tag_group = true;
    }
    EXPECT_TRUE(checked_null_tag_group);
    table_reader.close();
}

TEST_F(RestorableTsFileIOWriterTest,
       TableWriterRepeatedWriteAfterRecoveryShouldRejectDuplicateTimestamps) {
    using namespace std;
    const string table_name = "test_table";
    vector<string> column_names = {"t1", "t2", "t3", "f1", "f2", "f3", "f4",
                                   "f5", "f6", "f7", "f8", "f9", "f10"};
    vector<TSDataType> data_types = {STRING, STRING, STRING,   BOOLEAN, INT32,
                                     INT64,  FLOAT,  DOUBLE,   TEXT,    STRING,
                                     BLOB,   DATE,   TIMESTAMP};
    std::vector<MeasurementSchema*> column_schemas;
    for (size_t i = 0; i < column_names.size(); i++) {
        column_schemas.push_back(
            new MeasurementSchema(column_names[i], data_types[i]));
    }
    std::vector<ColumnCategory> column_categories = {
        ColumnCategory::TAG,   ColumnCategory::TAG,   ColumnCategory::TAG,
        ColumnCategory::FIELD, ColumnCategory::FIELD, ColumnCategory::FIELD,
        ColumnCategory::FIELD, ColumnCategory::FIELD, ColumnCategory::FIELD,
        ColumnCategory::FIELD, ColumnCategory::FIELD, ColumnCategory::FIELD,
        ColumnCategory::FIELD};
    TableSchema table_schema(table_name, column_schemas, column_categories);

    WriteFile write_file;
    ASSERT_EQ(write_file.create(file_name_, GetWriteCreateFlags(), 0666), E_OK);
    TsFileTableWriter table_writer(&write_file, &table_schema);
    constexpr uint32_t max_rows = 10;
    Tablet tablet(table_schema.get_measurement_names(),
                  table_schema.get_data_types(), max_rows);
    tablet.set_table_name(table_name);
    for (int row = 0; row < static_cast<int>(max_rows); row++) {
        ASSERT_EQ(tablet.add_timestamp(row, static_cast<int64_t>(row)), E_OK);
        ASSERT_EQ(tablet.add_value(row, "t1", "device1"), E_OK);
        ASSERT_EQ(tablet.add_value(row, "t2", "device2"), E_OK);
        ASSERT_EQ(tablet.add_value(row, "t3", "device3"), E_OK);
        ASSERT_EQ(tablet.add_value(row, "f1", row % 2 == 0), E_OK);
        ASSERT_EQ(tablet.add_value(row, "f2", static_cast<int32_t>(row)), E_OK);
        ASSERT_EQ(tablet.add_value(row, "f3", static_cast<int64_t>(row)), E_OK);
        ASSERT_EQ(tablet.add_value(row, "f4", static_cast<float>(row * 1.1)),
                  E_OK);
        ASSERT_EQ(tablet.add_value(row, "f5", static_cast<double>(row * 1.1)),
                  E_OK);
        ASSERT_EQ(
            tablet.add_value(row, "f6", ("text" + to_string(row)).c_str()),
            E_OK);
        ASSERT_EQ(
            tablet.add_value(row, "f7", ("string" + to_string(row)).c_str()),
            E_OK);
        ASSERT_EQ(
            tablet.add_value(row, "f8", ("blob" + to_string(row)).c_str()),
            E_OK);
        ASSERT_EQ(tablet.add_value(row, "f9", static_cast<int32_t>(row)), E_OK);
        ASSERT_EQ(tablet.add_value(row, "f10", static_cast<int64_t>(row)),
                  E_OK);
    }
    ASSERT_EQ(table_writer.write_table(tablet), E_OK);
    ASSERT_EQ(table_writer.flush(), E_OK);
    ASSERT_EQ(table_writer.close(), E_OK);
    ASSERT_EQ(write_file.close(), E_OK);

    vector<string> recovered_column_names = {
        "__level1", "__level2", "__level3", "f1", "f2", "f3", "f4",
        "f5",       "f6",       "f7",       "f8", "f9", "f10"};
    for (int round = 0; round < 2; ++round) {
        CorruptCurrentFileTail(10);
        RestorableTsFileIOWriter rw;
        ASSERT_EQ(rw.open(file_name_, true), E_OK);
        ASSERT_TRUE(rw.can_write());

        TsFileTableWriter table_writer2(&rw);
        Tablet tablet2(recovered_column_names, data_types, max_rows);
        tablet2.set_table_name(table_name);
        for (int row = 0; row < static_cast<int>(max_rows); row++) {
            ASSERT_EQ(
                tablet2.add_timestamp(row, static_cast<int64_t>(row + 10)),
                E_OK);
            ASSERT_EQ(tablet2.add_value(row, "__level1", "device1"), E_OK);
            ASSERT_EQ(tablet2.add_value(row, "__level2", "device2"), E_OK);
            ASSERT_EQ(tablet2.add_value(row, "__level3", "device3"), E_OK);
            ASSERT_EQ(tablet2.add_value(row, "f1", row % 2 == 0), E_OK);
            ASSERT_EQ(tablet2.add_value(row, "f2", static_cast<int32_t>(row)),
                      E_OK);
            ASSERT_EQ(tablet2.add_value(row, "f3", static_cast<int64_t>(row)),
                      E_OK);
            ASSERT_EQ(
                tablet2.add_value(row, "f4", static_cast<float>(row * 1.1)),
                E_OK);
            ASSERT_EQ(
                tablet2.add_value(row, "f5", static_cast<double>(row * 1.1)),
                E_OK);
            ASSERT_EQ(
                tablet2.add_value(row, "f6", ("text" + to_string(row)).c_str()),
                E_OK);
            ASSERT_EQ(tablet2.add_value(row, "f7",
                                        ("string" + to_string(row)).c_str()),
                      E_OK);
            ASSERT_EQ(
                tablet2.add_value(row, "f8", ("blob" + to_string(row)).c_str()),
                E_OK);
            ASSERT_EQ(tablet2.add_value(row, "f9", static_cast<int32_t>(row)),
                      E_OK);
            ASSERT_EQ(tablet2.add_value(row, "f10", static_cast<int64_t>(row)),
                      E_OK);
        }
        if (round == 0) {
            ASSERT_EQ(table_writer2.write_table(tablet2), E_OK);
            ASSERT_EQ(table_writer2.flush(), E_OK);
        } else {
            ASSERT_EQ(table_writer2.write_table(tablet2), E_OUT_OF_ORDER);
        }
        ASSERT_EQ(table_writer2.close(), E_OK);
    }
}

// Regression: recovery of an aligned single-page value chunk must consult the
// page's not-null bitmap to bind each decoded value to its real timestamp.
// The bug paired non-null values densely with times[0..N-1], so a column whose
// only non-null entry sat at the tail surfaced start_time/end_time equal to
// the head of the time chunk, which then leaked through chunk-level time
// filters.
TEST_F(RestorableTsFileIOWriterTest, RecoveryAlignedSparseStatRespectsBitmap) {
    const int64_t kBase = 100;
    const int kRowCount = 10;
    const int kNonNullRow = 7;
    const std::string table_name = "sparse_aligned_t";
    std::vector<MeasurementSchema*> ms_vec;
    ms_vec.push_back(new MeasurementSchema("device", STRING));
    ms_vec.push_back(new MeasurementSchema("s1", INT64));
    std::vector<ColumnCategory> cats = {ColumnCategory::TAG,
                                        ColumnCategory::FIELD};
    TableSchema table_schema(table_name, ms_vec, cats);
    {
        WriteFile wf;
        ASSERT_EQ(wf.create(file_name_, GetWriteCreateFlags(), 0666), E_OK);
        TsFileTableWriter tw(&wf, &table_schema);
        Tablet tablet(table_schema.get_measurement_names(),
                      table_schema.get_data_types(), kRowCount);
        tablet.set_table_name(table_name);
        for (int i = 0; i < kRowCount; i++) {
            tablet.add_timestamp(i, kBase + i);
            tablet.add_value(i, "device", "d0");
            // Only row kNonNullRow gets a value; the rest stay null.
            if (i == kNonNullRow) {
                tablet.add_value(i, "s1", static_cast<int64_t>(999));
            }
        }
        ASSERT_EQ(tw.write_table(tablet), E_OK);
        ASSERT_EQ(tw.flush(), E_OK);
        ASSERT_EQ(tw.close(), E_OK);
        wf.close();
    }

    CorruptCurrentFileTail(3);

    RestorableTsFileIOWriter rw;
    ASSERT_EQ(rw.open(file_name_, true), E_OK);

    const std::vector<ChunkGroupMeta*>& cgms =
        rw.get_recovered_chunk_group_metas();
    ASSERT_FALSE(cgms.empty());

    bool found_value_chunk = false;
    for (ChunkGroupMeta* cgm : cgms) {
        if (cgm == nullptr) continue;
        for (auto it = cgm->chunk_meta_list_.begin();
             it != cgm->chunk_meta_list_.end(); it++) {
            ChunkMeta* cm = it.get();
            if (cm == nullptr) continue;
            if (cm->measurement_name_.to_std_string() != "s1") continue;
            ASSERT_NE(cm->statistic_, nullptr);
            // Exactly one non-null row at timestamp kBase + kNonNullRow.
            EXPECT_EQ(cm->statistic_->count_, 1);
            EXPECT_EQ(cm->statistic_->start_time_, kBase + kNonNullRow);
            EXPECT_EQ(cm->statistic_->end_time_, kBase + kNonNullRow);
            found_value_chunk = true;
        }
    }
    EXPECT_TRUE(found_value_chunk);
}

// Sparse aligned records (a row only carries a subset of the device's
// measurements, without explicit NULL DataPoints) must survive a crash +
// recovery: the recovered chunk statistics have to describe the rows that
// really carry a value, and continued sparse writes have to stay row-aligned
// with the time column.
TEST_F(RestorableTsFileIOWriterTest,
       AlignedTimeseriesRecoverAndWriteNullValue) {
    using namespace std;
    const string device = "d1";
    // even rows carry s1..s3, odd rows carry s4..s6
    vector<string> even_names = {"s1", "s2", "s3"};
    vector<string> odd_names = {"s4", "s5", "s6"};
    {
        TsFileWriter tw;
        ASSERT_EQ(tw.open(file_name_, GetWriteCreateFlags(), 0666), E_OK);
        std::vector<MeasurementSchema*> schemas;
        schemas.push_back(new MeasurementSchema("s1", BOOLEAN));
        schemas.push_back(new MeasurementSchema("s2", INT32));
        schemas.push_back(new MeasurementSchema("s3", TEXT));
        schemas.push_back(new MeasurementSchema("s4", INT64));
        schemas.push_back(new MeasurementSchema("s5", FLOAT));
        schemas.push_back(new MeasurementSchema("s6", STRING));
        ASSERT_EQ(tw.register_aligned_timeseries(device, schemas), E_OK);
        for (int i = 0; i < 10; i++) {
            TsRecord record(i, device);
            if (i % 2 == 0) {
                record.add_point(even_names[0], true);
                record.add_point(even_names[1], static_cast<int32_t>(i));
                record.add_point(even_names[2], "even");
            } else {
                record.add_point(odd_names[0], static_cast<int64_t>(i));
                record.add_point(odd_names[1], static_cast<float>(i));
                record.add_point(odd_names[2], "odd");
            }
            ASSERT_EQ(tw.write_record_aligned(record), E_OK);
        }
        ASSERT_EQ(tw.flush(), E_OK);
        ASSERT_EQ(tw.close(), E_OK);
    }

    CorruptCurrentFileTail(3);

    RestorableTsFileIOWriter rw;
    ASSERT_EQ(rw.open(file_name_, true), E_OK);
    ASSERT_TRUE(rw.can_write());
    {
        // Keep writing sparse rows after the recovery point.
        TsFileTreeWriter tw2(&rw);
        for (int i = 10; i < 20; i++) {
            TsRecord record(i, device);
            if (i % 2 == 0) {
                record.add_point(even_names[0], true);
                record.add_point(even_names[1], static_cast<int32_t>(i));
                record.add_point(even_names[2], "even");
            } else {
                record.add_point(odd_names[0], static_cast<int64_t>(i));
                record.add_point(odd_names[1], static_cast<float>(i));
                record.add_point(odd_names[2], "odd");
            }
            ASSERT_EQ(tw2.write(record), E_OK);
        }
        ASSERT_EQ(tw2.flush(), E_OK);
        ASSERT_EQ(tw2.close(), E_OK);
    }

    TsFileTreeReader reader;
    ASSERT_EQ(reader.open(file_name_), E_OK);
    DeviceTimeseriesMetadataMap metadata = reader.get_timeseries_metadata();
    std::map<std::string, storage::ITimeseriesIndex*> meta_by_name;
    for (auto& entry : metadata) {
        for (auto& ts_idx : entry.second) {
            meta_by_name[ts_idx->get_measurement_name().to_std_string()] =
                ts_idx.get();
        }
    }
    ASSERT_EQ(meta_by_name.size(), 6u);
    // Columns carried by the even rows: 5 points before the crash + 5 after,
    // spanning timestamp 0..18.
    for (auto& name : even_names) {
        EXPECT_EQ(meta_by_name[name]->get_statistic()->count_, 10);
        EXPECT_EQ(meta_by_name[name]->get_statistic()->start_time_, 0);
        EXPECT_EQ(meta_by_name[name]->get_statistic()->end_time_, 18);
    }
    // Columns carried by the odd rows: first value at timestamp 1, last at 19.
    for (auto& name : odd_names) {
        EXPECT_EQ(meta_by_name[name]->get_statistic()->count_, 10);
        EXPECT_EQ(meta_by_name[name]->get_statistic()->start_time_, 1);
        EXPECT_EQ(meta_by_name[name]->get_statistic()->end_time_, 19);
    }

    vector<string> measurement_names = {"s1", "s2", "s3", "s4", "s5", "s6"};
    ASSERT_EQ(CountTreeReaderRows(reader, measurement_names), 20);

    ResultSet* result_set = nullptr;
    vector<string> device_ids = {device};
    ASSERT_EQ(reader.query(device_ids, measurement_names, 0, 100, result_set),
              E_OK);
    auto it = result_set->iterator();
    int row = 0;
    while (it.hasNext()) {
        RowRecord* rec = it.next();
        ASSERT_NE(rec, nullptr);
        EXPECT_EQ(rec->get_timestamp(), row);
        for (int c = 0; c < 3; c++) {
            Field* field = rec->get_field(c + 1);
            if (row % 2 == 0) {
                EXPECT_NE(field->type_, common::NULL_TYPE);
            } else {
                EXPECT_EQ(field->type_, common::NULL_TYPE);
            }
        }
        for (int c = 3; c < 6; c++) {
            Field* field = rec->get_field(c + 1);
            if (row % 2 == 0) {
                EXPECT_EQ(field->type_, common::NULL_TYPE);
            } else {
                EXPECT_NE(field->type_, common::NULL_TYPE);
            }
        }
        row++;
    }
    EXPECT_EQ(row, 20);
    reader.destroy_query_data_set(result_set);
    reader.close();
}
