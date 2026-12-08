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

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdio>
#include <fstream>
#include <iterator>
#include <limits>

#include "file/restorable_tsfile_io_writer.h"
#include "large_file_test_common.h"
#include "reader/tsfile_tree_reader.h"
#include "writer/tsfile_tree_writer.h"
#include "writer/tsfile_writer.h"

#ifdef _WIN32
#include <io.h>
#include <windows.h>
#include <winioctl.h>
#endif

namespace {
using namespace common;
using namespace storage;

class LargeFileRecoveryTest : public ::testing::Test {
   protected:
    void SetUp() override {
        libtsfile_init();
        old_degree_ = g_config_value_.max_degree_of_index_node_;
        g_config_value_.max_degree_of_index_node_ = 2;
    }
    void TearDown() override {
        g_config_value_.max_degree_of_index_node_ = old_degree_;
        std::remove(file_name_.c_str());
        libtsfile_destroy();
    }

    int old_degree_;
    std::string file_name_ =
        "large_recovery_" + large_file_test::RandomSuffix() + ".tsfile";
};

TEST_F(LargeFileRecoveryTest, ScansAndTruncatesAt64BitOffsets) {
    TsFileWriter tw;
    ASSERT_EQ(tw.open(file_name_, O_WRONLY | O_CREAT | O_TRUNC, 0666), E_OK);
    const std::vector<std::string> devices{"root.sg.site.d1", "root.sg.site.d2",
                                           "root.sg.site.d3"};
    for (const auto& device : devices) {
        ASSERT_EQ(tw.register_timeseries(
                      device, MeasurementSchema("s1", common::INT64)),
                  E_OK);
        TsRecord row(1, device);
        row.add_point("s1", static_cast<int64_t>(11));
        ASSERT_EQ(tw.write_record(row), E_OK);
    }
    ASSERT_EQ(tw.flush(), E_OK);
    ASSERT_EQ(tw.close(), E_OK);

    std::ifstream input(file_name_, std::ios::binary);
    std::vector<char> original((std::istreambuf_iterator<char>(input)), {});
    input.close();
    const int header_size = MAGIC_STRING_TSFILE_LEN + 1;
    ASSERT_GT(original.size(), header_size);

    // Put the real chunk group beyond 4 GiB. Two padding chunks outside the
    // group let the scanner skip the sparse payload without decoding it.
    ChunkHeader padding;
    padding.chunk_type_ = CHUNK_HEADER_MARKER;
    padding.measurement_name_ = "pad";
    padding.data_size_ = std::numeric_limits<int32_t>::max();
    padding.data_type_ = common::INT64;
    padding.compression_type_ = UNCOMPRESSED;
    padding.encoding_type_ = PLAIN;
    ByteStream header(128, MOD_DEFAULT);
    ASSERT_EQ(padding.serialize_to(header), E_OK);
    std::vector<char> header_bytes(header.total_size());
    uint32_t n = 0;
    ASSERT_EQ(header.read_buf(header_bytes.data(), header.total_size(), n),
              E_OK);
    ASSERT_EQ(n, header_bytes.size());
#ifdef _WIN32
    storage::WriteFile sparse;
    ASSERT_EQ(sparse.create(file_name_, O_RDWR | O_BINARY, 0666), E_OK);
    DWORD returned = 0;
    ASSERT_TRUE(DeviceIoControl(
        reinterpret_cast<HANDLE>(_get_osfhandle(sparse.get_fd())),
        FSCTL_SET_SPARSE, nullptr, 0, nullptr, 0, &returned, nullptr));
    ASSERT_EQ(sparse.close(), E_OK);
#endif
    std::fstream out(file_name_,
                     std::ios::in | std::ios::out | std::ios::binary);
    out.seekp(header_size);
    for (int i = 0; i < 2; ++i) {
        out.write(header_bytes.data(), header_bytes.size());
        out.seekp(padding.data_size_, std::ios::cur);
    }
    const int64_t group_offset = out.tellp();
    ASSERT_GT(group_offset, INT64_C(1) << 32);
    out.write(original.data() + header_size, original.size() - header_size);
    out.close();
    ASSERT_TRUE(out.good());
    const auto complete_size = large_file_test::GetFileSize(file_name_);

    RestorableTsFileIOWriter complete;
    ASSERT_EQ(complete.open(file_name_, true), E_OK);
    EXPECT_FALSE(complete.has_crashed());
    EXPECT_EQ(large_file_test::GetFileSize(file_name_), complete_size);
    complete.close();

    std::fstream tail(file_name_,
                      std::ios::binary | std::ios::in | std::ios::out);
    tail.seekp(-1, std::ios::end);
    tail.put(0);
    tail.close();
    ASSERT_TRUE(tail.good());
    RestorableTsFileIOWriter recovered;
    ASSERT_EQ(recovered.open(file_name_, true), E_OK);
    ASSERT_TRUE(recovered.can_write());
    ASSERT_GT(recovered.get_truncated_size(), group_offset);
    EXPECT_LT(recovered.get_truncated_size(), complete_size);
    EXPECT_EQ(large_file_test::GetFileSize(file_name_),
              recovered.get_truncated_size());
    const auto& groups = recovered.get_recovered_chunk_group_metas();
    ASSERT_EQ(groups.size(), devices.size());
    auto it = groups.front()->chunk_meta_list_.begin();
    ASSERT_NE(it, groups.front()->chunk_meta_list_.end());
    ChunkMeta* meta = it.get();
    ASSERT_NE(meta, nullptr);
    EXPECT_GT(meta->offset_of_chunk_header_, group_offset);
    EXPECT_EQ(meta->statistic_->count_, 1u);

    TsFileTreeWriter append(&recovered);
    TsRecord next(2, devices.front());
    next.add_point("s1", static_cast<int64_t>(22));
    ASSERT_EQ(append.write(next), E_OK);
    ASSERT_EQ(append.flush(), E_OK);
    ASSERT_EQ(append.close(), E_OK);

    TsFileTreeReader reader;
    ASSERT_EQ(reader.open(file_name_), E_OK);
    // Three devices with fan-out two force a non-leaf index above 4 GiB.
    auto listed = reader.get_all_device_ids();
    std::sort(listed.begin(), listed.end());
    EXPECT_EQ(listed, devices);
    ResultSet* result = nullptr;
    ASSERT_EQ(
        reader.query({devices.front()}, {"s1"}, INT64_MIN, INT64_MAX, result),
        E_OK);
    ASSERT_NE(result, nullptr);
    std::vector<int64_t> values;
    for (auto rows = result->iterator(); rows.hasNext();) {
        values.push_back(rows.next()->get_field(1)->get_value<int64_t>());
    }
    reader.destroy_query_data_set(result);
    EXPECT_EQ(values, (std::vector<int64_t>{11, 22}));
    EXPECT_EQ(reader.close(), E_OK);
}

}  // namespace
