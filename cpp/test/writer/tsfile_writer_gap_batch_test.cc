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

// Non-aligned columns with gaps must produce the same bytes as writing the
// non-null points one by one.
#include <fcntl.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <cstdio>
#include <fstream>
#include <iterator>
#include <limits>
#include <memory>
#include <string>
#include <type_traits>
#include <vector>

#include "common/record.h"
#include "common/tablet.h"
#include "writer/chunk_writer.h"
#include "writer/tsfile_writer.h"

using namespace common;

namespace storage {

namespace {

using NullPattern = bool (*)(uint32_t);

bool NoNull(uint32_t) { return false; }
bool AllNull(uint32_t) { return true; }
bool OneNull(uint32_t i) { return i == 250; }
bool Alternating(uint32_t i) { return i % 2 == 0; }
bool LeadingAndTrailing(uint32_t i) { return i < 45 || i >= 455; }
bool Clustered(uint32_t i) { return (i / 40) % 3 == 1; }
bool Random1(uint32_t i) { return (i * 2654435761u >> 7) % 100 == 0; }
bool Random50(uint32_t i) { return (i * 2654435761u >> 13) & 1; }

const NullPattern kPatterns[] = {
    NoNull,    AllNull, OneNull, Alternating, LeadingAndTrailing,
    Clustered, Random1, Random50};

template <typename T>
T ValueAt(uint32_t i) {
    return static_cast<T>((1000 + i / 4 + (i % 13 == 0)) * 0.125);
}
template <>
bool ValueAt<bool>(uint32_t i) {
    return i % 3 == 0;
}

class ScopedPageRows {
   public:
    explicit ScopedPageRows(uint32_t rows)
        : saved_(g_config_value_.page_writer_max_point_num_) {
        g_config_value_.page_writer_max_point_num_ = rows;
    }
    ~ScopedPageRows() { g_config_value_.page_writer_max_point_num_ = saved_; }

   private:
    uint32_t saved_;
};

std::string ChunkBytes(ChunkWriter& writer) {
    EXPECT_EQ(E_OK, writer.end_encode_chunk());
    ByteStream& data = writer.get_chunk_data();
    char* buf = get_bytes_from_bytestream(data);
    std::string result(buf, data.total_size());
    mem_free(buf);
    ByteStream stat(1024, MOD_DEFAULT);
    EXPECT_EQ(E_OK, writer.get_chunk_statistic()->serialize_to(stat));
    char* stat_buf = get_bytes_from_bytestream(stat);
    result.append(stat_buf, stat.total_size());
    mem_free(stat_buf);
    return result + "|pages=" + std::to_string(writer.num_of_pages());
}

std::string FileBytes(const std::string& path) {
    std::ifstream in(path, std::ios::binary);
    return std::string(std::istreambuf_iterator<char>(in),
                       std::istreambuf_iterator<char>());
}

}  // namespace

class TsFileWriterGapBatchTest : public ::testing::Test {
   protected:
    void SetUp() override { libtsfile_init(); }
    void TearDown() override { libtsfile_destroy(); }

    template <typename T>
    void ExpectMatchesScalar(TSDataType type, TSEncoding encoding,
                             NullPattern is_null, uint32_t start) {
        const uint32_t count = 500, total = start + count;
        auto schema = std::make_shared<std::vector<MeasurementSchema>>();
        schema->emplace_back("s", type, encoding, UNCOMPRESSED);
        Tablet tablet("root.d", schema, total);
        ASSERT_EQ(E_OK, tablet.err_code_);
        ChunkWriter batched, scalar;
        ASSERT_EQ(E_OK, batched.init("s", type, encoding, UNCOMPRESSED));
        ASSERT_EQ(E_OK, scalar.init("s", type, encoding, UNCOMPRESSED));
        for (uint32_t i = 0; i < total; ++i) {
            T value = ValueAt<T>(i);
            // A range without nulls keeps the existing batch statistics, so
            // special values only go into ranges with gaps.
            const bool special = is_null != NoNull;
            if (special && std::is_same<T, int64_t>::value && i % 61 >= 22 &&
                i % 61 <= 24) {
                // Sums of these depend on the order of addition.
                value = static_cast<T>(int64_t{1} << 53);
            }
            if (special && std::is_floating_point<T>::value && i % 61 == 20) {
                value = std::numeric_limits<T>::quiet_NaN();
            }
            if (special && std::is_floating_point<T>::value && i % 61 == 21) {
                value = static_cast<T>(-0.0);
            }
            ASSERT_EQ(E_OK, tablet.add_timestamp(i, i));
            if (is_null(i)) continue;
            ASSERT_EQ(E_OK, tablet.add_value(i, 0, value));
            if (i >= start) ASSERT_EQ(E_OK, scalar.write(i, value));
        }
        TsFileWriter writer;
        ASSERT_EQ(E_OK,
                  writer.write_column_batch(&batched, tablet, 0, start, total));
        EXPECT_EQ(scalar.hasData(), batched.hasData());
        if (scalar.hasData()) {
            EXPECT_EQ(ChunkBytes(scalar), ChunkBytes(batched))
                << "type " << static_cast<int>(type) << " encoding "
                << static_cast<int>(encoding) << " start " << start;
        }
    }
};

TEST_F(TsFileWriterGapBatchTest, ColumnWithGapsMatchesScalarWrites) {
    // 37 rows per page makes runs cross page boundaries.
    for (uint32_t page_rows : {37u, 10000u}) {
        ScopedPageRows scoped(page_rows);
        for (NullPattern is_null : kPatterns) {
            SCOPED_TRACE(
                "pattern " +
                std::to_string(std::find(std::begin(kPatterns),
                                         std::end(kPatterns), is_null) -
                               std::begin(kPatterns)) +
                " rows/page " + std::to_string(page_rows));
            for (uint32_t start = 0; start <= 8; ++start) {
                ExpectMatchesScalar<bool>(BOOLEAN, PLAIN, is_null, start);
                for (TSEncoding encoding : {PLAIN, TS_2DIFF}) {
                    ExpectMatchesScalar<int32_t>(INT32, encoding, is_null,
                                                 start);
                    ExpectMatchesScalar<int64_t>(INT64, encoding, is_null,
                                                 start);
                    ExpectMatchesScalar<float>(FLOAT, encoding, is_null, start);
                    ExpectMatchesScalar<double>(DOUBLE, encoding, is_null,
                                                start);
                }
            }
        }
    }
}

// Several tablets through write_tablet() against write_record() of the same
// points, which compares page and chunk layout of the whole file.
TEST(TsFileWriterGapFileTest, TabletsWithGapsMatchRecordWrites) {
    libtsfile_init();
    ScopedPageRows scoped(64);
    const std::string device = "root.gaps";
    const NullPattern columns[] = {Random1, Random50, Clustered,
                                   LeadingAndTrailing, AllNull};
    const uint32_t width = 5, rows = 500, tablets = 3;
    for (bool duplicates : {false, true}) {
        const bool saved = g_config_value_.allow_non_decreasing_timestamps_;
        g_config_value_.allow_non_decreasing_timestamps_ = duplicates;
        auto time_of = [&](uint32_t row) {
            return static_cast<int64_t>(duplicates ? row / 3 : row);
        };
        auto schema = std::make_shared<std::vector<MeasurementSchema>>();
        for (uint32_t c = 0; c < width; ++c) {
            schema->emplace_back("s" + std::to_string(c), INT64,
                                 c % 2 ? PLAIN : TS_2DIFF, UNCOMPRESSED);
        }
        std::string files[2] = {"gap_tablet.tsfile", "gap_record.tsfile"};
        for (int by_record = 0; by_record < 2; ++by_record) {
            std::remove(files[by_record].c_str());
            TsFileWriter writer;
            ASSERT_EQ(E_OK, writer.open(files[by_record]));
            for (auto& column : *schema) {
                ASSERT_EQ(E_OK, writer.register_timeseries(device, column));
            }
            for (uint32_t t = 0; t < tablets; ++t) {
                if (by_record) {
                    for (uint32_t r = t * rows; r < (t + 1) * rows; ++r) {
                        TsRecord record(time_of(r), device);
                        for (uint32_t c = 0; c < width; ++c) {
                            if (columns[c](r % rows)) continue;
                            record.add_point("s" + std::to_string(c),
                                             static_cast<int64_t>(r * 3 + c));
                        }
                        ASSERT_EQ(E_OK, writer.write_record(record));
                    }
                    continue;
                }
                Tablet tablet(device, schema, rows);
                ASSERT_EQ(E_OK, tablet.err_code_);
                for (uint32_t i = 0; i < rows; ++i) {
                    const uint32_t r = t * rows + i;
                    ASSERT_EQ(E_OK, tablet.add_timestamp(i, time_of(r)));
                    for (uint32_t c = 0; c < width; ++c) {
                        if (columns[c](i)) continue;
                        ASSERT_EQ(E_OK,
                                  tablet.add_value(
                                      i, c, static_cast<int64_t>(r * 3 + c)));
                    }
                }
                ASSERT_EQ(E_OK, writer.write_tablet(tablet));
            }
            ASSERT_EQ(E_OK, writer.flush());
            ASSERT_EQ(E_OK, writer.close());
        }
        EXPECT_EQ(FileBytes(files[1]), FileBytes(files[0]))
            << "duplicates " << duplicates;
        for (const auto& file : files) std::remove(file.c_str());
        g_config_value_.allow_non_decreasing_timestamps_ = saved;
    }
    libtsfile_destroy();
}

// A column's first non-null time must follow that series' last point, even
// when the tablet's leading rows are gaps.
TEST(TsFileWriterGapFileTest, RejectsOutOfOrderAcrossGapsAndTablets) {
    libtsfile_init();
    const std::string file = "gap_order.tsfile";
    for (bool duplicates : {false, true}) {
        const bool saved = g_config_value_.allow_non_decreasing_timestamps_;
        g_config_value_.allow_non_decreasing_timestamps_ = duplicates;
        std::remove(file.c_str());
        auto schema = std::make_shared<std::vector<MeasurementSchema>>();
        schema->emplace_back("s", INT64, TS_2DIFF, UNCOMPRESSED);
        TsFileWriter writer;
        ASSERT_EQ(E_OK, writer.open(file));
        ASSERT_EQ(E_OK, writer.register_timeseries("root.d", schema->front()));
        auto write = [&](std::vector<int64_t> times, uint32_t first_value) {
            Tablet tablet("root.d", schema, times.size());
            for (uint32_t i = 0; i < times.size(); ++i) {
                EXPECT_EQ(E_OK, tablet.add_timestamp(i, times[i]));
                if (i >= first_value) {
                    EXPECT_EQ(E_OK, tablet.add_value(i, 0, times[i]));
                }
            }
            return writer.write_tablet(tablet);
        };
        std::vector<int64_t> first;
        for (int64_t i = 0; i < 40; ++i) first.push_back(i);
        ASSERT_EQ(E_OK, write(first, 10));
        // Same time as the last point.
        EXPECT_EQ(duplicates ? E_OK : E_OUT_OF_ORDER, write({39, 40}, 0));
        // Gap rows before the point do not hide that it is older.
        EXPECT_EQ(E_OUT_OF_ORDER, write({5, 6, 7}, 2));
        // Unordered times inside a tablet, across a gap.
        EXPECT_EQ(E_OUT_OF_ORDER, write({50, 60, 55}, 2));
        EXPECT_EQ(E_OK, write({70, 71}, 1));
        // Trailing gaps do not advance the series: 81 is the last point.
        Tablet trailing("root.d", schema, 10);
        for (uint32_t i = 0; i < 10; ++i) {
            EXPECT_EQ(E_OK, trailing.add_timestamp(i, 80 + i));
            if (i < 2) {
                EXPECT_EQ(E_OK, trailing.add_value(i, 0, int64_t{1}));
            }
        }
        EXPECT_EQ(E_OK, writer.write_tablet(trailing));
        EXPECT_EQ(E_OUT_OF_ORDER, write({80}, 0));
        EXPECT_EQ(E_OK, write({82}, 0));
        ASSERT_EQ(E_OK, writer.flush());
        ASSERT_EQ(E_OK, writer.close());
        std::remove(file.c_str());
        g_config_value_.allow_non_decreasing_timestamps_ = saved;
    }
    libtsfile_destroy();
}

}  // namespace storage
