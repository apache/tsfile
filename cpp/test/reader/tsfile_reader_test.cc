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
#include "reader/tsfile_reader.h"

#include <gtest/gtest.h>
#include <sys/stat.h>

#include <atomic>
#include <cmath>
#include <cstring>
#include <fstream>
#include <map>
#include <memory>
#include <numeric>
#include <random>
#include <type_traits>
#include <unordered_map>
#include <vector>

#include "common/record.h"
#include "common/schema.h"
#include "common/tablet.h"
#include "common/tsblock/tsblock.h"
#include "file/random_access_read_file.h"
#include "file/tsfile_io_reader.h"
#include "file/tsfile_io_writer.h"
#include "file/write_file.h"
#include "reader/block/single_device_tsblock_reader.h"
#include "reader/filter/time_operator.h"
#include "reader/qds_without_timegenerator.h"

#ifdef _WIN32
#include <process.h>
#else
#include <unistd.h>
#endif
#include "reader/tsfile_series_scan_iterator.h"
#include "writer/chunk_writer.h"
#include "writer/tsfile_writer.h"

using namespace storage;
using namespace common;

static_assert(!std::is_copy_constructible<TsFileReader>::value,
              "TsFileReader must not be copy constructible");
static_assert(!std::is_copy_assignable<TsFileReader>::value,
              "TsFileReader must not be copy assignable");
static_assert(!std::is_move_constructible<TsFileReader>::value,
              "TsFileReader must not be move constructible");
static_assert(!std::is_move_assignable<TsFileReader>::value,
              "TsFileReader must not be move assignable");

TEST(TsFileSeriesScanIteratorTest, ConsumeRowOffsetSaturates) {
    storage::TsFileSeriesScanIterator ssi;
    ssi.set_row_range(/*offset=*/10, /*limit=*/-1);

    ssi.consume_row_offset(-1);
    EXPECT_EQ(ssi.get_row_offset(), 10);
    ssi.consume_row_offset(std::numeric_limits<int>::min());
    EXPECT_EQ(ssi.get_row_offset(), 10);

    ssi.consume_row_offset(4);
    EXPECT_EQ(ssi.get_row_offset(), 6);
    ssi.consume_row_offset(6);
    EXPECT_EQ(ssi.get_row_offset(), 0);
    ssi.consume_row_offset(1);
    EXPECT_EQ(ssi.get_row_offset(), 0);
}

class TsFileReaderTest : public ::testing::Test {
   protected:
    void SetUp() override {
        tsfile_writer_ = new TsFileWriter();
        libtsfile_init();
        file_name_ = std::string("tsfile_writer_test_") +
                     generate_random_string(10) + std::string(".tsfile");
        remove(file_name_.c_str());
        int flags = O_WRONLY | O_CREAT | O_TRUNC;
#ifdef _WIN32
        flags |= O_BINARY;
#endif
        mode_t mode = 0666;
        // Without an open writer the body below crashes instead of reporting.
        ASSERT_EQ(tsfile_writer_->open(file_name_, flags, mode), common::E_OK);
    }

    void TearDown() override {
        delete tsfile_writer_;
        remove(file_name_.c_str());
        libtsfile_destroy();
    }

    std::string file_name_;
    TsFileWriter* tsfile_writer_ = nullptr;

   public:
    static std::string generate_random_string(int length) {
        // Seed from random_device, not the clock: cases of one suite run as
        // separate processes in a shared directory (ctest --parallel), and a
        // time-seeded generator can hand two of them the same name, leaving
        // one open() to fail with E_ALREADY_EXIST.
        std::random_device rd;
        std::mt19937 gen(rd());
        std::uniform_int_distribution<> dis(0, 61);

        const std::string chars =
            "0123456789"
            "abcdefghijklmnopqrstuvwxyz"
            "ABCDEFGHIJKLMNOPQRSTUVWXYZ";

        std::string random_string;

        for (int i = 0; i < length; ++i) {
            random_string += chars[dis(gen)];
        }

        // CTest runs test cases in parallel processes, and two of them can
        // seed the generator in the same clock tick.  Without a per-process
        // unique suffix one process can remove the file another is using,
        // which surfaced as E_ALREADY_EXIST from TsFileWriter::open.
#ifdef _WIN32
        const auto process_id = static_cast<uint64_t>(_getpid());
#else
        const auto process_id = static_cast<uint64_t>(getpid());
#endif
        static std::atomic<uint64_t> counter{0};
        random_string += "_" + std::to_string(process_id) + "_" +
                         std::to_string(counter.fetch_add(1));
        return random_string;
    }

    static std::string field_to_string(storage::Field* value) {
        if (value->type_ == common::TEXT) {
            return std::string(value->value_.sval_);
        } else {
            std::stringstream ss;
            switch (value->type_) {
                case common::BOOLEAN:
                    ss << (value->value_.bval_ ? "true" : "false");
                    break;
                case common::INT32:
                    ss << value->value_.ival_;
                    break;
                case common::INT64:
                    ss << value->value_.lval_;
                    break;
                case common::FLOAT:
                    ss << value->value_.fval_;
                    break;
                case common::DOUBLE:
                    ss << value->value_.dval_;
                    break;
                case common::NULL_TYPE:
                    ss << "NULL";
                    break;
                default:
                    ASSERT(false);
                    break;
            }
            return ss.str();
        }
    }
};

namespace {

class InMemoryRandomAccessReadFile : public RandomAccessReadFile {
   public:
    explicit InMemoryRandomAccessReadFile(std::vector<char> bytes)
        : bytes_(std::move(bytes)), opened_(true), name_("memory://test") {}

    bool is_opened() const override { return opened_; }

    int64_t file_size() const override {
        return static_cast<int64_t>(bytes_.size());
    }

    const std::string& file_path() const override { return name_; }

    int generation(uint64_t& size, uint64_t& fingerprint) const override {
        if (!opened_) {
            return E_FILE_READ_ERR;
        }
        size = bytes_.size();
        fingerprint = 0;
        return E_OK;
    }

    int read(int64_t offset, char* buffer, int32_t size,
             int32_t& read_size) override {
        read_size = 0;
        if (!opened_ || offset < 0 || size < 0 ||
            (buffer == nullptr && size > 0)) {
            return E_INVALID_ARG;
        }
        if (size == 0 || static_cast<size_t>(offset) >= bytes_.size()) {
            return E_OK;
        }
        const size_t available = bytes_.size() - static_cast<size_t>(offset);
        read_size = static_cast<int32_t>(
            std::min(available, static_cast<size_t>(size)));
        std::memcpy(buffer, bytes_.data() + offset,
                    static_cast<size_t>(read_size));
        return E_OK;
    }

    void close() override { opened_ = false; }

   private:
    std::vector<char> bytes_;
    bool opened_;
    std::string name_;
};

class ShortMetadataReadFile : public InMemoryRandomAccessReadFile {
   public:
    explicit ShortMetadataReadFile(const std::vector<char>& bytes)
        : InMemoryRandomAccessReadFile(bytes) {}

    int read(int64_t offset, char* buffer, int32_t size,
             int32_t& read_size) override {
        int ret =
            InMemoryRandomAccessReadFile::read(offset, buffer, size, read_size);
        if (ret == E_OK && offset >= metadata_offset &&
            ++read_count == short_read_at && read_size > 0) {
            // Keep the entire buffer initialized with valid bytes so a missing
            // length check fails deterministically instead of crashing in the
            // parser. Only the reported prefix is valid under the read
            // contract.
            read_size = report_zero ? 0 : read_size - 1;
        }
        return ret;
    }

    int read_count = 0;
    int short_read_at = -1;
    bool report_zero = false;
    int64_t metadata_offset = 0;
};

}  // namespace

class MetadataReadLengthTest : public TsFileReaderTest,
                               public ::testing::WithParamInterface<int> {
   protected:
    void SetUp() override {
        TsFileReaderTest::SetUp();
        saved_index_degree_ = g_config_value_.max_degree_of_index_node_;
        ASSERT_EQ(set_max_degree_of_index_node(2), E_OK);
    }

    void TearDown() override {
        set_max_degree_of_index_node(saved_index_degree_);
        TsFileReaderTest::TearDown();
    }

    uint32_t saved_index_degree_ = 0;
};

TEST_P(MetadataReadLengthTest, RejectsIncompleteRangesBeforeParsing) {
    for (const bool aligned : {false, true}) {
        const std::string device = aligned ? "root.aligned" : "root.unaligned";
        TsRecord record(100, device);
        std::vector<MeasurementSchema*> schemas;
        for (int column = 0; column < GetParam(); ++column) {
            const std::string name = "value" + std::to_string(column);
            schemas.push_back(
                new MeasurementSchema(name, INT32, PLAIN, UNCOMPRESSED));
            record.add_point(name, static_cast<int32_t>(42));
        }
        ASSERT_EQ(
            aligned
                ? tsfile_writer_->register_aligned_timeseries(device, schemas)
                : tsfile_writer_->register_timeseries(device, schemas),
            E_OK);
        ASSERT_EQ(aligned ? tsfile_writer_->write_record_aligned(record)
                          : tsfile_writer_->write_record(record),
                  E_OK);
    }
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);
    std::ifstream input(file_name_, std::ios::binary);
    ASSERT_TRUE(input.is_open());
    const std::vector<char> bytes((std::istreambuf_iterator<char>(input)),
                                  std::istreambuf_iterator<char>());

    for (const bool aligned : {false, true}) {
        auto device = std::make_shared<StringArrayDeviceID>(
            aligned ? "root.aligned" : "root.unaligned");
        // Exercise the public metadata entry points, including both single
        // series (cached node) and aligned multi-series allocation.
        for (const std::string operation :
             {"device_node", "by_offset", "all_series", "selected_series",
              "single_scan", "multi_scan"}) {
            if (!aligned && operation == "multi_scan") continue;
            int metadata_reads = 0;
            for (int fail_at = 0; fail_at <= metadata_reads; ++fail_at) {
                for (const bool report_zero : {false, true}) {
                    SCOPED_TRACE(::testing::Message()
                                 << "aligned=" << aligned << " operation="
                                 << operation << " read=" << fail_at
                                 << " zero=" << report_zero);
                    ShortMetadataReadFile source(bytes);
                    TsFileIOReader reader;
                    ASSERT_EQ(reader.init(&source), E_OK);
                    TsFileMeta* meta = nullptr;
                    ASSERT_EQ(reader.get_tsfile_meta(meta), E_OK);
                    std::shared_ptr<IMetaIndexEntry> entry;
                    int64_t end_offset = 0;
                    ASSERT_EQ(reader.load_device_index_entry(
                                  std::make_shared<DeviceIDComparable>(device),
                                  entry, end_offset),
                              E_OK);
                    source.read_count = 0;
                    source.metadata_offset = meta->meta_offset_;
                    source.short_read_at = fail_at;
                    source.report_zero = report_zero;
                    PageArena pa;
                    pa.init(512, MOD_TSFILE_READER);
                    std::vector<ITimeseriesIndex*> indexes;
                    int ret = E_OK;
                    if (operation == "device_node") {
                        MetaIndexNode* node = nullptr;
                        ret = reader.read_device_meta_index(
                            entry->get_offset(), end_offset, pa, node, true);
                        if (node != nullptr) node->~MetaIndexNode();
                    } else if (operation == "by_offset") {
                        ret = reader.get_device_timeseries_meta_by_offset(
                            entry->get_offset(), end_offset, indexes, pa);
                    } else if (operation == "all_series") {
                        ret =
                            reader
                                .get_device_timeseries_meta_without_chunk_meta(
                                    device, indexes, pa);
                    } else if (operation == "selected_series") {
                        indexes.resize(1, nullptr);
                        ret = reader.get_timeseries_indexes(device, {"value0"},
                                                            indexes, pa);
                    } else {
                        TsFileSeriesScanIterator* ssi = nullptr;
                        ret = operation == "single_scan"
                                  ? reader.alloc_ssi(device, "value0", ssi, pa)
                                  : reader.alloc_multi_ssi(device, {"value0"},
                                                           ssi, pa);
                        reader.revert_ssi(ssi);
                    }
                    if (fail_at == 0) {
                        ASSERT_EQ(ret, E_OK);
                        metadata_reads = source.read_count;
                        ASSERT_GT(metadata_reads, 0);
                    } else {
                        EXPECT_EQ(ret, E_FILE_READ_ERR);
                        EXPECT_EQ(source.read_count, fail_at);
                    }
                }
            }
        }
    }
}

// One column keeps the measurement root a leaf; five columns force internal
// nodes and exercise recursive traversal and aligned time-index descent.
INSTANTIATE_TEST_SUITE_P(LeafAndInternalIndexes, MetadataReadLengthTest,
                         ::testing::Values(1, 5));

class DeviceIndexReadTest : public TsFileReaderTest {
   protected:
    void SetUp() override {
        TsFileReaderTest::SetUp();
        saved_index_degree_ = g_config_value_.max_degree_of_index_node_;
        ASSERT_EQ(set_max_degree_of_index_node(2), E_OK);
        // Five devices force an internal device index, not just measurement
        // indexes within one device.
        for (int i = 0; i < 5; ++i) {
            const std::string device = "root.sg.d" + std::to_string(i);
            ASSERT_EQ(tsfile_writer_->register_timeseries(
                          device, MeasurementSchema("value", INT32, PLAIN,
                                                    UNCOMPRESSED)),
                      E_OK);
            TsRecord record(100, device);
            record.add_point("value", static_cast<int32_t>(42));
            ASSERT_EQ(tsfile_writer_->write_record(record), E_OK);
        }
        ASSERT_EQ(tsfile_writer_->flush(), E_OK);
        ASSERT_EQ(tsfile_writer_->close(), E_OK);
        std::ifstream input(file_name_, std::ios::binary);
        ASSERT_TRUE(input.is_open());
        bytes_.assign(std::istreambuf_iterator<char>(input),
                      std::istreambuf_iterator<char>());
    }

    void TearDown() override {
        set_max_degree_of_index_node(saved_index_degree_);
        TsFileReaderTest::TearDown();
        std::remove(file_name_.c_str());
    }

    void open_reader(TsFileReader& reader, ShortMetadataReadFile*& source) {
        source = new ShortMetadataReadFile(bytes_);
        ASSERT_EQ(reader.open(std::unique_ptr<RandomAccessReadFile>(source)),
                  E_OK);
        // Warm the file footer so subsequent reads start at the device index.
        std::vector<std::shared_ptr<IDeviceID>> devices;
        ASSERT_EQ(reader.get_all_devices(devices), E_OK);
        ASSERT_EQ(devices.size(), 5u);
        source->read_count = 0;
    }

    uint32_t saved_index_degree_ = 0;
    std::vector<char> bytes_;
};

TEST_F(DeviceIndexReadTest, MissingMeasurementRequiresACompleteIndexScan) {
    const auto device = std::make_shared<StringArrayDeviceID>("root.sg.d0");
    InMemoryRandomAccessReadFile source(bytes_);
    TsFileIOReader reader;
    ASSERT_EQ(reader.init(&source), E_OK);
    TsFileMeta* meta = nullptr;
    ASSERT_EQ(reader.get_tsfile_meta(meta), E_OK);
    PageArena arena;
    arena.init(512, MOD_TSFILE_READER);

    // "z" sorts after the only measurement ("value"), so finding it absent
    // requires scanning the entire leaf.
    std::vector<ITimeseriesIndex*> indexes(1, nullptr);
    ASSERT_EQ(reader.get_timeseries_indexes(device, {"z"}, indexes, arena),
              E_OK);
    EXPECT_EQ(indexes[0], nullptr);

    std::shared_ptr<IMetaIndexEntry> device_entry;
    int64_t node_end = 0;
    ASSERT_EQ(reader.load_device_index_entry(
                  std::make_shared<DeviceIDComparable>(device), device_entry,
                  node_end),
              E_OK);
    const int64_t node_start = device_entry->get_offset();
    MetaIndexNode* raw_node = nullptr;
    ASSERT_EQ(reader.read_device_meta_index(node_start, node_end, arena,
                                            raw_node, /*leaf=*/true),
              E_OK);
    std::shared_ptr<MetaIndexNode> node(raw_node, MetaIndexNode::self_deleter);
    // Shorten the indexed range by one byte. The file still supplies every
    // requested byte, so the partial read comes from parsing the last entry.
    --node->end_offset_;
    ByteStream encoded(ByteStream::DEFAULT_PAGE_SIZE, MOD_DEFAULT);
    ASSERT_EQ(node->serialize_to(encoded), E_OK);
    ASSERT_EQ(encoded.total_size(), node_end - node_start);
    uint32_t copied = 0;
    ASSERT_EQ(encoded.read_buf(bytes_.data() + node_start, encoded.total_size(),
                               copied),
              E_OK);

    InMemoryRandomAccessReadFile partial_source(bytes_);
    TsFileIOReader partial_reader;
    ASSERT_EQ(partial_reader.init(&partial_source), E_OK);
    ASSERT_EQ(partial_reader.get_tsfile_meta(meta), E_OK);
    EXPECT_EQ(
        partial_reader.get_timeseries_indexes(device, {"z"}, indexes, arena),
        E_PARTIAL_READ);
}

TEST_F(DeviceIndexReadTest, MetadataEnumerationRejectsShortDeviceIndex) {
    for (int fail_at : {0, 1, 2}) {
        for (bool report_zero : {false, true}) {
            SCOPED_TRACE(::testing::Message() << fail_at << ":" << report_zero);
            TsFileReader reader;
            ShortMetadataReadFile* source = nullptr;
            ASSERT_NO_FATAL_FAILURE(open_reader(reader, source));
            source->short_read_at = fail_at;
            source->report_zero = report_zero;
            auto metadata = reader.get_timeseries_metadata();
            if (fail_at == 0) {
                ASSERT_EQ(metadata.size(), 5u);
            } else {
                // This legacy map-returning API has no error-code output, but
                // must stop before parsing a short node or returning metadata.
                EXPECT_TRUE(metadata.empty());
                EXPECT_EQ(source->read_count, fail_at);
            }
        }
    }
}

TEST_F(DeviceIndexReadTest, TreeTableQueryPropagatesDeviceAndSchemaReadErrors) {
    for (const auto& measurements :
         {std::vector<std::string>{}, std::vector<std::string>{"value"}}) {
        for (bool fail_schema : {false, true}) {
            for (bool report_zero : {false, true}) {
                SCOPED_TRACE(::testing::Message()
                             << measurements.size() << ":" << fail_schema << ":"
                             << report_zero);
                TsFileReader reader;
                ShortMetadataReadFile* source = nullptr;
                ASSERT_NO_FATAL_FAILURE(open_reader(reader, source));
                std::vector<std::shared_ptr<IDeviceID>> devices;
                ASSERT_EQ(reader.get_all_devices(devices), E_OK);
                const int device_reads = source->read_count;
                ASSERT_GT(device_reads, 0);
                source->read_count = 0;
                source->short_read_at = fail_schema ? device_reads + 1 : 1;
                source->report_zero = report_zero;
                ResultSet* result = nullptr;
                EXPECT_EQ(
                    reader.query_table_on_tree(measurements, 0, 200, result),
                    E_FILE_READ_ERR);
                EXPECT_EQ(source->read_count, source->short_read_at);
                if (result != nullptr) reader.destroy_query_data_set(result);
            }
        }
    }
}

TEST_F(TsFileReaderTest, ReadsThroughRandomAccessReadFile) {
    const std::string device = "root.sg.device";
    const std::string measurement = "temperature";
    ASSERT_EQ(tsfile_writer_->register_timeseries(
                  device, MeasurementSchema(measurement, TSDataType::INT32,
                                            TSEncoding::PLAIN,
                                            CompressionType::UNCOMPRESSED)),
              E_OK);
    TsRecord record(100, device);
    record.add_point(measurement, static_cast<int32_t>(42));
    ASSERT_EQ(tsfile_writer_->write_record(record), E_OK);
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    std::ifstream input(file_name_, std::ios::binary);
    ASSERT_TRUE(input.is_open());
    std::vector<char> bytes((std::istreambuf_iterator<char>(input)),
                            std::istreambuf_iterator<char>());
    ASSERT_FALSE(bytes.empty());

    std::unique_ptr<RandomAccessReadFile> source(
        new InMemoryRandomAccessReadFile(std::move(bytes)));
    TsFileReader reader;
    ASSERT_EQ(reader.open(std::move(source)), E_OK);
    EXPECT_EQ(reader.get_file_version(),
              static_cast<unsigned char>(VERSION_NUM_BYTE));

    std::vector<std::string> paths = {device + "." + measurement};
    ResultSet* result = nullptr;
    ASSERT_EQ(reader.query(paths, 0, 200, result), E_OK);
    ASSERT_NE(result, nullptr);
    bool has_next = false;
    ASSERT_EQ(result->next(has_next), E_OK);
    ASSERT_TRUE(has_next);
    EXPECT_EQ(result->get_value<int32_t>(2), 42);
    ASSERT_EQ(result->next(has_next), E_OK);
    EXPECT_FALSE(has_next);

    reader.destroy_query_data_set(result);
    reader.close();
}

TEST_F(TsFileReaderTest, DeviceNodeCacheIsBoundedAndReloadsEvictedDevices) {
    const size_t capacity = TsFileIOReader::TEST_device_node_cache_capacity();
    const size_t device_count = capacity + 8;
    const std::string measurement = "value";

    for (size_t i = 0; i < device_count; ++i) {
        const std::string device = "root.cache.d" + std::to_string(i);
        ASSERT_EQ(tsfile_writer_->register_timeseries(
                      device, MeasurementSchema(measurement, INT32, PLAIN,
                                                UNCOMPRESSED)),
                  E_OK);
        TsRecord record(static_cast<int64_t>(i), device);
        record.add_point(measurement, static_cast<int32_t>(i));
        ASSERT_EQ(tsfile_writer_->write_record(record), E_OK);
    }
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    TsFileIOReader io_reader;
    ASSERT_EQ(io_reader.init(file_name_), E_OK);
    PageArena pa;
    pa.init(512, MOD_TSFILE_READER);

    auto load_device = [&](size_t i) {
        const std::string device = "root.cache.d" + std::to_string(i);
        auto device_id = std::make_shared<StringArrayDeviceID>(device);
        TsFileSeriesScanIterator* ssi = nullptr;
        ASSERT_EQ(io_reader.alloc_ssi(device_id, measurement, ssi, pa), E_OK);
        ASSERT_NE(ssi, nullptr);
        io_reader.revert_ssi(ssi);
        pa.reset();
        EXPECT_LE(io_reader.TEST_device_node_cache_size(), capacity);
    };

    for (size_t i = 0; i < capacity; ++i) {
        load_device(i);
    }
    ASSERT_EQ(io_reader.TEST_device_node_cache_size(), capacity);
#ifdef ENABLE_MEM_STAT
    const int64_t memory_at_capacity = io_reader.TEST_reader_memory_bytes();
    ASSERT_GT(memory_at_capacity, 0);
#endif

    // Filling beyond capacity must evict old nodes and reclaim their per-entry
    // arenas rather than retaining more reader metadata memory.
    for (size_t i = capacity; i < device_count; ++i) {
        load_device(i);
    }
    EXPECT_EQ(io_reader.TEST_device_node_cache_size(), capacity);
#ifdef ENABLE_MEM_STAT
    EXPECT_EQ(io_reader.TEST_reader_memory_bytes(), memory_at_capacity);
#endif

    // d0 was the least-recently-used entry and has been evicted. Loading it
    // again must still work, evict another entry, and keep memory flat.
    load_device(0);
    EXPECT_EQ(io_reader.TEST_device_node_cache_size(), capacity);
#ifdef ENABLE_MEM_STAT
    EXPECT_EQ(io_reader.TEST_reader_memory_bytes(), memory_at_capacity);
#endif
}

class HotDeviceMetadataTest : public TsFileReaderTest,
                              public ::testing::WithParamInterface<bool> {
   protected:
    void SetUp() override {
        TsFileReaderTest::SetUp();
        saved_degree_ = g_config_value_.max_degree_of_index_node_;
        ASSERT_EQ(set_max_degree_of_index_node(2), E_OK);
    }
    void TearDown() override {
        set_max_degree_of_index_node(saved_degree_);
        TsFileReaderTest::TearDown();
    }
    uint32_t saved_degree_ = 0;
};

TEST_P(HotDeviceMetadataTest, RepeatedLookupsDoNotGrowRetainedArenas) {
    const std::string device = "root.followup.d0";
    const int measurements = GetParam() ? 12 : 1;
    for (int i = 0; i < measurements; ++i) {
        const std::string measurement = "value" + std::to_string(i);
        ASSERT_EQ(tsfile_writer_->register_timeseries(
                      device, MeasurementSchema(measurement, INT32, PLAIN,
                                                UNCOMPRESSED)),
                  E_OK);
        TsRecord record(1, device);
        record.add_point(measurement, int32_t(42 + i));
        ASSERT_EQ(tsfile_writer_->write_record(record), E_OK);
    }
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    TsFileIOReader reader;
    ASSERT_EQ(reader.init(file_name_), E_OK);
    auto id = std::make_shared<StringArrayDeviceID>(device);
    PageArena query_pa;
    query_pa.init(512, MOD_TSFILE_READER);
    auto load = [&]() {
        TsFileSeriesScanIterator* ssi = nullptr;
        int ret = reader.alloc_ssi(id, "value0", ssi, query_pa);
        if (ssi != nullptr) reader.revert_ssi(ssi);
        query_pa.reset();
        return ret;
    };
    ASSERT_EQ(load(), E_OK);
#ifdef ENABLE_MEM_STAT
    const int64_t before = reader.TEST_reader_memory_bytes();
#endif
    for (int i = 0; i < 10000; ++i) ASSERT_EQ(load(), E_OK);
    EXPECT_EQ(reader.TEST_device_node_cache_size(), 1u);
#ifdef ENABLE_MEM_STAT
    EXPECT_EQ(reader.TEST_reader_memory_bytes(), before);
#endif
}

INSTANTIATE_TEST_SUITE_P(IndexDepth, HotDeviceMetadataTest,
                         ::testing::Values(false, true));

TEST_F(TsFileReaderTest, ActiveIteratorSurvivesDeviceCacheEviction) {
    const size_t capacity = TsFileIOReader::TEST_device_node_cache_capacity();
    for (size_t i = 0; i <= capacity; ++i) {
        const std::string device = "root.eviction.d" + std::to_string(i);
        ASSERT_EQ(
            tsfile_writer_->register_timeseries(
                device, MeasurementSchema("value", INT32, PLAIN, UNCOMPRESSED)),
            E_OK);
        TsRecord record(1, device);
        record.add_point("value", int32_t(42));
        ASSERT_EQ(tsfile_writer_->write_record(record), E_OK);
    }
    ASSERT_EQ(tsfile_writer_->close(), E_OK);
    TsFileIOReader reader;
    ASSERT_EQ(reader.init(file_name_), E_OK);
    PageArena active_pa;
    active_pa.init(512, MOD_TSFILE_READER);
    TsFileSeriesScanIterator* active = nullptr;
    ASSERT_EQ(reader.alloc_ssi(
                  std::make_shared<StringArrayDeviceID>("root.eviction.d0"),
                  "value", active, active_pa),
              E_OK);
    ASSERT_NE(active, nullptr);
    PageArena transient_pa;
    transient_pa.init(512, MOD_TSFILE_READER);
    for (size_t i = 1; i <= capacity; ++i) {
        TsFileSeriesScanIterator* transient = nullptr;
        ASSERT_EQ(reader.alloc_ssi(std::make_shared<StringArrayDeviceID>(
                                       "root.eviction.d" + std::to_string(i)),
                                   "value", transient, transient_pa),
                  E_OK);
        reader.revert_ssi(transient);
        transient_pa.reset();
    }
    EXPECT_EQ(reader.TEST_device_node_cache_size(), capacity);
    TsBlock* block = nullptr;
    ASSERT_EQ(active->get_next(block, true), E_OK);
    ASSERT_NE(block, nullptr);
    ASSERT_EQ(block->get_row_count(), 1u);
    {
        ColIterator time(0, block);
        ColIterator value(1, block);
        uint32_t len = 0;
        EXPECT_EQ(*reinterpret_cast<int64_t*>(time.read(&len)), 1);
        EXPECT_EQ(*reinterpret_cast<int32_t*>(value.read(&len)), 42);
    }
    active->revert_tsblock();
    reader.revert_ssi(active);
}

TEST_F(TsFileReaderTest, ResultSetMetadata) {
    std::string device_path = "device1";
    std::string measurement_name = "temperature";
    common::TSDataType data_type = common::TSDataType::INT32;
    common::TSEncoding encoding = common::TSEncoding::PLAIN;
    common::CompressionType compression_type =
        common::CompressionType::UNCOMPRESSED;
    tsfile_writer_->register_timeseries(
        device_path, storage::MeasurementSchema(measurement_name, data_type,
                                                encoding, compression_type));

    for (int i = 0; i < 50000; ++i) {
        TsRecord record(1622505600000 + i * 1000, device_path);
        record.add_point(measurement_name, (int32_t)i);
        ASSERT_EQ(tsfile_writer_->write_record(record), E_OK);
        ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    }
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    std::vector<std::string> select_list = {"device1.temperature"};

    storage::TsFileReader reader;
    int ret = reader.open(file_name_);
    ASSERT_EQ(ret, common::E_OK);
    storage::ResultSet* tmp_qds = nullptr;

    ret = reader.query(select_list, 1622505600000, 1622505600000 + 50000 * 1000,
                       tmp_qds);
    auto* qds = (QDSWithoutTimeGenerator*)tmp_qds;

    std::shared_ptr<ResultSetMetadata> result_set_metadata =
        qds->get_metadata();
    ASSERT_EQ(result_set_metadata->get_column_type(1), INT64);
    ASSERT_EQ(result_set_metadata->get_column_name(1), "time");
    ASSERT_EQ(result_set_metadata->get_column_type(2), data_type);
    ASSERT_EQ(result_set_metadata->get_column_name(2),
              device_path + "." + measurement_name);
    reader.destroy_query_data_set(qds);
    reader.close();
}

TEST_F(TsFileReaderTest, GetAllDevice) {
    std::string measurement_name = "temperature";
    common::TSDataType data_type = common::TSDataType::INT32;
    common::TSEncoding encoding = common::TSEncoding::PLAIN;
    common::CompressionType compression_type =
        common::CompressionType::UNCOMPRESSED;

    for (size_t i = 0; i < 1024; i++) {
        tsfile_writer_->register_timeseries(
            "device.ln" + std::to_string(i),
            storage::MeasurementSchema(measurement_name, data_type, encoding,
                                       compression_type));
    }

    for (size_t i = 0; i < 1024; i++) {
        TsRecord record(1622505600000, "device.ln" + std::to_string(i));
        record.add_point(measurement_name, (int32_t)0);
        ASSERT_EQ(tsfile_writer_->write_record(record), E_OK);
    }
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    storage::TsFileReader reader;
    int ret = reader.open(file_name_);
    ASSERT_EQ(ret, common::E_OK);
    auto devices = reader.get_all_devices("device");
    ASSERT_EQ(devices.size(), 1024);
    std::vector<std::shared_ptr<IDeviceID>> devices_name_expected;
    for (size_t i = 0; i < 1024; i++) {
        devices_name_expected.push_back(std::make_shared<StringArrayDeviceID>(
            "device.ln" + std::to_string(i)));
    }
    std::sort(devices_name_expected.begin(), devices_name_expected.end(),
              [](const std::shared_ptr<IDeviceID>& left_str,
                 const std::shared_ptr<IDeviceID>& right_str) {
                  return left_str->operator<(*right_str);
              });

    for (size_t i = 0; i < devices.size(); i++) {
        ASSERT_TRUE(devices[i]->operator==(*devices_name_expected[i]));
    }
}

TEST_F(TsFileReaderTest, GetTimeseriesSchema) {
    std::vector<std::string> device_path = {"device.ln1", "device.ln2 "};
    std::vector<std::string> measurement_name = {"temperature", "humidity"};
    common::TSDataType data_type = common::TSDataType::INT32;
    common::TSEncoding encoding = common::TSEncoding::PLAIN;
    common::CompressionType compression_type =
        common::CompressionType::UNCOMPRESSED;
    tsfile_writer_->register_timeseries(
        device_path[0],
        storage::MeasurementSchema(measurement_name[0], data_type, encoding,
                                   compression_type));
    tsfile_writer_->register_timeseries(
        device_path[1],
        storage::MeasurementSchema(measurement_name[1], data_type, encoding,
                                   compression_type));
    TsRecord record_0(1622505600000, device_path[0]);
    record_0.add_point(measurement_name[0], (int32_t)0);
    TsRecord record_1(1622505600000, device_path[1]);
    record_1.add_point(measurement_name[1], (int32_t)1);
    ASSERT_EQ(tsfile_writer_->write_record(record_0), E_OK);
    ASSERT_EQ(tsfile_writer_->write_record(record_1), E_OK);
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    storage::TsFileReader reader;
    int ret = reader.open(file_name_);
    ASSERT_EQ(ret, common::E_OK);
    std::vector<MeasurementSchema> measurement_schemas;
    reader.get_timeseries_schema(
        std::make_shared<StringArrayDeviceID>(device_path[0]),
        measurement_schemas);
    ASSERT_EQ(measurement_schemas[0].measurement_name_, measurement_name[0]);
    ASSERT_EQ(measurement_schemas[0].data_type_, TSDataType::INT32);

    reader.get_timeseries_schema(
        std::make_shared<StringArrayDeviceID>(device_path[1]),
        measurement_schemas);
    ASSERT_EQ(measurement_schemas[1].measurement_name_, measurement_name[1]);
    ASSERT_EQ(measurement_schemas[1].data_type_, TSDataType::INT32);

    std::vector<std::shared_ptr<IDeviceID>> one_device = {
        std::make_shared<StringArrayDeviceID>(device_path[0])};
    auto one_meta = reader.get_timeseries_metadata(one_device);
    ASSERT_EQ(one_meta.size(), 1u);
    auto timeseries_list = one_meta.begin()->second;
    ASSERT_EQ(timeseries_list.size(), 1u);
    ASSERT_EQ(timeseries_list[0]->get_measurement_name().to_std_string(),
              measurement_name[0]);
    ASSERT_EQ(timeseries_list[0]->get_statistic()->start_time_, 1622505600000);
    ASSERT_EQ(timeseries_list[0]->get_statistic()->end_time_, 1622505600000);
    ASSERT_EQ(timeseries_list[0]->get_statistic()->count_, 1);

    auto device_timeseries_map = reader.get_timeseries_metadata();
    ASSERT_EQ(device_timeseries_map.size(), 2u);
    auto device_timeseries_1 = device_timeseries_map.at(
        std::make_shared<StringArrayDeviceID>(device_path[1]));
    ASSERT_EQ(device_timeseries_1.size(), 1u);
    ASSERT_EQ(device_timeseries_1[0]->get_measurement_name().to_std_string(),
              measurement_name[1]);
    ASSERT_EQ(device_timeseries_1[0]->get_statistic()->start_time_,
              1622505600000);
    ASSERT_EQ(device_timeseries_1[0]->get_statistic()->end_time_,
              1622505600000);
    ASSERT_EQ(device_timeseries_1[0]->get_statistic()->count_, 1);
    reader.close();
}

TEST_F(TsFileReaderTest, GetTimeseriesSchemaUsesLastChunkCodec) {
    const std::string path = std::string("tsfile_last_chunk_codec_") +
                             generate_random_string(10) + ".tsfile";
    remove(path.c_str());

    WriteFile write_file;
    const int flags = O_WRONLY | O_CREAT | O_TRUNC;
    ASSERT_EQ(write_file.create(path, flags, 0666), E_OK);

    TsFileIOWriter io_writer;
    ASSERT_EQ(io_writer.init(&write_file), E_OK);
    ASSERT_EQ(io_writer.start_file(), E_OK);

    const std::string device_name = "root.codec.last_chunk";
    const std::string measurement_name = "value";
    auto device_id = std::make_shared<StringArrayDeviceID>(device_name);

    ASSERT_EQ(io_writer.start_flush_chunk_group(device_id, false), E_OK);
    ChunkWriter first_chunk;
    ASSERT_EQ(first_chunk.init(measurement_name, INT32, PLAIN, UNCOMPRESSED),
              E_OK);
    ASSERT_EQ(first_chunk.write(1, static_cast<int32_t>(1)), E_OK);
    ASSERT_EQ(first_chunk.end_encode_chunk(), E_OK);
    std::string first_name = measurement_name;
    ASSERT_EQ(io_writer.start_flush_chunk(
                  first_chunk.get_chunk_data(), first_name, INT32, PLAIN,
                  UNCOMPRESSED, first_chunk.num_of_pages()),
              E_OK);
    ASSERT_EQ(io_writer.flush_chunk(first_chunk.get_chunk_data()), E_OK);
    ASSERT_EQ(io_writer.end_flush_chunk(first_chunk.get_chunk_statistic()),
              E_OK);
    ASSERT_EQ(io_writer.end_flush_chunk_group(false), E_OK);

    // The second chunk deliberately uses a different encoding. The reader
    // must report this final chunk's codec, matching Java's implementation.
    ASSERT_EQ(io_writer.start_flush_chunk_group(device_id, false), E_OK);
    ChunkWriter last_chunk;
    ASSERT_EQ(last_chunk.init(measurement_name, INT32, TS_2DIFF, UNCOMPRESSED),
              E_OK);
    ASSERT_EQ(last_chunk.write(2, static_cast<int32_t>(2)), E_OK);
    ASSERT_EQ(last_chunk.end_encode_chunk(), E_OK);
    std::string last_name = measurement_name;
    ASSERT_EQ(io_writer.start_flush_chunk(
                  last_chunk.get_chunk_data(), last_name, INT32, TS_2DIFF,
                  UNCOMPRESSED, last_chunk.num_of_pages()),
              E_OK);
    ASSERT_EQ(io_writer.flush_chunk(last_chunk.get_chunk_data()), E_OK);
    ASSERT_EQ(io_writer.end_flush_chunk(last_chunk.get_chunk_statistic()),
              E_OK);
    ASSERT_EQ(io_writer.end_flush_chunk_group(false), E_OK);
    ASSERT_EQ(io_writer.end_file(), E_OK);

    TsFileReader reader;
    ASSERT_EQ(reader.open(path), E_OK);
    std::vector<MeasurementSchema> schemas;
    ASSERT_EQ(reader.get_timeseries_schema(
                  std::make_shared<StringArrayDeviceID>(device_name), schemas),
              E_OK);
    ASSERT_EQ(schemas.size(), 1u);
    ASSERT_EQ(schemas[0].measurement_name_, measurement_name);
    EXPECT_EQ(schemas[0].data_type_, INT32);
    EXPECT_EQ(schemas[0].encoding_, TS_2DIFF);
    EXPECT_EQ(schemas[0].compression_type_, UNCOMPRESSED);
    reader.close();

    // The stored codec must also be read through non-local backends.
    std::ifstream input(path, std::ios::binary);
    ASSERT_TRUE(input.is_open());
    std::vector<char> bytes((std::istreambuf_iterator<char>(input)),
                            std::istreambuf_iterator<char>());
    input.close();
    std::unique_ptr<RandomAccessReadFile> source(
        new InMemoryRandomAccessReadFile(std::move(bytes)));
    ASSERT_EQ(reader.open(std::move(source)), E_OK);
    schemas.clear();
    ASSERT_EQ(reader.get_timeseries_schema(
                  std::make_shared<StringArrayDeviceID>(device_name), schemas),
              E_OK);
    ASSERT_EQ(schemas.size(), 1u);
    EXPECT_EQ(schemas[0].measurement_name_, measurement_name);
    EXPECT_EQ(schemas[0].data_type_, INT32);
    EXPECT_EQ(schemas[0].encoding_, TS_2DIFF);
    EXPECT_EQ(schemas[0].compression_type_, UNCOMPRESSED);
    reader.close();
    remove(path.c_str());
}

TEST_F(TsFileReaderTest, GetTimeseriesMetadataTableModelTypeAndDeviceFilter) {
    std::vector<MeasurementSchema*> measurement_schemas = {
        new MeasurementSchema("deviceid1", TSDataType::STRING),
        new MeasurementSchema("deviceid2", TSDataType::STRING),
        new MeasurementSchema("temperature", TSDataType::FLOAT),
        new MeasurementSchema("pressure", TSDataType::DOUBLE),
        new MeasurementSchema("humidity", TSDataType::INT32)};
    std::vector<ColumnCategory> column_categories = {
        ColumnCategory::TAG, ColumnCategory::TAG, ColumnCategory::FIELD,
        ColumnCategory::FIELD, ColumnCategory::FIELD};
    auto table_schema = std::make_shared<TableSchema>(
        "testtable", measurement_schemas, column_categories);

    ASSERT_EQ(tsfile_writer_->register_table(table_schema), E_OK);

    Tablet tablet(table_schema->get_table_name(),
                  table_schema->get_measurement_names(),
                  table_schema->get_data_types(),
                  table_schema->get_column_categories(), 10);
    for (int row = 0; row < 5; row++) {
        ASSERT_EQ(tablet.add_timestamp(row, row), E_OK);
        ASSERT_EQ(tablet.add_value(row, "deviceid1", "device_a"), E_OK);
        ASSERT_EQ(tablet.add_value(row, "deviceid2", "device_b"), E_OK);
        ASSERT_EQ(tablet.add_value(row, "temperature", static_cast<float>(row)),
                  E_OK);
        ASSERT_EQ(tablet.add_value(row, "pressure", static_cast<double>(row)),
                  E_OK);
        ASSERT_EQ(tablet.add_value(row, "humidity", static_cast<int32_t>(row)),
                  E_OK);
    }
    for (int row = 5; row < 10; row++) {
        ASSERT_EQ(tablet.add_timestamp(row, row), E_OK);
        ASSERT_EQ(tablet.add_value(row, "deviceid1", "device_b"), E_OK);
        ASSERT_EQ(tablet.add_value(row, "deviceid2", "device_a"), E_OK);
        ASSERT_EQ(tablet.add_value(row, "temperature", static_cast<float>(row)),
                  E_OK);
        ASSERT_EQ(tablet.add_value(row, "pressure", static_cast<double>(row)),
                  E_OK);
        ASSERT_EQ(tablet.add_value(row, "humidity", static_cast<int32_t>(row)),
                  E_OK);
    }

    // Append one row whose middle TAG segment is null.
    Tablet null_tag_tablet(table_schema->get_table_name(),
                           table_schema->get_measurement_names(),
                           table_schema->get_data_types(),
                           table_schema->get_column_categories(), 1);
    int64_t null_tag_ts[1] = {10};
    int32_t null_tag_humidity[1] = {10};
    float null_tag_temperature[1] = {10.0F};
    double null_tag_pressure[1] = {10.0};
    // deviceid1 = null
    int32_t id1_offsets[2] = {0, 0};
    uint8_t id1_bitmap[1] = {0x01};  // row0 is null
    // deviceid2 = "device_b"
    int32_t id2_offsets[2] = {0, 8};
    const char id2_data[] = "device_b";
    ASSERT_EQ(null_tag_tablet.set_timestamps(null_tag_ts, 1), E_OK);
    ASSERT_EQ(null_tag_tablet.set_column_string_values(0, id1_offsets, "",
                                                       id1_bitmap, 1),
              E_OK);
    ASSERT_EQ(null_tag_tablet.set_column_string_values(1, id2_offsets, id2_data,
                                                       nullptr, 1),
              E_OK);
    ASSERT_EQ(
        null_tag_tablet.set_column_values(2, null_tag_temperature, nullptr, 1),
        E_OK);
    ASSERT_EQ(
        null_tag_tablet.set_column_values(3, null_tag_pressure, nullptr, 1),
        E_OK);
    ASSERT_EQ(
        null_tag_tablet.set_column_values(4, null_tag_humidity, nullptr, 1),
        E_OK);

    ASSERT_EQ(tsfile_writer_->write_table(tablet), E_OK);
    ASSERT_EQ(tsfile_writer_->write_table(null_tag_tablet), E_OK);
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    storage::TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), common::E_OK);

    auto all_meta = reader.get_timeseries_metadata();
    ASSERT_EQ(all_meta.size(), 3u);

    std::vector<std::string> selected_device_segments = {
        "testtable", "device_a", "device_b"};
    std::vector<std::shared_ptr<IDeviceID>> selected_devices = {
        std::make_shared<StringArrayDeviceID>(selected_device_segments)};
    auto selected_meta = reader.get_timeseries_metadata(selected_devices);
    ASSERT_EQ(selected_meta.size(), 1u);

    auto selected_list = selected_meta.begin()->second;
    std::unordered_map<std::string, TSDataType> type_by_measurement;
    for (const auto& index : selected_list) {
        auto* aligned =
            dynamic_cast<storage::AlignedTimeseriesIndex*>(index.get());
        ASSERT_NE(aligned, nullptr)
            << "filtered metadata must preserve the shared time index";
        ASSERT_NE(aligned->time_ts_idx_, nullptr);
        ASSERT_NE(aligned->time_ts_idx_->get_statistic(), nullptr);
        EXPECT_EQ(aligned->time_ts_idx_->get_statistic()->get_count(), 5);
        type_by_measurement[index->get_measurement_name().to_std_string()] =
            index->get_data_type();
    }
    ASSERT_EQ(type_by_measurement.at("temperature"), TSDataType::FLOAT);
    ASSERT_EQ(type_by_measurement.at("pressure"), TSDataType::DOUBLE);
    ASSERT_EQ(type_by_measurement.at("humidity"), TSDataType::INT32);

    // Query metadata for the device with null middle TAG segment.
    std::vector<std::string*> null_seg_device = {
        new std::string("testtable"), nullptr, new std::string("device_b")};
    std::vector<std::shared_ptr<IDeviceID>> null_seg_devices = {
        std::make_shared<StringArrayDeviceID>(null_seg_device)};
    for (auto* seg : null_seg_device) {
        if (seg != nullptr) {
            delete seg;
        }
    }
    auto null_seg_meta = reader.get_timeseries_metadata(null_seg_devices);
    ASSERT_EQ(null_seg_meta.size(), 1u);
    auto null_seg_list = null_seg_meta.begin()->second;
    ASSERT_EQ(null_seg_list.size(), 3u);
    std::unordered_map<std::string, TSDataType> null_seg_type_by_measurement;
    for (const auto& index : null_seg_list) {
        null_seg_type_by_measurement[index->get_measurement_name()
                                         .to_std_string()] =
            index->get_data_type();
    }
    ASSERT_EQ(null_seg_type_by_measurement.at("temperature"),
              TSDataType::FLOAT);
    ASSERT_EQ(null_seg_type_by_measurement.at("pressure"), TSDataType::DOUBLE);
    ASSERT_EQ(null_seg_type_by_measurement.at("humidity"), TSDataType::INT32);

    reader.close();
}

static const int64_t kLargeFileNumRecords = 300000000;
static const int64_t kLargeFileFlushBatch = 100000;

TEST_F(TsFileReaderTest,
       DISABLED_LargeFileNoEncodingNoCompression_WriteAndRead) {
    std::string device_path = "device1";
    std::string measurement_name = "temperature";
    common::TSDataType data_type = common::TSDataType::INT64;
    common::TSEncoding encoding = common::TSEncoding::PLAIN;
    common::CompressionType compression_type =
        common::CompressionType::UNCOMPRESSED;

    tsfile_writer_->register_timeseries(
        device_path, storage::MeasurementSchema(measurement_name, data_type,
                                                encoding, compression_type));

    const int64_t start_time = 1622505600000LL;
    for (int64_t i = 0; i < kLargeFileNumRecords; ++i) {
        TsRecord record(start_time + i * 1000, device_path);
        record.add_point(measurement_name, static_cast<int64_t>(i));
        ASSERT_EQ(tsfile_writer_->write_record(record), E_OK);
        if ((i + 1) % kLargeFileFlushBatch == 0) {
            ASSERT_EQ(tsfile_writer_->flush(), E_OK);
        }
    }
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    std::vector<std::string> select_list = {"device1.temperature"};
    const int64_t end_time = start_time + (kLargeFileNumRecords - 1) * 1000 + 1;

    storage::TsFileReader reader;
    int ret = reader.open(file_name_);
    ASSERT_EQ(ret, common::E_OK);

    storage::ResultSet* tmp_qds = nullptr;
    ret = reader.query(select_list, start_time, end_time, tmp_qds);
    ASSERT_EQ(ret, common::E_OK);
    ASSERT_NE(tmp_qds, nullptr);

    auto* qds = static_cast<QDSWithoutTimeGenerator*>(tmp_qds);
    std::shared_ptr<ResultSetMetadata> meta = qds->get_metadata();
    ASSERT_NE(meta, nullptr);
    ASSERT_EQ(meta->get_column_type(1), INT64);
    ASSERT_EQ(meta->get_column_type(2), INT64);

    int64_t row_count = 0;
    bool has_next = false;

    while (true) {
        ret = qds->next(has_next);
        ASSERT_EQ(ret, common::E_OK);
        if (!has_next) break;
        row_count++;
    }

    ASSERT_EQ(row_count, kLargeFileNumRecords);

    reader.destroy_query_data_set(qds);
    reader.close();
}

// The multi-value page plan consumes row_offset before value decoding. When
// the offset lands inside a page, the returned TsBlock starts at the first row
// after the offset instead of exposing a residual to the row reader.
TEST_F(TsFileReaderTest, MultiValueAlignedRowOffsetTrimsPartialPage) {
    const std::string device = "root.dev_multi_offset";
    std::vector<MeasurementSchema> schema_vec;
    schema_vec.emplace_back("v0", INT64, PLAIN, UNCOMPRESSED);
    schema_vec.emplace_back("v1", INT64, PLAIN, UNCOMPRESSED);
    {
        std::vector<MeasurementSchema*> reg;
        for (auto& s : schema_vec) reg.push_back(new MeasurementSchema(s));
        ASSERT_EQ(tsfile_writer_->register_aligned_timeseries(device, reg),
                  E_OK);
    }
    const int N = 32;
    Tablet tablet(device,
                  std::make_shared<std::vector<MeasurementSchema>>(schema_vec),
                  N);
    for (int i = 0; i < N; ++i) {
        ASSERT_EQ(tablet.add_timestamp(i, 1000 + i), E_OK);
        ASSERT_EQ(tablet.add_value(i, 0u, static_cast<int64_t>(i)), E_OK);
        ASSERT_EQ(tablet.add_value(i, 1u, static_cast<int64_t>(i * 2)), E_OK);
    }
    ASSERT_EQ(tsfile_writer_->write_tablet_aligned(tablet), E_OK);
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    storage::TsFileIOReader io_reader;
    ASSERT_EQ(io_reader.init(file_name_), E_OK);

    auto device_id = std::make_shared<StringArrayDeviceID>(device);
    std::vector<std::string> measurements = {"v0", "v1"};
    storage::TsFileSeriesScanIterator* ssi = nullptr;
    common::PageArena pa;
    pa.init(512, common::MOD_DEFAULT);
    ASSERT_EQ(io_reader.alloc_multi_ssi(device_id, measurements, ssi, pa,
                                        /*time_filter=*/nullptr),
              E_OK);
    ASSERT_NE(ssi, nullptr);

    ssi->set_row_range(/*offset=*/5, /*limit=*/-1);
    common::TsBlock* block = nullptr;
    EXPECT_EQ(ssi->get_next(block, /*alloc_tsblock=*/true), common::E_OK);
    ASSERT_NE(block, nullptr);
    EXPECT_EQ(block->get_row_count(), static_cast<uint32_t>(N - 5));
    EXPECT_EQ(ssi->get_row_offset(), 0);
    {
        common::ColIterator time_iter(0, block);
        common::ColIterator v0_iter(1, block);
        common::ColIterator v1_iter(2, block);
        uint32_t len = 0;
        EXPECT_EQ(*reinterpret_cast<int64_t*>(time_iter.read(&len)), 1005);
        EXPECT_EQ(*reinterpret_cast<int64_t*>(v0_iter.read(&len)), 5);
        EXPECT_EQ(*reinterpret_cast<int64_t*>(v1_iter.read(&len)), 10);
    }

    if (block != nullptr) {
        ssi->revert_tsblock();
    }
    io_reader.revert_ssi(ssi);
    // RAII handles io_reader teardown — explicit reset() would destroy the
    // tsfile_meta page arena while tsfile_meta_ still holds shared_ptrs into
    // it, then ~TsFileMeta would call self_deleter on freed memory.
}

TEST_F(TsFileReaderTest, MultiValueAlignedRowOffsetSkipsWholePage) {
    struct PagePointGuard {
        explicit PagePointGuard(uint32_t page_points)
            : saved_(common::g_config_value_.page_writer_max_point_num_) {
            common::g_config_value_.page_writer_max_point_num_ = page_points;
        }
        ~PagePointGuard() {
            common::g_config_value_.page_writer_max_point_num_ = saved_;
        }
        uint32_t saved_;
    } page_point_guard(16);

    const std::string device = "root.dev_multi_page_offset";
    std::vector<MeasurementSchema> schema_vec;
    schema_vec.emplace_back("v0", INT64, PLAIN, UNCOMPRESSED);
    schema_vec.emplace_back("v1", INT64, PLAIN, UNCOMPRESSED);
    {
        std::vector<MeasurementSchema*> reg;
        for (auto& s : schema_vec) reg.push_back(new MeasurementSchema(s));
        ASSERT_EQ(tsfile_writer_->register_aligned_timeseries(device, reg),
                  E_OK);
    }

    const int rows_per_page = 16;
    const int N = rows_per_page * 4;
    Tablet tablet(device,
                  std::make_shared<std::vector<MeasurementSchema>>(schema_vec),
                  N);
    for (int i = 0; i < N; ++i) {
        ASSERT_EQ(tablet.add_timestamp(i, static_cast<int64_t>(i)), E_OK);
        ASSERT_EQ(tablet.add_value(i, 0u, static_cast<int64_t>(i)), E_OK);
        ASSERT_EQ(tablet.add_value(i, 1u, static_cast<int64_t>(i * 2)), E_OK);
    }
    ASSERT_EQ(tsfile_writer_->write_tablet_aligned(tablet), E_OK);
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    storage::TsFileIOReader io_reader;
    ASSERT_EQ(io_reader.init(file_name_), E_OK);

    auto device_id = std::make_shared<StringArrayDeviceID>(device);
    std::vector<std::string> measurements = {"v0", "v1"};
    storage::TsFileSeriesScanIterator* ssi = nullptr;
    common::PageArena pa;
    pa.init(512, common::MOD_TSFILE_READER);
    ASSERT_EQ(io_reader.alloc_multi_ssi(device_id, measurements, ssi, pa,
                                        /*time_filter=*/nullptr),
              E_OK);
    ASSERT_NE(ssi, nullptr);

    // The first chunk is preloaded before set_row_range(). The page plan skips
    // page 0 and trims the first four rows from page 1 before value decoding.
    ssi->set_row_range(/*offset=*/20, /*limit=*/-1);
    common::TsBlock* block = nullptr;
    ASSERT_EQ(ssi->get_next(block, /*alloc_tsblock=*/true), common::E_OK);
    ASSERT_NE(block, nullptr);
    ASSERT_EQ(block->get_row_count(), static_cast<uint32_t>(N - 20));
    EXPECT_EQ(ssi->get_row_offset(), 0);

    {
        common::ColIterator time_iter(0, block);
        common::ColIterator v0_iter(1, block);
        common::ColIterator v1_iter(2, block);
        uint32_t len = 0;
        EXPECT_EQ(*reinterpret_cast<int64_t*>(time_iter.read(&len)), 20);
        EXPECT_EQ(*reinterpret_cast<int64_t*>(v0_iter.read(&len)), 20);
        EXPECT_EQ(*reinterpret_cast<int64_t*>(v1_iter.read(&len)), 40);
    }

    ssi->revert_tsblock();
    io_reader.revert_ssi(ssi);
}

TEST_F(TsFileReaderTest, MultiValueAlignedRowOffsetSkipsWholeChunk) {
    const std::string device = "root.dev_multi_chunk_offset";
    std::vector<MeasurementSchema> schema_vec;
    schema_vec.emplace_back("v0", INT64, PLAIN, UNCOMPRESSED);
    schema_vec.emplace_back("v1", INT64, PLAIN, UNCOMPRESSED);
    {
        std::vector<MeasurementSchema*> reg;
        for (auto& s : schema_vec) reg.push_back(new MeasurementSchema(s));
        ASSERT_EQ(tsfile_writer_->register_aligned_timeseries(device, reg),
                  E_OK);
    }

    const int rows_per_chunk = 64;
    const int chunk_count = 4;
    for (int chunk = 0; chunk < chunk_count; ++chunk) {
        Tablet tablet(
            device,
            std::make_shared<std::vector<MeasurementSchema>>(schema_vec),
            rows_per_chunk);
        const int base = chunk * rows_per_chunk;
        for (int i = 0; i < rows_per_chunk; ++i) {
            const int row = base + i;
            ASSERT_EQ(tablet.add_timestamp(i, static_cast<int64_t>(row)), E_OK);
            ASSERT_EQ(tablet.add_value(i, 0u, static_cast<int64_t>(row)), E_OK);
            ASSERT_EQ(tablet.add_value(i, 1u, static_cast<int64_t>(row * 2)),
                      E_OK);
        }
        ASSERT_EQ(tsfile_writer_->write_tablet_aligned(tablet), E_OK);
        ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    }
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    storage::TsFileIOReader io_reader;
    ASSERT_EQ(io_reader.init(file_name_), E_OK);

    auto device_id = std::make_shared<StringArrayDeviceID>(device);
    std::vector<std::string> measurements = {"v0", "v1"};
    storage::TsFileSeriesScanIterator* ssi = nullptr;
    common::PageArena pa;
    pa.init(512, common::MOD_TSFILE_READER);
    ASSERT_EQ(io_reader.alloc_multi_ssi(device_id, measurements, ssi, pa,
                                        /*time_filter=*/nullptr),
              E_OK);
    ASSERT_NE(ssi, nullptr);

    // alloc_multi_ssi() preloads chunk 0 before row range is set. Read it
    // normally first, then set an offset that skips the next whole chunk by
    // chunk metadata count and trims the first 32 rows from chunk 2's plan.
    common::TsBlock* block = nullptr;
    ASSERT_EQ(ssi->get_next(block, /*alloc_tsblock=*/true), common::E_OK);
    ASSERT_NE(block, nullptr);
    ASSERT_EQ(block->get_row_count(), static_cast<uint32_t>(rows_per_chunk));
    {
        common::ColIterator time_iter(0, block);
        common::ColIterator v0_iter(1, block);
        common::ColIterator v1_iter(2, block);
        uint32_t len = 0;
        EXPECT_EQ(*reinterpret_cast<int64_t*>(time_iter.read(&len)), 0);
        EXPECT_EQ(*reinterpret_cast<int64_t*>(v0_iter.read(&len)), 0);
        EXPECT_EQ(*reinterpret_cast<int64_t*>(v1_iter.read(&len)), 0);
    }
    ssi->revert_tsblock();

    ssi->set_row_range(/*offset=*/96, /*limit=*/-1);
    block = nullptr;
    ASSERT_EQ(ssi->get_next(block, /*alloc_tsblock=*/true), common::E_OK);
    ASSERT_NE(block, nullptr);
    ASSERT_EQ(block->get_row_count(),
              static_cast<uint32_t>(rows_per_chunk / 2));
    EXPECT_EQ(ssi->get_row_offset(), 0);

    {
        common::ColIterator time_iter(0, block);
        common::ColIterator v0_iter(1, block);
        common::ColIterator v1_iter(2, block);
        uint32_t len = 0;
        EXPECT_EQ(*reinterpret_cast<int64_t*>(time_iter.read(&len)), 160);
        EXPECT_EQ(*reinterpret_cast<int64_t*>(v0_iter.read(&len)), 160);
        EXPECT_EQ(*reinterpret_cast<int64_t*>(v1_iter.read(&len)), 320);
    }

    ssi->revert_tsblock();
    io_reader.revert_ssi(ssi);
}

// Offset is defined over the rows left after filtering. A partially matching
// chunk therefore cannot consume its full time-row count from the offset.
TEST_F(TsFileReaderTest, MultiValueAlignedRowOffsetCountsOnlyFilteredRows) {
    const std::string device = "root.dev_multi_filtered_offset";
    std::vector<MeasurementSchema> schema_vec;
    schema_vec.emplace_back("v0", INT64, PLAIN, UNCOMPRESSED);
    schema_vec.emplace_back("v1", INT64, PLAIN, UNCOMPRESSED);
    {
        std::vector<MeasurementSchema*> reg;
        for (auto& s : schema_vec) reg.push_back(new MeasurementSchema(s));
        ASSERT_EQ(tsfile_writer_->register_aligned_timeseries(device, reg),
                  E_OK);
    }

    const int rows_per_chunk = 64;
    const int chunk_count = 4;
    for (int chunk = 0; chunk < chunk_count; ++chunk) {
        Tablet tablet(
            device,
            std::make_shared<std::vector<MeasurementSchema>>(schema_vec),
            rows_per_chunk);
        const int base = chunk * rows_per_chunk;
        for (int i = 0; i < rows_per_chunk; ++i) {
            const int row = base + i;
            ASSERT_EQ(tablet.add_timestamp(i, static_cast<int64_t>(row)), E_OK);
            ASSERT_EQ(tablet.add_value(i, 0u, static_cast<int64_t>(row)), E_OK);
            ASSERT_EQ(tablet.add_value(i, 1u, static_cast<int64_t>(row * 2)),
                      E_OK);
        }
        ASSERT_EQ(tsfile_writer_->write_tablet_aligned(tablet), E_OK);
        ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    }
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    storage::TsFileIOReader io_reader;
    ASSERT_EQ(io_reader.init(file_name_), E_OK);

    auto device_id = std::make_shared<StringArrayDeviceID>(device);
    std::vector<std::string> measurements = {"v0", "v1"};
    storage::TsFileSeriesScanIterator* ssi = nullptr;
    common::PageArena pa;
    pa.init(512, common::MOD_TSFILE_READER);

    // Keep all 64 rows from chunk 0, only 10 rows from chunk 1, and all 128
    // rows from chunks 2 and 3. The filtered stream has 202 rows, so offset
    // 200 must leave only timestamps 254 and 255.
    std::vector<int64_t> selected_times;
    for (int64_t t = 0; t < 64; ++t) selected_times.push_back(t);
    for (int64_t t = 64; t < 74; ++t) selected_times.push_back(t);
    for (int64_t t = 128; t < 256; ++t) selected_times.push_back(t);
    storage::TimeIn time_filter(selected_times, /*not_in=*/false);

    ASSERT_EQ(io_reader.alloc_multi_ssi(device_id, measurements, ssi, pa,
                                        &time_filter),
              E_OK);
    ASSERT_NE(ssi, nullptr);
    ssi->set_row_range(/*offset=*/200, /*limit=*/-1);

    std::vector<int64_t> actual_times;
    while (true) {
        common::TsBlock* block = nullptr;
        int ret = ssi->get_next(block, /*alloc_tsblock=*/true, &time_filter);
        if (ret == common::E_NO_MORE_DATA) break;
        ASSERT_EQ(ret, common::E_OK);
        ASSERT_NE(block, nullptr);

        const uint32_t rows = block->get_row_count();
        const int remaining_offset = ssi->get_row_offset();
        const uint32_t rows_to_skip = std::min(
            rows, static_cast<uint32_t>(std::max(remaining_offset, 0)));
        {
            common::ColIterator time_iter(0, block);
            for (uint32_t row = 0; row < rows; ++row) {
                uint32_t len = 0;
                int64_t time =
                    *reinterpret_cast<int64_t*>(time_iter.read(&len));
                if (row >= rows_to_skip) actual_times.push_back(time);
                time_iter.next();
            }
        }
        ssi->set_row_range(remaining_offset - static_cast<int>(rows_to_skip),
                           /*limit=*/-1);
        ssi->revert_tsblock();
    }

    ASSERT_EQ(actual_times.size(), 2u);
    EXPECT_EQ(actual_times[0], 254);
    EXPECT_EQ(actual_times[1], 255);

    io_reader.revert_ssi(ssi);
}

// A boundary page may contain holes between matching timestamps. Offset must
// consume only matching rows and keep every value column aligned with the
// first retained match.
TEST_F(TsFileReaderTest, MultiValueAlignedPagePlanOffsetSkipsBoundaryMatches) {
    const std::string device = "root.dev_multi_boundary_offset";
    std::vector<MeasurementSchema> schema_vec;
    schema_vec.emplace_back("v0", INT64, PLAIN, UNCOMPRESSED);
    schema_vec.emplace_back("v1", INT64, PLAIN, UNCOMPRESSED);
    {
        std::vector<MeasurementSchema*> reg;
        for (auto& s : schema_vec) reg.push_back(new MeasurementSchema(s));
        ASSERT_EQ(tsfile_writer_->register_aligned_timeseries(device, reg),
                  E_OK);
    }

    constexpr int kRowCount = 16;
    Tablet tablet(device,
                  std::make_shared<std::vector<MeasurementSchema>>(schema_vec),
                  kRowCount);
    for (int i = 0; i < kRowCount; ++i) {
        ASSERT_EQ(tablet.add_timestamp(i, i), E_OK);
        ASSERT_EQ(tablet.add_value(i, 0u, static_cast<int64_t>(i)), E_OK);
        ASSERT_EQ(tablet.add_value(i, 1u, static_cast<int64_t>(i * 10)), E_OK);
    }
    ASSERT_EQ(tsfile_writer_->write_tablet_aligned(tablet), E_OK);
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    storage::TsFileIOReader io_reader;
    ASSERT_EQ(io_reader.init(file_name_), E_OK);

    auto device_id = std::make_shared<StringArrayDeviceID>(device);
    std::vector<std::string> measurements = {"v0", "v1"};
    storage::TsFileSeriesScanIterator* ssi = nullptr;
    common::PageArena pa;
    pa.init(512, common::MOD_TSFILE_READER);
    const std::vector<int64_t> selected_times = {1, 3, 5, 7, 9};
    storage::TimeIn time_filter(selected_times, /*not_in=*/false);
    ASSERT_EQ(io_reader.alloc_multi_ssi(device_id, measurements, ssi, pa,
                                        &time_filter),
              E_OK);
    ASSERT_NE(ssi, nullptr);

    ssi->set_row_range(/*offset=*/2, /*limit=*/-1);
    common::TsBlock* block = nullptr;
    ASSERT_EQ(ssi->get_next(block, /*alloc_tsblock=*/true, &time_filter), E_OK);
    ASSERT_NE(block, nullptr);
    EXPECT_EQ(ssi->get_row_offset(), 0);
    ASSERT_EQ(block->get_row_count(), 3u);

    const std::vector<int64_t> expected_times = {5, 7, 9};
    {
        common::ColIterator time_iter(0, block);
        common::ColIterator v0_iter(1, block);
        common::ColIterator v1_iter(2, block);
        for (int64_t expected : expected_times) {
            uint32_t len = 0;
            EXPECT_EQ(*reinterpret_cast<int64_t*>(time_iter.read(&len)),
                      expected);
            EXPECT_EQ(*reinterpret_cast<int64_t*>(v0_iter.read(&len)),
                      expected);
            EXPECT_EQ(*reinterpret_cast<int64_t*>(v1_iter.read(&len)),
                      expected * 10);
            time_iter.next();
            v0_iter.next();
            v1_iter.next();
        }
    }

    ssi->revert_tsblock();
    io_reader.revert_ssi(ssi);
}

// The single-value SSI paths must apply offset to the filtered stream too.
// Cover both a non-aligned series (ChunkReader) and a single-value aligned
// series (AlignedChunkReader), including their chunk- and page-level skips.
TEST_F(TsFileReaderTest, SingleValueRowOffsetCountsOnlyFilteredRows) {
    const std::string non_aligned_device = "root.dev_filtered_offset";
    const std::string aligned_device = "root.dev_aligned_filtered_offset";
    MeasurementSchema schema("v0", INT64, PLAIN, UNCOMPRESSED);
    ASSERT_EQ(tsfile_writer_->register_timeseries(non_aligned_device, schema),
              E_OK);
    ASSERT_EQ(
        tsfile_writer_->register_aligned_timeseries(aligned_device, schema),
        E_OK);

    const int rows_per_chunk = 64;
    const int chunk_count = 4;
    auto schemas = std::make_shared<std::vector<MeasurementSchema>>(1, schema);
    for (int chunk = 0; chunk < chunk_count; ++chunk) {
        const int base = chunk * rows_per_chunk;
        Tablet non_aligned_tablet(non_aligned_device, schemas, rows_per_chunk);
        Tablet aligned_tablet(aligned_device, schemas, rows_per_chunk);
        for (int i = 0; i < rows_per_chunk; ++i) {
            const int row = base + i;
            ASSERT_EQ(non_aligned_tablet.add_timestamp(i, row), E_OK);
            ASSERT_EQ(
                non_aligned_tablet.add_value(i, 0u, static_cast<int64_t>(row)),
                E_OK);
            ASSERT_EQ(aligned_tablet.add_timestamp(i, row), E_OK);
            ASSERT_EQ(
                aligned_tablet.add_value(i, 0u, static_cast<int64_t>(row)),
                E_OK);
        }
        ASSERT_EQ(tsfile_writer_->write_tablet(non_aligned_tablet), E_OK);
        ASSERT_EQ(tsfile_writer_->write_tablet_aligned(aligned_tablet), E_OK);
        ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    }
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    std::vector<int64_t> selected_times;
    for (int64_t t = 0; t < 64; ++t) selected_times.push_back(t);
    for (int64_t t = 64; t < 74; ++t) selected_times.push_back(t);
    for (int64_t t = 128; t < 256; ++t) selected_times.push_back(t);
    storage::TimeIn time_filter(selected_times, /*not_in=*/false);

    storage::TsFileIOReader io_reader;
    ASSERT_EQ(io_reader.init(file_name_), E_OK);
    for (const std::string& device : {non_aligned_device, aligned_device}) {
        SCOPED_TRACE(device);
        auto device_id = std::make_shared<StringArrayDeviceID>(device);
        storage::TsFileSeriesScanIterator* ssi = nullptr;
        common::PageArena pa;
        pa.init(512, common::MOD_TSFILE_READER);
        ASSERT_EQ(io_reader.alloc_ssi(device_id, "v0", ssi, pa, &time_filter),
                  E_OK);
        ASSERT_NE(ssi, nullptr);
        ssi->set_row_range(/*offset=*/200, /*limit=*/-1);

        std::vector<int64_t> actual_times;
        while (true) {
            common::TsBlock* block = nullptr;
            int ret =
                ssi->get_next(block, /*alloc_tsblock=*/true, &time_filter);
            if (ret == common::E_NO_MORE_DATA) break;
            ASSERT_EQ(ret, common::E_OK);
            ASSERT_NE(block, nullptr);

            const uint32_t rows = block->get_row_count();
            const int remaining_offset = ssi->get_row_offset();
            const uint32_t rows_to_skip = std::min(
                rows, static_cast<uint32_t>(std::max(remaining_offset, 0)));
            {
                common::ColIterator time_iter(0, block);
                for (uint32_t row = 0; row < rows; ++row) {
                    uint32_t len = 0;
                    int64_t time =
                        *reinterpret_cast<int64_t*>(time_iter.read(&len));
                    if (row >= rows_to_skip) actual_times.push_back(time);
                    time_iter.next();
                }
            }
            ssi->set_row_range(
                remaining_offset - static_cast<int>(rows_to_skip),
                /*limit=*/-1);
            ssi->revert_tsblock();
        }

        EXPECT_EQ(actual_times.size(), 2u);
        if (actual_times.size() == 2u) {
            EXPECT_EQ(actual_times[0], 254);
            EXPECT_EQ(actual_times[1], 255);
        }
        io_reader.revert_ssi(ssi);
    }
}

namespace storage {
// Subclass that lets the test (a) inject an error from the next-tsblock load
// and (b) wire a manually constructed TsBlock into the inherited iterator
// fields, so we can exercise the end-of-block branch of skip_rows()
// deterministically.  The base destructor calls revert_ssi(nullptr), which
// short-circuits safely; we hand it a default-constructed (never-init'd)
// TsFileIOReader purely to satisfy the constructor.
class FaultySingleMeasurementColumnContext
    : public SingleMeasurementColumnContext {
   public:
    using SingleMeasurementColumnContext::SingleMeasurementColumnContext;
    int get_next_tsblock_ret_ = common::E_OK;
    int get_next_tsblock_calls_ = 0;
    int get_next_tsblock(bool /*alloc_mem*/) override {
        ++get_next_tsblock_calls_;
        return get_next_tsblock_ret_;
    }
    void prime_iters_for_block(common::TsBlock* tsb) {
        tsblock_ = tsb;
        time_iter_ = new common::ColIterator(0, tsb);
        value_iter_ = new common::ColIterator(1, tsb);
    }
};
}  // namespace storage

// Regression: skip_rows() used to be a void method that called
// get_next_tsblock(false) for its side effects when the current block ran
// out.  An IO/decode error from that call was silently swallowed and the
// outer reader treated the source as exhausted, returning fewer rows than
// requested with no error indication.  skip_rows() now returns int and must
// surface hard errors (E_NO_MORE_DATA is the legitimate EOF and stays
// suppressed).
TEST_F(TsFileReaderTest,
       SingleMeasurementSkipRowsPropagatesGetNextTsBlockError) {
    common::TupleDesc desc;
    desc.push_back(common::ColumnSchema("time", common::INT64,
                                        common::UNCOMPRESSED, common::PLAIN));
    desc.push_back(common::ColumnSchema("v0", common::INT64,
                                        common::UNCOMPRESSED, common::PLAIN));
    common::TsBlock tsb(&desc, 4);
    ASSERT_EQ(tsb.init(), common::E_OK);
    common::RowAppender ra(&tsb);
    for (int i = 0; i < 2; i++) {
        ASSERT_TRUE(ra.add_row());
        int64_t t = 1000 + i;
        int64_t v = i;
        ra.append(0, reinterpret_cast<const char*>(&t), sizeof(int64_t));
        ra.append(1, reinterpret_cast<const char*>(&v), sizeof(int64_t));
    }

    storage::TsFileIOReader io_reader_stub;
    storage::FaultySingleMeasurementColumnContext ctx(&io_reader_stub);
    ctx.prime_iters_for_block(&tsb);

    // Hard error: skip_rows must propagate.
    ctx.get_next_tsblock_ret_ = common::E_INVALID_ARG;
    EXPECT_EQ(ctx.skip_rows(2), common::E_INVALID_ARG);
    EXPECT_EQ(ctx.get_next_tsblock_calls_, 1);
}

TEST_F(TsFileReaderTest, SingleMeasurementSkipRowsSwallowsEndOfStream) {
    common::TupleDesc desc;
    desc.push_back(common::ColumnSchema("time", common::INT64,
                                        common::UNCOMPRESSED, common::PLAIN));
    desc.push_back(common::ColumnSchema("v0", common::INT64,
                                        common::UNCOMPRESSED, common::PLAIN));
    common::TsBlock tsb(&desc, 4);
    ASSERT_EQ(tsb.init(), common::E_OK);
    common::RowAppender ra(&tsb);
    for (int i = 0; i < 2; i++) {
        ASSERT_TRUE(ra.add_row());
        int64_t t = 1000 + i;
        int64_t v = i;
        ra.append(0, reinterpret_cast<const char*>(&t), sizeof(int64_t));
        ra.append(1, reinterpret_cast<const char*>(&v), sizeof(int64_t));
    }

    storage::TsFileIOReader io_reader_stub;
    storage::FaultySingleMeasurementColumnContext ctx(&io_reader_stub);
    ctx.prime_iters_for_block(&tsb);

    // EOF: skip_rows must squash to E_OK so the outer loop notices via
    // available_rows() instead of bubbling the EOF up as a query failure.
    ctx.get_next_tsblock_ret_ = common::E_NO_MORE_DATA;
    EXPECT_EQ(ctx.skip_rows(2), common::E_OK);
    EXPECT_EQ(ctx.get_next_tsblock_calls_, 1);
}

// Regression: the multi-value aligned batch loop required the destination
// TsBlock to have >= BATCH (=129) rows of free capacity, otherwise it
// returned E_OVERFLOW immediately and the SSI surfaced that error to the
// caller.  When tsblock_max_memory_ is small enough to land max_row_count_
// below 129 (e.g. very small per-block memory in low-RAM configs) no rows
// could ever be decoded.  The fix caps the batch by remaining capacity,
// matching ChunkReader's per-type batch loops.
TEST_F(TsFileReaderTest, MultiValueAlignedProgressesWithSmallTsBlock) {
    const std::string device = "root.dev_multi_small_block";
    std::vector<MeasurementSchema> schema_vec;
    schema_vec.emplace_back("v0", INT64, PLAIN, UNCOMPRESSED);
    schema_vec.emplace_back("v1", INT64, PLAIN, UNCOMPRESSED);
    {
        std::vector<MeasurementSchema*> reg;
        for (auto& s : schema_vec) reg.push_back(new MeasurementSchema(s));
        ASSERT_EQ(tsfile_writer_->register_aligned_timeseries(device, reg),
                  E_OK);
    }
    const int N = 200;  // > BATCH (129) so the batch loop iterates twice
    Tablet tablet(device,
                  std::make_shared<std::vector<MeasurementSchema>>(schema_vec),
                  N);
    for (int i = 0; i < N; ++i) {
        ASSERT_EQ(tablet.add_timestamp(i, 1000 + i), E_OK);
        ASSERT_EQ(tablet.add_value(i, 0u, static_cast<int64_t>(i)), E_OK);
        ASSERT_EQ(tablet.add_value(i, 1u, static_cast<int64_t>(i * 2)), E_OK);
    }
    ASSERT_EQ(tsfile_writer_->write_tablet_aligned(tablet), E_OK);
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    // Force max_row_count_ below BATCH: ~2 KB / 24 B per row → ~85 rows.
    // Also force the multi_DECODE_TV_BATCH path by disabling parallel reads:
    // with a thread pool the chunk-level pre-decode shortcut would otherwise
    // run for any multi-column query (no upper column-count cutoff anymore).
    uint32_t prev_capacity = common::g_config_value_.tsblock_max_memory_;
    bool prev_parallel = common::g_config_value_.parallel_read_enabled_;
    struct Guard {
        uint32_t cap;
        bool par;
        ~Guard() {
            common::g_config_value_.tsblock_max_memory_ = cap;
            common::g_config_value_.parallel_read_enabled_ = par;
        }
    } guard{prev_capacity, prev_parallel};
    common::g_config_value_.tsblock_max_memory_ = 2048;
    common::g_config_value_.parallel_read_enabled_ = false;

    storage::TsFileIOReader io_reader;
    ASSERT_EQ(io_reader.init(file_name_), E_OK);

    auto device_id = std::make_shared<StringArrayDeviceID>(device);
    std::vector<std::string> measurements = {"v0", "v1"};
    storage::TsFileSeriesScanIterator* ssi = nullptr;
    common::PageArena pa;
    pa.init(512, common::MOD_TSFILE_READER);
    ASSERT_EQ(io_reader.alloc_multi_ssi(device_id, measurements, ssi, pa,
                                        /*time_filter=*/nullptr),
              E_OK);
    ASSERT_NE(ssi, nullptr);

    int collected = 0;
    while (true) {
        common::TsBlock* block = nullptr;
        int ret = ssi->get_next(block, /*alloc_tsblock=*/true);
        if (ret == common::E_NO_MORE_DATA) break;
        ASSERT_EQ(ret, common::E_OK);
        ASSERT_NE(block, nullptr);
        ASSERT_GT(block->get_max_row_count(), 0u);
        ASSERT_LT(block->get_max_row_count(), 129u);
        collected += static_cast<int>(block->get_row_count());
        ssi->revert_tsblock();
    }
    EXPECT_EQ(collected, N);

    io_reader.revert_ssi(ssi);
}

// Regression: when a whole batch is filtered out, multi_DECODE_TV_BATCH skips
// the non-null value bytes for each column.  The old code ignored the skip
// return code and the `skipped` count, so a short/truncated page could leave
// the decoder mid-value; subsequent batches would then read garbage bytes as
// values.  This test exercises an intact page: the filter rejects rows
// 0..127 (one full batch worth), then the rows after must come back with
// their *correct* values — proving the decoder advanced exactly nonnull_count
// values, not some smaller number that would shift the value alignment.
TEST_F(TsFileReaderTest, MultiValueAlignedSkipsBatchPreservesValueAlignment) {
    const std::string device = "root.dev_multi_skip_align";
    std::vector<MeasurementSchema> schema_vec;
    schema_vec.emplace_back("v0", INT64, PLAIN, UNCOMPRESSED);
    schema_vec.emplace_back("v1", INT64, PLAIN, UNCOMPRESSED);
    {
        std::vector<MeasurementSchema*> reg;
        for (auto& s : schema_vec) reg.push_back(new MeasurementSchema(s));
        ASSERT_EQ(tsfile_writer_->register_aligned_timeseries(device, reg),
                  E_OK);
    }
    // Two batches' worth of rows so the filter skips the first batch entirely
    // and decodes the second.
    const int N = 200;
    Tablet tablet(device,
                  std::make_shared<std::vector<MeasurementSchema>>(schema_vec),
                  N);
    for (int i = 0; i < N; ++i) {
        // Distinctive value pattern: i and 1000000 + i.  If skip
        // mis-advances the decoder by even one value, the v0/v1 read after
        // the skip will land on the wrong row's bytes.
        ASSERT_EQ(tablet.add_timestamp(i, static_cast<int64_t>(i)), E_OK);
        ASSERT_EQ(tablet.add_value(i, 0u, static_cast<int64_t>(i)), E_OK);
        ASSERT_EQ(tablet.add_value(i, 1u, static_cast<int64_t>(1000000 + i)),
                  E_OK);
    }
    ASSERT_EQ(tsfile_writer_->write_tablet_aligned(tablet), E_OK);
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    bool prev_parallel = common::g_config_value_.parallel_read_enabled_;
    struct Guard {
        bool par;
        ~Guard() { common::g_config_value_.parallel_read_enabled_ = par; }
    } guard{prev_parallel};
    // Force the multi_DECODE_TV_BATCH path (the chunk-level shortcut would
    // bypass the skip branch we want to exercise).
    common::g_config_value_.parallel_read_enabled_ = false;

    storage::TsFileIOReader io_reader;
    ASSERT_EQ(io_reader.init(file_name_), E_OK);

    auto device_id = std::make_shared<StringArrayDeviceID>(device);
    std::vector<std::string> measurements = {"v0", "v1"};
    storage::TsFileSeriesScanIterator* ssi = nullptr;
    common::PageArena pa;
    pa.init(512, common::MOD_TSFILE_READER);

    // TimeIn filter selecting only rows 130..139 — entirely past the first
    // 129-row batch, so the first batch hits the pass_count==0 skip branch
    // for both value columns.
    std::vector<int64_t> want;
    for (int i = 130; i < 140; ++i) want.push_back(i);
    storage::TimeIn time_filter(want, /*not_in=*/false);

    ASSERT_EQ(io_reader.alloc_multi_ssi(device_id, measurements, ssi, pa,
                                        &time_filter),
              E_OK);
    ASSERT_NE(ssi, nullptr);

    std::vector<std::pair<int64_t, int64_t>> got;
    while (true) {
        common::TsBlock* block = nullptr;
        int ret = ssi->get_next(block, /*alloc_tsblock=*/true, &time_filter);
        if (ret == common::E_NO_MORE_DATA) break;
        ASSERT_EQ(ret, common::E_OK);
        ASSERT_NE(block, nullptr);
        // Scope the ColIterators so they are destroyed *before*
        // revert_tsblock() frees the block.  ~ColIterator() writes back to its
        // vector (reset_offset()), so reverting while an iterator is still in
        // scope would touch freed memory.
        {
            // Columns: time, v0, v1.
            common::ColIterator t_iter(0, block);
            common::ColIterator v0_iter(1, block);
            common::ColIterator v1_iter(2, block);
            const uint32_t rows = block->get_row_count();
            for (uint32_t r = 0; r < rows; ++r) {
                uint32_t len = 0;
                int64_t t = *reinterpret_cast<int64_t*>(t_iter.read(&len));
                int64_t v0 = *reinterpret_cast<int64_t*>(v0_iter.read(&len));
                int64_t v1 = *reinterpret_cast<int64_t*>(v1_iter.read(&len));
                got.push_back({t, v0});
                // The decoder must have advanced exactly nonnull_count values
                // when it skipped batch #1.  If it under-advanced (the latent
                // bug), v1 would land on the wrong row's bytes here.
                EXPECT_EQ(v1, 1000000 + t);
                EXPECT_EQ(v0, t);
                t_iter.next();
                v0_iter.next();
                v1_iter.next();
            }
        }
        ssi->revert_tsblock();
    }

    ASSERT_EQ(got.size(), want.size());
    for (size_t i = 0; i < got.size(); ++i) {
        EXPECT_EQ(got[i].first, want[i]);
        EXPECT_EQ(got[i].second, want[i]);
    }

    io_reader.revert_ssi(ssi);
}

// Coverage: an aligned read with > 6 value columns now takes the chunk-level
// parallel decode path (decode_all_planned_pages) exactly like the 2..6 column
// case — the old "<= 6 columns" dispatch cutoff that sent wide chunks down the
// per-page serial path is gone.  With libtsfile_init() having built the global
// pool and parallel_read_enabled_ on by default, an 8-column query exercises
// that path end-to-end; each column carries a disjoint value range so any
// cross-column misalignment in the wide chunk-level decode would be caught.
TEST_F(TsFileReaderTest, MultiValueAlignedWideChunkParallelDecode) {
    const std::string device = "root.dev_multi_wide";
    const uint32_t kCols = 8;  // > 6: previously bypassed the chunk-level path
    std::vector<MeasurementSchema> schema_vec;
    for (uint32_t c = 0; c < kCols; ++c) {
        schema_vec.emplace_back("v" + std::to_string(c), INT64, PLAIN,
                                UNCOMPRESSED);
    }
    {
        std::vector<MeasurementSchema*> reg;
        for (auto& s : schema_vec) reg.push_back(new MeasurementSchema(s));
        ASSERT_EQ(tsfile_writer_->register_aligned_timeseries(device, reg),
                  E_OK);
    }
    const int N = 200;  // > BATCH (129) so the decode loop iterates more once
    Tablet tablet(device,
                  std::make_shared<std::vector<MeasurementSchema>>(schema_vec),
                  N);
    // Row i, column c carries c * 1000000 + i so each column's values occupy a
    // disjoint range; a wide-chunk decode that crossed column boundaries would
    // surface as a value landing in the wrong column's range.
    for (int i = 0; i < N; ++i) {
        ASSERT_EQ(tablet.add_timestamp(i, 1000 + i), E_OK);
        for (uint32_t c = 0; c < kCols; ++c) {
            ASSERT_EQ(
                tablet.add_value(i, c, static_cast<int64_t>(c * 1000000 + i)),
                E_OK);
        }
    }
    ASSERT_EQ(tsfile_writer_->write_tablet_aligned(tablet), E_OK);
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    // parallel_read_enabled_ defaults to true and SetUp() ran libtsfile_init(),
    // so the SSI hands the AlignedChunkReader the global pool; with 8 value
    // columns (> 1) the reader takes the chunk-level decode path.
    ASSERT_TRUE(common::g_config_value_.parallel_read_enabled_);

    storage::TsFileIOReader io_reader;
    ASSERT_EQ(io_reader.init(file_name_), E_OK);

    auto device_id = std::make_shared<StringArrayDeviceID>(device);
    std::vector<std::string> measurements;
    for (uint32_t c = 0; c < kCols; ++c)
        measurements.push_back("v" + std::to_string(c));
    storage::TsFileSeriesScanIterator* ssi = nullptr;
    common::PageArena pa;
    pa.init(512, common::MOD_TSFILE_READER);
    ASSERT_EQ(io_reader.alloc_multi_ssi(device_id, measurements, ssi, pa,
                                        /*time_filter=*/nullptr),
              E_OK);
    ASSERT_NE(ssi, nullptr);

    int collected = 0;
    while (true) {
        common::TsBlock* block = nullptr;
        int ret = ssi->get_next(block, /*alloc_tsblock=*/true);
        if (ret == common::E_NO_MORE_DATA) break;
        ASSERT_EQ(ret, common::E_OK);
        ASSERT_NE(block, nullptr);
        const uint32_t rows = block->get_row_count();

        // Scope all ColIterators so they are destroyed *before*
        // revert_tsblock() frees the block — ~ColIterator() writes back to its
        // vector (reset_offset()), which would be use-after-free otherwise.
        {
            common::ColIterator t_iter(0, block);
            std::vector<int64_t> times;
            times.reserve(rows);
            for (uint32_t r = 0; r < rows; ++r) {
                uint32_t len = 0;
                times.push_back(*reinterpret_cast<int64_t*>(t_iter.read(&len)));
                t_iter.next();
            }
            // One independent iterator per value column so we never rely on
            // vector<ColIterator> being movable.
            for (uint32_t c = 0; c < kCols; ++c) {
                common::ColIterator it(c + 1, block);
                for (uint32_t r = 0; r < rows; ++r) {
                    uint32_t len = 0;
                    int64_t v = *reinterpret_cast<int64_t*>(it.read(&len));
                    int64_t i = times[r] - 1000;  // timestamp == 1000 + i
                    EXPECT_EQ(v, static_cast<int64_t>(c) * 1000000 + i);
                    it.next();
                }
            }
        }
        collected += static_cast<int>(rows);
        ssi->revert_tsblock();
    }
    EXPECT_EQ(collected, N);

    io_reader.revert_ssi(ssi);
}

// Regression: Gorilla uses the canonical NaN bit pattern as its stream
// terminator. When the same bit pattern appears as a value, count-aware reads
// must preserve it and every following value instead of stopping early.
TEST_F(TsFileReaderTest, GorillaDoubleNaNPreservedByChunkReaders) {
    const std::string aligned_device = "root.dev_aligned_gorilla_nan";
    const std::string non_aligned_device = "root.dev_gorilla_nan";
    std::vector<MeasurementSchema> schema_vec;
    schema_vec.emplace_back("v0", DOUBLE, GORILLA, UNCOMPRESSED);
    schema_vec.emplace_back("v1", DOUBLE, GORILLA, UNCOMPRESSED);
    ASSERT_EQ(
        tsfile_writer_->register_timeseries(non_aligned_device, schema_vec[0]),
        E_OK);
    {
        std::vector<MeasurementSchema*> registered;
        for (const auto& schema : schema_vec) {
            registered.push_back(new MeasurementSchema(schema));
        }
        ASSERT_EQ(tsfile_writer_->register_aligned_timeseries(aligned_device,
                                                              registered),
                  E_OK);
    }

    constexpr int kRowCount = 32;
    constexpr int kNaNRow = 7;
    Tablet aligned_tablet(
        aligned_device,
        std::make_shared<std::vector<MeasurementSchema>>(schema_vec),
        kRowCount);
    auto non_aligned_schema =
        std::make_shared<std::vector<MeasurementSchema>>(1, schema_vec[0]);
    Tablet non_aligned_tablet(non_aligned_device, non_aligned_schema,
                              kRowCount);
    for (int row = 0; row < kRowCount; row++) {
        ASSERT_EQ(aligned_tablet.add_timestamp(row, row), E_OK);
        ASSERT_EQ(non_aligned_tablet.add_timestamp(row, row), E_OK);
        const double v0 = row == kNaNRow ? std::nan("") : 1000.0 + row;
        ASSERT_EQ(aligned_tablet.add_value(row, 0u, v0), E_OK);
        ASSERT_EQ(aligned_tablet.add_value(row, 1u, 2000.0 + row), E_OK);
        ASSERT_EQ(non_aligned_tablet.add_value(row, 0u, v0), E_OK);
    }
    ASSERT_EQ(tsfile_writer_->write_tablet(non_aligned_tablet), E_OK);
    ASSERT_EQ(tsfile_writer_->write_tablet_aligned(aligned_tablet), E_OK);
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    storage::TsFileIOReader io_reader;
    ASSERT_EQ(io_reader.init(file_name_), E_OK);

    auto check_values = [&](storage::TsFileSeriesScanIterator* ssi,
                            bool has_v1) {
        common::TsBlock* block = nullptr;
        ASSERT_EQ(ssi->get_next(block, /*alloc_tsblock=*/true), E_OK);
        ASSERT_NE(block, nullptr);
        ASSERT_EQ(block->get_row_count(), kRowCount);

        {
            common::ColIterator time_iter(0, block);
            common::ColIterator v0_iter(1, block);
            std::unique_ptr<common::ColIterator> v1_iter;
            if (has_v1) {
                v1_iter.reset(new common::ColIterator(2, block));
            }
            for (int row = 0; row < kRowCount; row++) {
                uint32_t len = 0;
                const int64_t time =
                    *reinterpret_cast<int64_t*>(time_iter.read(&len));
                const double v0 =
                    *reinterpret_cast<double*>(v0_iter.read(&len));
                EXPECT_EQ(time, row);
                if (row == kNaNRow) {
                    EXPECT_TRUE(std::isnan(v0));
                } else {
                    EXPECT_DOUBLE_EQ(v0, 1000.0 + row);
                }
                if (has_v1) {
                    const double v1 =
                        *reinterpret_cast<double*>(v1_iter->read(&len));
                    EXPECT_DOUBLE_EQ(v1, 2000.0 + row);
                    v1_iter->next();
                }
                time_iter.next();
                v0_iter.next();
            }
        }
        ssi->revert_tsblock();

        block = nullptr;
        EXPECT_EQ(ssi->get_next(block, /*alloc_tsblock=*/true), E_NO_MORE_DATA);
    };

    {
        storage::TsFileSeriesScanIterator* ssi = nullptr;
        common::PageArena pa;
        pa.init(512, common::MOD_TSFILE_READER);
        auto device_id =
            std::make_shared<StringArrayDeviceID>(non_aligned_device);
        ASSERT_EQ(io_reader.alloc_ssi(device_id, "v0", ssi, pa,
                                      /*time_filter=*/nullptr),
                  E_OK);
        ASSERT_NE(ssi, nullptr);
        check_values(ssi, /*has_v1=*/false);
        io_reader.revert_ssi(ssi);
    }

    {
        storage::TsFileSeriesScanIterator* ssi = nullptr;
        common::PageArena pa;
        pa.init(512, common::MOD_TSFILE_READER);
        auto device_id = std::make_shared<StringArrayDeviceID>(aligned_device);
        ASSERT_EQ(io_reader.alloc_multi_ssi(device_id, {"v0", "v1"}, ssi, pa,
                                            /*time_filter=*/nullptr),
                  E_OK);
        ASSERT_NE(ssi, nullptr);
        check_values(ssi, /*has_v1=*/true);
        io_reader.revert_ssi(ssi);
    }
}

// Regression: AlignedTimeseriesIndex::get_data_type() returns the time column
// type (VECTOR), which the schema accessor used to surface verbatim — every
// aligned column came back as VECTOR instead of its real INT32/FLOAT/etc.
// type.  get_timeseries_schema() now unwraps AlignedTimeseriesIndex to read
// value_ts_idx_->get_data_type() like the develop branch did.
TEST_F(TsFileReaderTest, AlignedSchemaReportsValueDataType) {
    const std::string device = "root.dev_aligned_schema";
    std::vector<MeasurementSchema> schema_vec;
    schema_vec.emplace_back("v_i32", INT32, PLAIN, UNCOMPRESSED);
    schema_vec.emplace_back("v_dbl", DOUBLE, PLAIN, UNCOMPRESSED);
    {
        std::vector<MeasurementSchema*> reg;
        for (auto& s : schema_vec) reg.push_back(new MeasurementSchema(s));
        ASSERT_EQ(tsfile_writer_->register_aligned_timeseries(device, reg),
                  E_OK);
    }
    const int N = 8;
    Tablet tablet(device,
                  std::make_shared<std::vector<MeasurementSchema>>(schema_vec),
                  N);
    for (int i = 0; i < N; ++i) {
        ASSERT_EQ(tablet.add_timestamp(i, 1000 + i), E_OK);
        ASSERT_EQ(tablet.add_value(i, 0u, static_cast<int32_t>(i)), E_OK);
        ASSERT_EQ(tablet.add_value(i, 1u, static_cast<double>(i) * 0.5), E_OK);
    }
    ASSERT_EQ(tsfile_writer_->write_tablet_aligned(tablet), E_OK);
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    storage::TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), E_OK);

    auto device_id = std::make_shared<StringArrayDeviceID>(device);
    std::vector<MeasurementSchema> schemas;
    ASSERT_EQ(reader.get_timeseries_schema(device_id, schemas), E_OK);
    ASSERT_EQ(schemas.size(), 2u);

    // Match by name — IO reader iteration order isn't part of the contract.
    common::TSDataType i32_type = common::INVALID_DATATYPE;
    common::TSDataType dbl_type = common::INVALID_DATATYPE;
    for (const auto& s : schemas) {
        if (s.measurement_name_ == "v_i32") i32_type = s.data_type_;
        if (s.measurement_name_ == "v_dbl") dbl_type = s.data_type_;
    }
    EXPECT_EQ(i32_type, INT32);
    EXPECT_EQ(dbl_type, DOUBLE);
    for (const auto& s : schemas) {
        EXPECT_EQ(s.encoding_, PLAIN);
        EXPECT_EQ(s.compression_type_, UNCOMPRESSED);
    }
    reader.close();
}

TEST_F(TsFileReaderTest,
       AlignedFloatBatchCopyPreservesDenseNullAndFilteredAlignment) {
    const std::string device = "root.dev_aligned_float_batch";
    MeasurementSchema schema("v0", FLOAT, GORILLA, UNCOMPRESSED);
    ASSERT_EQ(tsfile_writer_->register_aligned_timeseries(device, schema),
              E_OK);

    const int row_count = 300;
    const int null_row = 150;
    auto schemas = std::make_shared<std::vector<MeasurementSchema>>(1, schema);
    Tablet tablet(device, schemas, row_count);
    for (int row = 0; row < row_count; ++row) {
        ASSERT_EQ(tablet.add_timestamp(row, 10000 + row * 3), E_OK);
        if (row != null_row) {
            ASSERT_EQ(tablet.add_value(row, 0u, row + 0.25f), E_OK);
        }
    }
    ASSERT_EQ(tsfile_writer_->write_tablet_aligned(tablet), E_OK);
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    storage::TsFileIOReader io_reader;
    ASSERT_EQ(io_reader.init(file_name_), E_OK);
    auto device_id = std::make_shared<StringArrayDeviceID>(device);

    auto scan_and_check = [&](storage::Filter* filter,
                              const std::vector<int>& expected_rows) {
        storage::TsFileSeriesScanIterator* ssi = nullptr;
        common::PageArena pa;
        pa.init(512, common::MOD_TSFILE_READER);
        ASSERT_EQ(io_reader.alloc_ssi(device_id, "v0", ssi, pa, filter), E_OK);
        ASSERT_NE(ssi, nullptr);

        size_t expected_index = 0;
        while (true) {
            common::TsBlock* block = nullptr;
            int ret = ssi->get_next(block, /*alloc_tsblock=*/true, filter);
            if (ret == E_NO_MORE_DATA) break;
            ASSERT_EQ(ret, E_OK);
            ASSERT_NE(block, nullptr);

            {
                common::ColIterator time_iter(0, block);
                common::ColIterator value_iter(1, block);
                while (!time_iter.end()) {
                    ASSERT_LT(expected_index, expected_rows.size());
                    const int expected_row = expected_rows[expected_index++];
                    uint32_t len = 0;
                    bool is_null = false;
                    EXPECT_EQ(*reinterpret_cast<int64_t*>(time_iter.read(&len)),
                              10000 + expected_row * 3);
                    EXPECT_EQ(len, sizeof(int64_t));
                    char* value = value_iter.read(&len, &is_null);
                    if (expected_row == null_row) {
                        EXPECT_TRUE(is_null);
                        EXPECT_EQ(value, nullptr);
                    } else {
                        ASSERT_FALSE(is_null);
                        ASSERT_NE(value, nullptr);
                        EXPECT_EQ(len, sizeof(float));
                        EXPECT_FLOAT_EQ(*reinterpret_cast<float*>(value),
                                        expected_row + 0.25f);
                    }
                    time_iter.next();
                    value_iter.next();
                }
            }
            ssi->revert_tsblock();
        }
        EXPECT_EQ(expected_index, expected_rows.size());
        io_reader.revert_ssi(ssi);
    };

    std::vector<int> all_rows(row_count);
    std::iota(all_rows.begin(), all_rows.end(), 0);
    scan_and_check(/*filter=*/nullptr, all_rows);

    std::vector<int64_t> selected_times;
    std::vector<int> selected_rows;
    for (int row = 0; row < row_count; row += 11) {
        selected_rows.push_back(row);
        selected_times.push_back(10000 + row * 3);
    }
    selected_rows.push_back(null_row);
    selected_times.push_back(10000 + null_row * 3);
    std::sort(selected_rows.begin(), selected_rows.end());
    std::sort(selected_times.begin(), selected_times.end());
    storage::TimeIn time_filter(selected_times, /*not_in=*/false);
    scan_and_check(&time_filter, selected_rows);
}

namespace storage {
class TsFileReaderMetaArenaTest {
   public:
    static int64_t arena_used(const storage::TsFileReader& r) {
        return r.tsfile_reader_meta_pa_.get_total_used_bytes();
    }
};
}  // namespace storage

// Regression: tsfile_reader_meta_pa_ used to be re-initialised at the start
// of each get_timeseries_metadata() call.  When that reset was removed,
// every call accumulated another copy of the per-device meta into the same
// arena, so a long-lived reader that polled metadata kept growing memory
// without bound.  Re-init now happens at the top of both overloads; verify
// arena usage stays flat across repeated calls instead of growing linearly.
TEST_F(TsFileReaderTest, RepeatedGetTimeseriesMetadataDoesNotLeakArena) {
    const std::string device = "root.dev_arena_growth";
    {
        std::vector<MeasurementSchema*> reg;
        reg.push_back(new MeasurementSchema("v0", INT64, PLAIN, UNCOMPRESSED));
        ASSERT_EQ(tsfile_writer_->register_aligned_timeseries(device, reg),
                  E_OK);
    }
    TsRecord r(1000, device);
    r.points_.emplace_back("v0", static_cast<int64_t>(0));
    ASSERT_EQ(tsfile_writer_->write_record_aligned(r), E_OK);
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    storage::TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), E_OK);
    std::vector<std::shared_ptr<IDeviceID>> ids = {
        std::make_shared<StringArrayDeviceID>(device)};

    // Prime the arena and capture the steady-state size.
    (void)reader.get_timeseries_metadata(ids);
    const int64_t after_one =
        storage::TsFileReaderMetaArenaTest::arena_used(reader);
    ASSERT_GT(after_one, 0);

    for (int i = 0; i < 10; ++i) {
        (void)reader.get_timeseries_metadata(ids);
    }
    const int64_t after_eleven =
        storage::TsFileReaderMetaArenaTest::arena_used(reader);
    // Without the fix, after_eleven ≈ 11 × after_one.  With the fix it
    // should equal after_one (arena reset before each call).  Allow a small
    // slack for arena page rounding, but reject anything close to 2× growth.
    EXPECT_LT(after_eleven, after_one * 2)
        << "arena grew from " << after_one << " to " << after_eleven
        << " across 11 calls — reset on entry is missing";
    reader.close();
}

TEST_F(TsFileReaderTest, BindPredicateToSparseCaseSensitiveTreePaths) {
    std::string device = "root.shared";
    for (const auto* name : {"v", "V"}) {
        ASSERT_EQ(E_OK,
                  tsfile_writer_->register_timeseries(
                      device, MeasurementSchema(
                                  name, TSDataType::DOUBLE, TSEncoding::PLAIN,
                                  CompressionType::UNCOMPRESSED)));
    }
    for (int t = 1; t <= 4; ++t) {
        TsRecord row(t, device);
        if (t != 3) row.add_point("v", double(t));
        if (t != 2) row.add_point("V", double(t) + 0.5);
        ASSERT_EQ(E_OK, tsfile_writer_->write_record(row));
    }
    ASSERT_EQ(E_OK, tsfile_writer_->close());
    TsFileReader reader;
    ASSERT_EQ(E_OK, reader.open(file_name_));
    auto condition =
        Expression::or_filter(Expression::is_null("V"),
                              Expression::not_filter(Expression::compare(
                                  "root.shared.V", Expression::CompareOp::LT,
                                  Expression::Literal::float64(3.5))));
    ResultSet* result = nullptr;
    ASSERT_EQ(E_OK, reader.query({Path("root.shared.v")}, *condition, result));
    condition.reset();
    EXPECT_EQ(2u, result->get_metadata()->get_column_count());
    for (int time : {2, 3, 4}) {
        bool next;
        ASSERT_EQ(E_OK, result->next(next));
        ASSERT_TRUE(next);
        EXPECT_EQ(time, result->get_value<int64_t>(1));
        EXPECT_EQ(time == 3, result->is_null(2));
        EXPECT_EQ(2u, result->get_row_record()->get_col_num());
    }
    bool next;
    ASSERT_EQ(E_OK, result->next(next));
    EXPECT_FALSE(next);
    reader.destroy_query_data_set(result);
    auto range = Expression::between("V", Expression::Literal::float64(2.5),
                                     Expression::Literal::float64(3.5));
    ASSERT_EQ(E_OK, reader.query(QueryExpression::create(
                                     {Path("root.shared.v")}, range.release()),
                                 result));
    ASSERT_EQ(E_OK, result->next(next));
    ASSERT_TRUE(next);
    EXPECT_EQ(3, result->get_value<int64_t>(1));
    EXPECT_TRUE(result->is_null(2));
    ASSERT_EQ(E_OK, result->next(next));
    EXPECT_FALSE(next);
    reader.destroy_query_data_set(result);
    auto ambiguous = Expression::is_not_null("v");
    EXPECT_EQ(E_INVALID_ARG,
              reader.query({Path("root.shared.v"), Path("root.other.v")},
                           *ambiguous, result));
    EXPECT_EQ(nullptr, result);
    EXPECT_EQ(E_INVALID_PATH, reader.query({Path()}, *ambiguous, result));
    EXPECT_EQ(nullptr, result);
    auto missing = Expression::is_null("root.shared.unknown");
    EXPECT_EQ(E_COLUMN_NOT_EXIST,
              reader.query({Path("root.shared.v")}, *missing, result));
    EXPECT_EQ(nullptr, result);
}

TEST_F(TsFileReaderTest, MultiPathKeepsNullColumnForSeriesEmptyInRange) {
    const std::string device = "root.t";
    ASSERT_EQ(tsfile_writer_->register_timeseries(
                  device,
                  MeasurementSchema("v1", TSDataType::INT64, TSEncoding::PLAIN,
                                    CompressionType::UNCOMPRESSED)),
              E_OK);
    ASSERT_EQ(tsfile_writer_->register_timeseries(
                  device,
                  MeasurementSchema("v2", TSDataType::INT64, TSEncoding::PLAIN,
                                    CompressionType::UNCOMPRESSED)),
              E_OK);

    // v1 has data only outside the query range; v2 has data inside it.
    TsRecord r1(100, device);
    r1.add_point("v1", static_cast<int64_t>(1));
    ASSERT_EQ(tsfile_writer_->write_record(r1), E_OK);
    TsRecord r2(101, device);
    r2.add_point("v1", static_cast<int64_t>(2));
    ASSERT_EQ(tsfile_writer_->write_record(r2), E_OK);
    TsRecord r3(1000, device);
    r3.add_point("v2", static_cast<int64_t>(20));
    ASSERT_EQ(tsfile_writer_->write_record(r3), E_OK);
    TsRecord r4(1001, device);
    r4.add_point("v2", static_cast<int64_t>(21));
    ASSERT_EQ(tsfile_writer_->write_record(r4), E_OK);
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    storage::TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), E_OK);
    std::vector<std::string> paths = {"root.t.v1", "root.t.v2"};
    storage::ResultSet* result = nullptr;
    ASSERT_EQ(reader.query(paths, 1000, 1001, result), E_OK);
    ASSERT_NE(result, nullptr);

    auto metadata = result->get_metadata();
    ASSERT_EQ(metadata->get_column_count(), 3u);
    ASSERT_EQ(metadata->get_column_name(1), "time");
    ASSERT_EQ(metadata->get_column_name(2), "root.t.v1");
    ASSERT_EQ(metadata->get_column_name(3), "root.t.v2");
    ASSERT_EQ(metadata->get_column_type(2), TSDataType::INT64);
    ASSERT_EQ(metadata->get_column_type(3), TSDataType::INT64);

    bool has_next = false;
    ASSERT_EQ(result->next(has_next), E_OK);
    ASSERT_TRUE(has_next);
    EXPECT_TRUE(result->is_null(2));  // v1 has no data in range -> NULL
    EXPECT_FALSE(result->is_null(3));
    EXPECT_EQ(result->get_value<int64_t>(3), 20);

    ASSERT_EQ(result->next(has_next), E_OK);
    ASSERT_TRUE(has_next);
    EXPECT_TRUE(result->is_null(2));
    EXPECT_FALSE(result->is_null(3));
    EXPECT_EQ(result->get_value<int64_t>(3), 21);

    ASSERT_EQ(result->next(has_next), E_OK);
    EXPECT_FALSE(has_next);

    reader.destroy_query_data_set(result);
    reader.close();
}

TEST_F(TsFileReaderTest, SinglePathEmptyInRangeKeepsColumnWithNoRows) {
    const std::string device = "root.t";
    ASSERT_EQ(tsfile_writer_->register_timeseries(
                  device,
                  MeasurementSchema("v1", TSDataType::INT64, TSEncoding::PLAIN,
                                    CompressionType::UNCOMPRESSED)),
              E_OK);
    TsRecord r1(100, device);
    r1.add_point("v1", static_cast<int64_t>(1));
    ASSERT_EQ(tsfile_writer_->write_record(r1), E_OK);
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    storage::TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), E_OK);
    std::vector<std::string> paths = {"root.t.v1"};
    storage::ResultSet* result = nullptr;
    ASSERT_EQ(reader.query(paths, 1000, 1001, result), E_OK);
    ASSERT_NE(result, nullptr);

    auto metadata = result->get_metadata();
    ASSERT_EQ(metadata->get_column_count(), 2u);
    ASSERT_EQ(metadata->get_column_name(1), "time");
    ASSERT_EQ(metadata->get_column_name(2), "root.t.v1");
    ASSERT_EQ(metadata->get_column_type(2), TSDataType::INT64);

    bool has_next = false;
    ASSERT_EQ(result->next(has_next), E_OK);
    EXPECT_FALSE(has_next);

    reader.destroy_query_data_set(result);
    reader.close();
}

TEST_F(TsFileReaderTest, AlignedQueryKeepsTimestampWithOnlyUnselectedValues) {
    const std::string device = "root.aligned";
    std::vector<MeasurementSchema*> schemas = {
        new MeasurementSchema("s", INT64, PLAIN, UNCOMPRESSED),
        new MeasurementSchema("q", INT32, PLAIN, UNCOMPRESSED),
        new MeasurementSchema("z", INT32, PLAIN, UNCOMPRESSED)};
    ASSERT_EQ(tsfile_writer_->register_aligned_timeseries(device, schemas),
              E_OK);
    for (int32_t time : {1, 2, 3}) {
        TsRecord record(time, device);
        if (time == 2) {
            record.add_point("z", time);
        } else {
            record.add_point("s", static_cast<int64_t>(time));
            record.add_point("q", time);
        }
        ASSERT_EQ(tsfile_writer_->write_record_aligned(record), E_OK);
    }
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    storage::TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), E_OK);
    std::vector<std::string> paths = {device + ".s", device + ".q"};
    storage::ResultSet* result = nullptr;
    ASSERT_EQ(reader.query(paths, 2, 2, result), E_OK);
    ASSERT_NE(result, nullptr);
    auto metadata = result->get_metadata();
    ASSERT_EQ(metadata->get_column_count(), 3u);
    EXPECT_EQ(metadata->get_column_name(2), paths[0]);
    EXPECT_EQ(metadata->get_column_type(2), INT64);
    EXPECT_EQ(metadata->get_column_name(3), paths[1]);
    EXPECT_EQ(metadata->get_column_type(3), INT32);
    bool has_next = false;
    ASSERT_EQ(result->next(has_next), E_OK);
    ASSERT_TRUE(has_next);
    EXPECT_EQ(result->get_row_record()->get_timestamp(), 2);
    EXPECT_TRUE(result->is_null(2));
    EXPECT_TRUE(result->is_null(3));
    ASSERT_EQ(result->next(has_next), E_OK);
    EXPECT_FALSE(has_next);
    reader.destroy_query_data_set(result);
    reader.close();
}

TEST_F(TsFileReaderTest, AllSelectedEmptyInRangeKeepColumnsWithNoRows) {
    const std::string device = "root.t";
    ASSERT_EQ(tsfile_writer_->register_timeseries(
                  device,
                  MeasurementSchema("v1", TSDataType::INT64, TSEncoding::PLAIN,
                                    CompressionType::UNCOMPRESSED)),
              E_OK);
    ASSERT_EQ(tsfile_writer_->register_timeseries(
                  device,
                  MeasurementSchema("v2", TSDataType::INT64, TSEncoding::PLAIN,
                                    CompressionType::UNCOMPRESSED)),
              E_OK);

    TsRecord r1(100, device);
    r1.add_point("v1", static_cast<int64_t>(1));
    ASSERT_EQ(tsfile_writer_->write_record(r1), E_OK);
    TsRecord r2(200, device);
    r2.add_point("v2", static_cast<int64_t>(2));
    ASSERT_EQ(tsfile_writer_->write_record(r2), E_OK);
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    storage::TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), E_OK);
    std::vector<std::string> paths = {"root.t.v1", "root.t.v2"};
    storage::ResultSet* result = nullptr;
    ASSERT_EQ(reader.query(paths, 1000, 1001, result), E_OK);
    ASSERT_NE(result, nullptr);

    auto metadata = result->get_metadata();
    ASSERT_EQ(metadata->get_column_count(), 3u);
    ASSERT_EQ(metadata->get_column_name(1), "time");
    ASSERT_EQ(metadata->get_column_name(2), "root.t.v1");
    ASSERT_EQ(metadata->get_column_name(3), "root.t.v2");
    ASSERT_EQ(metadata->get_column_type(2), TSDataType::INT64);
    ASSERT_EQ(metadata->get_column_type(3), TSDataType::INT64);

    bool has_next = false;
    ASSERT_EQ(result->next(has_next), E_OK);
    EXPECT_FALSE(has_next);

    reader.destroy_query_data_set(result);
    reader.close();
}

// Regression: querying a closed TsFileReader used to dereference the
// already-deleted internal executor and crash with SIGSEGV.  After close()
// every query/execute entry point must return a clear error instead.
TEST_F(TsFileReaderTest, QueryAfterCloseReturnsError) {
    std::string device_path = "device1";
    std::string measurement_name = "temperature";
    common::TSDataType data_type = common::TSDataType::INT32;
    common::TSEncoding encoding = common::TSEncoding::PLAIN;
    common::CompressionType compression_type =
        common::CompressionType::UNCOMPRESSED;
    tsfile_writer_->register_timeseries(
        device_path, storage::MeasurementSchema(measurement_name, data_type,
                                                encoding, compression_type));

    for (int i = 0; i < 2; ++i) {
        TsRecord record(1622505600000 + i * 1000, device_path);
        record.add_point(measurement_name, (int32_t)i);
        ASSERT_EQ(tsfile_writer_->write_record(record), E_OK);
    }
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    std::vector<std::string> select_list = {"device1.temperature"};

    storage::TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), E_OK);

    // A successful query first, so the reader is known-good before closing.
    const int64_t start_time = 1622505599000;
    const int64_t end_time = 1622505602000;
    storage::ResultSet* result_set = nullptr;
    ASSERT_EQ(reader.query(select_list, start_time, end_time, result_set),
              E_OK);
    ASSERT_NE(result_set, nullptr);
    reader.destroy_query_data_set(result_set);

    ASSERT_EQ(reader.close(), E_OK);

    // Querying after close must return a clear error, not crash.
    storage::ResultSet* closed_result_set = nullptr;
    ASSERT_EQ(
        reader.query(select_list, start_time, end_time, closed_result_set),
        common::E_INVALID_ARG);
    ASSERT_EQ(closed_result_set, nullptr);

    // The same guard must hold for the other query entry points.
    ASSERT_EQ(reader.queryByRow(select_list, 0, -1, closed_result_set),
              common::E_INVALID_ARG);
    ASSERT_EQ(closed_result_set, nullptr);
}

// Regression: destroying a result set after the reader is closed must still
// free it (rather than early-returning on the missing executor and leaking).
TEST_F(TsFileReaderTest, DestroyResultSetAfterClose) {
    std::string device_path = "device1";
    std::string measurement_name = "temperature";
    common::TSDataType data_type = common::TSDataType::INT32;
    common::TSEncoding encoding = common::TSEncoding::PLAIN;
    common::CompressionType compression_type =
        common::CompressionType::UNCOMPRESSED;
    tsfile_writer_->register_timeseries(
        device_path, storage::MeasurementSchema(measurement_name, data_type,
                                                encoding, compression_type));

    for (int i = 0; i < 2; ++i) {
        TsRecord record(1622505600000 + i * 1000, device_path);
        record.add_point(measurement_name, (int32_t)i);
        ASSERT_EQ(tsfile_writer_->write_record(record), E_OK);
    }
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    std::vector<std::string> select_list = {"device1.temperature"};

    storage::TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), E_OK);

    const int64_t start_time = 1622505599000;
    const int64_t end_time = 1622505602000;
    storage::ResultSet* result_set = nullptr;
    ASSERT_EQ(reader.query(select_list, start_time, end_time, result_set),
              E_OK);
    ASSERT_NE(result_set, nullptr);

    // Reader-dependent cleanup must run while the reader is still open.
    result_set->close();
    ASSERT_EQ(reader.close(), E_OK);

    // Destroying the result set after close must still delete it (no leak).
    reader.destroy_query_data_set(result_set);
}

// Regression: a non-aligned (tree) scan with a TsBlock capacity smaller than
// a single row spun forever in the query stage.  With capacity 8 bytes and a
// 16-byte row (time INT64 + value INT64), TsBlock::init() computes
// max_row_count_ == 0, so the per-type decode loops report E_OVERFLOW before
// appending anything.  decode_cur_page_data() rewrote that to E_OK with zero
// rows, and the scan iterator retried the same page endlessly.  The fix
// surfaces the impossible capacity as E_INVALID_ARG instead of looping.
TEST_F(TsFileReaderTest, NonAlignedTreeSmallTsBlockDoesNotHang) {
    const std::string device = "root.dev_non_aligned_small_block";
    MeasurementSchema schema("v0", INT64, PLAIN, UNCOMPRESSED);
    ASSERT_EQ(tsfile_writer_->register_timeseries(device, schema), E_OK);

    const int N = 10;
    auto schemas = std::make_shared<std::vector<MeasurementSchema>>(1, schema);
    Tablet tablet(device, schemas, N);
    for (int i = 0; i < N; ++i) {
        ASSERT_EQ(tablet.add_timestamp(i, i), E_OK);
        ASSERT_EQ(tablet.add_value(i, 0u, static_cast<int64_t>(i)), E_OK);
    }
    ASSERT_EQ(tsfile_writer_->write_tablet(tablet), E_OK);
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    uint32_t prev_capacity = common::g_config_value_.tsblock_max_memory_;
    struct Guard {
        uint32_t cap;
        ~Guard() { common::g_config_value_.tsblock_max_memory_ = cap; }
    } guard{prev_capacity};
    common::g_config_value_.tsblock_max_memory_ = 8;

    storage::TsFileIOReader io_reader;
    ASSERT_EQ(io_reader.init(file_name_), E_OK);
    auto device_id = std::make_shared<StringArrayDeviceID>(device);
    storage::TsFileSeriesScanIterator* ssi = nullptr;
    common::PageArena pa;
    pa.init(512, common::MOD_TSFILE_READER);
    ASSERT_EQ(io_reader.alloc_ssi(device_id, "v0", ssi, pa), E_OK);
    ASSERT_NE(ssi, nullptr);

    common::TsBlock* block = nullptr;
    const int ret = ssi->get_next(block, /*alloc_tsblock=*/true);
    EXPECT_EQ(ret, common::E_INVALID_ARG);

    io_reader.revert_ssi(ssi);
}
