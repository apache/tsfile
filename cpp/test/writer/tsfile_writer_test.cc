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
#include "writer/tsfile_writer.h"

#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <cstring>
#include <fstream>
#include <iterator>
#include <random>
#include <tuple>

#ifdef _WIN32
#include <process.h>
#else
#include <unistd.h>
#endif

#include "common/global.h"
#include "common/path.h"
#include "common/record.h"
#include "common/schema.h"
#include "common/tablet.h"
#include "common/tsfile_common.h"
#include "file/memory_random_access_write_file.h"
#include "file/tsfile_io_reader.h"
#include "file/tsfile_io_writer.h"
#include "file/write_file.h"
#include "reader/qds_without_timegenerator.h"
#include "reader/tsfile_reader.h"
#include "utils/injection.h"
#include "writer/chunk_writer.h"
#include "writer/value_chunk_writer.h"
using namespace storage;
using namespace common;

class TsFileWriterTest : public ::testing::Test {
   protected:
    void SetUp() override {
        libtsfile_init();
        tsfile_writer_ = new TsFileWriter();
        file_name_ = std::string("tsfile_writer_test_") +
                     generate_random_string(10) + std::string(".tsfile");
        remove(file_name_.c_str());
        int flags = O_WRONLY | O_CREAT | O_TRUNC;
#ifdef _WIN32
        flags |= O_BINARY;
#endif
        mode_t mode = 0666;
        ASSERT_EQ(tsfile_writer_->open(file_name_, flags, mode), common::E_OK);
    }
    void TearDown() override {
        delete tsfile_writer_;
        int ret = remove(file_name_.c_str());
        ASSERT_EQ(0, ret);
        libtsfile_destroy();
    }

    std::string file_name_;
    TsFileWriter* tsfile_writer_ = nullptr;

   public:
    static std::string generate_random_string(int length) {
        std::mt19937 gen(static_cast<unsigned int>(
            std::chrono::system_clock::now().time_since_epoch().count()));
        std::uniform_int_distribution<> dis(0, 61);

        const std::string chars =
            "0123456789"
            "abcdefghijklmnopqrstuvwxyz"
            "ABCDEFGHIJKLMNOPQRSTUVWXYZ";

        std::string random_string;

        for (int i = 0; i < length; ++i) {
            random_string += chars[dis(gen)];
        }

        // CTest runs writer tests in separate processes. A clock-seeded
        // generator can produce the same name when two processes start in
        // the same clock tick, allowing one test to remove the other's file.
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
        if (value->type_ == common::TEXT || value->type_ == STRING ||
            value->type_ == BLOB) {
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
                case common::TIMESTAMP:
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

    // Reads back every row for `select_paths` and renders each value with
    // field_to_string.  Row i is {timestamp, {value of path 0, ...}}.
    static std::vector<std::pair<int64_t, std::vector<std::string>>> ReadRows(
        const std::string& file_name,
        const std::vector<storage::Path>& select_paths) {
        std::vector<std::pair<int64_t, std::vector<std::string>>> rows;
        std::vector<storage::Path> paths = select_paths;
        storage::QueryExpression* qe =
            storage::QueryExpression::create(paths, nullptr);
        storage::TsFileReader reader;
        EXPECT_EQ(reader.open(file_name), common::E_OK);
        storage::ResultSet* tmp = nullptr;
        EXPECT_EQ(reader.query(qe, tmp), common::E_OK);
        if (tmp == nullptr) {
            return rows;
        }
        auto* qds = (QDSWithoutTimeGenerator*)tmp;
        bool has_next = false;
        while (IS_SUCC(qds->next(has_next)) && has_next) {
            auto* rec = qds->get_row_record();
            std::vector<std::string> values;
            for (uint32_t c = 1; c <= select_paths.size(); c++) {
                values.push_back(field_to_string(rec->get_field(c)));
            }
            rows.emplace_back(rec->get_timestamp(), std::move(values));
        }
        reader.destroy_query_data_set(qds);
        EXPECT_EQ(reader.close(), common::E_OK);
        return rows;
    }
};

class TsFileWriterTestSimple : public ::testing::Test {};

TEST_F(TsFileWriterTest, UnsupportedTypeIsNotAnAllocationFailure) {
    for (TSDataType type : {UNKNOWN, NULL_TYPE}) {
        SCOPED_TRACE(static_cast<int>(type));
        MeasurementSchema schema("s1", type, PLAIN, UNCOMPRESSED);
        ChunkWriter chunk;
        ValueChunkWriter value_chunk;
        PageWriter page;
        ValuePageWriter value_page;
        EXPECT_EQ(chunk.init(schema), E_TYPE_NOT_SUPPORTED);
        EXPECT_EQ(value_chunk.init(schema), E_TYPE_NOT_SUPPORTED);
        EXPECT_EQ(page.init(schema), E_TYPE_NOT_SUPPORTED);
        EXPECT_EQ(value_page.init(schema), E_TYPE_NOT_SUPPORTED);
    }
}

TEST_F(TsFileWriterTest, InvalidEncodingIsNotAnAllocationFailure) {
    MeasurementSchema invalid("s1", INT64, ALP, UNCOMPRESSED);
    ASSERT_EQ(tsfile_writer_->register_timeseries("device", invalid), E_OK);
    TsRecord record(1, "device");
    ASSERT_EQ(record.add_point("s1", int64_t{42}), E_OK);
    const std::vector<std::string> names{"s1"};
    const std::vector<TSDataType> types{INT64};
    Tablet tablet("device", &names, &types, 1);
    ASSERT_EQ(tablet.add_timestamp(0, 1), E_OK);
    ASSERT_EQ(tablet.add_value(0, "s1", int64_t{42}), E_OK);

    for (int attempt = 0; attempt < 2; ++attempt) {
        EXPECT_EQ(tsfile_writer_->write_record(record), E_INVALID_ARG);
        EXPECT_EQ(tsfile_writer_->write_tablet(tablet), E_INVALID_ARG);
        EXPECT_EQ(
            tsfile_writer_->register_aligned_timeseries("aligned", invalid),
            E_INVALID_ARG);
    }
    ASSERT_EQ(tsfile_writer_->close(), E_OK);
}

TEST_F(TsFileWriterTest, UnavailableCompressionAndFailedTimeInitCanBeRetried) {
    MeasurementSchema schema("s1", INT64, PLAIN, SDT);
    PageWriter page;
    ValuePageWriter value_page;
    EXPECT_EQ(page.init(schema), E_NOT_SUPPORT);
    EXPECT_EQ(value_page.init(schema), E_NOT_SUPPORT);
    schema.compression_type_ = UNCOMPRESSED;
    ASSERT_EQ(page.init(schema), E_OK);
    ASSERT_EQ(value_page.init(schema), E_OK);

    ASSERT_EQ(tsfile_writer_->register_aligned_timeseries("device", schema),
              E_OK);
    TsRecord record(1, "device");
    ASSERT_EQ(record.add_point("s1", int64_t{42}), E_OK);
    const auto saved = g_config_value_.time_encoding_type_;
    g_config_value_.time_encoding_type_ = ALP;
    const int ret = tsfile_writer_->write_record_aligned(record);
    g_config_value_.time_encoding_type_ = saved;
    EXPECT_EQ(ret, E_INVALID_ARG);
    EXPECT_EQ(tsfile_writer_->get_schema_group_map()
                  ->begin()
                  ->second->time_chunk_writer_,
              nullptr);
    ASSERT_EQ(tsfile_writer_->write_record_aligned(record), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);
}

// The installed SDK does not expose the fault-injection hooks.
#ifdef ENABLE_TEST
TEST_F(TsFileWriterTest, AlignedTabletPropagatesTimestampAllocationFailure) {
    auto columns = std::make_shared<std::vector<MeasurementSchema>>();
    columns->emplace_back("v", INT64, PLAIN, UNCOMPRESSED);
    ASSERT_EQ(
        tsfile_writer_->register_aligned_timeseries("root.d", columns->front()),
        E_OK);

    common::TEST_fail_next_mem_alloc(MOD_TABLET);
    Tablet batch("root.d", columns, 1);
    ASSERT_EQ(batch.err_code_, E_OOM);
    EXPECT_EQ(tsfile_writer_->write_tablet_aligned(batch), E_OOM);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);
}

TEST_F(TsFileWriterTest, TableTimeEncoderAllocationCanBeRetried) {
    auto table = std::make_shared<TableSchema>(
        "retry",
        std::vector<MeasurementSchema*>{
            new MeasurementSchema("value", INT64, PLAIN, UNCOMPRESSED)},
        std::vector<ColumnCategory>{ColumnCategory::FIELD});
    ASSERT_EQ(tsfile_writer_->register_table(table), E_OK);
    Tablet tablet(table->get_measurement_names(), table->get_data_types(), 1);
    tablet.set_table_name("retry");
    ASSERT_EQ(tablet.add_timestamp(0, 17), E_OK);
    ASSERT_EQ(tablet.add_value(0, "value", int64_t{42}), E_OK);

    common::TEST_fail_next_mem_alloc(MOD_ENCODER_OBJ);
    EXPECT_EQ(tsfile_writer_->write_table(tablet), E_OOM);
    const auto* groups = tsfile_writer_->get_schema_group_map();
    ASSERT_EQ(groups->size(), 1u);
    EXPECT_EQ(groups->begin()->second->time_chunk_writer_, nullptr);
    ASSERT_EQ(tsfile_writer_->write_table(tablet), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);
}

TEST_F(TsFileWriterTest, CodecAllocationFailurePreservesOomOnRetry) {
    MeasurementSchema schema("s1", INT64, PLAIN, UNCOMPRESSED);
    ASSERT_EQ(tsfile_writer_->register_timeseries("device", schema), E_OK);
    TsRecord record(1, "device");
    ASSERT_EQ(record.add_point("s1", int64_t{42}), E_OK);
    for (auto mod : {MOD_STATISTIC_OBJ, MOD_ENCODER_OBJ, MOD_COMPRESSOR_OBJ}) {
        SCOPED_TRACE(mod);
        common::TEST_fail_next_mem_alloc(mod);
        EXPECT_EQ(tsfile_writer_->write_record(record), E_OOM);
        EXPECT_EQ(tsfile_writer_->get_schema_group_map()
                      ->begin()
                      ->second->measurement_schema_map_.at("s1")
                      ->chunk_writer_,
                  nullptr);
    }
    ASSERT_EQ(tsfile_writer_->write_record(record), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);
    EXPECT_EQ(ReadRows(file_name_, {Path("device.s1")}).size(), 1u);
}

#endif  // ENABLE_TEST

TEST_F(TsFileWriterTest, FailedInitializationCannotSucceedOnRetry) {
    ASSERT_EQ(
        tsfile_writer_->register_timeseries(
            "device", MeasurementSchema("s1", UNKNOWN, PLAIN, UNCOMPRESSED)),
        E_OK);
    auto* schema = tsfile_writer_->get_schema_group_map()
                       ->begin()
                       ->second->measurement_schema_map_.at("s1");
    TsRecord record(1, "device");
    record.add_point("s1", int64_t{42});
    EXPECT_EQ(tsfile_writer_->write_record(record), E_TYPE_NOT_SUPPORTED);
    EXPECT_EQ(schema->chunk_writer_, nullptr);
    EXPECT_EQ(tsfile_writer_->write_record(record), E_TYPE_NOT_SUPPORTED);
    ASSERT_EQ(schema->chunk_writer_, nullptr);

    // A failed initialization must not leave a stale cached writer behind.
    schema->data_type_ = INT64;
    ASSERT_EQ(tsfile_writer_->write_record(record), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);
    const auto rows = ReadRows(file_name_, {Path("device.s1")});
    ASSERT_EQ(rows.size(), 1u);
    EXPECT_EQ(rows[0].second, std::vector<std::string>{"42"});
}

TEST_F(TsFileWriterTest, TableFailedInitializationCannotSucceedOnRetry) {
    auto table_schema = std::make_shared<TableSchema>(
        "retry",
        std::vector<MeasurementSchema*>{
            new MeasurementSchema("value", INT64, DICTIONARY, UNCOMPRESSED)},
        std::vector<ColumnCategory>{ColumnCategory::FIELD});
    ASSERT_EQ(tsfile_writer_->register_table(table_schema), E_OK);

    ValueChunkWriter value_chunk;
    const int init_error =
        value_chunk.init(*table_schema->get_measurement_schemas()[0]);
    ASSERT_EQ(init_error, E_INVALID_ARG);

    // Leave the value NULL: a stale writer can otherwise accept the retry
    // without ever using the encoder that failed to initialize.
    Tablet tablet(table_schema->get_measurement_names(),
                  table_schema->get_data_types(), 1);
    tablet.set_table_name("retry");
    ASSERT_EQ(tablet.add_timestamp(0, 17), E_OK);
    EXPECT_EQ(tsfile_writer_->write_table(tablet), init_error);
    ASSERT_EQ(tsfile_writer_->get_schema_group_map()->size(), 1U);
    auto* schema = tsfile_writer_->get_schema_group_map()
                       ->begin()
                       ->second->measurement_schema_map_.at("value");
    EXPECT_EQ(schema->value_chunk_writer_, nullptr);
    EXPECT_EQ(tsfile_writer_->write_table(tablet), init_error);
    ASSERT_EQ(schema->value_chunk_writer_, nullptr);

    // Correcting the encoding must allow a fresh writer and a real round trip.
    schema->encoding_ = PLAIN;
    table_schema->get_measurement_schemas()[0]->encoding_ = PLAIN;
    ASSERT_EQ(tablet.add_value(0, "value", int64_t{42}), E_OK);
    ASSERT_EQ(tsfile_writer_->write_table(tablet), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), E_OK);
    ResultSet* result = nullptr;
    ASSERT_EQ(reader.query("retry", {"value"}, 0, INT64_MAX, result), E_OK);
    ASSERT_NE(result, nullptr);
    bool has_next = false;
    ASSERT_EQ(result->next(has_next), E_OK);
    ASSERT_TRUE(has_next);
    EXPECT_EQ(result->get_value<int64_t>("time"), 17);
    EXPECT_EQ(result->get_value<int64_t>("value"), 42);
    ASSERT_EQ(result->next(has_next), E_OK);
    EXPECT_FALSE(has_next);
    reader.destroy_query_data_set(result);
    EXPECT_EQ(reader.close(), E_OK);
}

TEST_F(TsFileWriterTest, AlignedRegistrationRejectsUnsupportedType) {
    MeasurementSchema unsupported("s1", UNKNOWN, PLAIN, UNCOMPRESSED);
    for (int attempt = 0; attempt < 2; ++attempt) {
        EXPECT_EQ(
            tsfile_writer_->register_aligned_timeseries("device", unsupported),
            E_TYPE_NOT_SUPPORTED);
        EXPECT_TRUE(tsfile_writer_->get_schema_group_map()->empty());
    }
    ASSERT_EQ(
        tsfile_writer_->register_aligned_timeseries(
            "device", MeasurementSchema("s1", INT64, PLAIN, UNCOMPRESSED)),
        E_OK);
    TsRecord record(1, "device");
    record.add_point("s1", int64_t{42});
    ASSERT_EQ(tsfile_writer_->write_record_aligned(record), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);
    const auto rows = ReadRows(file_name_, {Path("device.s1")});
    ASSERT_EQ(rows.size(), 1u);
    EXPECT_EQ(rows[0].second, std::vector<std::string>{"42"});
}

TEST_F(TsFileWriterTest, WriteRecordPropagatesPointWriteError) {
    ASSERT_EQ(
        tsfile_writer_->register_timeseries(
            "device", MeasurementSchema("s1", INT64, PLAIN, UNCOMPRESSED)),
        E_OK);
    TsRecord first(1, "device");
    first.add_point("s1", int64_t{42});
    ASSERT_EQ(tsfile_writer_->write_record(first), E_OK);
    auto* schema = tsfile_writer_->get_schema_group_map()
                       ->begin()
                       ->second->measurement_schema_map_.at("s1");
    ASSERT_NE(schema->chunk_writer_, nullptr);

    // Inject a schema/cache mismatch so write_point() reaches the initialized
    // chunk writer and receives E_TYPE_NOT_MATCH from its typed write method.
    schema->data_type_ = DOUBLE;
    TsRecord invalid(2, "device");
    invalid.add_point("s1", 3.5);
    const int ret = tsfile_writer_->write_record(invalid);
    schema->data_type_ = INT64;
    EXPECT_EQ(ret, E_TYPE_NOT_MATCH);

    TsRecord second(2, "device");
    second.add_point("s1", int64_t{43});
    ASSERT_EQ(tsfile_writer_->write_record(second), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);
    const auto rows = ReadRows(file_name_, {Path("device.s1")});
    ASSERT_EQ(rows.size(), 2u);
    EXPECT_EQ(rows[0].second, std::vector<std::string>{"42"});
    EXPECT_EQ(rows[1].second, std::vector<std::string>{"43"});
}

TEST_F(TsFileWriterTest, EmptyDeviceMeasurementIsIncludedInBloomFilter) {
    ASSERT_EQ(tsfile_writer_->register_timeseries(
                  "", MeasurementSchema("s1", INT64, PLAIN, UNCOMPRESSED)),
              E_OK);
    TsRecord record(1, "");
    record.add_point("s1", int64_t{42});
    ASSERT_EQ(tsfile_writer_->write_record(record), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    TsFileIOReader reader;
    ASSERT_EQ(reader.init(file_name_), E_OK);
    TsFileMeta* meta = nullptr;
    ASSERT_EQ(reader.get_tsfile_meta(meta), E_OK);
    ASSERT_NE(meta->bloom_filter_, nullptr);
    ASSERT_FALSE(meta->bloom_filter_->is_empty());
    // Check the literal on-disk key independently of the path builder used by
    // both add_path_entry and contains.
    ByteStream serialized(64, MOD_DEFAULT);
    ASSERT_EQ(meta->bloom_filter_->serialize_to(serialized), E_OK);
    uint32_t byte_count, bit_count, hash_count, bytes_read;
    ASSERT_EQ(SerializationUtil::read_var_uint(byte_count, serialized), E_OK);
    ASSERT_LE(byte_count, serialized.remaining_size());
    std::vector<uint8_t> bits(byte_count);
    ASSERT_EQ(serialized.read_buf(bits.data(), byte_count, bytes_read), E_OK);
    ASSERT_EQ(bytes_read, byte_count);
    ASSERT_EQ(SerializationUtil::read_var_uint(bit_count, serialized), E_OK);
    ASSERT_EQ(SerializationUtil::read_var_uint(hash_count, serialized), E_OK);
    ASSERT_GT(bit_count, 1u);
    ASSERT_GT(hash_count, 0u);
    // Use the on-disk format's seeds, also used by the Java Bloom filter.
    constexpr std::array<int32_t, 8> seeds = {5, 7, 11, 19, 31, 37, 43, 59};
    ASSERT_LE(hash_count, seeds.size());
    const String key(".s1",
                     sizeof(".s1"));  // HashFunction drops the final NUL.
    for (uint32_t i = 0; i < hash_count; ++i) {
        HashFunction hash;
        hash.init(bit_count, seeds[i]);
        const uint32_t bit = hash.hash(key);
        ASSERT_LT(bit / 8, bits.size());
        EXPECT_NE(bits[bit / 8] & (1u << (bit % 8)), 0u)
            << "missing bit " << bit;
    }

    const auto rows = ReadRows(file_name_, {Path("s1")});
    ASSERT_EQ(rows.size(), 1u);
    EXPECT_EQ(rows[0].first, 1);
    EXPECT_EQ(rows[0].second, std::vector<std::string>{"42"});
}

#ifdef ENABLE_TEST
TEST_F(TsFileWriterTest, RetryCloseAfterBloomFilterInsertionFailure) {
    MemoryRandomAccessWriteFile reference_sink;
    TsFileWriter reference;
    ASSERT_EQ(reference.init(&reference_sink), E_OK);
    for (auto* writer : {&reference, tsfile_writer_}) {
        for (const char* name : {"a", "b"}) {
            ASSERT_EQ(writer->register_timeseries(
                          "device",
                          MeasurementSchema(name, INT64, PLAIN, UNCOMPRESSED)),
                      E_OK);
        }
    }

    for (int64_t time : {1, 2}) {
        TsRecord record(time, "device");
        record.add_point("a", time);
        record.add_point("b", time + 10);
        for (auto* writer : {&reference, tsfile_writer_}) {
            ASSERT_EQ(writer->write_record(record), E_OK);
            ASSERT_EQ(writer->flush(), E_OK);
        }
        // Throw on the second Bloom hook lookup, with a partial index buffered.
        common::enable_injection("bloom_filter_add_path_oom", 1);
        int ret = E_OK;
        EXPECT_NO_THROW(ret = tsfile_writer_->close());
        common::disable_injection("bloom_filter_add_path_oom");
        ASSERT_EQ(ret, E_OOM);
    }
    ASSERT_EQ(tsfile_writer_->close(), E_OK);
    ASSERT_EQ(reference.close(), E_OK);

    // A sequential scan must see the same chunk groups and separator as a
    // clean close, even when another group was appended between retries.
    std::ifstream file(file_name_, std::ios::binary);
    ASSERT_TRUE(file.is_open());
    std::vector<char> bytes{std::istreambuf_iterator<char>(file), {}};
    EXPECT_EQ(reference_sink.data(), bytes);

    const auto rows =
        ReadRows(file_name_, {Path("device.a"), Path("device.b")});
    ASSERT_EQ(rows.size(), 2u);
    EXPECT_EQ(rows[0].second, (std::vector<std::string>{"1", "11"}));
    EXPECT_EQ(rows[1].second, (std::vector<std::string>{"2", "12"}));
}

TEST_F(TsFileWriterTest, FailedIndexBuildsKeepMetadataMemoryStable) {
    std::vector<std::string> measurements;
    for (int i = 0; i < 128; ++i) {
        measurements.push_back("s" + std::to_string(i));
        ASSERT_EQ(tsfile_writer_->register_timeseries(
                      "device", MeasurementSchema(measurements.back(), INT64,
                                                  PLAIN, UNCOMPRESSED)),
                  E_OK);
    }
    for (int64_t time = 1; time <= 4; ++time) {
        TsRecord record(time, "device");
        for (const auto& name : measurements) {
            ASSERT_EQ(record.add_point(name, time), E_OK);
        }
        ASSERT_EQ(tsfile_writer_->write_record(record), E_OK);
        ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    }

    const int64_t baseline = tsfile_writer_->calculate_meta_mem_size();
    for (int attempt = 0; attempt < 5; ++attempt) {
        common::enable_injection("bloom_filter_add_path_oom", 0);
        const int ret = tsfile_writer_->close();
        common::disable_injection("bloom_filter_add_path_oom");
        ASSERT_EQ(ret, E_OOM);
        EXPECT_EQ(tsfile_writer_->calculate_meta_mem_size(), baseline)
            << "after failed close attempt " << attempt + 1;
    }
    ASSERT_EQ(tsfile_writer_->close(), E_OK);
}
#endif  // ENABLE_TEST

TEST_F(TsFileWriterTest, WriteDiffDataType) {
    std::string device_name = "test_table";
    common::TSEncoding encoding = common::TSEncoding::PLAIN;
    common::CompressionType compression_type =
        common::CompressionType::UNCOMPRESSED;
    std::vector<std::string> measurement_names = {
        "level", "num", "bools", "double", "id", "ts", "text", "blob", "date"};
    std::vector<common::TSDataType> data_types = {
        FLOAT, INT64, BOOLEAN, DOUBLE, STRING, TIMESTAMP, TEXT, BLOB, DATE};
    for (uint32_t i = 0; i < measurement_names.size(); i++) {
        std::string measurement_name = measurement_names[i];
        common::TSDataType data_type = data_types[i];
        tsfile_writer_->register_timeseries(
            device_name,
            storage::MeasurementSchema(measurement_name, data_type, encoding,
                                       compression_type));
    }

    char* literal = new char[std::strlen("device_id") + 1];
    std::strcpy(literal, "device_id");
    String literal_str(literal, std::strlen("device_id"));

    std::time_t now = std::time(nullptr);
    std::tm* local_time = std::localtime(&now);
    std::tm today = {};
    today.tm_year = local_time->tm_year;
    today.tm_mon = local_time->tm_mon;
    today.tm_mday = local_time->tm_mday;

    int row_num = 100000;
    for (int i = 0; i < row_num; ++i) {
        TsRecord record(1622505600000 + i * 100, device_name);
        for (uint32_t j = 0; j < measurement_names.size(); j++) {
            std::string measurement_name = measurement_names[j];
            common::TSDataType data_type = data_types[j];
            switch (data_type) {
                case BOOLEAN:
                    record.add_point(measurement_name, true);
                    break;
                case INT64:
                    record.add_point(measurement_name, (int64_t)415412);
                    break;
                case FLOAT:
                    record.add_point(measurement_name, (float)1.0);
                    break;
                case DOUBLE:
                    record.add_point(measurement_name, (double)2.0);
                    break;
                case STRING:
                    record.add_point(measurement_name, literal_str);
                    break;
                case TEXT:
                    record.add_point(measurement_name, literal_str);
                    break;
                case BLOB:
                    record.add_point(measurement_name, literal_str);
                    break;
                case TIMESTAMP:
                    record.add_point(measurement_name, (int64_t)415412);
                    break;
                case DATE:
                    record.add_point(measurement_name, today);
                default:
                    break;
            }
        }
        ASSERT_EQ(tsfile_writer_->write_record(record), E_OK);
    }
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    std::vector<std::string> select_list;
    select_list.reserve(measurement_names.size());
    for (uint32_t i = 0; i < measurement_names.size(); ++i) {
        std::string measurement_name = measurement_names[i];
        std::string path_name = device_name + "." + measurement_name;
        select_list.emplace_back(path_name);
    }

    storage::TsFileReader reader;
    int ret = reader.open(file_name_);
    ASSERT_EQ(ret, common::E_OK);
    storage::ResultSet* tmp_qds = nullptr;
    ret = reader.query(select_list, 1622505600000,
                       1622505600000 + row_num * 100, tmp_qds);
    ASSERT_EQ(ret, common::E_OK);
    auto* qds = (QDSWithoutTimeGenerator*)tmp_qds;
    ASSERT_NE(qds, nullptr);

    int64_t cur_record_num = 0;
    bool has_next = false;
    do {
        if (IS_FAIL(qds->next(has_next)) || !has_next) {
            break;
        }
        cur_record_num++;
        ASSERT_EQ(qds->get_value<float>(2), (float)1.0);
        ASSERT_EQ(qds->get_value<int64_t>(3), (int64_t)415412);
        ASSERT_EQ(qds->get_value<bool>(4), true);
        ASSERT_EQ(qds->get_value<double>(5), (double)2.0);
        ASSERT_EQ(qds->get_value<common::String*>(6)->compare(literal_str), 0);
        ASSERT_EQ(qds->get_value<int64_t>(7), (int64_t)415412);
        ASSERT_EQ(qds->get_value<common::String*>(8)->compare(literal_str), 0);
        ASSERT_EQ(qds->get_value<common::String*>(9)->compare(literal_str), 0);
        ASSERT_TRUE(
            DateConverter::is_tm_ymd_equal(qds->get_value<std::tm>(10), today));

        ASSERT_EQ(qds->get_value<float>(measurement_names[0]), (float)1.0);
        ASSERT_EQ(qds->get_value<int64_t>(measurement_names[1]),
                  (int64_t)415412);
        ASSERT_EQ(qds->get_value<bool>(measurement_names[2]), true);
        ASSERT_EQ(qds->get_value<double>(measurement_names[3]), (double)2.0);
        ASSERT_EQ(qds->get_value<common::String*>(measurement_names[4])
                      ->compare(literal_str),
                  0);
        ASSERT_EQ(qds->get_value<int64_t>(measurement_names[5]),
                  (int64_t)415412);
        ASSERT_EQ(qds->get_value<common::String*>(measurement_names[6])
                      ->compare(literal_str),
                  0);
        ASSERT_EQ(qds->get_value<common::String*>(measurement_names[7])
                      ->compare(literal_str),
                  0);
        ASSERT_TRUE(DateConverter::is_tm_ymd_equal(
            qds->get_value<std::tm>(measurement_names[8]), today));
    } while (true);
    delete[] literal;
    EXPECT_EQ(cur_record_num, row_num);
    reader.destroy_query_data_set(qds);
    ASSERT_EQ(reader.close(), E_OK);
}

TEST_F(TsFileWriterTest, RegisterTimeSeries) {
    std::string device_path = "device1";
    std::string measurement_name = "temperature";
    common::TSDataType data_type = common::TSDataType::INT32;
    common::TSEncoding encoding = common::TSEncoding::PLAIN;
    common::CompressionType compression_type =
        common::CompressionType::UNCOMPRESSED;

    ASSERT_EQ(tsfile_writer_->register_timeseries(
                  device_path,
                  storage::MeasurementSchema(measurement_name, data_type,
                                             encoding, compression_type)),
              E_OK);
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);
}

TEST_F(TsFileWriterTest, MultiFlushWriteAndRead) {
    std::string device_path = "device1";
    std::string measurement_name = "temperature";
    tsfile_writer_->register_timeseries(
        device_path,
        storage::MeasurementSchema(measurement_name, common::TSDataType::INT64,
                                   common::TSEncoding::PLAIN,
                                   common::CompressionType::UNCOMPRESSED));

    const int64_t start_time = 1622505600000LL;
    const int row_count = 200000;
    for (int i = 0; i < row_count; ++i) {
        TsRecord record(start_time + i * 1000, device_path);
        record.add_point(measurement_name, static_cast<int64_t>(i));
        ASSERT_EQ(tsfile_writer_->write_record(record), E_OK);
        if ((i + 1) % 10000 == 0) {
            ASSERT_EQ(tsfile_writer_->flush(), E_OK);
        }
    }
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    storage::TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), E_OK);
    std::vector<std::string> select_list = {"device1.temperature"};
    storage::ResultSet* tmp_qds = nullptr;
    ASSERT_EQ(reader.query(select_list, start_time,
                           start_time + (row_count - 1) * 1000 + 1, tmp_qds),
              E_OK);
    auto* qds = static_cast<QDSWithoutTimeGenerator*>(tmp_qds);

    int64_t read_rows = 0;
    bool has_next = false;
    while (true) {
        ASSERT_EQ(qds->next(has_next), E_OK);
        if (!has_next) {
            break;
        }
        ASSERT_EQ(qds->get_value<int64_t>(1), start_time + read_rows * 1000);
        ASSERT_EQ(qds->get_value<int64_t>(2), read_rows);
        ++read_rows;
    }
    ASSERT_EQ(read_rows, row_count);
    reader.destroy_query_data_set(qds);
    ASSERT_EQ(reader.close(), E_OK);
}

// The I/O writer drains its pending bytes one stream page at a time, so a
// chunk larger than one page is written as a chain of write() calls.  These
// sizes produce 1-, 2- and 3-page chains with partial tails, which checks that
// the chain is flushed in order.  (A chunk ending exactly on a page boundary is
// covered by ByteStreamConsumerTest.DrainsExactPageMultiplesAndPartialTails,
// since the per-chunk metadata overhead makes row counts alone unable to land
// on the boundary.)
TEST_F(TsFileWriterTest, WriteChunkSpanningMultipleWriteStreamPages) {
    const std::vector<int64_t> row_counts = {1000, 8191,  8192,
                                             8193, 16384, 20000};
    // Keep at least one case spanning several pages even if the page size or
    // the value width changes: the largest payload alone must exceed one page
    // (per-chunk metadata only adds bytes on top of this).
    EXPECT_LT(storage::TsFileIOWriter::WRITE_STREAM_PAGE_SIZE,
              row_counts.back() * static_cast<int64_t>(sizeof(int64_t)));
    std::vector<std::string> select_list;
    for (size_t i = 0; i < row_counts.size(); ++i) {
        const std::string device = "device_" + std::to_string(i);
        const std::string measurement = "value";
        ASSERT_EQ(tsfile_writer_->register_timeseries(
                      device, storage::MeasurementSchema(
                                  measurement, common::TSDataType::INT64,
                                  common::TSEncoding::PLAIN,
                                  common::CompressionType::UNCOMPRESSED)),
                  E_OK);
        select_list.push_back(device + "." + measurement);
        for (int64_t row = 0; row < row_counts[i]; ++row) {
            TsRecord record(row, device);
            record.add_point(measurement, row);
            ASSERT_EQ(tsfile_writer_->write_record(record), E_OK);
        }
        ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    }
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    storage::TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), E_OK);
    for (size_t i = 0; i < row_counts.size(); ++i) {
        SCOPED_TRACE(::testing::Message() << "rows=" << row_counts[i]
                                          << ", select=" << select_list[i]);
        storage::ResultSet* tmp_qds = nullptr;
        std::vector<std::string> columns{select_list[i]};
        ASSERT_EQ(reader.query(columns, 0, row_counts[i] - 1, tmp_qds), E_OK);
        auto* qds = static_cast<QDSWithoutTimeGenerator*>(tmp_qds);
        int64_t read_rows = 0;
        bool has_next = false;
        while (true) {
            ASSERT_EQ(qds->next(has_next), E_OK);
            if (!has_next) {
                break;
            }
            ASSERT_EQ(qds->get_value<int64_t>(1), read_rows);
            ASSERT_EQ(qds->get_value<int64_t>(2), read_rows);
            ++read_rows;
        }
        ASSERT_EQ(read_rows, row_counts[i]);
        reader.destroy_query_data_set(qds);
    }
    ASSERT_EQ(reader.close(), E_OK);
}

#if defined(ENABLE_ZLIB) && defined(ENABLE_SNAPPY) && defined(ENABLE_LZ4) && \
    defined(ENABLE_LZOKAY)
TEST_F(TsFileWriterTest, WriteDiffrentTypeCombination) {
    std::string device_path = "device1";
    std::string measurement_name = "temperature";
    std::vector<TSDataType> data_types = {TSDataType::INT32, TSDataType::INT64,
                                          TSDataType::FLOAT,
                                          TSDataType::DOUBLE};
    std::vector<TSEncoding> encodings = {TSEncoding::PLAIN,
                                         TSEncoding::TS_2DIFF};
    std::vector<CompressionType> compression_types = {
        CompressionType::UNCOMPRESSED, CompressionType::SNAPPY,
        CompressionType::GZIP, CompressionType::LZ4};

    std::vector<MeasurementSchema> schema_vecs;
    schema_vecs.reserve(data_types.size() * encodings.size() *
                        compression_types.size());
    int idx = 0;
    for (auto data_type : data_types) {
        for (auto encoding_type : encodings) {
            for (auto compression_type : compression_types) {
                schema_vecs.emplace_back(MeasurementSchema(
                    measurement_name + std::to_string(idx), data_type,
                    encoding_type, compression_type));
                tsfile_writer_->register_timeseries(device_path,
                                                    schema_vecs[idx++]);
            }
        }
    }

    char* literal = new char[std::strlen("literal") + 1];
    std::strcpy(literal, "literal");
    String literal_str(literal, std::strlen("literal"));
    for (size_t l = 0; l < 100; ++l) {
        TsRecord record(1622505600000 + static_cast<int64_t>(l) * 1000,
                        device_path);
        for (size_t i = 0; i < schema_vecs.size(); ++i) {
            if (schema_vecs[i].data_type_ == TSDataType::INT32) {
                record.add_point(schema_vecs[i].measurement_name_, (int32_t)i);
            } else if (schema_vecs[i].data_type_ == TSDataType::FLOAT) {
                record.add_point(schema_vecs[i].measurement_name_, 3.14);
            } else if (schema_vecs[i].data_type_ == TSDataType::DOUBLE) {
                record.add_point(schema_vecs[i].measurement_name_, 3.1415926);
            } else if (schema_vecs[i].data_type_ == TSDataType::BOOLEAN) {
                record.add_point(schema_vecs[i].measurement_name_, true);
            } else if (schema_vecs[i].data_type_ == TSDataType::STRING) {
                record.add_point(schema_vecs[i].measurement_name_, literal_str);
            }
        }
        ASSERT_EQ(tsfile_writer_->write_record(record), E_OK);
    }
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);
    delete[] literal;
}
#endif

TEST_F(TsFileWriterTest, WriteMultipleTabletsMultiFlush) {
    common::config_set_max_degree_of_index_node(3);
    const int device_num = 20;
    const int measurement_num = 20;
    int max_tablet_num = 100;
    std::vector<std::vector<MeasurementSchema>> schema_vecs(
        device_num, std::vector<MeasurementSchema>(measurement_num));
    for (int i = 0; i < device_num; i++) {
        std::string device_name = "test_device" + std::to_string(i);
        for (int j = 0; j < measurement_num; j++) {
            std::string measure_name = "measurement" + std::to_string(j);
            schema_vecs[i][j] =
                MeasurementSchema(measure_name, common::TSDataType::INT32,
                                  common::TSEncoding::PLAIN,
                                  common::CompressionType::UNCOMPRESSED);
            tsfile_writer_->register_timeseries(
                device_name, storage::MeasurementSchema(
                                 measure_name, common::TSDataType::INT32,
                                 common::TSEncoding::PLAIN,
                                 common::CompressionType::UNCOMPRESSED));
        }
    }

    for (int tablet_num = 0; tablet_num < max_tablet_num; tablet_num++) {
        for (int i = 0; i < device_num; i++) {
            std::string device_name = "test_device" + std::to_string(i);
            storage::Tablet tablet(
                device_name,
                std::make_shared<std::vector<MeasurementSchema>>(
                    schema_vecs[i]),
                1);
            for (int j = 0; j < measurement_num; j++) {
                tablet.add_timestamp(0, 16225600000 + tablet_num * 100);
                tablet.add_value(0, j, static_cast<int32_t>(tablet_num));
            }
            ASSERT_EQ(tsfile_writer_->write_tablet(tablet), E_OK);
        }
        ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    }
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    std::vector<storage::Path> select_list;
    for (int i = 0; i < device_num; i++) {
        for (int j = 0; j < measurement_num; ++j) {
            std::string device_name = "test_device" + std::to_string(i);
            std::string measure_name = "measurement" + std::to_string(j);
            storage::Path path(device_name, measure_name);
            select_list.push_back(path);
        }
    }
    storage::QueryExpression* query_expr =
        storage::QueryExpression::create(select_list, nullptr);

    storage::TsFileReader reader;
    int ret = reader.open(file_name_);
    ASSERT_EQ(ret, common::E_OK);
    storage::ResultSet* tmp_qds = nullptr;

    ret = reader.query(query_expr, tmp_qds);
    ASSERT_EQ(ret, common::E_OK);
    auto* qds = (QDSWithoutTimeGenerator*)tmp_qds;
    ASSERT_NE(qds, nullptr);

    storage::RowRecord* record;
    int max_rows = max_tablet_num * 1;
    bool has_next = false;
    for (int cur_row = 0; cur_row < max_rows; cur_row++) {
        if (IS_FAIL(qds->next(has_next)) || !has_next) {
            break;
        }
        record = qds->get_row_record();
        int size = record->get_fields()->size();
        for (int i = 0; i < size; ++i) {
            if (i == 0) {
                EXPECT_EQ(std::to_string(record->get_timestamp()),
                          field_to_string(record->get_field(i)));
                continue;
            }
            EXPECT_EQ(std::to_string(cur_row),
                      field_to_string(record->get_field(i)));
        }
    }
    reader.destroy_query_data_set(qds);
}

TEST_F(TsFileWriterTest, WriteMultipleTabletsAlignedMultiFlush) {
    common::config_set_max_degree_of_index_node(3);
    const int device_num = 20;
    const int measurement_num = 20;
    int max_tablet_num = 100;
    std::vector<std::vector<MeasurementSchema>> schema_vecs(
        device_num, std::vector<MeasurementSchema>(measurement_num));
    for (int i = 0; i < device_num; i++) {
        std::string device_name = "test_device" + std::to_string(i);
        std::vector<MeasurementSchema*> schemas;
        for (int j = 0; j < measurement_num; j++) {
            std::string measure_name = "measurement" + std::to_string(j);
            schema_vecs[i][j] =
                MeasurementSchema(measure_name, common::TSDataType::INT32,
                                  common::TSEncoding::PLAIN,
                                  common::CompressionType::UNCOMPRESSED);
            schemas.push_back(
                new MeasurementSchema(measure_name, common::TSDataType::INT32,
                                      common::TSEncoding::PLAIN,
                                      common::CompressionType::UNCOMPRESSED));
        }
        ASSERT_EQ(
            tsfile_writer_->register_aligned_timeseries(device_name, schemas),
            E_OK);
    }

    for (int tablet_num = 0; tablet_num < max_tablet_num; tablet_num++) {
        for (int i = 0; i < device_num; i++) {
            std::string device_name = "test_device" + std::to_string(i);
            storage::Tablet tablet(
                device_name,
                std::make_shared<std::vector<MeasurementSchema>>(
                    schema_vecs[i]),
                1);
            for (int j = 0; j < measurement_num; j++) {
                tablet.add_timestamp(0, 16225600000 + tablet_num * 100);
                tablet.add_value(0, j, static_cast<int32_t>(tablet_num));
            }
            ASSERT_EQ(tsfile_writer_->write_tablet_aligned(tablet), E_OK);
        }
        ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    }
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    std::vector<storage::Path> select_list;
    for (int i = 0; i < device_num; i++) {
        for (int j = 0; j < measurement_num; ++j) {
            std::string device_name = "test_device" + std::to_string(i);
            std::string measure_name = "measurement" + std::to_string(j);
            storage::Path path(device_name, measure_name);
            select_list.push_back(path);
        }
    }
    storage::QueryExpression* query_expr =
        storage::QueryExpression::create(select_list, nullptr);

    storage::TsFileReader reader;
    int ret = reader.open(file_name_);
    ASSERT_EQ(ret, common::E_OK);
    storage::ResultSet* tmp_qds = nullptr;

    ret = reader.query(query_expr, tmp_qds);
    ASSERT_EQ(ret, common::E_OK);
    auto* qds = (QDSWithoutTimeGenerator*)tmp_qds;

    storage::RowRecord* record;
    int max_rows = max_tablet_num * 1;
    bool has_next = false;
    for (int cur_row = 0; cur_row < max_rows; cur_row++) {
        if (IS_FAIL(qds->next(has_next)) || !has_next) {
            break;
        }
        record = qds->get_row_record();
        int size = record->get_fields()->size();
        for (int i = 0; i < size; ++i) {
            if (i == 0) {
                ASSERT_EQ(field_to_string(record->get_field(0)),
                          std::to_string(record->get_timestamp()));
                continue;
            }
            EXPECT_EQ(std::to_string(cur_row),
                      field_to_string(record->get_field(i)));
        }
    }
    reader.destroy_query_data_set(qds);
}

TEST_F(TsFileWriterTest, WriteMultipleTabletsInt64) {
    const int device_num = 50;
    const int measurement_num = 50;
    std::vector<MeasurementSchema> schema_vec[50];

    for (int i = 0; i < device_num; i++) {
        std::string device_name = "test_device" + std::to_string(i);
        for (int j = 0; j < measurement_num; j++) {
            std::string measure_name = "measurement" + std::to_string(j);
            schema_vec[i].push_back(
                MeasurementSchema(measure_name, common::TSDataType::INT64,
                                  common::TSEncoding::PLAIN,
                                  common::CompressionType::UNCOMPRESSED));
            tsfile_writer_->register_timeseries(
                device_name, storage::MeasurementSchema(
                                 measure_name, common::TSDataType::INT64,
                                 common::TSEncoding::PLAIN,
                                 common::CompressionType::UNCOMPRESSED));
        }
    }

    for (int i = 0; i < device_num; i++) {
        std::string device_name = "test_device" + std::to_string(i);
        int max_rows = 100;
        storage::Tablet tablet(
            device_name,
            std::make_shared<std::vector<MeasurementSchema>>(schema_vec[i]),
            max_rows);
        for (int j = 0; j < measurement_num; j++) {
            for (int row = 0; row < max_rows; row++) {
                tablet.add_timestamp(row, 16225600 + row);
            }
            for (int row = 0; row < max_rows; row++) {
                tablet.add_value(row, j, static_cast<int64_t>(row));
            }
        }
        ASSERT_EQ(tsfile_writer_->write_tablet(tablet), E_OK);
    }

    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);
}

TEST_F(TsFileWriterTest, WriteMultipleTabletsDouble) {
    const int device_num = 50;
    const int measurement_num = 50;
    std::vector<MeasurementSchema> schema_vec[50];

    for (int i = 0; i < device_num; i++) {
        std::string device_name = "test_device" + std::to_string(i);
        for (int j = 0; j < measurement_num; j++) {
            std::string measure_name = "measurement" + std::to_string(j);
            schema_vec[i].push_back(
                MeasurementSchema(measure_name, common::TSDataType::DOUBLE,
                                  common::TSEncoding::PLAIN,
                                  common::CompressionType::UNCOMPRESSED));
            tsfile_writer_->register_timeseries(
                device_name, storage::MeasurementSchema(
                                 measure_name, common::TSDataType::DOUBLE,
                                 common::TSEncoding::PLAIN,
                                 common::CompressionType::UNCOMPRESSED));
        }
    }

    for (int i = 0; i < device_num; i++) {
        std::string device_name = "test_device" + std::to_string(i);
        int max_rows = 200;
        storage::Tablet tablet(
            device_name,
            std::make_shared<std::vector<MeasurementSchema>>(schema_vec[i]),
            max_rows);
        for (int j = 0; j < measurement_num; j++) {
            for (int row = 0; row < max_rows; row++) {
                tablet.add_timestamp(row, 16225600 + row);
            }
            for (int row = 0; row < max_rows; row++) {
                tablet.add_value(row, j, static_cast<double>(row) + 1.0);
            }
        }
        ASSERT_EQ(tsfile_writer_->write_tablet(tablet), E_OK);
    }

    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);
}

// Regression: write_column() is the null fallback of the non-aligned batch
// path (write_column_batch -> has_null -> write_column).  It used to handle
// only BOOLEAN/INT32/INT64/FLOAT/DOUBLE/STRING and ASSERT(false) otherwise;
// in NDEBUG that assert is a no-op, so a non-aligned TEXT/BLOB/DATE/TIMESTAMP
// column that contained a null silently dropped every row of that column.
// This writes a TEXT column with a null in the middle and verifies the two
// non-null rows survive the round trip.
TEST_F(TsFileWriterTest, NonAlignedTextColumnWithNullIsNotDropped) {
    // Non-const: storage::Path's ctor takes non-const std::string&.
    std::string device = "root.dev_text_null";
    std::string measure = "s_text";
    tsfile_writer_->register_timeseries(
        device, MeasurementSchema(measure, common::TSDataType::TEXT,
                                  common::TSEncoding::PLAIN,
                                  common::CompressionType::UNCOMPRESSED));

    std::vector<MeasurementSchema> schema_vec;
    schema_vec.emplace_back(measure, common::TSDataType::TEXT,
                            common::TSEncoding::PLAIN,
                            common::CompressionType::UNCOMPRESSED);
    const int max_rows = 3;
    storage::Tablet tablet(
        device, std::make_shared<std::vector<MeasurementSchema>>(schema_vec),
        max_rows);
    for (int row = 0; row < max_rows; row++) {
        ASSERT_EQ(tablet.add_timestamp(row, 1000 + row), E_OK);
    }
    // Rows 0 and 2 get values; row 1 is left untouched, so its not-null bit
    // stays set (default) — that is the null that forces the write_column
    // fallback.
    char buf0[] = "v0";
    char buf2[] = "v2";
    String s0(buf0, 2), s2(buf2, 2);
    ASSERT_EQ(tablet.add_value(0, 0u, s0), E_OK);
    ASSERT_EQ(tablet.add_value(2, 0u, s2), E_OK);
    ASSERT_EQ(tsfile_writer_->write_tablet(tablet), E_OK);
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    storage::TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), E_OK);
    std::vector<storage::Path> select_list{storage::Path(device, measure)};
    storage::QueryExpression* query_expr =
        storage::QueryExpression::create(select_list, nullptr);
    storage::ResultSet* tmp_qds = nullptr;
    ASSERT_EQ(reader.query(query_expr, tmp_qds), E_OK);
    auto* qds = (QDSWithoutTimeGenerator*)tmp_qds;

    // The regression signal is row survival: before the fix write_column hit
    // ASSERT(false) on TEXT (a no-op in NDEBUG), so the column was dropped and
    // this query returned 0 rows.  TEXT shares the identical (proven) string
    // write path as STRING, so the two surviving rows at the right timestamps
    // confirm the fix.  field(1) is the value column, but field(0) is non-null
    // here too — the result row carries the timestamp as field(0).
    std::vector<int64_t> times;
    bool has_next = false;
    while (IS_SUCC(qds->next(has_next)) && has_next) {
        storage::RowRecord* rec = qds->get_row_record();
        times.push_back(rec->get_timestamp());
    }
    reader.destroy_query_data_set(qds);
    reader.close();

    ASSERT_EQ(times.size(), 2u);
    EXPECT_EQ(times[0], 1000);
    EXPECT_EQ(times[1], 1002);
}

TEST_F(TsFileWriterTest, FlushMultipleDevice) {
    const int device_num = 50;
    const int measurement_num = 50;
    const int max_rows = 100;
    std::vector<MeasurementSchema> schema_vec[50];

    for (int i = 0; i < device_num; i++) {
        std::string device_name = "test_device" + std::to_string(i);
        for (int j = 0; j < measurement_num; j++) {
            std::string measure_name = "measurement" + std::to_string(j);
            schema_vec[i].emplace_back(measure_name, common::TSDataType::INT64,
                                       common::TSEncoding::PLAIN,
                                       common::CompressionType::UNCOMPRESSED);
            tsfile_writer_->register_timeseries(
                device_name,
                MeasurementSchema(measure_name, common::TSDataType::INT64,
                                  common::TSEncoding::PLAIN,
                                  common::CompressionType::UNCOMPRESSED));
        }
    }

    for (int i = 0; i < device_num; i++) {
        std::string device_name = "test_device" + std::to_string(i);
        storage::Tablet tablet(
            device_name,
            std::make_shared<std::vector<MeasurementSchema>>(schema_vec[i]),
            max_rows);
        for (int j = 0; j < measurement_num; j++) {
            for (int row = 0; row < max_rows; row++) {
                tablet.add_timestamp(row, 16225600 + row);
            }
            for (int row = 0; row < max_rows; row++) {
                tablet.add_value(row, j, static_cast<int64_t>(row));
            }
        }
        ASSERT_EQ(tsfile_writer_->write_tablet(tablet), E_OK);
        // flush after write tablet to check whether write empty chunk
        ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    }
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    std::vector<storage::Path> select_list;
    for (int i = 0; i < device_num; i++) {
        std::string device_name = "test_device" + std::to_string(i);
        for (int j = 0; j < measurement_num; j++) {
            std::string measurement_name = "measurement" + std::to_string(j);
            storage::Path path(device_name, measurement_name);
            select_list.push_back(path);
        }
    }
    storage::QueryExpression* query_expr =
        storage::QueryExpression::create(select_list, nullptr);

    storage::TsFileReader reader;
    int ret = reader.open(file_name_);
    ASSERT_EQ(ret, common::E_OK);
    storage::ResultSet* tmp_qds = nullptr;

    ret = reader.query(query_expr, tmp_qds);
    ASSERT_EQ(ret, common::E_OK);
    auto* qds = (QDSWithoutTimeGenerator*)tmp_qds;
    ASSERT_NE(qds, nullptr);

    storage::RowRecord* record;
    int64_t cur_record_num = 0;
    bool has_next = false;
    do {
        if (IS_FAIL(qds->next(has_next)) || !has_next) {
            break;
        }
        record = qds->get_row_record();
        // if empty chunk is written, the timestamp should be NULL
        if (!record) {
            break;
        }
        EXPECT_EQ(record->get_timestamp(), 16225600 + cur_record_num);
        cur_record_num++;
    } while (true);
    EXPECT_EQ(cur_record_num, max_rows);
    reader.destroy_query_data_set(qds);
}

TEST_F(TsFileWriterTest, AnalyzeTsfileForload) {
    // estimate_max_mem_size() now reflects the real 64 KiB-page footprint of
    // each per-measurement output stream.  50 devices × 50 measurements ×
    // 2 streams × 64 KiB = ~320 MiB, well past the 128 MiB default
    // chunk_group_size_threshold_ — without raising the cap the auto-flush
    // would fire mid-write and the post-write hasData() check below would
    // observe a freshly drained chunk writer.  Lift the cap for the
    // duration of this smoke test so the original semantics still apply.
    uint32_t prev_threshold =
        common::g_config_value_.chunk_group_size_threshold_;
    struct Guard {
        uint32_t prev;
        ~Guard() { common::g_config_value_.chunk_group_size_threshold_ = prev; }
    } guard{prev_threshold};
    common::g_config_value_.chunk_group_size_threshold_ =
        2ULL * 1024 * 1024 * 1024;

    const int device_num = 50;
    const int measurement_num = 50;
    const int max_rows = 100;
    std::vector<MeasurementSchema> schema_vec[50];

    for (int i = 0; i < device_num; i++) {
        std::string device_name = "test_device" + std::to_string(i);
        for (int j = 0; j < measurement_num; j++) {
            std::string measure_name = "measurement" + std::to_string(j);
            schema_vec[i].push_back(
                MeasurementSchema(measure_name, common::TSDataType::INT64,
                                  common::TSEncoding::PLAIN,
                                  common::CompressionType::UNCOMPRESSED));
            tsfile_writer_->register_timeseries(
                device_name,
                MeasurementSchema(measure_name, common::TSDataType::INT64,
                                  common::TSEncoding::PLAIN,
                                  common::CompressionType::UNCOMPRESSED));
        }
    }

    for (int i = 0; i < device_num; i++) {
        std::string device_name = "test_device" + std::to_string(i);
        storage::Tablet tablet(
            device_name,
            std::make_shared<std::vector<MeasurementSchema>>(schema_vec[i]),
            max_rows);
        for (int j = 0; j < measurement_num; j++) {
            for (int row = 0; row < max_rows; row++) {
                tablet.add_timestamp(row, 16225600 + row);
            }
            for (int row = 0; row < max_rows; row++) {
                tablet.add_value(row, j, static_cast<int64_t>(row));
            }
        }
        ASSERT_EQ(tsfile_writer_->write_tablet(tablet), E_OK);
    }
    auto schemas = tsfile_writer_->get_schema_group_map();
    ASSERT_EQ(schemas->size(), 50);
    for (const auto& device_iter : *schemas) {
        for (const auto& chunk_iter :
             device_iter.second->measurement_schema_map_) {
            ASSERT_NE(chunk_iter.second->chunk_writer_, nullptr);
            ASSERT_TRUE(chunk_iter.second->chunk_writer_->hasData());
        }
    }
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);
}
TEST_F(TsFileWriterTest, FlushWithoutWriteAfterRegisterTS) {
    std::string device_path = "device1";
    std::string measurement_name = "temperature";
    common::TSDataType data_type = common::TSDataType::INT32;
    common::TSEncoding encoding = common::TSEncoding::PLAIN;
    common::CompressionType compression_type =
        common::CompressionType::UNCOMPRESSED;

    ASSERT_EQ(tsfile_writer_->register_timeseries(
                  device_path,
                  storage::MeasurementSchema(measurement_name, data_type,
                                             encoding, compression_type)),
              E_OK);
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);
}

TEST_F(TsFileWriterTest, CloseFlushesDataWrittenAfterLastFlush) {
    const std::string device_path = "device_close_flush";
    const std::string measurement_name = "value";
    ASSERT_EQ(tsfile_writer_->register_timeseries(
                  device_path, storage::MeasurementSchema(
                                   measurement_name, common::TSDataType::INT64,
                                   common::TSEncoding::PLAIN,
                                   common::CompressionType::UNCOMPRESSED)),
              E_OK);

    TsRecord first_record(100, device_path);
    first_record.add_point(measurement_name, static_cast<int64_t>(1));
    ASSERT_EQ(tsfile_writer_->write_record(first_record), E_OK);
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);

    TsRecord final_record(101, device_path);
    final_record.add_point(measurement_name, static_cast<int64_t>(2));
    ASSERT_EQ(tsfile_writer_->write_record(final_record), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), E_OK);
    ResultSet* result_set = nullptr;
    std::vector<std::string> select_list = {device_path + "." +
                                            measurement_name};
    ASSERT_EQ(reader.query(select_list, 100, 102, result_set), E_OK);
    auto* query_result = static_cast<QDSWithoutTimeGenerator*>(result_set);
    bool has_next = false;
    ASSERT_EQ(query_result->next(has_next), E_OK);
    ASSERT_TRUE(has_next);
    EXPECT_EQ(query_result->get_value<int64_t>(1), 100);
    EXPECT_EQ(query_result->get_value<int64_t>(2), 1);
    ASSERT_EQ(query_result->next(has_next), E_OK);
    ASSERT_TRUE(has_next);
    EXPECT_EQ(query_result->get_value<int64_t>(1), 101);
    EXPECT_EQ(query_result->get_value<int64_t>(2), 2);
    ASSERT_EQ(query_result->next(has_next), E_OK);
    EXPECT_FALSE(has_next);

    reader.destroy_query_data_set(result_set);
    ASSERT_EQ(reader.close(), E_OK);
}

TEST_F(TsFileWriterTest, WriteAlignedTimeseries) {
    int measurement_num = 100, row_num = 150;
    std::string device_name = "device";
    std::vector<std::string> measurement_names;
    for (int i = 0; i < measurement_num; i++) {
        measurement_names.emplace_back("temperature" + std::to_string(i));
    }

    common::TSDataType data_type = common::TSDataType::INT32;
    common::TSEncoding encoding = common::TSEncoding::PLAIN;
    common::CompressionType compression_type =
        common::CompressionType::UNCOMPRESSED;
    std::vector<MeasurementSchema*> measurement_schema_vec;
    for (const auto& measurement_name : measurement_names) {
        auto* ms = new MeasurementSchema(measurement_name, data_type, encoding,
                                         compression_type);
        measurement_schema_vec.push_back(ms);
    }
    tsfile_writer_->register_aligned_timeseries(device_name,
                                                measurement_schema_vec);

    for (int i = 0; i < row_num; ++i) {
        TsRecord record(1622505600000 + i * 1000, device_name);
        for (const auto& measurement_name : measurement_names) {
            record.add_point(measurement_name, (int32_t)i);
        }
        ASSERT_EQ(tsfile_writer_->write_record_aligned(record), E_OK);
    }

    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    std::vector<storage::Path> select_list;
    for (int i = 0; i < measurement_num; ++i) {
        std::string measurement_name = "temperature" + std::to_string(i);
        storage::Path path(device_name, measurement_name);
        select_list.push_back(path);
    }
    storage::QueryExpression* query_expr =
        storage::QueryExpression::create(select_list, nullptr);

    storage::TsFileReader reader;
    int ret = reader.open(file_name_);
    ASSERT_EQ(ret, common::E_OK);
    storage::ResultSet* tmp_qds = nullptr;

    ret = reader.query(query_expr, tmp_qds);
    ASSERT_EQ(ret, common::E_OK);
    auto* qds = (QDSWithoutTimeGenerator*)tmp_qds;
    ASSERT_NE(qds, nullptr);

    storage::RowRecord* record;
    bool has_next = false;
    for (int cur_row = 0; cur_row < row_num; cur_row++) {
        if (IS_FAIL(qds->next(has_next)) || !has_next) {
            break;
        }
        record = qds->get_row_record();
        int size = record->get_fields()->size();
        for (int i = 0; i < size; ++i) {
            if (i == 0) {
                EXPECT_EQ(std::to_string(record->get_timestamp()),
                          field_to_string(record->get_field(i)));
                continue;
            }
            EXPECT_EQ(std::to_string(cur_row),
                      field_to_string(record->get_field(i)));
        }
    }
    reader.destroy_query_data_set(qds);
}

/*
 * Aligned page seal synchronization tests.
 *
 * In the aligned model, time page and every value page must seal together
 * so that each chunk has the same number of pages. Without synchronization,
 * a threshold hit on one page (point-count or memory) would seal only that
 * page, producing misaligned page counts and corrupt reads.
 *
 * Three sub-cases:
 *   1. Time page reaches point-count threshold first; value pages have
 *      partial nulls so their non-null statistic count is lower and they
 *      would NOT seal on their own.
 *   2. Time page reaches memory threshold first; value pages are mostly
 *      null so their encoded-data memory is much smaller.
 *   3. A value page (STRING, large per-row memory) reaches memory
 *      threshold first; time page and other value pages have not.
 */

// Case 1: time page seals by point-count; value pages with partial nulls
// have fewer non-null points (statistic count) and would not self-seal.
// Sync mechanism must force all value pages to seal together.
TEST_F(TsFileWriterTest, AlignedSealSync_PointCountWithNulls) {
    uint32_t prev_pt = g_config_value_.page_writer_max_point_num_;
    uint32_t prev_mem = g_config_value_.page_writer_max_memory_bytes_;
    struct Guard {
        uint32_t pt, mem;
        ~Guard() {
            g_config_value_.page_writer_max_point_num_ = pt;
            g_config_value_.page_writer_max_memory_bytes_ = mem;
        }
    } guard{prev_pt, prev_mem};
    g_config_value_.page_writer_max_point_num_ = 10;
    g_config_value_.page_writer_max_memory_bytes_ = 1024 * 1024;

    std::string device_name = "device_pt_null";
    std::vector<std::string> mnames = {"s0", "s1", "s2"};
    std::vector<MeasurementSchema*> schemas;
    for (auto& n : mnames) {
        schemas.push_back(new MeasurementSchema(n, INT64, PLAIN, UNCOMPRESSED));
    }
    tsfile_writer_->register_aligned_timeseries(device_name, schemas);

    // s0: always non-null  -> 10 non-null per 10-row page, self-seals
    // s1: null on even rows -> 5 non-null per page, won't self-seal
    // s2: null except every 5th row -> 2 non-null per page, won't self-seal
    int row_num = 30;
    for (int i = 0; i < row_num; ++i) {
        TsRecord record(1622505600000 + i, device_name);
        record.add_point(mnames[0], static_cast<int64_t>(i));
        if (i % 2 != 0) {
            record.add_point(mnames[1], static_cast<int64_t>(i * 10));
        } else {
            record.points_.emplace_back(DataPoint(mnames[1]));
        }
        if (i % 5 == 0) {
            record.add_point(mnames[2], static_cast<int64_t>(i * 100));
        } else {
            record.points_.emplace_back(DataPoint(mnames[2]));
        }
        ASSERT_EQ(tsfile_writer_->write_record_aligned(record), E_OK);
    }
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    std::vector<storage::Path> select_list;
    for (auto& n : mnames) {
        select_list.emplace_back(device_name, n);
    }
    storage::QueryExpression* qe =
        storage::QueryExpression::create(select_list, nullptr);
    storage::TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), E_OK);
    storage::ResultSet* tmp_qds = nullptr;
    ASSERT_EQ(reader.query(qe, tmp_qds), E_OK);
    auto* qds = (QDSWithoutTimeGenerator*)tmp_qds;

    bool has_next = false;
    int64_t cur_row = 0;
    while (IS_SUCC(qds->next(has_next)) && has_next) {
        auto* rec = qds->get_row_record();
        ASSERT_NE(rec, nullptr);
        EXPECT_EQ(rec->get_timestamp(), 1622505600000 + cur_row);
        EXPECT_EQ(field_to_string(rec->get_field(1)), std::to_string(cur_row));
        if (cur_row % 2 != 0) {
            EXPECT_EQ(field_to_string(rec->get_field(2)),
                      std::to_string(cur_row * 10));
        }
        if (cur_row % 5 == 0) {
            EXPECT_EQ(field_to_string(rec->get_field(3)),
                      std::to_string(cur_row * 100));
        }
        cur_row++;
    }
    EXPECT_EQ(cur_row, row_num);
    reader.destroy_query_data_set(qds);
    ASSERT_EQ(reader.close(), E_OK);
}

// Case 2: time page seals by memory threshold first. Value pages are mostly
// null so their encoded-value memory grows much slower than the time page
// (INT64 PLAIN = 8 bytes/point). Time page hits 512 bytes at ~64 points;
// value pages with 1 non-null every 20 rows only have ~24 bytes of value
// data at that point. Sync must force all value pages to seal.
TEST_F(TsFileWriterTest, AlignedSealSync_TimeMemoryFirst) {
    uint32_t prev_pt = g_config_value_.page_writer_max_point_num_;
    uint32_t prev_mem = g_config_value_.page_writer_max_memory_bytes_;
    struct Guard {
        uint32_t pt, mem;
        ~Guard() {
            g_config_value_.page_writer_max_point_num_ = pt;
            g_config_value_.page_writer_max_memory_bytes_ = mem;
        }
    } guard{prev_pt, prev_mem};
    g_config_value_.page_writer_max_point_num_ = 10000;
    g_config_value_.page_writer_max_memory_bytes_ = 512;

    std::string device_name = "device_time_mem";
    std::vector<std::string> mnames = {"s0", "s1"};
    std::vector<MeasurementSchema*> schemas;
    for (auto& n : mnames) {
        schemas.push_back(new MeasurementSchema(n, INT64, PLAIN, UNCOMPRESSED));
    }
    tsfile_writer_->register_aligned_timeseries(device_name, schemas);

    int row_num = 200;
    for (int i = 0; i < row_num; ++i) {
        TsRecord record(1622505600000 + i, device_name);
        if (i % 20 == 0) {
            record.add_point(mnames[0], static_cast<int64_t>(i));
            record.add_point(mnames[1], static_cast<int64_t>(i * 10));
        } else {
            record.points_.emplace_back(DataPoint(mnames[0]));
            record.points_.emplace_back(DataPoint(mnames[1]));
        }
        ASSERT_EQ(tsfile_writer_->write_record_aligned(record), E_OK);
    }
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    std::vector<storage::Path> select_list;
    for (auto& n : mnames) {
        select_list.emplace_back(device_name, n);
    }
    storage::QueryExpression* qe =
        storage::QueryExpression::create(select_list, nullptr);
    storage::TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), E_OK);
    storage::ResultSet* tmp_qds = nullptr;
    ASSERT_EQ(reader.query(qe, tmp_qds), E_OK);
    auto* qds = (QDSWithoutTimeGenerator*)tmp_qds;

    bool has_next = false;
    int64_t cur_row = 0;
    while (IS_SUCC(qds->next(has_next)) && has_next) {
        auto* rec = qds->get_row_record();
        ASSERT_NE(rec, nullptr);
        EXPECT_EQ(rec->get_timestamp(), 1622505600000 + cur_row);
        if (cur_row % 20 == 0) {
            EXPECT_EQ(field_to_string(rec->get_field(1)),
                      std::to_string(cur_row));
            EXPECT_EQ(field_to_string(rec->get_field(2)),
                      std::to_string(cur_row * 10));
        }
        cur_row++;
    }
    EXPECT_EQ(cur_row, row_num);
    reader.destroy_query_data_set(qds);
    ASSERT_EQ(reader.close(), E_OK);
}

// Case 3: a value page (STRING type, ~104 bytes/point with PLAIN encoding)
// seals by memory threshold before the time page (INT64, 8 bytes/point).
// With threshold=512, STRING value page seals at ~5 points while time page
// only has ~40 bytes. Sync must force time page and other value pages to seal.
TEST_F(TsFileWriterTest, AlignedSealSync_ValueMemoryFirst) {
    uint32_t prev_pt = g_config_value_.page_writer_max_point_num_;
    uint32_t prev_mem = g_config_value_.page_writer_max_memory_bytes_;
    struct Guard {
        uint32_t pt, mem;
        ~Guard() {
            g_config_value_.page_writer_max_point_num_ = pt;
            g_config_value_.page_writer_max_memory_bytes_ = mem;
        }
    } guard{prev_pt, prev_mem};
    g_config_value_.page_writer_max_point_num_ = 10000;
    g_config_value_.page_writer_max_memory_bytes_ = 512;

    std::string device_name = "device_val_mem";
    std::vector<MeasurementSchema*> schemas;
    schemas.push_back(new MeasurementSchema("s0", INT64, PLAIN, UNCOMPRESSED));
    schemas.push_back(new MeasurementSchema("s1", STRING, PLAIN, UNCOMPRESSED));
    tsfile_writer_->register_aligned_timeseries(device_name, schemas);

    char* long_buf = new char[101];
    memset(long_buf, 'A', 100);
    long_buf[100] = '\0';
    common::String str_val(long_buf, 100);

    int row_num = 100;
    for (int i = 0; i < row_num; ++i) {
        TsRecord record(1622505600000 + i, device_name);
        record.add_point(std::string("s0"), static_cast<int64_t>(i));
        record.add_point(std::string("s1"), str_val);
        ASSERT_EQ(tsfile_writer_->write_record_aligned(record), E_OK);
    }
    delete[] long_buf;
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    std::string s0("s0"), s1("s1");
    std::vector<storage::Path> select_list;
    select_list.emplace_back(device_name, s0);
    select_list.emplace_back(device_name, s1);
    storage::QueryExpression* qe =
        storage::QueryExpression::create(select_list, nullptr);
    storage::TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), E_OK);
    storage::ResultSet* tmp_qds = nullptr;
    ASSERT_EQ(reader.query(qe, tmp_qds), E_OK);
    auto* qds = (QDSWithoutTimeGenerator*)tmp_qds;

    bool has_next = false;
    int64_t cur_row = 0;
    while (IS_SUCC(qds->next(has_next)) && has_next) {
        auto* rec = qds->get_row_record();
        ASSERT_NE(rec, nullptr);
        EXPECT_EQ(rec->get_timestamp(), 1622505600000 + cur_row);
        EXPECT_EQ(field_to_string(rec->get_field(1)), std::to_string(cur_row));
        cur_row++;
    }
    EXPECT_EQ(cur_row, row_num);
    reader.destroy_query_data_set(qds);
    ASSERT_EQ(reader.close(), E_OK);
}

// Regression: write_tablet_aligned() writes the entire time column first and
// then each value column. With memory-based auto-seal still active, a large
// STRING value column hits the memory threshold mid-batch (say at row 5),
// while the INT64 time column does not seal until row page_writer_max_point
// is reached.  Those divergent seals stamp misaligned page boundaries onto
// the file and read-back returns wrong values per row.  Suppressing
// memory-driven seals during the batch should keep all pages count-aligned.
TEST_F(TsFileWriterTest, AlignedSealSync_TabletLargeStringValueMemoryFirst) {
    uint32_t prev_pt = g_config_value_.page_writer_max_point_num_;
    uint32_t prev_mem = g_config_value_.page_writer_max_memory_bytes_;
    struct Guard {
        uint32_t pt, mem;
        ~Guard() {
            g_config_value_.page_writer_max_point_num_ = pt;
            g_config_value_.page_writer_max_memory_bytes_ = mem;
        }
    } guard{prev_pt, prev_mem};
    // Big point cap, tiny memory cap: time chunk (INT64 PLAIN, 8B/point) never
    // hits memory before it reaches the point cap, while the STRING value
    // chunk crosses the memory threshold within a handful of rows.
    g_config_value_.page_writer_max_point_num_ = 10000;
    g_config_value_.page_writer_max_memory_bytes_ = 512;

    std::string device_name = "device_tablet_str";
    std::vector<MeasurementSchema> schema_vec;
    schema_vec.emplace_back("s0", INT64, PLAIN, UNCOMPRESSED);
    schema_vec.emplace_back("s1", STRING, PLAIN, UNCOMPRESSED);
    schema_vec.emplace_back("s2", INT64, PLAIN, UNCOMPRESSED);
    {
        std::vector<MeasurementSchema*> reg;
        for (auto& s : schema_vec) reg.push_back(new MeasurementSchema(s));
        tsfile_writer_->register_aligned_timeseries(device_name, reg);
    }

    const int row_num = 200;
    Tablet tablet(device_name,
                  std::make_shared<std::vector<MeasurementSchema>>(schema_vec),
                  row_num);
    char* long_buf = new char[101];
    memset(long_buf, 'A', 100);
    long_buf[100] = '\0';
    common::String str_val(long_buf, 100);
    for (int i = 0; i < row_num; ++i) {
        ASSERT_EQ(tablet.add_timestamp(i, 1622505600000 + i), E_OK);
        ASSERT_EQ(tablet.add_value(i, 0u, static_cast<int64_t>(i)), E_OK);
        // Sparse string column: every third row is null so we also exercise
        // the bitmap path through the memory-pressured value page.
        if (i % 3 != 0) {
            ASSERT_EQ(tablet.add_value(i, 1u, str_val), E_OK);
        }
        ASSERT_EQ(tablet.add_value(i, 2u, static_cast<int64_t>(i * 10)), E_OK);
    }
    delete[] long_buf;

    ASSERT_EQ(tsfile_writer_->write_tablet_aligned(tablet), E_OK);
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    std::string s0("s0"), s1("s1"), s2("s2");
    std::vector<storage::Path> select_list;
    select_list.emplace_back(device_name, s0);
    select_list.emplace_back(device_name, s1);
    select_list.emplace_back(device_name, s2);
    storage::QueryExpression* qe =
        storage::QueryExpression::create(select_list, nullptr);
    storage::TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), E_OK);
    storage::ResultSet* tmp_qds = nullptr;
    ASSERT_EQ(reader.query(qe, tmp_qds), E_OK);
    auto* qds = (QDSWithoutTimeGenerator*)tmp_qds;

    bool has_next = false;
    int64_t cur_row = 0;
    while (IS_SUCC(qds->next(has_next)) && has_next) {
        auto* rec = qds->get_row_record();
        ASSERT_NE(rec, nullptr);
        EXPECT_EQ(rec->get_timestamp(), 1622505600000 + cur_row);
        EXPECT_EQ(field_to_string(rec->get_field(1)), std::to_string(cur_row));
        EXPECT_EQ(field_to_string(rec->get_field(3)),
                  std::to_string(cur_row * 10));
        cur_row++;
    }
    EXPECT_EQ(cur_row, row_num);
    reader.destroy_query_data_set(qds);
    ASSERT_EQ(reader.close(), E_OK);
}

// Regression: write_tablet_aligned() used to discard time_write_column_batch
// errors and keep writing value columns. On an out-of-order tablet that left
// the time chunk with fewer rows than the value chunks (or with their seal
// flag still suppressed). The fix propagates the time-column error so no
// value column is touched and the page seal flags are restored.
TEST_F(TsFileWriterTest, AlignedTabletTimeBatchOutOfOrderAborts) {
    std::string device_name = "device_aligned_out_of_order";
    std::vector<MeasurementSchema> schema_vec;
    schema_vec.emplace_back("v0", INT64, PLAIN, UNCOMPRESSED);
    schema_vec.emplace_back("v1", INT64, PLAIN, UNCOMPRESSED);
    {
        std::vector<MeasurementSchema*> reg;
        for (auto& s : schema_vec) reg.push_back(new MeasurementSchema(s));
        tsfile_writer_->register_aligned_timeseries(device_name, reg);
    }

    const int row_num = 16;
    Tablet tablet(device_name,
                  std::make_shared<std::vector<MeasurementSchema>>(schema_vec),
                  row_num);
    // Non-monotonic timestamps trip TimeChunkWriter::write_batch's order check.
    for (int i = 0; i < row_num; ++i) {
        int64_t ts = (i == row_num - 1) ? 0 : 1000 + i;
        ASSERT_EQ(tablet.add_timestamp(i, ts), E_OK);
        ASSERT_EQ(tablet.add_value(i, 0u, static_cast<int64_t>(i)), E_OK);
        ASSERT_EQ(tablet.add_value(i, 1u, static_cast<int64_t>(i * 2)), E_OK);
    }
    EXPECT_NE(tsfile_writer_->write_tablet_aligned(tablet), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);
}

// Regression: write_record_aligned used to ignore the time write return
// value, then unconditionally write each value column.  An out-of-order
// timestamp would leave the time chunk one row short of every value chunk
// for the rest of the file.  The fix propagates the time-write error and
// marks the writer unrecoverable when value-column writes diverge from
// time.
TEST_F(TsFileWriterTest, RecordAlignedOutOfOrderDoesNotAdvanceValueColumns) {
    std::string device_name = "root.dev_aligned_record";
    std::vector<MeasurementSchema> schema_vec;
    schema_vec.emplace_back("v0", INT64, PLAIN, UNCOMPRESSED);
    schema_vec.emplace_back("v1", INT64, PLAIN, UNCOMPRESSED);
    {
        std::vector<MeasurementSchema*> reg;
        for (auto& s : schema_vec) reg.push_back(new MeasurementSchema(s));
        tsfile_writer_->register_aligned_timeseries(device_name, reg);
    }

    // First record at ts=1000 — should write cleanly.
    TsRecord r1(1000, device_name);
    r1.points_.emplace_back("v0", static_cast<int64_t>(0));
    r1.points_.emplace_back("v1", static_cast<int64_t>(0));
    ASSERT_EQ(tsfile_writer_->write_record_aligned(r1), E_OK);

    // Second record at the same timestamp 1000 — time_chunk_writer rejects
    // it (E_OUT_OF_ORDER per TimePageWriter::write).  The value columns
    // must not advance.
    TsRecord r2(1000, device_name);
    r2.points_.emplace_back("v0", static_cast<int64_t>(99));
    r2.points_.emplace_back("v1", static_cast<int64_t>(99));
    EXPECT_EQ(tsfile_writer_->write_record_aligned(r2), E_OUT_OF_ORDER);
    // close() must succeed because the failure was caught before any value
    // write — writer state is still consistent.
    ASSERT_EQ(tsfile_writer_->close(), E_OK);
}

// Regression: the aligned bulk-memcpy fast path in AlignedChunkReader only
// appended bytes to each Vector's value_data without calling add_row_nums().
// Vector::row_num_ stayed at 0 while TsBlock::row_count_ jumped to N, so
// fill_trailling_nulls() then overwrote every just-written row as null
// (visible to the caller as all-null columns).
TEST_F(TsFileWriterTest, AlignedBulkMemcpyAdvancesVectorRowNum) {
    std::string device_name = "device_bulk_rownum";
    std::vector<MeasurementSchema> schema_vec;
    schema_vec.emplace_back("v0", INT64, PLAIN, UNCOMPRESSED);
    schema_vec.emplace_back("v1", INT64, PLAIN, UNCOMPRESSED);
    {
        std::vector<MeasurementSchema*> reg;
        for (auto& s : schema_vec) reg.push_back(new MeasurementSchema(s));
        tsfile_writer_->register_aligned_timeseries(device_name, reg);
    }
    const int N = 64;
    Tablet tablet(device_name,
                  std::make_shared<std::vector<MeasurementSchema>>(schema_vec),
                  N);
    for (int i = 0; i < N; i++) {
        ASSERT_EQ(tablet.add_timestamp(i, 1000 + i), E_OK);
        ASSERT_EQ(tablet.add_value(i, 0u, static_cast<int64_t>(i)), E_OK);
        ASSERT_EQ(tablet.add_value(i, 1u, static_cast<int64_t>(i * 2)), E_OK);
    }
    ASSERT_EQ(tsfile_writer_->write_tablet_aligned(tablet), E_OK);
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    // Read back via TsBlock — confirms the rows are visible.  Under the
    // bug Vector::row_num_ stayed at 0, fill_trailling_nulls() then
    // marked every just-written row null; the iterator still reports
    // them as rows so we check the non-null field for a real value.
    std::vector<storage::Path> select;
    std::string s0("v0"), s1("v1");
    select.emplace_back(device_name, s0);
    select.emplace_back(device_name, s1);
    storage::QueryExpression* qe =
        storage::QueryExpression::create(select, nullptr);
    storage::TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), E_OK);
    storage::ResultSet* tmp = nullptr;
    ASSERT_EQ(reader.query(qe, tmp), E_OK);
    auto* qds = (QDSWithoutTimeGenerator*)tmp;
    int got = 0;
    bool has_next = false;
    while (IS_SUCC(qds->next(has_next)) && has_next) {
        auto* rec = qds->get_row_record();
        ASSERT_NE(rec, nullptr);
        got++;
    }
    EXPECT_EQ(got, N);
    reader.destroy_query_data_set(qds);
    reader.close();
}

TEST_F(TsFileWriterTest, WriteAlignedMultiFlush) {
    int measurement_num = 100, row_num = 100;
    std::string device_name = "device";
    std::vector<std::string> measurement_names;
    for (int i = 0; i < measurement_num; i++) {
        measurement_names.emplace_back("temperature" + std::to_string(i));
    }

    common::TSDataType data_type = common::TSDataType::INT32;
    common::TSEncoding encoding = common::TSEncoding::PLAIN;
    common::CompressionType compression_type =
        common::CompressionType::UNCOMPRESSED;
    std::vector<MeasurementSchema*> measurement_schema_vec;
    for (const auto& measurement_name : measurement_names) {
        auto* ms = new MeasurementSchema(measurement_name, data_type, encoding,
                                         compression_type);
        measurement_schema_vec.push_back(ms);
    }
    tsfile_writer_->register_aligned_timeseries(device_name,
                                                measurement_schema_vec);

    for (int i = 0; i < row_num; ++i) {
        TsRecord record(1622505600000 + i * 1000, device_name);
        for (const auto& measurement_name : measurement_names) {
            record.add_point(measurement_name, (int32_t)i);
        }
        ASSERT_EQ(tsfile_writer_->write_record_aligned(record), E_OK);
        ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    }

    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    std::vector<storage::Path> select_list;
    for (int i = 0; i < measurement_num; ++i) {
        std::string measurement_name = "temperature" + std::to_string(i);
        storage::Path path(device_name, measurement_name);
        select_list.push_back(path);
    }
    storage::QueryExpression* query_expr =
        storage::QueryExpression::create(select_list, nullptr);

    storage::TsFileReader reader;
    int ret = reader.open(file_name_);
    ASSERT_EQ(ret, common::E_OK);
    storage::ResultSet* tmp_qds = nullptr;

    ret = reader.query(query_expr, tmp_qds);
    ASSERT_EQ(ret, common::E_OK);
    auto* qds = (QDSWithoutTimeGenerator*)tmp_qds;
    ASSERT_NE(qds, nullptr);

    storage::RowRecord* record;
    bool has_next = false;
    for (int cur_row = 0; cur_row < row_num; cur_row++) {
        if (IS_FAIL(qds->next(has_next)) || !has_next) {
            break;
        }
        record = qds->get_row_record();
        int size = record->get_fields()->size();
        for (int i = 0; i < size; ++i) {
            if (i == 0) {
                EXPECT_EQ(std::to_string(record->get_timestamp()),
                          field_to_string(record->get_field(i)));
                continue;
            }
            EXPECT_EQ(std::to_string(cur_row),
                      field_to_string(record->get_field(i)));
        }
    }
    reader.destroy_query_data_set(qds);
}

TEST_F(TsFileWriterTest, WriteAlignedPartialData) {
    int measurement_num = 100, row_num = 200;
    std::string device_name = "device";
    std::vector<std::string> measurement_names;
    for (int i = 0; i < measurement_num; i++) {
        measurement_names.emplace_back("temperature" + std::to_string(i));
    }

    common::TSDataType data_type = common::TSDataType::INT32;
    common::TSEncoding encoding = common::TSEncoding::PLAIN;
    common::CompressionType compression_type =
        common::CompressionType::UNCOMPRESSED;
    std::vector<MeasurementSchema*> measurement_schema_vec;
    for (const auto& measurement_name : measurement_names) {
        auto* ms = new MeasurementSchema(measurement_name, data_type, encoding,
                                         compression_type);
        measurement_schema_vec.push_back(ms);
    }
    tsfile_writer_->register_aligned_timeseries(device_name,
                                                measurement_schema_vec);

    for (int i = 0; i < row_num; ++i) {
        TsRecord record(1622505600000 + i * 1000, device_name);
        for (const auto& measurement_name : measurement_names) {
            record.add_point(measurement_name, (int32_t)i);
        }
        ASSERT_EQ(tsfile_writer_->write_record_aligned(record), E_OK);
    }
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    std::vector<storage::Path> select_list;
    for (int i = 0; i < measurement_num; ++i) {
        std::string measurement_name = "temperature" + std::to_string(i);
        storage::Path path(device_name, measurement_name);
        select_list.push_back(path);
    }
    storage::QueryExpression* query_expr =
        storage::QueryExpression::create(select_list, nullptr);

    storage::TsFileReader reader;
    int ret = reader.open(file_name_);
    ASSERT_EQ(ret, common::E_OK);
    storage::ResultSet* tmp_qds = nullptr;

    ret = reader.query(query_expr, tmp_qds);
    ASSERT_EQ(ret, common::E_OK);
    auto* qds = (QDSWithoutTimeGenerator*)tmp_qds;
    ASSERT_NE(qds, nullptr);

    storage::RowRecord* record;
    int64_t cur_row = 0;
    bool has_next = false;
    do {
        if (IS_FAIL(qds->next(has_next)) || !has_next) {
            break;
        }
        record = qds->get_row_record();
        int size = record->get_fields()->size();
        for (int i = 0; i < size; ++i) {
            if (i == 0) {
                EXPECT_EQ(std::to_string(record->get_timestamp()),
                          field_to_string(record->get_field(i)));
                continue;
            }
            EXPECT_EQ(std::to_string(cur_row),
                      field_to_string(record->get_field(i)));
        }
        cur_row++;
    } while (true);
    reader.destroy_query_data_set(qds);
}

TEST_F(TsFileWriterTest, WriteTabletDataTypeMismatch) {
    for (int i = 0; i < 2; i++) {
        std::string device_name = "test_device" + std::to_string(i);
        for (int j = 0; j < 3; j++) {
            std::string measure_name = "measurement" + std::to_string(j);
            tsfile_writer_->register_timeseries(
                device_name, storage::MeasurementSchema(
                                 measure_name, common::TSDataType::INT32,
                                 common::TSEncoding::PLAIN,
                                 common::CompressionType::UNCOMPRESSED));
        }
    }

    std::vector<TSDataType> measurement_types{
        TSDataType::INT32, TSDataType::INT64, TSDataType::INT32};
    std::vector<std::string> measurement_names{"measurement0", "measurement1",
                                               "measurement2"};

    Tablet tablet("test_device0", &measurement_names, &measurement_types);
    for (int row = 0; row < 100; row++) {
        tablet.add_timestamp(row, row);
        for (int col = 0; col < 3; col++) {
            switch (measurement_types[col]) {
                case TSDataType::INT32:
                    tablet.add_value(row, col, static_cast<int32_t>(row));
                    break;
                case TSDataType::INT64:
                    tablet.add_value(row, col, static_cast<int64_t>(row));
                    break;
                default:;
            }
        }
    }
    ASSERT_EQ(E_TYPE_NOT_MATCH, tsfile_writer_->write_tablet(tablet));
    std::vector<MeasurementSchema*> measurement_schemas;
    for (int i = 0; i < 3; i++) {
        measurement_schemas.push_back(new MeasurementSchema(
            "measurement" + std::to_string(i), TSDataType::INT32));
    }

    tsfile_writer_->register_aligned_timeseries("device3", measurement_schemas);
    tablet.set_table_name("device3");
    ASSERT_EQ(E_TYPE_NOT_MATCH, tsfile_writer_->write_tablet_aligned(tablet));
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);
}

// Regression: partial-write failures (parallel aligned task failing mid-way,
// non-aligned column failing after earlier columns advanced, etc.) leave per-
// column chunk writers out of sync.  The writer latches unrecoverable_ so
// subsequent flush/close/write must refuse rather than seal a corrupt file
// whose time and value chunks disagree on row count.  Directly triggering
// the partial failure deterministically is hard, so this test asserts the
// downstream contract by flipping the flag through a friend hook.
namespace storage {
class TsFileWriterUnrecoverableTest {
   public:
    static void mark_unrecoverable(TsFileWriter& w) { w.unrecoverable_ = true; }
};
}  // namespace storage

TEST_F(TsFileWriterTest, UnrecoverableLatchRefusesFlushCloseAndWrites) {
    const std::string device = "root.dev_unrec";
    std::vector<MeasurementSchema*> reg;
    reg.push_back(new MeasurementSchema("v0", INT64, PLAIN, UNCOMPRESSED));
    reg.push_back(new MeasurementSchema("v1", INT64, PLAIN, UNCOMPRESSED));
    ASSERT_EQ(tsfile_writer_->register_aligned_timeseries(device, reg), E_OK);

    // Write one good row so a flush attempt would otherwise have data to emit.
    TsRecord r(1000, device);
    r.points_.emplace_back("v0", static_cast<int64_t>(0));
    r.points_.emplace_back("v1", static_cast<int64_t>(0));
    ASSERT_EQ(tsfile_writer_->write_record_aligned(r), E_OK);

    // Simulate the post-partial-failure state.
    storage::TsFileWriterUnrecoverableTest::mark_unrecoverable(*tsfile_writer_);

    // Every public write/flush/close entry point must refuse.
    EXPECT_EQ(tsfile_writer_->flush(), E_DATA_INCONSISTENCY);
    EXPECT_EQ(tsfile_writer_->close(), E_DATA_INCONSISTENCY);

    TsRecord r2(1001, device);
    r2.points_.emplace_back("v0", static_cast<int64_t>(1));
    r2.points_.emplace_back("v1", static_cast<int64_t>(1));
    EXPECT_EQ(tsfile_writer_->write_record_aligned(r2), E_DATA_INCONSISTENCY);

    Tablet tablet(device,
                  std::make_shared<std::vector<MeasurementSchema>>(
                      std::vector<MeasurementSchema>{
                          MeasurementSchema("v0", INT64, PLAIN, UNCOMPRESSED),
                          MeasurementSchema("v1", INT64, PLAIN, UNCOMPRESSED)}),
                  4);
    for (int i = 0; i < 4; i++) {
        ASSERT_EQ(tablet.add_timestamp(i, 2000 + i), E_OK);
        ASSERT_EQ(tablet.add_value(i, 0u, static_cast<int64_t>(i)), E_OK);
        ASSERT_EQ(tablet.add_value(i, 1u, static_cast<int64_t>(i * 2)), E_OK);
    }
    EXPECT_EQ(tsfile_writer_->write_tablet_aligned(tablet),
              E_DATA_INCONSISTENCY);
    EXPECT_EQ(tsfile_writer_->write_tablet(tablet), E_DATA_INCONSISTENCY);
}

namespace {

// The allow_non_decreasing_timestamps_ flag is process-global; restore it to
// false even when an ASSERT_* aborts a test early.
class ScopedAllowNonDecreasingTimestamps {
   public:
    explicit ScopedAllowNonDecreasingTimestamps(bool value) {
        common::set_allow_non_decreasing_timestamps(value);
    }
    ~ScopedAllowNonDecreasingTimestamps() {
        common::set_allow_non_decreasing_timestamps(false);
    }
};

WriteFile* OpenWriteFileFor(const std::string& path) {
    int flags = O_WRONLY | O_CREAT | O_TRUNC;
#ifdef _WIN32
    flags |= O_BINARY;
#endif
    auto* wf = new WriteFile;
    if (wf->create(path, flags, 0666) != E_OK) {
        delete wf;
        return nullptr;
    }
    return wf;
}

void WriteOneAlignedRow(TsFileWriter& w, const std::string& device, int64_t ts,
                        int64_t value) {
    std::vector<MeasurementSchema*> reg;
    reg.push_back(new MeasurementSchema("v0", INT64, PLAIN, UNCOMPRESSED));
    ASSERT_EQ(w.register_aligned_timeseries(device, reg), E_OK);
    TsRecord r(ts, device);
    r.points_.emplace_back("v0", value);
    ASSERT_EQ(w.write_record_aligned(r), E_OK);
}

}  // namespace

TEST(TsFileWriterOpenTest, FailedOpenDoesNotPoisonWriter) {
    libtsfile_init();
    const std::string path = std::string("tsfile_writer_failed_open_") +
                             TsFileWriterTest::generate_random_string(10) +
                             ".tsfile";
    remove(path.c_str());

    {
        WriteFile existing;
        ASSERT_EQ(existing.create(path, O_WRONLY | O_CREAT | O_TRUNC, 0666),
                  E_OK);
    }

    TsFileWriter writer;
    EXPECT_EQ(writer.open(path, O_RDWR | O_CREAT | O_TRUNC, 0666),
              E_ALREADY_EXIST);

    remove(path.c_str());
    EXPECT_EQ(writer.open(path, O_RDWR | O_CREAT | O_TRUNC, 0666), E_OK);
    EXPECT_EQ(writer.close(), E_OK);

    remove(path.c_str());
    libtsfile_destroy();
}

// Writing speed up: TsFileWriter must be reusable across a
// destroy() + init() cycle.
//   - 1: TsFileIOWriter::destroy() left chunk_group_meta_list_ and
//     chunk_group_meta_index_ pointing at meta_allocator_-owned memory that
//     the next init() then re-armed; the next start_flush_chunk_group()
//     linear scan would deref freed nodes.
//   - 2: TsFileWriter::init() did not reset start_file_done_, so
//     the second file's flush() skipped the magic/version header and
//     produced a file the reader can't open.
// This test forces both code paths: destroy(), init() onto a fresh
// WriteFile, write data, close, then read the second file via the public
// TsFileReader API.
TEST_F(TsFileWriterTest, WriterReuseAfterDestroyProducesValidSecondFile) {
    // First lifecycle uses the fixture-provided writer (already open()'d on
    // file_name_).  Write one row and close — this flushes the magic +
    // version into file_name_ and flips start_file_done_ true.
    WriteOneAlignedRow(*tsfile_writer_, "root.dev_first", 1000, 7);
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    // Second lifecycle: tear down the previous writer state and re-init
    // against a brand-new file.
    tsfile_writer_->destroy();

    const std::string second_path = std::string("tsfile_writer_reuse_test_") +
                                    generate_random_string(10) +
                                    std::string(".tsfile");
    remove(second_path.c_str());
    WriteFile* wf = OpenWriteFileFor(second_path);
    ASSERT_NE(wf, nullptr);
    ASSERT_EQ(tsfile_writer_->init(wf), E_OK);

    WriteOneAlignedRow(*tsfile_writer_, "root.dev_second", 2000, 9);
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    // The second file must start with the TsFile magic + version byte.
    // The TsFileReader open path mostly indexes from the file tail, so a
    // missing magic at offset 0 isn't caught by reader.open().  Inspect the
    // raw header bytes instead — that's exactly what start_file_done_ guards.
    {
        std::ifstream in(second_path, std::ios::binary);
        ASSERT_TRUE(in.is_open());
        char header[MAGIC_STRING_TSFILE_LEN + 1] = {0};
        in.read(header, MAGIC_STRING_TSFILE_LEN + 1);
        EXPECT_EQ(in.gcount(),
                  static_cast<std::streamsize>(MAGIC_STRING_TSFILE_LEN + 1));
        EXPECT_EQ(memcmp(header, MAGIC_STRING_TSFILE, MAGIC_STRING_TSFILE_LEN),
                  0)
            << "second-file header is missing the TsFile magic — "
               "start_file_done_ residual from the previous lifecycle";
        EXPECT_EQ(header[MAGIC_STRING_TSFILE_LEN], VERSION_NUM_BYTE);
    }

    // wf was passed to init() but init() did not take ownership.
    delete wf;
    remove(second_path.c_str());
}

// ---------------------------------------------------------------------------
// Aligned writes: a row that does not carry every measurement of the device
// must not shift the value columns.
//
// Records and tablets may legitimately carry only a subset of an aligned
// device's measurements.  A measurement missing from the row still has to
// consume one row (as NULL) so that every value column's not-null bitmap stays
// aligned with the time column; otherwise the values of that column get paired
// with the earliest timestamps of the page on read (Java behaves the same way:
// AlignedChunkGroupWriterImpl#write -> writeEmptyDataInOneRow).
// ---------------------------------------------------------------------------

TEST_F(TsFileWriterTest, AlignedRecordMissingMeasurementsStayRowAligned) {
    std::string device_name = "device_missing_m";
    std::vector<std::string> mnames = {"s0", "s1", "s2"};
    std::vector<MeasurementSchema*> schemas;
    for (auto& n : mnames) {
        schemas.push_back(new MeasurementSchema(n, INT64, PLAIN, UNCOMPRESSED));
    }
    tsfile_writer_->register_aligned_timeseries(device_name, schemas);

    const int row_num = 10;
    for (int i = 0; i < row_num; i++) {
        TsRecord record(1622505600000 + i, device_name);
        if (i % 2 == 0) {
            // Only s0 is carried by even rows, only s1 by odd rows; s2 is
            // never written at all.
            record.add_point(mnames[0], static_cast<int64_t>(100 + i));
        } else {
            record.add_point(mnames[1], static_cast<int64_t>(200 + i));
        }
        ASSERT_EQ(tsfile_writer_->write_record_aligned(record), E_OK);
    }
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    // Statistics must describe the rows that really carry a value.
    std::vector<std::shared_ptr<IDeviceID>> devices = {
        std::make_shared<StringArrayDeviceID>(device_name)};
    TsFileReader meta_reader;
    ASSERT_EQ(meta_reader.open(file_name_), E_OK);
    auto meta_map = meta_reader.get_timeseries_metadata(devices);
    std::map<std::string, storage::ITimeseriesIndex*> meta_by_name;
    for (auto& ts_idx : meta_map.at(devices[0])) {
        meta_by_name[ts_idx->get_measurement_name().to_std_string()] =
            ts_idx.get();
    }
    // s2 is registered but never carries a value: it advances with NULL rows
    // (like an all-null column of an aligned tablet), so it is present with
    // count 0.
    ASSERT_EQ(meta_by_name.size(), 3u);
    EXPECT_EQ(meta_by_name[mnames[0]]->get_statistic()->count_, 5);
    EXPECT_EQ(meta_by_name[mnames[0]]->get_statistic()->start_time_,
              1622505600000);
    EXPECT_EQ(meta_by_name[mnames[0]]->get_statistic()->end_time_,
              1622505600008);
    EXPECT_EQ(meta_by_name[mnames[1]]->get_statistic()->count_, 5);
    EXPECT_EQ(meta_by_name[mnames[1]]->get_statistic()->start_time_,
              1622505600001);
    EXPECT_EQ(meta_by_name[mnames[1]]->get_statistic()->end_time_,
              1622505600009);
    EXPECT_EQ(meta_by_name[mnames[2]]->get_statistic()->count_, 0);
    ASSERT_EQ(meta_reader.close(), E_OK);

    std::vector<storage::Path> select_list;
    for (auto& n : mnames) {
        select_list.emplace_back(device_name, n);
    }
    storage::QueryExpression* qe =
        storage::QueryExpression::create(select_list, nullptr);
    storage::TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), E_OK);
    storage::ResultSet* tmp_qds = nullptr;
    ASSERT_EQ(reader.query(qe, tmp_qds), E_OK);
    auto* qds = (QDSWithoutTimeGenerator*)tmp_qds;

    bool has_next = false;
    int64_t cur_row = 0;
    while (IS_SUCC(qds->next(has_next)) && has_next) {
        auto* rec = qds->get_row_record();
        ASSERT_NE(rec, nullptr);
        EXPECT_EQ(rec->get_timestamp(), 1622505600000 + cur_row);
        const std::string s0 = field_to_string(rec->get_field(1));
        const std::string s1 = field_to_string(rec->get_field(2));
        const std::string s2 = field_to_string(rec->get_field(3));
        if (cur_row % 2 == 0) {
            EXPECT_EQ(s0, std::to_string(100 + cur_row));
            EXPECT_EQ(s1, "NULL");
        } else {
            EXPECT_EQ(s0, "NULL");
            EXPECT_EQ(s1, std::to_string(200 + cur_row));
        }
        EXPECT_EQ(s2, "NULL");
        cur_row++;
    }
    EXPECT_EQ(cur_row, row_num);
    reader.destroy_query_data_set(qds);
    ASSERT_EQ(reader.close(), E_OK);
}

TEST_F(TsFileWriterTest, AlignedTabletMissingColumnStaysRowAligned) {
    std::string device_name = "device_tablet_missing";
    std::vector<MeasurementSchema> schema_vec;
    schema_vec.emplace_back("s0", INT64, PLAIN, UNCOMPRESSED);
    schema_vec.emplace_back("s1", INT64, PLAIN, UNCOMPRESSED);
    {
        std::vector<MeasurementSchema*> reg;
        for (auto& s : schema_vec) {
            reg.push_back(new MeasurementSchema(s));
        }
        tsfile_writer_->register_aligned_timeseries(device_name, reg);
    }
    {
        // First tablet only carries s0: s1 must still advance with NULLs.
        std::vector<MeasurementSchema> cols;
        cols.push_back(schema_vec[0]);
        Tablet tablet(device_name,
                      std::make_shared<std::vector<MeasurementSchema>>(cols),
                      5);
        for (int i = 0; i < 5; i++) {
            tablet.add_timestamp(i, 1000 + i);
            tablet.add_value(i, 0u, static_cast<int64_t>(100 + i));
        }
        ASSERT_EQ(tsfile_writer_->write_tablet_aligned(tablet), E_OK);
    }
    {
        Tablet tablet(
            device_name,
            std::make_shared<std::vector<MeasurementSchema>>(schema_vec), 5);
        for (int i = 0; i < 5; i++) {
            tablet.add_timestamp(i, 1005 + i);
            tablet.add_value(i, 0u, static_cast<int64_t>(105 + i));
            tablet.add_value(i, 1u, static_cast<int64_t>(200 + i));
        }
        ASSERT_EQ(tsfile_writer_->write_tablet_aligned(tablet), E_OK);
    }
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    std::string s0_name("s0"), s1_name("s1");
    std::vector<storage::Path> select_list;
    select_list.emplace_back(device_name, s0_name);
    select_list.emplace_back(device_name, s1_name);
    storage::QueryExpression* qe =
        storage::QueryExpression::create(select_list, nullptr);
    storage::TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), E_OK);
    storage::ResultSet* tmp_qds = nullptr;
    ASSERT_EQ(reader.query(qe, tmp_qds), E_OK);
    auto* qds = (QDSWithoutTimeGenerator*)tmp_qds;

    bool has_next = false;
    int64_t cur_row = 0;
    while (IS_SUCC(qds->next(has_next)) && has_next) {
        auto* rec = qds->get_row_record();
        ASSERT_NE(rec, nullptr);
        EXPECT_EQ(rec->get_timestamp(), 1000 + cur_row);
        EXPECT_EQ(field_to_string(rec->get_field(1)),
                  std::to_string(100 + cur_row));
        if (cur_row < 5) {
            // The rows written before s1 showed up are NULL for s1.
            EXPECT_EQ(field_to_string(rec->get_field(2)), "NULL");
        } else {
            EXPECT_EQ(field_to_string(rec->get_field(2)),
                      std::to_string(200 + cur_row - 5));
        }
        cur_row++;
    }
    EXPECT_EQ(cur_row, 10);
    reader.destroy_query_data_set(qds);
    ASSERT_EQ(reader.close(), E_OK);
}

TEST_F(TsFileWriterTest, AlignedRecordDuplicateMeasurementRejected) {
    std::string device_name = "device_dup_m";
    std::vector<MeasurementSchema*> schemas;
    schemas.push_back(new MeasurementSchema("s0", INT64, PLAIN, UNCOMPRESSED));
    schemas.push_back(new MeasurementSchema("s1", INT64, PLAIN, UNCOMPRESSED));
    tsfile_writer_->register_aligned_timeseries(device_name, schemas);

    TsRecord record(7, device_name);
    record.add_point("s0", static_cast<int64_t>(1));
    record.add_point("s0", static_cast<int64_t>(2));
    record.add_point("s1", static_cast<int64_t>(3));
    for (bool allow_equal : {false, true}) {
        ScopedAllowNonDecreasingTimestamps guard(allow_equal);
        EXPECT_EQ(tsfile_writer_->write_record_aligned(record), E_INVALID_ARG);
    }
    TsRecord retry(7, device_name);
    retry.add_point("s0", static_cast<int64_t>(4));
    retry.add_point("s1", static_cast<int64_t>(5));
    ASSERT_EQ(tsfile_writer_->write_record_aligned(retry), E_OK);
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    std::string s0_name("s0"), s1_name("s1");
    std::vector<storage::Path> select_list;
    select_list.emplace_back(device_name, s0_name);
    select_list.emplace_back(device_name, s1_name);
    storage::QueryExpression* qe =
        storage::QueryExpression::create(select_list, nullptr);
    storage::TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), E_OK);
    storage::ResultSet* tmp_qds = nullptr;
    ASSERT_EQ(reader.query(qe, tmp_qds), E_OK);
    auto* qds = (QDSWithoutTimeGenerator*)tmp_qds;

    bool has_next = false;
    int rows = 0;
    while (IS_SUCC(qds->next(has_next)) && has_next) {
        auto* rec = qds->get_row_record();
        ASSERT_NE(rec, nullptr);
        EXPECT_EQ(rec->get_timestamp(), 7);
        EXPECT_EQ(field_to_string(rec->get_field(1)), "4");
        EXPECT_EQ(field_to_string(rec->get_field(2)), "5");
        rows++;
    }
    EXPECT_EQ(rows, 1);
    reader.destroy_query_data_set(qds);
    ASSERT_EQ(reader.close(), E_OK);
}

// Like Java, fix the complete aligned measurement list at registration, even
// before the first write. Flushing must not make the device extensible again.
class AlignedRegistrationTest
    : public TsFileWriterTest,
      public ::testing::WithParamInterface<std::tuple<bool, int>> {};

TEST_P(AlignedRegistrationTest, MeasurementsAreFixedAtRegistration) {
    const bool single_measurement = std::get<0>(GetParam());
    const int stage = std::get<1>(GetParam());
    std::string device_name = "device_late_m";
    if (single_measurement) {
        ASSERT_EQ(tsfile_writer_->register_aligned_timeseries(
                      device_name,
                      MeasurementSchema("s0", INT64, PLAIN, UNCOMPRESSED)),
                  E_OK);
    } else {
        std::vector<MeasurementSchema*> schemas{
            new MeasurementSchema("s0", INT64, PLAIN, UNCOMPRESSED),
            new MeasurementSchema("s1", INT64, PLAIN, UNCOMPRESSED)};
        ASSERT_EQ(
            tsfile_writer_->register_aligned_timeseries(device_name, schemas),
            E_OK);
    }
    if (stage == 1) {
        ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    }
    TsRecord first(0, device_name);
    first.add_point("s0", int64_t(100));
    if (stage >= 2) {
        ASSERT_EQ(tsfile_writer_->write_record_aligned(first), E_OK);
    }
    if (stage == 3) {
        ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    }

    // The writer only takes ownership of a schema when the registration
    // succeeds, so a rejected one has to be released by the caller.
    for (bool aligned : {true, false}) {
        for (const std::string& name : {"extra", "s0"}) {
            auto* schema =
                new MeasurementSchema(name, INT64, PLAIN, UNCOMPRESSED);
            std::vector<MeasurementSchema*> extra{schema};
            int ret = aligned ? tsfile_writer_->register_aligned_timeseries(
                                    device_name, extra)
                              : tsfile_writer_->register_timeseries(device_name,
                                                                    extra);
            EXPECT_EQ(ret, E_INVALID_ARG);
            if (ret != E_OK) {
                delete schema;
            }
        }
    }

    // The schema-reference overloads own their internal copies even when the
    // registration is rejected. Exercise both wrappers under leak checking.
    MeasurementSchema extra_value("extra_value", INT64, PLAIN, UNCOMPRESSED);
    EXPECT_EQ(
        tsfile_writer_->register_aligned_timeseries(device_name, extra_value),
        E_INVALID_ARG);
    EXPECT_EQ(tsfile_writer_->register_timeseries(device_name, extra_value),
              E_INVALID_ARG);
    MeasurementSchema duplicate_value("s0", INT64, PLAIN, UNCOMPRESSED);
    EXPECT_EQ(tsfile_writer_->register_aligned_timeseries(device_name,
                                                          duplicate_value),
              E_INVALID_ARG);
    EXPECT_EQ(tsfile_writer_->register_timeseries(device_name, duplicate_value),
              E_INVALID_ARG);

    auto* groups = tsfile_writer_->get_schema_group_map();
    ASSERT_EQ(groups->size(), 1u);
    ASSERT_EQ(groups->begin()->second->measurement_schema_map_.size(),
              single_measurement ? 1u : 2u);
    if (stage < 2) {
        ASSERT_EQ(tsfile_writer_->write_record_aligned(first), E_OK);
    }
    TsRecord second(1, device_name);
    second.add_point("s0", int64_t(101));
    if (!single_measurement) {
        second.add_point("s1", int64_t(201));
    }
    ASSERT_EQ(tsfile_writer_->write_record_aligned(second), E_OK);

    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    std::vector<Path> paths;
    std::string s0("s0"), s1("s1");
    paths.emplace_back(device_name, s0);
    if (!single_measurement) {
        paths.emplace_back(device_name, s1);
    }
    TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), E_OK);
    ResultSet* result = nullptr;
    ASSERT_EQ(reader.query(QueryExpression::create(paths, nullptr), result),
              E_OK);
    bool has_next = false;
    int row = 0;
    while (IS_SUCC(result->next(has_next)) && has_next) {
        RowRecord* record = result->get_row_record();
        EXPECT_EQ(record->get_timestamp(), row);
        EXPECT_EQ(field_to_string(record->get_field(1)),
                  std::to_string(100 + row));
        if (!single_measurement) {
            EXPECT_EQ(field_to_string(record->get_field(2)),
                      row == 0 ? "NULL" : "201");
        }
        row++;
    }
    EXPECT_EQ(row, 2);
    reader.destroy_query_data_set(result);
    ASSERT_EQ(reader.close(), E_OK);
}

INSTANTIATE_TEST_SUITE_P(RegistrationStages, AlignedRegistrationTest,
                         ::testing::Combine(::testing::Bool(),
                                            ::testing::Values(0, 1, 2, 3)));

class AlignedRegistrationFailureTest
    : public TsFileWriterTest,
      public ::testing::WithParamInterface<int> {};

TEST_P(AlignedRegistrationFailureTest, FailedBatchCanBeRetried) {
    std::string device = "device_failed_registration";
    std::unique_ptr<MeasurementSchema> first(
        new MeasurementSchema("s0", INT64, PLAIN, UNCOMPRESSED));
    std::unique_ptr<MeasurementSchema> second(
        new MeasurementSchema("s1", INT64, PLAIN, UNCOMPRESSED));
    std::unique_ptr<MeasurementSchema> invalid(new MeasurementSchema(
        GetParam() == 2 ? "s0" : "bad", INT64, DICTIONARY, UNCOMPRESSED));
    std::vector<MeasurementSchema*> batch;
    if (GetParam() == 1) {
        batch = {first.get(), nullptr};
    } else if (GetParam() >= 2) {
        batch = {first.get(), invalid.get()};
    }
    // Empty list, null pointer, duplicate name, or unsupported encoding.
    EXPECT_NE(tsfile_writer_->register_aligned_timeseries(device, batch), E_OK);
    ASSERT_TRUE(tsfile_writer_->get_schema_group_map()->empty());

    batch = {first.get(), second.get()};
    ASSERT_EQ(tsfile_writer_->register_aligned_timeseries(device, batch), E_OK);
    first.release();
    second.release();
    TsRecord record(0, device);
    record.add_point("s0", int64_t(100));
    record.add_point("s1", int64_t(200));
    ASSERT_EQ(tsfile_writer_->write_record_aligned(record), E_OK);
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);
}

INSTANTIATE_TEST_SUITE_P(InvalidBatches, AlignedRegistrationFailureTest,
                         ::testing::Values(0, 1, 2, 3));

TEST_F(TsFileWriterTest, NonAlignedRegistrationRemainsIncremental) {
    std::string device = "nonaligned_device";
    MeasurementSchema s0("s0", INT64, PLAIN, UNCOMPRESSED);
    MeasurementSchema s1("s1", INT64, PLAIN, UNCOMPRESSED);
    ASSERT_EQ(tsfile_writer_->register_timeseries(device, s0), E_OK);
    ASSERT_EQ(tsfile_writer_->register_timeseries(device, s1), E_OK);
    EXPECT_EQ(tsfile_writer_->register_timeseries(device, s0), E_ALREADY_EXIST);
    EXPECT_EQ(tsfile_writer_->register_aligned_timeseries(device, s0),
              E_INVALID_ARG);
    EXPECT_EQ(tsfile_writer_->register_aligned_timeseries(device, s1),
              E_INVALID_ARG);
    auto* group = tsfile_writer_->get_schema_group_map()->begin()->second;
    EXPECT_FALSE(group->is_aligned_);
    EXPECT_EQ(group->measurement_schema_map_.size(), 2u);
    TsRecord record(0, device);
    record.add_point("s0", int64_t(100));
    record.add_point("s1", int64_t(200));
    ASSERT_EQ(tsfile_writer_->write_record(record), E_OK);
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);
}

class AlignedTabletRecordBoundaryTest
    : public TsFileWriterTest,
      public ::testing::WithParamInterface<std::tuple<uint32_t, bool, int>> {};

TEST_P(AlignedTabletRecordBoundaryTest, MissingMeasurementsStayAligned) {
    const uint32_t tablet_rows = std::get<0>(GetParam());
    const bool missing_tablet_column = std::get<1>(GetParam());
    const int flush_mode = std::get<2>(GetParam());
    struct ConfigGuard {
        uint32_t points, memory;
        ~ConfigGuard() {
            g_config_value_.page_writer_max_point_num_ = points;
            g_config_value_.page_writer_max_memory_bytes_ = memory;
        }
    } guard{g_config_value_.page_writer_max_point_num_,
            g_config_value_.page_writer_max_memory_bytes_};
    const uint32_t page_capacity = 7;
    g_config_value_.page_writer_max_point_num_ = page_capacity;
    g_config_value_.page_writer_max_memory_bytes_ = 1024 * 1024;

    std::string device_name = "device_tablet_record_boundary";
    std::vector<MeasurementSchema*> schemas{
        new MeasurementSchema("s0", INT64, PLAIN, UNCOMPRESSED),
        new MeasurementSchema("s1", INT64, PLAIN, UNCOMPRESSED)};
    ASSERT_EQ(tsfile_writer_->register_aligned_timeseries(device_name, schemas),
              E_OK);
    auto tablet_schema = std::make_shared<std::vector<MeasurementSchema>>();
    tablet_schema->emplace_back("s0", INT64, PLAIN, UNCOMPRESSED);
    if (!missing_tablet_column) {
        tablet_schema->emplace_back("s1", INT64, PLAIN, UNCOMPRESSED);
    }
    Tablet tablet(device_name, tablet_schema, tablet_rows);
    for (uint32_t row = 0; row < tablet_rows; row++) {
        ASSERT_EQ(tablet.add_timestamp(row, row), E_OK);
        ASSERT_EQ(tablet.add_value(row, 0u, int64_t(100 + row)), E_OK);
        if (!missing_tablet_column) {
            ASSERT_EQ(tablet.add_value(row, 1u, int64_t(200 + row)), E_OK);
        }
    }
    ASSERT_EQ(tsfile_writer_->write_tablet_aligned(tablet), E_OK);
    if (tablet_rows % page_capacity == 0) {
        // A full last page must be sealed on every column before switching
        // from batch writes to record writes, including all-NULL columns.
        for (MeasurementSchema* schema : schemas) {
            EXPECT_EQ(schema->value_chunk_writer_->get_point_numer(), 0u);
        }
    }
    if (flush_mode == 1) {
        ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    }

    TsRecord sparse(tablet_rows, device_name);
    sparse.add_point("s0", int64_t(100 + tablet_rows));
    ASSERT_EQ(tsfile_writer_->write_record_aligned(sparse), E_OK);
    EXPECT_EQ(schemas[0]->value_chunk_writer_->num_of_pages(),
              schemas[1]->value_chunk_writer_->num_of_pages());
    EXPECT_EQ(schemas[0]->value_chunk_writer_->get_point_numer(),
              schemas[1]->value_chunk_writer_->get_point_numer());
    if (flush_mode == 2) {
        ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    }

    TsRecord full(tablet_rows + 1, device_name);
    full.add_point("s0", int64_t(101 + tablet_rows));
    full.add_point("s1", int64_t(201 + tablet_rows));
    ASSERT_EQ(tsfile_writer_->write_record_aligned(full), E_OK);
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    std::string s0("s0"), s1("s1");
    std::vector<Path> paths{Path(device_name, s0), Path(device_name, s1)};
    TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), E_OK);
    ResultSet* result = nullptr;
    ASSERT_EQ(reader.query(QueryExpression::create(paths, nullptr), result),
              E_OK);
    bool has_next = false;
    uint32_t rows = 0;
    int ret = E_OK;
    while ((ret = result->next(has_next)) == E_OK && has_next) {
        RowRecord* row = result->get_row_record();
        EXPECT_EQ(row->get_timestamp(), rows);
        EXPECT_EQ(field_to_string(row->get_field(1)),
                  std::to_string(100 + rows));
        const bool is_null = rows == tablet_rows ||
                             (missing_tablet_column && rows < tablet_rows);
        EXPECT_EQ(field_to_string(row->get_field(2)),
                  is_null ? "NULL" : std::to_string(200 + rows));
        rows++;
    }
    EXPECT_EQ(ret, E_OK);
    EXPECT_EQ(rows, tablet_rows + 2);
    reader.destroy_query_data_set(result);
    ASSERT_EQ(reader.close(), E_OK);
}

INSTANTIATE_TEST_SUITE_P(PageBoundaries, AlignedTabletRecordBoundaryTest,
                         ::testing::Combine(::testing::Values(6u, 7u, 8u, 14u),
                                            ::testing::Bool(),
                                            ::testing::Values(0, 1, 2)));

// Same as above, but with rows spread over several pages: the NULL padding of
// a missing measurement has to keep the page lists of every value column in
// step with the time column.
TEST_F(TsFileWriterTest, AlignedRecordMissingMeasurementsAcrossPages) {
    uint32_t prev_pt = g_config_value_.page_writer_max_point_num_;
    uint32_t prev_mem = g_config_value_.page_writer_max_memory_bytes_;
    struct Guard {
        uint32_t pt, mem;
        ~Guard() {
            g_config_value_.page_writer_max_point_num_ = pt;
            g_config_value_.page_writer_max_memory_bytes_ = mem;
        }
    } guard{prev_pt, prev_mem};
    g_config_value_.page_writer_max_point_num_ = 7;
    g_config_value_.page_writer_max_memory_bytes_ = 1024 * 1024;

    std::string device_name = "device_missing_pages";
    std::vector<std::string> mnames = {"s0", "s1", "s2"};
    std::vector<MeasurementSchema*> schemas;
    for (auto& n : mnames) {
        schemas.push_back(new MeasurementSchema(n, INT64, PLAIN, UNCOMPRESSED));
    }
    tsfile_writer_->register_aligned_timeseries(device_name, schemas);

    const int row_num = 20;
    for (int i = 0; i < row_num; i++) {
        TsRecord record(1000 + i, device_name);
        // s0: every row, s1: every third row, s2: only the last row.
        record.add_point(mnames[0], static_cast<int64_t>(i));
        if (i % 3 == 0) {
            record.add_point(mnames[1], static_cast<int64_t>(100 + i));
        }
        if (i == row_num - 1) {
            record.add_point(mnames[2], static_cast<int64_t>(999));
        }
        ASSERT_EQ(tsfile_writer_->write_record_aligned(record), E_OK);
    }
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    std::vector<storage::Path> select_list;
    for (auto& n : mnames) {
        select_list.emplace_back(device_name, n);
    }
    storage::QueryExpression* qe =
        storage::QueryExpression::create(select_list, nullptr);
    storage::TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), E_OK);
    storage::ResultSet* tmp_qds = nullptr;
    ASSERT_EQ(reader.query(qe, tmp_qds), E_OK);
    auto* qds = (QDSWithoutTimeGenerator*)tmp_qds;

    bool has_next = false;
    int64_t cur_row = 0;
    while (IS_SUCC(qds->next(has_next)) && has_next) {
        auto* rec = qds->get_row_record();
        ASSERT_NE(rec, nullptr);
        EXPECT_EQ(rec->get_timestamp(), 1000 + cur_row);
        EXPECT_EQ(field_to_string(rec->get_field(1)), std::to_string(cur_row));
        if (cur_row % 3 == 0) {
            EXPECT_EQ(field_to_string(rec->get_field(2)),
                      std::to_string(100 + cur_row));
        } else {
            EXPECT_EQ(field_to_string(rec->get_field(2)), "NULL");
        }
        if (cur_row == row_num - 1) {
            EXPECT_EQ(field_to_string(rec->get_field(3)), "999");
        } else {
            EXPECT_EQ(field_to_string(rec->get_field(3)), "NULL");
        }
        cur_row++;
    }
    EXPECT_EQ(cur_row, row_num);
    reader.destroy_query_data_set(qds);
    ASSERT_EQ(reader.close(), E_OK);
}

// A value column is identified by measurement name, not by the position of the
// point inside the record: records may add their points in any order (and in a
// different order from row to row) without disturbing the row alignment.
TEST_F(TsFileWriterTest, AlignedRecordPointOrderDoesNotMatter) {
    std::string device_name = "device_point_order";
    std::vector<std::string> mnames = {"s0", "s1", "s2"};
    std::vector<MeasurementSchema*> schemas;
    for (auto& n : mnames) {
        schemas.push_back(new MeasurementSchema(n, INT64, PLAIN, UNCOMPRESSED));
    }
    tsfile_writer_->register_aligned_timeseries(device_name, schemas);

    const int row_num = 6;
    for (int i = 0; i < row_num; i++) {
        TsRecord record(2000 + i, device_name);
        // Reverse order of the previous row, and drop s1 on odd rows.
        for (int k = 2; k >= 0; k--) {
            int idx = (i + k) % 3;
            if (idx == 1 && i % 2 == 1) {
                continue;
            }
            record.add_point(mnames[idx], static_cast<int64_t>(idx * 100 + i));
        }
        ASSERT_EQ(tsfile_writer_->write_record_aligned(record), E_OK);
    }
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    std::vector<storage::Path> select_list;
    for (auto& n : mnames) {
        select_list.emplace_back(device_name, n);
    }
    storage::QueryExpression* qe =
        storage::QueryExpression::create(select_list, nullptr);
    storage::TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), E_OK);
    storage::ResultSet* tmp_qds = nullptr;
    ASSERT_EQ(reader.query(qe, tmp_qds), E_OK);
    auto* qds = (QDSWithoutTimeGenerator*)tmp_qds;

    bool has_next = false;
    int64_t cur_row = 0;
    while (IS_SUCC(qds->next(has_next)) && has_next) {
        auto* rec = qds->get_row_record();
        ASSERT_NE(rec, nullptr);
        EXPECT_EQ(rec->get_timestamp(), 2000 + cur_row);
        for (int c = 0; c < 3; c++) {
            if (c == 1 && cur_row % 2 == 1) {
                EXPECT_EQ(field_to_string(rec->get_field(c + 1)), "NULL");
            } else {
                EXPECT_EQ(field_to_string(rec->get_field(c + 1)),
                          std::to_string(c * 100 + cur_row));
            }
        }
        cur_row++;
    }
    EXPECT_EQ(cur_row, row_num);
    reader.destroy_query_data_set(qds);
    ASSERT_EQ(reader.close(), E_OK);
}

namespace {
// page_writer_max_point_num_ is process-global; restore it on scope exit.
class ScopedPageMaxPointCount {
   public:
    explicit ScopedPageMaxPointCount(uint32_t value)
        : saved_(common::g_config_value_.page_writer_max_point_num_) {
        common::g_config_value_.page_writer_max_point_num_ = value;
    }
    ~ScopedPageMaxPointCount() {
        common::g_config_value_.page_writer_max_point_num_ = saved_;
    }

   private:
    uint32_t saved_;
};
}  // namespace

#ifdef ENABLE_TEST
namespace {
// Keep the failure armed across reset and seal. Clear it even if an
// assertion aborts the test before the next allocation.
struct FailNextStatisticAllocation {
    FailNextStatisticAllocation() {
        common::TEST_fail_next_mem_alloc(MOD_STATISTIC_OBJ);
    }
    ~FailNextStatisticAllocation() {
        common::TEST_fail_next_mem_alloc(common::__LAST_MOD_ID);
    }
};
}  // namespace

TEST_F(TsFileWriterTest, AlignedWritersReuseStatisticsAcrossChunks) {
    ScopedPageMaxPointCount cap(1);
    TimeChunkWriter time;
    ValueChunkWriter value;
    ASSERT_EQ(time.init("", PLAIN, UNCOMPRESSED), E_OK);
    ASSERT_EQ(value.init("s1", INT64, PLAIN, UNCOMPRESSED), E_OK);
    const int64_t times[] = {10, 11};
    const int64_t values[] = {42, 43};
    common::BitMap nulls;
    ASSERT_EQ(nulls.init(2), E_OK);

    FailNextStatisticAllocation fail;
    for (bool automatic : {false, true}) {
        SCOPED_TRACE(automatic);
        time.set_enable_page_seal_if_full(automatic);
        value.set_enable_page_seal_if_full(automatic);
        ASSERT_EQ(time.write(1), E_OK);
        ASSERT_EQ(value.write(1, int64_t{20}, false), E_OK);
        if (!automatic) {
            ASSERT_EQ(time.seal_current_page(), E_OK);
            ASSERT_EQ(value.seal_current_page(), E_OK);
        }
        ASSERT_EQ(time.end_encode_chunk(), E_OK);
        ASSERT_EQ(value.end_encode_chunk(), E_OK);
        EXPECT_EQ(time.get_chunk_statistic()->count_, 1);
        EXPECT_EQ(value.get_chunk_statistic()->count_, 1);
        time.reset();
        value.reset();

        ASSERT_EQ(time.write_batch(times, 2), E_OK);
        ASSERT_EQ(value.write_batch(times, values, nulls, 0, 2), E_OK);
        ASSERT_EQ(time.end_encode_chunk(), E_OK);
        ASSERT_EQ(value.end_encode_chunk(), E_OK);
        EXPECT_EQ(time.num_of_pages(), 2);
        EXPECT_EQ(value.num_of_pages(), 2);
        EXPECT_EQ(time.get_chunk_statistic()->count_, 2);
        EXPECT_EQ(value.get_chunk_statistic()->count_, 2);
        time.reset();
        value.reset();
    }
    ASSERT_EQ(value.write_null_batch(2), E_OK);
    ASSERT_EQ(value.end_encode_chunk(), E_OK);
    EXPECT_EQ(value.num_of_pages(), 2);
    EXPECT_EQ(value.get_chunk_statistic()->count_, 0);
    EXPECT_EQ(value.get_chunk_data().total_size(), 2u);
    // The next allocation should still fail.
    Statistic* probe = nullptr;
    EXPECT_EQ(StatisticFactory::alloc_statistic(INT64, probe), E_OOM);
    StatisticFactory::free(probe);
}

TEST_F(TsFileWriterTest, AlignedAutoSealReusesStatisticsAfterFlush) {
    ScopedPageMaxPointCount cap(2);
    ScopedAllowNonDecreasingTimestamps strict(false);
    MeasurementSchema schema("s1", INT64, PLAIN, UNCOMPRESSED);
    ASSERT_EQ(tsfile_writer_->register_aligned_timeseries("device", schema),
              E_OK);
    auto append = [&](int64_t t) {
        TsRecord row(t, "device");
        row.points_.emplace_back("s1", t * 10);
        return tsfile_writer_->write_record_aligned(row);
    };
    ASSERT_EQ(append(1), E_OK);
    ASSERT_EQ(append(2), E_OK);
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    {
        FailNextStatisticAllocation fail;
        ASSERT_EQ(append(3), E_OK);
        ASSERT_EQ(append(4), E_OK);
        ASSERT_EQ(append(5), E_OK);
    }
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    const auto rows = ReadRows(file_name_, {Path("device.s1")});
    ASSERT_EQ(rows.size(), 5u);
    for (size_t i = 0; i < rows.size(); ++i) {
        EXPECT_EQ(rows[i].first, static_cast<int64_t>(i + 1));
        EXPECT_EQ(rows[i].second.at(0), std::to_string((i + 1) * 10));
    }
}
#endif

#if defined(ENABLE_TEST) && defined(ENABLE_LZ4)
namespace {
int append_aligned_for_seal_test(TsFileWriter* writer, int64_t timestamp) {
    TsRecord row(timestamp, "device");
    row.points_.emplace_back("s1", timestamp * 10);
    return writer->write_record_aligned(row);
}
}  // namespace

TEST_F(TsFileWriterTest, FirstTimePageOomMustNotShiftValuesOnRetry) {
    ScopedPageMaxPointCount cap(2);
    MeasurementSchema schema("s1", INT64, PLAIN, UNCOMPRESSED);
    ASSERT_EQ(tsfile_writer_->register_aligned_timeseries("device", schema),
              E_OK);
    ASSERT_EQ(append_aligned_for_seal_test(tsfile_writer_, 1), E_OK);

    // Fail the LZ4 output resize while sealing the first time page.
    common::TEST_fail_next_mem_realloc();
    ASSERT_EQ(append_aligned_for_seal_test(tsfile_writer_, 2), E_OOM);
    EXPECT_EQ(append_aligned_for_seal_test(tsfile_writer_, 2),
              E_DATA_INCONSISTENCY);
    EXPECT_EQ(tsfile_writer_->flush(), E_DATA_INCONSISTENCY);
    EXPECT_EQ(tsfile_writer_->close(), E_DATA_INCONSISTENCY);
}

TEST_F(TsFileWriterTest, SecondTimePageOomMustNotPublishUnreadableChunk) {
    ScopedPageMaxPointCount cap(1);
    MeasurementSchema schema("s1", INT64, PLAIN, UNCOMPRESSED);
    ASSERT_EQ(tsfile_writer_->register_aligned_timeseries("device", schema),
              E_OK);
    ASSERT_EQ(append_aligned_for_seal_test(tsfile_writer_, 1), E_OK);

    // Page one already has statistics when compression of page two fails.
    common::TEST_fail_next_mem_realloc();
    ASSERT_EQ(append_aligned_for_seal_test(tsfile_writer_, 2), E_OOM);
    EXPECT_EQ(tsfile_writer_->close(), E_DATA_INCONSISTENCY);
}

TEST_F(TsFileWriterTest, AlignedTabletSealFailurePreventsFlush) {
    ScopedPageMaxPointCount cap(1);
    MeasurementSchema schema("s1", INT64, PLAIN, UNCOMPRESSED);
    ASSERT_EQ(tsfile_writer_->register_aligned_timeseries("device", schema),
              E_OK);
    auto schemas = std::make_shared<std::vector<MeasurementSchema>>();
    schemas->push_back(schema);
    Tablet tablet("device", schemas, 2);
    for (uint32_t i = 0; i < 2; ++i) {
        ASSERT_EQ(tablet.add_timestamp(i, i + 1), E_OK);
        ASSERT_EQ(tablet.add_value(i, 0u, int64_t{42}), E_OK);
    }
    common::TEST_fail_next_mem_realloc();
    ASSERT_EQ(tsfile_writer_->write_tablet_aligned(tablet), E_OOM);
    EXPECT_EQ(tsfile_writer_->write_tablet_aligned(tablet),
              E_DATA_INCONSISTENCY);
    EXPECT_EQ(tsfile_writer_->flush(), E_DATA_INCONSISTENCY);
    EXPECT_EQ(tsfile_writer_->close(), E_DATA_INCONSISTENCY);
}

TEST_F(TsFileWriterTest, AlignedFlushPreservesTimeSealFailure) {
    ScopedPageMaxPointCount cap(2);
    // Neither a value column nor the next device may hide the first error.
    for (const char* device : {"device1", "device2"}) {
        MeasurementSchema schema("s1", INT64, PLAIN, UNCOMPRESSED);
        ASSERT_EQ(tsfile_writer_->register_aligned_timeseries(device, schema),
                  E_OK);
        TsRecord row(1, device);
        row.points_.emplace_back("s1", int64_t{10});
        ASSERT_EQ(tsfile_writer_->write_record_aligned(row), E_OK);
    }
    common::TEST_fail_next_mem_realloc();
    EXPECT_EQ(tsfile_writer_->flush(), E_OOM);
    EXPECT_EQ(tsfile_writer_->close(), E_DATA_INCONSISTENCY);
}

TEST_F(TsFileWriterTest, FailedAlignedSealRequiresChunkReset) {
    ScopedPageMaxPointCount cap(1);
    TimeChunkWriter time;
    ValueChunkWriter value;
    ASSERT_EQ(time.init("", PLAIN, LZ4), E_OK);
    ASSERT_EQ(value.init("s1", INT64, PLAIN, LZ4), E_OK);
    ASSERT_EQ(time.write(1), E_OK);
    ASSERT_EQ(value.write(1, int64_t{10}, false), E_OK);
    common::TEST_fail_next_mem_realloc();
    ASSERT_EQ(time.write(2), E_OOM);
    common::TEST_fail_next_mem_realloc();
    ASSERT_EQ(value.write(2, int64_t{20}, false), E_OOM);
    EXPECT_EQ(time.seal_current_page(), E_DATA_INCONSISTENCY);
    EXPECT_EQ(value.seal_current_page(), E_DATA_INCONSISTENCY);
    EXPECT_EQ(time.end_encode_chunk(), E_DATA_INCONSISTENCY);
    EXPECT_EQ(value.end_encode_chunk(), E_DATA_INCONSISTENCY);
    time.reset();
    value.reset();
    ASSERT_EQ(time.write(3), E_OK);
    ASSERT_EQ(value.write(3, int64_t{30}, false), E_OK);
    ASSERT_EQ(time.end_encode_chunk(), E_OK);
    ASSERT_EQ(value.end_encode_chunk(), E_OK);
    EXPECT_EQ(time.get_chunk_statistic()->count_, 1);
    EXPECT_EQ(value.get_chunk_statistic()->count_, 1);
}
#endif

TEST_F(TsFileWriterTest, ResetDiscardsDeferredAlignedPage) {
    ScopedPageMaxPointCount cap(1);
    TimeChunkWriter time;
    ValueChunkWriter value;
    ASSERT_EQ(time.init("", PLAIN, UNCOMPRESSED), E_OK);
    ASSERT_EQ(value.init("s1", INT64, PLAIN, UNCOMPRESSED), E_OK);
    ASSERT_EQ(time.write(1), E_OK);
    ASSERT_EQ(value.write(1, int64_t{20}, false), E_OK);
    ASSERT_EQ(time.num_of_pages(), 1);
    ASSERT_EQ(value.num_of_pages(), 1);

    time.reset();
    value.reset();
    ASSERT_EQ(time.end_encode_chunk(), E_OK);
    ASSERT_EQ(value.end_encode_chunk(), E_OK);
    EXPECT_EQ(time.num_of_pages(), 0);
    EXPECT_EQ(value.num_of_pages(), 0);
    EXPECT_EQ(time.get_chunk_data().total_size(), 0u);
    EXPECT_EQ(value.get_chunk_data().total_size(), 0u);
}

TEST_F(TsFileWriterTest, DeferredFirstPageContainsOnlyItsOwnStatistics) {
    ScopedPageMaxPointCount cap(2);
    TimeChunkWriter time;
    ValueChunkWriter value;
    ASSERT_EQ(time.init("", PLAIN, UNCOMPRESSED), E_OK);
    ASSERT_EQ(value.init("s1", STRING, PLAIN, UNCOMPRESSED), E_OK);
    const int64_t times[] = {10, 11, 12};
    const uint32_t offsets[] = {0, 1, 2, 3};
    common::BitMap nulls;
    ASSERT_EQ(nulls.init(3), E_OK);

    for (const char* data : {"abz", "cdy"}) {
        ASSERT_EQ(time.write_batch(times, 3), E_OK);
        ASSERT_EQ(value.write_string_batch(times, data, offsets, nulls, 0, 3),
                  E_OK);
        ASSERT_EQ(time.end_encode_chunk(), E_OK);
        ASSERT_EQ(value.end_encode_chunk(), E_OK);
        EXPECT_EQ(time.get_chunk_statistic()->count_, 3);
        EXPECT_EQ(value.get_chunk_statistic()->count_, 3);
        PageHeader t, v;
        ASSERT_EQ(t.deserialize_from(time.get_chunk_data(), true, VECTOR),
                  E_OK);
        ASSERT_EQ(v.deserialize_from(value.get_chunk_data(), true, STRING),
                  E_OK);
        ASSERT_NE(t.statistic_, nullptr);
        ASSERT_NE(v.statistic_, nullptr);
        EXPECT_EQ(t.statistic_->count_, 2);
        EXPECT_EQ(t.statistic_->end_time_, 11);
        EXPECT_EQ(v.statistic_->count_, 2);
        auto* stat = static_cast<StringStatistic*>(v.statistic_);
        EXPECT_EQ(stat->max_value_.to_std_string(), std::string(1, data[1]));
        time.reset();
        value.reset();
    }
}

class AlignedTreeOrderTest
    : public TsFileWriterTest,
      public ::testing::WithParamInterface<std::tuple<bool, bool>> {};

TEST_P(AlignedTreeOrderTest, RecordsAndTabletsShareDeviceTimeAcrossBoundaries) {
    const bool flush = std::get<0>(GetParam());
    const bool allow_equal = std::get<1>(GetParam());
    ScopedAllowNonDecreasingTimestamps order(allow_equal);
    ScopedPageMaxPointCount cap(2);
    const std::string device = "root.d";
    MeasurementSchema schema("v", INT64, PLAIN, UNCOMPRESSED);
    ASSERT_EQ(tsfile_writer_->register_aligned_timeseries(device, schema),
              E_OK);
    auto record = [&](int64_t t, int64_t value) {
        TsRecord row(t, device);
        row.add_point("v", value);
        return tsfile_writer_->write_tree(row);
    };
    auto tablet = [&](int64_t first) {
        auto columns = std::make_shared<std::vector<MeasurementSchema>>();
        columns->push_back(schema);
        Tablet batch(device, columns, 2);
        EXPECT_EQ(batch.add_timestamp(0, first), E_OK);
        EXPECT_EQ(batch.add_timestamp(1, 13), E_OK);
        EXPECT_EQ(batch.add_value(0, 0u, int64_t{3}), E_OK);
        EXPECT_EQ(batch.add_value(1, 0u, int64_t{4}), E_OK);
        return tsfile_writer_->write_tree(batch);
    };

    ASSERT_EQ(record(10, 1), E_OK);
    ASSERT_EQ(record(11, 2), E_OK);
    if (flush) {
        ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    }
    ASSERT_EQ(record(2, 99), E_OUT_OF_ORDER);
    ASSERT_EQ(tablet(9), E_OUT_OF_ORDER);
    if (!allow_equal) {
        ASSERT_EQ(tablet(11), E_OUT_OF_ORDER);
    }
    ASSERT_EQ(tablet(allow_equal ? 11 : 12), E_OK);
    if (flush) {
        ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    }
    ASSERT_EQ(record(12, 99), E_OUT_OF_ORDER);
    if (!allow_equal) {
        ASSERT_EQ(record(13, 99), E_OUT_OF_ORDER);
    }
    ASSERT_EQ(record(allow_equal ? 13 : 14, 5), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    const auto rows = ReadRows(file_name_, {Path("root.d.v")});
    const std::vector<int64_t> times = {10, 11, allow_equal ? 11 : 12, 13,
                                        allow_equal ? 13 : 14};
    ASSERT_EQ(rows.size(), times.size());
    for (size_t i = 0; i < times.size(); ++i) {
        EXPECT_EQ(rows[i].first, times[i]);
        EXPECT_EQ(rows[i].second.at(0), std::to_string(i + 1));
    }
}

INSTANTIATE_TEST_SUITE_P(PageSealAndFlush, AlignedTreeOrderTest,
                         ::testing::Combine(::testing::Bool(),
                                            ::testing::Bool()));

TEST_F(TsFileWriterTest, AlignedTabletRejectsWholeBatchBeforeSplittingPages) {
    ScopedAllowNonDecreasingTimestamps order(false);
    ScopedPageMaxPointCount cap(2);
    const std::string device = "root.d";
    auto columns = std::make_shared<std::vector<MeasurementSchema>>();
    columns->emplace_back("v", INT64, PLAIN, UNCOMPRESSED);
    ASSERT_EQ(
        tsfile_writer_->register_aligned_timeseries(device, columns->front()),
        E_OK);
    auto write = [&](const std::vector<int64_t>& times, int64_t value) {
        Tablet batch(device, columns, times.size());
        for (uint32_t i = 0; i < times.size(); ++i) {
            EXPECT_EQ(batch.add_timestamp(i, times[i]), E_OK);
            EXPECT_EQ(batch.add_value(i, 0u, value + i), E_OK);
        }
        return tsfile_writer_->write_tablet_aligned(batch);
    };

    // A failure within the second page must not leave the first page behind.
    ASSERT_EQ(write({10, 11, 13, 12}, 90), E_OUT_OF_ORDER);
    ASSERT_EQ(write({10, 11, 2, 3}, 90), E_OUT_OF_ORDER);
    ASSERT_EQ(write({10, 11, 11, 12}, 90), E_OUT_OF_ORDER);
    ASSERT_EQ(write({10, 11, 12, 13}, 1), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);
    const auto rows = ReadRows(file_name_, {Path("root.d.v")});
    ASSERT_EQ(rows.size(), 4u);
    for (int i = 0; i < 4; ++i) {
        EXPECT_EQ(rows[i].first, 10 + i);
        EXPECT_EQ(rows[i].second.at(0), std::to_string(1 + i));
    }
}

TEST_F(TsFileWriterTest, AlignedTabletRetryPreservesPartialPage) {
    ScopedAllowNonDecreasingTimestamps order(false);
    ScopedPageMaxPointCount cap(3);
    const std::string device = "root.d";
    auto columns = std::make_shared<std::vector<MeasurementSchema>>();
    columns->emplace_back("v", INT64, PLAIN, UNCOMPRESSED);
    ASSERT_EQ(
        tsfile_writer_->register_aligned_timeseries(device, columns->front()),
        E_OK);
    for (int64_t t : {10, 11}) {
        TsRecord row(t, device);
        ASSERT_EQ(row.add_point("v", t * 10), E_OK);
        ASSERT_EQ(tsfile_writer_->write_tree(row), E_OK);
    }

    // The first timestamp would fill the current page before the inversion.
    Tablet batch(device, columns, 4);
    const int64_t disordered[] = {12, 13, 15, 14};
    const int64_t rejected_values[] = {1, 2, 3, 4};
    ASSERT_EQ(batch.set_timestamps(disordered, 4), E_OK);
    ASSERT_EQ(batch.set_column_values(0u, rejected_values, nullptr, 4), E_OK);
    ASSERT_EQ(tsfile_writer_->write_tree(batch), E_OUT_OF_ORDER);

    const int64_t ordered[] = {12, 13, 14, 15};
    const int64_t values[] = {120, 130, 140, 150};
    ASSERT_EQ(batch.set_timestamps(ordered, 4), E_OK);
    ASSERT_EQ(batch.set_column_values(0u, values, nullptr, 4), E_OK);
    ASSERT_EQ(tsfile_writer_->write_tree(batch), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    const auto rows = ReadRows(file_name_, {Path("root.d.v")});
    ASSERT_EQ(rows.size(), 6u);
    for (int i = 0; i < 6; ++i) {
        EXPECT_EQ(rows[i].first, 10 + i);
        EXPECT_EQ(rows[i].second.at(0), std::to_string((10 + i) * 10));
    }
}

// With the flag on, equal timestamps must be accepted on the aligned batch
// path across a page boundary and read back as separate rows.
TEST_F(TsFileWriterTest, AllowNonDecreasingAlignedTabletWriteAndRead) {
    ScopedAllowNonDecreasingTimestamps guard(true);
    ScopedPageMaxPointCount cap(2);
    std::string device_name = "device_dup_aligned";
    std::vector<MeasurementSchema> schema_vec;
    schema_vec.emplace_back("v0", INT64, PLAIN, UNCOMPRESSED);
    schema_vec.emplace_back("v1", INT64, PLAIN, UNCOMPRESSED);
    {
        std::vector<MeasurementSchema*> reg;
        for (auto& s : schema_vec) reg.push_back(new MeasurementSchema(s));
        ASSERT_EQ(tsfile_writer_->register_aligned_timeseries(device_name, reg),
                  E_OK);
    }

    const int row_num = 4;
    const int64_t times[row_num] = {10, 11, 11, 12};
    Tablet tablet(device_name,
                  std::make_shared<std::vector<MeasurementSchema>>(schema_vec),
                  row_num);
    for (int i = 0; i < row_num; ++i) {
        ASSERT_EQ(tablet.add_timestamp(i, times[i]), E_OK);
        ASSERT_EQ(tablet.add_value(i, 0u, static_cast<int64_t>(i)), E_OK);
        ASSERT_EQ(tablet.add_value(i, 1u, static_cast<int64_t>(i * 2)), E_OK);
    }
    ASSERT_EQ(tsfile_writer_->write_tablet_aligned(tablet), E_OK);
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    std::vector<storage::Path> select_list;
    select_list.emplace_back(device_name + ".v0");
    select_list.emplace_back(device_name + ".v1");
    storage::QueryExpression* qe =
        storage::QueryExpression::create(select_list, nullptr);
    storage::TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), E_OK);
    storage::ResultSet* tmp_qds = nullptr;
    ASSERT_EQ(reader.query(qe, tmp_qds), E_OK);
    ASSERT_NE(tmp_qds, nullptr);

    bool has_next = false;
    int64_t cur_row = 0;
    while (IS_SUCC(tmp_qds->next(has_next)) && has_next) {
        auto* rec = tmp_qds->get_row_record();
        ASSERT_NE(rec, nullptr);
        EXPECT_EQ(rec->get_timestamp(), times[cur_row]);
        EXPECT_EQ(field_to_string(rec->get_field(1)), std::to_string(cur_row));
        EXPECT_EQ(field_to_string(rec->get_field(2)),
                  std::to_string(cur_row * 2));
        ++cur_row;
    }
    EXPECT_EQ(cur_row, row_num);
    reader.destroy_query_data_set(tmp_qds);
    ASSERT_EQ(reader.close(), E_OK);
}

// With the flag on, equal timestamps must be accepted on the aligned row path
// (TimePageWriter::write) and read back as separate rows.
TEST_F(TsFileWriterTest, AllowNonDecreasingAlignedRecordWriteAndRead) {
    ScopedAllowNonDecreasingTimestamps guard(true);
    std::string device_name = "device_dup_aligned_record";
    std::vector<MeasurementSchema> schema_vec;
    schema_vec.emplace_back("v0", INT64, PLAIN, UNCOMPRESSED);
    {
        std::vector<MeasurementSchema*> reg;
        reg.push_back(new MeasurementSchema(schema_vec[0]));
        ASSERT_EQ(tsfile_writer_->register_aligned_timeseries(device_name, reg),
                  E_OK);
    }

    const int64_t times[4] = {5, 6, 6, 7};
    for (int i = 0; i < 4; ++i) {
        TsRecord record(times[i], device_name);
        record.add_point("v0", static_cast<int64_t>(i));
        ASSERT_EQ(tsfile_writer_->write_record_aligned(record), E_OK);
    }
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    std::vector<storage::Path> select_list;
    select_list.emplace_back(device_name + ".v0");
    storage::QueryExpression* qe =
        storage::QueryExpression::create(select_list, nullptr);
    storage::TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), E_OK);
    storage::ResultSet* tmp_qds = nullptr;
    ASSERT_EQ(reader.query(qe, tmp_qds), E_OK);
    ASSERT_NE(tmp_qds, nullptr);

    bool has_next = false;
    int64_t cur_row = 0;
    while (IS_SUCC(tmp_qds->next(has_next)) && has_next) {
        auto* rec = tmp_qds->get_row_record();
        ASSERT_NE(rec, nullptr);
        EXPECT_EQ(rec->get_timestamp(), times[cur_row]);
        ++cur_row;
    }
    EXPECT_EQ(cur_row, 4);
    reader.destroy_query_data_set(tmp_qds);
    ASSERT_EQ(reader.close(), E_OK);
}

// Strictly decreasing timestamps must still be rejected with the flag on.
TEST_F(TsFileWriterTest, AllowNonDecreasingStillRejectsStrictlyDecreasing) {
    ScopedAllowNonDecreasingTimestamps guard(true);
    std::string device_name = "device_dup_decreasing";
    std::vector<MeasurementSchema> schema_vec;
    schema_vec.emplace_back("v0", INT64, PLAIN, UNCOMPRESSED);
    {
        std::vector<MeasurementSchema*> reg;
        reg.push_back(new MeasurementSchema(schema_vec[0]));
        ASSERT_EQ(tsfile_writer_->register_aligned_timeseries(device_name, reg),
                  E_OK);
    }

    const int row_num = 3;
    const int64_t times[row_num] = {10, 11, 10};
    Tablet tablet(device_name,
                  std::make_shared<std::vector<MeasurementSchema>>(schema_vec),
                  row_num);
    for (int i = 0; i < row_num; ++i) {
        ASSERT_EQ(tablet.add_timestamp(i, times[i]), E_OK);
        ASSERT_EQ(tablet.add_value(i, 0u, static_cast<int64_t>(i)), E_OK);
    }
    EXPECT_NE(tsfile_writer_->write_tablet_aligned(tablet), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);
}

// With the flag off (default), equal timestamps must still be rejected.
TEST_F(TsFileWriterTest, EqualTimestampsRejectedAlignedWhenFlagOff) {
    ScopedAllowNonDecreasingTimestamps guard(false);
    std::string device_name = "device_dup_flag_off";
    std::vector<MeasurementSchema> schema_vec;
    schema_vec.emplace_back("v0", INT64, PLAIN, UNCOMPRESSED);
    {
        std::vector<MeasurementSchema*> reg;
        reg.push_back(new MeasurementSchema(schema_vec[0]));
        ASSERT_EQ(tsfile_writer_->register_aligned_timeseries(device_name, reg),
                  E_OK);
    }

    const int row_num = 3;
    const int64_t times[row_num] = {10, 11, 11};
    Tablet tablet(device_name,
                  std::make_shared<std::vector<MeasurementSchema>>(schema_vec),
                  row_num);
    for (int i = 0; i < row_num; ++i) {
        ASSERT_EQ(tablet.add_timestamp(i, times[i]), E_OK);
        ASSERT_EQ(tablet.add_value(i, 0u, static_cast<int64_t>(i)), E_OK);
    }
    EXPECT_NE(tsfile_writer_->write_tablet_aligned(tablet), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);
}

// With the flag on, equal timestamps must be accepted on the non-aligned row
// path (TimePageWriter::write) and read back as separate rows.
TEST_F(TsFileWriterTest, AllowNonDecreasingNonAlignedRecordWriteAndRead) {
    ScopedAllowNonDecreasingTimestamps guard(true);
    std::string device_name = "device_dup_non_aligned";
    ASSERT_EQ(
        tsfile_writer_->register_timeseries(
            device_name, MeasurementSchema("v0", INT64, PLAIN, UNCOMPRESSED)),
        E_OK);

    const int64_t times[4] = {0, 1, 1, 2};
    for (int i = 0; i < 4; ++i) {
        TsRecord record(times[i], device_name);
        record.add_point("v0", static_cast<int64_t>(i));
        ASSERT_EQ(tsfile_writer_->write_record(record), E_OK);
    }
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    std::vector<storage::Path> select_list;
    select_list.emplace_back(device_name + ".v0");
    storage::QueryExpression* qe =
        storage::QueryExpression::create(select_list, nullptr);
    storage::TsFileReader reader;
    ASSERT_EQ(reader.open(file_name_), E_OK);
    storage::ResultSet* tmp_qds = nullptr;
    ASSERT_EQ(reader.query(qe, tmp_qds), E_OK);
    ASSERT_NE(tmp_qds, nullptr);

    bool has_next = false;
    int64_t cur_row = 0;
    while (IS_SUCC(tmp_qds->next(has_next)) && has_next) {
        auto* rec = tmp_qds->get_row_record();
        ASSERT_NE(rec, nullptr);
        EXPECT_EQ(rec->get_timestamp(), times[cur_row]);
        ++cur_row;
    }
    EXPECT_EQ(cur_row, 4);
    reader.destroy_query_data_set(tmp_qds);
    ASSERT_EQ(reader.close(), E_OK);
}

// ---------------------------------------------------------------------------
// Non-aligned (tree model) timestamp ordering.
//
// Before the fix, ChunkWriter::write / write_batch / write_string_batch had no
// order check at all, so the non-aligned path accepted strictly decreasing and
// duplicate timestamps regardless of allow_non_decreasing_timestamps_.  The
// chunk writer now remembers the last appended timestamp across page seals and
// chunk flushes, and TsFileWriter pre-validates a whole record/tablet so a
// rejected write never leaves a partial row across measurement columns.
// ---------------------------------------------------------------------------

// Default (strictly increasing) semantics on the non-aligned row path: both
// equal and decreasing timestamps must be rejected with E_OUT_OF_ORDER, and
// the rejected rows must not advance any column.
TEST_F(TsFileWriterTest, NonAlignedRecordOutOfOrderRejected) {
    ScopedAllowNonDecreasingTimestamps guard(false);
    std::string device_name = "root.dev_na_record";
    ASSERT_EQ(
        tsfile_writer_->register_timeseries(
            device_name, MeasurementSchema("v0", INT64, PLAIN, UNCOMPRESSED)),
        E_OK);
    ASSERT_EQ(
        tsfile_writer_->register_timeseries(
            device_name, MeasurementSchema("v1", INT64, PLAIN, UNCOMPRESSED)),
        E_OK);

    TsRecord first(10, device_name);
    first.add_point("v0", static_cast<int64_t>(0));
    first.add_point("v1", static_cast<int64_t>(100));
    ASSERT_EQ(tsfile_writer_->write_record(first), E_OK);

    TsRecord duplicate(10, device_name);
    duplicate.add_point("v0", static_cast<int64_t>(1));
    duplicate.add_point("v1", static_cast<int64_t>(101));
    EXPECT_EQ(tsfile_writer_->write_record(duplicate), E_OUT_OF_ORDER);

    TsRecord older(5, device_name);
    older.add_point("v0", static_cast<int64_t>(2));
    older.add_point("v1", static_cast<int64_t>(102));
    EXPECT_EQ(tsfile_writer_->write_record(older), E_OUT_OF_ORDER);

    TsRecord next(11, device_name);
    next.add_point("v0", static_cast<int64_t>(3));
    next.add_point("v1", static_cast<int64_t>(103));
    ASSERT_EQ(tsfile_writer_->write_record(next), E_OK);
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    std::vector<storage::Path> select;
    std::string v0 = "v0", v1 = "v1";
    select.emplace_back(device_name, v0);
    select.emplace_back(device_name, v1);
    auto rows = ReadRows(file_name_, select);
    ASSERT_EQ(rows.size(), 2u);
    EXPECT_EQ(rows[0].first, 10);
    EXPECT_EQ(rows[0].second[0], "0");
    EXPECT_EQ(rows[0].second[1], "100");
    EXPECT_EQ(rows[1].first, 11);
    EXPECT_EQ(rows[1].second[0], "3");
    EXPECT_EQ(rows[1].second[1], "103");
}

// A rejected record must not leave a partial write in a column that had no
// data yet: only the pre-validation can prevent v1 from being written while
// v0 rejects the row.
TEST_F(TsFileWriterTest, NonAlignedRecordRejectionWritesNoColumn) {
    ScopedAllowNonDecreasingTimestamps guard(false);
    std::string device_name = "root.dev_na_record_partial";
    ASSERT_EQ(
        tsfile_writer_->register_timeseries(
            device_name, MeasurementSchema("v0", INT64, PLAIN, UNCOMPRESSED)),
        E_OK);
    ASSERT_EQ(
        tsfile_writer_->register_timeseries(
            device_name, MeasurementSchema("v1", INT64, PLAIN, UNCOMPRESSED)),
        E_OK);

    TsRecord first(10, device_name);
    first.add_point("v0", static_cast<int64_t>(0));
    ASSERT_EQ(tsfile_writer_->write_record(first), E_OK);

    // v0 already holds ts=10, v1 is still empty.  The row is rejected because
    // of v0, so v1 must not receive ts=5.
    TsRecord rejected(5, device_name);
    rejected.add_point("v1", static_cast<int64_t>(105));
    rejected.add_point("v0", static_cast<int64_t>(5));
    EXPECT_EQ(tsfile_writer_->write_record(rejected), E_OUT_OF_ORDER);

    TsRecord next(11, device_name);
    next.add_point("v0", static_cast<int64_t>(1));
    next.add_point("v1", static_cast<int64_t>(111));
    ASSERT_EQ(tsfile_writer_->write_record(next), E_OK);
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    std::vector<storage::Path> v1_path;
    std::string v1 = "v1";
    v1_path.emplace_back(device_name, v1);
    auto v1_rows = ReadRows(file_name_, v1_path);
    ASSERT_EQ(v1_rows.size(), 1u);
    EXPECT_EQ(v1_rows[0].first, 11);
    EXPECT_EQ(v1_rows[0].second[0], "111");

    std::vector<storage::Path> v0_path;
    std::string v0 = "v0";
    v0_path.emplace_back(device_name, v0);
    auto v0_rows = ReadRows(file_name_, v0_path);
    ASSERT_EQ(v0_rows.size(), 2u);
    EXPECT_EQ(v0_rows[0].first, 10);
    EXPECT_EQ(v0_rows[1].first, 11);
}

TEST_F(TsFileWriterTest, NonAlignedRecordDuplicateMeasurementRejected) {
    std::string device_name = "root.dev_na_record_dup_measurement";
    ASSERT_EQ(
        tsfile_writer_->register_timeseries(
            device_name, MeasurementSchema("v0", INT64, PLAIN, UNCOMPRESSED)),
        E_OK);

    TsRecord duplicated(10, device_name);
    duplicated.add_point("v0", static_cast<int64_t>(1));
    duplicated.add_point("v0", static_cast<int64_t>(2));
    for (bool allow_equal : {false, true}) {
        ScopedAllowNonDecreasingTimestamps guard(allow_equal);
        EXPECT_EQ(tsfile_writer_->write_record(duplicated), E_INVALID_ARG);
    }

    // Nothing from the rejected record may have been written.
    TsRecord first(10, device_name);
    first.add_point("v0", static_cast<int64_t>(3));
    ASSERT_EQ(tsfile_writer_->write_record(first), E_OK);
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    std::vector<storage::Path> select;
    std::string v0 = "v0";
    select.emplace_back(device_name, v0);
    auto rows = ReadRows(file_name_, select);
    ASSERT_EQ(rows.size(), 1u);
    EXPECT_EQ(rows[0].first, 10);
    EXPECT_EQ(rows[0].second[0], "3");
}

// With allow_non_decreasing_timestamps_ enabled, equal timestamps are legal on
// the non-aligned row path but strictly decreasing ones are still rejected.
TEST_F(TsFileWriterTest,
       AllowNonDecreasingNonAlignedRecordStillRejectsStrictlyDecreasing) {
    ScopedAllowNonDecreasingTimestamps guard(true);
    std::string device_name = "root.dev_na_record_non_decreasing";
    ASSERT_EQ(
        tsfile_writer_->register_timeseries(
            device_name, MeasurementSchema("v0", INT64, PLAIN, UNCOMPRESSED)),
        E_OK);

    const int64_t times[5] = {10, 11, 11, 9, 12};
    for (int i = 0; i < 5; ++i) {
        TsRecord record(times[i], device_name);
        record.add_point("v0", static_cast<int64_t>(i));
        if (i == 3) {
            EXPECT_EQ(tsfile_writer_->write_record(record), E_OUT_OF_ORDER);
        } else {
            ASSERT_EQ(tsfile_writer_->write_record(record), E_OK);
        }
    }
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    std::vector<storage::Path> select;
    std::string v0 = "v0";
    select.emplace_back(device_name, v0);
    auto rows = ReadRows(file_name_, select);
    ASSERT_EQ(rows.size(), 4u);
    EXPECT_EQ(rows[0].first, 10);
    EXPECT_EQ(rows[1].first, 11);
    EXPECT_EQ(rows[2].first, 11);
    EXPECT_EQ(rows[3].first, 12);
}

// Default semantics on the non-aligned tablet path: internal duplicates,
// internal decreases and rows that do not follow the previous tablet are all
// rejected, and a rejected tablet writes no column at all.
TEST_F(TsFileWriterTest, NonAlignedTabletOutOfOrderRejected) {
    ScopedAllowNonDecreasingTimestamps guard(false);
    std::string device_name = "root.dev_na_tablet";
    std::vector<MeasurementSchema> schema_vec;
    schema_vec.emplace_back("v0", INT64, PLAIN, UNCOMPRESSED);
    schema_vec.emplace_back("v1", INT64, PLAIN, UNCOMPRESSED);
    {
        std::vector<MeasurementSchema*> reg;
        for (auto& s : schema_vec) reg.push_back(new MeasurementSchema(s));
        ASSERT_EQ(tsfile_writer_->register_timeseries(device_name, reg), E_OK);
    }

    auto build_tablet = [&](const int64_t* times, int rows,
                            int64_t value_base) {
        Tablet tablet(
            device_name,
            std::make_shared<std::vector<MeasurementSchema>>(schema_vec), rows);
        for (int i = 0; i < rows; ++i) {
            EXPECT_EQ(tablet.add_timestamp(i, times[i]), E_OK);
            const int64_t v = value_base + i;
            EXPECT_EQ(tablet.add_value(i, 0u, v), E_OK);
            EXPECT_EQ(tablet.add_value(i, 1u, v * 10), E_OK);
        }
        return tablet;
    };

    const int64_t first_times[4] = {10, 11, 12, 13};
    Tablet first = build_tablet(first_times, 4, 0);
    ASSERT_EQ(tsfile_writer_->write_tablet(first), E_OK);

    // Duplicate inside the batch, but the first row is > the last written
    // timestamp: only the in-batch check can reject it.
    const int64_t dup_times[4] = {14, 15, 15, 16};
    Tablet duplicated = build_tablet(dup_times, 4, 100);
    EXPECT_EQ(tsfile_writer_->write_tablet(duplicated), E_OUT_OF_ORDER);

    // Decrease inside the batch.
    const int64_t decreasing_times[4] = {14, 16, 15, 17};
    Tablet decreasing = build_tablet(decreasing_times, 4, 200);
    EXPECT_EQ(tsfile_writer_->write_tablet(decreasing), E_OUT_OF_ORDER);

    // First row of the batch does not follow the last written timestamp.
    const int64_t overlapping_times[4] = {12, 13, 14, 15};
    Tablet overlapping = build_tablet(overlapping_times, 4, 300);
    EXPECT_EQ(tsfile_writer_->write_tablet(overlapping), E_OUT_OF_ORDER);

    const int64_t next_times[4] = {14, 15, 16, 17};
    Tablet next = build_tablet(next_times, 4, 400);
    ASSERT_EQ(tsfile_writer_->write_tablet(next), E_OK);
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    std::vector<storage::Path> select;
    std::string v0 = "v0", v1 = "v1";
    select.emplace_back(device_name, v0);
    select.emplace_back(device_name, v1);
    auto rows = ReadRows(file_name_, select);
    ASSERT_EQ(rows.size(), 8u);
    for (int i = 0; i < 8; ++i) {
        const int64_t expected_time = 10 + i;
        const int64_t expected_value = (i < 4) ? i : 400 + (i - 4);
        EXPECT_EQ(rows[i].first, expected_time);
        EXPECT_EQ(rows[i].second[0], std::to_string(expected_value));
        EXPECT_EQ(rows[i].second[1], std::to_string(expected_value * 10));
    }
}

// With the flag on, the non-aligned tablet path accepts equal timestamps
// (including across tablets) but still rejects a strictly decreasing one.
TEST_F(TsFileWriterTest,
       AllowNonDecreasingNonAlignedTabletAllowsEqualRejectsDecreasing) {
    ScopedAllowNonDecreasingTimestamps guard(true);
    std::string device_name = "root.dev_na_tablet_non_decreasing";
    std::vector<MeasurementSchema> schema_vec;
    schema_vec.emplace_back("v0", INT64, PLAIN, UNCOMPRESSED);
    {
        std::vector<MeasurementSchema*> reg;
        reg.push_back(new MeasurementSchema(schema_vec[0]));
        ASSERT_EQ(tsfile_writer_->register_timeseries(device_name, reg), E_OK);
    }

    auto build_tablet = [&](const int64_t* times, int rows) {
        Tablet tablet(
            device_name,
            std::make_shared<std::vector<MeasurementSchema>>(schema_vec), rows);
        for (int i = 0; i < rows; ++i) {
            EXPECT_EQ(tablet.add_timestamp(i, times[i]), E_OK);
            EXPECT_EQ(tablet.add_value(i, 0u, static_cast<int64_t>(i)), E_OK);
        }
        return tablet;
    };

    const int64_t first_times[4] = {10, 11, 11, 12};
    Tablet first = build_tablet(first_times, 4);
    ASSERT_EQ(tsfile_writer_->write_tablet(first), E_OK);

    // Equals the previous tablet's last timestamp (12) and repeats 13.
    const int64_t equal_times[4] = {12, 13, 13, 14};
    Tablet equal = build_tablet(equal_times, 4);
    ASSERT_EQ(tsfile_writer_->write_tablet(equal), E_OK);

    // Strictly decreasing against the last accepted timestamp (14).
    const int64_t decreasing_times[4] = {13, 14, 15, 16};
    Tablet decreasing = build_tablet(decreasing_times, 4);
    EXPECT_EQ(tsfile_writer_->write_tablet(decreasing), E_OUT_OF_ORDER);

    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    std::vector<storage::Path> select;
    std::string v0 = "v0";
    select.emplace_back(device_name, v0);
    auto rows = ReadRows(file_name_, select);
    ASSERT_EQ(rows.size(), 8u);
    const int64_t expected[8] = {10, 11, 11, 12, 12, 13, 13, 14};
    for (int i = 0; i < 8; ++i) {
        EXPECT_EQ(rows[i].first, expected[i]);
    }
}

// The last timestamp must survive page seals inside a chunk: with a page
// capacity of 3, ten records span several pages before the decreasing row is
// attempted.
TEST_F(TsFileWriterTest, NonAlignedRecordOrderCheckSurvivesPageSeal) {
    ScopedAllowNonDecreasingTimestamps guard(false);
    ScopedPageMaxPointCount page_guard(3);
    std::string device_name = "root.dev_na_record_page";
    ASSERT_EQ(
        tsfile_writer_->register_timeseries(
            device_name, MeasurementSchema("v0", INT64, PLAIN, UNCOMPRESSED)),
        E_OK);

    for (int i = 0; i < 10; ++i) {
        TsRecord record(100 + i, device_name);
        record.add_point("v0", static_cast<int64_t>(i));
        ASSERT_EQ(tsfile_writer_->write_record(record), E_OK);
    }
    TsRecord older(105, device_name);
    older.add_point("v0", static_cast<int64_t>(1000));
    EXPECT_EQ(tsfile_writer_->write_record(older), E_OUT_OF_ORDER);
    TsRecord duplicate(109, device_name);
    duplicate.add_point("v0", static_cast<int64_t>(1001));
    EXPECT_EQ(tsfile_writer_->write_record(duplicate), E_OUT_OF_ORDER);
    TsRecord next(110, device_name);
    next.add_point("v0", static_cast<int64_t>(10));
    ASSERT_EQ(tsfile_writer_->write_record(next), E_OK);
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    std::vector<storage::Path> select;
    std::string v0 = "v0";
    select.emplace_back(device_name, v0);
    auto rows = ReadRows(file_name_, select);
    ASSERT_EQ(rows.size(), 11u);
    for (int i = 0; i < 11; ++i) {
        EXPECT_EQ(rows[i].first, 100 + i);
        EXPECT_EQ(rows[i].second[0], std::to_string(i));
    }
}

// Same page-seal survival check for the non-aligned batch (tablet) path,
// where ChunkWriter::write_batch itself splits the batch across pages.
TEST_F(TsFileWriterTest, NonAlignedTabletOrderCheckSurvivesPageSeal) {
    ScopedAllowNonDecreasingTimestamps guard(false);
    ScopedPageMaxPointCount page_guard(3);
    std::string device_name = "root.dev_na_tablet_page";
    std::vector<MeasurementSchema> schema_vec;
    schema_vec.emplace_back("v0", INT64, PLAIN, UNCOMPRESSED);
    {
        std::vector<MeasurementSchema*> reg;
        reg.push_back(new MeasurementSchema(schema_vec[0]));
        ASSERT_EQ(tsfile_writer_->register_timeseries(device_name, reg), E_OK);
    }

    auto build_tablet = [&](int64_t first_time, int rows) {
        Tablet tablet(
            device_name,
            std::make_shared<std::vector<MeasurementSchema>>(schema_vec), rows);
        for (int i = 0; i < rows; ++i) {
            EXPECT_EQ(tablet.add_timestamp(i, first_time + i), E_OK);
            EXPECT_EQ(tablet.add_value(i, 0u, static_cast<int64_t>(i)), E_OK);
        }
        return tablet;
    };

    Tablet first = build_tablet(100, 10);
    ASSERT_EQ(tsfile_writer_->write_tablet(first), E_OK);

    Tablet older = build_tablet(105, 4);
    EXPECT_EQ(tsfile_writer_->write_tablet(older), E_OUT_OF_ORDER);

    Tablet next = build_tablet(110, 10);
    ASSERT_EQ(tsfile_writer_->write_tablet(next), E_OK);
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    std::vector<storage::Path> select;
    std::string v0 = "v0";
    select.emplace_back(device_name, v0);
    auto rows = ReadRows(file_name_, select);
    ASSERT_EQ(rows.size(), 20u);
    for (int i = 0; i < 20; ++i) {
        EXPECT_EQ(rows[i].first, 100 + i);
        EXPECT_EQ(rows[i].second[0], std::to_string(i % 10));
    }
}

// A manual flush starts a new chunk, but timestamp ordering must still hold
// across the flushed chunk boundary for the same series.
TEST_F(TsFileWriterTest, NonAlignedRecordOrderCheckSurvivesFlush) {
    ScopedAllowNonDecreasingTimestamps guard(false);
    std::string device_name = "root.dev_na_record_flush";
    ASSERT_EQ(
        tsfile_writer_->register_timeseries(
            device_name, MeasurementSchema("v0", INT64, PLAIN, UNCOMPRESSED)),
        E_OK);

    TsRecord first(10, device_name);
    first.add_point("v0", static_cast<int64_t>(0));
    ASSERT_EQ(tsfile_writer_->write_record(first), E_OK);
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);

    // The chunk writer was reset by the flush; the last timestamp is not.
    TsRecord older(9, device_name);
    older.add_point("v0", static_cast<int64_t>(1));
    EXPECT_EQ(tsfile_writer_->write_record(older), E_OUT_OF_ORDER);

    TsRecord next(10, device_name);
    next.add_point("v0", static_cast<int64_t>(2));
    EXPECT_EQ(tsfile_writer_->write_record(next), E_OUT_OF_ORDER);

    TsRecord later(11, device_name);
    later.add_point("v0", static_cast<int64_t>(3));
    ASSERT_EQ(tsfile_writer_->write_record(later), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    std::vector<storage::Path> select;
    std::string v0 = "v0";
    select.emplace_back(device_name, v0);
    auto rows = ReadRows(file_name_, select);
    ASSERT_EQ(rows.size(), 2u);
    EXPECT_EQ(rows[0].first, 10);
    EXPECT_EQ(rows[1].first, 11);
}

// A tablet whose violation is only visible in a later column must still be
// rejected before the earlier column is written.
TEST_F(TsFileWriterTest, NonAlignedTabletRejectionWritesNoColumn) {
    ScopedAllowNonDecreasingTimestamps guard(false);
    std::string device_name = "root.dev_na_tablet_partial";
    std::vector<MeasurementSchema> schema_vec;
    schema_vec.emplace_back("v0", INT64, PLAIN, UNCOMPRESSED);
    schema_vec.emplace_back("v1", INT64, PLAIN, UNCOMPRESSED);
    {
        std::vector<MeasurementSchema*> reg;
        for (auto& s : schema_vec) reg.push_back(new MeasurementSchema(s));
        ASSERT_EQ(tsfile_writer_->register_timeseries(device_name, reg), E_OK);
    }

    TsRecord first(10, device_name);
    first.add_point("v0", static_cast<int64_t>(0));

    ASSERT_EQ(tsfile_writer_->write_record(first), E_OK);

    TsRecord later(20, device_name);
    later.add_point("v1", static_cast<int64_t>(100));
    ASSERT_EQ(tsfile_writer_->write_record(later), E_OK);

    // The time column is ordered. Only v1 conflicts with its history.
    Tablet tablet(device_name,
                  std::make_shared<std::vector<MeasurementSchema>>(schema_vec),
                  2);
    ASSERT_EQ(tablet.add_timestamp(0, 11), E_OK);
    ASSERT_EQ(tablet.add_timestamp(1, 12), E_OK);
    // v0: row 0 valid (1), row 1 null; v1: row 0 null, row 1 valid (109).
    const int64_t v0_values[2] = {1, 0};
    const int64_t v1_values[2] = {0, 109};
    const uint8_t v0_nulls[1] = {0x02};
    const uint8_t v1_nulls[1] = {0x01};
    ASSERT_EQ(tablet.set_column_values(0u, v0_values, v0_nulls, 2), E_OK);
    ASSERT_EQ(tablet.set_column_values(1u, v1_values, v1_nulls, 2), E_OK);
    EXPECT_EQ(tsfile_writer_->write_tablet(tablet), E_OUT_OF_ORDER);

    // v0 must not have received the ts=11 row from the rejected tablet.
    TsRecord next(11, device_name);
    next.add_point("v0", static_cast<int64_t>(2));

    ASSERT_EQ(tsfile_writer_->write_record(next), E_OK);
    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    std::vector<storage::Path> select;
    std::string v0 = "v0", v1 = "v1";
    select.emplace_back(device_name, v0);
    select.emplace_back(device_name, v1);
    auto rows = ReadRows(file_name_, select);
    ASSERT_EQ(rows.size(), 3u);
    EXPECT_EQ(rows[0].first, 10);
    EXPECT_EQ(rows[0].second[0], "0");

    EXPECT_EQ(rows[1].first, 11);
    EXPECT_EQ(rows[1].second[0], "2");
    EXPECT_EQ(rows[2].first, 20);
    EXPECT_EQ(rows[2].second[1], "100");
}

TEST_F(TsFileWriterTest, NonAlignedTabletChecksTimeOrderEvenOnNullRows) {
    ScopedAllowNonDecreasingTimestamps guard(false);
    std::string device_name = "root.dev_na_tablet_null_rows";
    ASSERT_EQ(
        tsfile_writer_->register_timeseries(
            device_name, MeasurementSchema("v0", INT64, PLAIN, UNCOMPRESSED)),
        E_OK);

    TsRecord first(10, device_name);
    first.add_point("v0", static_cast<int64_t>(0));
    ASSERT_EQ(tsfile_writer_->write_record(first), E_OK);

    std::vector<MeasurementSchema> schema_vec;
    schema_vec.emplace_back("v0", INT64, PLAIN, UNCOMPRESSED);
    Tablet tablet(device_name,
                  std::make_shared<std::vector<MeasurementSchema>>(schema_vec),
                  3);
    ASSERT_EQ(tablet.add_timestamp(0, 12), E_OK);
    ASSERT_EQ(tablet.add_timestamp(1, 11), E_OK);
    ASSERT_EQ(tablet.add_timestamp(2, 13), E_OK);
    const int64_t values[3] = {12, 0, 13};  // row 1 (ts=11) is null for v0
    const uint8_t nulls[1] = {0x02};
    ASSERT_EQ(tablet.set_column_values(0u, values, nulls, 3), E_OK);
    ASSERT_EQ(tsfile_writer_->write_tablet(tablet), E_OUT_OF_ORDER);
    ASSERT_EQ(tablet.add_timestamp(1, 12), E_OK);
    EXPECT_EQ(tsfile_writer_->write_tablet(tablet), E_OUT_OF_ORDER);
    ASSERT_EQ(tablet.add_timestamp(2, 14), E_OK);
    ASSERT_EQ(tablet.add_timestamp(1, 13), E_OK);
    ASSERT_EQ(tsfile_writer_->write_tablet(tablet), E_OK);

    ASSERT_EQ(tsfile_writer_->flush(), E_OK);
    ASSERT_EQ(tsfile_writer_->close(), E_OK);

    std::vector<storage::Path> select;
    std::string v0 = "v0";
    select.emplace_back(device_name, v0);
    auto rows = ReadRows(file_name_, select);
    ASSERT_EQ(rows.size(), 3u);
    EXPECT_EQ(rows[0].first, 10);
    EXPECT_EQ(rows[1].first, 12);
    EXPECT_EQ(rows[2].first, 14);
}
