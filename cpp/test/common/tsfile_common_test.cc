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
#include "common/tsfile_common.h"

#include <common/schema.h>
#include <gtest/gtest.h>

#include "common/global.h"
#include "compress/compressor_factory.h"

namespace storage {
TEST(PageHeaderTest, DefaultConstructor) {
    PageHeader header;
    EXPECT_EQ(header.uncompressed_size_, 0);
    EXPECT_EQ(header.compressed_size_, 0);
    EXPECT_EQ(header.statistic_, nullptr);
}

TEST(PageHeaderTest, Reset) {
    PageHeader header;
    header.uncompressed_size_ = 100;
    header.compressed_size_ = 50;
    ASSERT_EQ(
        StatisticFactory::alloc_statistic(common::BOOLEAN, header.statistic_),
        common::E_OK);

    header.reset();
    EXPECT_EQ(header.uncompressed_size_, 0);
    EXPECT_EQ(header.compressed_size_, 0);
}

TEST(PageHeaderTest, DeserializeEmptyPageConsumesSingleVarint) {
    // Java writes an empty value page as a single zero varint (see
    // ValueChunkWriter.writeEmptyPageToPageBuffer): it carries no compressed
    // size and no statistics. The C++ deserializer must not read past it.
    common::ByteStream in(1024, common::MOD_DEFAULT);
    ASSERT_EQ(common::E_OK, common::SerializationUtil::write_var_uint(0, in));
    // A following non-empty page header (uncompressed=10, compressed=5).
    ASSERT_EQ(common::E_OK, common::SerializationUtil::write_var_uint(10, in));
    ASSERT_EQ(common::E_OK, common::SerializationUtil::write_var_uint(5, in));

    PageHeader header;
    ASSERT_EQ(common::E_OK,
              header.deserialize_from(in, false, common::TSDataType::INT32));
    EXPECT_EQ(header.uncompressed_size_, 0U);
    EXPECT_EQ(header.compressed_size_, 0U);
    EXPECT_EQ(header.statistic_, nullptr);
    // The empty page header consumes exactly one byte (a single varint),
    // leaving the following page header intact.
    EXPECT_EQ(1U, in.read_pos());

    PageHeader next;
    ASSERT_EQ(common::E_OK,
              next.deserialize_from(in, false, common::TSDataType::INT32));
    EXPECT_EQ(next.uncompressed_size_, 10U);
    EXPECT_EQ(next.compressed_size_, 5U);
    EXPECT_EQ(next.statistic_, nullptr);
}

TEST(PageHeaderTest, DeserializeEmptyPageWithStatisticConsumesSingleVarint) {
    common::ByteStream in(1024, common::MOD_DEFAULT);
    ASSERT_EQ(common::E_OK, common::SerializationUtil::write_var_uint(0, in));

    PageHeader header;
    ASSERT_EQ(common::E_OK,
              header.deserialize_from(in, true, common::TSDataType::INT32));
    EXPECT_EQ(header.uncompressed_size_, 0U);
    EXPECT_EQ(header.compressed_size_, 0U);
    EXPECT_EQ(header.statistic_, nullptr);
    EXPECT_EQ(1U, in.read_pos());
}

TEST(PageHeaderTest, DeserializeRejectsUnsupportedDataType) {
    for (common::TSDataType dt : {common::UNKNOWN, common::INVALID_DATATYPE,
                                  static_cast<common::TSDataType>(99)}) {
        common::ByteStream in(1024, common::MOD_DEFAULT);
        ASSERT_EQ(common::E_OK,
                  common::SerializationUtil::write_var_uint(16, in));
        ASSERT_EQ(common::E_OK,
                  common::SerializationUtil::write_var_uint(8, in));

        PageHeader header;
        EXPECT_EQ(header.deserialize_from(in, true, dt),
                  common::E_TYPE_NOT_SUPPORTED);
        EXPECT_EQ(header.statistic_, nullptr);

        common::PageArena arena;
        arena.init(1024, common::MOD_TIMESERIES_INDEX_OBJ);
        TimeseriesIndex ts_index;
        ts_index.set_data_type(dt);
        EXPECT_EQ(ts_index.init_statistic(dt), common::E_TYPE_NOT_SUPPORTED);
        EXPECT_EQ(ts_index.deserialize_statistic(in, &arena),
                  common::E_TYPE_NOT_SUPPORTED);

        ChunkMeta chunk_meta;
        chunk_meta.data_type_ = dt;
        common::ByteStream cm_in(64, common::MOD_DEFAULT);
        ASSERT_EQ(common::E_OK,
                  common::SerializationUtil::write_i64(100, cm_in));
        EXPECT_EQ(chunk_meta.deserialize_from(cm_in, true, &arena),
                  common::E_TYPE_NOT_SUPPORTED);
        EXPECT_EQ(chunk_meta.statistic_, nullptr);
    }
}

TEST(ChunkHeaderTest, DefaultConstructor) {
    ChunkHeader header;
    EXPECT_EQ(header.measurement_name_, "");
    EXPECT_EQ(header.data_size_, 0);
    EXPECT_EQ(header.data_type_, common::INVALID_DATATYPE);
    EXPECT_EQ(header.compression_type_, common::INVALID_COMPRESSION);
    EXPECT_EQ(header.encoding_type_, common::INVALID_ENCODING);
    EXPECT_EQ(header.num_of_pages_, 0);
    EXPECT_EQ(header.serialized_size_, 0);
    EXPECT_EQ(header.chunk_type_, 0);
}

TEST(ChunkHeaderTest, Reset) {
    ChunkHeader header;
    header.measurement_name_ = "test";
    header.data_size_ = 100;
    header.data_type_ = common::TSDataType::INT32;
    header.compression_type_ = common::CompressionType::SNAPPY;
    header.encoding_type_ = common::TSEncoding::PLAIN;
    header.num_of_pages_ = 5;
    header.serialized_size_ = 50;
    header.chunk_type_ = 1;

    header.reset();
    EXPECT_EQ(header.measurement_name_, "test");
    EXPECT_EQ(header.data_size_, 0);
    EXPECT_EQ(header.data_type_, common::INT32);
    EXPECT_EQ(header.compression_type_, common::SNAPPY);
    EXPECT_EQ(header.encoding_type_, common::PLAIN);
    EXPECT_EQ(header.num_of_pages_, 0);
    EXPECT_EQ(header.serialized_size_, 0);
    EXPECT_EQ(header.chunk_type_, 0);
}

TEST(ChunkMetaTest, DefaultConstructor) {
    ChunkMeta meta;
    EXPECT_EQ(meta.offset_of_chunk_header_, 0);
    EXPECT_EQ(meta.statistic_, nullptr);
    EXPECT_EQ(meta.mask_, 0);
}

TEST(ChunkMetaTest, Init) {
    ChunkMeta meta;
    char name[] = "test";
    common::String measurement_name(name, sizeof(name));
    Statistic stat;
    common::PageArena pa;

    int ret = meta.init(measurement_name, common::TSDataType::INT32, 100, &stat,
                        1, common::PLAIN, common::UNCOMPRESSED, pa);
    EXPECT_EQ(ret, common::E_OK);
    EXPECT_EQ(meta.data_type_, common::TSDataType::INT32);
    EXPECT_EQ(meta.offset_of_chunk_header_, 100);
    EXPECT_EQ(meta.statistic_, &stat);
    EXPECT_EQ(meta.mask_, 1);
}

TEST(ChunkMetaTest, CanRetryCloneAfterStatisticAllocationFails) {
    common::PageArena arena;
    // Both names fit in one page, but the statistic needs a separate page.
    arena.init(sizeof(Int32Statistic) - 1, common::MOD_STATISTIC_OBJ);
    char name[] = "s";
    common::String measurement(name, 1);
    ChunkMeta source, copy;
    Int32Statistic stat;
    stat.update(1, int32_t{42});
    ASSERT_EQ(source.init(measurement, common::INT32, 0, &stat, 0,
                          common::PLAIN, common::UNCOMPRESSED, arena),
              common::E_OK);
    common::TEST_fail_next_mem_alloc(common::MOD_STATISTIC_OBJ);
    EXPECT_EQ(copy.clone_from(source, &arena), common::E_OOM);
    EXPECT_EQ(copy.statistic_, nullptr);
    ASSERT_EQ(copy.clone_from(source, &arena), common::E_OK);
    ASSERT_NE(copy.statistic_, nullptr);
    EXPECT_NE(copy.statistic_, &stat);
    EXPECT_EQ(copy.statistic_->count_, 1);
}

TEST(ChunkGroupMetaTest, Constructor) {
    common::PageArena pa;
    ChunkGroupMeta group_meta(&pa);
    EXPECT_EQ(group_meta.chunk_meta_list_.size(), 0);
}

TEST(ChunkGroupMetaTest, Init) {
    common::PageArena pa;
    ChunkGroupMeta group_meta(&pa);
    int ret =
        group_meta.init(std::make_shared<StringArrayDeviceID>("device_1"));
    EXPECT_EQ(ret, common::E_OK);
}

TEST(ChunkGroupMetaTest, Push) {
    common::PageArena pa;
    ChunkGroupMeta group_meta(&pa);
    ChunkMeta meta;
    int ret = group_meta.push(&meta);
    EXPECT_EQ(ret, common::E_OK);
    EXPECT_EQ(group_meta.chunk_meta_list_.size(), 1);
}

class TimeseriesIndexTest : public ::testing::Test {};

TEST_F(TimeseriesIndexTest, ConstructorAndDestructor) {
    TimeseriesIndex tsIndex;
    EXPECT_EQ(tsIndex.get_data_type(), common::INVALID_DATATYPE);
    EXPECT_EQ(tsIndex.get_statistic(), nullptr);
    EXPECT_EQ(tsIndex.get_chunk_meta_list(), nullptr);
}

TEST_F(TimeseriesIndexTest, ResetFunction) {
    TimeseriesIndex tsIndex;
    tsIndex.reset();
    EXPECT_EQ(tsIndex.get_data_type(), common::VECTOR);
    EXPECT_EQ(tsIndex.get_statistic(), nullptr);
    EXPECT_EQ(tsIndex.get_chunk_meta_list(), nullptr);
}

TEST_F(TimeseriesIndexTest, CanRetryCloneAfterStatisticAllocationFails) {
    common::PageArena arena;
    arena.init(1024, common::MOD_TIMESERIES_INDEX_OBJ);
    TimeseriesIndex source, copy;
    source.set_data_type(common::INT32);
    ASSERT_EQ(source.init_statistic(common::INT32), common::E_OK);
    common::TEST_fail_next_mem_alloc(common::MOD_TIMESERIES_INDEX_OBJ);
    EXPECT_EQ(copy.clone_from(source, &arena), common::E_OOM);
    EXPECT_EQ(copy.get_statistic(), nullptr);
    ASSERT_EQ(copy.clone_from(source, &arena), common::E_OK);
    ASSERT_NE(copy.get_statistic(), nullptr);
    EXPECT_EQ(copy.get_statistic()->get_type(), common::INT32);
}

TEST_F(TimeseriesIndexTest, CanReuseIndexAfterStatisticReadFails) {
    common::PageArena arena;
    arena.init(1024, common::MOD_TIMESERIES_INDEX_OBJ);
    common::ByteStream stats(1024, common::MOD_TIMESERIES_INDEX_OBJ);
    ASSERT_EQ(common::SerializationUtil::write_var_uint(1, stats),
              common::E_OK);
    TimeseriesIndex index;
    index.set_data_type(common::INT32);
    ASSERT_EQ(index.init_statistic(common::INT32), common::E_OK);
    ASSERT_EQ(index.deserialize_statistic(stats, &arena),
              common::E_PARTIAL_READ);
    index.reset();
    EXPECT_EQ(index.get_statistic(), nullptr);
    ASSERT_EQ(index.init_statistic(common::INT64), common::E_OK);
    EXPECT_EQ(index.get_statistic()->get_type(), common::INT64);
}

TEST_F(TimeseriesIndexTest, SerializeAndDeserialize) {
    common::PageArena arena;
    arena.init(1024, common::MOD_TIMESERIES_INDEX_OBJ);
    TimeseriesIndex tsIndex;
    common::ByteStream out(1024, common::MOD_TIMESERIES_INDEX_OBJ);
    char name[] = "test_measurement";
    common::String measurementName(name, sizeof(name));
    tsIndex.set_measurement_name(measurementName);
    tsIndex.set_ts_meta_type(1);
    tsIndex.set_data_type(common::TSDataType::INT32);
    tsIndex.init_statistic(common::TSDataType::INT32);

    int ret = tsIndex.serialize_to(out);
    EXPECT_EQ(ret, common::E_OK);

    TimeseriesIndex tsIndexDeserialized;
    ret = tsIndexDeserialized.deserialize_from(out, &arena);
    EXPECT_EQ(ret, common::E_OK);
    EXPECT_EQ(tsIndexDeserialized.get_data_type(), common::TSDataType::INT32);
}

class TSMIteratorTest : public ::testing::Test {
   protected:
    void SetUp() override {
        arena.init(1024, common::MOD_DEFAULT);
        chunk_group_meta_list_ =
            new common::SimpleList<ChunkGroupMeta*>(&arena);
        void* buf = arena.alloc(sizeof(ChunkGroupMeta));
        auto chunk_group_meta = new (buf) ChunkGroupMeta(&arena);
        chunk_group_meta->device_id_ =
            std::make_shared<StringArrayDeviceID>("device_1");

        buf = arena.alloc(sizeof(ChunkMeta));
        auto chunk_meta = new (buf) ChunkMeta();
        char measure_name[] = "measurement_1";
        common::String measurement_name(measure_name, sizeof(measure_name));
        ASSERT_EQ(StatisticFactory::alloc_statistic(common::INT32, stat_),
                  common::E_OK);
        chunk_meta->init(measurement_name, common::TSDataType::INT32, 100,
                         stat_, 1, common::PLAIN, common::UNCOMPRESSED, arena);

        chunk_group_meta->chunk_meta_list_.push_back(chunk_meta);
        chunk_group_meta_list_->push_back(chunk_group_meta);
    }

    void TearDown() override {
        for (auto iter = chunk_group_meta_list_->begin();
             iter != chunk_group_meta_list_->end(); iter++) {
            iter.get()->device_id_.reset();
        }
        delete chunk_group_meta_list_;
        StatisticFactory::free(stat_);
    }

    common::PageArena arena;
    Statistic* stat_;
    common::SimpleList<ChunkGroupMeta*>* chunk_group_meta_list_;
};

TEST_F(TSMIteratorTest, InitSuccess) {
    TSMIterator iter(*chunk_group_meta_list_);
    ASSERT_EQ(iter.init(), common::E_OK);
}

TEST_F(TSMIteratorTest, InitEmptyList) {
    common::PageArena arena;
    common::SimpleList<ChunkGroupMeta*> empty_list(&arena);
    TSMIterator iter(empty_list);
    ASSERT_EQ(iter.init(), common::E_OK);
}

TEST_F(TSMIteratorTest, HasNext) {
    TSMIterator iter(*chunk_group_meta_list_);
    iter.init();
    ASSERT_TRUE(iter.has_next());
}

TEST_F(TSMIteratorTest, GetNext) {
    TSMIterator iter(*chunk_group_meta_list_);
    iter.init();

    std::shared_ptr<IDeviceID> ret_device_name;
    common::String ret_measurement_name;
    TimeseriesIndex ret_ts_index;

    ASSERT_TRUE(iter.has_next());
    ASSERT_EQ(
        iter.get_next(ret_device_name, ret_measurement_name, ret_ts_index),
        common::E_OK);
    common::PageArena arena;
    char device_name[] = "device_1";
    auto expect_str = std::make_shared<StringArrayDeviceID>(device_name);

    ASSERT_TRUE(ret_device_name->operator==(*expect_str));

    ASSERT_EQ(
        iter.get_next(ret_device_name, ret_measurement_name, ret_ts_index),
        common::E_NO_MORE_DATA);
}

TEST_F(TSMIteratorTest, IndexOrdersChunksByFileOffset) {
    auto& chunks = chunk_group_meta_list_->front()->chunk_meta_list_;
    void* buf = arena.alloc(sizeof(ChunkMeta));
    ASSERT_NE(buf, nullptr);
    auto* earlier = new (buf) ChunkMeta(*chunks.front());
    earlier->offset_of_chunk_header_ = 50;
    ASSERT_EQ(chunks.push_back(earlier), common::E_OK);

    TSMIterator iter(*chunk_group_meta_list_);
    ASSERT_EQ(iter.init(), common::E_OK);
    std::shared_ptr<IDeviceID> device;
    common::String measurement;
    TimeseriesIndex index;
    ASSERT_EQ(iter.get_next(device, measurement, index), common::E_OK);

    common::ByteStream out(1024, common::MOD_DEFAULT);
    ASSERT_EQ(index.serialize_to(out), common::E_OK);
    TimeseriesIndex decoded;
    ASSERT_EQ(decoded.deserialize_from(out, &arena), common::E_OK);
    auto* indexed_chunks = decoded.get_chunk_meta_list();
    ASSERT_NE(indexed_chunks, nullptr);
    ASSERT_EQ(indexed_chunks->size(), 2);
    EXPECT_EQ(indexed_chunks->front()->offset_of_chunk_header_, 50);
    EXPECT_EQ(indexed_chunks->back()->offset_of_chunk_header_, 100);
}

TEST_F(TSMIteratorTest, GetNextPropagatesStatisticInitializationError) {
    auto* chunk =
        chunk_group_meta_list_->begin().get()->chunk_meta_list_.begin().get();
    chunk->data_type_ = common::UNKNOWN;
    stat_->update(10, int32_t{7});
    TSMIterator iter(*chunk_group_meta_list_);
    ASSERT_EQ(iter.init(), common::E_OK);
    ASSERT_TRUE(iter.has_next());

    TimeseriesIndex index;
    ASSERT_EQ(index.init_statistic(common::INT32), common::E_OK);
    Statistic* previous = index.get_statistic();
    previous->update(1, int32_t{1});
    std::shared_ptr<IDeviceID> device;
    common::String measurement;
    EXPECT_EQ(iter.get_next(device, measurement, index),
              common::E_TYPE_NOT_SUPPORTED);
    EXPECT_EQ(index.get_statistic(), previous);
    EXPECT_EQ(previous->get_count(), 1);
}

class MetaIndexEntryTest : public ::testing::Test {
   protected:
    common::PageArena pa_;
    common::ByteStream* out_;
    std::shared_ptr<MeasurementMetaIndexEntry> entry_;

    void SetUp() override {
        out_ = new common::ByteStream(1024, common::MOD_DEFAULT);
        entry_ = std::make_shared<MeasurementMetaIndexEntry>();
    }

    void TearDown() override { delete out_; }
};

TEST_F(MetaIndexEntryTest, InitSuccess) {
    std::string name = "test_name";
    int64_t offset = 123456;
    ASSERT_EQ(entry_->init(name, offset, pa_), common::E_OK);
    ASSERT_EQ(entry_->offset_, offset);
}

TEST_F(MetaIndexEntryTest, SerializeDeserialize) {
    std::string name = "test_name";
    int64_t offset = 123456;
    entry_->init(name, offset, pa_);

    ASSERT_EQ(entry_->serialize_to(*out_), common::E_OK);

    MeasurementMetaIndexEntry new_entry;
    ASSERT_EQ(new_entry.deserialize_from(*out_, &pa_), common::E_OK);
    ASSERT_EQ(new_entry.offset_, offset);
}

class MetaIndexNodeTest : public ::testing::Test {
   protected:
    common::PageArena pa_;
    common::ByteStream* out_;
    MetaIndexNode node_;

    MetaIndexNodeTest() : node_(&pa_) {}

    void SetUp() override {
        out_ = new common::ByteStream(1024, common::MOD_DEFAULT);
    }

    void TearDown() override { delete out_; }
};

TEST_F(MetaIndexNodeTest, GetMeasurementFirstChild) {
    ASSERT_EQ(node_.peek(), nullptr);

    auto entry = std::make_shared<MeasurementMetaIndexEntry>();
    entry->init("child_name", 0, pa_);
    node_.push_entry(entry);

    ASSERT_EQ(node_.peek(), entry);
}

TEST_F(MetaIndexNodeTest, GetDeviceFirstChild) {
    ASSERT_EQ(node_.peek(), nullptr);
    auto device_id = std::make_shared<StringArrayDeviceID>("device_1");
    auto entry = std::make_shared<DeviceMetaIndexEntry>(device_id, 0);
    node_.push_entry(entry);

    ASSERT_EQ(node_.peek(), entry);
}

TEST_F(MetaIndexNodeTest, MeasurementSerializeDeserialize) {
    auto entry = std::make_shared<MeasurementMetaIndexEntry>();
    entry->init("child_name", 123, pa_);
    node_.push_entry(entry);
    node_.end_offset_ = 456;
    node_.node_type_ = LEAF_MEASUREMENT;

    ASSERT_EQ(node_.serialize_to(*out_), common::E_OK);

    MetaIndexNode new_node(&pa_);
    ASSERT_EQ(new_node.deserialize_from(*out_), common::E_OK);
    ASSERT_EQ(new_node.end_offset_, 456);
    ASSERT_EQ(new_node.node_type_, LEAF_MEASUREMENT);

    ASSERT_EQ(new_node.peek()->get_name(), entry->get_name());
    ASSERT_EQ(new_node.peek()->get_offset(), entry->get_offset());
}

TEST_F(MetaIndexNodeTest, DeviceSerializeDeserialize) {
    auto device_id = std::make_shared<StringArrayDeviceID>("device_1");
    auto entry = std::make_shared<DeviceMetaIndexEntry>(device_id, 0);
    node_.push_entry(entry);
    node_.end_offset_ = 456;
    node_.node_type_ = LEAF_DEVICE;

    ASSERT_EQ(node_.serialize_to(*out_), common::E_OK);

    MetaIndexNode new_node(&pa_);
    ASSERT_EQ(new_node.device_deserialize_from(*out_), common::E_OK);
    ASSERT_EQ(new_node.end_offset_, 456);
    ASSERT_EQ(new_node.node_type_, LEAF_DEVICE);

    ASSERT_TRUE(
        new_node.peek()->get_device_id()->operator==(*entry->get_device_id()));
    ASSERT_EQ(new_node.peek()->get_offset(), entry->get_offset());
}

class MetaIndexNodeSearchTest : public ::testing::Test {
   protected:
    common::PageArena arena_;
    MetaIndexNode node_;
    std::shared_ptr<MeasurementMetaIndexEntry> entry1_ =
        std::make_shared<MeasurementMetaIndexEntry>();
    std::shared_ptr<MeasurementMetaIndexEntry> entry2_ =
        std::make_shared<MeasurementMetaIndexEntry>();
    std::shared_ptr<MeasurementMetaIndexEntry> entry3_ =
        std::make_shared<MeasurementMetaIndexEntry>();

    MetaIndexNodeSearchTest() : node_(&arena_) {
        entry1_->init("apple", 10, arena_);
        entry2_->init("banana", 20, arena_);
        entry3_->init("cherry", 30, arena_);
        node_.children_.push_back(entry1_);
        node_.children_.push_back(entry2_);
        node_.children_.push_back(entry3_);
        node_.end_offset_ = 40;
        node_.pa_ = &arena_;
    }
};

TEST_F(MetaIndexNodeSearchTest, ExactSearchFound) {
    const std::string ret_entry_name("");
    std::shared_ptr<IMetaIndexEntry> ret_entry =
        std::make_shared<MeasurementMetaIndexEntry>(ret_entry_name, 0, arena_);
    int64_t ret_offset = 0;
    int result = node_.binary_search_children(
        std::make_shared<StringComparable>("banana"), true, ret_entry,
        ret_offset);
    ASSERT_EQ(result, 0);
    ASSERT_EQ(ret_offset, 30);
}

TEST_F(MetaIndexNodeSearchTest, ExactSearchNotFound) {
    const std::string ret_entry_name("");
    std::shared_ptr<IMetaIndexEntry> ret_entry =
        std::make_shared<MeasurementMetaIndexEntry>(ret_entry_name, 0, arena_);
    int64_t ret_offset = 0;
    char search_name[] = "grape";
    int result = node_.binary_search_children(
        std::make_shared<StringComparable>(search_name), true, ret_entry,
        ret_offset);
    ASSERT_EQ(result, common::E_NOT_EXIST);
}

TEST_F(MetaIndexNodeSearchTest, NonExactSearchFound) {
    const std::string ret_entry_name("");
    std::shared_ptr<IMetaIndexEntry> ret_entry =
        std::make_shared<MeasurementMetaIndexEntry>(ret_entry_name, 0, arena_);
    int64_t ret_offset = 0;
    char search_name[] = "blueberry";
    int result = node_.binary_search_children(
        std::make_shared<StringComparable>(search_name), false, ret_entry,
        ret_offset);
    ASSERT_EQ(result, 0);
    ASSERT_EQ(ret_offset, 30);
}

TEST_F(MetaIndexNodeSearchTest, NonExactSearchNotFound) {
    const std::string ret_entry_name("");
    std::shared_ptr<IMetaIndexEntry> ret_entry =
        std::make_shared<MeasurementMetaIndexEntry>(ret_entry_name, 0, arena_);
    int64_t ret_offset = 0;
    char search_name[] = "aardvark";
    int result = node_.binary_search_children(
        std::make_shared<StringComparable>(search_name), false, ret_entry,
        ret_offset);
    ASSERT_EQ(result, common::E_NOT_EXIST);
}

TEST_F(MetaIndexNodeSearchTest, ResultCopyOutlivesSourceArena) {
    common::PageArena result_arena;
    std::shared_ptr<IMetaIndexEntry> result;
    int64_t end_offset = 0;
    ASSERT_EQ(node_.binary_search_children(
                  std::make_shared<StringComparable>("banana"), true, result,
                  end_offset, result_arena),
              common::E_OK);
    node_.children_.clear();
    entry1_.reset();
    entry2_.reset();
    entry3_.reset();
    arena_.reset();
    EXPECT_EQ(result->get_name().to_std_string(), "banana");
    EXPECT_EQ(result->get_offset(), 20);
    EXPECT_EQ(end_offset, 30);
}

class TsFileMetaTest : public ::testing::Test {
   protected:
    common::PageArena pa_;
    common::ByteStream* out_;
    TsFileMeta meta_;

    void SetUp() override {
        out_ = new common::ByteStream(1024, common::MOD_DEFAULT);
    }

    void TearDown() override { delete out_; }

    void write_metadata_prefix() {
        // Empty table index and schema maps, followed by metaOffset.
        ASSERT_EQ(common::E_OK,
                  common::SerializationUtil::write_var_uint(0, *out_));
        ASSERT_EQ(common::E_OK,
                  common::SerializationUtil::write_var_uint(0, *out_));
        ASSERT_EQ(common::E_OK,
                  common::SerializationUtil::write_i64(456, *out_));
    }
};

TEST_F(TsFileMetaTest, SerializeDeserialize) {
    std::shared_ptr<IDeviceID> device_id =
        std::make_shared<StringArrayDeviceID>("device");
    auto entry = std::make_shared<DeviceMetaIndexEntry>(device_id, 123);
    auto index_node = std::make_shared<MetaIndexNode>(&pa_);
    index_node->end_offset_ = 123456789;
    index_node->children_.emplace_back(entry);
    index_node->children_.emplace_back(entry);
    std::string table_name = "table_name";
    meta_.table_metadata_index_node_map_.insert(
        std::make_pair(table_name, index_node));

    std::vector<MeasurementSchema*> column_schemas;
    std::vector<common::ColumnCategory> column_categories;
    column_categories.emplace_back(common::ColumnCategory::FIELD);
    column_schemas.emplace_back(new MeasurementSchema());

    auto table_schema = std::make_shared<TableSchema>(
        table_name, column_schemas, column_categories);

    meta_.table_schemas_.insert(std::make_pair(table_name, table_schema));
    meta_.tsfile_properties_.insert(std::make_pair(
        "key",
        TsFilePropertyValue(std::vector<uint8_t>{'v', 'a', 'l', 'u', 'e'})));
    meta_.tsfile_properties_.insert(
        std::make_pair("null_key", TsFilePropertyValue()));

    meta_.meta_offset_ = 456;
    void* buf = pa_.alloc(sizeof(BloomFilter));
    meta_.bloom_filter_ = new (buf) BloomFilter();
    meta_.bloom_filter_->init(0.1, 100);

    int32_t serialized_size = 0;
    ASSERT_EQ(common::E_OK, meta_.serialize_to(*out_, serialized_size));
    ASSERT_EQ(serialized_size, out_->total_size());

    TsFileMeta new_meta(&pa_);
    ASSERT_EQ(common::E_OK, new_meta.deserialize_from(*out_));

    ASSERT_EQ(new_meta.meta_offset_, 456);
    ASSERT_EQ(new_meta.table_metadata_index_node_map_.size(), 1);
    ASSERT_EQ(
        new_meta.table_metadata_index_node_map_[table_name]->children_.size(),
        2);
    ASSERT_EQ(new_meta.table_schemas_.size(), 1);
    ASSERT_EQ(
        new_meta.table_schemas_[table_name]->get_column_categories().size(), 1);
    ASSERT_FALSE(new_meta.tsfile_properties_["key"].is_null);
    ASSERT_EQ(new_meta.tsfile_properties_["key"].value,
              (std::vector<uint8_t>{'v', 'a', 'l', 'u', 'e'}));
    ASSERT_TRUE(new_meta.tsfile_properties_["null_key"].is_null);
    ASSERT_TRUE(new_meta.tsfile_properties_["null_key"].value.empty());
}

TEST_F(TsFileMetaTest, AcceptsMetadataEndingAfterMetaOffset) {
    write_metadata_prefix();
    TsFileMeta meta(&pa_);
    ASSERT_EQ(common::E_OK, meta.deserialize_from(*out_));
    EXPECT_EQ(456, meta.meta_offset_);
    EXPECT_TRUE(meta.bloom_filter_ == nullptr ||
                meta.bloom_filter_->is_empty());
    EXPECT_TRUE(meta.tsfile_properties_.empty());
}

TEST_F(TsFileMetaTest, AcceptsBloomFilterWithoutProperties) {
    write_metadata_prefix();
    BloomFilter filter;
    ASSERT_EQ(common::E_OK, filter.init(0.1, 1));
    common::String device("root.plc.d1", pa_);
    common::String measurement("temp", pa_);
    ASSERT_EQ(common::E_OK, filter.add_path_entry(device, measurement));
    ASSERT_EQ(common::E_OK, filter.serialize_to(*out_));

    TsFileMeta meta(&pa_);
    ASSERT_EQ(common::E_OK, meta.deserialize_from(*out_));
    ASSERT_NE(nullptr, meta.bloom_filter_);
    EXPECT_FALSE(meta.bloom_filter_->is_empty());
    EXPECT_TRUE(meta.bloom_filter_->contains(device, measurement));
    EXPECT_TRUE(meta.tsfile_properties_.empty());
    EXPECT_EQ(0U, out_->remaining_size());
}

TEST_F(TsFileMetaTest, RejectsInvalidIndexNodeMapCount) {
    for (uint8_t fifth_byte : {0x80, 0x10}) {
        SCOPED_TRACE(static_cast<int>(fifth_byte));
        common::ByteStream in(1024, common::MOD_DEFAULT);
        const uint8_t invalid_count[] = {0x80, 0x80,       0x80,
                                         0x80, fifth_byte, 0x00};
        ASSERT_EQ(common::E_OK,
                  in.write_buf(reinterpret_cast<const char*>(invalid_count),
                               sizeof(invalid_count)));
        ASSERT_EQ(common::E_OK, common::SerializationUtil::write_i64(0, in));

        TsFileMeta meta(&pa_);
        meta.meta_offset_ = -1;
        EXPECT_EQ(common::E_TSFILE_CORRUPTED, meta.deserialize_from(in));
        EXPECT_EQ(-1, meta.meta_offset_);
        EXPECT_EQ(9U, in.remaining_size());
    }
}

TEST_F(TsFileMetaTest, RejectsInvalidTableSchemaCount) {
    for (uint8_t fifth_byte : {0x80, 0x10}) {
        SCOPED_TRACE(static_cast<int>(fifth_byte));
        common::ByteStream in(1024, common::MOD_DEFAULT);
        ASSERT_EQ(common::E_OK,
                  common::SerializationUtil::write_var_uint(0, in));
        const uint8_t invalid_count[] = {0x80, 0x80,       0x80,
                                         0x80, fifth_byte, 0x00};
        ASSERT_EQ(common::E_OK,
                  in.write_buf(reinterpret_cast<const char*>(invalid_count),
                               sizeof(invalid_count)));
        ASSERT_EQ(common::E_OK, common::SerializationUtil::write_i64(0, in));

        TsFileMeta meta(&pa_);
        meta.meta_offset_ = -1;
        EXPECT_EQ(common::E_TSFILE_CORRUPTED, meta.deserialize_from(in));
        EXPECT_EQ(-1, meta.meta_offset_);
        EXPECT_EQ(9U, in.remaining_size());
    }
}

TEST_F(TsFileMetaTest, RejectsTruncatedIndexNodeMapCount) {
    ASSERT_EQ(common::E_OK, common::SerializationUtil::write_ui8(0x80, *out_));
    TsFileMeta meta(&pa_);
    EXPECT_EQ(common::E_PARTIAL_READ, meta.deserialize_from(*out_));
}

TEST_F(TsFileMetaTest, RejectsTruncatedTableSchemaCount) {
    ASSERT_EQ(common::E_OK,
              common::SerializationUtil::write_var_uint(0, *out_));
    ASSERT_EQ(common::E_OK, common::SerializationUtil::write_ui8(0x80, *out_));
    TsFileMeta meta(&pa_);
    EXPECT_EQ(common::E_PARTIAL_READ, meta.deserialize_from(*out_));
}

TEST_F(TsFileMetaTest, RejectsTruncatedMetaOffset) {
    ASSERT_EQ(common::E_OK,
              common::SerializationUtil::write_var_uint(0, *out_));
    ASSERT_EQ(common::E_OK,
              common::SerializationUtil::write_var_uint(0, *out_));
    ASSERT_EQ(common::E_OK, common::SerializationUtil::write_i32(0, *out_));
    TsFileMeta meta(&pa_);
    EXPECT_EQ(common::E_PARTIAL_READ, meta.deserialize_from(*out_));
}

TEST_F(TsFileMetaTest, RejectsTruncatedBloomFilterLength) {
    write_metadata_prefix();
    ASSERT_EQ(common::E_OK, common::SerializationUtil::write_ui8(0x80, *out_));
    TsFileMeta meta(&pa_);
    EXPECT_EQ(common::E_PARTIAL_READ, meta.deserialize_from(*out_));
}

TEST_F(TsFileMetaTest, RejectsTruncatedPropertyCount) {
    write_metadata_prefix();
    ASSERT_EQ(common::E_OK,
              common::SerializationUtil::write_var_uint(0, *out_));
    ASSERT_EQ(common::E_OK, common::SerializationUtil::write_ui8(0x80, *out_));
    TsFileMeta meta(&pa_);
    EXPECT_EQ(common::E_PARTIAL_READ, meta.deserialize_from(*out_));
}

TEST_F(TsFileMetaTest, DeserializesLegacyEmptyBloomFilterEncoding) {
    write_metadata_prefix();
    ASSERT_EQ(common::E_OK,
              common::SerializationUtil::write_var_uint(0, *out_));
    ASSERT_EQ(common::E_OK,
              common::SerializationUtil::write_var_uint(0, *out_));
    ASSERT_EQ(common::E_OK,
              common::SerializationUtil::write_var_uint(0, *out_));
    ASSERT_EQ(common::E_OK, common::SerializationUtil::write_var_int(1, *out_));
    ASSERT_EQ(common::E_OK,
              common::SerializationUtil::write_var_str("legacy", *out_));
    ASSERT_EQ(common::E_OK, common::SerializationUtil::write_var_int(3, *out_));
    ASSERT_EQ(common::E_OK, out_->write_buf("old", 3));

    TsFileMeta meta(&pa_);
    ASSERT_EQ(common::E_OK, meta.deserialize_from(*out_));
    ASSERT_EQ(1U, meta.tsfile_properties_.size());
    ASSERT_FALSE(meta.tsfile_properties_["legacy"].is_null);
    EXPECT_EQ((std::vector<uint8_t>{'o', 'l', 'd'}),
              meta.tsfile_properties_["legacy"].value);
    EXPECT_EQ(0U, out_->remaining_size());
}

TEST_F(TsFileMetaTest, RejectsPropertyKeyLengthBeyondRemainingInput) {
    write_metadata_prefix();
    ASSERT_EQ(common::E_OK, common::SerializationUtil::write_ui8(0, *out_));
    ASSERT_EQ(common::E_OK, common::SerializationUtil::write_var_int(1, *out_));
    ASSERT_EQ(common::E_OK,
              common::SerializationUtil::write_var_int(1024, *out_));

    TsFileMeta meta(&pa_);
    EXPECT_EQ(common::E_TSFILE_CORRUPTED, meta.deserialize_from(*out_));
}

TEST_F(TsFileMetaTest, RejectsPropertyValueLengthBeyondRemainingInput) {
    write_metadata_prefix();
    ASSERT_EQ(common::E_OK, common::SerializationUtil::write_ui8(0, *out_));
    ASSERT_EQ(common::E_OK, common::SerializationUtil::write_var_int(1, *out_));
    ASSERT_EQ(common::E_OK, common::SerializationUtil::write_var_int(1, *out_));
    ASSERT_EQ(common::E_OK, out_->write_buf("k", 1));
    ASSERT_EQ(common::E_OK,
              common::SerializationUtil::write_var_int(1024, *out_));

    TsFileMeta meta(&pa_);
    EXPECT_EQ(common::E_TSFILE_CORRUPTED, meta.deserialize_from(*out_));
}

// Regression: the default-compression configuration must name a compressor
// that the build actually provides. init_config_value() previously gated SNAPPY
// on ENABLE_LZ4, which broke --disable-snappy --enable-lz4 builds.
TEST(DefaultCompressorTest, DefaultIsAllocatable) {
    common::init_config_value();
    Compressor* c = nullptr;
    ASSERT_EQ(common::E_OK,
              CompressorFactory::alloc_compressor(
                  common::g_config_value_.default_compression_type_, c));
    ASSERT_NE(c, nullptr);
    // Priority mirrors init_config_value(): LZ4 first (matches the Java
    // reference default and the previous C++ default), then SNAPPY, then
    // UNCOMPRESSED.
#ifdef ENABLE_LZ4
    EXPECT_EQ(common::g_config_value_.default_compression_type_,
              common::CompressionType::LZ4);
#elif defined(ENABLE_SNAPPY)
    EXPECT_EQ(common::g_config_value_.default_compression_type_,
              common::CompressionType::SNAPPY);
#else
    EXPECT_EQ(common::g_config_value_.default_compression_type_,
              common::CompressionType::UNCOMPRESSED);
#endif
    CompressorFactory::free(c);
}

TEST(CodecEnumAlignmentTest, JavaCodecIdsMapToNames) {
    EXPECT_STREQ(common::get_encoding_name(common::CHIMP), "CHIMP");
    EXPECT_STREQ(common::get_encoding_name(common::SPRINTZ), "SPRINTZ");
    EXPECT_STREQ(common::get_encoding_name(common::RLBE), "RLBE");
    EXPECT_STREQ(common::get_encoding_name(common::CAMEL), "CAMEL");
    EXPECT_STREQ(common::get_compression_name(common::ZSTD), "ZSTD");
    EXPECT_STREQ(common::get_compression_name(common::LZMA2), "LZMA2");
}

TEST(CodecEnumAlignmentTest, JavaEncodingsAreConfigurableWhenImplemented) {
    EXPECT_EQ(common::set_datatype_encoding(common::INT32, common::CHIMP),
              common::E_OK);
    EXPECT_EQ(common::g_config_value_.int32_encoding_type_, common::CHIMP);
    EXPECT_EQ(common::set_datatype_encoding(common::INT64, common::RLBE),
              common::E_OK);
    EXPECT_EQ(common::g_config_value_.int64_encoding_type_, common::RLBE);
    EXPECT_EQ(common::set_datatype_encoding(common::FLOAT, common::CHIMP),
              common::E_OK);
    EXPECT_EQ(common::g_config_value_.float_encoding_type_, common::CHIMP);
    EXPECT_EQ(common::set_datatype_encoding(common::DOUBLE, common::CAMEL),
              common::E_OK);
    EXPECT_EQ(common::g_config_value_.double_encoding_type_, common::CAMEL);
    EXPECT_EQ(common::set_datatype_encoding(common::FLOAT, common::CAMEL),
              common::E_NOT_SUPPORT);
}

TEST(CodecEnumAlignmentTest, JavaCompressionCodecsAreConfigurable) {
    EXPECT_EQ(common::set_global_compression(common::ZSTD), common::E_OK);
    EXPECT_EQ(common::g_config_value_.default_compression_type_, common::ZSTD);
    EXPECT_EQ(common::set_global_compression(common::LZMA2), common::E_OK);
    EXPECT_EQ(common::g_config_value_.default_compression_type_, common::LZMA2);
}
}  // namespace storage
