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
#include "common/statistic.h"

#include <gtest/gtest.h>

#include <new>

namespace storage {
TEST(BooleanStatisticTest, BasicFunctionality) {
    BooleanStatistic stat;
    EXPECT_EQ(stat.count_, 0);
    EXPECT_EQ(stat.start_time_, 0);
    EXPECT_EQ(stat.end_time_, 0);
    EXPECT_EQ(stat.sum_value_, 0);
    EXPECT_EQ(stat.first_value_, false);
    EXPECT_EQ(stat.last_value_, false);

    stat.update(1000, true);
    stat.update(2000, false);

    EXPECT_EQ(stat.count_, 2);
    EXPECT_EQ(stat.start_time_, 1000);
    EXPECT_EQ(stat.end_time_, 2000);
    EXPECT_EQ(stat.sum_value_, 1);
    EXPECT_EQ(stat.first_value_, true);
    EXPECT_EQ(stat.last_value_, false);

    common::ByteStream out(1024, common::MOD_STATISTIC_OBJ);
    stat.serialize_typed_stat(out);

    BooleanStatistic stat_deserialized;
    stat_deserialized.deserialize_typed_stat(out);

    EXPECT_EQ(stat_deserialized.sum_value_, stat.sum_value_);
    EXPECT_EQ(stat_deserialized.first_value_, stat.first_value_);
    EXPECT_EQ(stat_deserialized.last_value_, stat.last_value_);
}

TEST(Int32StatisticTest, BasicFunctionality) {
    Int32Statistic stat;

    EXPECT_EQ(stat.count_, 0);
    EXPECT_EQ(stat.start_time_, 0);
    EXPECT_EQ(stat.end_time_, 0);
    EXPECT_EQ(stat.sum_value_, 0);
    EXPECT_EQ(stat.min_value_, 0);
    EXPECT_EQ(stat.max_value_, 0);
    EXPECT_EQ(stat.first_value_, 0);
    EXPECT_EQ(stat.last_value_, 0);

    stat.update(1000, 10);
    stat.update(2000, 20);

    EXPECT_EQ(stat.count_, 2);
    EXPECT_EQ(stat.start_time_, 1000);
    EXPECT_EQ(stat.end_time_, 2000);
    EXPECT_EQ(stat.sum_value_, 30);
    EXPECT_EQ(stat.min_value_, 10);
    EXPECT_EQ(stat.max_value_, 20);
    EXPECT_EQ(stat.first_value_, 10);
    EXPECT_EQ(stat.last_value_, 20);

    common::ByteStream out(1024, common::MOD_STATISTIC_OBJ);
    stat.serialize_typed_stat(out);

    Int32Statistic stat_deserialized;
    stat_deserialized.deserialize_typed_stat(out);

    EXPECT_EQ(stat_deserialized.sum_value_, stat.sum_value_);
    EXPECT_EQ(stat_deserialized.min_value_, stat.min_value_);
    EXPECT_EQ(stat_deserialized.max_value_, stat.max_value_);
    EXPECT_EQ(stat_deserialized.first_value_, stat.first_value_);
    EXPECT_EQ(stat_deserialized.last_value_, stat.last_value_);
}

TEST(Int64StatisticTest, BasicFunctionality) {
    Int64Statistic stat;

    EXPECT_EQ(stat.count_, 0);
    EXPECT_EQ(stat.start_time_, 0);
    EXPECT_EQ(stat.end_time_, 0);
    EXPECT_EQ(stat.sum_value_, 0);
    EXPECT_EQ(stat.min_value_, 0);
    EXPECT_EQ(stat.max_value_, 0);
    EXPECT_EQ(stat.first_value_, 0);
    EXPECT_EQ(stat.last_value_, 0);

    stat.update(1000, 100);
    stat.update(2000, 200);

    EXPECT_EQ(stat.count_, 2);
    EXPECT_EQ(stat.start_time_, 1000);
    EXPECT_EQ(stat.end_time_, 2000);
    EXPECT_EQ(stat.sum_value_, 300);
    EXPECT_EQ(stat.min_value_, 100);
    EXPECT_EQ(stat.max_value_, 200);
    EXPECT_EQ(stat.first_value_, 100);
    EXPECT_EQ(stat.last_value_, 200);

    common::ByteStream out(1024, common::MOD_STATISTIC_OBJ);
    stat.serialize_typed_stat(out);

    Int64Statistic stat_deserialized;
    stat_deserialized.deserialize_typed_stat(out);

    EXPECT_EQ(stat_deserialized.sum_value_, stat.sum_value_);
    EXPECT_EQ(stat_deserialized.min_value_, stat.min_value_);
    EXPECT_EQ(stat_deserialized.max_value_, stat.max_value_);
    EXPECT_EQ(stat_deserialized.first_value_, stat.first_value_);
    EXPECT_EQ(stat_deserialized.last_value_, stat.last_value_);
}

TEST(Int64StatisticTest, BatchPreservesWideSignedExtremaAcrossLanes) {
    const int64_t wide = int64_t{1} << 60;
    const int64_t timestamps[] = {0, 1, 2, 3, 4, 5, 6, 7, 8};
    const int64_t values[] = {0,         -wide - 7,  wide + 1,
                              wide + 9,  -wide - 11, -wide - 17,
                              wide + 13, 23,         -31};
    Int64Statistic stat;
    // Start with an empty statistic; the first value seeds both lanes.
    stat.update_batch(timestamps, values, 5);
    EXPECT_EQ(stat.count_, 5);
    EXPECT_EQ(stat.min_value_, -wide - 11);
    EXPECT_EQ(stat.max_value_, wide + 9);
    EXPECT_EQ(stat.first_value_, 0);
    EXPECT_EQ(stat.last_value_, -wide - 11);
    EXPECT_EQ(stat.start_time_, 0);
    EXPECT_EQ(stat.end_time_, 4);

    // The next batch supplies new extrema in opposite SIMD lanes.
    stat.update_batch(timestamps + 5, values + 5, 4);
    EXPECT_EQ(stat.count_, 9);
    EXPECT_EQ(stat.min_value_, -wide - 17);
    EXPECT_EQ(stat.max_value_, wide + 13);
    EXPECT_EQ(stat.first_value_, 0);
    EXPECT_EQ(stat.last_value_, -31);
    EXPECT_EQ(stat.start_time_, 0);
    EXPECT_EQ(stat.end_time_, 8);
}

TEST(FloatStatisticTest, BasicFunctionality) {
    FloatStatistic stat;

    EXPECT_EQ(stat.count_, 0);
    EXPECT_EQ(stat.start_time_, 0);
    EXPECT_EQ(stat.end_time_, 0);
    EXPECT_EQ(stat.sum_value_, 0);
    EXPECT_EQ(stat.min_value_, 0);
    EXPECT_EQ(stat.max_value_, 0);
    EXPECT_EQ(stat.first_value_, 0);
    EXPECT_EQ(stat.last_value_, 0);

    stat.update(1000, 10.5);
    stat.update(2000, 20.7);

    EXPECT_EQ(stat.count_, 2);
    EXPECT_EQ(stat.start_time_, 1000);
    EXPECT_EQ(stat.end_time_, 2000);
    EXPECT_FLOAT_EQ(stat.sum_value_, 31.2);
    EXPECT_FLOAT_EQ(stat.min_value_, 10.5);
    EXPECT_FLOAT_EQ(stat.max_value_, 20.7);
    EXPECT_FLOAT_EQ(stat.first_value_, 10.5);
    EXPECT_FLOAT_EQ(stat.last_value_, 20.7);

    common::ByteStream out(1024, common::MOD_STATISTIC_OBJ);
    stat.serialize_typed_stat(out);

    FloatStatistic stat_deserialized;
    stat_deserialized.deserialize_typed_stat(out);

    EXPECT_FLOAT_EQ(stat_deserialized.sum_value_, stat.sum_value_);
    EXPECT_FLOAT_EQ(stat_deserialized.min_value_, stat.min_value_);
    EXPECT_FLOAT_EQ(stat_deserialized.max_value_, stat.max_value_);
    EXPECT_FLOAT_EQ(stat_deserialized.first_value_, stat.first_value_);
    EXPECT_FLOAT_EQ(stat_deserialized.last_value_, stat.last_value_);
}

TEST(DoubleStatisticTest, BasicFunctionality) {
    DoubleStatistic stat;
    EXPECT_EQ(stat.count_, 0);
    EXPECT_EQ(stat.start_time_, 0);
    EXPECT_EQ(stat.end_time_, 0);
    EXPECT_EQ(stat.sum_value_, 0);
    EXPECT_EQ(stat.min_value_, 0);
    EXPECT_EQ(stat.max_value_, 0);
    EXPECT_EQ(stat.first_value_, 0);
    EXPECT_EQ(stat.last_value_, 0);

    stat.update(1000, 100.5);
    stat.update(2000, 200.7);

    EXPECT_EQ(stat.count_, 2);
    EXPECT_EQ(stat.start_time_, 1000);
    EXPECT_EQ(stat.end_time_, 2000);
    EXPECT_DOUBLE_EQ(stat.sum_value_, 301.2);
    EXPECT_DOUBLE_EQ(stat.min_value_, 100.5);
    EXPECT_DOUBLE_EQ(stat.max_value_, 200.7);
    EXPECT_DOUBLE_EQ(stat.first_value_, 100.5);
    EXPECT_DOUBLE_EQ(stat.last_value_, 200.7);

    common::ByteStream out(1024, common::MOD_STATISTIC_OBJ);
    stat.serialize_typed_stat(out);

    DoubleStatistic stat_deserialized;
    stat_deserialized.deserialize_typed_stat(out);

    EXPECT_DOUBLE_EQ(stat_deserialized.sum_value_, stat.sum_value_);
    EXPECT_DOUBLE_EQ(stat_deserialized.min_value_, stat.min_value_);
    EXPECT_DOUBLE_EQ(stat_deserialized.max_value_, stat.max_value_);
    EXPECT_DOUBLE_EQ(stat_deserialized.first_value_, stat.first_value_);
    EXPECT_DOUBLE_EQ(stat_deserialized.last_value_, stat.last_value_);
}

// Individual timestamp updates retain the initial and most recent values as
// first and last.
TEST(TimeStatisticTest, BasicFunctionality) {
    TimeStatistic stat;
    EXPECT_EQ(stat.count_, 0);
    EXPECT_EQ(stat.start_time_, 0);
    EXPECT_EQ(stat.end_time_, 0);

    stat.update(1000);
    stat.update(2000);

    EXPECT_EQ(stat.count_, 2);
    EXPECT_EQ(stat.start_time_, 1000);
    EXPECT_EQ(stat.end_time_, 2000);

    common::ByteStream out(1024, common::MOD_STATISTIC_OBJ);
    stat.serialize_typed_stat(out);

    TimeStatistic stat_deserialized;
    EXPECT_EQ(stat_deserialized.deserialize_typed_stat(out), common::E_OK);
    EXPECT_EQ(stat.count_, 2);
    EXPECT_EQ(stat.start_time_, 1000);
    EXPECT_EQ(stat.end_time_, 2000);
    EXPECT_EQ(stat.first_value_, 1000);
    EXPECT_EQ(stat.last_value_, 2000);
}

class StatisticConstructionTest : public ::testing::Test {
   protected:
    // Fail after the factory has acquired storage, as a statistic allocating
    // its own variable-length buffer can do.
    struct ThrowingStatistic : Int32Statistic {
        ThrowingStatistic() { throw std::bad_alloc(); }
    };

    static int create(common::PageArena* arena, Statistic*& stat) {
        return StatisticFactory::create<ThrowingStatistic>(arena, stat);
    }
};

TEST_F(StatisticConstructionTest, HeapConstructorFailureReleasesStorage) {
    Int32Statistic sentinel;
    Statistic* stat = &sentinel;
    auto& memory = common::ModStat::get_instance();
    const auto before = memory.get_stat(common::MOD_STATISTIC_OBJ);
    EXPECT_EQ(create(nullptr, stat), common::E_OOM);
    EXPECT_EQ(stat, nullptr);
    EXPECT_EQ(memory.get_stat(common::MOD_STATISTIC_OBJ), before);
}

TEST_F(StatisticConstructionTest, ArenaConstructorFailureAllowsRetry) {
    common::PageArena arena;
    arena.init(1024, common::MOD_STATISTIC_OBJ);
    Statistic* stat = nullptr;
    EXPECT_EQ(create(&arena, stat), common::E_OOM);
    EXPECT_EQ(stat, nullptr);
    EXPECT_GE(arena.get_total_used_bytes(),
              static_cast<int64_t>(sizeof(ThrowingStatistic)));
    ASSERT_EQ(
        StatisticFactory::alloc_chunk_statistic(common::INT32, arena, stat),
        common::E_OK);
    ASSERT_NE(stat, nullptr);
    EXPECT_EQ(stat->get_type(), common::INT32);
    stat->destroy();
}

TEST(StatisticFactoryTest, NullArenaClearsOutput) {
    Int32Statistic sentinel;
    Statistic* stat = &sentinel;
    EXPECT_EQ(
        StatisticFactory::alloc_statistic_with_pa(common::INT32, nullptr, stat),
        common::E_INVALID_ARG);
    EXPECT_EQ(stat, nullptr);
    StatisticFactory::free(nullptr);
}

TEST(StatisticFactoryTest, UnsupportedDataTypeReturnsTypeError) {
    common::PageArena pa;
    pa.init(1024, common::MOD_STATISTIC_OBJ);
    const common::TSDataType unsupported[] = {
        common::UNKNOWN,
        common::NULL_TYPE,
        common::INVALID_DATATYPE,
        static_cast<common::TSDataType>(99),
    };
    Int32Statistic sentinel;
    for (common::TSDataType dt : unsupported) {
        Statistic* stat = &sentinel;
        EXPECT_EQ(StatisticFactory::alloc_statistic(dt, stat),
                  common::E_TYPE_NOT_SUPPORTED);
        EXPECT_EQ(stat, nullptr);
        stat = &sentinel;
        EXPECT_EQ(StatisticFactory::alloc_chunk_statistic(dt, pa, stat),
                  common::E_TYPE_NOT_SUPPORTED);
        EXPECT_EQ(stat, nullptr);
        stat = &sentinel;
        EXPECT_EQ(StatisticFactory::alloc_statistic_with_pa(dt, &pa, stat),
                  common::E_TYPE_NOT_SUPPORTED);
        EXPECT_EQ(stat, nullptr);
    }
}

TEST(StatisticFactoryTest, SupportedDataTypesReturnAllocatedStatistics) {
    common::PageArena pa;
    pa.init(4096, common::MOD_STATISTIC_OBJ);
    const common::TSDataType supported[] = {
        common::BOOLEAN, common::DATE,      common::INT32,  common::INT64,
        common::FLOAT,   common::DOUBLE,    common::STRING, common::TEXT,
        common::BLOB,    common::TIMESTAMP, common::VECTOR,
    };
    for (common::TSDataType dt : supported) {
        SCOPED_TRACE(dt);
        Statistic* heap_stat = nullptr;
        ASSERT_EQ(StatisticFactory::alloc_statistic(dt, heap_stat),
                  common::E_OK);
        ASSERT_NE(heap_stat, nullptr);
        EXPECT_EQ(heap_stat->get_type(), dt);
        StatisticFactory::free(heap_stat);
        Statistic* chunk_stat = nullptr;
        ASSERT_EQ(StatisticFactory::alloc_chunk_statistic(dt, pa, chunk_stat),
                  common::E_OK);
        ASSERT_NE(chunk_stat, nullptr);
        EXPECT_EQ(chunk_stat->get_type(), dt);
        chunk_stat->destroy();
        Statistic* arena_stat = nullptr;
        ASSERT_EQ(
            StatisticFactory::alloc_statistic_with_pa(dt, &pa, arena_stat),
            common::E_OK);
        ASSERT_NE(arena_stat, nullptr);
        EXPECT_EQ(arena_stat->get_type(), dt);
        // The owning arena releases these statistics as a group.
    }
}

// A first [100, 200] batch initializes the chronological bounds and
// preserves its first and last timestamps as the write-order endpoints.
TEST(TimeStatisticTest, BatchUpdateInitializesTimeBounds) {
    TimeStatistic stat;
    const int64_t timestamps[] = {100, 200};

    stat.update_time_batch(timestamps, 2);

    EXPECT_EQ(stat.count_, 2);
    EXPECT_EQ(stat.start_time_, 100);
    EXPECT_EQ(stat.end_time_, 200);
    EXPECT_EQ(stat.first_value_, 100);
    EXPECT_EQ(stat.last_value_, 200);
}

// Unsorted timestamps use one marker followed by count and explicit endpoints.
// Legacy data uses the time bounds as endpoints.
TEST(TimeStatisticTest, SerializationPreservesFirstLastAndReadsLegacyLayout) {
    TimeStatistic stat;
    EXPECT_TRUE(stat.has_explicit_first_last());
    stat.update(20);
    stat.update(10);
    stat.update(30);

    common::ByteStream encoded(128, common::MOD_STATISTIC_OBJ);
    ASSERT_EQ(stat.serialize_to(encoded), common::E_OK);
    uint32_t prefix = 0;
    ASSERT_EQ(common::SerializationUtil::read_var_uint(prefix, encoded),
              common::E_OK);
    EXPECT_EQ(prefix, UINT32_MAX);
    ASSERT_EQ(common::SerializationUtil::read_var_uint(prefix, encoded),
              common::E_OK);
    EXPECT_EQ(prefix, 3);
    common::ByteStream restored_encoded(128, common::MOD_STATISTIC_OBJ);
    ASSERT_EQ(stat.serialize_to(restored_encoded), common::E_OK);
    TimeStatistic restored;
    ASSERT_EQ(restored.deserialize_from(restored_encoded), common::E_OK);
    EXPECT_EQ(restored.count_, 3);
    EXPECT_EQ(restored.start_time_, 10);
    EXPECT_EQ(restored.end_time_, 30);
    EXPECT_EQ(restored.first_value_, 20);
    EXPECT_EQ(restored.last_value_, 30);

    common::ByteStream legacy(128, common::MOD_STATISTIC_OBJ);
    ASSERT_EQ(common::SerializationUtil::write_var_uint(2, legacy),
              common::E_OK);
    ASSERT_EQ(common::SerializationUtil::write_i64(10, legacy), common::E_OK);
    ASSERT_EQ(common::SerializationUtil::write_i64(20, legacy), common::E_OK);
    TimeStatistic legacy_restored;
    ASSERT_EQ(legacy_restored.deserialize_from(legacy), common::E_OK);
    EXPECT_FALSE(legacy_restored.has_explicit_first_last());
    EXPECT_EQ(legacy_restored.count_, 2);
    EXPECT_EQ(legacy_restored.first_value_, 10);
    EXPECT_EQ(legacy_restored.last_value_, 20);
}

// Merging time ranges out of order keeps chronological bounds and the
// write-order endpoints.
TEST(TimeStatisticTest, MergePreservesWriteOrderFirstAndLast) {
    TimeStatistic accumulated;
    accumulated.update(20);
    accumulated.update(10);

    TimeStatistic appended;
    appended.update(1);
    appended.update(3);

    ASSERT_EQ(accumulated.merge_with(&appended), common::E_OK);
    EXPECT_EQ(accumulated.start_time_, 1);
    EXPECT_EQ(accumulated.end_time_, 20);
    EXPECT_EQ(accumulated.first_value_, 20);
    EXPECT_EQ(accumulated.last_value_, 3);
}

}  // namespace storage
