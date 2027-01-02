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
#include <gtest/gtest.h>

#include <algorithm>
#include <cfloat>
#include <climits>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <limits>
#include <random>
#include <type_traits>
#include <vector>

#include "common/allocator/byte_stream.h"
#include "encoding/double_sprintz_decoder.h"
#include "encoding/double_sprintz_encoder.h"
#include "encoding/float_sprintz_decoder.h"
#include "encoding/float_sprintz_encoder.h"
#include "encoding/int32_sprintz_decoder.h"
#include "encoding/int32_sprintz_encoder.h"
#include "encoding/int64_sprintz_decoder.h"
#include "encoding/int64_sprintz_encoder.h"

using namespace storage;
using namespace common;

namespace {

constexpr int float_max_point_value = 10000;
constexpr int64_t double_max_point_value = 1000000000000000LL;

std::vector<int32_t> int_list;
std::vector<int64_t> long_list;
std::vector<float> float_list;
std::vector<double> double_list;
std::vector<int> iterations = {1, 3, 8, 16, 1000, 10000};

void PrepareHybridData() {
    int hybrid_count = 11;
    int hybrid_num = 50;
    int hybrid_start = 2000;
    for (int i = 0; i < hybrid_num; i++) {
        for (int j = 0; j < hybrid_count; j++) {
            float_list.push_back(static_cast<float>(hybrid_start) /
                                 float_max_point_value);
            double_list.push_back(static_cast<double>(hybrid_start) /
                                  double_max_point_value);
            int_list.push_back(hybrid_start);
            long_list.push_back(hybrid_start);
        }
        for (int j = 0; j < hybrid_count; j++) {
            float_list.push_back(static_cast<float>(hybrid_start) /
                                 float_max_point_value);
            double_list.push_back(static_cast<double>(hybrid_start) /
                                  double_max_point_value);
            int_list.push_back(hybrid_start);
            long_list.push_back(hybrid_start);
            hybrid_start += 3;
        }
        hybrid_count += 2;
    }
}

class SprintzCodecTest : public ::testing::Test {
   protected:
    void SetUp() override {
        if (int_list.empty()) PrepareHybridData();
    }
};

TEST_F(SprintzCodecTest, Int32SingleValue) {
    Int32SprintzEncoder encoder;
    ByteStream stream(128, MOD_ENCODER_OBJ);
    ASSERT_EQ(encoder.encode(777, stream), E_OK);
    ASSERT_EQ(encoder.flush(stream), E_OK);

    Int32SprintzDecoder decoder;
    int32_t val;
    ASSERT_TRUE(decoder.has_remaining(stream));
    ASSERT_EQ(decoder.read_int32(val, stream), E_OK);
    ASSERT_EQ(val, 777);
    ASSERT_FALSE(decoder.has_remaining(stream));
}

TEST_F(SprintzCodecTest, Int64SingleValue) {
    Int64SprintzEncoder encoder;
    ByteStream stream(128, MOD_ENCODER_OBJ);
    int64_t value = static_cast<int64_t>(INT32_MAX) + 10;
    ASSERT_EQ(encoder.encode(value, stream), E_OK);
    ASSERT_EQ(encoder.flush(stream), E_OK);

    Int64SprintzDecoder decoder;
    int64_t actual;
    ASSERT_TRUE(decoder.has_remaining(stream));
    ASSERT_EQ(decoder.read_int64(actual, stream), E_OK);
    ASSERT_EQ(actual, value);
    ASSERT_FALSE(decoder.has_remaining(stream));
}

TEST_F(SprintzCodecTest, Int32EdgeValues) {
    std::vector<int32_t> values = {INT32_MIN, -1, 0, 1, INT32_MAX};

    Int32SprintzEncoder encoder;
    ByteStream stream(128, MOD_ENCODER_OBJ);
    for (auto v : values) {
        encoder.encode(v, stream);
    }
    encoder.flush(stream);

    Int32SprintzDecoder decoder;
    for (auto expected : values) {
        int32_t actual;
        ASSERT_TRUE(decoder.has_remaining(stream));
        ASSERT_EQ(decoder.read_int32(actual, stream), E_OK);
        ASSERT_EQ(actual, expected);
    }
    ASSERT_FALSE(decoder.has_remaining(stream));
}

TEST_F(SprintzCodecTest, Int64EdgeValues) {
    std::vector<int64_t> values = {INT64_MIN, -1, 0, 1, INT64_MAX};

    Int64SprintzEncoder encoder;
    ByteStream stream(128, MOD_ENCODER_OBJ);
    for (auto v : values) {
        encoder.encode(v, stream);
    }
    encoder.flush(stream);

    Int64SprintzDecoder decoder;
    for (auto expected : values) {
        int64_t actual;
        ASSERT_TRUE(decoder.has_remaining(stream));
        ASSERT_EQ(decoder.read_int64(actual, stream), E_OK);
        ASSERT_EQ(actual, expected);
    }
    ASSERT_FALSE(decoder.has_remaining(stream));
}

TEST_F(SprintzCodecTest, FullIntegerBlockKeepsItsNinthValueAtEndOfPage) {
    Int32SprintzEncoder enc32;
    Int64SprintzEncoder enc64;
    ByteStream a(128, MOD_ENCODER_OBJ), b(128, MOD_ENCODER_OBJ);
    for (int i = 0; i < 9; ++i) {
        ASSERT_EQ(E_OK, enc32.encode(static_cast<int32_t>(i), a));
        ASSERT_EQ(E_OK, enc64.encode(static_cast<int64_t>(i), b));
    }
    ASSERT_EQ(E_OK, enc32.flush(a));
    ASSERT_EQ(E_OK, enc64.flush(b));
    Int32SprintzDecoder dec32;
    Int64SprintzDecoder dec64;
    int n = 0;
    ASSERT_EQ(E_OK, dec32.skip_int32(8, n, a));
    ASSERT_EQ(8, n);
    int64_t values[9] = {};
    ASSERT_EQ(E_OK, dec64.read_batch_int64(values, 8, n, b));
    ASSERT_EQ(8, n);
    EXPECT_TRUE(dec32.has_remaining(a));
    EXPECT_TRUE(dec32.has_next(a));
    EXPECT_TRUE(dec64.has_remaining(b));
    EXPECT_TRUE(dec64.has_next(b));
    int32_t last = 0;
    ASSERT_EQ(E_OK, dec32.read_batch_int32(&last, 1, n, a));
    EXPECT_EQ(1, n);
    EXPECT_EQ(8, last);
    ASSERT_EQ(E_OK, dec64.skip_int64(1, n, b));
    EXPECT_EQ(1, n);
    EXPECT_FALSE(dec32.has_remaining(a));
    EXPECT_FALSE(dec64.has_remaining(b));
}

TEST_F(SprintzCodecTest, Int32ZeroNumber) {
    Int32SprintzEncoder encoder;
    ByteStream stream(128, MOD_ENCODER_OBJ);
    for (int i = 0; i < 3; ++i) encoder.encode(0, stream);
    encoder.flush(stream);
    for (int i = 0; i < 3; ++i) encoder.encode(0, stream);
    encoder.flush(stream);

    for (int round = 0; round < 2; ++round) {
        Int32SprintzDecoder decoder;
        for (int i = 0; i < 3; ++i) {
            ASSERT_TRUE(decoder.has_remaining(stream));
            int32_t actual;
            ASSERT_EQ(decoder.read_int32(actual, stream), E_OK);
            ASSERT_EQ(actual, 0);
        }
    }
}

TEST_F(SprintzCodecTest, Int64ZeroNumber) {
    Int64SprintzEncoder encoder;
    ByteStream stream(128, MOD_ENCODER_OBJ);
    for (int i = 0; i < 3; ++i) encoder.encode(static_cast<int64_t>(0), stream);
    encoder.flush(stream);
    for (int i = 0; i < 3; ++i) encoder.encode(static_cast<int64_t>(0), stream);
    encoder.flush(stream);

    for (int round = 0; round < 2; ++round) {
        Int64SprintzDecoder decoder;
        for (int i = 0; i < 3; ++i) {
            ASSERT_TRUE(decoder.has_remaining(stream));
            int64_t actual;
            ASSERT_EQ(decoder.read_int64(actual, stream), E_OK);
            ASSERT_EQ(actual, 0);
        }
    }
}

TEST_F(SprintzCodecTest, Int32Increasing) {
    for (int num : iterations) {
        Int32SprintzEncoder encoder;
        ByteStream stream(1024, MOD_ENCODER_OBJ);
        for (int i = 0; i < num; ++i) encoder.encode(7 + 2 * i, stream);
        encoder.flush(stream);

        Int32SprintzDecoder decoder;
        for (int i = 0; i < num; ++i) {
            ASSERT_TRUE(decoder.has_remaining(stream));
            int32_t actual;
            ASSERT_EQ(decoder.read_int32(actual, stream), E_OK);
            ASSERT_EQ(actual, 7 + 2 * i);
        }
        ASSERT_FALSE(decoder.has_remaining(stream));
    }
}

TEST_F(SprintzCodecTest, Int64Increasing) {
    for (int num : iterations) {
        Int64SprintzEncoder encoder;
        ByteStream stream(1024, MOD_ENCODER_OBJ);
        for (int i = 0; i < num; ++i)
            encoder.encode(static_cast<int64_t>(7) + 2 * i, stream);
        encoder.flush(stream);

        Int64SprintzDecoder decoder;
        for (int i = 0; i < num; ++i) {
            ASSERT_TRUE(decoder.has_remaining(stream));
            int64_t actual;
            ASSERT_EQ(decoder.read_int64(actual, stream), E_OK);
            ASSERT_EQ(actual, 7 + 2 * i);
        }
        ASSERT_FALSE(decoder.has_remaining(stream));
    }
}

TEST_F(SprintzCodecTest, FloatSingleValue) {
    FloatSprintzEncoder encoder;
    ByteStream stream(128, MOD_ENCODER_OBJ);
    ASSERT_EQ(encoder.encode(FLT_MAX, stream), E_OK);
    ASSERT_EQ(encoder.flush(stream), E_OK);

    FloatSprintzDecoder decoder;
    float actual;
    ASSERT_TRUE(decoder.has_remaining(stream));
    ASSERT_EQ(decoder.read_float(actual, stream), E_OK);
    ASSERT_EQ(actual, FLT_MAX);
    ASSERT_FALSE(decoder.has_remaining(stream));
}

TEST_F(SprintzCodecTest, DoubleSingleValue) {
    DoubleSprintzEncoder encoder;
    ByteStream stream(128, MOD_ENCODER_OBJ);
    ASSERT_EQ(encoder.encode(DBL_MAX, stream), E_OK);
    ASSERT_EQ(encoder.flush(stream), E_OK);

    DoubleSprintzDecoder decoder;
    double actual;
    ASSERT_TRUE(decoder.has_remaining(stream));
    ASSERT_EQ(decoder.read_double(actual, stream), E_OK);
    ASSERT_EQ(actual, DBL_MAX);
    ASSERT_FALSE(decoder.has_remaining(stream));
}

TEST_F(SprintzCodecTest, FloatZeroNumber) {
    FloatSprintzEncoder encoder;
    ByteStream stream(128, MOD_ENCODER_OBJ);
    float value = 0.0f;
    for (int i = 0; i < 3; ++i) encoder.encode(value, stream);
    encoder.flush(stream);
    for (int i = 0; i < 3; ++i) encoder.encode(value, stream);
    encoder.flush(stream);

    for (int round = 0; round < 2; ++round) {
        FloatSprintzDecoder decoder;
        for (int i = 0; i < 3; ++i) {
            ASSERT_TRUE(decoder.has_remaining(stream));
            float actual;
            ASSERT_EQ(decoder.read_float(actual, stream), E_OK);
            ASSERT_EQ(actual, value);
        }
    }
}

TEST_F(SprintzCodecTest, DoubleZeroNumber) {
    DoubleSprintzEncoder encoder;
    ByteStream stream(128, MOD_ENCODER_OBJ);
    double value = 0.0;
    for (int i = 0; i < 3; ++i) encoder.encode(value, stream);
    encoder.flush(stream);
    for (int i = 0; i < 3; ++i) encoder.encode(value, stream);
    encoder.flush(stream);

    for (int round = 0; round < 2; ++round) {
        DoubleSprintzDecoder decoder;
        for (int i = 0; i < 3; ++i) {
            ASSERT_TRUE(decoder.has_remaining(stream));
            double actual;
            ASSERT_EQ(decoder.read_double(actual, stream), E_OK);
            ASSERT_EQ(actual, value);
        }
    }
}

TEST_F(SprintzCodecTest, FloatIncreasing) {
    for (int num : iterations) {
        FloatSprintzEncoder encoder;
        ByteStream stream(1024, MOD_ENCODER_OBJ);
        float value = 7.101f;
        for (int i = 0; i < num; ++i) encoder.encode(value + 2.0f * i, stream);
        encoder.flush(stream);

        FloatSprintzDecoder decoder;
        for (int i = 0; i < num; ++i) {
            ASSERT_TRUE(decoder.has_remaining(stream));
            float actual;
            ASSERT_EQ(decoder.read_float(actual, stream), E_OK);
            ASSERT_FLOAT_EQ(actual, value + 2 * i);
        }
        ASSERT_FALSE(decoder.has_remaining(stream));
    }
}

TEST_F(SprintzCodecTest, DoubleIncreasing) {
    for (int num : iterations) {
        DoubleSprintzEncoder encoder;
        ByteStream stream(1024, MOD_ENCODER_OBJ);
        float f = 7.101f;
        double value = static_cast<double>(f);
        for (int i = 0; i < num; ++i) {
            double input_val = value + 2.0 * i;
            encoder.encode(input_val, stream);
        }

        encoder.flush(stream);

        DoubleSprintzDecoder decoder;
        for (int i = 0; i < num; ++i) {
            ASSERT_TRUE(decoder.has_remaining(stream));
            double actual;
            ASSERT_EQ(decoder.read_double(actual, stream), E_OK);
            ASSERT_DOUBLE_EQ(actual, value + 2 * i);
        }
        ASSERT_FALSE(decoder.has_remaining(stream));
    }
}

TEST_F(SprintzCodecTest, FloatExtremeValues) {
    std::vector<float> test_vals = {FLT_MIN, FLT_MAX, -FLT_MIN,      -FLT_MAX,
                                    -0.0f,   0.0f,    std::nanf("1")};

    FloatSprintzEncoder encoder;
    ByteStream stream(256, MOD_ENCODER_OBJ);
    for (auto v : test_vals) {
        encoder.encode(v, stream);
    }
    encoder.flush(stream);

    FloatSprintzDecoder decoder;
    for (auto expected : test_vals) {
        float actual;
        ASSERT_TRUE(decoder.has_remaining(stream));
        ASSERT_EQ(decoder.read_float(actual, stream), E_OK);
        if (std::isnan(expected)) {
            ASSERT_TRUE(std::isnan(actual));
        } else {
            ASSERT_FLOAT_EQ(actual, expected);
        }
    }
    ASSERT_FALSE(decoder.has_remaining(stream));
}

TEST_F(SprintzCodecTest, DoubleExtremeValues) {
    std::vector<double> test_vals = {DBL_MIN, DBL_MAX, -DBL_MIN,    -DBL_MAX,
                                     -0.0,    0.0,     std::nan("")};

    DoubleSprintzEncoder encoder;
    ByteStream stream(256, MOD_ENCODER_OBJ);
    for (auto v : test_vals) {
        encoder.encode(v, stream);
    }
    encoder.flush(stream);

    DoubleSprintzDecoder decoder;
    for (auto expected : test_vals) {
        double actual;
        ASSERT_TRUE(decoder.has_remaining(stream));
        ASSERT_EQ(decoder.read_double(actual, stream), E_OK);
        if (std::isnan(expected)) {
            ASSERT_TRUE(std::isnan(actual));
        } else {
            ASSERT_DOUBLE_EQ(actual, expected);
        }
    }
    ASSERT_FALSE(decoder.has_remaining(stream));
}

// ── Batch decode vs per-value decode ─────────────────────────────────────
//
// A SPRINTZ decoder reconstructs one block at a time into a buffer and serves
// values out of it. The batch overrides copy whole runs out of that buffer,
// so they must reproduce the per-value state machine exactly: same values,
// same stop points, same residual block state. These tests pin the two
// implementations to each other on the same byte stream.

int ReadOne(Int32SprintzDecoder& decoder, int32_t& value, ByteStream& in) {
    return decoder.read_int32(value, in);
}

int ReadOne(Int64SprintzDecoder& decoder, int64_t& value, ByteStream& in) {
    return decoder.read_int64(value, in);
}

int ReadOne(FloatSprintzDecoder& decoder, float& value, ByteStream& in) {
    return decoder.read_float(value, in);
}

int ReadOne(DoubleSprintzDecoder& decoder, double& value, ByteStream& in) {
    return decoder.read_double(value, in);
}

int ReadBatch(Int32SprintzDecoder& decoder, int32_t* out, int capacity,
              int& actual, ByteStream& in) {
    return decoder.read_batch_int32(out, capacity, actual, in);
}

int ReadBatch(Int64SprintzDecoder& decoder, int64_t* out, int capacity,
              int& actual, ByteStream& in) {
    return decoder.read_batch_int64(out, capacity, actual, in);
}

int ReadBatch(FloatSprintzDecoder& decoder, float* out, int capacity,
              int& actual, ByteStream& in) {
    return decoder.read_batch_float(out, capacity, actual, in);
}

int ReadBatch(DoubleSprintzDecoder& decoder, double* out, int capacity,
              int& actual, ByteStream& in) {
    return decoder.read_batch_double(out, capacity, actual, in);
}

// The loop Decoder::read_batch_* ran before the SPRINTZ overrides existed.
// This is the reference behaviour the overrides must reproduce.
template <typename T, typename DecoderT>
int ReferenceBatch(DecoderT& decoder, T* out, int capacity, int& actual,
                   ByteStream& in) {
    actual = 0;
    T value;
    while (actual < capacity && decoder.has_remaining(in)) {
        int ret = ReadOne(decoder, value, in);
        if (ret != E_OK) {
            return ret;
        }
        out[actual++] = value;
    }
    return E_OK;
}

template <typename T>
struct SprintzTypes;

template <>
struct SprintzTypes<int32_t> {
    typedef Int32SprintzEncoder Encoder;
    typedef Int32SprintzDecoder Decoder;
};

template <>
struct SprintzTypes<int64_t> {
    typedef Int64SprintzEncoder Encoder;
    typedef Int64SprintzDecoder Decoder;
};

template <>
struct SprintzTypes<float> {
    typedef FloatSprintzEncoder Encoder;
    typedef FloatSprintzDecoder Decoder;
};

template <>
struct SprintzTypes<double> {
    typedef DoubleSprintzEncoder Encoder;
    typedef DoubleSprintzDecoder Decoder;
};

template <typename T>
void EncodeAll(const std::vector<T>& values, ByteStream& out) {
    typename SprintzTypes<T>::Encoder encoder;
    for (size_t i = 0; i < values.size(); ++i) {
        ASSERT_EQ(E_OK, encoder.encode(values[i], out));
    }
    ASSERT_EQ(E_OK, encoder.flush(out));
}

// Values are float/double with possible NaNs, so compare bit patterns.
template <typename T>
void ExpectSameBits(const T& expected, const T& actual, const char* what) {
    ASSERT_EQ(0, std::memcmp(&expected, &actual, sizeof(T))) << what;
}

int ReadExact(Int32SprintzDecoder& decoder, int32_t* out, int count,
              ByteStream& in) {
    return decoder.read_exact_int32(out, count, in);
}

int ReadExact(Int64SprintzDecoder& decoder, int64_t* out, int count,
              ByteStream& in) {
    return decoder.read_exact_int64(out, count, in);
}

int ReadExact(FloatSprintzDecoder& decoder, float* out, int count,
              ByteStream& in) {
    return decoder.read_exact_float(out, count, in);
}

int ReadExact(DoubleSprintzDecoder& decoder, double* out, int count,
              ByteStream& in) {
    return decoder.read_exact_double(out, count, in);
}

std::vector<int> RepeatScript(const std::vector<int>& base, int rounds) {
    std::vector<int> script;
    script.reserve(static_cast<size_t>(rounds));
    for (int i = 0; i < rounds; ++i) {
        script.push_back(base[static_cast<size_t>(i) % base.size()]);
    }
    return script;
}

// Compare batch reads against the per-value loop, round by round on identical
// streams, including a per-value read between rounds so a batch that stopped
// within a block is resumed on both paths.
template <typename T>
void CheckBatchParity(const std::vector<T>& values,
                      const std::vector<int>& capacities,
                      uint32_t page_size = 1024) {
    typedef typename SprintzTypes<T>::Decoder Decoder;

    ByteStream ref_in(page_size, MOD_ENCODER_OBJ);
    ByteStream bat_in(page_size, MOD_ENCODER_OBJ);
    EncodeAll(values, ref_in);
    EncodeAll(values, bat_in);
    ASSERT_EQ(ref_in.total_size(), bat_in.total_size());

    Decoder ref_dec;
    Decoder bat_dec;
    std::vector<T> emitted;
    for (size_t round = 0; round < capacities.size(); ++round) {
        const int capacity = capacities[round];
        const size_t buf_len = static_cast<size_t>(capacity > 0 ? capacity : 1);
        std::vector<T> ref_buf(buf_len);
        std::vector<T> bat_buf(buf_len);
        int ref_actual = -1;
        int bat_actual = -1;
        int ref_ret = ReferenceBatch(ref_dec, ref_buf.data(), capacity,
                                     ref_actual, ref_in);
        int bat_ret =
            ReadBatch(bat_dec, bat_buf.data(), capacity, bat_actual, bat_in);

        SCOPED_TRACE(::testing::Message()
                     << "round " << round << " capacity " << capacity);
        ASSERT_EQ(ref_ret, bat_ret);
        ASSERT_EQ(ref_actual, bat_actual);
        for (int i = 0; i < bat_actual; ++i) {
            ExpectSameBits(ref_buf[i], bat_buf[i], "batch value");
            emitted.push_back(bat_buf[i]);
        }
        ASSERT_EQ(ref_in.remaining_size(), bat_in.remaining_size());
        ASSERT_EQ(ref_dec.has_remaining(ref_in), bat_dec.has_remaining(bat_in));

        if (ref_dec.has_remaining(ref_in)) {
            T ref_value = T();
            T bat_value = T();
            int ref_one = ReadOne(ref_dec, ref_value, ref_in);
            int bat_one = ReadOne(bat_dec, bat_value, bat_in);
            ASSERT_EQ(ref_one, bat_one);
            ASSERT_EQ(E_OK, ref_one);
            ExpectSameBits(ref_value, bat_value, "handoff value");
            emitted.push_back(bat_value);
        }
    }

    // Drain the rest per value; the residuals must still agree.
    while (ref_dec.has_remaining(ref_in)) {
        ASSERT_TRUE(bat_dec.has_remaining(bat_in));
        T ref_value = T();
        T bat_value = T();
        ASSERT_EQ(ReadOne(ref_dec, ref_value, ref_in),
                  ReadOne(bat_dec, bat_value, bat_in));
        ExpectSameBits(ref_value, bat_value, "drained value");
        emitted.push_back(bat_value);
    }
    ASSERT_FALSE(bat_dec.has_remaining(bat_in));
    ASSERT_EQ(ref_in.remaining_size(), bat_in.remaining_size());

    ASSERT_EQ(emitted.size(), values.size());
    for (size_t i = 0; i < emitted.size(); ++i) {
        ExpectSameBits(values[i], emitted[i], "emitted value");
    }
}

template <typename T>
struct ValueSets {
    std::vector<T> smooth;
    std::vector<T> random;
    std::vector<T> constant;
    std::vector<T> jumps;
};

template <typename T>
ValueSets<T> MakeValueSets(int count, uint32_t seed);

template <>
ValueSets<int32_t> MakeValueSets<int32_t>(int count, uint32_t seed) {
    std::mt19937 rng(seed);
    // Delta magnitudes stay below 2^31 so the encoder's zigzag step (2 * d)
    // does not overflow.
    std::uniform_int_distribution<int32_t> wide(-250000000, 250000000);
    ValueSets<int32_t> sets;
    int32_t smooth = 1000;
    for (int i = 0; i < count; ++i) {
        smooth += 1 + static_cast<int32_t>(rng() % 7);
        sets.smooth.push_back(smooth);
        sets.random.push_back(wide(rng));
        sets.constant.push_back(-7);
        sets.jumps.push_back((i % 2 == 0) ? 500000000 : -500000000);
    }
    return sets;
}

template <>
ValueSets<int64_t> MakeValueSets<int64_t>(int count, uint32_t seed) {
    std::mt19937_64 rng(seed);
    std::uniform_int_distribution<int64_t> wide(-1000000000000000LL,
                                                1000000000000000LL);
    ValueSets<int64_t> sets;
    int64_t smooth = 1600000000000LL;
    for (int i = 0; i < count; ++i) {
        smooth += 1 + static_cast<int64_t>(rng() % 97);
        sets.smooth.push_back(smooth);
        sets.random.push_back(wide(rng));
        sets.constant.push_back(INT64_MIN);
        sets.jumps.push_back((i % 2 == 0) ? 1000000000000000LL
                                          : -1000000000000000LL);
    }
    return sets;
}

template <>
ValueSets<float> MakeValueSets<float>(int count, uint32_t seed) {
    std::mt19937 rng(seed);
    std::uniform_real_distribution<float> wide(1.0f, 8.0f);
    ValueSets<float> sets;
    float smooth = 100.0f;
    for (int i = 0; i < count; ++i) {
        smooth += 0.25f * static_cast<float>(1 + rng() % 4) +
                  0.001f * static_cast<float>(rng() % 1000);
        sets.smooth.push_back(smooth);
        sets.random.push_back(wide(rng));
        sets.constant.push_back(12.5f);
        sets.jumps.push_back((i % 2 == 0) ? 1000.0f : 1.0f);
    }
    return sets;
}

template <>
ValueSets<double> MakeValueSets<double>(int count, uint32_t seed) {
    std::mt19937_64 rng(seed);
    std::uniform_real_distribution<double> wide(1.0, 8.0);
    ValueSets<double> sets;
    double smooth = 100.0;
    for (int i = 0; i < count; ++i) {
        smooth += 0.25 * static_cast<double>(1 + rng() % 4) +
                  0.000001 * static_cast<double>(rng() % 1000000);
        sets.smooth.push_back(smooth);
        sets.random.push_back(wide(rng));
        sets.constant.push_back(-0.0);
        sets.jumps.push_back((i % 2 == 0) ? 1000000.0 : 1.0);
    }
    return sets;
}

std::vector<int> BoundaryCapacities() {
    const int caps[] = {1, 2, 3, 5, 7, 8, 9, 10, 17, 129};
    return std::vector<int>(caps, caps + sizeof(caps) / sizeof(caps[0]));
}

// A batch script that also splits blocks at arbitrary points.
std::vector<int> RandomCapacities(int rounds, uint32_t seed) {
    std::mt19937 rng(seed);
    std::vector<int> script;
    script.reserve(static_cast<size_t>(rounds));
    for (int i = 0; i < rounds; ++i) {
        script.push_back(static_cast<int>(rng() % 23));
    }
    return script;
}

// The reference loop reads a huge capacity in one call; the batch override
// must agree with it for every count, including ones that end mid-block,
// exactly on a block boundary and inside the final short block.
template <typename T>
void CheckBlockBoundaryCounts() {
    typedef typename SprintzTypes<T>::Decoder Decoder;
    ValueSets<T> sets = MakeValueSets<T>(64, 7);
    for (int count = 0; count <= 40; ++count) {
        std::vector<T> values(sets.smooth.begin(), sets.smooth.begin() + count);
        ByteStream ref_in(1024, MOD_ENCODER_OBJ);
        ByteStream bat_in(1024, MOD_ENCODER_OBJ);
        EncodeAll(values, ref_in);
        EncodeAll(values, bat_in);

        Decoder ref_dec;
        Decoder bat_dec;
        const int capacity = count + 16;
        std::vector<T> ref_buf(static_cast<size_t>(capacity));
        std::vector<T> bat_buf(static_cast<size_t>(capacity));
        int ref_actual = -1;
        int bat_actual = -1;
        SCOPED_TRACE(::testing::Message() << "count " << count);
        ASSERT_EQ(
            ReferenceBatch(ref_dec, ref_buf.data(), capacity, ref_actual,
                           ref_in),
            ReadBatch(bat_dec, bat_buf.data(), capacity, bat_actual, bat_in));
        ASSERT_EQ(ref_actual, bat_actual);
        for (int i = 0; i < bat_actual; ++i) {
            ExpectSameBits(ref_buf[i], bat_buf[i], "batch value");
        }
        ASSERT_EQ(ref_in.remaining_size(), bat_in.remaining_size());
        ASSERT_EQ(ref_dec.has_remaining(ref_in), bat_dec.has_remaining(bat_in));

        // read_exact recovers the full input, so it also exercises the
        // batch/scalar handoff at a block tail.
        ByteStream exact_in(1024, MOD_ENCODER_OBJ);
        EncodeAll(values, exact_in);
        Decoder exact_dec;
        std::vector<T> exact(static_cast<size_t>(count > 0 ? count : 1));
        ASSERT_EQ(E_OK, ReadExact(exact_dec, exact.data(), count, exact_in));
        for (int i = 0; i < count; ++i) {
            ExpectSameBits(values[static_cast<size_t>(i)],
                           exact[static_cast<size_t>(i)], "exact value");
        }
        // FLOAT/DOUBLE short blocks are Gorilla-encoded and can leave the
        // final bytes of the end marker buffered (the per-value path does the
        // same), so only bound the residue here.
        ASSERT_LE(exact_in.remaining_size(), 8u);
    }
}

std::vector<uint8_t> CopyStreamBytes(ByteStream& stream) {
    std::vector<uint8_t> bytes;
    bytes.reserve(static_cast<size_t>(stream.total_size()));
    ByteStream::BufferIterator iter = stream.init_buffer_iterator();
    while (true) {
        ByteStream::Buffer buffer = iter.get_next_buf();
        if (buffer.buf_ == nullptr || buffer.len_ == 0) {
            break;
        }
        const uint8_t* begin = reinterpret_cast<const uint8_t*>(buffer.buf_);
        bytes.insert(bytes.end(), begin, begin + buffer.len_);
    }
    return bytes;
}

template <typename T>
void CheckTruncatedStreams() {
    typedef typename SprintzTypes<T>::Decoder Decoder;
    ValueSets<T> sets = MakeValueSets<T>(40, 11);
    ByteStream full(1024, MOD_ENCODER_OBJ);
    EncodeAll(sets.smooth, full);

    std::vector<uint8_t> bytes = CopyStreamBytes(full);
    ASSERT_EQ(bytes.size(), full.total_size());

    for (size_t len = 0; len <= bytes.size(); ++len) {
        ByteStream ref_in(1024, MOD_ENCODER_OBJ);
        ByteStream bat_in(1024, MOD_ENCODER_OBJ);
        if (len > 0) {
            ref_in.write_buf(reinterpret_cast<const char*>(bytes.data()),
                             static_cast<uint32_t>(len));
            bat_in.write_buf(reinterpret_cast<const char*>(bytes.data()),
                             static_cast<uint32_t>(len));
        }
        Decoder ref_dec;
        Decoder bat_dec;
        const int capacity = 1000;
        std::vector<T> ref_buf(static_cast<size_t>(capacity));
        std::vector<T> bat_buf(static_cast<size_t>(capacity));
        int ref_actual = -1;
        int bat_actual = -1;
        int ref_ret = ReferenceBatch(ref_dec, ref_buf.data(), capacity,
                                     ref_actual, ref_in);
        int bat_ret =
            ReadBatch(bat_dec, bat_buf.data(), capacity, bat_actual, bat_in);
        SCOPED_TRACE(::testing::Message()
                     << "prefix " << len << " of " << bytes.size());
        ASSERT_EQ(ref_ret, bat_ret);
        ASSERT_EQ(ref_actual, bat_actual);
        for (int i = 0; i < bat_actual; ++i) {
            ExpectSameBits(ref_buf[i], bat_buf[i], "truncated value");
        }
        ASSERT_EQ(ref_in.remaining_size(), bat_in.remaining_size());
        ASSERT_EQ(ref_dec.has_remaining(ref_in), bat_dec.has_remaining(bat_in));
    }
}

template <typename T>
void CheckZeroCapacity() {
    typedef typename SprintzTypes<T>::Decoder Decoder;
    ValueSets<T> sets = MakeValueSets<T>(32, 5);
    ByteStream in(1024, MOD_ENCODER_OBJ);
    EncodeAll(sets.smooth, in);
    const uint64_t remaining = in.remaining_size();

    Decoder decoder;
    T value = T();
    int actual = -1;
    ASSERT_EQ(E_OK, ReadBatch(decoder, &value, 0, actual, in));
    ASSERT_EQ(0, actual);
    ASSERT_EQ(E_OK, ReadBatch(decoder, &value, -3, actual, in));
    ASSERT_EQ(0, actual);
    ASSERT_EQ(remaining, in.remaining_size());

    // No state was consumed: the first batch starts at the first value.
    std::vector<T> out(4);
    ASSERT_EQ(E_OK, ReadBatch(decoder, out.data(), 4, actual, in));
    ASSERT_EQ(4, actual);
    for (int i = 0; i < actual; ++i) {
        ExpectSameBits(sets.smooth[static_cast<size_t>(i)], out[i],
                       "value after zero capacity");
    }
}

template <typename T>
void CheckEndOfStream() {
    typedef typename SprintzTypes<T>::Decoder Decoder;
    Decoder empty_decoder;
    ByteStream empty_in(64, MOD_ENCODER_OBJ);
    T value = T();
    int actual = -1;
    ASSERT_EQ(E_OK, ReadBatch(empty_decoder, &value, 8, actual, empty_in));
    ASSERT_EQ(0, actual);
    ASSERT_FALSE(empty_decoder.has_remaining(empty_in));

    ValueSets<T> sets = MakeValueSets<T>(50, 9);
    ByteStream in(1024, MOD_ENCODER_OBJ);
    EncodeAll(sets.smooth, in);
    Decoder decoder;
    std::vector<T> out(1024);
    uint64_t guard = 0;
    while (decoder.has_remaining(in)) {
        ASSERT_EQ(E_OK, ReadBatch(decoder, out.data(), 1024, actual, in));
        if (actual == 0) {
            break;
        }
        guard += static_cast<uint64_t>(actual);
        ASSERT_LE(guard, sets.smooth.size());
    }
    ASSERT_FALSE(decoder.has_remaining(in));
    ASSERT_EQ(0u, in.remaining_size());
    // Once drained, further batch calls report no values and no error.
    ASSERT_EQ(E_OK, ReadBatch(decoder, out.data(), 1024, actual, in));
    ASSERT_EQ(0, actual);
}

// read_exact must hand whole pages through the batch path, including the
// per-page tail the batch deliberately leaves for a scalar read.
template <typename T>
void CheckReadExactChunks(int total, int chunk) {
    typedef typename SprintzTypes<T>::Decoder Decoder;
    ValueSets<T> sets = MakeValueSets<T>(total, 21);
    ByteStream in(1024, MOD_ENCODER_OBJ);
    EncodeAll(sets.smooth, in);
    Decoder decoder;
    std::vector<T> out(static_cast<size_t>(total));
    for (int done = 0; done < total; done += chunk) {
        const int count = std::min(chunk, total - done);
        ASSERT_EQ(E_OK, ReadExact(decoder, out.data() + done, count, in));
    }
    for (int i = 0; i < total; ++i) {
        ExpectSameBits(sets.smooth[static_cast<size_t>(i)],
                       out[static_cast<size_t>(i)], "chunked exact value");
    }
    // FLOAT/DOUBLE short blocks are Gorilla-encoded and can leave the final
    // bytes of the end marker buffered, exactly as the per-value path does.
    ASSERT_LE(in.remaining_size(), 8u);
}

TEST_F(SprintzCodecTest, Int32BatchParitySmooth) {
    CheckBatchParity(MakeValueSets<int32_t>(3000, 1).smooth,
                     RepeatScript(BoundaryCapacities(), 300));
}

TEST_F(SprintzCodecTest, Int64BatchParitySmooth) {
    CheckBatchParity(MakeValueSets<int64_t>(3000, 2).smooth,
                     RepeatScript(BoundaryCapacities(), 300));
}

TEST_F(SprintzCodecTest, FloatBatchParitySmooth) {
    CheckBatchParity(MakeValueSets<float>(3000, 3).smooth,
                     RepeatScript(BoundaryCapacities(), 300));
}

TEST_F(SprintzCodecTest, DoubleBatchParitySmooth) {
    CheckBatchParity(MakeValueSets<double>(3000, 4).smooth,
                     RepeatScript(BoundaryCapacities(), 300));
}

TEST_F(SprintzCodecTest, Int32BatchParityRandom) {
    CheckBatchParity(MakeValueSets<int32_t>(3000, 5).random,
                     RandomCapacities(400, 6));
}

TEST_F(SprintzCodecTest, Int64BatchParityRandom) {
    CheckBatchParity(MakeValueSets<int64_t>(3000, 7).random,
                     RandomCapacities(400, 8));
}

TEST_F(SprintzCodecTest, FloatBatchParityRandom) {
    CheckBatchParity(MakeValueSets<float>(3000, 9).random,
                     RandomCapacities(400, 10));
}

TEST_F(SprintzCodecTest, DoubleBatchParityRandom) {
    CheckBatchParity(MakeValueSets<double>(3000, 11).random,
                     RandomCapacities(400, 12));
}

TEST_F(SprintzCodecTest, Int32BatchParityConstant) {
    CheckBatchParity(MakeValueSets<int32_t>(1000, 13).constant,
                     RepeatScript(BoundaryCapacities(), 200));
}

TEST_F(SprintzCodecTest, Int64BatchParityConstant) {
    CheckBatchParity(MakeValueSets<int64_t>(1000, 14).constant,
                     RepeatScript(BoundaryCapacities(), 200));
}

TEST_F(SprintzCodecTest, FloatBatchParityConstant) {
    CheckBatchParity(MakeValueSets<float>(1000, 15).constant,
                     RepeatScript(BoundaryCapacities(), 200));
}

TEST_F(SprintzCodecTest, DoubleBatchParityConstant) {
    CheckBatchParity(MakeValueSets<double>(1000, 16).constant,
                     RepeatScript(BoundaryCapacities(), 200));
}

TEST_F(SprintzCodecTest, Int32BatchParityJumps) {
    CheckBatchParity(MakeValueSets<int32_t>(1000, 17).jumps,
                     RepeatScript(BoundaryCapacities(), 200));
}

TEST_F(SprintzCodecTest, Int64BatchParityJumps) {
    CheckBatchParity(MakeValueSets<int64_t>(1000, 18).jumps,
                     RepeatScript(BoundaryCapacities(), 200));
}

TEST_F(SprintzCodecTest, FloatBatchParityJumps) {
    CheckBatchParity(MakeValueSets<float>(1000, 19).jumps,
                     RepeatScript(BoundaryCapacities(), 200));
}

TEST_F(SprintzCodecTest, DoubleBatchParityJumps) {
    CheckBatchParity(MakeValueSets<double>(1000, 20).jumps,
                     RepeatScript(BoundaryCapacities(), 200));
}

// A small ByteStream page size splits block payload reads across pages.
TEST_F(SprintzCodecTest, Int32BatchParityAcrossStreamPages) {
    CheckBatchParity(MakeValueSets<int32_t>(2000, 22).smooth,
                     RepeatScript(BoundaryCapacities(), 300), 16);
}

TEST_F(SprintzCodecTest, Int64BatchParityAcrossStreamPages) {
    CheckBatchParity(MakeValueSets<int64_t>(2000, 23).smooth,
                     RepeatScript(BoundaryCapacities(), 300), 16);
}

TEST_F(SprintzCodecTest, FloatBatchParityAcrossStreamPages) {
    CheckBatchParity(MakeValueSets<float>(2000, 24).smooth,
                     RepeatScript(BoundaryCapacities(), 300), 16);
}

TEST_F(SprintzCodecTest, DoubleBatchParityAcrossStreamPages) {
    CheckBatchParity(MakeValueSets<double>(2000, 25).smooth,
                     RepeatScript(BoundaryCapacities(), 300), 16);
}

TEST_F(SprintzCodecTest, Int32BatchBlockBoundaryCounts) {
    CheckBlockBoundaryCounts<int32_t>();
}

TEST_F(SprintzCodecTest, Int64BatchBlockBoundaryCounts) {
    CheckBlockBoundaryCounts<int64_t>();
}

TEST_F(SprintzCodecTest, FloatBatchBlockBoundaryCounts) {
    CheckBlockBoundaryCounts<float>();
}

TEST_F(SprintzCodecTest, DoubleBatchBlockBoundaryCounts) {
    CheckBlockBoundaryCounts<double>();
}

TEST_F(SprintzCodecTest, Int32BatchZeroCapacity) {
    CheckZeroCapacity<int32_t>();
}

TEST_F(SprintzCodecTest, Int64BatchZeroCapacity) {
    CheckZeroCapacity<int64_t>();
}

TEST_F(SprintzCodecTest, FloatBatchZeroCapacity) { CheckZeroCapacity<float>(); }

TEST_F(SprintzCodecTest, DoubleBatchZeroCapacity) {
    CheckZeroCapacity<double>();
}

TEST_F(SprintzCodecTest, Int32BatchEndOfStream) { CheckEndOfStream<int32_t>(); }

TEST_F(SprintzCodecTest, Int64BatchEndOfStream) { CheckEndOfStream<int64_t>(); }

TEST_F(SprintzCodecTest, FloatBatchEndOfStream) { CheckEndOfStream<float>(); }

TEST_F(SprintzCodecTest, DoubleBatchEndOfStream) { CheckEndOfStream<double>(); }

TEST_F(SprintzCodecTest, Int32BatchTruncatedStream) {
    CheckTruncatedStreams<int32_t>();
}

TEST_F(SprintzCodecTest, Int64BatchTruncatedStream) {
    CheckTruncatedStreams<int64_t>();
}

TEST_F(SprintzCodecTest, FloatBatchTruncatedStream) {
    CheckTruncatedStreams<float>();
}

TEST_F(SprintzCodecTest, DoubleBatchTruncatedStream) {
    CheckTruncatedStreams<double>();
}

TEST_F(SprintzCodecTest, Int32BatchReadExactChunks) {
    CheckReadExactChunks<int32_t>(1000, 37);
}

TEST_F(SprintzCodecTest, Int64BatchReadExactChunks) {
    CheckReadExactChunks<int64_t>(1000, 129);
}

TEST_F(SprintzCodecTest, FloatBatchReadExactChunks) {
    CheckReadExactChunks<float>(1000, 8);
}

TEST_F(SprintzCodecTest, DoubleBatchReadExactChunks) {
    CheckReadExactChunks<double>(1000, 1);
}

int Skip(Int32SprintzDecoder& decoder, int count, int& skipped,
         ByteStream& in) {
    return decoder.skip_int32(count, skipped, in);
}

int ReferenceSkip(Int32SprintzDecoder& decoder, int count, int& skipped,
                  ByteStream& in) {
    return decoder.Decoder::skip_int32(count, skipped, in);
}

int Skip(Int64SprintzDecoder& decoder, int count, int& skipped,
         ByteStream& in) {
    return decoder.skip_int64(count, skipped, in);
}

int ReferenceSkip(Int64SprintzDecoder& decoder, int count, int& skipped,
                  ByteStream& in) {
    return decoder.Decoder::skip_int64(count, skipped, in);
}

int Skip(FloatSprintzDecoder& decoder, int count, int& skipped,
         ByteStream& in) {
    return decoder.skip_float(count, skipped, in);
}

int ReferenceSkip(FloatSprintzDecoder& decoder, int count, int& skipped,
                  ByteStream& in) {
    return decoder.Decoder::skip_float(count, skipped, in);
}

int Skip(DoubleSprintzDecoder& decoder, int count, int& skipped,
         ByteStream& in) {
    return decoder.skip_double(count, skipped, in);
}

int ReferenceSkip(DoubleSprintzDecoder& decoder, int count, int& skipped,
                  ByteStream& in) {
    return decoder.Decoder::skip_double(count, skipped, in);
}

int SkipExact(Int32SprintzDecoder& decoder, int count, ByteStream& in) {
    return decoder.skip_exact_int32(count, in);
}

int SkipExact(Int64SprintzDecoder& decoder, int count, ByteStream& in) {
    return decoder.skip_exact_int64(count, in);
}

int SkipExact(FloatSprintzDecoder& decoder, int count, ByteStream& in) {
    return decoder.skip_exact_float(count, in);
}

int SkipExact(DoubleSprintzDecoder& decoder, int count, ByteStream& in) {
    return decoder.skip_exact_double(count, in);
}

template <typename DecoderT>
class CountingSprintzDecoder : public DecoderT {
   public:
    int scalar_reads = 0;

    int read_int32(int32_t& value, ByteStream& in) override {
        ++scalar_reads;
        return DecoderT::read_int32(value, in);
    }
    int read_int64(int64_t& value, ByteStream& in) override {
        ++scalar_reads;
        return DecoderT::read_int64(value, in);
    }
    int read_float(float& value, ByteStream& in) override {
        ++scalar_reads;
        return DecoderT::read_float(value, in);
    }
    int read_double(double& value, ByteStream& in) override {
        ++scalar_reads;
        return DecoderT::read_double(value, in);
    }
};

template <typename T>
void CheckSkipAvoidsScalarReads() {
    typedef typename SprintzTypes<T>::Decoder Decoder;
    ByteStream in(1024, MOD_ENCODER_OBJ);
    ValueSets<T> sets = MakeValueSets<T>(40, 13);
    EncodeAll(sets.smooth, in);
    CountingSprintzDecoder<Decoder> decoder;
    T first = T();
    ASSERT_EQ(E_OK, ReadOne(decoder, first, in));
    const int scalar_reads = decoder.scalar_reads;
    int skipped = -1;
    ASSERT_EQ(E_OK, Skip(decoder, 7, skipped, in));
    ASSERT_EQ(7, skipped);
    EXPECT_EQ(scalar_reads, decoder.scalar_reads);
    T next = T();
    ASSERT_EQ(E_OK, ReadOne(decoder, next, in));
    ExpectSameBits(sets.smooth[8], next, "value after skipped block");
}

template <typename T, typename DecoderT>
void CheckSkipStreams(ByteStream& ref_in, ByteStream& fast_in,
                      const std::vector<int>& counts) {
    DecoderT ref_decoder;
    DecoderT fast_decoder;
    for (size_t round = 0; round < counts.size(); ++round) {
        const int count = counts[round];
        SCOPED_TRACE(::testing::Message()
                     << "round " << round << " count " << count);
        int ref_skipped = -1;
        int fast_skipped = -1;
        int ref_ret = ReferenceSkip(ref_decoder, count, ref_skipped, ref_in);
        int fast_ret = Skip(fast_decoder, count, fast_skipped, fast_in);
        ASSERT_EQ(ref_ret, fast_ret);
        ASSERT_EQ(ref_skipped, fast_skipped);
        ASSERT_EQ(ref_in.remaining_size(), fast_in.remaining_size());
        ASSERT_EQ(ref_decoder.has_remaining(ref_in),
                  fast_decoder.has_remaining(fast_in));
        if (ref_ret != E_OK) return;

        T ref_values[4] = {};
        T fast_values[4] = {};
        int ref_actual = -1;
        int fast_actual = -1;
        ref_ret = ReadBatch(ref_decoder, ref_values, 4, ref_actual, ref_in);
        fast_ret =
            ReadBatch(fast_decoder, fast_values, 4, fast_actual, fast_in);
        ASSERT_EQ(ref_ret, fast_ret);
        ASSERT_EQ(ref_actual, fast_actual);
        for (int i = 0; i < ref_actual; ++i) {
            ExpectSameBits(ref_values[i], fast_values[i], "read after skip");
        }
        ASSERT_EQ(ref_in.remaining_size(), fast_in.remaining_size());
        if (ref_ret != E_OK) return;
        if (ref_decoder.has_remaining(ref_in)) {
            T ref_value = T();
            T fast_value = T();
            ref_ret = ReadOne(ref_decoder, ref_value, ref_in);
            fast_ret = ReadOne(fast_decoder, fast_value, fast_in);
            ASSERT_EQ(ref_ret, fast_ret);
            if (ref_ret != E_OK) return;
            ExpectSameBits(ref_value, fast_value, "scalar handoff after skip");
        }
    }
    while (ref_decoder.has_remaining(ref_in)) {
        ASSERT_TRUE(fast_decoder.has_remaining(fast_in));
        T ref_value = T();
        T fast_value = T();
        const int ref_ret = ReadOne(ref_decoder, ref_value, ref_in);
        const int fast_ret = ReadOne(fast_decoder, fast_value, fast_in);
        ASSERT_EQ(ref_ret, fast_ret);
        if (ref_ret != E_OK) return;
        ExpectSameBits(ref_value, fast_value, "remaining value after skips");
    }
    ASSERT_FALSE(fast_decoder.has_remaining(fast_in));
    ASSERT_EQ(ref_in.remaining_size(), fast_in.remaining_size());
}

template <typename T>
void CheckSkipParity() {
    typedef typename SprintzTypes<T>::Decoder Decoder;
    const std::vector<int> counts =
        RepeatScript({0, -3, 1, 7, 8, 9, 10, 17, 129}, 25);
    for (int size = 0; size <= 40; ++size) {
        SCOPED_TRACE(::testing::Message() << "size " << size);
        ByteStream ref_in(16, MOD_ENCODER_OBJ);
        ByteStream fast_in(16, MOD_ENCODER_OBJ);
        ValueSets<T> sets = MakeValueSets<T>(size, 17);
        EncodeAll(sets.smooth, ref_in);
        EncodeAll(sets.smooth, fast_in);
        CheckSkipStreams<T, Decoder>(ref_in, fast_in, counts);

        std::vector<uint8_t> bytes = CopyStreamBytes(ref_in);
        ByteStream ref_wrapped;
        ByteStream fast_wrapped;
        ref_wrapped.wrap_from(reinterpret_cast<const char*>(bytes.data()),
                              static_cast<int32_t>(bytes.size()));
        fast_wrapped.wrap_from(reinterpret_cast<const char*>(bytes.data()),
                               static_cast<int32_t>(bytes.size()));
        CheckSkipStreams<T, Decoder>(ref_wrapped, fast_wrapped, counts);
    }
    ValueSets<T> sets = MakeValueSets<T>(1000, 19);
    for (const auto& values :
         {sets.smooth, sets.random, sets.constant, sets.jumps}) {
        ByteStream ref_in(16, MOD_ENCODER_OBJ);
        ByteStream fast_in(16, MOD_ENCODER_OBJ);
        EncodeAll(values, ref_in);
        EncodeAll(values, fast_in);
        CheckSkipStreams<T, Decoder>(ref_in, fast_in, counts);

        std::vector<uint8_t> bytes = CopyStreamBytes(ref_in);
        ByteStream ref_wrapped;
        ByteStream fast_wrapped;
        ref_wrapped.wrap_from(reinterpret_cast<const char*>(bytes.data()),
                              static_cast<int32_t>(bytes.size()));
        fast_wrapped.wrap_from(reinterpret_cast<const char*>(bytes.data()),
                               static_cast<int32_t>(bytes.size()));
        CheckSkipStreams<T, Decoder>(ref_wrapped, fast_wrapped, counts);
    }
}

template <typename T>
void CheckExactSkip() {
    typedef typename SprintzTypes<T>::Decoder Decoder;
    for (int size = 0; size <= 40; ++size) {
        ValueSets<T> sets = MakeValueSets<T>(size, 29);
        for (int count = 0; count <= size; ++count) {
            SCOPED_TRACE(::testing::Message()
                         << "size " << size << " skip " << count);
            ByteStream in(16, MOD_ENCODER_OBJ);
            EncodeAll(sets.smooth, in);
            Decoder decoder;
            ASSERT_EQ(E_INVALID_ARG, SkipExact(decoder, -1, in));
            ASSERT_EQ(E_OK, SkipExact(decoder, count, in));
            std::vector<T> remaining(size - count + 1);
            ASSERT_EQ(E_OK,
                      ReadExact(decoder, remaining.data(), size - count, in));
            for (int i = count; i < size; ++i) {
                ExpectSameBits(sets.smooth[i], remaining[i - count],
                               "exact skip suffix");
            }
        }
    }
}

template <typename T>
void CheckTruncatedSkip() {
    typedef typename SprintzTypes<T>::Decoder Decoder;
    ByteStream full(1024, MOD_ENCODER_OBJ);
    EncodeAll(MakeValueSets<T>(40, 23).smooth, full);
    const std::vector<uint8_t> bytes = CopyStreamBytes(full);
    for (size_t size = 0; size <= bytes.size(); ++size) {
        SCOPED_TRACE(::testing::Message() << "prefix " << size);
        ByteStream ref_in(16, MOD_ENCODER_OBJ);
        ByteStream fast_in(16, MOD_ENCODER_OBJ);
        if (size) {
            ref_in.write_buf(reinterpret_cast<const char*>(bytes.data()),
                             static_cast<uint32_t>(size));
            fast_in.write_buf(reinterpret_cast<const char*>(bytes.data()),
                              static_cast<uint32_t>(size));
        }
        CheckSkipStreams<T, Decoder>(ref_in, fast_in, {0, 1, 8, 129, 129});

        std::vector<uint8_t> prefix(bytes.begin(), bytes.begin() + size);
        ByteStream ref_wrapped;
        ByteStream fast_wrapped;
        ref_wrapped.wrap_from(
            prefix.empty() ? nullptr
                           : reinterpret_cast<const char*>(prefix.data()),
            static_cast<int32_t>(prefix.size()));
        fast_wrapped.wrap_from(
            prefix.empty() ? nullptr
                           : reinterpret_cast<const char*>(prefix.data()),
            static_cast<int32_t>(prefix.size()));
        CheckSkipStreams<T, Decoder>(ref_wrapped, fast_wrapped,
                                     {0, 1, 8, 129, 129});
    }
}

TEST_F(SprintzCodecTest, Int32SkipAvoidsScalarReads) {
    CheckSkipAvoidsScalarReads<int32_t>();
}

TEST_F(SprintzCodecTest, Int32ExactSkip) { CheckExactSkip<int32_t>(); }

TEST_F(SprintzCodecTest, Int32SkipParity) { CheckSkipParity<int32_t>(); }

TEST_F(SprintzCodecTest, Int32SkipTruncatedStream) {
    CheckTruncatedSkip<int32_t>();
}

TEST_F(SprintzCodecTest, Int64SkipAvoidsScalarReads) {
    CheckSkipAvoidsScalarReads<int64_t>();
}

TEST_F(SprintzCodecTest, Int64ExactSkip) { CheckExactSkip<int64_t>(); }

TEST_F(SprintzCodecTest, Int64SkipParity) { CheckSkipParity<int64_t>(); }

TEST_F(SprintzCodecTest, Int64SkipTruncatedStream) {
    CheckTruncatedSkip<int64_t>();
}

TEST_F(SprintzCodecTest, FloatSkipAvoidsScalarReads) {
    CheckSkipAvoidsScalarReads<float>();
}

TEST_F(SprintzCodecTest, FloatExactSkip) { CheckExactSkip<float>(); }

TEST_F(SprintzCodecTest, FloatSkipParity) { CheckSkipParity<float>(); }

TEST_F(SprintzCodecTest, FloatSkipTruncatedStream) {
    CheckTruncatedSkip<float>();
}

TEST_F(SprintzCodecTest, DoubleSkipAvoidsScalarReads) {
    CheckSkipAvoidsScalarReads<double>();
}

TEST_F(SprintzCodecTest, DoubleExactSkip) { CheckExactSkip<double>(); }

TEST_F(SprintzCodecTest, DoubleSkipParity) { CheckSkipParity<double>(); }

TEST_F(SprintzCodecTest, DoubleSkipTruncatedStream) {
    CheckTruncatedSkip<double>();
}

// ── Java-generated golden streams ────────────────────────────────────────
//
// These byte streams were produced by the Java implementation
// (java/tsfile/src/main/java/org/apache/tsfile/encoding/encoder/
// {Int,Long,Float,Double}SprintzEncoder with its default "fire" predictor),
// so the decoders below are exercised on bytes they did not produce. The C++
// encoder is asserted to emit the same bytes for the same values, which pins
// each fixture to the shared on-disk format, and the decoder is then driven
// through read_exact, the per-value loop and the batch loop.

// JavaInt32Smooth13: first block plus a short tail block (Java
// IntSprintzEncoder, 13 values)
const uint8_t kJavaInt32Smooth13Bytes[] = {
    0x03, 0xe8, 0x07, 0xb6, 0xdb, 0x6d, 0x84, 0x0e, 0x0b, 0x03, 0x04,
    0x80, 0x70, 0x1a, 0x04, 0xc0, 0xc0, 0x00, 0x00, 0x00, 0x00, 0x00,
};
const int32_t kJavaInt32Smooth13Values[] = {
    1000, 1003, 1006, 1009, 1012, 1015, 1018,
    1021, 1024, 1027, 1030, 1033, 1036,
};
// JavaInt32Constant12: constant run (Java IntSprintzEncoder, 12 values)
const uint8_t kJavaInt32Constant12Bytes[] = {
    0x01, 0x07, 0x00, 0x83, 0x06, 0x03, 0x03, 0x03, 0xff, 0x80, 0x00,
};
const int32_t kJavaInt32Constant12Values[] = {
    7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7,
};
// JavaInt32GroupFlush140: crosses the encoder's 16-group flush and ends in a
// short block (Java IntSprintzEncoder, 140 values)
const uint8_t kJavaInt32GroupFlush140Bytes[] = {
    0x04, 0xf4, 0x03, 0x11, 0x11, 0x11, 0xc3, 0x04, 0xf6, 0x03, 0x11, 0x11,
    0xc1, 0x33, 0x04, 0xf8, 0x03, 0x11, 0xc1, 0x33, 0x33, 0x04, 0xfa, 0x03,
    0xc1, 0x33, 0x33, 0x3a, 0x04, 0xf5, 0x03, 0x11, 0x11, 0x1c, 0x13, 0x04,
    0xf7, 0x03, 0x11, 0x1c, 0x13, 0x33, 0x04, 0xf9, 0x03, 0x1c, 0x13, 0x33,
    0x33, 0x04, 0xf4, 0x03, 0x11, 0x11, 0x11, 0xc3, 0x04, 0xf6, 0x03, 0x11,
    0x11, 0xc1, 0x33, 0x04, 0xf8, 0x03, 0x11, 0xc1, 0x33, 0x33, 0x04, 0xfa,
    0x03, 0xc1, 0x33, 0x33, 0x3a, 0x04, 0xf5, 0x03, 0x11, 0x11, 0x1c, 0x13,
    0x04, 0xf7, 0x03, 0x11, 0x1c, 0x13, 0x33, 0x04, 0xf9, 0x03, 0x1c, 0x13,
    0x33, 0x33, 0x04, 0xf4, 0x03, 0x11, 0x11, 0x11, 0xc3, 0x85, 0x0c, 0x09,
    0x03, 0x05, 0xfb, 0x7d, 0xff, 0x1f, 0x9f, 0xd0, 0x00, 0x00, 0x00,
};
const int32_t kJavaInt32GroupFlush140Values[] = {
    500, 501, 502, 503, 504, 505, 506, 500, 501, 502, 503, 504, 505, 506,
    500, 501, 502, 503, 504, 505, 506, 500, 501, 502, 503, 504, 505, 506,
    500, 501, 502, 503, 504, 505, 506, 500, 501, 502, 503, 504, 505, 506,
    500, 501, 502, 503, 504, 505, 506, 500, 501, 502, 503, 504, 505, 506,
    500, 501, 502, 503, 504, 505, 506, 500, 501, 502, 503, 504, 505, 506,
    500, 501, 502, 503, 504, 505, 506, 500, 501, 502, 503, 504, 505, 506,
    500, 501, 502, 503, 504, 505, 506, 500, 501, 502, 503, 504, 505, 506,
    500, 501, 502, 503, 504, 505, 506, 500, 501, 502, 503, 504, 505, 506,
    500, 501, 502, 503, 504, 505, 506, 500, 501, 502, 503, 504, 505, 506,
    500, 501, 502, 503, 504, 505, 506, 500, 501, 502, 503, 504, 505, 506,
};
// JavaInt64Timestamps17: epoch-millisecond timestamps (Java LongSprintzEncoder,
// 17 values)
const uint8_t kJavaInt64Timestamps17Bytes[] = {
    0x0b, 0x00, 0x00, 0x01, 0x93, 0x43, 0x3e, 0xa8, 0x00, 0xf9, 0xff,
    0x3f, 0xe6, 0xfc, 0x9f, 0x8b, 0xf0, 0x7d, 0xef, 0xb9, 0x88, 0x2c,
    0x29, 0x03, 0x08, 0xc9, 0xa1, 0x9f, 0x65, 0x94, 0x64, 0xd0, 0xcf,
    0xb3, 0xc4, 0x32, 0x68, 0x67, 0xda, 0x5f, 0x19, 0x34, 0x33, 0xed,
    0x6e, 0x0c, 0x9a, 0x19, 0xf6, 0xd6, 0x46, 0x4d, 0x0c, 0xfb, 0x7a,
    0xc3, 0x26, 0x86, 0x7d, 0xc5, 0x31, 0x93, 0x43, 0x3e, 0xe6, 0x80,
};
const int64_t kJavaInt64Timestamps17Values[] = {
    1732000000000LL, 1732000001000LL, 1732000002000LL, 1732000003000LL,
    1732000004000LL, 1732000005000LL, 1732000006000LL, 1732000007000LL,
    1732000008000LL, 1732000009000LL, 1732000010000LL, 1732000011000LL,
    1732000012000LL, 1732000013000LL, 1732000014000LL, 1732000015000LL,
    1732000016000LL,
};
// JavaInt32Extremes12: the first FIRE residual of the block is INT32_MIN
// itself (0 -> INT32_MIN), and the block also carries full-width residuals;
// the stream ends in a short tail block (Java IntSprintzEncoder, 12 values).
const uint8_t kJavaInt32Extremes12Bytes[] = {
    0x20, 0x00, 0xff, 0xff, 0xff, 0xff, 0x00, 0x00, 0x00, 0x02, 0xff, 0xbf,
    0xff, 0xff, 0x01, 0x00, 0x00, 0x03, 0x00, 0x00, 0x00, 0x00, 0xff, 0xff,
    0xff, 0xff, 0x00, 0xff, 0xff, 0xfd, 0x00, 0x40, 0x00, 0x01, 0x83, 0x23,
    0x20, 0x03, 0x03, 0x00, 0x00, 0x00, 0x2a, 0x00, 0x00, 0x00, 0x07, 0xff,
    0xff, 0xff, 0xf8, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
};
const int32_t kJavaInt32Extremes12Values[] = {
    0,         INT32_MIN, INT32_MAX, -1, 1, 0,
    INT32_MIN, INT32_MAX, INT32_MIN, 42, 7, -8,
};
// JavaInt64Extremes12: INT64 analog, exercising the 0xFFFFFFFFFFFFFFFF
// sentinel (Java LongSprintzEncoder, 12 values).
const uint8_t kJavaInt64Extremes12Bytes[] = {
    0x40, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xff, 0xff, 0xff,
    0xff, 0xff, 0xff, 0xff, 0xff, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x02, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x03, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x02, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x01, 0x83, 0x43, 0x40, 0x03, 0x03, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x2a, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x07, 0xff, 0xff,
    0xff, 0xff, 0xff, 0xff, 0xff, 0xf8, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
};
const int64_t kJavaInt64Extremes12Values[] = {
    0LL,       INT64_MIN, INT64_MAX, -1LL, 1LL, 0LL,
    INT64_MIN, INT64_MAX, INT64_MIN, 42LL, 7LL, -8LL,
};
// JavaInt32WideRange17: full-range pseudo-random values that drive the FIRE
// predictor across the whole integer range, one full block plus a short tail
// (Java IntSprintzEncoder, 17 values).
const uint8_t kJavaInt32WideRange17Bytes[] = {
    0x20, 0x00, 0xc3, 0x91, 0x0c, 0x9e, 0xc3, 0x91, 0x0c, 0x9e, 0xc3, 0x23,
    0xc6, 0x00, 0xc3, 0x72, 0xee, 0x56, 0xc4, 0x42, 0x16, 0xae, 0xc2, 0x91,
    0x3f, 0x04, 0xc4, 0x23, 0xf8, 0x68, 0xc2, 0xf3, 0x20, 0xbe, 0x88, 0x23,
    0x20, 0x03, 0x08, 0x8f, 0xf3, 0x47, 0x39, 0x2e, 0x2a, 0xc0, 0xea, 0xcc,
    0x62, 0x3a, 0x9b, 0x6a, 0x99, 0xb4, 0x4c, 0x08, 0xd1, 0x2d, 0xfd, 0xa7,
    0x08, 0xa7, 0xae, 0x45, 0x40, 0x21, 0x5f, 0xe3, 0x77, 0x9b, 0x10,
};
const int32_t kJavaInt32WideRange17Values[] = {
    0,           -1640531535, 1013904226,  -626627309,  2027808452, 387276917,
    -1253254618, 1401181143,  -239350392,  -1879881927, 774553834,  -865977701,
    1788458060,  147926525,   -1492605010, 1161830751,  -478700784,
};
// JavaInt64WideRange17: INT64 analog (Java LongSprintzEncoder, 17 values).
const uint8_t kJavaInt64WideRange17Bytes[] = {
    0x40, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xc3, 0x91, 0x0c,
    0x8d, 0x01, 0x6b, 0x07, 0xd6, 0xc3, 0x91, 0x0c, 0x8d, 0x01, 0x6b, 0x07,
    0xd6, 0xc3, 0x91, 0x92, 0x11, 0x80, 0xe2, 0x74, 0xcc, 0xc3, 0x90, 0x77,
    0x68, 0x9f, 0x5f, 0x21, 0xc2, 0xc3, 0x90, 0x39, 0x5c, 0x12, 0x49, 0x8d,
    0x4c, 0xc3, 0x91, 0x1e, 0xb3, 0x30, 0xc6, 0x3a, 0x42, 0xc3, 0x91, 0xa4,
    0x37, 0xb0, 0x3d, 0xa7, 0x38, 0xc3, 0x91, 0xc5, 0xfd, 0xc2, 0x2d, 0x52,
    0xc4, 0x88, 0x43, 0x40, 0x03, 0x08, 0x8f, 0xf3, 0x47, 0x85, 0x79, 0x9e,
    0x5c, 0xbd, 0x2e, 0x2a, 0xc1, 0x3e, 0xf8, 0xe8, 0xd8, 0xd2, 0xcc, 0x62,
    0x3a, 0xf8, 0x78, 0x33, 0x54, 0xe7, 0x6a, 0x99, 0xb4, 0xb1, 0xf7, 0x7d,
    0xd0, 0xfc, 0x08, 0xd1, 0x2e, 0x6b, 0x76, 0xc8, 0x4d, 0x11, 0xa7, 0x08,
    0xa8, 0x24, 0xf6, 0x12, 0xc9, 0x26, 0x45, 0x40, 0x21, 0xde, 0x75, 0x5d,
    0x45, 0x3b, 0xe3, 0x77, 0x9b, 0x97, 0xf4, 0xa7, 0xc1, 0x50,
};
const int64_t kJavaInt64WideRange17Values[] = {
    0LL,
    -7046029254386353131LL,
    4354685564936845354LL,
    -2691343689449507777LL,
    8709371129873690708LL,
    1663341875487337577LL,
    -5382687378899015554LL,
    6018027440424182931LL,
    -1028001813962170200LL,
    -8074031068348523331LL,
    3326683750974675154LL,
    -3719345503411677977LL,
    7681369315911520508LL,
    635340061525167377LL,
    -6410689192861185754LL,
    4990025626462012731LL,
    -2056003627924340400LL,
};
// JavaFloatSmooth12: smooth float series (Java FloatSprintzEncoder, 12 values)
const uint8_t kJavaFloatSmooth12Bytes[] = {
    0x12, 0x41, 0xa0, 0x00, 0x00, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
    0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x83,
    0x41, 0xb2, 0x00, 0x00, 0xda, 0x1e, 0x71, 0x33, 0xe7, 0x60,
};
const uint32_t kJavaFloatSmooth12Bits[] = {
    0x41a00000U, 0x41a20000U, 0x41a40000U, 0x41a60000U,
    0x41a80000U, 0x41aa0000U, 0x41ac0000U, 0x41ae0000U,
    0x41b00000U, 0x41b20000U, 0x41b40000U, 0x41b60000U,
};
// JavaDoubleSmooth25: smooth double series (Java DoubleSprintzEncoder, 25
// values)
const uint8_t kJavaDoubleSmooth25Bytes[] = {
    0x1c, 0x41, 0x2e, 0x84, 0x80, 0x00, 0x00, 0x00, 0x00, 0x10, 0x62, 0x4d,
    0xd1, 0x06, 0x24, 0xdb, 0xfc, 0x0d, 0x1d, 0x61, 0x06, 0x24, 0xdb, 0xfc,
    0x0d, 0x2d, 0xc1, 0x06, 0x24, 0xdd, 0xfc, 0x0d, 0x30, 0x01, 0x06, 0x24,
    0xdd, 0x1c, 0x41, 0x2e, 0x84, 0x80, 0x04, 0x9b, 0xa5, 0xe3, 0x10, 0x62,
    0x4d, 0xd1, 0x06, 0x24, 0xdd, 0xfc, 0x0d, 0x1f, 0xa1, 0x06, 0x24, 0xdd,
    0xfc, 0x0d, 0x1f, 0xa1, 0x06, 0x25, 0xe5, 0xfc, 0x0d, 0x1f, 0xa1, 0x06,
    0x25, 0xe5, 0x87, 0x41, 0x2e, 0x84, 0x80, 0x09, 0x37, 0x4b, 0xc7, 0xe8,
    0x5a, 0x34, 0x57, 0xcf, 0x33, 0x3c, 0x39, 0x74, 0x8c, 0x7e, 0xf9, 0xdb,
    0x4c, 0x18, 0xb4, 0x9c, 0x42, 0x99, 0x38, 0xf2, 0xb3, 0xe3, 0xc7, 0x6b,
    0xe1, 0x79, 0xf6, 0xb4, 0x24, 0x00, 0x62, 0x4d, 0xd2, 0xf0,
};
const uint64_t kJavaDoubleSmooth25Bits[] = {
    0x412e848000000000ULL, 0x412e84800083126fULL, 0x412e8480010624ddULL,
    0x412e84800189374cULL, 0x412e8480020c49baULL, 0x412e8480028f5c29ULL,
    0x412e848003126e98ULL, 0x412e848003958106ULL, 0x412e848004189375ULL,
    0x412e8480049ba5e3ULL, 0x412e8480051eb852ULL, 0x412e848005a1cac1ULL,
    0x412e84800624dd2fULL, 0x412e848006a7ef9eULL, 0x412e8480072b020cULL,
    0x412e848007ae147bULL, 0x412e8480083126e9ULL, 0x412e848008b43958ULL,
    0x412e848009374bc7ULL, 0x412e848009ba5e35ULL, 0x412e84800a3d70a4ULL,
    0x412e84800ac08312ULL, 0x412e84800b439581ULL, 0x412e84800bc6a7f0ULL,
    0x412e84800c49ba5eULL,
};

float FloatFromBits(uint32_t bits) {
    float value;
    std::memcpy(&value, &bits, sizeof(value));
    return value;
}

double DoubleFromBits(uint64_t bits) {
    double value;
    std::memcpy(&value, &bits, sizeof(value));
    return value;
}

template <typename T, size_t N>
std::vector<T> ToVector(const T (&values)[N]) {
    return std::vector<T>(values, values + N);
}

// The fixture must be what the C++ encoder emits for the same values;
// otherwise the bytes and the expected values describe different streams.
template <typename T, typename EncoderT>
void ExpectEncoderMatchesJava(const std::vector<T>& values,
                              const uint8_t* expected, size_t expected_len) {
    ByteStream stream(1024, MOD_ENCODER_OBJ);
    EncoderT encoder;
    for (size_t i = 0; i < values.size(); ++i) {
        ASSERT_EQ(E_OK, encoder.encode(values[i], stream));
    }
    ASSERT_EQ(E_OK, encoder.flush(stream));
    std::vector<uint8_t> bytes = CopyStreamBytes(stream);
    ASSERT_EQ(expected_len, bytes.size());
    ASSERT_EQ(0, std::memcmp(expected, bytes.data(), expected_len));
}

template <typename DecoderT>
class CountingBlockSprintzDecoder : public DecoderT {
   public:
    int decode_block_calls = 0;
    int try_skip_block_calls = 0;
    int try_skip_block_successes = 0;
    using DecoderT::scan_bounded_var_uint;

   protected:
    int decode_block(common::ByteStream& input) override {
        ++decode_block_calls;
        return DecoderT::decode_block(input);
    }

    bool try_skip_block(common::ByteStream& in) override {
        ++try_skip_block_calls;
        const bool bypassed = DecoderT::try_skip_block(in);
        if (bypassed) {
            ++try_skip_block_successes;
        }
        return bypassed;
    }
};

// Decode Java bytes three ways: read_exact (batch plus scalar handoff), a
// pure per-value drain, and a batch drain with block-splitting capacities.
template <typename T, typename DecoderT>
void CheckJavaGolden(const uint8_t* bytes, size_t len, const T* expected,
                     int count) {
    {
        ByteStream in(1024, MOD_ENCODER_OBJ);
        in.write_buf(reinterpret_cast<const char*>(bytes),
                     static_cast<uint32_t>(len));
        DecoderT decoder;
        std::vector<T> out(static_cast<size_t>(count > 0 ? count : 1));
        ASSERT_EQ(E_OK, ReadExact(decoder, out.data(), count, in));
        for (int i = 0; i < count; ++i) {
            ExpectSameBits(expected[i], out[static_cast<size_t>(i)],
                           "java golden, read_exact");
        }
        ASSERT_LE(in.remaining_size(), 8u);
    }

    {
        ByteStream ref_in(16, MOD_ENCODER_OBJ);
        ByteStream fast_in(16, MOD_ENCODER_OBJ);
        ref_in.write_buf(reinterpret_cast<const char*>(bytes),
                         static_cast<uint32_t>(len));
        fast_in.write_buf(reinterpret_cast<const char*>(bytes),
                          static_cast<uint32_t>(len));
        CheckSkipStreams<T, DecoderT>(ref_in, fast_in, {0, 1, 7, 8, 9, 129});

        std::vector<uint8_t> wrapped_bytes(bytes, bytes + len);
        ByteStream ref_wrapped;
        ByteStream fast_wrapped;
        ref_wrapped.wrap_from(
            reinterpret_cast<const char*>(wrapped_bytes.data()),
            static_cast<int32_t>(wrapped_bytes.size()));
        fast_wrapped.wrap_from(
            reinterpret_cast<const char*>(wrapped_bytes.data()),
            static_cast<int32_t>(wrapped_bytes.size()));
        CheckSkipStreams<T, DecoderT>(ref_wrapped, fast_wrapped,
                                      {0, 1, 7, 8, 9, 129});

        ByteStream ref_s9;
        ByteStream fast_s9;
        ref_s9.wrap_from(reinterpret_cast<const char*>(wrapped_bytes.data()),
                         static_cast<int32_t>(wrapped_bytes.size()));
        fast_s9.wrap_from(reinterpret_cast<const char*>(wrapped_bytes.data()),
                          static_cast<int32_t>(wrapped_bytes.size()));
        DecoderT ref_dec;
        CountingBlockSprintzDecoder<DecoderT> fast_dec;
        int ref_skipped = -1;
        int fast_skipped = -1;
        ASSERT_EQ(E_OK, ReferenceSkip(ref_dec, 9, ref_skipped, ref_s9));
        ASSERT_EQ(E_OK, Skip(fast_dec, 9, fast_skipped, fast_s9));
        ASSERT_EQ(ref_skipped, fast_skipped);
        ASSERT_GT(fast_dec.try_skip_block_successes, 0);
        ASSERT_EQ(ref_s9.remaining_size(), fast_s9.remaining_size());
        while (ref_dec.has_remaining(ref_s9)) {
            ASSERT_TRUE(fast_dec.has_remaining(fast_s9));
            T ref_value = T();
            T fast_value = T();
            ASSERT_EQ(E_OK, ReadOne(ref_dec, ref_value, ref_s9));
            ASSERT_EQ(E_OK, ReadOne(fast_dec, fast_value, fast_s9));
            ExpectSameBits(ref_value, fast_value,
                           "java golden, scalar after wrapped skip 9");
        }
        ASSERT_FALSE(fast_dec.has_remaining(fast_s9));
    }

    ByteStream ref_in(1024, MOD_ENCODER_OBJ);
    ByteStream bat_in(1024, MOD_ENCODER_OBJ);
    ref_in.write_buf(reinterpret_cast<const char*>(bytes),
                     static_cast<uint32_t>(len));
    bat_in.write_buf(reinterpret_cast<const char*>(bytes),
                     static_cast<uint32_t>(len));

    std::vector<T> ref_values;
    DecoderT ref_decoder;
    T one = T();
    while (ref_decoder.has_remaining(ref_in)) {
        ASSERT_EQ(E_OK, ReadOne(ref_decoder, one, ref_in));
        ref_values.push_back(one);
    }

    std::vector<T> batch_values;
    DecoderT bat_decoder;
    const int capacities[] = {1, 3, 7, 9, 5, 129};
    std::vector<T> buffer(129);
    int round = 0;
    while (bat_decoder.has_remaining(bat_in)) {
        int actual = 0;
        const int capacity = capacities[round++ % 6];
        ASSERT_EQ(E_OK, ReadBatch(bat_decoder, buffer.data(), capacity, actual,
                                  bat_in));
        if (actual <= 0) {
            break;
        }
        batch_values.insert(batch_values.end(), buffer.begin(),
                            buffer.begin() + actual);
    }

    ASSERT_EQ(ref_in.remaining_size(), bat_in.remaining_size());
    ASSERT_EQ(ref_values.size(), batch_values.size());
    // Every fixture ends in a short block, so a drain returns every value.
    ASSERT_EQ(static_cast<size_t>(count), ref_values.size());
    for (size_t i = 0; i < ref_values.size(); ++i) {
        ExpectSameBits(expected[i], ref_values[i], "java golden, per-value");
        ExpectSameBits(expected[i], batch_values[i], "java golden, batch");
    }
}

TEST_F(SprintzCodecTest, JavaGoldenInt32) {
    std::vector<int32_t> smooth = ToVector(kJavaInt32Smooth13Values);
    ExpectEncoderMatchesJava<int32_t, Int32SprintzEncoder>(
        smooth, kJavaInt32Smooth13Bytes, sizeof(kJavaInt32Smooth13Bytes));
    CheckJavaGolden<int32_t, Int32SprintzDecoder>(
        kJavaInt32Smooth13Bytes, sizeof(kJavaInt32Smooth13Bytes),
        kJavaInt32Smooth13Values, static_cast<int>(smooth.size()));

    std::vector<int32_t> constant = ToVector(kJavaInt32Constant12Values);
    ExpectEncoderMatchesJava<int32_t, Int32SprintzEncoder>(
        constant, kJavaInt32Constant12Bytes, sizeof(kJavaInt32Constant12Bytes));
    CheckJavaGolden<int32_t, Int32SprintzDecoder>(
        kJavaInt32Constant12Bytes, sizeof(kJavaInt32Constant12Bytes),
        kJavaInt32Constant12Values, static_cast<int>(constant.size()));

    std::vector<int32_t> group = ToVector(kJavaInt32GroupFlush140Values);
    ExpectEncoderMatchesJava<int32_t, Int32SprintzEncoder>(
        group, kJavaInt32GroupFlush140Bytes,
        sizeof(kJavaInt32GroupFlush140Bytes));
    CheckJavaGolden<int32_t, Int32SprintzDecoder>(
        kJavaInt32GroupFlush140Bytes, sizeof(kJavaInt32GroupFlush140Bytes),
        kJavaInt32GroupFlush140Values, static_cast<int>(group.size()));
}

TEST_F(SprintzCodecTest, JavaGoldenInt64) {
    std::vector<int64_t> values = ToVector(kJavaInt64Timestamps17Values);
    ExpectEncoderMatchesJava<int64_t, Int64SprintzEncoder>(
        values, kJavaInt64Timestamps17Bytes,
        sizeof(kJavaInt64Timestamps17Bytes));
    CheckJavaGolden<int64_t, Int64SprintzDecoder>(
        kJavaInt64Timestamps17Bytes, sizeof(kJavaInt64Timestamps17Bytes),
        kJavaInt64Timestamps17Values, static_cast<int>(values.size()));
}

// Full-range residuals, including the INT_MIN/INT64_MIN residual that the
// encoder maps to the 0xFF..FF sentinel, must produce identical bytes in
// Java and C++ and decode in the other language's implementation.
TEST_F(SprintzCodecTest, JavaGoldenInt32Extremes) {
    std::vector<int32_t> values = ToVector(kJavaInt32Extremes12Values);
    ExpectEncoderMatchesJava<int32_t, Int32SprintzEncoder>(
        values, kJavaInt32Extremes12Bytes, sizeof(kJavaInt32Extremes12Bytes));
    CheckJavaGolden<int32_t, Int32SprintzDecoder>(
        kJavaInt32Extremes12Bytes, sizeof(kJavaInt32Extremes12Bytes),
        kJavaInt32Extremes12Values, static_cast<int>(values.size()));
}

TEST_F(SprintzCodecTest, JavaGoldenInt64Extremes) {
    std::vector<int64_t> values = ToVector(kJavaInt64Extremes12Values);
    ExpectEncoderMatchesJava<int64_t, Int64SprintzEncoder>(
        values, kJavaInt64Extremes12Bytes, sizeof(kJavaInt64Extremes12Bytes));
    CheckJavaGolden<int64_t, Int64SprintzDecoder>(
        kJavaInt64Extremes12Bytes, sizeof(kJavaInt64Extremes12Bytes),
        kJavaInt64Extremes12Values, static_cast<int>(values.size()));
}

TEST_F(SprintzCodecTest, JavaGoldenInt32WideRange) {
    std::vector<int32_t> values = ToVector(kJavaInt32WideRange17Values);
    ExpectEncoderMatchesJava<int32_t, Int32SprintzEncoder>(
        values, kJavaInt32WideRange17Bytes, sizeof(kJavaInt32WideRange17Bytes));
    CheckJavaGolden<int32_t, Int32SprintzDecoder>(
        kJavaInt32WideRange17Bytes, sizeof(kJavaInt32WideRange17Bytes),
        kJavaInt32WideRange17Values, static_cast<int>(values.size()));
}

TEST_F(SprintzCodecTest, JavaGoldenInt64WideRange) {
    std::vector<int64_t> values = ToVector(kJavaInt64WideRange17Values);
    ExpectEncoderMatchesJava<int64_t, Int64SprintzEncoder>(
        values, kJavaInt64WideRange17Bytes, sizeof(kJavaInt64WideRange17Bytes));
    CheckJavaGolden<int64_t, Int64SprintzDecoder>(
        kJavaInt64WideRange17Bytes, sizeof(kJavaInt64WideRange17Bytes),
        kJavaInt64WideRange17Values, static_cast<int>(values.size()));
}

TEST_F(SprintzCodecTest, JavaGoldenFloat) {
    std::vector<float> values;
    for (size_t i = 0; i < sizeof(kJavaFloatSmooth12Bits) / sizeof(uint32_t);
         ++i) {
        values.push_back(FloatFromBits(kJavaFloatSmooth12Bits[i]));
    }
    ExpectEncoderMatchesJava<float, FloatSprintzEncoder>(
        values, kJavaFloatSmooth12Bytes, sizeof(kJavaFloatSmooth12Bytes));
    CheckJavaGolden<float, FloatSprintzDecoder>(
        kJavaFloatSmooth12Bytes, sizeof(kJavaFloatSmooth12Bytes), values.data(),
        static_cast<int>(values.size()));
}

TEST_F(SprintzCodecTest, JavaGoldenDouble) {
    std::vector<double> values;
    for (size_t i = 0; i < sizeof(kJavaDoubleSmooth25Bits) / sizeof(uint64_t);
         ++i) {
        values.push_back(DoubleFromBits(kJavaDoubleSmooth25Bits[i]));
    }
    ExpectEncoderMatchesJava<double, DoubleSprintzEncoder>(
        values, kJavaDoubleSmooth25Bytes, sizeof(kJavaDoubleSmooth25Bytes));
    CheckJavaGolden<double, DoubleSprintzDecoder>(
        kJavaDoubleSmooth25Bytes, sizeof(kJavaDoubleSmooth25Bytes),
        values.data(), static_cast<int>(values.size()));
}

// Builds a Sprintz page whose first byte is a special-block header claiming
// `claimed_size` values, followed by the RLE/Gorilla payload that a malformed
// file uses to satisfy every claimed entry.
void BuildSpecialBlockPage(int claimed_size, ByteStream& payload,
                           ByteStream& page) {
    uint8_t header = static_cast<uint8_t>(0x80 | claimed_size);
    ASSERT_EQ(page.write_buf(&header, 1), E_OK);
    ASSERT_EQ(merge_byte_stream(page, payload, false), E_OK);
}

// A malformed special-block header may claim any count in 0..127, but
// current_buffer_ only holds block_size_ + 1 values and encoders only write
// 1..block_size. The decoder must reject such a block instead of writing past
// the buffer.
TEST_F(SprintzCodecTest, Int32SpecialBlockOversizedCountIsRejected) {
    for (int claimed : {0, 9, 127}) {
        SCOPED_TRACE(::testing::Message() << "claimed=" << claimed);
        ByteStream payload(1024, MOD_ENCODER_OBJ);
        Int32RleEncoder encoder;
        for (int i = 0; i < claimed; ++i) {
            ASSERT_EQ(encoder.encode(1000 + i, payload), E_OK);
        }
        ASSERT_EQ(encoder.flush(payload), E_OK);
        ByteStream page(4096, MOD_DECODER_OBJ);
        BuildSpecialBlockPage(claimed, payload, page);

        Int32SprintzDecoder decoder;
        int32_t value = 0;
        EXPECT_EQ(decoder.read_int32(value, page), common::E_TSFILE_CORRUPTED);
    }
}

TEST_F(SprintzCodecTest, Int64SpecialBlockOversizedCountIsRejected) {
    for (int claimed : {0, 9, 127}) {
        SCOPED_TRACE(::testing::Message() << "claimed=" << claimed);
        ByteStream payload(1024, MOD_ENCODER_OBJ);
        Int64RleEncoder encoder;
        for (int i = 0; i < claimed; ++i) {
            ASSERT_EQ(
                encoder.encode(static_cast<int64_t>(1) << 40 | i, payload),
                E_OK);
        }
        ASSERT_EQ(encoder.flush(payload), E_OK);
        ByteStream page(4096, MOD_DECODER_OBJ);
        BuildSpecialBlockPage(claimed, payload, page);

        Int64SprintzDecoder decoder;
        int64_t value = 0;
        EXPECT_EQ(decoder.read_int64(value, page), common::E_TSFILE_CORRUPTED);
    }
}

TEST_F(SprintzCodecTest, FloatSpecialBlockOversizedCountIsRejected) {
    for (int claimed : {0, 9, 127}) {
        SCOPED_TRACE(::testing::Message() << "claimed=" << claimed);
        ByteStream payload(1024, MOD_ENCODER_OBJ);
        FloatGorillaEncoder encoder;
        for (int i = 0; i < claimed; ++i) {
            ASSERT_EQ(encoder.encode(1000.25f + i, payload), E_OK);
        }
        ASSERT_EQ(encoder.flush(payload), E_OK);
        ByteStream page(4096, MOD_DECODER_OBJ);
        BuildSpecialBlockPage(claimed, payload, page);

        FloatSprintzDecoder decoder;
        float value = 0;
        EXPECT_EQ(decoder.read_float(value, page), common::E_TSFILE_CORRUPTED);
    }
}

TEST_F(SprintzCodecTest, DoubleSpecialBlockOversizedCountIsRejected) {
    for (int claimed : {0, 9, 127}) {
        SCOPED_TRACE(::testing::Message() << "claimed=" << claimed);
        ByteStream payload(1024, MOD_ENCODER_OBJ);
        DoubleGorillaEncoder encoder;
        for (int i = 0; i < claimed; ++i) {
            ASSERT_EQ(encoder.encode(1000.25 + i, payload), E_OK);
        }
        ASSERT_EQ(encoder.flush(payload), E_OK);
        ByteStream page(4096, MOD_DECODER_OBJ);
        BuildSpecialBlockPage(claimed, payload, page);

        DoubleSprintzDecoder decoder;
        double value = 0;
        EXPECT_EQ(decoder.read_double(value, page), common::E_TSFILE_CORRUPTED);
    }
}

// Eight values is the largest special block an encoder writes; it must keep
// decoding after the count validation above.
TEST_F(SprintzCodecTest, Int32SpecialBlockAtCapacityStillDecodes) {
    Int32SprintzEncoder encoder;
    ByteStream stream(128, MOD_ENCODER_OBJ);
    for (int i = 0; i < 8; ++i) {
        ASSERT_EQ(encoder.encode(i * 7, stream), E_OK);
    }
    ASSERT_EQ(encoder.flush(stream), E_OK);

    Int32SprintzDecoder decoder;
    for (int i = 0; i < 8; ++i) {
        int32_t actual = 0;
        ASSERT_TRUE(decoder.has_remaining(stream));
        ASSERT_EQ(decoder.read_int32(actual, stream), E_OK);
        ASSERT_EQ(actual, i * 7);
    }
    ASSERT_FALSE(decoder.has_remaining(stream));
}

// Wide-range values make consecutive residuals jump across the whole integer
// range, exercising the residual subtraction and ZigZag overflow paths that
// small or fixed-extreme data never reach. These must round-trip losslessly.
TEST_F(SprintzCodecTest, Int32WideRangeRoundTrip) {
    std::vector<int32_t> values;
    for (int r = 0; r < 1000; ++r) {
        values.push_back(
            static_cast<int32_t>(static_cast<uint32_t>(r) * 2654435761u));
    }

    Int32SprintzEncoder encoder;
    ByteStream stream(8192, MOD_ENCODER_OBJ);
    for (int32_t v : values) {
        ASSERT_EQ(encoder.encode(v, stream), E_OK);
    }
    ASSERT_EQ(encoder.flush(stream), E_OK);

    Int32SprintzDecoder decoder;
    for (size_t i = 0; i < values.size(); ++i) {
        int32_t actual = 0;
        ASSERT_TRUE(decoder.has_remaining(stream)) << "i=" << i;
        ASSERT_EQ(decoder.read_int32(actual, stream), E_OK);
        ASSERT_EQ(actual, values[i]) << "i=" << i;
    }
    ASSERT_FALSE(decoder.has_remaining(stream));
}

TEST_F(SprintzCodecTest, Int64WideRangeRoundTrip) {
    std::vector<int64_t> values;
    for (int r = 0; r < 1000; ++r) {
        values.push_back(static_cast<int64_t>(static_cast<uint64_t>(r) *
                                              0x9E3779B97F4A7C15ull));
    }

    Int64SprintzEncoder encoder;
    ByteStream stream(16384, MOD_ENCODER_OBJ);
    for (int64_t v : values) {
        ASSERT_EQ(encoder.encode(v, stream), E_OK);
    }
    ASSERT_EQ(encoder.flush(stream), E_OK);

    Int64SprintzDecoder decoder;
    for (size_t i = 0; i < values.size(); ++i) {
        int64_t actual = 0;
        ASSERT_TRUE(decoder.has_remaining(stream)) << "i=" << i;
        ASSERT_EQ(decoder.read_int64(actual, stream), E_OK);
        ASSERT_EQ(actual, values[i]) << "i=" << i;
    }
    ASSERT_FALSE(decoder.has_remaining(stream));
}

// With the "delta" predictor, 0 -> INT32_MIN produces a residual of exactly
// INT32_MIN, whose classic ZigZag overflows to 2^32 (33 bits). The encoder
// maps it to the 0xFFFFFFFF sentinel; the decoder must recover INT32_MIN.
TEST_F(SprintzCodecTest, Int32DeltaIntMinResidual) {
    std::vector<int32_t> values = {0, INT32_MIN, 1, 2, 3, 4, 5, 6, 7};

    Int32SprintzEncoder encoder;
    encoder.set_predict_method("delta");
    ByteStream stream(512, MOD_ENCODER_OBJ);
    for (int32_t v : values) {
        ASSERT_EQ(encoder.encode(v, stream), E_OK);
    }
    ASSERT_EQ(encoder.flush(stream), E_OK);

    Int32SprintzDecoder decoder;
    decoder.set_predict_method("delta");
    // read_exact must consume the entire block, including its ninth value.
    std::vector<int32_t> out(values.size());
    ASSERT_EQ(
        ReadExact(decoder, out.data(), static_cast<int>(values.size()), stream),
        E_OK);
    for (size_t i = 0; i < values.size(); ++i) {
        ASSERT_EQ(values[i], out[i]) << "i=" << i;
    }
}

// INT64 analog of Int32DeltaIntMinResidual.
TEST_F(SprintzCodecTest, Int64DeltaIntMinResidual) {
    std::vector<int64_t> values = {0, INT64_MIN, 1, 2, 3, 4, 5, 6, 7};

    Int64SprintzEncoder encoder;
    encoder.set_predict_method("delta");
    ByteStream stream(512, MOD_ENCODER_OBJ);
    for (int64_t v : values) {
        ASSERT_EQ(encoder.encode(v, stream), E_OK);
    }
    ASSERT_EQ(encoder.flush(stream), E_OK);

    Int64SprintzDecoder decoder;
    decoder.set_predict_method("delta");
    // read_exact consumes the whole lone full block (see
    // Int32DeltaIntMinResidual).
    std::vector<int64_t> out(values.size());
    ASSERT_EQ(
        ReadExact(decoder, out.data(), static_cast<int>(values.size()), stream),
        E_OK);
    for (size_t i = 0; i < values.size(); ++i) {
        ASSERT_EQ(values[i], out[i]) << "i=" << i;
    }
}

// The default "fire" predictor is reset at each block start, so its first
// prediction is the previous value: 0 -> INT32_MIN is again an INT32_MIN
// residual, exercising the sentinel through the fire path rather than delta.
TEST_F(SprintzCodecTest, Int32FireIntMinResidual) {
    std::vector<int32_t> values = {0, INT32_MIN, 1, 2, 3, 4, 5, 6, 7, 42};

    Int32SprintzEncoder encoder;  // default "fire"
    ByteStream stream(512, MOD_ENCODER_OBJ);
    for (int32_t v : values) {
        ASSERT_EQ(encoder.encode(v, stream), E_OK);
    }
    ASSERT_EQ(encoder.flush(stream), E_OK);

    Int32SprintzDecoder decoder;  // default "fire"
    std::vector<int32_t> out(values.size());
    ASSERT_EQ(
        ReadExact(decoder, out.data(), static_cast<int>(values.size()), stream),
        E_OK);
    for (size_t i = 0; i < values.size(); ++i) {
        ASSERT_EQ(values[i], out[i]) << "i=" << i;
    }
}

// INT64 analog of Int32FireIntMinResidual.
TEST_F(SprintzCodecTest, Int64FireIntMinResidual) {
    std::vector<int64_t> values = {0, INT64_MIN, 1, 2, 3, 4, 5, 6, 7, 42};

    Int64SprintzEncoder encoder;  // default "fire"
    ByteStream stream(512, MOD_ENCODER_OBJ);
    for (int64_t v : values) {
        ASSERT_EQ(encoder.encode(v, stream), E_OK);
    }
    ASSERT_EQ(encoder.flush(stream), E_OK);

    Int64SprintzDecoder decoder;  // default "fire"
    std::vector<int64_t> out(values.size());
    ASSERT_EQ(
        ReadExact(decoder, out.data(), static_cast<int>(values.size()), stream),
        E_OK);
    for (size_t i = 0; i < values.size(); ++i) {
        ASSERT_EQ(values[i], out[i]) << "i=" << i;
    }
}

TEST_F(SprintzCodecTest, FloatSignChangeInPackedBlock) {
    const float largest = std::numeric_limits<float>::max();
    const float smallest = std::numeric_limits<float>::denorm_min();
    // The first two values of the second packed block differ only in sign.
    const std::vector<float> values = {
        -4.5f, -3.5f, -2.5f,    -1.5f,   0.5f,      1.5f,     2.5f,  3.5f, 4.5f,
        -1,    1,     -largest, largest, -smallest, smallest, -0.0f, 0.0f, 0.0f,
    };
    for (const char* method : {"fire", "delta"}) {
        FloatSprintzEncoder encoder;
        encoder.set_predict_method(method);
        ByteStream stream(512, MOD_ENCODER_OBJ);
        for (float v : values) {
            ASSERT_EQ(encoder.encode(v, stream), E_OK);
        }
        ASSERT_EQ(encoder.flush(stream), E_OK);

        FloatSprintzDecoder decoder;
        decoder.set_predict_method(method);
        std::vector<float> out(values.size());
        ASSERT_EQ(ReadExact(decoder, out.data(),
                            static_cast<int>(values.size()), stream),
                  E_OK);
        for (size_t i = 0; i < values.size(); ++i) {
            ASSERT_EQ(float_to_int(values[i]), float_to_int(out[i]))
                << method << " i=" << i;
        }
    }
}

TEST_F(SprintzCodecTest, DoubleSignChangeInPackedBlock) {
    const double largest = std::numeric_limits<double>::max();
    const double smallest = std::numeric_limits<double>::denorm_min();
    // The first two values of the second packed block differ only in sign.
    const std::vector<double> values = {
        -4.5, -3.5, -2.5,     -1.5,    0.5,       1.5,      2.5,  3.5, 4.5,
        -1,   1,    -largest, largest, -smallest, smallest, -0.0, 0.0, 0.0,
    };
    for (const char* method : {"fire", "delta"}) {
        DoubleSprintzEncoder encoder;
        encoder.set_predict_method(method);
        ByteStream stream(512, MOD_ENCODER_OBJ);
        for (double v : values) {
            ASSERT_EQ(encoder.encode(v, stream), E_OK);
        }
        ASSERT_EQ(encoder.flush(stream), E_OK);

        DoubleSprintzDecoder decoder;
        decoder.set_predict_method(method);
        std::vector<double> out(values.size());
        ASSERT_EQ(ReadExact(decoder, out.data(),
                            static_cast<int>(values.size()), stream),
                  E_OK);
        for (size_t i = 0; i < values.size(); ++i) {
            ASSERT_EQ(double_to_long(values[i]), double_to_long(out[i]))
                << method << " i=" << i;
        }
    }
}

template <typename T>
void CheckMaxSignedCode() {
    const std::vector<T> values = {0, 2, 2, 2, 2, 2, 2, 2, 2};
    ByteStream stream(128, MOD_ENCODER_OBJ);
    ASSERT_NO_FATAL_FAILURE(EncodeAll(values, stream));
    const auto bytes = CopyStreamBytes(stream);
    const size_t width = sizeof(T) * 8 - 1;
    ASSERT_EQ(1 + sizeof(T) + width, bytes.size());
    ASSERT_EQ(width, bytes[0]);
    // The first code consists of 31 or 63 one bits. The next code is zero.
    for (size_t i = 0; i < sizeof(T) - 1; ++i) {
        ASSERT_EQ(0xff, bytes[1 + sizeof(T) + i]);
    }
    ASSERT_EQ(0xfe, bytes[2 * sizeof(T)]);

    typename SprintzTypes<T>::Decoder decoder;
    T out[9];
    ASSERT_EQ(E_OK, ReadExact(decoder, out, 9, stream));
    for (size_t i = 0; i < values.size(); ++i) {
        ExpectSameBits(values[i], out[i], "maximum signed code");
    }
}

TEST_F(SprintzCodecTest, FloatMaxSignedCode) { CheckMaxSignedCode<float>(); }

TEST_F(SprintzCodecTest, DoubleMaxSignedCode) { CheckMaxSignedCode<double>(); }

template <typename T, typename UInt>
void CheckNaNBase(T base, UInt raw_bits) {
    const std::vector<T> values = {base, 2, 1, -3, 4, 2, -1, 0, 2};
    for (const char* method : {"fire", "delta"}) {
        SCOPED_TRACE(method);
        typename SprintzTypes<T>::Encoder encoder;
        encoder.set_predict_method(method);
        ByteStream stream(128, MOD_ENCODER_OBJ);
        for (T value : values) {
            ASSERT_EQ(E_OK, encoder.encode(value, stream));
        }
        ASSERT_EQ(E_OK, encoder.flush(stream));
        auto bytes = CopyStreamBytes(stream);
        ASSERT_GT(bytes.size(), 1 + sizeof(T));
        // Check the C++ header, then substitute the raw base used by Java.
        for (bool raw_header : {false, true}) {
            if (raw_header) {
                for (size_t i = 0; i < sizeof(T); ++i) {
                    bytes[sizeof(T) - i] =
                        static_cast<uint8_t>(raw_bits >> (8 * i));
                }
            }
            ByteStream input;
            input.wrap_from(reinterpret_cast<char*>(bytes.data()),
                            bytes.size());
            typename SprintzTypes<T>::Decoder decoder;
            decoder.set_predict_method(method);
            T out[9];
            ASSERT_EQ(E_OK, ReadExact(decoder, out, 9, input));
            ExpectSameBits(
                raw_header ? base : std::numeric_limits<T>::quiet_NaN(), out[0],
                "block base");
            for (size_t i = 1; i < values.size(); ++i) {
                ExpectSameBits(values[i], out[i], "value after NaN base");
            }
        }
    }
}

TEST_F(SprintzCodecTest, FloatNaNBase) {
    for (uint32_t bits : {0xffc00000U, 0x7fc00001U}) {
        CheckNaNBase(int_to_float(static_cast<int32_t>(bits)), bits);
    }
}

TEST_F(SprintzCodecTest, DoubleNaNBase) {
    for (uint64_t bits :
         {UINT64_C(0xfff8000000000000), UINT64_C(0x7ff8000000000001)}) {
        CheckNaNBase(long_to_double(static_cast<int64_t>(bits)), bits);
    }
}

template <typename T>
void CheckFullBlockSkipBypassesDecodeBlock() {
    typedef typename SprintzTypes<T>::Encoder Encoder;
    typedef typename SprintzTypes<T>::Decoder Decoder;

    const ValueSets<T> sets = MakeValueSets<T>(145, 41);
    for (const char* method : {"fire", "delta"}) {
        SCOPED_TRACE(method);
        ByteStream encoded(4096, MOD_ENCODER_OBJ);
        Encoder encoder;
        encoder.set_predict_method(method);
        for (T v : sets.smooth) {
            ASSERT_EQ(E_OK, encoder.encode(v, encoded));
        }
        ASSERT_EQ(E_OK, encoder.flush(encoded));
        std::vector<uint8_t> bytes = CopyStreamBytes(encoded);

        // Wrapped stream from block boundary: skipping 129 values bypasses
        // 14 full blocks (126 values) and only calls decode_block() once for
        // the 15th block (values 126..134).
        ByteStream wrapped_boundary;
        wrapped_boundary.wrap_from(reinterpret_cast<const char*>(bytes.data()),
                                   static_cast<int32_t>(bytes.size()));
        CountingBlockSprintzDecoder<Decoder> fast_boundary;
        fast_boundary.set_predict_method(method);
        int skipped = -1;
        ASSERT_EQ(E_OK, Skip(fast_boundary, 129, skipped, wrapped_boundary));
        EXPECT_EQ(129, skipped);
        EXPECT_EQ(1, fast_boundary.decode_block_calls);
        T after_boundary = T();
        ASSERT_EQ(E_OK,
                  ReadOne(fast_boundary, after_boundary, wrapped_boundary));
        ExpectSameBits(sets.smooth[129], after_boundary,
                       "wrapped block-boundary skip");

        // Non-wrapped stream falls back to decode_block() for every block.
        ByteStream paged(16, MOD_ENCODER_OBJ);
        paged.write_buf(reinterpret_cast<const char*>(bytes.data()),
                        static_cast<uint32_t>(bytes.size()));
        CountingBlockSprintzDecoder<Decoder> paged_decoder;
        paged_decoder.set_predict_method(method);
        skipped = -1;
        ASSERT_EQ(E_OK, Skip(paged_decoder, 129, skipped, paged));
        EXPECT_EQ(129, skipped);
        EXPECT_EQ(15, paged_decoder.decode_block_calls);

        // Misaligned start: read 1 value (block 0), then skip 27 values
        // (8 left in block 0, 18 bypassed across blocks 1-2, 1 into block 3).
        ByteStream wrapped_misaligned;
        wrapped_misaligned.wrap_from(
            reinterpret_cast<const char*>(bytes.data()),
            static_cast<int32_t>(bytes.size()));
        CountingBlockSprintzDecoder<Decoder> fast_misaligned;
        fast_misaligned.set_predict_method(method);
        T first = T();
        ASSERT_EQ(E_OK, ReadOne(fast_misaligned, first, wrapped_misaligned));
        ExpectSameBits(sets.smooth[0], first, "misaligned start first value");
        EXPECT_EQ(1, fast_misaligned.decode_block_calls);
        skipped = -1;
        ASSERT_EQ(E_OK, Skip(fast_misaligned, 27, skipped, wrapped_misaligned));
        EXPECT_EQ(27, skipped);
        EXPECT_EQ(2, fast_misaligned.decode_block_calls);
        T after_misaligned = T();
        ASSERT_EQ(E_OK, ReadOne(fast_misaligned, after_misaligned,
                                wrapped_misaligned));
        ExpectSameBits(sets.smooth[28], after_misaligned,
                       "wrapped misaligned skip");
    }
}

TEST_F(SprintzCodecTest, Int32FullBlockSkipBypassesDecodeBlock) {
    CheckFullBlockSkipBypassesDecodeBlock<int32_t>();
}

TEST_F(SprintzCodecTest, Int64FullBlockSkipBypassesDecodeBlock) {
    CheckFullBlockSkipBypassesDecodeBlock<int64_t>();
}

TEST_F(SprintzCodecTest, FloatFullBlockSkipBypassesDecodeBlock) {
    CheckFullBlockSkipBypassesDecodeBlock<float>();
}

TEST_F(SprintzCodecTest, DoubleFullBlockSkipBypassesDecodeBlock) {
    CheckFullBlockSkipBypassesDecodeBlock<double>();
}

TEST_F(SprintzCodecTest, Int32SkipFullBlockFollowedByThreeByteConstantBlock) {
    ByteStream stream(256, MOD_ENCODER_OBJ);
    Int32SprintzEncoder encoder;
    // Block 1: 9 non-constant values.
    for (int i = 0; i < 9; ++i) {
        ASSERT_EQ(E_OK, encoder.encode(10 + i * 3, stream));
    }
    // Block 2: 9 constant values (7) with default FIRE predictor produces a
    // complete 3-byte block: bit_width=1 (0x01), 1-byte varint (0x07), and
    // 1 packed byte (0x00), matching kJavaInt32Constant12Bytes.
    for (int i = 0; i < 9; ++i) {
        ASSERT_EQ(E_OK, encoder.encode(7, stream));
    }
    ASSERT_EQ(E_OK, encoder.flush(stream));

    std::vector<uint8_t> all_bytes = CopyStreamBytes(stream);
    ASSERT_GT(all_bytes.size(), 3u);
    ASSERT_EQ(0x01u, all_bytes[all_bytes.size() - 3]);
    ASSERT_EQ(0x07u, all_bytes[all_bytes.size() - 2]);
    ASSERT_EQ(0x00u, all_bytes[all_bytes.size() - 1]);

    // skip_int32(9) bypasses block 1 cleanly, leaving the 3-byte constant block
    // untouched so read_int32() reads its first value (7).
    {
        ByteStream ref_in;
        ByteStream fast_in;
        ref_in.wrap_from(reinterpret_cast<const char*>(all_bytes.data()),
                         static_cast<int32_t>(all_bytes.size()));
        fast_in.wrap_from(reinterpret_cast<const char*>(all_bytes.data()),
                          static_cast<int32_t>(all_bytes.size()));
        Int32SprintzDecoder ref_decoder;
        CountingBlockSprintzDecoder<Int32SprintzDecoder> fast_decoder;
        int ref_skipped = -1;
        int fast_skipped = -1;
        ASSERT_EQ(E_OK,
                  ref_decoder.Decoder::skip_int32(9, ref_skipped, ref_in));
        ASSERT_EQ(E_OK, fast_decoder.skip_int32(9, fast_skipped, fast_in));
        EXPECT_EQ(9, fast_skipped);
        EXPECT_EQ(ref_skipped, fast_skipped);
        EXPECT_EQ(1, fast_decoder.try_skip_block_successes);
        EXPECT_EQ(0, fast_decoder.decode_block_calls);
        EXPECT_EQ(3u, fast_in.remaining_size());
        EXPECT_EQ(ref_in.remaining_size(), fast_in.remaining_size());

        int32_t next = 0;
        ASSERT_EQ(E_OK, fast_decoder.read_int32(next, fast_in));
        EXPECT_EQ(7, next);
    }

    // skip_exact_int32(9) leaves the same 3-byte constant block for reading.
    {
        ByteStream wrapped;
        wrapped.wrap_from(reinterpret_cast<const char*>(all_bytes.data()),
                          static_cast<int32_t>(all_bytes.size()));
        Int32SprintzDecoder decoder;
        ASSERT_EQ(E_OK, decoder.skip_exact_int32(9, wrapped));
        EXPECT_EQ(3u, wrapped.remaining_size());

        int32_t next = 0;
        ASSERT_EQ(E_OK, decoder.read_int32(next, wrapped));
        EXPECT_EQ(7, next);
    }
}

TEST_F(SprintzCodecTest, Int64SkipLoneFullBlock) {
    ByteStream stream(256, MOD_ENCODER_OBJ);
    Int64SprintzEncoder encoder;
    for (int i = 0; i < 9; ++i) {
        ASSERT_EQ(E_OK,
                  encoder.encode(static_cast<int64_t>(1000 + i * 7), stream));
    }
    ASSERT_EQ(E_OK, encoder.flush(stream));
    std::vector<uint8_t> bytes = CopyStreamBytes(stream);

    {
        ByteStream ref_in;
        ByteStream fast_in;
        ref_in.wrap_from(reinterpret_cast<const char*>(bytes.data()),
                         static_cast<int32_t>(bytes.size()));
        fast_in.wrap_from(reinterpret_cast<const char*>(bytes.data()),
                          static_cast<int32_t>(bytes.size()));
        Int64SprintzDecoder ref_decoder;
        CountingBlockSprintzDecoder<Int64SprintzDecoder> fast_decoder;
        int ref_skipped = -1;
        int fast_skipped = -1;
        ASSERT_EQ(E_OK,
                  ref_decoder.Decoder::skip_int64(9, ref_skipped, ref_in));
        ASSERT_EQ(E_OK, fast_decoder.skip_int64(9, fast_skipped, fast_in));
        EXPECT_EQ(9, fast_skipped);
        EXPECT_EQ(ref_skipped, fast_skipped);
        EXPECT_EQ(1, fast_decoder.try_skip_block_successes);
        EXPECT_EQ(0, fast_decoder.decode_block_calls);
        EXPECT_EQ(0u, fast_in.remaining_size());
        EXPECT_FALSE(fast_decoder.has_remaining(fast_in));
    }

    {
        ByteStream wrapped;
        wrapped.wrap_from(reinterpret_cast<const char*>(bytes.data()),
                          static_cast<int32_t>(bytes.size()));
        Int64SprintzDecoder decoder;
        ASSERT_EQ(E_OK, decoder.skip_exact_int64(9, wrapped));
        EXPECT_EQ(0u, wrapped.remaining_size());
        EXPECT_FALSE(decoder.has_remaining(wrapped));
    }
}

TEST_F(SprintzCodecTest, WrappedSkipValidatesHeaderVarIntAndPredictMethod) {
    // 1. Over-limit bit width falls back to decode_block() -> E_DECODE_ERR.
    {
        std::vector<uint8_t> bad_width(48, 0);
        bad_width[0] = 33;  // > 32 for INT32
        ByteStream ref_in;
        ByteStream fast_in;
        ref_in.wrap_from(reinterpret_cast<const char*>(bad_width.data()),
                         static_cast<int32_t>(bad_width.size()));
        fast_in.wrap_from(reinterpret_cast<const char*>(bad_width.data()),
                          static_cast<int32_t>(bad_width.size()));
        Int32SprintzDecoder ref_decoder;
        CountingBlockSprintzDecoder<Int32SprintzDecoder> fast_decoder;
        int ref_skipped = -1;
        int fast_skipped = -1;
        EXPECT_EQ(ref_decoder.Decoder::skip_int32(9, ref_skipped, ref_in),
                  common::E_DECODE_ERR);
        EXPECT_EQ(fast_decoder.skip_int32(9, fast_skipped, fast_in),
                  common::E_DECODE_ERR);
        EXPECT_EQ(1, fast_decoder.decode_block_calls);
    }

    // 2. Malformed INT32 VarInt (>5 continuation bytes) falls back and
    // propagates E_TSFILE_CORRUPTED.
    {
        std::vector<uint8_t> bad_varint(16, 0);
        bad_varint[0] = 0x01;
        bad_varint[1] = 0x80;
        bad_varint[2] = 0x80;
        bad_varint[3] = 0x80;
        bad_varint[4] = 0x80;
        bad_varint[5] = 0x80;
        ByteStream wrapped;
        wrapped.wrap_from(reinterpret_cast<const char*>(bad_varint.data()),
                          static_cast<int32_t>(bad_varint.size()));
        CountingBlockSprintzDecoder<Int32SprintzDecoder> decoder;
        int skipped = -1;
        EXPECT_EQ(common::E_TSFILE_CORRUPTED,
                  decoder.skip_int32(9, skipped, wrapped));
        EXPECT_EQ(1, decoder.decode_block_calls);
    }

    // 2b. Fifth-byte INT32 VarInt overflow (0x10..0x7F) must not bypass and
    // propagates E_TSFILE_CORRUPTED.
    {
        std::vector<uint8_t> ovf(16, 0);
        ovf[0] = 0x01;
        ovf[1] = 0x80;
        ovf[2] = 0x80;
        ovf[3] = 0x80;
        ovf[4] = 0x80;
        ovf[5] = 0x10;
        ByteStream wrapped;
        wrapped.wrap_from(reinterpret_cast<const char*>(ovf.data()),
                          static_cast<int32_t>(ovf.size()));
        CountingBlockSprintzDecoder<Int32SprintzDecoder> decoder;
        int skipped = -1;
        EXPECT_EQ(common::E_TSFILE_CORRUPTED,
                  decoder.skip_int32(9, skipped, wrapped));
        EXPECT_EQ(1, decoder.decode_block_calls);
    }

    // 2c. Valid 5-byte INT32 VarInt with 0x0F terminator bypasses the block
    // when the trailing bytes satisfy the integer tail check.
    {
        std::vector<int32_t> tail_values;
        for (int32_t i = 1; i <= 9; ++i) {
            tail_values.push_back((i % 2 == 0 ? -1 : 1) * i * 100000);
        }
        ByteStream tail_stream(64, MOD_ENCODER_OBJ);
        Int32SprintzEncoder tail_encoder;
        for (int32_t v : tail_values) {
            ASSERT_EQ(E_OK, tail_encoder.encode(v, tail_stream));
        }
        ASSERT_EQ(E_OK, tail_encoder.flush(tail_stream));
        std::vector<uint8_t> tail_bytes = CopyStreamBytes(tail_stream);
        ASSERT_GE(tail_bytes.size(), 5u);

        std::vector<uint8_t> vbuf = {0x01, 0x80, 0x80, 0x80, 0x80, 0x0F, 0x00};
        vbuf.insert(vbuf.end(), tail_bytes.begin(), tail_bytes.end());
        ByteStream ref_in;
        ByteStream fast_in;
        ref_in.wrap_from(reinterpret_cast<const char*>(vbuf.data()),
                         static_cast<int32_t>(vbuf.size()));
        fast_in.wrap_from(reinterpret_cast<const char*>(vbuf.data()),
                          static_cast<int32_t>(vbuf.size()));
        Int32SprintzDecoder ref_decoder;
        CountingBlockSprintzDecoder<Int32SprintzDecoder> fast_decoder;
        int ref_skipped = -1;
        int fast_skipped = -1;
        ASSERT_EQ(E_OK,
                  ref_decoder.Decoder::skip_int32(9, ref_skipped, ref_in));
        ASSERT_EQ(E_OK, fast_decoder.skip_int32(9, fast_skipped, fast_in));
        EXPECT_EQ(ref_skipped, fast_skipped);
        EXPECT_EQ(9, fast_skipped);
        EXPECT_EQ(1, fast_decoder.try_skip_block_successes);
        EXPECT_EQ(0, fast_decoder.decode_block_calls);
        EXPECT_EQ(ref_in.remaining_size(), fast_in.remaining_size());
        for (int32_t v : tail_values) {
            int32_t ref_val = 0;
            int32_t fast_val = 0;
            ASSERT_EQ(E_OK, ref_decoder.read_int32(ref_val, ref_in));
            ASSERT_EQ(E_OK, fast_decoder.read_int32(fast_val, fast_in));
            EXPECT_EQ(v, ref_val);
            EXPECT_EQ(ref_val, fast_val);
        }
    }

    // 2d. VarInt lengths 1..4 all terminate inside the 4-byte bit-mask scan,
    // while <4 unterminated bytes fall back cleanly.
    {
        std::vector<int32_t> tail_values;
        for (int32_t i = 1; i <= 9; ++i) {
            tail_values.push_back(i * 10);
        }
        ByteStream tail_stream(64, MOD_ENCODER_OBJ);
        Int32SprintzEncoder tail_encoder;
        for (int32_t v : tail_values) {
            ASSERT_EQ(E_OK, tail_encoder.encode(v, tail_stream));
        }
        ASSERT_EQ(E_OK, tail_encoder.flush(tail_stream));
        std::vector<uint8_t> tail_bytes = CopyStreamBytes(tail_stream);
        ASSERT_GE(tail_bytes.size(), 5u);

        for (size_t varint_len = 1; varint_len <= 4; ++varint_len) {
            SCOPED_TRACE(varint_len);
            std::vector<uint8_t> vbuf;
            vbuf.push_back(0x01);  // bit_width = 1 (payload = 1 byte)
            for (size_t i = 0; i + 1 < varint_len; ++i) {
                vbuf.push_back(0x80);
            }
            vbuf.push_back(0x02);  // ZigZag(1)
            vbuf.push_back(0x00);  // 1-byte bit-packed payload
            vbuf.insert(vbuf.end(), tail_bytes.begin(), tail_bytes.end());

            ByteStream ref_in;
            ByteStream fast_in;
            ref_in.wrap_from(reinterpret_cast<const char*>(vbuf.data()),
                             static_cast<int32_t>(vbuf.size()));
            fast_in.wrap_from(reinterpret_cast<const char*>(vbuf.data()),
                              static_cast<int32_t>(vbuf.size()));
            Int32SprintzDecoder ref_decoder;
            CountingBlockSprintzDecoder<Int32SprintzDecoder> fast_decoder;
            int ref_skipped = -1;
            int fast_skipped = -1;
            ASSERT_EQ(E_OK,
                      ref_decoder.Decoder::skip_int32(9, ref_skipped, ref_in));
            ASSERT_EQ(E_OK, fast_decoder.skip_int32(9, fast_skipped, fast_in));
            EXPECT_EQ(ref_skipped, fast_skipped);
            EXPECT_EQ(1, fast_decoder.try_skip_block_successes);
            EXPECT_EQ(0, fast_decoder.decode_block_calls);
            EXPECT_EQ(ref_in.remaining_size(), fast_in.remaining_size());
        }

        // Unterminated 1..4-byte VarInts (>= min_block_bytes=1) fall back to
        // decode_block() and match base Decoder::skip_int32 error behavior.
        for (size_t trunc_len = 1; trunc_len <= 4; ++trunc_len) {
            SCOPED_TRACE(trunc_len);
            std::vector<uint8_t> tbuf(1 + trunc_len, 0x80);
            tbuf[0] = 0x01;
            ByteStream ref_in;
            ByteStream fast_in;
            ref_in.wrap_from(reinterpret_cast<const char*>(tbuf.data()),
                             static_cast<int32_t>(tbuf.size()));
            fast_in.wrap_from(reinterpret_cast<const char*>(tbuf.data()),
                              static_cast<int32_t>(tbuf.size()));
            Int32SprintzDecoder ref_decoder;
            CountingBlockSprintzDecoder<Int32SprintzDecoder> fast_decoder;
            int ref_skipped = -1;
            int fast_skipped = -1;
            const int ref_ret =
                ref_decoder.Decoder::skip_int32(9, ref_skipped, ref_in);
            EXPECT_NE(E_OK, ref_ret);
            EXPECT_EQ(ref_ret,
                      fast_decoder.skip_int32(9, fast_skipped, fast_in));
            EXPECT_EQ(0, fast_decoder.try_skip_block_successes);
            EXPECT_EQ(1, fast_decoder.decode_block_calls);
        }

        // Direct <4-byte scan_bounded_var_uint coverage (terminated & not).
        for (uint64_t len = 1; len <= 3; ++len) {
            std::vector<uint8_t> ok_buf(static_cast<size_t>(len), 0x80);
            ok_buf[static_cast<size_t>(len - 1)] = 0x02;
            uint64_t varint_len = 0;
            EXPECT_TRUE(
                CountingBlockSprintzDecoder<
                    Int32SprintzDecoder>::scan_bounded_var_uint(ok_buf.data(),
                                                                len,
                                                                varint_len));
            EXPECT_EQ(len, varint_len);

            std::vector<uint8_t> bad_buf(static_cast<size_t>(len), 0x80);
            varint_len = 0;
            EXPECT_FALSE(
                CountingBlockSprintzDecoder<
                    Int32SprintzDecoder>::scan_bounded_var_uint(bad_buf.data(),
                                                                len,
                                                                varint_len));
        }
        uint64_t empty_len = 0;
        EXPECT_FALSE(CountingBlockSprintzDecoder<
                     Int32SprintzDecoder>::scan_bounded_var_uint(nullptr, 0,
                                                                 empty_len));
    }

    // 3. Unsupported prediction method falls back to decode_block() ->
    // E_DECODE_ERR.
    {
        ByteStream stream(128, MOD_ENCODER_OBJ);
        Int64SprintzEncoder encoder;
        for (int i = 0; i < 18; ++i) {
            ASSERT_EQ(E_OK, encoder.encode(static_cast<int64_t>(i), stream));
        }
        ASSERT_EQ(E_OK, encoder.flush(stream));
        std::vector<uint8_t> bytes = CopyStreamBytes(stream);

        ByteStream wrapped;
        wrapped.wrap_from(reinterpret_cast<const char*>(bytes.data()),
                          static_cast<int32_t>(bytes.size()));
        CountingBlockSprintzDecoder<Int64SprintzDecoder> decoder;
        decoder.set_predict_method("invalid");
        int skipped = -1;
        EXPECT_EQ(common::E_DECODE_ERR,
                  decoder.skip_int64(9, skipped, wrapped));
        EXPECT_EQ(1, decoder.decode_block_calls);
    }
}

// Integer values that mix small steps with full-range jumps and the type
// limits, so residuals and reconstructed values wrap around.
template <typename T>
T SchemeValue(std::mt19937_64& rng, T prev, std::false_type) {
    typedef typename std::make_unsigned<T>::type U;
    switch (rng() % 5) {
        case 0:
            return static_cast<T>(static_cast<U>(prev) + rng() % 9 - 4);
        case 1:
            return static_cast<T>(rng());
        case 2:
            return std::numeric_limits<T>::min();
        case 3:
            return std::numeric_limits<T>::max();
        default:
            return static_cast<T>(rng() % 5);
    }
}

// Finite floating-point values: small steps, arbitrary bit patterns, the
// extremes, denormals and both zeros.
template <typename T>
T SchemeValue(std::mt19937_64& rng, T prev, std::true_type) {
    switch (rng() % 5) {
        case 0:
            return prev + static_cast<T>(static_cast<int>(rng() % 21) - 10) *
                              static_cast<T>(0.01);
        case 1: {
            typename std::conditional<sizeof(T) == 4, uint32_t, uint64_t>::type
                bits = static_cast<decltype(bits)>(rng());
            T value;
            std::memcpy(&value, &bits, sizeof(value));
            return std::isfinite(value) ? value : static_cast<T>(1);
        }
        case 2:
            return -std::numeric_limits<T>::max();
        case 3:
            return std::numeric_limits<T>::denorm_min();
        default:
            return (rng() & 1) ? static_cast<T>(0) : -static_cast<T>(0);
    }
}

// Both predictors over many blocks and a short tail, read one block at a time
// and in batches: the reconstruction must reproduce every input bit pattern.
template <typename T>
void CheckSchemeRoundTrip() {
    for (const char* method : {"fire", "delta"}) {
        SCOPED_TRACE(method);
        std::mt19937_64 rng(2024);
        std::vector<T> values;
        T prev = 0;
        for (int i = 0; i < 8 * 40 + 3; ++i) {
            prev = SchemeValue<T>(rng, prev, std::is_floating_point<T>());
            values.push_back(prev);
        }

        ByteStream exact_in(512, MOD_ENCODER_OBJ);
        ByteStream batch_in(512, MOD_ENCODER_OBJ);
        for (ByteStream* stream : {&exact_in, &batch_in}) {
            typename SprintzTypes<T>::Encoder encoder;
            encoder.set_predict_method(method);
            for (size_t i = 0; i < values.size(); ++i) {
                ASSERT_EQ(E_OK, encoder.encode(values[i], *stream));
            }
            ASSERT_EQ(E_OK, encoder.flush(*stream));
        }

        typename SprintzTypes<T>::Decoder exact_decoder;
        exact_decoder.set_predict_method(method);
        std::vector<T> exact(values.size());
        ASSERT_EQ(E_OK, ReadExact(exact_decoder, exact.data(),
                                  static_cast<int>(exact.size()), exact_in));

        typename SprintzTypes<T>::Decoder batch_decoder;
        batch_decoder.set_predict_method(method);
        std::vector<T> batch;
        T buffer[5];
        while (batch_decoder.has_remaining(batch_in)) {
            int actual = 0;
            ASSERT_EQ(E_OK,
                      ReadBatch(batch_decoder, buffer, 5, actual, batch_in));
            if (actual <= 0) {
                break;
            }
            batch.insert(batch.end(), buffer, buffer + actual);
        }

        ASSERT_EQ(values.size(), batch.size());
        for (size_t i = 0; i < values.size(); ++i) {
            ExpectSameBits(values[i], exact[i], "block read");
            ExpectSameBits(values[i], batch[i], "batch read");
        }
    }
}

TEST_F(SprintzCodecTest, Int32SchemeRoundTrip) {
    CheckSchemeRoundTrip<int32_t>();
}

TEST_F(SprintzCodecTest, Int64SchemeRoundTrip) {
    CheckSchemeRoundTrip<int64_t>();
}

TEST_F(SprintzCodecTest, FloatSchemeRoundTrip) {
    CheckSchemeRoundTrip<float>();
}

TEST_F(SprintzCodecTest, DoubleSchemeRoundTrip) {
    CheckSchemeRoundTrip<double>();
}

// An unrecognised predictor must fail the block instead of returning
// unreconstructed residuals.
template <typename T>
void CheckUnknownScheme() {
    const std::vector<T> values = {0, 1, 3, 2, 5, 4, 7, 6, 9};
    ByteStream stream(128, MOD_ENCODER_OBJ);
    ASSERT_NO_FATAL_FAILURE(EncodeAll(values, stream));

    typename SprintzTypes<T>::Decoder decoder;
    decoder.set_predict_method("no-such-predictor");
    T value;
    ASSERT_EQ(E_DECODE_ERR, ReadOne(decoder, value, stream));
}

TEST_F(SprintzCodecTest, Int32UnknownScheme) { CheckUnknownScheme<int32_t>(); }

TEST_F(SprintzCodecTest, Int64UnknownScheme) { CheckUnknownScheme<int64_t>(); }

TEST_F(SprintzCodecTest, FloatUnknownScheme) { CheckUnknownScheme<float>(); }

TEST_F(SprintzCodecTest, DoubleUnknownScheme) { CheckUnknownScheme<double>(); }

template <typename T>
void CheckEncodeBatchMatchesScalarBytes(const std::vector<T>& values,
                                        const char* predict_method) {
    typename SprintzTypes<T>::Encoder scalar_encoder;
    scalar_encoder.set_predict_method(predict_method);
    ByteStream scalar_out(64, MOD_ENCODER_OBJ);
    for (T v : values) {
        ASSERT_EQ(E_OK, scalar_encoder.encode(v, scalar_out));
    }
    ASSERT_EQ(E_OK, scalar_encoder.flush(scalar_out));
    const std::vector<uint8_t> expected_bytes = CopyStreamBytes(scalar_out);

    // Whole-array encode_batch() in one call.
    {
        typename SprintzTypes<T>::Encoder batch_encoder;
        batch_encoder.set_predict_method(predict_method);
        ByteStream batch_out(64, MOD_ENCODER_OBJ);
        ASSERT_EQ(E_OK, batch_encoder.encode_batch(
                            values.data(), static_cast<uint32_t>(values.size()),
                            batch_out));
        ASSERT_EQ(E_OK, batch_encoder.flush(batch_out));
        EXPECT_EQ(expected_bytes, CopyStreamBytes(batch_out));
    }

    // Interleaved scalar encode() and varying encode_batch() splits across
    // incomplete tails and full 9-value blocks.
    const uint32_t chunk_pattern[] = {1u, 0u, 3u, 9u, 5u, 18u, 7u, 10u, 2u};
    typename SprintzTypes<T>::Encoder mixed_encoder;
    mixed_encoder.set_predict_method(predict_method);
    ByteStream mixed_out(64, MOD_ENCODER_OBJ);
    size_t pos = 0;
    size_t step = 0;
    while (pos < values.size()) {
        if ((step & 1u) == 0u) {
            ASSERT_EQ(E_OK, mixed_encoder.encode(values[pos++], mixed_out));
        } else {
            const uint32_t take = static_cast<uint32_t>(std::min<size_t>(
                values.size() - pos,
                chunk_pattern[step %
                              (sizeof(chunk_pattern) / sizeof(uint32_t))]));
            ASSERT_EQ(E_OK, mixed_encoder.encode_batch(values.data() + pos,
                                                       take, mixed_out));
            pos += take;
        }
        ++step;
    }
    ASSERT_EQ(E_OK, mixed_encoder.flush(mixed_out));
    EXPECT_EQ(expected_bytes, CopyStreamBytes(mixed_out));

    // Round-trip decode verification.
    if (!values.empty()) {
        ByteStream decode_in(64, MOD_ENCODER_OBJ);
        decode_in.write_buf(
            reinterpret_cast<const char*>(expected_bytes.data()),
            static_cast<uint32_t>(expected_bytes.size()));
        typename SprintzTypes<T>::Decoder decoder;
        decoder.set_predict_method(predict_method);
        std::vector<T> actual(values.size());
        ASSERT_EQ(E_OK, ReadExact(decoder, actual.data(),
                                  static_cast<int>(values.size()), decode_in));
        for (size_t i = 0; i < values.size(); ++i) {
            ExpectSameBits(values[i], actual[i], "batch round-trip");
        }
    }
}

template <typename T>
void CheckIntegerBatchParityAndBoundaries() {
    const size_t counts[] = {0, 1, 7, 8, 9, 10, 17, 18, 19, 143, 144, 145, 300};
    const T min_val = std::numeric_limits<T>::min();
    const T max_val = std::numeric_limits<T>::max();

    for (const char* method : {"fire", "delta"}) {
        SCOPED_TRACE(method);
        for (size_t count : counts) {
            SCOPED_TRACE(count);
            ValueSets<T> sets =
                MakeValueSets<T>(static_cast<int>(count), 1337 + count);
            ASSERT_NO_FATAL_FAILURE(
                CheckEncodeBatchMatchesScalarBytes<T>(sets.smooth, method));
            ASSERT_NO_FATAL_FAILURE(
                CheckEncodeBatchMatchesScalarBytes<T>(sets.constant, method));
            ASSERT_NO_FATAL_FAILURE(
                CheckEncodeBatchMatchesScalarBytes<T>(sets.random, method));
            ASSERT_NO_FATAL_FAILURE(
                CheckEncodeBatchMatchesScalarBytes<T>(sets.jumps, method));

            std::vector<T> extremes(count);
            for (size_t i = 0; i < count; ++i) {
                switch (i % 5) {
                    case 0:
                        extremes[i] = (i & 1u) ? min_val : max_val;
                        break;
                    case 1:
                        extremes[i] = (i & 1u) ? max_val : min_val;
                        break;
                    case 2:
                        extremes[i] = -static_cast<T>(i);
                        break;
                    case 3:
                        extremes[i] = static_cast<T>(i);
                        break;
                    default:
                        extremes[i] = 0;
                        break;
                }
            }
            ASSERT_NO_FATAL_FAILURE(
                CheckEncodeBatchMatchesScalarBytes<T>(extremes, method));
        }

        // Null pointer, base overload visibility, and encoder reset/reuse checks.
        typename SprintzTypes<T>::Encoder encoder;
        encoder.set_predict_method(method);
        ByteStream out(64, MOD_ENCODER_OBJ);
        EXPECT_EQ(E_OK,
                  encoder.encode_batch(static_cast<const T*>(nullptr), 0, out));
        EXPECT_EQ(E_INVALID_ARG,
                  encoder.encode_batch(static_cast<const T*>(nullptr), 4, out));
        const double mismatch_probe = 1.0;
        EXPECT_EQ(E_TYPE_NOT_MATCH,
                  encoder.encode_batch(&mismatch_probe, 1, out));

        // Fill more than one full block (17 values = 1 full 9-value block +
        // 8 trailing buffered values) so flush/block/bit states are exercised
        // before reset().
        std::vector<T> first(17);
        for (size_t i = 0; i < first.size(); ++i) {
            first[i] = static_cast<T>(static_cast<int>(i) * 3 - 20);
        }
        ASSERT_EQ(E_OK,
                  encoder.encode_batch(
                      first.data(), static_cast<uint32_t>(first.size()), out));
        encoder.reset();
        out.reset();
        const std::vector<T> second = {10, 20, 30, 40, 50, 60, 70, 80, 90, 100};
        ASSERT_EQ(E_OK,
                  encoder.encode_batch(
                      second.data(), static_cast<uint32_t>(second.size()), out));
        ASSERT_EQ(E_OK, encoder.flush(out));

        typename SprintzTypes<T>::Encoder fresh;
        fresh.set_predict_method(method);
        ByteStream fresh_out(64, MOD_ENCODER_OBJ);
        ASSERT_EQ(
            E_OK,
            fresh.encode_batch(
                second.data(), static_cast<uint32_t>(second.size()), fresh_out));
        ASSERT_EQ(E_OK, fresh.flush(fresh_out));
        EXPECT_EQ(CopyStreamBytes(fresh_out), CopyStreamBytes(out));
    }
}

TEST_F(SprintzCodecTest, Int32EncodeBatchByteParityAndReset) {
    CheckIntegerBatchParityAndBoundaries<int32_t>();
}

TEST_F(SprintzCodecTest, Int64EncodeBatchByteParityAndReset) {
    CheckIntegerBatchParityAndBoundaries<int64_t>();
}

}  // namespace
