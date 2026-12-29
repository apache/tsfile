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

#include <cmath>
#include <limits>
#include <vector>

#include "encoding/chimp_decoder.h"
#include "encoding/chimp_encoder.h"
#include "encoding/decoder_factory.h"
#include "encoding/encoder_factory.h"

namespace storage {

TEST(ChimpCodecTest, Int32RoundTrip) {
    IntChimpEncoder encoder;
    IntChimpDecoder decoder;
    common::ByteStream stream(1024, common::MOD_DEFAULT);
    std::vector<int32_t> values = {2000, 2000, 2000, 2003, 2006,
                                   -1,   -9,   0,    4096, INT32_MAX};
    for (int32_t value : values) {
        ASSERT_EQ(encoder.encode(value, stream), common::E_OK);
    }
    ASSERT_EQ(encoder.flush(stream), common::E_OK);

    for (int32_t expected : values) {
        ASSERT_TRUE(decoder.has_remaining(stream));
        int32_t actual = 0;
        ASSERT_EQ(decoder.read_int32(actual, stream), common::E_OK);
        EXPECT_EQ(actual, expected);
    }
    EXPECT_FALSE(decoder.has_remaining(stream));
}

TEST(ChimpCodecTest, Int64RoundTrip) {
    LongChimpEncoder encoder;
    LongChimpDecoder decoder;
    common::ByteStream stream(1024, common::MOD_DEFAULT);
    std::vector<int64_t> values = {7,
                                   9,
                                   11,
                                   13,
                                   INT64_C(1) << 40,
                                   (INT64_C(1) << 40) + 3,
                                   -17,
                                   INT64_MAX - 1};
    for (int64_t value : values) {
        ASSERT_EQ(encoder.encode(value, stream), common::E_OK);
    }
    ASSERT_EQ(encoder.flush(stream), common::E_OK);

    for (int64_t expected : values) {
        ASSERT_TRUE(decoder.has_remaining(stream));
        int64_t actual = 0;
        ASSERT_EQ(decoder.read_int64(actual, stream), common::E_OK);
        EXPECT_EQ(actual, expected);
    }
    EXPECT_FALSE(decoder.has_remaining(stream));
}

TEST(ChimpCodecTest, FloatRoundTripWithSpecialValues) {
    FloatChimpEncoder encoder;
    FloatChimpDecoder decoder;
    common::ByteStream stream(1024, common::MOD_DEFAULT);
    std::vector<float> values = {
        0.0f,
        -0.0f,
        7.101f,
        9.101f,
        std::numeric_limits<float>::infinity(),
        -std::numeric_limits<float>::infinity(),
    };
    for (float value : values) {
        ASSERT_EQ(encoder.encode(value, stream), common::E_OK);
    }
    ASSERT_EQ(encoder.flush(stream), common::E_OK);

    for (float expected : values) {
        ASSERT_TRUE(decoder.has_remaining(stream));
        float actual = 0;
        ASSERT_EQ(decoder.read_float(actual, stream), common::E_OK);
        EXPECT_EQ(std::signbit(actual), std::signbit(expected));
        EXPECT_FLOAT_EQ(actual, expected);
    }
    EXPECT_FALSE(decoder.has_remaining(stream));
}

TEST(ChimpCodecTest, DoubleRoundTripWithRepeatedFlushes) {
    common::ByteStream stream(1024, common::MOD_DEFAULT);
    std::vector<double> values = {0.2, 0.2, 0.2, 0.2003, 0.2006};

    for (int repeat = 0; repeat < 3; ++repeat) {
        DoubleChimpEncoder encoder;
        for (double value : values) {
            ASSERT_EQ(encoder.encode(value, stream), common::E_OK);
        }
        ASSERT_EQ(encoder.flush(stream), common::E_OK);
    }

    for (int repeat = 0; repeat < 3; ++repeat) {
        DoubleChimpDecoder decoder;
        for (double expected : values) {
            ASSERT_TRUE(decoder.has_remaining(stream));
            double actual = 0;
            ASSERT_EQ(decoder.read_double(actual, stream), common::E_OK);
            EXPECT_DOUBLE_EQ(actual, expected);
        }
        EXPECT_FALSE(decoder.has_remaining(stream));
    }
}

TEST(ChimpCodecTest, FactoryAllocatesChimpCodecs) {
    Encoder* int_encoder = nullptr;
    ASSERT_EQ(common::E_OK, EncoderFactory::alloc_value_encoder(
                                common::CHIMP, common::INT32, int_encoder));
    Decoder* int_decoder = nullptr;
    ASSERT_EQ(common::E_OK, DecoderFactory::alloc_value_decoder(
                                common::CHIMP, common::INT32, int_decoder));
    Encoder* double_encoder = nullptr;
    ASSERT_EQ(common::E_OK, EncoderFactory::alloc_value_encoder(
                                common::CHIMP, common::DOUBLE, double_encoder));
    Decoder* double_decoder = nullptr;
    ASSERT_EQ(common::E_OK, DecoderFactory::alloc_value_decoder(
                                common::CHIMP, common::DOUBLE, double_decoder));

    ASSERT_NE(int_encoder, nullptr);
    ASSERT_NE(int_decoder, nullptr);
    ASSERT_NE(double_encoder, nullptr);
    ASSERT_NE(double_decoder, nullptr);

    EncoderFactory::free(int_encoder);
    DecoderFactory::free(int_decoder);
    EncoderFactory::free(double_encoder);
    DecoderFactory::free(double_decoder);
}

TEST(ChimpCodecTest, RejectsCase2BeforeLeadingZerosInitialized) {
    // Int32: 32-bit first value (0) followed by control bits 10 (case 2)
    // before any case 1 / case 3 has initialized stored_leading_zeros_.
    {
        common::ByteStream stream(64, common::MOD_DEFAULT);
        MsbBitWriter writer;
        ASSERT_EQ(writer.write_bits(0, 32, stream), common::E_OK);
        ASSERT_EQ(writer.write_bits(2, 2, stream), common::E_OK);
        ASSERT_EQ(writer.flush_partial(stream), common::E_OK);

        IntChimpDecoder decoder;
        int32_t actual = 0;
        EXPECT_EQ(decoder.read_int32(actual, stream),
                  common::E_TSFILE_CORRUPTED);
    }
    // Int64: 64-bit first value (0) followed by control bits 10 (case 2).
    {
        common::ByteStream stream(64, common::MOD_DEFAULT);
        MsbBitWriter writer;
        ASSERT_EQ(writer.write_bits(0, 64, stream), common::E_OK);
        ASSERT_EQ(writer.write_bits(2, 2, stream), common::E_OK);
        ASSERT_EQ(writer.flush_partial(stream), common::E_OK);

        LongChimpDecoder decoder;
        int64_t actual = 0;
        EXPECT_EQ(decoder.read_int64(actual, stream),
                  common::E_TSFILE_CORRUPTED);
    }
}

TEST(ChimpCodecTest, RejectsCase1WithNegativeTrailingZeros) {
    // Int32 case 1: leading_zeros index 7 (= 24) + significant_bits = 0 (= 32)
    // yields trailing_zeros = 32 - 32 - 24 = -24, which must be rejected.
    {
        common::ByteStream stream(64, common::MOD_DEFAULT);
        MsbBitWriter writer;
        ASSERT_EQ(writer.write_bits(0, 32, stream), common::E_OK);
        // Control bits = 01 (case 1)
        ASSERT_EQ(writer.write_bits(1, 2, stream), common::E_OK);
        // index (PREVIOUS_VALUES_LOG2 bits) = 0
        ASSERT_EQ(writer.write_bits(
                      0, ChimpTraits<int32_t>::PREVIOUS_VALUES_LOG2, stream),
                  common::E_OK);
        // leading_zeros code = 7 (24 leading zeros)
        ASSERT_EQ(writer.write_bits(7, 3, stream), common::E_OK);
        // significant_bits (5 bits) = 0 -> decoded as 32
        ASSERT_EQ(writer.write_bits(0, 5, stream), common::E_OK);
        ASSERT_EQ(writer.write_bits(0, 32, stream), common::E_OK);
        ASSERT_EQ(writer.flush_partial(stream), common::E_OK);

        IntChimpDecoder decoder;
        int32_t actual = 0;
        EXPECT_EQ(decoder.read_int32(actual, stream),
                  common::E_TSFILE_CORRUPTED);
    }
    // Int64 case 1: leading_zeros index 7 (= 24) + significant_bits = 0 (= 64)
    // yields trailing_zeros = 64 - 64 - 24 = -24.
    {
        common::ByteStream stream(64, common::MOD_DEFAULT);
        MsbBitWriter writer;
        ASSERT_EQ(writer.write_bits(0, 64, stream), common::E_OK);
        ASSERT_EQ(writer.write_bits(1, 2, stream), common::E_OK);
        ASSERT_EQ(writer.write_bits(
                      0, ChimpTraits<int64_t>::PREVIOUS_VALUES_LOG2, stream),
                  common::E_OK);
        ASSERT_EQ(writer.write_bits(7, 3, stream), common::E_OK);
        // significant_bits (6 bits) = 0 -> decoded as 64
        ASSERT_EQ(writer.write_bits(0, 6, stream), common::E_OK);
        ASSERT_EQ(writer.write_bits(0, 64, stream), common::E_OK);
        ASSERT_EQ(writer.flush_partial(stream), common::E_OK);

        LongChimpDecoder decoder;
        int64_t actual = 0;
        EXPECT_EQ(decoder.read_int64(actual, stream),
                  common::E_TSFILE_CORRUPTED);
    }
}

}  // namespace storage
