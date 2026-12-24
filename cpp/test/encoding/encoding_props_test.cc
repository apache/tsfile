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

#include "encoding/encode_utils.h"
#include "encoding/encoder_factory.h"
#include "encoding/ts2diff_decoder.h"

namespace {
using namespace common;
using namespace storage;

TEST(EncodingProps, FactorySetsPagePrecisionAndPreservesItOnReset) {
    struct PrecisionCase {
        std::map<std::string, std::string> props;
        uint32_t expected;
    };
    const PrecisionCase cases[] = {
        {{}, 2},
        {{{"unit", "celsius"}}, 2},
        {{{"max_point_number", "0"}}, 0},
        {{{"max_point_number", "2"}}, 2},
        {{{"max_point_number", "4"}}, 4},
        {{{"max_point_number", "\xEF\xBC\x94"}}, 4},
        {{{"max_point_number", "-0"}}, 0},
        {{{"max_point_number", "-4"}}, 2},
        {{{"max_point_number", "-2147483648"}}, 2},
        {{{"max_point_number", "2147483648"}}, 0},
        {{{"max_point_number", "-2147483649"}}, 0},
        {{{"max_point_number", ""}}, 0},
        {{{"max_point_number", "4x"}}, 0},
    };
    for (auto type : {FLOAT, DOUBLE}) {
        for (const auto& item : cases) {
            SCOPED_TRACE(testing::PrintToString(item.props));
            Encoder* encoder = nullptr;
            ASSERT_EQ(common::E_OK, EncoderFactory::alloc_value_encoder(
                                        TS_2DIFF, type, item.props, encoder));
            ASSERT_NE(encoder, nullptr);
            for (int page = 0; page < 2; ++page) {
                ByteStream bytes(64, MOD_DEFAULT);
                ASSERT_EQ(type == FLOAT ? encoder->encode(1.23456f, bytes)
                                        : encoder->encode(1.23456, bytes),
                          E_OK);
                ASSERT_EQ(encoder->flush(bytes), E_OK);
                uint32_t actual_precision = 99;
                ASSERT_EQ(
                    SerializationUtil::read_var_uint(actual_precision, bytes),
                    E_OK);
                EXPECT_EQ(actual_precision, item.expected);
                encoder->reset();
            }
            EncoderFactory::free(encoder);
        }
    }
}

TEST(EncodingProps, IgnoresPropertiesForOtherCodecsAndTypes) {
    const std::map<std::string, std::string> props{{"max_point_number", "0"}};
    for (auto type : {INT32, INT64, FLOAT, DOUBLE}) {
        Encoder* encoder = nullptr;
        ASSERT_EQ(common::E_OK, EncoderFactory::alloc_value_encoder(
                                    PLAIN, type, props, encoder));
        ASSERT_NE(encoder, nullptr);
        EncoderFactory::free(encoder);
    }
    for (auto type : {INT32, INT64}) {
        Encoder* encoder = nullptr;
        ASSERT_EQ(common::E_OK, EncoderFactory::alloc_value_encoder(
                                    TS_2DIFF, type, props, encoder));
        ASSERT_NE(encoder, nullptr);
        EncoderFactory::free(encoder);
    }
    Encoder* invalid = nullptr;
    EXPECT_EQ(
        EncoderFactory::alloc_value_encoder(TS_2DIFF, BOOLEAN, props, invalid),
        E_INVALID_ARG);
    EXPECT_EQ(invalid, nullptr);
    for (auto type : {FLOAT, DOUBLE}) {
        Encoder* encoder = nullptr;
        ASSERT_EQ(common::E_OK, EncoderFactory::alloc_value_encoder(
                                    TS_2DIFF, type, {}, encoder));
        ASSERT_NE(encoder, nullptr);
        EncoderFactory::free(encoder);
    }
}

TEST(EncodingProps, InfiniteScalePreservesZero) {
    for (auto type : {FLOAT, DOUBLE}) {
        Encoder* encoder = nullptr;
        ASSERT_EQ(common::E_OK,
                  EncoderFactory::alloc_value_encoder(
                      TS_2DIFF, type, {{"max_point_number", "1000"}}, encoder));
        ASSERT_NE(encoder, nullptr);
        ByteStream bytes(64, MOD_DEFAULT);
        for (double value : {0.0, -0.0}) {
            ASSERT_EQ(type == FLOAT
                          ? encoder->encode(static_cast<float>(value), bytes)
                          : encoder->encode(value, bytes),
                      E_OK);
        }
        ASSERT_EQ(encoder->flush(bytes), E_OK);
        if (type == FLOAT) {
            FloatTS2DIFFDecoder decoder;
            for (int i = 0; i < 2; ++i) {
                float value = -1;
                ASSERT_EQ(decoder.read_float(value, bytes), E_OK);
                EXPECT_EQ(value, 0.0f);
                EXPECT_FALSE(std::signbit(value));
            }
        } else {
            DoubleTS2DIFFDecoder decoder;
            for (int i = 0; i < 2; ++i) {
                double value = -1;
                ASSERT_EQ(decoder.read_double(value, bytes), E_OK);
                EXPECT_EQ(value, 0.0);
                EXPECT_FALSE(std::signbit(value));
            }
        }
        EncoderFactory::free(encoder);
    }
}

TEST(EncodingProps, ZeroOnlyPagesEscapeReservedPrecisionMarkers) {
    for (auto type : {FLOAT, DOUBLE}) {
        for (int precision : {1000, 2147483645, 2147483646, 2147483647}) {
            Encoder* encoder = nullptr;
            ASSERT_EQ(common::E_OK,
                      EncoderFactory::alloc_value_encoder(
                          TS_2DIFF, type,
                          {{"max_point_number", std::to_string(precision)}},
                          encoder));
            ASSERT_NE(encoder, nullptr);
            for (int rows : {1, 8, 129, 260}) {
                SCOPED_TRACE(std::to_string(type) + ":" +
                             std::to_string(precision) + ":" +
                             std::to_string(rows));
                for (int page = 0; page < 2; ++page) {
                    ByteStream bytes(64, MOD_DEFAULT);
                    ASSERT_EQ(encoder->flush(bytes), E_OK);
                    EXPECT_EQ(bytes.total_size(), 0U);
                    for (int row = 0; row < rows; ++row) {
                        const double zero = row % 2 == 0 ? 0.0 : -0.0;
                        ASSERT_EQ(type == FLOAT
                                      ? encoder->encode(
                                            static_cast<float>(zero), bytes)
                                      : encoder->encode(zero, bytes),
                                  E_OK);
                    }
                    ASSERT_EQ(encoder->flush(bytes), E_OK);
                    std::vector<char> copy(bytes.total_size());
                    ASSERT_EQ(copy_bs_to_buf(bytes, copy.data(), copy.size()),
                              E_OK);
                    ByteStream header;
                    header.wrap_from(copy.data(), copy.size());
                    uint32_t tag = 0;
                    ASSERT_EQ(SerializationUtil::read_var_uint(tag, header),
                              E_OK);
                    EXPECT_EQ(tag, precision >= 2147483646
                                       ? 2147483647U
                                       : static_cast<uint32_t>(precision));
                    if (precision >= 2147483646) {
                        uint32_t count = 0;
                        ASSERT_EQ(
                            SerializationUtil::read_var_uint(count, header),
                            E_OK);
                        EXPECT_EQ(count, static_cast<uint32_t>(rows));
                        for (int i = 0; i < rows / 8 + 1; ++i) {
                            uint8_t bitmap = 0;
                            ASSERT_EQ(
                                SerializationUtil::read_ui8(bitmap, header),
                                E_OK);
                            const int remaining = rows - i * 8;
                            EXPECT_EQ(bitmap, remaining >= 8
                                                  ? 255U
                                                  : (1U << remaining) - 1);
                        }
                        uint32_t stored_precision = 0;
                        ASSERT_EQ(SerializationUtil::read_var_uint(
                                      stored_precision, header),
                                  E_OK);
                        EXPECT_EQ(stored_precision,
                                  static_cast<uint32_t>(precision));
                    }
                    FloatTS2DIFFDecoder float_decoder;
                    DoubleTS2DIFFDecoder double_decoder;
                    Decoder* decoder =
                        type == FLOAT ? static_cast<Decoder*>(&float_decoder)
                                      : static_cast<Decoder*>(&double_decoder);
                    for (int row = 0; row < rows; ++row) {
                        double actual = -1;
                        if (type == FLOAT) {
                            float value = -1;
                            ASSERT_EQ(decoder->read_float(value, bytes), E_OK);
                            actual = value;
                        } else {
                            ASSERT_EQ(decoder->read_double(actual, bytes),
                                      E_OK);
                        }
                        EXPECT_EQ(actual, 0.0);
                        EXPECT_FALSE(std::signbit(actual));
                    }
                    EXPECT_FALSE(decoder->has_remaining(bytes));
                    encoder->reset();
                }
            }
            EncoderFactory::free(encoder);
        }
    }
}

TEST(EncodingProps, RoundingSaturatesInfinitiesAndMapsNaNToZero) {
    const double infinity = std::numeric_limits<double>::infinity();
    const double nan = std::numeric_limits<double>::quiet_NaN();
    EXPECT_EQ(round_ties_up<int32_t>(nan), 0);
    EXPECT_EQ(round_ties_up<int64_t>(nan), 0);
    EXPECT_EQ(round_ties_up<int32_t>(infinity),
              std::numeric_limits<int32_t>::max());
    EXPECT_EQ(round_ties_up<int64_t>(infinity),
              std::numeric_limits<int64_t>::max());
    EXPECT_EQ(round_ties_up<int32_t>(-infinity),
              std::numeric_limits<int32_t>::min());
    EXPECT_EQ(round_ties_up<int64_t>(-infinity),
              std::numeric_limits<int64_t>::min());
    EXPECT_EQ(round_ties_up<int32_t>(1.5), 2);
    EXPECT_EQ(round_ties_up<int64_t>(1.5), 2);
    EXPECT_EQ(round_ties_up<int32_t>(-1.5), -1);
    EXPECT_EQ(round_ties_up<int64_t>(-1.5), -1);
}

TEST(EncodingProps, RoundingPreservesHalfNeighborsAndLargeIntegers) {
    const std::vector<std::pair<double, int64_t>> cases{
        {std::nextafter(0.5, 0.0), 0},
        {0.5, 1},
        {std::nextafter(0.5, 1.0), 1},
        {std::nextafter(1.5, 1.0), 1},
        {1.5, 2},
        {std::nextafter(1.5, 2.0), 2},
        {std::nextafter(-0.5, -1.0), -1},
        {-0.5, 0},
        {std::nextafter(-0.5, 0.0), 0},
        {std::nextafter(-1.5, -2.0), -2},
        {-1.5, -1},
        {std::nextafter(-1.5, -1.0), -1},
        {2147483647.5, 2147483648LL},
        {-2147483648.5, -2147483648LL},
        {4503599627370495.5, 4503599627370496LL},
        {4503599627370497.0, 4503599627370497LL},
        {-4503599627370497.0, -4503599627370497LL},
        {std::nextafter(9223372036854775808.0, 0.0), 9223372036854774784LL},
        {std::nextafter(-9223372036854775808.0, 0.0), -9223372036854774784LL}};
    for (const auto& item : cases) {
        SCOPED_TRACE(item.first);
        EXPECT_EQ(round_ties_up<int64_t>(item.first), item.second);
        const int64_t expected = std::max<int64_t>(
            std::numeric_limits<int32_t>::min(),
            std::min<int64_t>(std::numeric_limits<int32_t>::max(),
                              item.second));
        EXPECT_EQ(round_ties_up<int32_t>(item.first), expected);
    }
}

}  // namespace
