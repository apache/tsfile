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

#include <cfenv>
#include <cstdint>
#include <cstring>
#include <memory>
#include <random>
#include <vector>
#if defined(__SSE__) || defined(_M_X64)
#include <xmmintrin.h>
#endif

#include "encoding/decoder_factory.h"
#include "encoding/encoder_factory.h"
#include "encoding/numeric/decimal.h"

namespace storage {
namespace {

using namespace common;
using Values = std::vector<uint64_t>;
using Payload = std::vector<uint8_t>;
using EncoderPtr = std::unique_ptr<Encoder, decltype(&EncoderFactory::free)>;
using DecoderPtr = std::unique_ptr<Decoder, decltype(&DecoderFactory::free)>;

constexpr TSEncoding kCodecs[] = {
    DBP, FASTPFOR, LECO,    SIMPLE8B, SVB,   BUFF, CORAD, ELF, ELF_PLUS,
    FPC, PFPC,     FPCMP_R, FPCMP_S,  FPZIP, SPDP, PONGO, BOS, RANS8_NATIVE};
constexpr TSDataType kTypes[] = {BOOLEAN, INT32,  DATE,   INT64, TIMESTAMP,
                                 FLOAT,   DOUBLE, STRING, TEXT,  BLOB};
// Same block as NumericBlockCodecTest.java. Check the full byte layout
// separately from our round trips (which could otherwise drift together).
constexpr uint32_t kCrc[] = {0x0a14dbabU, 0xd23c17ccU, 0x8126ea4fU, 0xabeb9366U,
                             0x4efc50e4U, 0xd26c60eaU, 0xa18a0375U, 0xc0d36bbbU,
                             0xc2688c06U, 0x94562fb7U, 0x30b4bb0eU, 0xd302a218U,
                             0x74e009afU, 0xe6565a25U, 0x95f51a20U, 0x30cf73c3U,
                             0x0b684a30U, 0x08decef3U};
constexpr uint64_t kEdges[] = {0,
                               UINT64_C(1) << 63,
                               UINT64_MAX >> 1,
                               UINT64_MAX,
                               1,
                               UINT64_C(0x7ff0000000000000),
                               UINT64_C(0xfff0000000000000),
                               UINT64_C(0x7ff8000000000000),
                               UINT64_C(0x7ff8000000000001),
                               UINT64_C(0xfff8000000000012),
                               UINT64_C(0x3feccccccccccccc),
                               UINT64_C(0x3feccccccccccccd),
                               UINT64_C(0x7fefffffffffffff),
                               UINT64_C(0x0010000000000000),
                               0x80000000U,
                               0x7fffffffU,
                               0x7f800000U,
                               0xff800000U,
                               0x7fc00001U,
                               0x7f7fffffU};

bool allowed(TSEncoding code, TSDataType type) {
    const bool integer =
        type == INT32 || type == DATE || type == INT64 || type == TIMESTAMP;
    switch (code) {
        case DBP:
        case FASTPFOR:
        case LECO:
        case SIMPLE8B:
        case SVB:
            return integer;
        case BOS:
        case RANS8_NATIVE:
            return integer || type == FLOAT || type == DOUBLE;
        case PONGO:
            return type == INT64 || type == TIMESTAMP || type == DOUBLE;
        default:
            return type == DOUBLE;
    }
}

uint32_t crc32(const Payload& payload) {
    uint32_t value = UINT32_MAX;
    for (uint8_t b : payload) {
        value ^= b;
        for (int i = 0; i < 8; i++) {
            value = (value >> 1) ^ ((value & 1) ? 0xedb88320U : 0U);
        }
    }
    return ~value;
}

template <typename T, typename U>
T cast_bits(U v) {
    static_assert(sizeof(T) == sizeof(U), "equal widths");
    T r;
    std::memcpy(&r, &v, sizeof(r));
    return r;
}

uint64_t sample(TSDataType t, int i) {
    if (t == DOUBLE) return cast_bits<uint64_t>((i % 40 - 20) / 100.0);
    if (t == FLOAT) return cast_bits<uint32_t>((i % 40 - 20) / 100.0f);
    return static_cast<uint64_t>(i % 40);
}

class Codec {
   public:
    Codec(TSEncoding code, TSDataType type)
        : type_(type),
          enc(nullptr, EncoderFactory::free),
          dec(nullptr, DecoderFactory::free) {
        Encoder* e = nullptr;
        Decoder* d = nullptr;
        EXPECT_EQ(E_OK, EncoderFactory::alloc_value_encoder(code, type, e));
        EXPECT_EQ(E_OK, DecoderFactory::alloc_value_decoder(code, type, d));
        enc.reset(e);
        dec.reset(d);
    }

    int add(uint64_t v, ByteStream& b) const {
        switch (type_) {
            case INT32:
            case DATE:
                return enc->encode(cast_bits<int32_t>(static_cast<uint32_t>(v)),
                                   b);
            case INT64:
            case TIMESTAMP:
                return enc->encode(cast_bits<int64_t>(v), b);
            case FLOAT:
                return enc->encode(cast_bits<float>(static_cast<uint32_t>(v)),
                                   b);
            case DOUBLE:
                return enc->encode(cast_bits<double>(v), b);
            default:
                return E_INVALID_ARG;
        }
    }
    int read(uint64_t& v, ByteStream& b) const {
        int ret = E_OK;
        switch (type_) {
            case INT32:
            case DATE: {
                int32_t x = 0;
                ret = dec->read_int32(x, b);
                v = static_cast<uint32_t>(x);
                break;
            }
            case INT64:
            case TIMESTAMP: {
                int64_t x = 0;
                ret = dec->read_int64(x, b);
                v = static_cast<uint64_t>(x);
                break;
            }
            case FLOAT: {
                float x = 0;
                ret = dec->read_float(x, b);
                v = cast_bits<uint32_t>(x);
                break;
            }
            case DOUBLE: {
                double x = 0;
                ret = dec->read_double(x, b);
                v = cast_bits<uint64_t>(x);
                break;
            }
            default:
                return E_INVALID_ARG;
        }
        return ret;
    }
    void encode(const Values& words, Payload& data) const {
        ASSERT_NE(nullptr, enc.get());
        ByteStream b(128, MOD_DEFAULT);
        for (uint64_t value : words) ASSERT_EQ(E_OK, add(value, b));
        uint64_t upper = b.total_size() + enc->get_max_byte_size();
        ASSERT_EQ(E_OK, enc->flush(b));
        ASSERT_LE(b.total_size(), upper);
        EXPECT_GE(enc->get_max_byte_size(),
                  static_cast<int>(std::min<size_t>(words.size(), 1024) *
                                   sizeof(uint64_t)));
        const auto size = b.total_size();
        ASSERT_EQ(E_OK, enc->flush(b));
        ASSERT_EQ(size, b.total_size());
        data.resize(static_cast<size_t>(size));
        uint32_t actual = 0;
        ASSERT_EQ(E_OK,
                  b.read_buf(data.data(), static_cast<uint32_t>(size), actual));
        ASSERT_EQ(size, actual);
    }

    void check(const Values& words, const Payload& data) const {
        ASSERT_NE(nullptr, dec.get());
        BytesWithOffset bytes(data.size() + 1);
        std::copy(data.begin(), data.end(), bytes.begin() + 1);
        ByteStream b;
        b.wrap_from(bytes.data() + 1, static_cast<int32_t>(data.size()));
        dec->reset();
        for (uint64_t word : words) {
            ASSERT_TRUE(dec->has_remaining(b));
            uint64_t actual = 0;
            ASSERT_EQ(E_OK, read(actual, b));
            if (type_ == INT32 || type_ == DATE || type_ == FLOAT)
                word &= UINT32_MAX;
            ASSERT_EQ(word, actual);
        }
        ASSERT_FALSE(dec->has_remaining(b));
        ASSERT_FALSE(b.has_remaining());
        uint64_t dummy = 0;
        EXPECT_NE(E_OK, read(dummy, b));
    }

    void reject(const Payload& payload) const {
        ByteStream b(64, MOD_DEFAULT);
        ASSERT_EQ(E_OK, b.write_buf(payload.data(),
                                    static_cast<uint32_t>(payload.size())));
        dec->reset();
        uint64_t dummy = 0;
        EXPECT_EQ(E_DECODE_ERR, read(dummy, b));
    }

    using BytesWithOffset = std::vector<char>;
    TSDataType type_;
    EncoderPtr enc;
    DecoderPtr dec;
};

TEST(NumericBlockCodecTest, WireIdsAndFactoryContracts) {
    size_t pairs = 0;
    int expected = 16;
    for (auto code : kCodecs) {
        EXPECT_EQ(expected++, static_cast<int>(code));
        for (auto t : kTypes) {
            SCOPED_TRACE(get_encoding_name(code));
            SCOPED_TRACE(get_data_type_name(t));
            Encoder* e = nullptr;
            Decoder* d = nullptr;
            int status = allowed(code, t) ? E_OK : E_INVALID_ARG;
            EXPECT_EQ(status, EncoderFactory::alloc_value_encoder(code, t, e));
            EXPECT_EQ(status, DecoderFactory::alloc_value_decoder(code, t, d));
            EXPECT_EQ(status == E_OK, e != nullptr);
            EXPECT_EQ(status == E_OK, d != nullptr);
            if (e && d) {
                pairs++;
                ByteStream b(64, MOD_DEFAULT);
                EXPECT_EQ(E_TYPE_NOT_MATCH, e->encode(true, b));
                bool dummy;
                EXPECT_EQ(E_TYPE_NOT_MATCH, d->read_boolean(dummy, b));
            }
            EncoderFactory::free(e);
            DecoderFactory::free(d);
        }
    }
    EXPECT_EQ(45U, pairs);
}

TEST(NumericBlockCodecTest, BoundariesOverflowSpecialValuesAndReuse) {
    for (auto code : kCodecs)
        for (auto type : kTypes) {
            if (!allowed(code, type)) continue;
            SCOPED_TRACE(get_encoding_name(code));
            SCOPED_TRACE(get_data_type_name(type));
            Codec codec(code, type);
            for (int n :
                 {0,   1,   2,   7,   8,   9,   31,   32,   39,   40,
                  41,  63,  64,  65,  127, 128, 129,  239,  240,  241,
                  255, 256, 257, 511, 512, 513, 1023, 1024, 1025, 2049}) {
                SCOPED_TRACE(n);
                Values words(n);
                for (int i = 0; i < n; i++)
                    words[i] = static_cast<size_t>(i) <
                                       sizeof(kEdges) / sizeof(kEdges[0])
                                   ? kEdges[i]
                                   : sample(type, i);
                Payload bytes;
                ASSERT_NO_FATAL_FAILURE(codec.encode(words, bytes));
                if (!n) ASSERT_TRUE(bytes.empty());
                ASSERT_NO_FATAL_FAILURE(codec.check(words, bytes));
            }
            ByteStream first(32, MOD_DEFAULT);
            ASSERT_EQ(E_OK, codec.add(123, first));
            codec.enc->reset();
            ASSERT_EQ(E_OK, codec.add(234, first));
            ASSERT_EQ(E_OK, codec.add(345, first));
            ASSERT_EQ(E_OK, codec.enc->flush(first));
            uint64_t value = 0;
            ASSERT_EQ(E_OK, codec.read(value, first));
            ASSERT_EQ(234U, value);
            Payload second;
            ASSERT_NO_FATAL_FAILURE(codec.encode({456}, second));
            ASSERT_NO_FATAL_FAILURE(codec.check({456}, second));
        }
}

TEST(NumericBlockCodecTest, WireFingerprintsAndRawFallback) {
    std::mt19937_64 rng(913);
    for (auto code : kCodecs) {
        SCOPED_TRACE(get_encoding_name(code));
        TSDataType type = code <= SVB ? INT64 : DOUBLE;
        Codec codec(code, type);
        Values words(1024);
        for (int i = 0; i < 1024; i++) words[i] = sample(type, i);
        Payload bytes;
        ASSERT_NO_FATAL_FAILURE(codec.encode(words, bytes));
        ASSERT_GE(bytes.size(), 6U);
        ASSERT_EQ(0, bytes[1]);
        EXPECT_EQ(kCrc[code - DBP], crc32(bytes));
        ASSERT_NO_FATAL_FAILURE(codec.check(words, bytes));
        for (uint64_t& v : words) v = rng();
        ASSERT_NO_FATAL_FAILURE(codec.encode(words, bytes));
        ASSERT_EQ(6 + 8 * words.size(), bytes.size());
        ASSERT_EQ(1, bytes[1]);
        ASSERT_NO_FATAL_FAILURE(codec.check(words, bytes));
    }
}

TEST(NumericBlockCodecTest, SignedLimbMappingAndIllegalFlag) {
    for (auto code : {FASTPFOR, SIMPLE8B}) {
        for (auto type : {INT32, DATE, INT64, TIMESTAMP}) {
            SCOPED_TRACE(get_encoding_name(code));
            SCOPED_TRACE(get_data_type_name(type));
            Codec codec(code, type);
            Values values(1024);
            for (int i = 0; i < 1024; ++i) {
                values[i] = i % 97 == 0 ? 1000000 : i % 11 - 5;
            }
            Payload data;
            ASSERT_NO_FATAL_FAILURE(codec.encode(values, data));
            ASSERT_EQ(0, data[1]);
            EXPECT_EQ(1, data[6]);
            EXPECT_LT(data.size(), 1024U);
            ASSERT_NO_FATAL_FAILURE(codec.check(values, data));
            data[6] = 2;
            codec.reject(data);
            for (size_t i = 0; i < values.size(); ++i) values[i] = i % 11;
            ASSERT_NO_FATAL_FAILURE(codec.encode(values, data));
            ASSERT_EQ(0, data[1]);
            EXPECT_EQ(0, data[6]);
            ASSERT_NO_FATAL_FAILURE(codec.check(values, data));
            if (type == INT32 || type == DATE) {
                // INT32_MIN has width 32 in both representations. Ties
                // retain the original words even when the block has a sign.
                std::fill(values.begin(), values.end(), 0);
                values[121] = UINT32_C(1) << 31;
                ASSERT_NO_FATAL_FAILURE(codec.encode(values, data));
                ASSERT_EQ(0, data[1]);
                EXPECT_EQ(0, data[6]);
                ASSERT_NO_FATAL_FAILURE(codec.check(values, data));
            }
        }
    }
}

TEST(NumericBlockCodecTest, SignedInt32AdaptiveWordsCrossZero) {
    for (auto code : {BOS, RANS8_NATIVE}) {
        for (auto type : {INT32, DATE}) {
            Codec codec(code, type);
            Values values(1024);
            for (int i = 0; i < 1024; ++i) values[i] = i % 2 ? i : -i - 1;
            Payload data;
            ASSERT_NO_FATAL_FAILURE(codec.encode(values, data));
            ASSERT_EQ(0, data[1]);
            EXPECT_EQ(0, data[6]);
            EXPECT_LT(data.size(), 2048U);
            EXPECT_EQ(code == BOS ? 0xaae44d40U : 0x5dbaa296U, crc32(data));
            ASSERT_NO_FATAL_FAILURE(codec.check(values, data));
            // This word is outside the canonical signed 32-bit range.
            std::fill(values.begin(), values.end(), UINT32_MAX);
            Codec wide(code, INT64);
            ASSERT_NO_FATAL_FAILURE(wide.encode(values, data));
            ASSERT_EQ(0, data[1]);
            codec.reject(data);
        }
    }
}

TEST(NumericBlockCodecTest, BlockFlushReusesMemoryAndPageResetReleasesIt) {
    for (auto code : kCodecs) {
        Codec codec(code, code <= SVB ? INT64 : DOUBLE);
        ByteStream out(128, MOD_DEFAULT);
        for (int i = 0; i < 1024; ++i) ASSERT_EQ(E_OK, codec.add(i, out));
        EXPECT_GE(codec.enc->get_max_byte_size(), 8192);
        ASSERT_EQ(E_OK, codec.enc->flush(out));
        EXPECT_GE(codec.enc->get_max_byte_size(), 8192);
        codec.enc->reset();
        EXPECT_EQ(0, codec.enc->get_max_byte_size());
    }
}

TEST(NumericBlockCodecTest, BitReaderAllWidthsOffsetsAndExactTails) {
    std::mt19937_64 rng(12459);
    for (int bit = 0; bit < 8; ++bit) {
        for (int width = 0; width <= 64; ++width) {
            uint64_t value = rng() & numeric::mask(width);
            numeric::Writer data;
            data.put(0, bit);
            data.put(value, width);
            numeric::Reader tail(data.bytes());
            ASSERT_EQ(0U, tail.get(bit));
            ASSERT_EQ(value, tail.get(width));
            tail.finish();
            EXPECT_THROW(tail.get(1), numeric::InvalidBlock);
            data.put(UINT64_MAX, 64);
            numeric::Reader full(data.bytes());
            ASSERT_EQ(0U, full.get(bit));
            ASSERT_EQ(value, full.get(width));
            ASSERT_EQ(UINT64_MAX, full.get(64));
            full.finish();
        }
    }
}

TEST(NumericBlockCodecTest, CorruptAndTruncatedBlocks) {
    for (auto code : kCodecs) {
        SCOPED_TRACE(get_encoding_name(code));
        TSDataType type = code <= SVB ? INT64 : DOUBLE;
        Codec codec(code, type);
        Values words(1024);
        for (int i = 0; i < 1024; i++) words[i] = sample(type, i);
        Payload bytes;
        ASSERT_NO_FATAL_FAILURE(codec.encode(words, bytes));
        ASSERT_GT(bytes.size(), 6U);
        for (size_t size : std::vector<size_t>{0, 1, 5, 6, bytes.size() - 1}) {
            codec.reject(Payload(bytes.begin(), bytes.begin() + size));
        }
        for (int index : {0, 1, 3, 5}) {
            Payload invalid = bytes;
            invalid[index] = 255;
            codec.reject(invalid);
        }
        Payload short_body(bytes.begin(), bytes.end() - 1);
        short_body[4] = static_cast<uint8_t>(short_body.size() - 6);
        short_body[5] = static_cast<uint8_t>((short_body.size() - 6) >> 8);
        codec.reject(short_body);
        ASSERT_NO_FATAL_FAILURE(codec.check(words, bytes));
    }
}

TEST(NumericBlockCodecTest, ExactDecimalLimitsAndByteBoundaries) {
    using numeric::decimal::places;
    EXPECT_EQ(UINT64_C(0x4052cad19157abb9),
              numeric::decimal::restore(75169041, 1000000, false));
    EXPECT_EQ(-1, places(UINT64_C(1700000000000)));
    EXPECT_EQ(-1, places(cast_bits<uint64_t>(std::nextafter(1e-16, 0.0))));
    EXPECT_EQ(16, places(cast_bits<uint64_t>(1e-16)));
    EXPECT_EQ(16, places(cast_bits<uint64_t>(-1e-16)));
    EXPECT_EQ(-1, places(cast_bits<uint64_t>(9007199254740992.0)));
    for (int offset = 0; offset < 8; ++offset) {
        numeric::Writer out;
        out.put(0, offset);
        for (int i = 0; i < 256; ++i) out.octet(static_cast<uint8_t>(i));
        numeric::Reader in(out.bytes());
        EXPECT_EQ(0U, in.get(offset));
        for (int i = 0; i < 256; ++i) EXPECT_EQ(i, in.octet());
        in.finish();
        EXPECT_THROW(in.octet(), numeric::InvalidBlock);
    }
}

#if defined(__arm__) && defined(__SOFTFP__) && !defined(__ARM_FP)
TEST(NumericBlockCodecTest, SoftwareFloatRequiresNoMutableEnvironment) {
    numeric::decimal::ScopedEnvironment environment;
    EXPECT_EQ(UINT64_C(0x4052cad19157abb9),
              numeric::decimal::restore(75169041, 1000000, false));
    EXPECT_EQ(3,
              numeric::decimal::exact(UINT64_C(0x3fd3333333333333), 10, false));
}
#else
struct SavedEnvironment {
#if defined(__SSE__) || defined(_M_X64)
    const unsigned mxcsr = _mm_getcsr();
#endif
    std::fenv_t saved;
    const int status = std::fegetenv(&saved);
    ~SavedEnvironment() {
        if (status == 0) std::fesetenv(&saved);
#if defined(__SSE__) || defined(_M_X64)
        _mm_setcsr(mxcsr);
#endif
    }
};

TEST(NumericBlockCodecTest, IsolatesFloatingPointEnvironment) {
    SavedEnvironment restore;
    ASSERT_EQ(0, restore.status);
    ASSERT_EQ(0, std::fesetenv(FE_DFL_ENV));
    Values values(512);
    for (size_t i = 0; i < values.size(); i++) {
        values[i] = cast_bits<uint64_t>((i % 40 + 1) / 10.0);
    }
    for (auto encoding :
         {BUFF, CORAD, ELF, ELF_PLUS, PONGO, BOS, RANS8_NATIVE}) {
        SCOPED_TRACE(get_encoding_name(encoding));
        Codec codec(encoding, DOUBLE);
        Payload canonical;
        ASSERT_EQ(0, std::fesetround(FE_TONEAREST));
        ASSERT_NO_FATAL_FAILURE(codec.encode(values, canonical));
        ASSERT_EQ(0, canonical[1]);
        for (int mode : {FE_UPWARD, FE_DOWNWARD, FE_TOWARDZERO}) {
            SCOPED_TRACE(mode);
            ASSERT_EQ(0, std::fesetround(mode));
            ASSERT_NO_FATAL_FAILURE(codec.check(values, canonical));
            EXPECT_EQ(mode, std::fegetround());
            Payload actual;
            ASSERT_NO_FATAL_FAILURE(codec.encode(values, actual));
            EXPECT_EQ(canonical, actual);
            EXPECT_EQ(mode, std::fegetround());
            Payload invalid(canonical.begin(), canonical.end() - 1);
            invalid[4] = static_cast<uint8_t>(invalid.size() - 6);
            invalid[5] = static_cast<uint8_t>((invalid.size() - 6) >> 8);
            codec.reject(invalid);
            EXPECT_EQ(mode, std::fegetround());
        }
    }
}

#if defined(__SSE__) || defined(_M_X64)
TEST(NumericBlockCodecTest, IsolatesSimdControlsIndependentOfX87) {
    SavedEnvironment restore;
    ASSERT_EQ(0, restore.status);
    ASSERT_EQ(0, std::fesetround(FE_TONEAREST));
    const unsigned host = _MM_MASK_MASK | _MM_ROUND_UP | _MM_FLUSH_ZERO_ON;
    const unsigned controls =
        _MM_MASK_MASK | _MM_ROUND_MASK | _MM_FLUSH_ZERO_MASK;
    for (auto encoding : {BUFF, CORAD}) {
        SCOPED_TRACE(get_encoding_name(encoding));
        Codec codec(encoding, DOUBLE);
        // BUFF reconstructs 0.3 as 3000 / 10000, one ULP higher with round-up.
        // CORAD needs gradual underflow for the subnormal values below.
        Values values(512, UINT64_C(0x3fd3333333333333));
        if (encoding == CORAD) {
            for (size_t i = 0; i < values.size(); i++) {
                values[i] = 8 * (i % 4 + 1);
            }
        }
        Payload canonical;
        _mm_setcsr(_MM_MASK_MASK | _MM_ROUND_NEAREST);
        ASSERT_NO_FATAL_FAILURE(codec.encode(values, canonical));
        ASSERT_EQ(0, canonical[1]);

        // Change only MXCSR, leaving the x87 control word alone.
        _mm_setcsr(host);
        ASSERT_NO_FATAL_FAILURE(codec.check(values, canonical));
        EXPECT_EQ(host, _mm_getcsr() & controls);
        Payload actual;
        ASSERT_NO_FATAL_FAILURE(codec.encode(values, actual));
        EXPECT_EQ(canonical, actual);
        EXPECT_EQ(host, _mm_getcsr() & controls);
        Payload invalid(canonical.begin(), canonical.end() - 1);
        invalid[4] = static_cast<uint8_t>(invalid.size() - 6);
        invalid[5] = static_cast<uint8_t>((invalid.size() - 6) >> 8);
        codec.reject(invalid);
        EXPECT_EQ(host, _mm_getcsr() & controls);
    }
}
#endif
#endif  // ARM software floating point

TEST(NumericBlockCodecTest, BatchReadAndSkipAcrossBlocks) {
    for (auto code : kCodecs) {
        SCOPED_TRACE(get_encoding_name(code));
        TSDataType type = code <= SVB ? INT64 : DOUBLE;
        Codec codec(code, type);
        ByteStream stream(128, MOD_DEFAULT);
        for (int i = 0; i < 2051; i++)
            ASSERT_EQ(E_OK, codec.add(sample(type, i), stream));
        ASSERT_EQ(E_OK, codec.enc->flush(stream));
        int actual = 0;
        if (type == INT64) {
            int64_t values[10] = {};
            ASSERT_EQ(E_OK, codec.dec->skip_exact_int64(1021, stream));
            ASSERT_EQ(E_OK, codec.dec->read_exact_int64(values, 10, stream));
            for (int i = 0; i < 10; i++)
                EXPECT_EQ(sample(type, 1021 + i),
                          static_cast<uint64_t>(values[i]));
            ASSERT_EQ(E_OK, codec.dec->skip_int64(2000, actual, stream));
        } else {
            double values[10] = {};
            ASSERT_EQ(E_OK, codec.dec->skip_exact_double(1021, stream));
            ASSERT_EQ(E_OK, codec.dec->read_exact_double(values, 10, stream));
            for (int i = 0; i < 10; i++)
                EXPECT_EQ(sample(type, 1021 + i),
                          cast_bits<uint64_t>(values[i]));
            ASSERT_EQ(E_OK, codec.dec->skip_double(2000, actual, stream));
        }
        EXPECT_EQ(1020, actual);
        EXPECT_FALSE(codec.dec->has_remaining(stream));
    }
}

}  // namespace
}  // namespace storage
