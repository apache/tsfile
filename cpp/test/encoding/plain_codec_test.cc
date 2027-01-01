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
#include <cstdio>
#include <ctime>
#include <limits>
#include <vector>

#ifdef _WIN32
#include <process.h>
#else
#include <unistd.h>
#endif

#include "common/datatype/date_converter.h"
#include "common/schema.h"
#include "common/tablet.h"
#include "encoding/plain_decoder.h"
#include "encoding/plain_encoder.h"
#include "file/write_file.h"
#include "reader/qds_without_timegenerator.h"
#include "reader/tsfile_reader.h"
#include "writer/tsfile_table_writer.h"

namespace storage {

TEST(PlainEncoderDecoderTest, EncodeDecodeBool) {
    PlainEncoder encoder;
    PlainDecoder decoder;
    common::ByteStream stream(1024, common::MOD_DEFAULT);
    bool original = true;
    bool decoded = false;

    encoder.encode(original, stream);
    decoder.read_boolean(decoded, stream);

    EXPECT_EQ(original, decoded);
}

TEST(PlainEncoderDecoderTest, EncodeDecodeInt32) {
    PlainEncoder encoder;
    PlainDecoder decoder;
    common::ByteStream stream(1024, common::MOD_DEFAULT);
    int32_t original = 12345;
    int32_t decoded = 0;

    encoder.encode(original, stream);
    decoder.read_int32(decoded, stream);

    EXPECT_EQ(original, decoded);
}

TEST(PlainEncoderDecoderTest, EncodeDecodeMinusInt32) {
    PlainEncoder encoder;
    PlainDecoder decoder;
    common::ByteStream stream(1024, common::MOD_DEFAULT);
    int32_t original = -12345333;
    int32_t decoded = 0;
    encoder.encode(original, stream);
    decoder.read_int32(decoded, stream);
    EXPECT_EQ(original, decoded);
}

TEST(PlainEncoderDecoderTest, EncodeDecodeMinusInt64) {
    PlainEncoder encoder;
    PlainDecoder decoder;
    common::ByteStream stream(1024, common::MOD_DEFAULT);
    int64_t original = -12345333;
    int64_t decoded = 0;
    encoder.encode(original, stream);
    decoder.read_int64(decoded, stream);
    EXPECT_EQ(original, decoded);
}

TEST(PlainEncoderDecoderTest, EncodeDecodeInt64) {
    PlainEncoder encoder;
    PlainDecoder decoder;
    common::ByteStream stream(1024, common::MOD_DEFAULT);
    int64_t original = 123456789012345LL;
    int64_t decoded = 0;

    encoder.encode(original, stream);
    decoder.read_int64(decoded, stream);

    EXPECT_EQ(original, decoded);
}

TEST(PlainEncoderDecoderTest, EncodeDecodeFloat) {
    PlainEncoder encoder;
    PlainDecoder decoder;
    common::ByteStream stream(1024, common::MOD_DEFAULT);
    float original = 123.45f;
    float decoded = 0.0f;

    encoder.encode(original, stream);
    decoder.read_float(decoded, stream);

    EXPECT_FLOAT_EQ(original, decoded);
}

TEST(PlainEncoderDecoderTest, EncodeDecodeDouble) {
    PlainEncoder encoder;
    PlainDecoder decoder;
    common::ByteStream stream(1024, common::MOD_DEFAULT);
    double original = 123.456789;
    double decoded = 0.0;

    encoder.encode(original, stream);
    decoder.read_double(decoded, stream);

    EXPECT_DOUBLE_EQ(original, decoded);
}

// Regression: read_batch_int64/float/double used to dereference
// in.get_wrapped_buf() unconditionally, which is null for a normal paged
// ByteStream. Verify the fallback path produces correct results.
TEST(PlainEncoderDecoderTest, ReadBatchInt64PagedStream) {
    PlainEncoder encoder;
    PlainDecoder decoder;
    // Tiny page size forces multi-page write so the stream is paged, not
    // wrapped.
    common::ByteStream stream(16, common::MOD_DEFAULT);
    const int N = 32;
    int64_t values[N];
    for (int i = 0; i < N; i++) {
        values[i] = static_cast<int64_t>(i) * 7 - 3;
        encoder.encode(values[i], stream);
    }
    int64_t out[N];
    int actual = 0;
    EXPECT_EQ(decoder.read_batch_int64(out, N, actual, stream), common::E_OK);
    EXPECT_EQ(actual, N);
    for (int i = 0; i < N; i++) {
        EXPECT_EQ(out[i], values[i]) << "mismatch at " << i;
    }
}

TEST(PlainEncoderDecoderTest, ReadBatchFloatPagedStream) {
    PlainEncoder encoder;
    PlainDecoder decoder;
    common::ByteStream stream(16, common::MOD_DEFAULT);
    const int N = 32;
    float values[N];
    for (int i = 0; i < N; i++) {
        values[i] = static_cast<float>(i) * 0.5f - 1.25f;
        encoder.encode(values[i], stream);
    }
    float out[N];
    int actual = 0;
    EXPECT_EQ(decoder.read_batch_float(out, N, actual, stream), common::E_OK);
    EXPECT_EQ(actual, N);
    for (int i = 0; i < N; i++) {
        EXPECT_FLOAT_EQ(out[i], values[i]);
    }
}

// Regression: encode_batch(const double*) used to reinterpret_cast to
// int64_t* and dispatch into the int64 path, which read the doubles through
// an int64_t pointer — a strict-aliasing violation under -O.  The dedicated
// double path now memcpys per element; verify a full round-trip through it.
TEST(PlainEncoderDecoderTest, EncodeBatchDoubleRoundTrip) {
    PlainEncoder encoder;
    PlainDecoder decoder;
    common::ByteStream stream(1024, common::MOD_DEFAULT);
    const uint32_t N = 64;
    double values[N];
    for (uint32_t i = 0; i < N; i++) {
        values[i] = static_cast<double>(i) * 0.125 - 3.14;
    }
    ASSERT_EQ(encoder.encode_batch(values, N, stream), common::E_OK);

    double out[N];
    int actual = 0;
    EXPECT_EQ(decoder.read_batch_double(out, N, actual, stream), common::E_OK);
    EXPECT_EQ(actual, static_cast<int>(N));
    for (uint32_t i = 0; i < N; i++) {
        EXPECT_DOUBLE_EQ(out[i], values[i]) << "mismatch at " << i;
    }
}

TEST(PlainEncoderDecoderTest, ReadBatchDoublePagedStream) {
    PlainEncoder encoder;
    PlainDecoder decoder;
    common::ByteStream stream(16, common::MOD_DEFAULT);
    const int N = 32;
    double values[N];
    for (int i = 0; i < N; i++) {
        values[i] = static_cast<double>(i) * 1.25 + 3.14;
        encoder.encode(values[i], stream);
    }
    double out[N];
    int actual = 0;
    EXPECT_EQ(decoder.read_batch_double(out, N, actual, stream), common::E_OK);
    EXPECT_EQ(actual, N);
    for (int i = 0; i < N; i++) {
        EXPECT_DOUBLE_EQ(out[i], values[i]);
    }
}

namespace {

std::vector<uint8_t> read_all_stream_bytes(const common::ByteStream& stream) {
    std::vector<uint8_t> out;
    out.reserve(stream.total_size());
    common::ByteStream::BufferIterator it = stream.init_buffer_iterator();
    while (true) {
        common::ByteStream::Buffer buf = it.get_next_buf();
        if (buf.buf_ == nullptr) break;
        const uint8_t* ptr = reinterpret_cast<const uint8_t*>(buf.buf_);
        out.insert(out.end(), ptr, ptr + buf.len_);
    }
    return out;
}

}  // namespace

TEST(PlainEncoderDecoderTest,
     EncodeBatchInt32MatchesScalarAndJavaVarintTransitions) {
    // Java ReadWriteForEncodingUtils.writeVarInt known ZigZag+LEB128 vectors.
    struct RefVector {
        int32_t value;
        std::vector<uint8_t> expected;
    };
    const std::vector<RefVector> refs = {
        {0, {0x00}},
        {-1, {0x01}},
        {1, {0x02}},
        {63, {0x7E}},
        {-64, {0x7F}},
        {64, {0x80, 0x01}},
        {-65, {0x81, 0x01}},
        {std::numeric_limits<int32_t>::max(), {0xFE, 0xFF, 0xFF, 0xFF, 0x0F}},
        {std::numeric_limits<int32_t>::min(), {0xFF, 0xFF, 0xFF, 0xFF, 0x0F}},
    };
    PlainEncoder batch_enc;
    for (const auto& r : refs) {
        common::ByteStream s(64, common::MOD_DEFAULT);
        ASSERT_EQ(batch_enc.encode_batch(&r.value, 1, s), common::E_OK);
        EXPECT_EQ(read_all_stream_bytes(s), r.expected) << "val=" << r.value;
    }

    // Cover every varint length transition (1..5 bytes), both signs, INT32
    // extremes, and valid DATE integers (YYYYMMDD).
    std::tm date1{};
    date1.tm_year = 1970 - 1900;
    date1.tm_mon = 0;
    date1.tm_mday = 1;
    std::tm date2{};
    date2.tm_year = 2026 - 1900;
    date2.tm_mon = 11;
    date2.tm_mday = 31;
    std::tm date3{};
    date3.tm_year = 2037 - 1900;
    date3.tm_mon = 11;
    date3.tm_mday = 31;
    int32_t d1 = 0, d2 = 0, d3 = 0;
    ASSERT_EQ(common::DateConverter::date_to_int(date1, d1), common::E_OK);
    ASSERT_EQ(common::DateConverter::date_to_int(date2, d2), common::E_OK);
    ASSERT_EQ(common::DateConverter::date_to_int(date3, d3), common::E_OK);

    const std::vector<int32_t> values = {
        0,
        -1,
        1,
        63,
        -64,
        64,
        -65,
        8191,
        -8192,
        8192,
        -8193,
        1048575,
        -1048576,
        1048576,
        -1048577,
        134217727,
        -134217728,
        134217728,
        -134217729,
        std::numeric_limits<int32_t>::max(),
        std::numeric_limits<int32_t>::max() - 1,
        std::numeric_limits<int32_t>::min(),
        std::numeric_limits<int32_t>::min() + 1,
        d1,
        d2,
        d3,
        10000101,
    };

    common::ByteStream scalar_stream(1024, common::MOD_DEFAULT);
    PlainEncoder scalar_enc;
    for (int32_t v : values) {
        ASSERT_EQ(scalar_enc.encode(v, scalar_stream), common::E_OK);
    }
    const auto expected_bytes = read_all_stream_bytes(scalar_stream);

    common::ByteStream batch_stream(1024, common::MOD_DEFAULT);
    ASSERT_EQ(
        batch_enc.encode_batch(
            values.data(), static_cast<uint32_t>(values.size()), batch_stream),
        common::E_OK);
    EXPECT_EQ(read_all_stream_bytes(batch_stream), expected_bytes);
}

TEST(PlainEncoderDecoderTest, EncodeBatchInt32BoundaryCrossingAndFallback) {
    const std::vector<int32_t> values = {
        0,
        -1,
        63,
        -64,
        64,
        -65,
        8191,
        -8192,
        8192,
        -8193,
        19700101,
        20261231,
        std::numeric_limits<int32_t>::max(),
        std::numeric_limits<int32_t>::min(),
        1234567,
        -7654321,
        17,
        -18,
        99991231,
    };
    common::ByteStream ref_stream(1024, common::MOD_DEFAULT);
    PlainEncoder ref_enc;
    for (int32_t v : values) {
        ASSERT_EQ(ref_enc.encode(v, ref_stream), common::E_OK);
    }
    const auto expected_bytes = read_all_stream_bytes(ref_stream);

    // 1) Page size 16 with prefill offsets [11..15] forces a multi-byte varint
    //    to cross the page boundary cleanly.
    // 2) Page size 4 (< 5) exercises scalar fallback on every value.
    for (uint32_t page_size : {16u, 4u}) {
        const std::vector<uint32_t> prefills =
            (page_size == 16u) ? std::vector<uint32_t>{0, 11, 12, 13, 14, 15}
                               : std::vector<uint32_t>{0, 1, 2, 3};
        for (uint32_t prefill : prefills) {
            common::ByteStream s(page_size, common::MOD_DEFAULT);
            PlainEncoder enc;
            for (uint32_t p = 0; p < prefill; ++p) {
                ASSERT_EQ(enc.encode(static_cast<int32_t>(p), s), common::E_OK);
            }
            ASSERT_EQ(enc.encode_batch(values.data(),
                                       static_cast<uint32_t>(values.size()), s),
                      common::E_OK);
            if (prefill == 0) {
                EXPECT_EQ(read_all_stream_bytes(s), expected_bytes);
            }

            PlainDecoder dec;
            for (uint32_t p = 0; p < prefill; ++p) {
                int32_t pv = -1;
                ASSERT_EQ(dec.read_int32(pv, s), common::E_OK);
                EXPECT_EQ(pv, static_cast<int32_t>(p));
            }
            std::vector<int32_t> got(values.size());
            int actual = 0;
            ASSERT_EQ(dec.read_batch_int32(
                          got.data(), static_cast<int>(got.size()), actual, s),
                      common::E_OK);
            EXPECT_EQ(actual, static_cast<int>(values.size()));
            EXPECT_EQ(got, values)
                << "page_size=" << page_size << " prefill=" << prefill;
            EXPECT_FALSE(dec.has_remaining(s));
        }
    }
    (void)expected_bytes;
}

TEST(PlainEncoderDecoderTest, EncodeBatchInt32SmallResetAndErrorPropagation) {
    PlainEncoder enc;
    common::ByteStream s(64, common::MOD_DEFAULT);
    EXPECT_EQ(enc.encode_batch(static_cast<const int32_t*>(nullptr), 0, s),
              common::E_OK);
    EXPECT_EQ(s.total_size(), 0u);
    EXPECT_EQ(enc.encode_batch(static_cast<const int32_t*>(nullptr), 3, s),
              common::E_INVALID_ARG);

    for (uint32_t n : {1u, 2u, 3u, 5u, 7u}) {
        std::vector<int32_t> vals(n);
        for (uint32_t i = 0; i < n; ++i) {
            vals[i] = (i % 2 == 0) ? static_cast<int32_t>(i * 1000)
                                   : -static_cast<int32_t>(i * 1000 + 7);
        }
        common::ByteStream bs(64, common::MOD_DEFAULT);
        ASSERT_EQ(enc.encode_batch(vals.data(), n, bs), common::E_OK);
        ASSERT_EQ(enc.flush(bs), common::E_OK);
        enc.reset();
        PlainDecoder dec;
        std::vector<int32_t> out(n);
        int actual = 0;
        ASSERT_EQ(
            dec.read_batch_int32(out.data(), static_cast<int>(n), actual, bs),
            common::E_OK);
        EXPECT_EQ(actual, static_cast<int>(n));
        EXPECT_EQ(out, vals);
    }

    // OOM propagation on initial page allocation.
    std::vector<int32_t> vals = {1, 2, 3, 4};
    common::ByteStream oom_s(64, common::MOD_DEFAULT);
    common::TEST_fail_next_mem_alloc(common::MOD_DEFAULT);
    EXPECT_EQ(enc.encode_batch(vals.data(), 4, oom_s), common::E_OOM);
}

TEST(PlainEncoderDecoderTest, EncodeBatchInt32AndDateMultiPageTsFileRoundTrip) {
    libtsfile_init();
#ifdef _WIN32
    const int pid = _getpid();
#else
    const int pid = static_cast<int>(getpid());
#endif
    const std::string path =
        "plain_int32_date_test_" + std::to_string(pid) + ".tsfile";
    std::remove(path.c_str());

    const int kRows = 12000;
    {
        WriteFile write_file;
        int flags = O_WRONLY | O_CREAT | O_TRUNC;
#ifdef _WIN32
        flags |= O_BINARY;
#endif
        ASSERT_EQ(common::E_OK, write_file.create(path, flags, 0666));
        std::vector<MeasurementSchema*> cols;
        cols.push_back(new MeasurementSchema(
            "tag", common::STRING, common::PLAIN, common::UNCOMPRESSED));
        cols.push_back(new MeasurementSchema(
            "i32", common::INT32, common::PLAIN, common::UNCOMPRESSED));
        cols.push_back(new MeasurementSchema("dt", common::DATE, common::PLAIN,
                                             common::UNCOMPRESSED));
        std::vector<common::ColumnCategory> cats = {
            common::ColumnCategory::TAG, common::ColumnCategory::FIELD,
            common::ColumnCategory::FIELD};
        TableSchema schema("plain_tbl", cols, cats);
        TsFileTableWriter writer(&write_file, &schema);

        Tablet tablet(schema.get_table_name(), schema.get_measurement_names(),
                      schema.get_data_types(), schema.get_column_categories(),
                      kRows);
        for (int r = 0; r < kRows; ++r) {
            ASSERT_EQ(common::E_OK, tablet.add_timestamp(r, 3000LL + r));
            ASSERT_EQ(common::E_OK,
                      tablet.add_value(r, "tag", common::String("p0")));
            const int32_t iv =
                (r % 5 == 0) ? -r * 1000 : (r * 131 + (r % 2 ? 1 : -1));
            const int32_t dv = 20200101 + (r % 28);
            ASSERT_EQ(common::E_OK, tablet.add_value(r, "i32", iv));
            ASSERT_EQ(common::E_OK, tablet.add_value(r, "dt", dv));
        }
        ASSERT_EQ(common::E_OK, writer.write_table(tablet));
        ASSERT_EQ(common::E_OK, writer.close());
    }

    {
        TsFileReader reader;
        ASSERT_EQ(common::E_OK, reader.open(path));
        ResultSet* result = nullptr;
        ASSERT_EQ(common::E_OK, reader.query("plain_tbl", {"i32", "dt"}, 3000,
                                             3000 + kRows, result));
        int count = 0;
        bool has_next = false;
        while (common::E_OK == result->next(has_next) && has_next) {
            const int32_t expected_iv =
                (count % 5 == 0) ? -count * 1000
                                 : (count * 131 + (count % 2 ? 1 : -1));
            const int32_t expected_dv = 20200101 + (count % 28);
            EXPECT_EQ(result->get_int32_at(2), expected_iv);
            EXPECT_EQ(result->get_int32_at(3), expected_dv);
            ++count;
        }
        EXPECT_EQ(count, kRows);
        reader.destroy_query_data_set(result);
        reader.close();
    }
    std::remove(path.c_str());
    libtsfile_destroy();
}

}  // end namespace storage