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

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <limits>
#include <tuple>
#include <vector>

#include "common/config/config.h"
#include "common/record.h"
#include "common/tablet.h"
#include "file/write_file.h"
#include "reader/filter/field_filter.h"
#include "reader/filter/time_filter.h"
#include "reader/filter/time_operator.h"
#include "table_query_test_reader.h"
#include "writer/tsfile_table_writer.h"

#ifdef _WIN32
#include <process.h>
#else
#include <unistd.h>
#endif

namespace {
using namespace common;
using namespace storage;
using A = Expression;
using Rows = std::vector<std::vector<int64_t>>;
const int64_t kNull = INT64_MIN;

bool compare(double value, double literal, A::CompareOp op) {
    switch (op) {
        case A::CompareOp::EQ:
            return value == literal;
        case A::CompareOp::NE:
            return value != literal;
        case A::CompareOp::LT:
            return value < literal;
        case A::CompareOp::LE:
            return value <= literal;
        case A::CompareOp::GT:
            return value > literal;
        case A::CompareOp::GE:
            return value >= literal;
    }
    return false;
}

class FieldFilterRegressionTest
    : public ::testing::TestWithParam<std::tuple<bool, int>> {
   protected:
    void SetUp() override {
        libtsfile_init();
        saved_ = g_config_value_;
        g_config_value_.page_writer_max_point_num_ = 3;
        g_config_value_.parallel_read_enabled_ = std::get<0>(GetParam());
        // Parallel CTest processes can seed from the same clock tick.
#ifdef _WIN32
        const auto process_id = static_cast<uint64_t>(_getpid());
#else
        const auto process_id = static_cast<uint64_t>(getpid());
#endif
        static std::atomic<uint64_t> filename_counter{0};
        filename_ =
            "field_filter_regression_" +
            std::to_string(
                std::chrono::steady_clock::now().time_since_epoch().count()) +
            "_" + std::to_string(process_id) + "_" +
            std::to_string(filename_counter.fetch_add(1)) + ".tsfile";
    }
    void TearDown() override {
        std::remove(filename_.c_str());
        g_config_value_ = saved_;
        libtsfile_destroy();
    }
    void create(WriteFile& file) {
        int flags = O_WRONLY | O_CREAT | O_TRUNC;
#ifdef _WIN32
        flags |= O_BINARY;
#endif
        ASSERT_EQ(file.create(filename_, flags, 0666), E_OK);
    }
    Rows scan(const std::vector<std::string>& columns, A::Ptr filter,
              int offset = 0, int limit = -1,
              std::unique_ptr<Filter> time_filter = nullptr) {
        TableQueryTestReader reader;
        EXPECT_EQ(reader.open(filename_), E_OK);
        ResultSet* result = nullptr;
        EXPECT_EQ(reader.query_table("t", columns, std::move(time_filter),
                                     offset, limit, result, nullptr,
                                     filter.get(), std::get<1>(GetParam())),
                  E_OK);
        Rows rows;
        if (!result) return rows;
        EXPECT_EQ(result->get_metadata()->get_column_count(),
                  columns.size() + 1);
        bool next = false;
        int ret;
        while ((ret = result->next(next)) == E_OK && next) {
            if (std::get<1>(GetParam()) < 0) {
                std::vector<int64_t> values;
                for (uint32_t c = 1; c <= columns.size() + 1; ++c)
                    values.push_back(
                        result->is_null(c) ? kNull : result->get_int64_at(c));
                rows.push_back(std::move(values));
            } else {
                EXPECT_EQ(result->next(next), E_OK);
                EXPECT_TRUE(next);
                TsBlock* block = nullptr;
                EXPECT_EQ(result->get_next_tsblock(block), E_OK);
                if (!block) break;
                RowIterator iter(block);
                while (iter.has_next()) {
                    std::vector<int64_t> values;
                    for (uint32_t c = 0; c <= columns.size(); ++c) {
                        uint32_t len = 0;
                        bool null = false;
                        char* data = iter.read(c, &len, &null);
                        int64_t value = kNull;
                        if (!null) {
                            EXPECT_EQ(len, sizeof(value));
                            std::memcpy(&value, data, sizeof(value));
                        }
                        values.push_back(value);
                    }
                    rows.push_back(std::move(values));
                    iter.next();
                }
            }
        }
        EXPECT_EQ(ret, E_OK);
        EXPECT_FALSE(next);
        EXPECT_EQ(result->next(next), E_OK);
        EXPECT_FALSE(next);
        reader.destroy_query_data_set(result);
        return rows;
    }
    void write_floats() {
        const std::vector<ColumnSchema> columns{
            {"id", STRING, UNCOMPRESSED, PLAIN, ColumnCategory::TAG},
            {"v", INT64, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
            {"f", FLOAT, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
            {"d", DOUBLE, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD}};
        TableSchema schema("t", columns);
        WriteFile file;
        create(file);
        TsFileTableWriter writer(&file, &schema);
        // d0/d1 carry the floating-point values; d2 omits both float columns,
        // so every row of d2 presents NULL to the predicate.
        for (int device = 0; device < 3; ++device) {
            std::vector<std::string> names{"id", "v"};
            std::vector<TSDataType> types{STRING, INT64};
            std::vector<ColumnCategory> categories{ColumnCategory::TAG,
                                                   ColumnCategory::FIELD};
            if (device < 2) {
                names.push_back("f");
                types.push_back(FLOAT);
                categories.push_back(ColumnCategory::FIELD);
                names.push_back("d");
                types.push_back(DOUBLE);
                categories.push_back(ColumnCategory::FIELD);
            }
            Tablet tablet("t", names, types, categories, float_values_.size());
            const std::string id = "d" + std::to_string(device);
            for (uint32_t r = 0; r < float_values_.size(); ++r) {
                ASSERT_EQ(tablet.add_timestamp(r, r), E_OK);
                ASSERT_EQ(tablet.add_value(r, "id", id.c_str()), E_OK);
                ASSERT_EQ(tablet.add_value(r, "v", int64_t(device * 100 + r)),
                          E_OK);
                if (device < 2) {
                    ASSERT_EQ(tablet.add_value(r, "f", float(float_values_[r])),
                              E_OK);
                    ASSERT_EQ(tablet.add_value(r, "d", float_values_[r]), E_OK);
                }
            }
            ASSERT_EQ(writer.write_table(tablet), E_OK);
            ASSERT_EQ(writer.flush(), E_OK);
        }
        ASSERT_EQ(writer.close(), E_OK);
    }
    void write_missing_columns() {
        const std::vector<ColumnSchema> columns{
            {"id", STRING, UNCOMPRESSED, PLAIN, ColumnCategory::TAG},
            {"v", INT64, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
            {"absent", INT64, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
            {"s", STRING, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
            {"ghost", INT64, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
            {"__time_only_aligned_context__", INT64, UNCOMPRESSED, PLAIN,
             ColumnCategory::FIELD}};
        TableSchema schema("t", columns);
        WriteFile file;
        create(file);
        TsFileTableWriter writer(&file, &schema);
        for (int device = 0; device < 3; ++device) {
            std::vector<std::string> names{"id"};
            std::vector<TSDataType> types{STRING};
            std::vector<ColumnCategory> categories{ColumnCategory::TAG};
            if (device != 2) {
                names.push_back("v");
                types.push_back(INT64);
                categories.push_back(ColumnCategory::FIELD);
            }
            if (device != 0) {
                names.push_back("absent");
                types.push_back(INT64);
                categories.push_back(ColumnCategory::FIELD);
                names.push_back("s");
                types.push_back(STRING);
                categories.push_back(ColumnCategory::FIELD);
            }
            Tablet tablet("t", names, types, categories, 6);
            for (int r = 0; r < 6; ++r) {
                ASSERT_EQ(tablet.add_timestamp(r, r), E_OK);
                const std::string id = "d" + std::to_string(device);
                ASSERT_EQ(tablet.add_value(r, "id", id.c_str()), E_OK);
                if (device != 2)
                    ASSERT_EQ(
                        tablet.add_value(r, "v", int64_t(device * 100 + r)),
                        E_OK);
                if (device != 0) {
                    ASSERT_EQ(tablet.add_value(r, "absent",
                                               int64_t(device * 1000 + r)),
                              E_OK);
                    const std::string bytes =
                        r % 2 == 0 ? std::string("a\0b", 3) : "other";
                    ASSERT_EQ(tablet.add_value(
                                  r, "s", String(bytes.data(), bytes.size())),
                              E_OK);
                }
            }
            ASSERT_EQ(writer.write_table(tablet), E_OK);
            ASSERT_EQ(writer.flush(), E_OK);
        }
        ASSERT_EQ(writer.close(), E_OK);
    }
    void write_layouts(bool mixed) {
        const std::vector<ColumnSchema> columns{
            {"id", STRING, UNCOMPRESSED, PLAIN, ColumnCategory::TAG},
            {"anchor", INT64, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
            {"v", INT64, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
            {"w", INT64, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
            {"f", FLOAT, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
            {"flag", BOOLEAN, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
            {"s", STRING, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
            {"ghost", INT64, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD}};
        WriteFile file;
        create(file);
        TsFileWriter writer;
        ASSERT_EQ(writer.init(&file), E_OK);
        writer.set_generate_table_schema(false);
        ASSERT_EQ(
            writer.register_table(std::make_shared<TableSchema>("t", columns)),
            E_OK);
        // Explicit table schema + ordinary per-device registration writes
        // real table metadata with either independent or shared timestamps.
        for (int device = 0; device < 3; ++device) {
            const std::string name = "t.d" + std::to_string(device);
            const bool aligned = mixed && device % 2 == 0;
            std::vector<MeasurementSchema*> measurements;
            for (size_t c = 1; c + 1 < columns.size(); ++c)
                measurements.push_back(new MeasurementSchema(
                    columns[c].column_name_, columns[c].data_type_, PLAIN,
                    UNCOMPRESSED));
            ASSERT_EQ(
                aligned ? writer.register_aligned_timeseries(name, measurements)
                        : writer.register_timeseries(name, measurements),
                E_OK);
            for (int r = 0; r < 12; ++r) {
                const std::string bytes =
                    r % 2 == 0 ? std::string("a\0b", 3) : "other";
                TsRecord record(device * 20 + r, name);
                record.add_point("anchor", int64_t(device * 100 + r));
                if (device != 1 && r % 3 != 0)
                    record.add_point("v", int64_t(device * 1000 + r));
                if (r % 2 != 0)
                    record.add_point("w", int64_t(device * 1000 + r));
                if (r % 4 != 0)
                    record.add_point(
                        "f", r == 5 ? std::numeric_limits<float>::quiet_NaN()
                                    : float(r));
                if (r % 2 == 0) record.add_point("flag", r % 4 == 0);
                if (r % 3 != 1)
                    record.add_point("s", String(bytes.data(), bytes.size()));
                ASSERT_EQ(aligned ? writer.write_record_aligned(record)
                                  : writer.write_record(record),
                          E_OK);
                if (r % 4 == 3) ASSERT_EQ(writer.flush(), E_OK);
            }
        }
        ASSERT_EQ(writer.close(), E_OK);
    }
    ConfigValue saved_;
    std::string filename_;
    const std::vector<double> float_values_{
        1,
        std::numeric_limits<double>::quiet_NaN(),
        1,
        std::numeric_limits<double>::quiet_NaN(),
        1,
        1,
        1,
        std::numeric_limits<double>::infinity(),
        1,
        1,
        -std::numeric_limits<double>::infinity(),
        std::numeric_limits<double>::quiet_NaN()};
};

TEST_P(FieldFilterRegressionTest, NonAlignedAndMixedSourcesUseTheRowEvaluator) {
    auto make_filter = [](int predicate) -> A::Ptr {
        switch (predicate) {
            case 0:
                return A::compare("v", A::CompareOp::GE, A::Literal::int32(5));
            case 1:
                return A::is_null("v");
            case 2:
                return A::and_filter(A::is_not_null("v"),
                                     A::compare("w", A::CompareOp::LE,
                                                A::Literal::float64(1006)));
            case 3:
                return A::or_filter(
                    A::is_null("v"),
                    A::compare("f", A::CompareOp::LT, A::Literal::float64(6)));
            case 4:
                return A::not_filter(
                    A::compare("f", A::CompareOp::LT, A::Literal::int32(6)));
            case 5:
                return A::compare("flag", A::CompareOp::EQ,
                                  A::Literal::boolean(true));
            case 6:
                return A::compare("s", A::CompareOp::EQ,
                                  A::Literal::string(std::string("a\0b", 3)));
            case 7:
                return A::is_null("ghost");
            case 8:
                return A::compare("w", A::CompareOp::GT,
                                  A::Literal::int64(1000000));
            default:
                return A::is_not_null("anchor");
        }
    };
    for (bool mixed : {false, true}) {
        write_layouts(mixed);
        // With no projected/reference series carrying timestamps, an
        // independent device has no candidate rows. Aligned devices retain
        // their shared timestamps, including all-NULL projections.
        Rows missing, null_values;
        if (mixed) {
            for (int device : {0, 2}) {
                for (int r = 0; r < 12; ++r) {
                    missing.push_back({device * 20 + r, kNull});
                    if (r % 3 == 0)
                        null_values.push_back({device * 20 + r, kNull});
                }
            }
        }
        EXPECT_EQ(scan({"ghost"}, A::is_null("ghost")), missing);
        EXPECT_TRUE(scan({"ghost"}, A::is_not_null("ghost")).empty());
        EXPECT_EQ(scan({"v"}, A::is_null("v")), null_values);
        for (int window : {0, 1, 2, 3}) {
            const int64_t start = window == 1 ? 5 : window == 3 ? 100 : 0;
            const int64_t end = window == 1 ? 28 : window == 3 ? 200 : 11;
            for (int predicate = 0; predicate < 10; ++predicate) {
                Rows expected;
                for (int device = 0; device < 3; ++device) {
                    for (int r = 0; r < 12; ++r) {
                        const int64_t time = device * 20 + r;
                        if (window != 0 && (time < start || time > end))
                            continue;
                        const bool has_v = device != 1 && r % 3 != 0;
                        const bool has_w = r % 2 != 0;
                        const bool has_f = r % 4 != 0;
                        const bool less_f = r != 5 && r < 6;
                        const int64_t v = device * 1000 + r;
                        bool pass = false;
                        switch (predicate) {
                            case 0:
                                pass = has_v && v >= 5;
                                break;
                            case 1:
                                pass = !has_v;
                                break;
                            case 2:
                                pass = has_v && has_w && v <= 1006;
                                break;
                            case 3:
                                pass = !has_v || (has_f && less_f);
                                break;
                            case 4:
                                pass = has_f && !less_f;
                                break;
                            case 5:
                                pass = r % 4 == 0;
                                break;
                            case 6:
                                pass = r % 3 != 1 && r % 2 == 0;
                                break;
                            case 7:
                                pass = true;
                                break;
                            case 8:
                                pass = false;
                                break;
                            default:
                                pass = true;
                                break;
                        }
                        if (pass)
                            expected.push_back({time, device * 100 + r,
                                                has_v ? v : kNull,
                                                device * 100 + r});
                    }
                }
                for (int offset : {0, 3}) {
                    SCOPED_TRACE(::testing::Message()
                                 << mixed << ":" << window << ":" << predicate
                                 << ":" << offset);
                    const size_t begin =
                        std::min(expected.size(), size_t(offset));
                    const size_t end_row =
                        offset == 0 ? expected.size()
                                    : std::min(expected.size(), begin + 4);
                    EXPECT_EQ(
                        scan({"anchor", "v", "anchor"}, make_filter(predicate),
                             offset, offset == 0 ? -1 : 4,
                             window == 0
                                 ? nullptr
                                 : std::unique_ptr<Filter>(
                                       TimeFilter::between(start, end, false))),
                        Rows(expected.begin() + begin,
                             expected.begin() + end_row));
                }
            }
        }
    }
}

TEST_P(FieldFilterRegressionTest, FloatingRangesUseDecodedValues) {
    g_config_value_.page_writer_max_point_num_ = 2;
    for (auto encoding : {RLE, TS_2DIFF, PLAIN}) {
        for (bool multi_page : {false, true}) {
            SCOPED_TRACE(::testing::Message()
                         << int(encoding) << ":" << multi_page);
            const std::vector<double> values =
                multi_page ? std::vector<double>{0, 0, 1.234, 1.234, 2, 2}
                           : std::vector<double>{1.234};
            std::vector<ColumnSchema> columns{
                {"v", INT64, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
                {"f", FLOAT, UNCOMPRESSED, encoding, ColumnCategory::FIELD},
                {"d", DOUBLE, UNCOMPRESSED, encoding, ColumnCategory::FIELD}};
            TableSchema schema("t", columns);
            {
                WriteFile file;
                create(file);
                TsFileTableWriter writer(&file, &schema);
                Tablet tablet("t", schema.get_measurement_names(),
                              schema.get_data_types(),
                              schema.get_column_categories(), values.size());
                for (uint32_t i = 0; i < values.size(); ++i) {
                    ASSERT_EQ(tablet.add_timestamp(i, i), E_OK);
                    ASSERT_EQ(tablet.add_value(i, "v", int64_t(i)), E_OK);
                    ASSERT_EQ(tablet.add_value(i, "f", float(values[i])), E_OK);
                    ASSERT_EQ(tablet.add_value(i, "d", values[i]), E_OK);
                }
                ASSERT_EQ(writer.write_table(tablet), E_OK);
                ASSERT_EQ(writer.close(), E_OK);
            }
            for (double literal : {1.23, 1.234}) {
                const Rows selected =
                    multi_page ? Rows{{2, 2}, {3, 3}} : Rows{{0, 0}};
                const Rows expected =
                    literal == (encoding == PLAIN ? 1.234 : 1.23) ? selected
                                                                  : Rows{};
                EXPECT_EQ(scan({"v"},
                               A::compare("f", A::CompareOp::EQ,
                                          A::Literal::float32(float(literal)))),
                          expected);
                EXPECT_EQ(scan({"v"}, A::compare("d", A::CompareOp::EQ,
                                                 A::Literal::float64(literal))),
                          expected);
            }
        }
    }
}

TEST_P(FieldFilterRegressionTest, FloatingStatisticsKeepNaNRowsCorrect) {
    write_floats();
    for (bool is_float : {true, false}) {
        for (auto op : {A::CompareOp::EQ, A::CompareOp::NE, A::CompareOp::LT,
                        A::CompareOp::LE, A::CompareOp::GT, A::CompareOp::GE}) {
            for (double literal :
                 {1.0, 2.0, std::numeric_limits<double>::quiet_NaN(),
                  std::numeric_limits<double>::infinity(),
                  -std::numeric_limits<double>::infinity()}) {
                SCOPED_TRACE(::testing::Message()
                             << is_float << ":" << int(op) << ":" << literal);
                auto filter =
                    A::compare(is_float ? "f" : "d", op,
                               is_float ? A::Literal::float32(float(literal))
                                        : A::Literal::float64(literal));
                Rows expected;
                for (int device = 0; device < 2; ++device)
                    for (uint32_t r = 0; r < float_values_.size(); ++r)
                        if (compare(float_values_[r], literal, op))
                            expected.push_back({r, device * 100 + r});
                EXPECT_EQ(scan({"v"}, std::move(filter)), expected);
            }
        }
    }
}

TEST_P(FieldFilterRegressionTest, RangesBindBothBoundsAndExcludeNulls) {
    write_floats();
    for (double upper : {2.0, -1.0, std::numeric_limits<double>::quiet_NaN()}) {
        for (bool outside : {false, true}) {
            for (bool negate : {false, true}) {
                auto expr = A::between("f", A::Literal::int32(1),
                                       A::Literal::float64(upper), outside);
                if (negate) expr = A::not_filter(std::move(expr));
                Rows expected;
                for (int device = 0; device < 2; ++device) {
                    for (uint32_t r = 0; r < float_values_.size(); ++r) {
                        const auto value = float_values_[r];
                        const bool selected =
                            outside ? value < 1.0 || value > upper
                                    : value >= 1.0 && value <= upper;
                        if (selected != negate)
                            expected.push_back({r, device * 100 + r});
                    }
                }
                EXPECT_EQ(scan({"v"}, std::move(expr)), expected);
            }
        }
    }
}

TEST_P(FieldFilterRegressionTest, NotPreservesFloatingNaNRowSemantics) {
    write_floats();
    // Control: d2 has no float data at all, so IS NULL must see all of its
    // rows. This proves the NULL device is actually part of the result stream
    // and that the NOT expectations below are not vacuous.
    Rows null_rows;
    for (uint32_t r = 0; r < float_values_.size(); ++r) {
        null_rows.push_back({r, 200 + r});
    }
    EXPECT_EQ(scan({"v"}, A::is_null("f")), null_rows);
    for (bool is_float : {true, false}) {
        for (auto op : {A::CompareOp::EQ, A::CompareOp::NE, A::CompareOp::LT,
                        A::CompareOp::LE, A::CompareOp::GT, A::CompareOp::GE}) {
            for (double literal :
                 {1.0, 2.0, std::numeric_limits<double>::quiet_NaN(),
                  std::numeric_limits<double>::infinity(),
                  -std::numeric_limits<double>::infinity()}) {
                SCOPED_TRACE(::testing::Message() << "not:" << is_float << ":"
                                                  << int(op) << ":" << literal);
                auto filter = A::not_filter(
                    A::compare(is_float ? "f" : "d", op,
                               is_float ? A::Literal::float32(float(literal))
                                        : A::Literal::float64(literal)));
                Rows expected;
                // Negation follows IEEE comparison semantics: NaN never
                // satisfies a comparison, so it always satisfies its
                // negation. NULL rows (device d2) satisfy neither form.
                for (int device = 0; device < 2; ++device)
                    for (uint32_t r = 0; r < float_values_.size(); ++r)
                        if (!compare(float_values_[r], literal, op))
                            expected.push_back({r, device * 100 + r});
                EXPECT_EQ(scan({"v"}, std::move(filter)), expected);
            }
        }
    }
}

TEST_P(FieldFilterRegressionTest, NumericLiteralsUseTheDeclaredColumnType) {
    write_floats();
    for (const std::string column : {"v", "f", "d"}) {
        for (const auto& literal :
             {A::Literal::int32(1), A::Literal::int64(1),
              A::Literal::float32(1), A::Literal::float64(1)}) {
            for (auto op :
                 {A::CompareOp::EQ, A::CompareOp::NE, A::CompareOp::LT,
                  A::CompareOp::LE, A::CompareOp::GT, A::CompareOp::GE}) {
                for (bool negate : {false, true}) {
                    SCOPED_TRACE(::testing::Message()
                                 << column << ":" << int(literal.type) << ":"
                                 << int(op) << ":" << negate);
                    auto filter = A::compare(column, op, literal);
                    if (negate) filter = A::not_filter(std::move(filter));
                    Rows expected;
                    for (int device = 0; device < 3; ++device) {
                        for (uint32_t r = 0; r < float_values_.size(); ++r) {
                            if (column != "v" && device == 2) continue;
                            const double value = column == "v"
                                                     ? device * 100 + r
                                                     : float_values_[r];
                            if (compare(value, 1, op) != negate)
                                expected.push_back({r, device * 100 + r});
                        }
                    }
                    EXPECT_EQ(scan({"v"}, std::move(filter)), expected);
                }
            }
        }
    }
}

TEST_P(FieldFilterRegressionTest, InvalidLiteralTypesFailBeforeReadingAnyData) {
    for (int contents : {0, 1, 2}) {
        {
            TableSchema schema(
                "t",
                {{"v", INT64, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
                 {"anchor", INT64, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
                 {"flag", BOOLEAN, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
                 {"s", STRING, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD}});
            WriteFile file;
            create(file);
            TsFileTableWriter writer(&file, &schema);
            if (contents > 0) {
                Tablet tablet("t", {"anchor", "v", "flag", "s"},
                              {INT64, INT64, BOOLEAN, STRING},
                              {ColumnCategory::FIELD, ColumnCategory::FIELD,
                               ColumnCategory::FIELD, ColumnCategory::FIELD},
                              2);
                for (int r = 0; r < 2; ++r) {
                    ASSERT_EQ(tablet.add_timestamp(r, r), E_OK);
                    ASSERT_EQ(tablet.add_value(r, "anchor", int64_t(r)), E_OK);
                    if (contents == 2) {
                        ASSERT_EQ(tablet.add_value(r, "v", int64_t(r + 1)),
                                  E_OK);
                        ASSERT_EQ(tablet.add_value(r, "flag", true), E_OK);
                        ASSERT_EQ(tablet.add_value(r, "s", "value"), E_OK);
                    }
                }
                ASSERT_EQ(writer.write_table(tablet), E_OK);
            }
            ASSERT_EQ(writer.close(), E_OK);
        }
        // Schema-only, all-NULL, and populated tables must reject the same
        // invalid types, including LIMIT 0 and both query overloads.
        for (int mode : {0, 1, 2}) {
            for (int shape = 0; shape < 6; ++shape) {
                SCOPED_TRACE(::testing::Message()
                             << contents << ":" << mode << ":" << shape);
                A::Ptr filter;
                if (shape == 0) {
                    filter = A::compare("v", A::CompareOp::EQ,
                                        A::Literal::string("wrong"));
                } else if (shape == 1) {
                    filter = A::compare("v", A::CompareOp::EQ,
                                        A::Literal::boolean(true));
                } else if (shape == 2) {
                    filter =
                        A::compare("s", A::CompareOp::EQ, A::Literal::int64(1));
                } else if (shape == 3) {
                    filter = A::compare("flag", A::CompareOp::EQ,
                                        A::Literal::int32(1));
                } else if (shape == 4) {
                    filter =
                        A::and_filter(A::compare("v", A::CompareOp::GT,
                                                 A::Literal::int64(100)),
                                      A::compare("v", A::CompareOp::EQ,
                                                 A::Literal::string("wrong")));
                } else {
                    filter = A::or_filter(
                        A::compare("v", A::CompareOp::GE, A::Literal::int64(0)),
                        A::compare("v", A::CompareOp::EQ,
                                   A::Literal::boolean(true)));
                }
                TsFileReader reader;
                ASSERT_EQ(reader.open(filename_), E_OK);
                ResultSet* result = nullptr;
                const int ret =
                    mode == 0
                        ? reader.query("t", {"v"}, INT64_MIN, INT64_MAX, result,
                                       nullptr, filter.get(),
                                       std::get<1>(GetParam()))
                        : reader.queryByRow("t", {"v"}, 0, mode == 1 ? 0 : -1,
                                            result, nullptr, filter.get(),
                                            std::get<1>(GetParam()));
                EXPECT_EQ(ret, E_NOT_SUPPORT);
                EXPECT_EQ(result, nullptr);
                if (result != nullptr) reader.destroy_query_data_set(result);
            }
        }
        const Rows expected = contents == 2 ? Rows{{0, 1}, {1, 2}} : Rows{};
        EXPECT_EQ(scan({"v"},
                       A::compare("v", A::CompareOp::GE, A::Literal::int32(1))),
                  expected);
    }
}

TEST_P(FieldFilterRegressionTest, IncompleteOrCannotBypassEvaluation) {
    write_floats();
    // Every row of every page satisfies the left operand, so page statistics
    // classify the page as a full match. The missing right operand must still
    // surface as an error instead of being silently accepted.
    auto filter = A::or_filter(
        A::compare("v", A::CompareOp::GE, A::Literal::int64(0)), nullptr);
    TsFileReader reader;
    ASSERT_EQ(reader.open(filename_), E_OK);
    ResultSet* result = nullptr;
    int ret = reader.queryByRow("t", {"v"}, 0, -1, result, nullptr,
                                filter.get(), std::get<1>(GetParam()));
    if (ret == E_OK) {
        ASSERT_NE(result, nullptr);
        bool next = false;
        int rows = 0;
        while ((ret = result->next(next)) == E_OK && next) {
            // Bound the loop: the broken path can stream rows indefinitely
            // instead of failing, which would otherwise hang the test.
            if (++rows > 1000) break;
        }
        reader.destroy_query_data_set(result);
        EXPECT_EQ(rows, 0) << "incomplete OR returned rows";
    }
    EXPECT_EQ(ret, E_INVALID_ARG);
}

TEST_P(FieldFilterRegressionTest,
       InvalidTreesCannotBypassEmptyTableOrZeroLimit) {
    for (bool populated : {false, true}) {
        {
            TableSchema schema("t", {{"v", INT64, UNCOMPRESSED, PLAIN,
                                      ColumnCategory::FIELD}});
            WriteFile file;
            create(file);
            TsFileTableWriter writer(&file, &schema);
            if (populated) {
                Tablet tablet("t", {"v"}, {INT64}, {ColumnCategory::FIELD}, 1);
                ASSERT_EQ(tablet.add_timestamp(0, 0), E_OK);
                ASSERT_EQ(tablet.add_value(0, "v", int64_t(1)), E_OK);
                ASSERT_EQ(writer.write_table(tablet), E_OK);
            }
            ASSERT_EQ(writer.close(), E_OK);
        }
        for (int mode : {0, 1, 2}) {
            for (int kind : {0, 1, 2}) {
                for (int negations : {0, 1, 2, 3}) {
                    for (bool malformed : {false, true}) {
                        SCOPED_TRACE(::testing::Message()
                                     << populated << ":" << mode << ":" << kind
                                     << ":" << negations << ":" << malformed);
                        auto left = A::is_not_null("v");
                        auto right = malformed ? A::Ptr() : A::is_null("v");
                        A::Ptr filter;
                        if (kind == 0) {
                            filter = A::and_filter(std::move(left),
                                                   std::move(right));
                        } else if (kind == 1) {
                            filter =
                                A::or_filter(std::move(left), std::move(right));
                        } else {
                            filter = A::not_filter(std::move(right));
                        }
                        for (int n = 0; n < negations; ++n)
                            filter = A::not_filter(std::move(filter));
                        TsFileReader reader;
                        ASSERT_EQ(reader.open(filename_), E_OK);
                        ResultSet* result = nullptr;
                        const int ret =
                            mode == 0
                                ? reader.query("t", {"v"}, INT64_MIN, INT64_MAX,
                                               result, nullptr, filter.get(),
                                               std::get<1>(GetParam()))
                                : reader.queryByRow("t", {"v"}, 0,
                                                    mode == 2 ? 0 : -1, result,
                                                    nullptr, filter.get(),
                                                    std::get<1>(GetParam()));
                        EXPECT_EQ(ret, malformed ? E_INVALID_ARG : E_OK);
                        if (malformed) EXPECT_EQ(result, nullptr);
                        if (result != nullptr) {
                            if (!malformed) {
                                bool next = false;
                                EXPECT_EQ(result->next(next), E_OK);
                                const bool matches =
                                    (kind != 0) != (negations % 2 != 0);
                                EXPECT_EQ(next,
                                          populated && mode != 2 && matches);
                            }
                            reader.destroy_query_data_set(result);
                        }
                    }
                }
            }
        }
    }
}

TEST_P(FieldFilterRegressionTest,
       MissingFieldNamedLikeInternalContextRemainsNull) {
    write_missing_columns();
    const std::string internal_name = "__time_only_aligned_context__";
    for (const auto& columns :
         {std::vector<std::string>{}, std::vector<std::string>{"ghost"},
          std::vector<std::string>{internal_name},
          std::vector<std::string>{"ghost", internal_name},
          std::vector<std::string>{"v", internal_name}}) {
        Rows expected;
        for (int device = 0; device < 3; ++device) {
            for (int r = 0; r < 6; ++r) {
                std::vector<int64_t> row{r};
                for (const auto& column : columns)
                    row.push_back(column == "v" && device != 2
                                      ? device * 100 + r
                                      : kNull);
                expected.push_back(std::move(row));
            }
        }
        EXPECT_EQ(scan(columns, A::is_null(internal_name)), expected);
        EXPECT_EQ(scan(columns, A::is_null("ghost")), expected);
        EXPECT_TRUE(scan(columns, A::is_not_null(internal_name)).empty());
    }
}

TEST_P(FieldFilterRegressionTest,
       RealFieldNamedLikeInternalContextRetainsValues) {
    const std::string internal_name = "__time_only_aligned_context__";
    TableSchema schema(
        "t",
        {{"v", INT64, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
         {internal_name, INT64, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
         {"ghost", INT64, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD}});
    WriteFile file;
    create(file);
    TsFileTableWriter writer(&file, &schema);
    Tablet tablet("t", {"v", internal_name}, {INT64, INT64},
                  {ColumnCategory::FIELD, ColumnCategory::FIELD}, 6);
    Rows nulls, nonnulls;
    for (int r = 0; r < 6; ++r) {
        ASSERT_EQ(tablet.add_timestamp(r, r), E_OK);
        ASSERT_EQ(tablet.add_value(r, "v", int64_t(r)), E_OK);
        if (r % 3 == 0) {
            nulls.push_back({r, r, kNull, kNull});
        } else {
            ASSERT_EQ(tablet.add_value(r, internal_name, int64_t(100 + r)),
                      E_OK);
            nonnulls.push_back({r, r, kNull, 100 + r});
        }
    }
    ASSERT_EQ(writer.write_table(tablet), E_OK);
    ASSERT_EQ(writer.close(), E_OK);
    // The absent ghost column forces the row fallback, where the actual
    // same-named FIELD must still be read rather than treated as internal.
    const std::vector<std::string> columns{"v", "ghost", internal_name};
    EXPECT_EQ(scan(columns, A::is_null(internal_name)), nulls);
    EXPECT_EQ(scan(columns, A::is_not_null(internal_name)), nonnulls);
}

TEST_P(FieldFilterRegressionTest, PagePlanResumesAcrossSmallTsBlocks) {
    g_config_value_.page_writer_max_point_num_ = 32;
    g_config_value_.tsblock_max_memory_ = 128;
    const std::vector<ColumnSchema> columns{
        {"v", INT64, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
        {"w", INT64, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD}};
    TableSchema schema("t", columns);
    WriteFile file;
    create(file);
    TsFileTableWriter writer(&file, &schema);
    Tablet tablet("t", schema.get_measurement_names(), schema.get_data_types(),
                  schema.get_column_categories(), 96);
    Rows all, selected;
    for (int r = 0; r < 96; ++r) {
        ASSERT_EQ(tablet.add_timestamp(r, r), E_OK);
        ASSERT_EQ(tablet.add_value(r, "v", int64_t(r)), E_OK);
        ASSERT_EQ(tablet.add_value(r, "w", int64_t(-r)), E_OK);
        all.push_back({r, r, -r, r});
        if (r >= 31 && r < 65) selected.push_back({r, r, -r, r});
    }
    ASSERT_EQ(writer.write_table(tablet), E_OK);
    ASSERT_EQ(writer.close(), E_OK);
    EXPECT_EQ(scan({"v", "w", "v"}, nullptr), all);
    EXPECT_EQ(scan({"v", "w", "v"}, A::is_not_null("v")), all);
    auto filter =
        A::and_filter(A::compare("v", A::CompareOp::GE, A::Literal::int64(31)),
                      A::compare("v", A::CompareOp::LT, A::Literal::int64(65)));
    EXPECT_EQ(scan({"v", "w", "v"}, std::move(filter)), selected);
    Rows single_column;
    for (int r = 0; r < 96; ++r) single_column.push_back({r, r});
    EXPECT_EQ(scan({"v"}, A::is_not_null("v")), single_column);
    EXPECT_EQ(scan({"v", "w", "v"}, A::is_not_null("v"), 29, 38),
              Rows(all.begin() + 29, all.begin() + 67));
}

TEST_P(FieldFilterRegressionTest,
       EmptyFieldMaskResumesIntoPartialAndFullPages) {
    g_config_value_.page_writer_max_point_num_ = 8;
    g_config_value_.tsblock_max_memory_ = 64;
    TableSchema schema(
        "t", {{"v", INT64, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
              {"flag", INT64, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
              {"w", INT64, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD}});
    WriteFile file;
    create(file);
    TsFileTableWriter writer(&file, &schema);
    Tablet tablet("t", schema.get_measurement_names(), schema.get_data_types(),
                  schema.get_column_categories(), 24);
    Rows expected;
    for (int r = 0; r < 24; ++r) {
        ASSERT_EQ(tablet.add_timestamp(r, r), E_OK);
        const int64_t value = r < 16 ? r % 8 : r - 6;
        const int64_t flag = r < 8 ? int64_t(r < 4) : 1;
        ASSERT_EQ(tablet.add_value(r, "v", value), E_OK);
        ASSERT_EQ(tablet.add_value(r, "flag", flag), E_OK);
        ASSERT_EQ(tablet.add_value(r, "w", int64_t(1000 + r)), E_OK);
        if (value >= 4 && flag == 1) expected.push_back({r, 1000 + r});
    }
    ASSERT_EQ(writer.write_table(tablet), E_OK);
    ASSERT_EQ(writer.close(), E_OK);
    const auto make_filter = [] {
        return A::and_filter(
            A::compare("v", A::CompareOp::GE, A::Literal::int64(4)),
            A::compare("flag", A::CompareOp::EQ, A::Literal::int64(1)));
    };
    // The first page passes both independent statistics checks, but the
    // conjunction matches no row. Its output-only w column stays undecoded.
    EXPECT_EQ(scan({"w"}, make_filter()), expected);
    EXPECT_EQ(scan({"w"}, make_filter(), 3, 6),
              Rows(expected.begin() + 3, expected.begin() + 9));
    EXPECT_EQ(scan({"w"}, make_filter(), 1, 4,
                   std::unique_ptr<Filter>(TimeFilter::between(14, 20, false))),
              Rows(expected.begin() + 3, expected.begin() + 7));
}

TEST_P(FieldFilterRegressionTest, MissingFilterAndProjectionColumnsAreNull) {
    write_missing_columns();
    Rows null_filter, missing_projection;
    for (int d = 0; d < 2; ++d)
        for (int r = 0; r < 6; ++r) {
            if (d == 0) null_filter.push_back({r, r, kNull, r});
            missing_projection.push_back(
                {r, d == 0 ? kNull : d * 1000 + r, d * 100 + r});
        }
    EXPECT_EQ(scan({"v", "absent", "v"}, A::is_null("absent")), null_filter);
    EXPECT_EQ(scan({"absent", "v"}, A::is_not_null("v")), missing_projection);
    auto filter =
        A::or_filter(A::is_null("absent"),
                     A::compare("v", A::CompareOp::LT, A::Literal::int64(102)));
    Rows either;
    for (int r = 0; r < 6; ++r) either.push_back({r, r});
    either.push_back({0, 100});
    either.push_back({1, 101});
    EXPECT_EQ(scan({"v"}, std::move(filter)), either);
    EXPECT_EQ(scan({"v"}, A::not_filter(A::compare("v", A::CompareOp::LE,
                                                   A::Literal::int64(1)))),
              (Rows{{2, 2},
                    {3, 3},
                    {4, 4},
                    {5, 5},
                    {0, 100},
                    {1, 101},
                    {2, 102},
                    {3, 103},
                    {4, 104},
                    {5, 105}}));
}

TEST_P(FieldFilterRegressionTest, MissingStringFilterPreservesBinaryValues) {
    write_missing_columns();
    Rows expected;
    for (int d = 1; d < 3; ++d)
        for (int r : {0, 2, 4})
            expected.push_back({r, d == 2 ? kNull : d * 100 + r});
    EXPECT_EQ(
        scan({"v"}, A::compare("s", A::CompareOp::EQ,
                               A::Literal::string(std::string("a\0b", 3)))),
        expected);
}

TEST_P(FieldFilterRegressionTest, AllMissingColumnsUseSharedTimestamps) {
    write_missing_columns();
    Rows expected;
    for (int d = 0; d < 3; ++d)
        for (int r = 0; r < 6; ++r) expected.push_back({r, kNull});
    EXPECT_EQ(scan({"ghost"}, A::is_null("ghost")), expected);
    EXPECT_TRUE(scan({"ghost"}, A::is_not_null("ghost")).empty());
    EXPECT_EQ(scan({"ghost"}, A::is_null("ghost"), 3, 4,
                   std::unique_ptr<Filter>(TimeFilter::between(1, 4, false))),
              (Rows{{4, kNull}, {1, kNull}, {2, kNull}, {3, kNull}}));
}

TEST_P(FieldFilterRegressionTest,
       MissingColumnsApplyOffsetAfterFilterAcrossDevices) {
    write_missing_columns();
    for (int offset : {0, 3, 5, 6, 8, 20}) {
        auto filter = A::or_filter(
            A::is_null("absent"),
            A::compare("v", A::CompareOp::LT, A::Literal::int64(102)));
        Rows expected{{0, 0}, {1, 1}, {2, 2},   {3, 3},
                      {4, 4}, {5, 5}, {0, 100}, {1, 101}};
        const size_t start = std::min(expected.size(), size_t(offset));
        expected =
            Rows(expected.begin() + start,
                 expected.begin() + std::min(expected.size(), start + 3));
        EXPECT_EQ(scan({"v"}, std::move(filter), offset, 3), expected);
    }
}

// A TsBlock whose capacity is below the decoder's fixed 129-row batch used to
// stall the first ResultSet::next() forever: the single-column aligned decode
// demanded a full batch before consuming input, so no block could ever be
// filled and the caller retried without progress.
TEST_P(FieldFilterRegressionTest, SmallTsBlockCapacityResumesAlignedReads) {
    g_config_value_.page_writer_max_point_num_ = 5;
    g_config_value_.tsblock_max_memory_ = 128;
    TableSchema schema(
        "t", {{"id", STRING, UNCOMPRESSED, PLAIN, ColumnCategory::TAG},
              {"v", INT64, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
              {"w", INT64, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD},
              {"ghost", INT64, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD}});
    WriteFile file;
    create(file);
    TsFileTableWriter writer(&file, &schema);
    for (int chunk = 0; chunk < 3; ++chunk)
        for (int device = 0; device < 3; ++device) {
            std::vector<std::string> names{"id", "w"};
            std::vector<TSDataType> types{STRING, INT64};
            std::vector<ColumnCategory> categories{ColumnCategory::TAG,
                                                   ColumnCategory::FIELD};
            if (device != 1) {
                names.push_back("v");
                types.push_back(INT64);
                categories.push_back(ColumnCategory::FIELD);
            }
            Tablet tablet("t", names, types, categories, 7);
            const std::string id = "d" + std::to_string(device);
            for (int r = 0; r < 7; ++r) {
                const int t = chunk * 7 + r;
                ASSERT_EQ(tablet.add_timestamp(r, t), E_OK);
                ASSERT_EQ(tablet.add_value(r, "id", id.c_str()), E_OK);
                if (t % 3 != 0) {
                    ASSERT_EQ(
                        tablet.add_value(r, "w", int64_t(device * 1000 + t)),
                        E_OK);
                }
                if (device != 1 && t % 4 != 0) {
                    ASSERT_EQ(
                        tablet.add_value(r, "v", int64_t(device * 100 + t)),
                        E_OK);
                }
            }
            ASSERT_EQ(writer.write_table(tablet), E_OK);
            ASSERT_EQ(writer.flush(), E_OK);
        }
    ASSERT_EQ(writer.close(), E_OK);

    Rows expected;
    for (int device = 0; device < 3; ++device)
        for (int t = 0; t < 21; ++t) {
            const int64_t v =
                (device != 1 && t % 4 != 0) ? device * 100 + t : kNull;
            const int64_t w = t % 3 != 0 ? device * 1000 + t : kNull;
            expected.push_back({t, v, kNull, w});
        }
    // The bug is completeness, not the device interleaving of the output.
    Rows actual = scan({"v", "ghost", "w"}, nullptr);
    std::sort(actual.begin(), actual.end());
    std::sort(expected.begin(), expected.end());
    EXPECT_EQ(actual, expected);
}

// Table scans now own Arrow batches. The legacy TsBlock scratch budget must
// neither truncate rows nor constrain the public output batch size.
TEST_P(FieldFilterRegressionTest, LegacyTsBlockCapacityDoesNotConstrainArrow) {
    g_config_value_.tsblock_max_memory_ = 8;
    write_missing_columns();
    Rows actual = scan({"v", "ghost"}, nullptr);
    ASSERT_FALSE(actual.empty());
    for (const auto& row : actual) EXPECT_EQ(row[2], kNull);
}

// A wide row used to stall a TimeBetween scan with a tiny TsBlock budget.
// The Arrow cursor must now deliver the complete inclusive time range.
TEST_P(FieldFilterRegressionTest, WideTimeRangeIgnoresLegacyTsBlockCapacity) {
    g_config_value_.tsblock_max_memory_ = 8;
    const int kTags = 10;
    const int kFields = 100;
    const int kRows = 100;
    const int64_t kBase = 1000000;

    std::vector<ColumnSchema> columns;
    for (int t = 0; t < kTags; ++t)
        columns.emplace_back("tag" + std::to_string(t), STRING, UNCOMPRESSED,
                             PLAIN, ColumnCategory::TAG);
    for (int f = 0; f < kFields; ++f)
        columns.emplace_back("f" + std::to_string(f), INT64, UNCOMPRESSED,
                             PLAIN, ColumnCategory::FIELD);
    TableSchema schema("t", columns);

    WriteFile file;
    create(file);
    TsFileTableWriter writer(&file, &schema);
    std::vector<std::string> names;
    std::vector<TSDataType> types;
    std::vector<ColumnCategory> categories;
    for (int t = 0; t < kTags; ++t) {
        names.push_back("tag" + std::to_string(t));
        types.push_back(STRING);
        categories.push_back(ColumnCategory::TAG);
    }
    for (int f = 0; f < kFields; ++f) {
        names.push_back("f" + std::to_string(f));
        types.push_back(INT64);
        categories.push_back(ColumnCategory::FIELD);
    }
    Tablet tablet("t", names, types, categories, kRows);
    for (int r = 0; r < kRows; ++r) {
        ASSERT_EQ(tablet.add_timestamp(r, kBase + r), E_OK);
        for (int t = 0; t < kTags; ++t) {
            const std::string v = "tag" + std::to_string(t) + "_v";
            ASSERT_EQ(tablet.add_value(r, t, v.c_str()), E_OK);
        }
        for (int f = 0; f < kFields; ++f)
            ASSERT_EQ(
                tablet.add_value(r, kTags + f, static_cast<int64_t>(r + f)),
                E_OK);
    }
    ASSERT_EQ(writer.write_table(tablet), E_OK);
    ASSERT_EQ(writer.close(), E_OK);

    std::vector<std::string> query_columns;
    for (int t = 0; t < kTags; ++t)
        query_columns.push_back("tag" + std::to_string(t));
    for (int f = 0; f < kFields; ++f)
        query_columns.push_back("f" + std::to_string(f));

    TsFileReader reader;
    ASSERT_EQ(reader.open(filename_), E_OK);
    ResultSet* result = nullptr;
    ASSERT_EQ(reader.query("t", query_columns, kBase + 10, kBase + 80, result,
                           nullptr, nullptr, std::get<1>(GetParam())),
              E_OK);
    ASSERT_NE(result, nullptr);
    std::unique_ptr<ResultSet> owned(result);
    bool next = false;
    int count = 0;
    while (count < 71) {
        ASSERT_EQ(result->next(next), E_OK);
        ASSERT_TRUE(next);
        const int size = std::get<1>(GetParam());
        if (size <= 0) {
            EXPECT_EQ(result->get_int64_at(1), kBase + 10 + count);
            EXPECT_EQ(result->get_int64_at(kTags + kFields + 1),
                      count + 10 + kFields - 1);
            ++count;
        } else {
            TsBlock* block = nullptr;
            ASSERT_EQ(result->get_next_tsblock(block), E_OK);
            ASSERT_NE(block, nullptr);
            ASSERT_EQ(block->get_row_count(), std::min(size, 71 - count));
            count += block->get_row_count();
        }
    }
    ASSERT_EQ(result->next(next), E_OK);
    EXPECT_FALSE(next);
}

INSTANTIATE_TEST_SUITE_P(RowAndBatchParallelModes, FieldFilterRegressionTest,
                         ::testing::Combine(::testing::Bool(),
                                            ::testing::Values(-1, 1, 4)));
}  // namespace
