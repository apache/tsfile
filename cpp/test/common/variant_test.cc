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

#include "common/tablet.h"
#include "common/tsblock/tsblock.h"

namespace common {
TEST(VariantTest, JavaSingleBlock) {
    // Generated with Java VariantArray.serialize(0, 14, i -> i == 3, out).
    const std::vector<uint8_t> expected = {
        0x01, 0x0A, 0x08, 0xFF, 0x00, 0x03, 0x04, 0x09, 0x02, 0x05, 0x0B, 0x0C,
        0x01, 0x00, 0x00, 0x01, 0x00, 0x01, 0x00, 0x00, 0x00, 0x2A, 0x01, 0x35,
        0x29, 0x69, 0xFF, 0xFF, 0xFF, 0xFF, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x04, 0xD2, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xF7, 0x03,
        0xBF, 0xA0, 0x00, 0x00, 0x04, 0x40, 0x0C, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x05, 0x00, 0x00, 0x00, 0x03, 0x41, 0x00, 0x42, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x02, 0x4F, 0x4B, 0x00, 0x00, 0x00, 0x0A, 0x01,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x41, 0xFE};
    storage::Tablet t({"v"}, {VARIANT}, 14);
    ASSERT_EQ(E_OK, t.add_value(0, 0, int32_t(42)));
    ASSERT_EQ(E_OK, t.add_value(1, 0, BLOB, String("A\0B", 3)));
    ASSERT_EQ(E_OK, t.add_value(2, 0, TIMESTAMP, int64_t(1234)));
    ASSERT_EQ(E_OK, t.add_value(4, 0, true));
    ASSERT_EQ(E_OK, t.add_value(5, 0, -1.25f));
    ASSERT_EQ(E_OK, t.add_value(6, 0, 3.5));
    ASSERT_EQ(E_OK, t.add_value(7, 0, DATE, int32_t(20261225)));
    ASSERT_EQ(E_OK, t.add_value(8, 0, int64_t(-9)));
    ASSERT_EQ(E_OK, t.add_value(9, 0, TEXT, ""));
    ASSERT_EQ(E_OK, t.add_value(10, 0, "OK"));
    ASSERT_EQ(E_OK, t.add_object_chunk(11, 0, true, 0, String("A", 1)));
    ASSERT_EQ(E_OK, t.add_value(12, 0, int32_t(-1)));
    ASSERT_EQ(E_OK, t.add_value(13, 0, false));
    EXPECT_EQ(E_TYPE_NOT_MATCH, t.add_value(11, 0, OBJECT, String("x", 1)));
    EXPECT_EQ(E_TYPE_NOT_MATCH, t.add_value(1, 0, BLOB, "bad"));
    auto* source = t.get_variant_array(0);
    ASSERT_NE(nullptr, source);
    std::vector<uint8_t> encoded;
    ASSERT_EQ(E_OK, source->serialize(0, 14, encoded));
    ASSERT_EQ(expected, encoded);
    VariantVector column(14, nullptr);
    size_t used = 0;
    ASSERT_EQ(E_OK,
              column.deserialize(encoded.data(), encoded.size(), 14, used));
    EXPECT_EQ(true, column.is_null(3));
    EXPECT_EQ(OBJECT, column.type_at(11));
    int32_t integer = 0;
    EXPECT_EQ(E_OK, column.values().get_number(5, integer));
    EXPECT_EQ(-1, integer);
    EXPECT_EQ(E_TYPE_NOT_MATCH, column.values().get_number(1, integer));
    double number = 0;
    EXPECT_EQ(E_OK, column.values().get_number(2, number));
    EXPECT_EQ(1234.0, number);
    VariantVector projection(4, nullptr);
    ASSERT_EQ(E_OK, column.copy_positions({11, 3, 1, 11}, projection));
    EXPECT_EQ(true, projection.is_null(1));
    EXPECT_EQ(true, projection.values().equals(0, projection.values(), 3));
    std::vector<uint8_t> partial;
    ASSERT_EQ(E_OK, column.region(1, 4)->serialize(partial));
    ASSERT_EQ(E_OK,
              projection.deserialize(partial.data(), partial.size(), 4, used));
    EXPECT_EQ(true, projection.values().equals(0, *source, 1));
    EXPECT_EQ(true, projection.is_null(2));
    VariantArray decoded;
    size_t consumed = 0;
    ASSERT_EQ(E_OK, VariantArray::deserialize(expected.data(), expected.size(),
                                              14, decoded, consumed));
    ASSERT_EQ(expected.size(), consumed);
    for (uint32_t i = 0; i < 14; i++)
        EXPECT_EQ(true, source->equals(i, decoded, i));
    for (size_t n = 0; n < expected.size(); n++) {
        EXPECT_EQ(E_INVALID_ARG,
                  VariantArray::deserialize(expected.data(), n, 14, decoded,
                                            consumed));
    }
    EXPECT_EQ(expected.size(), consumed);
    EXPECT_EQ(true, source->equals(11, decoded, 11));
    const uint8_t duplicate[] = {0, 0, 1, 0, 1, 0xfe};
    EXPECT_EQ(E_INVALID_ARG,
              VariantArray::deserialize(duplicate, sizeof(duplicate), 1,
                                        decoded, consumed));
    const uint8_t invalid[] = {0, 0, 2, 0xfe};
    EXPECT_EQ(E_INVALID_ARG, VariantArray::deserialize(invalid, sizeof(invalid),
                                                       1, decoded, consumed));
}

TEST(VariantTest, MaskedRangeAndRpcBuffer) {
    VariantArray values(11);
    const int32_t number = 42;
    ASSERT_EQ(E_OK, values.set(7, INT32, &number, sizeof(number)));
    ASSERT_EQ(E_OK, values.set(8, STRING, "hidden", 6));
    ASSERT_EQ(E_OK, values.set(9, BLOB, "a\0b", 3));
    const uint8_t mask[] = {0, 1};
    const std::vector<uint8_t> expected = {
        1, 0xff, 10, 0xff, 1, 0, 0, 0, 42, 5, 0, 0, 0, 3, 'a', 0, 'b', 0xfe};
    size_t size = 0;
    ASSERT_EQ(E_OK, values.serialized_size(7, 4, size, mask));
    ASSERT_EQ(expected.size(), size);
    std::vector<uint8_t> data;
    ASSERT_EQ(E_OK, values.serialize(7, 4, data, mask));
    EXPECT_EQ(expected, data);
    std::string rpc = "prefix";
    ASSERT_EQ(E_OK, values.serialize(7, 4, rpc, mask));
    EXPECT_EQ(
        std::string("prefix") + std::string(expected.begin(), expected.end()),
        rpc);
    EXPECT_EQ(STRING, values.type_at(8));
    EXPECT_EQ(E_OUT_OF_RANGE, values.serialized_size(8, 4, size));
    EXPECT_EQ(E_OK, values.serialized_size(0, 0, size));
    EXPECT_EQ(1u, size);
}

TEST(VariantTest, OverlapSelectionAndNulls) {
    VariantArray a(4);
    int32_t n = 1;
    ASSERT_EQ(E_OK, a.set(0, INT32, &n, 4));
    ASSERT_EQ(E_OK, a.set(2, DATE, &n, 4));
    ASSERT_EQ(E_OK, a.set(3, STRING, "abc", 3));
    EXPECT_EQ(false, a.equals(0, a, 2));
    ASSERT_EQ(E_OK, a.copy_from(a, 0, 1, 4));
    ASSERT_EQ(E_OK, a.swap_rows(1, 4));
    ASSERT_EQ(E_OK, a.clear(0));
    ASSERT_EQ(E_OK, a.append_from(a, 1, 4));
    VariantArray result;
    ASSERT_EQ(E_OK, a.select({5, 6, 7, 8, 5}, result));
    EXPECT_EQ(STRING, result.type_at(0));
    EXPECT_EQ(NULL_TYPE, result.type_at(1));
    EXPECT_EQ(DATE, result.type_at(2));
    EXPECT_EQ(INT32, result.type_at(3));
    EXPECT_EQ(true, result.equals(0, result, 4));
    storage::Tablet t({"v"}, {VARIANT}, 6);
    ASSERT_EQ(E_OK, t.copy_variant(0, 1, result, 0, 5));
    TSDataType type;
    EXPECT_EQ(nullptr, t.get_value(2, 0, type));
    EXPECT_EQ(1, *static_cast<int32_t*>(t.get_value(3, 0, type)));
    EXPECT_EQ(DATE, type);
    ASSERT_EQ(E_OK, t.add_value(1, 0, false));
    EXPECT_EQ(true, t.get_variant_array(0)->equals(5, result, 0));
    ASSERT_EQ(E_OK, t.add_value(1, 0, DOUBLE, int64_t(42)));
    EXPECT_EQ(42.0, *static_cast<double*>(t.get_value(1, 0, type)));
    EXPECT_EQ(DOUBLE, type);
    ASSERT_EQ(E_OK, t.add_value(2, 0, FLOAT, int32_t(15)));
    EXPECT_EQ(15.0f, *static_cast<float*>(t.get_value(2, 0, type)));
    EXPECT_EQ(E_TYPE_NOT_MATCH, t.add_value(2, 0, FLOAT, int64_t(3)));
    ASSERT_EQ(E_OK, t.add_object_path(2, 0, String("abc", 3)));
    EXPECT_EQ(OBJECT, t.get_variant_array(0)->type_at(2));
}

TEST(VariantTest, RowAndColumnAccess) {
    TupleDesc desc;
    desc.push_back(ColumnSchema("v", VARIANT));
    desc.push_back(ColumnSchema("w", VARIANT));
    TsBlock block(&desc, 4);
    ASSERT_EQ(E_OK, block.init());
    RowAppender rows(&block);
    ColAppender cols(1, &block);
    int32_t n = 42;
    EXPECT_EQ(false, rows.can_bulk_append_fixed(0, 4));
    ASSERT_EQ(true, rows.add_row());
    ASSERT_EQ(E_OK, rows.append(0, INT32, &n, 4));
    ASSERT_EQ(true, cols.add_row());
    EXPECT_EQ(E_INVALID_ARG, cols.append(INT64, "x", 1));
    EXPECT_EQ(true, cols.get_vector()->is_null(0));
    ASSERT_EQ(E_OK, cols.append(STRING, "ok", 2));
    ASSERT_EQ(true, rows.add_row());
    rows.append_null(0);
    ASSERT_EQ(true, cols.add_row());
    cols.append_null();
    ASSERT_EQ(true, rows.add_row());
    ASSERT_EQ(E_OK, rows.append(0, BLOB, "a\0b", 3));
    ASSERT_EQ(true, cols.add_row());
    ASSERT_EQ(E_OK, cols.append(DATE, &n, 4));
    block.fill_trailling_nulls();
    RowIterator it(&block);
    bool null = false;
    uint32_t length = 0;
    EXPECT_EQ(INT32, it.get_data_type(0));
    EXPECT_EQ(42, *reinterpret_cast<int32_t*>(it.read(0, &length, &null)));
    it.next();
    EXPECT_EQ(NULL_TYPE, it.get_data_type(0));
    EXPECT_EQ(nullptr, it.read(0, &length, &null));
    EXPECT_EQ(true, null);
    it.next();
    EXPECT_EQ(BLOB, it.get_data_type(0));
    auto bytes = it.read(0, &length, &null);
    EXPECT_EQ(std::string("a\0b", 3), std::string(bytes, length));
    ColIterator col(1, &block);
    EXPECT_EQ(STRING, col.get_data_type());
    col.next();
    EXPECT_EQ(nullptr, col.read(&length));
    col.next();
    EXPECT_EQ(DATE, col.get_data_type());
    EXPECT_EQ(42, *reinterpret_cast<int32_t*>(col.read(&length)));
    auto* v = static_cast<VariantVector*>(block.get_vector(0));
    auto view = v->region(1, 2);
    ASSERT_NE(nullptr, view);
    ASSERT_EQ(E_OK, v->set(1, INT32, &n, 4));
    EXPECT_EQ(INT32, view->type_at(0));
    v->set_null(1);
    EXPECT_EQ(true, view->is_null(0));
    v->reverse();
    EXPECT_EQ(INT32, view->type_at(1));
    block.reset();
    EXPECT_EQ(0u, v->get_row_num());
    EXPECT_EQ(NULL_TYPE, v->type_at(0));
}
}  // namespace common
