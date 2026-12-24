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

#include "utils/unicode.h"

#include <gtest/gtest.h>

#include <utility>
#include <vector>

namespace {

TEST(UnicodeTest, ComparesUtf8InUtf16CodeUnitOrder) {
    EXPECT_EQ(0, common::compare_utf8_as_utf16("", ""));
    EXPECT_LT(common::compare_utf8_as_utf16("a", "ab"), 0);
    EXPECT_GT(common::compare_utf8_as_utf16("b", "a"), 0);
    EXPECT_LT(common::compare_utf8_as_utf16("x\uD7FF", "x\U00010000"), 0);
    EXPECT_LT(common::compare_utf8_as_utf16("x\U0010FFFF", "x\uE000"), 0);
    EXPECT_GT(common::compare_utf8_as_utf16("x\uFF21", "x\U0001F600"), 0);
    EXPECT_EQ(0, common::compare_utf8_as_utf16("\U0001F600", "\U0001F600"));
}

TEST(UnicodeTest, ParsesSignedDecimalIntegers) {
    const std::vector<std::pair<std::string, int32_t>> cases{
        {"0", 0},
        {"-0", 0},
        {"+4", 4},
        {"0004", 4},
        {"-4", -4},
        {"-2147483648", INT32_MIN},
        {"2147483647", INT32_MAX},
        {"\xD9\xA4", 4},
        {"\xEF\xBC\x94", 4},
        {"+\xD9\xA4", 4},
        {"-\xD9\xA4", -4},
        {"\xE0\xA5\xAA", 4},
        {"\xE1\x81\x84", 4},
        {"1\xEF\xBC\x92\xD9\xA3", 123}};
    for (const auto& item : cases) {
        SCOPED_TRACE(item.first);
        int32_t value = 0;
        ASSERT_TRUE(common::parse_unicode_int32(item.first, value));
        EXPECT_EQ(item.second, value);
    }
}

TEST(UnicodeTest, RejectsInvalidInputAndOverflow) {
    const std::vector<std::string> cases{"2147483648",
                                         "-2147483649",
                                         "",
                                         "+",
                                         "-",
                                         " 4",
                                         "4 ",
                                         "4x",
                                         "4.0",
                                         "++4",
                                         std::string("4\0", 2),
                                         "\xD9",
                                         "\xE0\xA5",
                                         "\xE0\x41\x80",
                                         "\xE0\x80\xB4",
                                         "\xED\xA0\x80",
                                         "\xC0\xB4",
                                         "\xF0\x9D\x9F\x9C",
                                         "\xC2\xA0",
                                         "\xE2\x82\xAC"};
    for (const auto& text : cases) {
        SCOPED_TRACE(text);
        int32_t value = 42;
        EXPECT_FALSE(common::parse_unicode_int32(text, value));
        EXPECT_EQ(42, value);
    }
}

}  // namespace
