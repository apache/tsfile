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

#ifndef UTILS_UNICODE_H
#define UTILS_UNICODE_H

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <string>

namespace common {

// Compare valid UTF-8 strings in UTF-16 code unit order without transcoding.
// Return a negative value, zero, or a positive value for less, equal, or
// greater.
inline int compare_utf8_as_utf16(const std::string& lhs,
                                 const std::string& rhs) {
    // At the first different byte, UTF-8 order agrees with UTF-16 except
    // that surrogate pairs precede U+E000..U+FFFF (lead bytes EE and EF).
    // Rank those two bytes last without allocating or transcoding the strings.
    auto rank = [](unsigned char c) {
        return c == 0xee || c == 0xef ? 256 + c : static_cast<int>(c);
    };
    const size_t n = std::min(lhs.size(), rhs.size());
    for (size_t i = 0; i < n; ++i) {
        if (lhs[i] != rhs[i]) return rank(lhs[i]) - rank(rhs[i]);
    }
    return (lhs.size() > rhs.size()) - (lhs.size() < rhs.size());
}

// Schema properties retain their original UTF-8 text, including fullwidth
// digits. To preserve their numeric value when a schema is reused, accept
// decimal digits that fit in a single UTF-16 code unit (the Unicode BMP).
// Read one digit and advance the byte offset. Return -1 on failure.
inline int read_unicode_decimal_digit(const std::string& text, size_t& offset) {
    if (offset >= text.size()) return -1;
    const auto first = static_cast<unsigned char>(text[offset++]);
    if (first < 0x80) {
        return first >= '0' && first <= '9' ? first - '0' : -1;
    }
    int trailing;
    uint32_t code;
    if (first >= 0xC2 && first <= 0xDF) {
        trailing = 1;
        code = first & 0x1F;
    } else if (first >= 0xE0 && first <= 0xEF) {
        trailing = 2;
        code = first & 0x0F;
    } else {
        return -1;
    }
    if (text.size() - offset < static_cast<size_t>(trailing)) return -1;
    for (int i = 0; i < trailing; ++i) {
        const auto next = static_cast<unsigned char>(text[offset++]);
        if ((next & 0xC0) != 0x80) return -1;
        code = (code << 6) | (next & 0x3F);
    }
    if ((trailing == 2 && code < 0x800) || (code >= 0xD800 && code <= 0xDFFF))
        return -1;
    static const uint16_t zeroes[] = {
        0x0660, 0x06F0, 0x07C0, 0x0966, 0x09E6, 0x0A66, 0x0AE6, 0x0B66, 0x0BE6,
        0x0C66, 0x0CE6, 0x0D66, 0x0DE6, 0x0E50, 0x0ED0, 0x0F20, 0x1040, 0x1090,
        0x17E0, 0x1810, 0x1946, 0x19D0, 0x1A80, 0x1A90, 0x1B50, 0x1BB0, 0x1C40,
        0x1C50, 0xA620, 0xA8D0, 0xA900, 0xA9D0, 0xA9F0, 0xAA50, 0xABF0, 0xFF10};
    for (uint16_t zero : zeroes) {
        if (code >= zero && code <= zero + 9U) return code - zero;
    }
    return -1;
}

// Parse a signed decimal integer from UTF-8 with an optional ASCII + or -.
// Invalid input or overflow leaves result unchanged.
inline bool parse_unicode_int32(const std::string& text, int32_t& result) {
    size_t offset = 0;
    const bool negative = !text.empty() && text[0] == '-';
    if (negative || (!text.empty() && text[0] == '+')) ++offset;
    if (offset == text.size()) return false;

    int64_t value = 0;
    while (offset < text.size()) {
        const int digit = read_unicode_decimal_digit(text, offset);
        if (digit < 0) return false;
        value = value * 10 + (negative ? -digit : digit);
        if (value < INT32_MIN || value > INT32_MAX) return false;
    }
    result = static_cast<int32_t>(value);
    return true;
}

}  // namespace common

#endif  // UTILS_UNICODE_H
