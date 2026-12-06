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

#ifndef COMMON_TAG_ORDER_H
#define COMMON_TAG_ORDER_H

#include <algorithm>
#include <string>

namespace storage {

// Compare UTF-8 TAG strings in Java String.compareTo (UTF-16) order.
inline int compare_tag_values(const std::string& lhs, const std::string& rhs) {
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

}  // namespace storage

#endif  // COMMON_TAG_ORDER_H
