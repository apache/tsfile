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

#include <string>

#include "utils/unicode.h"

namespace storage {

// Device indexes and TAG filters must use the same UTF-16 code unit order.
inline int compare_tag_values(const std::string& lhs, const std::string& rhs) {
    return common::compare_utf8_as_utf16(lhs, rhs);
}

}  // namespace storage

#endif  // COMMON_TAG_ORDER_H
