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

#ifndef TSFILE_ENCODING_NUMERIC_DECIMAL_H
#define TSFILE_ENCODING_NUMERIC_DECIMAL_H

#include <cfenv>
#include <cmath>

#include "encoding/numeric/block.h"

namespace storage {
namespace numeric {
namespace decimal {

// Decimal coordinates and CORAD repairs use Java's round-to-nearest IEEE
// arithmetic. A host may change rounding, trap masks or denormal handling on
// its calling thread. Confine the default environment to this block, including
// when input validation or a temporary allocation fails.
class ScopedEnvironment {
   public:
    ScopedEnvironment() {
        require(std::fegetenv(&saved_) == 0);
        if (std::fesetenv(FE_DFL_ENV) != 0) {
            std::fesetenv(&saved_);
            throw InvalidBlock();
        }
    }
    ~ScopedEnvironment() { std::fesetenv(&saved_); }
    ScopedEnvironment(const ScopedEnvironment&) = delete;
    ScopedEnvironment& operator=(const ScopedEnvironment&) = delete;

   private:
    std::fenv_t saved_;
};

constexpr uint64_t POWERS[] = {1,
                               10,
                               100,
                               1000,
                               10000,
                               100000,
                               1000000,
                               10000000,
                               100000000,
                               1000000000,
                               UINT64_C(10000000000),
                               UINT64_C(100000000000),
                               UINT64_C(1000000000000),
                               UINT64_C(10000000000000),
                               UINT64_C(100000000000000),
                               UINT64_C(1000000000000000),
                               UINT64_C(10000000000000000)};
constexpr int64_t LIMIT = (INT64_C(1) << 53) - 1;
constexpr int64_t EXCEPTION = INT64_MIN;

inline uint64_t restore(int64_t coordinate, uint64_t denominator, bool single) {
    double value =
        static_cast<double>(coordinate) / static_cast<double>(denominator);
    if (single) return copy_bits<uint32_t>(static_cast<float>(value));
    return copy_bits<uint64_t>(value);
}

// The inverse, not a tolerance or an integral rounded product, determines
// whether a decimal coordinate is admissible.
inline int64_t exact(uint64_t word, uint64_t denominator, bool single) {
    double value =
        single
            ? static_cast<double>(copy_bits<float>(static_cast<uint32_t>(word)))
            : copy_bits<double>(word);
    double product = value * static_cast<double>(denominator);
    if (!(std::fabs(product) <= LIMIT)) return EXCEPTION;
    int64_t coordinate = static_cast<int64_t>(product);
    if (restore(coordinate, denominator, single) == word) return coordinate;
    coordinate += product < 0 ? -1 : 1;
    return coordinate >= -LIMIT && coordinate <= LIMIT &&
                   restore(coordinate, denominator, single) == word
               ? coordinate
               : EXCEPTION;
}

inline int places(uint64_t word) {
    double value = copy_bits<double>(word);
    if (!std::isfinite(value) || value == 0 || value == std::trunc(value))
        return -1;
    for (int d = 1; d <= 16; d++) {
        if (exact(word, POWERS[d], false) != EXCEPTION) return d;
    }
    return -1;
}

}  // namespace decimal
}  // namespace numeric
}  // namespace storage
#endif  // TSFILE_ENCODING_NUMERIC_DECIMAL_H
