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

#ifndef TSFILE_ENCODING_NUMERIC_DECIMAL_H
#define TSFILE_ENCODING_NUMERIC_DECIMAL_H

#include <cfenv>
#include <cfloat>
#include <cmath>
#if defined(__SSE__) || defined(_M_X64)
#include <xmmintrin.h>
#endif

#include "encoding/numeric/block.h"

namespace storage {
namespace numeric {
namespace decimal {

// A double rounding via the x87 extended format can change the decoded
// coordinate by one ULP, e.g. 75169041 / 1000000. Use binary64 arithmetic.
#if FLT_EVAL_METHOD == 2
#error \
    "TsFile numeric codecs require binary64 evaluation. Use SSE2 instead of x87."
#endif

// Decimal coordinates and CORAD repairs use Java's round-to-nearest IEEE
// arithmetic. A host may change rounding, trap masks or denormal handling on
// its calling thread. Confine the default environment to this block, including
// when input validation or a temporary allocation fails.
class ScopedEnvironment {
   public:
    ScopedEnvironment(const ScopedEnvironment&) = delete;
    ScopedEnvironment& operator=(const ScopedEnvironment&) = delete;

#if defined(__arm__) && defined(__SOFTFP__) && !defined(__ARM_FP)
    // Software-only ARM arithmetic has no mutable VFP environment. glibc
    // can legitimately report that fegetenv is unavailable on these CPUs.
    ScopedEnvironment() {}
#else
    ScopedEnvironment() {
        require(std::fegetenv(&saved_) == 0);
        if (std::fesetenv(FE_DFL_ENV) != 0 ||
            std::fesetround(FE_TONEAREST) != 0) {
            restore();
            throw InvalidBlock();
        }
#if defined(__SSE__) || defined(_M_X64)
        // Some MinGW runtimes reset only x87 for FE_DFL_ENV. Scalar SSE
        // arithmetic uses MXCSR, which may still round up or flush subnormals.
        _mm_setcsr(_MM_MASK_MASK | _MM_ROUND_NEAREST);
#endif
    }
    ~ScopedEnvironment() { restore(); }

   private:
    void restore() {
        std::fesetenv(&saved_);
#if defined(__SSE__) || defined(_M_X64)
        _mm_setcsr(mxcsr_);
#endif
    }

    std::fenv_t saved_;
#if defined(__SSE__) || defined(_M_X64)
    const unsigned mxcsr_ = _mm_getcsr();
#endif
#endif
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
    // No nonzero coordinate restores below 10^-16. This also avoids
    // scaling subnormals when PONGO handles ordinary integer words.
    double magnitude = std::fabs(value);
    if (!(magnitude >= 1e-16 && magnitude <= LIMIT) ||
        value == std::trunc(value))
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
