<!--
    Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

        http://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.
-->

# SPRINTZ Wire Format Notes

## Floating-Point Residuals

Java and C++ SPRINTZ pack one base value and eight prediction residuals per
full block. For FLOAT and DOUBLE, both codecs reserve the all-ones code for
the minimum signed residual and decode the packed codes as unsigned. Older
readers can misread full-width codes. Older Java and C++ readers can also
overflow when evaluating `(code + 1) / 2` for `INT_MAX` (`0x7fffffff`, FLOAT) or
`LONG_MAX` (`0x7fffffffffffffff`, DOUBLE). Updated readers halve the unsigned
code before adding one and decode both codes correctly even in older files.
Older writers could encode the minimum residual as zero, losing the
distinction from a zero residual.

When a packed block starts with NaN, both implementations use the canonical NaN
bits for the first residual and FIRE training. The Java writer retains the
original base bits in the header, while the C++ writer stores a canonical NaN.
Older C++ writers could calculate residuals from a NaN sign or payload that
the header discarded. Such blocks cannot be reliably recovered.

## C++ Decoder Skips

The C++ SPRINTZ decoders implement batched `skip_int32`, `skip_int64`,
`skip_float`, and `skip_double`. These advance within decoded blocks without
per-value read calls, retaining the scalar path's return codes, skipped counts,
and position for subsequent reads. The on-disk representation is unchanged.
