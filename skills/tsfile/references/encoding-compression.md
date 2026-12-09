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

# Current Encoding and Compression Factories

Prefer schema constructors for normal file writes. Use these low-level
factories only for codec, page, or format work. An enum member does not prove
that a factory can construct the requested codec.

## Java

Validate with `TSEncoding.isSupported(dataType, encoding)`, create encoders with
`TSEncodingBuilder.getEncodingBuilder(encoding).getEncoder(dataType)`, and
create decoders with `Decoder.getDecoderByType(encoding, dataType)`.
Page writers that know the expected value count can call
`getEncoder(dataType, initialValueCount)`. RLE uses the count to reserve its
input-value list. Other encodings keep their normal construction behavior.
Aligned chunk writers can provide a separate expected page value count for each
column, while the scalar overload continues to apply one count to every column.

| data type | current supported encodings |
|---|---|
| `BOOLEAN` | `PLAIN`, `RLE` |
| `INT32`, `INT64`, `DATE`, `TIMESTAMP` | `PLAIN`, `RLE`, `TS_2DIFF`, `GORILLA`, `ZIGZAG`, `CHIMP`, `SPRINTZ`, `RLBE` |
| `FLOAT` | `PLAIN`, `RLE`, `TS_2DIFF`, `GORILLA_V1`, `GORILLA`, `CHIMP`, `SPRINTZ`, `RLBE` |
| `DOUBLE` | the FLOAT set plus `CAMEL` |
| `TEXT`, `STRING` | `PLAIN`, `DICTIONARY` |
| `BLOB`, `OBJECT` | `PLAIN` |

Create compressors with `ICompressor.getCompressor(CompressionType)` and
decompressors with `IUnCompressor.getUnCompressor(CompressionType)`. The
current Java factory set is `UNCOMPRESSED`, `SNAPPY`, `GZIP`, `LZ4`, `ZSTD`,
and `LZMA2`.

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

## C++

Use `EncoderFactory::alloc_time_encoder`,
`EncoderFactory::alloc_value_encoder`, `DecoderFactory::alloc_time_decoder`,
`DecoderFactory::alloc_value_decoder`, and each factory's `free` function.
Current time factories accept `PLAIN` or `TS_2DIFF`.

| value encoding | current accepted data types |
|---|---|
| `PLAIN` | all types handled by `PlainEncoder`/`PlainDecoder` |
| `DICTIONARY` | `STRING`, `TEXT` |
| `RLE` | `BOOLEAN`, `INT32`, `DATE`, `INT64`, `TIMESTAMP`, `FLOAT`, `DOUBLE` |
| `TS_2DIFF`, `GORILLA`, `CHIMP`, `SPRINTZ`, `RLBE` | `INT32`, `DATE`, `INT64`, `TIMESTAMP`, `FLOAT`, `DOUBLE` |
| `ZIGZAG` | `INT32`, `DATE`, `INT64`, `TIMESTAMP` |
| `GORILLA_V1`, `ALP` | `FLOAT`, `DOUBLE` |
| `CAMEL` | `DOUBLE` |

For C++ `FLOAT` and `DOUBLE` measurements using `TS_2DIFF`, set
`schema.props_["max_point_number"] = "4";` on the `MeasurementSchema` before
registration to keep up to four decimal places. The setting applies per
measurement in aligned and non-aligned tree writes and per field in tables.
For example, `1.23456` reads back as `1.2346` at precision 4, `1.23` at the
default precision 2, and `1` at precision 0. Rounding can lose information.

A missing key or a negative 32-bit integer uses 2. Decimal digits in the
Unicode Basic Multilingual Plane, including fullwidth digits, are accepted.
Malformed text and integers outside the signed 32-bit range select 0.
Each non-empty value page stores its precision, so readers need no separate
configuration. This measurement property does not change file-level properties
or other encodings.

After crash recovery, a C++ writer appending to a recovered measurement
uses precision 2. Recovery rebuilds the measurement schema from chunk headers,
which omit the original precision property. Earlier value pages still decode
with the precision they store.

The C++ SPRINTZ decoders implement batched `skip_int32`, `skip_int64`,
`skip_float`, and `skip_double`. These advance within decoded blocks without
per-value read calls, retaining the scalar path's return codes, skipped counts,
and position for subsequent reads. The on-disk representation is unchanged.

`TS_2DIFF` encodes and reconstructs integer differences modulo 2^32 or 2^64,
according to the integer block width. This also applies to integer blocks
inside floating-point pages.

`CompressorFactory::alloc_compressor` always supports `UNCOMPRESSED`; `SNAPPY`,
`GZIP`, `LZO`, `LZ4`, `ZSTD`, and `LZMA2` require their corresponding compile
definitions. LZMA2 is opt-in (`ENABLE_LZMA2=ON`); check the target build rather
than assuming every enum is enabled.
`SDT`, `PAA`, and `PLA` are enum values but the current compressor factory
returns no implementation for them. Check for `nullptr` and release successful
allocations with `CompressorFactory::free`.

Python exposes schema encoding/compression enums through the native binding but
does not expose these Java/C++ low-level factories as an equivalent Python API.

ALP is C++/Python-only; Java cannot query ALP series. CLI encoding overrides
follow the C++ encoder/decoder factory support matrix.
GORILLA_V1 reserves NaN as its end marker; the CLI rejects NaN input for this codec.
FLOAT/DOUBLE RLE uses two-decimal scaling by default and may be lossy.

## Source Anchors

- Java: `TSEncoding.java`, `TSEncodingBuilder.java`, `Decoder.java`,
  `CompressionType.java`, `ICompressor.java`, and `IUnCompressor.java`
- C++: `cpp/src/encoding/encoder_factory.h`,
  `cpp/src/encoding/decoder_factory.h`,
  `cpp/src/compress/compressor_factory.h`, and `cpp/src/common/db_common.h`
