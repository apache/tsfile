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

For writes, check `TSEncoding.isSupported(dataType, encoding)` before creating
an encoder with `TSEncodingBuilder.getEncodingBuilder(encoding).getEncoder(dataType)`.
For reads, call `Decoder.getDecoderByType(encoding, dataType)` directly.
The write check returns `false` for ALP even when a decoder is available.

Page writers that know the expected value count can call
`getEncoder(dataType, initialValueCount)`. RLE uses the count to reserve its
input-value list. Other encodings keep their normal construction behavior.
Aligned chunk writers can provide a separate expected page value count for each
column, while the scalar overload continues to apply one count to every column.

The following table covers the original encodings. The additional
[numeric encodings](../../../docs/numeric-encodings.md) have the same type
matrix in Java, C++, C and Python. Check that every reader understands the
selected encoding ID before writing.

| data type | writable encodings through ID 15 |
|---|---|
| `BOOLEAN` | `PLAIN`, `RLE` |
| `INT32`, `INT64`, `DATE`, `TIMESTAMP` | `PLAIN`, `RLE`, `TS_2DIFF`, `GORILLA`, `ZIGZAG`, `CHIMP`, `SPRINTZ`, `RLBE` |
| `FLOAT` | `PLAIN`, `RLE`, `TS_2DIFF`, `GORILLA_V1`, `GORILLA`, `CHIMP`, `SPRINTZ`, `RLBE` |
| `DOUBLE` | the FLOAT set plus `CAMEL` |
| `TEXT`, `STRING` | `PLAIN`, `DICTIONARY` |
| `BLOB`, `OBJECT` | `PLAIN` |

Java can also read ALP v1 (encoding ID 15) for `FLOAT` and `DOUBLE`.
Use a C++ or Python writer for this encoding.

Create compressors with `ICompressor.getCompressor(CompressionType)` and
decompressors with `IUnCompressor.getUnCompressor(CompressionType)`. The
current Java factory set is `UNCOMPRESSED`, `SNAPPY`, `GZIP`, `LZ4`, `ZSTD`,
and `LZMA2`.

## C++

Use `EncoderFactory::alloc_time_encoder`,
`EncoderFactory::alloc_value_encoder`, `DecoderFactory::alloc_time_decoder`,
`DecoderFactory::alloc_value_decoder`, and each factory's `free` function.
Pass the output pointer as the last argument and check the returned error
code before using the object. For example, call
`EncoderFactory::alloc_value_encoder(encoding, type, encoder)` with
`storage::Encoder* encoder = nullptr`. With measurement properties, pass
`schema.props_` before `encoder`. The output is null on failure.
Current time factories accept `PLAIN` or `TS_2DIFF`.

An incompatible combination such as `INT64` with `ALP` returns
`E_INVALID_ARG` (Python `InvalidArgumentError`). Correct the schema before
retrying. An unsupported data type returns `E_TYPE_NOT_SUPPORTED`, and an
unavailable codec returns `E_NOT_SUPPORT`. Treat `E_OOM` as an allocation
failure.

| value encoding | accepted data types |
|---|---|
| `PLAIN` | all types handled by `PlainEncoder`/`PlainDecoder` |
| `DICTIONARY` | `STRING`, `TEXT` |
| `RLE` | `BOOLEAN`, `INT32`, `DATE`, `INT64`, `TIMESTAMP`, `FLOAT`, `DOUBLE` |
| `TS_2DIFF`, `GORILLA`, `CHIMP`, `SPRINTZ`, `RLBE` | `INT32`, `DATE`, `INT64`, `TIMESTAMP`, `FLOAT`, `DOUBLE` |
| `ZIGZAG` | `INT32`, `DATE`, `INT64`, `TIMESTAMP` |
| `GORILLA_V1`, `ALP` | `FLOAT`, `DOUBLE` |
| `CAMEL` | `DOUBLE` |
| `DBP`, `FASTPFOR`, `LECO`, `SIMPLE8B`, `SVB` | `INT32`, `DATE`, `INT64`, `TIMESTAMP` |
| `BUFF`, `CORAD`, `ELF`, `ELF_PLUS`, `FPC`, `PFPC`, `FPCMP_R`, `FPCMP_S`, `FPZIP`, `SPDP` | `DOUBLE` |
| `PONGO` | `INT64`, `TIMESTAMP`, `DOUBLE` |
| `BOS`, `RANS8_NATIVE` | `INT32`, `DATE`, `INT64`, `TIMESTAMP`, `FLOAT`, `DOUBLE` |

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

`CompressorFactory::alloc_compressor` always supports `UNCOMPRESSED`; `SNAPPY`,
`GZIP`, `LZO`, `LZ4`, `ZSTD`, and `LZMA2` require their corresponding compile
definitions. LZMA2 is opt-in (`ENABLE_LZMA2=ON`); check the target build rather
than assuming every enum is enabled.
`SDT`, `PAA`, and `PLA` are enum values but the current compressor factory
returns `E_NOT_SUPPORT` for them. Check the status of
`CompressorFactory::alloc_compressor(compression, compressor)` and release
successful allocations with `CompressorFactory::free`.

Python exposes schema encoding/compression enums through the native binding but
does not expose these Java/C++ low-level factories as an equivalent Python API.

CLI encoding overrides follow the C++ encoder/decoder factory support matrix.
GORILLA_V1 reserves NaN as its end marker; the CLI rejects NaN input for this codec.
FLOAT/DOUBLE RLE uses two-decimal scaling by default and may be lossy.

## Source Anchors

- Java: `TSEncoding.java`, `TSEncodingBuilder.java`, `Decoder.java`,
  `CompressionType.java`, `ICompressor.java`, and `IUnCompressor.java`
- C++: `cpp/src/encoding/encoder_factory.h`,
  `cpp/src/encoding/decoder_factory.h`,
  `cpp/src/compress/compressor_factory.h`, and `cpp/src/common/db_common.h`
- For wire formats, see `cpp/docs/sprintz-wire-format.md` and
  `cpp/docs/ts2diff-float-double-wire-format.md` in the target checkout.
