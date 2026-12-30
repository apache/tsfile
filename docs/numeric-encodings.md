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


# Lossless numeric value encodings

Use these encodings on **value columns** in tree or table files. Both Java and
C++ can read and write all 18. The C API and Python bindings use the C++ codecs.
The existing defaults, the time-axis encoding options and page compression
options are unchanged. Upgrade all readers before writing any of these IDs.
A reader predating an ID cannot interpret chunks that use it.

The following matrix uses `I` for `INT32`, `DATE`, `INT64` and `TIMESTAMP`.
A `TIMESTAMP` value column differs from the dedicated time axis.
Both carry 64-bit integers. An aligned time chunk has its own encoding ID.
A non-aligned page embeds the timestamps alongside the values, and the chunk
header identifies only the value encoding. Readers use the configured time
encoder for that embedded stream. The new IDs are available for values only.

| ID | Encoding | Supported values | Lossless | What the encoder exploits |
|---:|---|---|---|---|
| 16 | `DBP` | I | Yes | Small successive differences |
| 17 | `FASTPFOR` | I | Yes | Narrow integers with occasional large exceptions |
| 18 | `LECO` | I | Yes | Near-linear trends within a block |
| 19 | `SIMPLE8B` | I | Yes | Groups of small integers or zero runs |
| 20 | `SVB` | I | Yes | Short unsigned differences within 32-bit limbs |
| 21 | `BUFF` | DOUBLE | Yes | Bounded decimals with up to four fractional places |
| 22 | `CORAD` | DOUBLE | Yes | Constant or correlated segments within a column |
| 23 | `ELF` | DOUBLE | Yes | Removable low mantissa bits |
| 24 | `ELF_PLUS` | DOUBLE | Yes | Stable decimal precision and reusable XOR windows |
| 25 | `FPC` | DOUBLE | Yes | Recurring values or strides in similar contexts |
| 26 | `PFPC` | DOUBLE | Yes | Independent restartable FPC chunks |
| 27 | `FPCMP_R` | DOUBLE | Yes | Repeated contexts, zeros and repeated high bits |
| 28 | `FPCMP_S` | DOUBLE | Yes | Differences with similar bit widths in short groups |
| 29 | `FPZIP` | DOUBLE | Yes | Small prediction errors in floating-point order |
| 30 | `SPDP` | DOUBLE | Yes | Recurring byte patterns after two differencing passes |
| 31 | `PONGO` | INT64, TIMESTAMP, DOUBLE | Yes | Reversible fractional digits and XOR windows |
| 32 | `BOS` | I, FLOAT, DOUBLE | Yes | A narrow band of differences plus distant outliers |
| 33 | `RANS8_NATIVE` | I, FLOAT, DOUBLE | Yes | Decimal or rational grids, low cardinality and skewed residuals |

Lossless means that decoding recovers the input words, including signed zeros,
infinities and NaN payloads supplied to the codec. No word is reserved for
end-of-stream. Precision properties such as `max_point_number` have no effect.
An application or an input format can change a value before encoding, for
example by converting a decimal to binary32. Nulls use the existing page
layout. The codec sees only present values.

The algorithm names follow the
[THULab method catalog](https://thulab-compressionbenchmark.static.hf.space/src/methods.json).
These are TsFile implementations with their own data-type extensions, block
sizes and payloads. They do not read standalone benchmark frames or upstream
library streams. Benchmark sizes and times do not predict TsFile performance.
In particular, the TsFile BUFF and CORAD profiles retain the information needed
to reconstruct arbitrary binary64 values. No bounded-error mode is enabled.

## Select an encoding

Start with a sample of the column and measure write throughput, read throughput
and final page size with the intended page compressor.

* For counters and timestamps stored as values, try **DBP** when deltas are
  small, **FASTPFOR** for narrow values with occasional spikes, and **BOS**
  for a steady trend with outliers. **SVB** works best when each 32-bit limb
  rarely decreases. A small decrease produces a four-byte unsigned delta.
* For sensors with a fixed decimal scale, **BUFF** has a simple write path.
  Compare **BOS** when changes are small. For repeating floating-point
  patterns, try **FPC**, **FPCMP_R** or **SPDP**. For smooth floating-point
  data, try **FPCMP_S** before spending more CPU on **FPZIP**.
* **RANS8_NATIVE** spends more time on writes comparing representations and
  predictors. The reader only decodes the chosen representation. This trade-off
  can suit archival data or frequently read columns with repeated values.

In Java, check the combination before constructing the measurement schema.

```java
if (TSEncoding.isSupported(TSDataType.DOUBLE, TSEncoding.ELF_PLUS)) {
  MeasurementSchema schema = new MeasurementSchema(
      "temperature", TSDataType.DOUBLE, TSEncoding.ELF_PLUS, CompressionType.LZ4);
  writer.registerTimeseries("root.sensor", schema);
}
```

The corresponding C++ value schema is
`storage::MeasurementSchema("temperature", common::DOUBLE, common::ELF_PLUS, common::LZ4)`.
Use `TS_ENCODING_ELF_PLUS` in C or `TSEncoding.ELF_PLUS` in Python.
The [native CLI](../cpp/tools/README.md) accepts
`--encoding DOUBLE ELF_PLUS` on `write`. It checks the type using the SDK
factories and reports the on-disk encoding name in `schema`.

## Version 1 wire format

The existing chunk header stores the encoding ID and value type. A nonempty
page value stream is a concatenation of independent blocks. Each holds at most
1,024 present values. Flush ends the current block, with no record for an empty
block. The value count suffices to delimit the final partial group in each
codec. A page never borrows predictor state from an earlier page.

| Offset | Size | Field |
|---:|---:|---|
| 0 | 1 | Version, always 1 |
| 1 | 1 | Mode, 0 for encoded, 1 for raw |
| 2 | 2 | Number of values, 1 through 1,024 |
| 4 | 2 | Payload size in bytes, excluding this header |
| 6 | variable | Exactly the declared payload |

Multibyte integers are little-endian. Bit fields start at the least-significant
bit, and each field emits its low bit first. Unused high bits in a final byte
must be zero. Unsigned variable-length integers use minimal ULEB128 encodings.
Signed mappings use ZigZag. Differences and predictions wrap at the working
width of each codec. Raw blocks store consecutive 4- or 8-byte words. The writer selects
raw mode when the encoded payload would be at least as large. Readers reject
unknown versions, impossible lengths, truncated streams, out-of-range indices
and nonzero final padding. There is no additional per-block checksum.

### Integer payloads

* **DBP** stores the first word followed by ZigZag ULEB128 adjacent differences.
  This is the benchmark DBP profile, distinct from Parquet delta binary packing.
* **FASTPFOR**, **SIMPLE8B** and **SVB** process the low 32-bit limb of every
  value before the high limbs, if present.
  Encoded FASTPFOR and SIMPLE8B payloads start with a one-byte flag.
  Flag 0 packs the original words. Flag 1 applies ZigZag to each signed
  value at its original width before splitting it into limbs. A block with
  negative values uses flag 1 only when it gives a smaller payload. Other
  blocks and ties use flag 0. Both readers reject any other flag. SVB and
  raw blocks have no such flag.
  FastPFOR selects the cheapest width for each 128-value group. It stores a
  width byte, exception count byte, packed lows and, for nonempty exception
  sets, one extra-width byte, sorted one-byte positions and packed highs.
  One-bit highs are implicit. The tail uses ULEB128.
  Simple8b uses the top four bits of a 64-bit word to select a count and
  width. The two zero modes cover up to 240 or 120 values. The remaining
  widths are 1, 2, 3, 4, 5, 6, 7, 8, 10, 12, 15, 20, 30 and 60.
  Stream VByte starts each limb at zero, differences it modulo 2³² and writes
  two bits per length minus one, then the one- to four-byte deltas.
* **LECO** fits a least-squares line in groups of up to 512. Each group stores a
  full-width intercept, a ZigZag ULEB128 total rise, a residual width byte and
  packed ZigZag residuals. At zero-based position `i`, add the nearest integer
  to `rise * i / max(1, count - 1)` to the intercept. Ties round away from zero.
  A constant model bounds the intermediate sums for large integer spans.

### Floating-point payloads

* **BUFF** uses a decimal scale of 10,000, a ZigZag base, and a width byte with
  a high bit indicating an exception bitmap. Exceptions carry literal words.
  Transpose the remaining offsets into byte planes, most significant first,
  beginning with a possibly partial plane.
* **CORAD** uses a constant-word shortcut or normalizes samples with a stored
  center and scale. A 40-sample segment selects one of the preceding four
  segments with a positive or negative sign, or uses the previous sample.
  Sparse XORs repair both the projection and the inverse normalization.
  Multiply and add in two separately rounded operations.
* **ELF** and **ELF_PLUS** clear a mantissa suffix only after checking the
  inverse at the selected decimal precision. They encode adjacent XORs with
  leading-zero buckets. Elf+ can reuse the previous precision tag and
  significant-bit window. **PONGO** reverses the bits of an exact decimal
  fraction, retains its leading decimal zero count and encodes the transformed
  XOR in a reusable window. Its integer path uses the same 64-bit words.
  All three use the original word when the transformation is irreversible.
* **FPC** chooses the smaller unsigned XOR from value and stride predictors.
  A four-bit code selects the predictor and a residual length of 0, 1, 2, 3,
  5, 6, 7 or 8 bytes. **PFPC** uses independent 256-value chunks, each prefixed
  by the two-byte residual size. It uses a single worker per column.
* **FPCMP_R** uses three-word context matching with backward distances, modular
  differencing and sign mapping, then removes zero and repeated high bits in
  successive passes. **FPCMP_S** differences and sign-maps the words, then
  packs up to 32 subgroups with independently selected widths and sign maps.
* **FPZIP** uses the previous value as a one-dimensional Lorenzo prediction in
  monotone bit order. A 32-bit arithmetic coder encodes the sign and bit length
  with an adaptive 129-symbol model and the remaining bits with uniform models.
* **SPDP** differences words at lag two, transposes and differences the byte
  planes, then encodes matching continuations of six-byte contexts.

### Adaptive payloads

**BOS** and **RANS8_NATIVE** select a block representation. Tag 0 stores a
common trailing-zero shift and words. Tag 1 stores a positive denominator
and a gap-coded list of exceptions with literal words. The encoder checks
every coordinate by decoding it to the declared precision and comparing all
bits. RANS8_NATIVE can also use rational denominators and tag 2, an unsigned
sorted dictionary with delta-coded entries and an integer stream of indices.

For tag 0 the integer predictors work at 64 bits. They sign-extend `INT32`
and `DATE` before differencing so a step from -1 to 0 has magnitude one.
Readers check the sign extension before narrowing. Floating-point words and
dictionary entries keep their original unsigned bit patterns.

BOS stores the first integer and splits ZigZag differences into two ranges.
Each range has its own minimum and width. A bitmap or gap stream identifies
outliers. The encoder scores contiguous windows of the sorted differences,
so ordinary codes can lie between two tails of outliers.

RANS8_NATIVE tests a minimum, delta, delta-of-delta or signed-value predictor
and a constant shortcut. It compares packed codes, 128-value groups with sparse
patches, high quotients coded by eight interleaved rANS states, and transposed
nibble planes coded by the same states. The quotient escape is 31, with the
excess stored as ULEB128. The entropy model stores a 32-bit presence mask and
the nonzero frequencies minus one, normalized to 256 slots. Each 16-bit state
starts and finishes at 256. The model and predictor reset at every block.
The plane alternative uses the built-in entropy coder to keep page-compression
libraries optional.

The [Java reference](../java/tsfile/src/main/java/org/apache/tsfile/encoding/numeric)
and the [C++ implementation](../cpp/src/encoding/numeric) define the precise
packing rules. The [compatibility matrix](../compat/compatibility-matrix.csv)
exercises both directions for every supported pair.

## Algorithm references

* [Benchmark descriptions and references](https://thulab-compressionbenchmark.static.hf.space/web/catalog/reference-catalog.json)
  and [rANS8-Native](https://thulab-compressionbenchmark.static.hf.space/algorithms/rANS8-Native.md)
* [FastPFOR and Simple8b](https://github.com/lemire/FastPFor),
  [Stream VByte](https://doi.org/10.1016/j.ipl.2017.09.011) and
  [BOS](https://doi.org/10.1109/ICDE65448.2025.00107)
* [BUFF](https://doi.org/10.14778/3476249.3476305),
  [CORAD](https://doi.org/10.1109/BigData47090.2019.9005580),
  [Elf](https://doi.org/10.14778/3587136.3587149) and [Elf+](https://arxiv.org/abs/2306.16053)
* [FPC](https://doi.org/10.1109/DCC.2007.44),
  [pFPC](https://doi.org/10.1109/DCC.2009.43),
  [FPCompress](https://github.com/burtscher/FPCompress),
  [FPZIP](https://github.com/LLNL/fpzip) and [SPDP](https://doi.org/10.1109/DCC.2018.00042)
