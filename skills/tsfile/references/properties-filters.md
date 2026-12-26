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

# File Properties and Table Filters

## File-level Properties

Treat property values as untyped binary application metadata. Add or replace
them only while a writer is open, close the writer to persist them, and define
an explicit portable encoding for numbers or structures.

- Java: call `ITsFileWriter.addTsFileProperty(String, byte[])` and
  `ITsFileReader.getTsFileProperties()`.
- Python: call `add_tsfile_property(str, bytes)` and
  `get_tsfile_properties()`. The setter accepts exactly `bytes`; the reader
  preserves null as `None` and a non-null empty value as `b""`.
- C++: call `add_tsfile_property(...)` on `TsFileWriter` or
  `TsFileTableWriter`, and `TsFileReader::get_tsfile_properties()`. The
  `TsFileProperties` value distinguishes null from an empty byte vector.
- C: use the declarations and matching free function in
  `cpp/src/cwrapper/tsfile_cwrapper.h`; do not guess buffer ownership.

New files omit the reserved legacy keys `encryptLevel`, `encryptType`, and
`encryptKey` even if supplied as custom properties. Allow these keys to be
absent when inspecting a file. For page AEAD use the Java reader's
`hasFileEncryptionHeader()`. Older AEAD files can contain `encryptLevel=0`.
See [Java file encryption](../../../java/tsfile/README.md#file-encryption)
for legacy reads and per-file encryption. Java ignores the retired `encrypt_type`
property and `user_encrypt_token` environment variable. Files default to plaintext
unless page AEAD is configured explicitly. Call `Chunk.decryptToPlaintext()`
before merging encrypted chunks. Native writers reject `encrypt_flag_=true`
with `E_NOT_SUPPORT`, including when attaching a recovered writer.

The Java table point-count metadata is a reserved use of file properties. Use
`references/java-tools.md` for inspection or backfill instead of editing those
keys directly.

Writers with duplicate timestamps enabled record `allowNonDecreasingTimestamps`
as UTF-8 `true`. Configure the writer policy in `advanced-apis.md`; setting
the property manually does not enable it.

## Table filters

Use separate TAG and FIELD expressions in Python, C and C++. A TAG expression
selects devices by string segments. A FIELD expression selects rows by typed
values. Both conditions must hold. Pass the time range separately.

- Java `TagFilterBuilder`: `eq`, `neq`, `lt`, `lteq`, `gt`, `gteq`,
  `betweenAnd`, `notBetweenAnd`, `regExp`, `notRegExp`, `like`, `notLike`, plus
  `and`, `or`, and `not`. Pass the result to the five-argument
  `ITsFileReader.query(..., Filter tagFilter)` overload.
- Python `query_table` and `query_table_by_row` take a list of column names.
  Pass `tag_filter` and `field_filter` as expressions. Use `col("device") == "dev_a"` or the
  equivalent `tag_eq("device", "dev_a")`. All existing `tag_*` helpers remain
  available. Combine comparisons with `&`, `|` and `~` and parenthesize each
  comparison. Use `is_null()`, `is_not_null()`, `between(lo, hi)` and
  `not_between(lo, hi)`. Use `regexp()` and `not_regexp()` on string TAG and
  FIELD columns.
  For example, `field_filter=(col("x") > 0) & col("y").is_not_null()` can
  filter on `y` even when only `x` is projected. Python accepts bool, signed
  64-bit integer, float and string literals. Compare boolean columns explicitly,
  e.g. `(col("active") == True) & (col("x") > 4)`. Testing a bare column or an
  expression for truth raises `TypeError`. Depth above 512 raises `ValueError`
  at query time, counting the leaf as level one.
- C uses `tsfile_expression_create` and `tsfile_expression_between` to build
  an `ExpressionHandle` without a reader. For comparisons, use an
  `ExpressionOp` such as `TS_OPERATOR_EQ` or `TS_OPERATOR_GTEQ`. The legacy
  `TagFilterOp` type and `TAG_FILTER_*` constants alias the same operators.
  Set `ExpressionLiteral.type` to
  `TS_DATATYPE_BOOLEAN`, `TS_DATATYPE_INT64`, `TS_DATATYPE_DOUBLE` or
  `TS_DATATYPE_STRING` and provide the corresponding union member. Strings
  require a byte length. The constructors copy the input. On success,
  `tsfile_expression_and`, `tsfile_expression_or` and `tsfile_expression_not`
  take ownership of their operands. On failure, including exceeding
  `TSFILE_MAX_EXPRESSION_DEPTH` (512 levels), they return `NULL` and the caller
  retains the operands. Pass the roots to
  `tsfile_query_table_with_filters` or `tsfile_query_table_by_row_with_filters`,
  using `NULL` for an omitted condition. Both queries return `RET_INVALID_ARG`
  for a null table name or a null entry in the projection. An empty projection
  may use a null column array. Queries borrow the roots until return.
  Free each root with `tsfile_expression_free`. Existing `tsfile_tag_filter_*`
  functions and `TagFilterHandle` remain available.
- C++ table queries accept a named `storage::Expression` in each of the
  `tag_filter` and `field_filter` arguments. Omit either with `nullptr`.

### Numeric FIELD literals in C++, C and Python

Python accepts `int`, `float` and NumPy integer and floating-point scalars as
numeric literals. Integers must fit in INT64. Extended-precision NumPy floats
must be exactly representable as DOUBLE. A `Fraction` or `Decimal` raises
`TypeError` during expression construction, even for an exact value like
`Fraction(1, 2)`.

The reader checks each comparison and both bounds of a range during binding,
even with a zero row limit. Conversions involving an integer must preserve
the value exactly. DATE and TIMESTAMP use INT32 and INT64 respectively. An
INT32 column accepts `1.0`, but rejects `1.5`, NaN, infinities and values
outside its range. A FLOAT column rejects the integer `16777217` because it
would round to `16777216`. Floating-point conversions between FLOAT and DOUBLE
allow rounding (including `0.1` to FLOAT) and preserve NaN and infinities.
A finite value that would overflow to infinity fails. Numeric conversion
failures report `E_TYPE_NOT_MATCH` in C++, `RET_TYPE_NOT_MATCH` in C and
`TypeMismatchError` in Python.

## C++ table queries

Build an expression before opening a file or fetching its schema. Both
`query` and `queryByRow` bind the names and literal types when called. A
result owns its bound filters, so the caller can reuse or release the inputs.

```cpp
using E = storage::Expression;
auto site = E::compare("site", E::CompareOp::EQ, E::Literal::string("west"));
auto hot = E::compare("temperature", E::CompareOp::GT, E::Literal::float64(22.5));
storage::ResultSet* rows = nullptr;
int ret = reader.queryByRow("weather", {"temperature"}, 0, 100, rows,
                            site.get(), hot.get());
// On success, consume rows and call reader.destroy_query_data_set(rows).
```

TAG expressions match device ID segments for TAG columns declared as STRING or
TEXT. A missing trailing TAG satisfies `is_null` and `NOT(tag = x)`. Regular
expressions compile once and can be reused across queries. Matching operates
on UTF-8 bytes. For example, `^.$` matches `A`, and `^西$` matches `西`.
Malformed patterns such as `[` return `RET_INVALID_ARG` from C expression
construction and raise `InvalidArgumentError` when Python starts the query.

For Unicode TAG values, C++ device indexes and range predicates follow
Java `String.compareTo` order (UTF-16 code units). For example, `😀` sorts
before `Ａ` (U+FF21). Equality is exact, with no Unicode normalization.

FIELD expressions bind to the same
`FieldFilter` for aligned and non-aligned series. It evaluates typed values
at each candidate timestamp. A NULL value is excluded by both a comparison
and its negation. FIELD `REGEXP` and `NOT_REGEXP` bind to STRING, TEXT and
BLOB columns, search UTF-8 bytes and exclude NULL values (including under
`NOT`). A runtime `std::regex_error` during FIELD evaluation fails the read
with `E_INVALID_ARG` (`RET_INVALID_ARG` in C, `InvalidArgumentError` in
Python). FIELD `NOT BETWEEN` tests `value < lower || value > upper`,
so a NaN value fails both comparisons. An explicit `NOT(BETWEEN(...))` negates
the inclusive range test and selects a non-NULL NaN.

Aligned chunk and page pruning uses floating-point min/max only when the
physical encoding is known to preserve the values. With rounding encodings
such as RLE and TS_2DIFF, the reader compares decoded values. When every row
satisfies the FIELD predicate, the reader can apply the time range without
evaluating the FIELD predicate again. Offset and limit apply to matching rows.
A TAG expression passed to `prepare_table_series` must select a single device.

When upgrading, replace indexed TAG constructors and FIELD filter builders
with the named factories above. In both `query` and `queryByRow`, the FIELD
expression now comes immediately before the batch size. For a TAG-only query
with an explicit batch size, pass `nullptr` in that position.

```cpp
int batch_size = 1024;
int ret = reader.query("weather", {"temperature"}, start_time, end_time,
                       rows, site.get(), nullptr, batch_size);
```

## Source Anchors

- Java: `java/tsfile/src/main/java/org/apache/tsfile/read/filter/factory/TagFilterBuilder.java`,
  `java/tsfile/src/main/java/org/apache/tsfile/read/v4/ITsFileReader.java`, and
  `java/examples/src/main/java/org/apache/tsfile/v4/TagFilterExample.java`
- Python: `python/tsfile/expression.py`, `python/tsfile/tag_filter.py`,
  `python/tsfile/tsfile_reader.pyx` and `python/tests/test_table_expressions.py`
- C/C++: `cpp/src/reader/expression.h`,
  `cpp/src/reader/tsfile_reader.h`, and `cpp/src/cwrapper/tsfile_cwrapper.h`
- C++ example combining TAG and FIELD expressions: `cpp/examples/cpp_examples/demo_read.cpp`
- Properties: the current writer/reader interfaces plus
  `python/tests/test_tsfile_properties.py` and
  `cpp/test/writer/tsfile_properties_test.cc`
