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

# File Properties and TAG Filters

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

The Java table point-count metadata is a reserved use of file properties. Use
`references/java-tools.md` for inspection or backfill instead of editing those
keys directly.

Writers with duplicate timestamps enabled record `allowNonDecreasingTimestamps`
as UTF-8 `true`. Configure the writer policy in `advanced-apis.md`; setting
the property manually does not enable it.

## Table TAG Filters

Build TAG predicates against a `TableSchema`, apply them only to Table-model
queries, and pass field/time restrictions through their separate query
arguments. TAG values are strings; do not apply a TAG builder to FIELD columns.

- Java `TagFilterBuilder`: `eq`, `neq`, `lt`, `lteq`, `gt`, `gteq`,
  `betweenAnd`, `notBetweenAnd`, `regExp`, `notRegExp`, `like`, `notLike`, plus
  `and`, `or`, and `not`. Pass the result to the five-argument
  `ITsFileReader.query(..., Filter tagFilter)` overload.
- Python factories: `tag_eq`, `tag_neq`, `tag_lt`, `tag_lteq`, `tag_gt`,
  `tag_gteq`, `tag_regexp`, `tag_not_regexp`, `tag_is_null`,
  `tag_is_not_null`, `tag_between`, and `tag_not_between`. Compose with `&`,
  `|`, and `~`, then pass `tag_filter=` to `query_table` or
  `query_table_by_row`.
- C++ table queries accept a named `storage::Expression` in each of the
  `tag_filter` and `field_filter` arguments. Omit either with `nullptr`.
- C wrapper: construct `TagFilterHandle` values with the declared factory and
  composition functions, pass them to the tag-filter query entry point, and
  release them with `tsfile_tag_filter_free`.

Do not translate operator names mechanically across bindings: Java additionally
exposes LIKE, while current C++/Python expose explicit null predicates.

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
TEXT. A missing trailing TAG satisfies `is_null` and `NOT(tag = x)`. A TAG
regular expression compiles once and can be reused across queries.

For Unicode TAG values, C++ device indexes and range predicates follow
Java `String.compareTo` order (UTF-16 code units). For example, `😀` sorts
before `Ａ` (U+FF21). Equality is exact, with no Unicode normalization.

FIELD expressions bind to the same
`FieldFilter` for aligned and non-aligned series. It evaluates typed values
at each candidate timestamp. A NULL value is excluded by both a comparison
and its negation. FIELD `NOT BETWEEN` tests `value < lower || value > upper`,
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
- Python: `python/tsfile/tag_filter.py`, `python/tsfile/tsfile_reader.pyx`, and
  `python/tests/test_tag_filter*.py`
- C/C++: `cpp/src/reader/expression.h`,
  `cpp/src/reader/tsfile_reader.h`, and `cpp/src/cwrapper/tsfile_cwrapper.h`
- C++ example combining TAG and FIELD expressions: `cpp/examples/cpp_examples/demo_read.cpp`
- Properties: the current writer/reader interfaces plus
  `python/tests/test_tsfile_properties.py` and
  `cpp/test/writer/tsfile_properties_test.cc`
