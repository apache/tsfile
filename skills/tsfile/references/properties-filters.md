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

TAG filters apply to table-model device-ID columns and use string values.
Pass them to the table query alongside the time range or row window.

- Java `TagFilterBuilder`: `eq`, `neq`, `lt`, `lteq`, `gt`, `gteq`,
  `betweenAnd`, `notBetweenAnd`, `regExp`, `notRegExp`, `like`, `notLike`, plus
  `and`, `or`, and `not`. Pass the result to the five-argument
  `ITsFileReader.query(..., Filter tagFilter)` overload.
- Python factories: `tag_eq`, `tag_neq`, `tag_lt`, `tag_lteq`, `tag_gt`,
  `tag_gteq`, `tag_regexp`, `tag_not_regexp`, `tag_is_null`,
  `tag_is_not_null`, `tag_between`, and `tag_not_between`. Compose with `&`,
  `|`, and `~`, then pass `tag_filter=` to `query_table` or
  `query_table_by_row`.
- C++: construct a named `storage::Expression` and pass it to the TAG argument
  of `TsFileReader::query` or `queryByRow`. The reader binds names to the
  queried table. For standalone segment evaluation, use `TagFilter::bind`
  with a schema to obtain an executable filter.
- C wrapper: construct `TagFilterHandle` values with the declared factory and
  composition functions, pass them to the tag-filter query entry point, and
  release them with `tsfile_tag_filter_free`. A successful AND, OR or NOT
  owns its operands. Passing a null operand or passing the same handle twice
  to a binary operator returns `NULL` and leaves ownership with the caller.
  Memory exhaustion while constructing the compound filter terminates the
  calling process, including when invoked through Python or Go.

Do not translate operator names mechanically across bindings: Java additionally
exposes LIKE, while current C++/Python expose explicit null predicates.

## C++ table and tree predicates

Build named conditions with `storage::Expression` from `reader/expression.h`.
Use the same factories for TAGs, FIELDs and tree measurements. For example,
use `Expression::compare` for a FIELD comparison. A comparison retains its
reference, operator and typed literal. Queries bind
their own copy, so an expression can be used against multiple schemas and
released once the query returns.

```cpp
using E = storage::Expression;
auto hot = E::compare("temperature", E::CompareOp::GT, E::Literal::float64(22.5));
auto site = E::compare("site", E::CompareOp::EQ, E::Literal::string("west"));
storage::ResultSet* rows = nullptr;
int ret = reader.queryByRow("weather", {"temperature"}, 0, 100,
                            rows, site.get(), hot.get());
// Consume rows and call reader.destroy_query_data_set(rows) after success.
```

The C++ table queries `query` and `queryByRow` take
`const Expression*` for both `tag_filter` and `field_filter`.
Pass `nullptr` for either to omit that condition. Build a named expression for
TAG-only queries and for `prepare_table_series`. Each query owns its binding,
so the caller can release the expression after preparation.
Time bounds restrict the timestamps scanned. Offset and limit count rows that
pass the filters. TAG references must resolve to STRING TAG columns and match
device-ID segments. TAG regular expressions operate on these strings. FIELD
references bind to column types. Comparisons, inclusive ranges, null tests and
Boolean composition are available for values. For a missing TAG,
`NOT(column = x)` matches. For a NULL FIELD or tree measurement it excludes the
row. Aligned chunks and pages use the same FIELD statistics test. A rejected
chunk can be skipped before reading its headers. A complete match requires a
known positive time-row count. Inconclusive statistics fall back to finer-grained
evaluation.

For a tree query, pass selected `Path` objects and the same named expression
to `reader.query(paths, *hot, rows)`. Tree references are case-sensitive.
A full path can reference an unprojected series. A short name resolves to a
unique selected measurement, or to another measurement when the projection
identifies a single device. Ambiguous names fail binding. Rows are evaluated
after merging timestamps from projected and filter-only series. Only selected
series are exposed in the result. Existing path/time filter queries and
standalone TAG filter subclasses retain their original interfaces.

## Source Anchors

- Java: `java/tsfile/src/main/java/org/apache/tsfile/read/filter/factory/TagFilterBuilder.java`,
  `java/tsfile/src/main/java/org/apache/tsfile/read/v4/ITsFileReader.java`, and
  `java/examples/src/main/java/org/apache/tsfile/v4/TagFilterExample.java`
- Python: `python/tsfile/tag_filter.py`, `python/tsfile/tsfile_reader.pyx`, and
  `python/tests/test_tag_filter*.py`
- C/C++: `cpp/src/reader/filter/tag_filter.h`,
  `cpp/src/reader/tsfile_reader.h`, and `cpp/src/cwrapper/tsfile_cwrapper.h`
- Properties: the current writer/reader interfaces plus
  `python/tests/test_tsfile_properties.py` and
  `cpp/test/writer/tsfile_properties_test.cc`
