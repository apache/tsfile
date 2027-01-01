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

# TsFile Core Concepts

Use this offline reference for model selection, schema design, supported value
types, and the language-independent read/write lifecycle. Read a language
reference separately only after selecting the binding.

## Data Models

- Tree model identifies a time series by device and measurement. Use it when
  device paths and measurement hierarchies are the natural identity.
- Table model organizes data into tables. TAG columns identify a device or
  entity; FIELD columns store measured values.
- Do not translate Tree and Table APIs by name alone. Their registration,
  filtering, and result APIs differ.

## Schema Decisions

- Use TAG columns for identifiers and relatively static dimensions such as
  device, location, or sensor type.
- Use FIELD columns for observations such as temperature, pressure, status, or
  counters.
- Choose the narrowest type that preserves the input domain:
  - `BOOLEAN` for flags.
  - `INT32` or `INT64` for integral values and counters.
  - `FLOAT` or `DOUBLE` for measurements requiring fractional precision.
  - `STRING` or `TEXT` for textual values; availability and naming may differ
    by binding.
  - `TIMESTAMP` and `DATE` for time-valued fields.
  - `BLOB` for opaque binary data.
- Confirm that the chosen binding supports a type/encoding combination before
  overriding defaults.

## Write Lifecycle

1. Select Tree or Table model.
2. Define and register the schema required by that model.
3. Create a writer.
4. Populate tablets/batches for normal throughput; use single-record writes
   only when latency or application structure requires them.
5. Write complete batches, flush when required by the binding, and close the
   writer to finalize the file.
6. Reopen the file and validate schema plus representative values.

## Read Lifecycle

1. Open the file with the matching reader.
2. Discover or provide the model and schema.
3. Select only required measurements or columns.
4. Bound the time range and supported filters when possible.
5. Consume rows or columnar batches incrementally.
6. Close the result set before closing the reader.

## Result-Column Semantics (Tree Model)

For tree-model time-range queries using C++ `TsFileReader::query(paths,
start_time, end_time, result_set)` or Python `query_timeseries()`, the result
starts with `time` and lists the selected measurements found in the file in
selection order. Measurements that share a timestamp contribute their values to
the same row. A measurement with no data in the range keeps its declared
type and has a NULL value in every returned row. If time statistics rule out the
requested range for every selected series, the result keeps the columns and
returns zero rows. On an aligned device, the shared time axis can also supply a
timestamp at which only unselected measurements have values. The query may
return that timestamp with NULL in every selected measurement column.
Missing measurements are omitted, so use the result metadata to locate columns.
Java tree queries with a global time filter also retain selected measurements
whose data all fall outside the requested range.

For C++ `TsFileReader::query(QueryExpression*, ResultSet*&)` with a series
predicate, selecting a missing measurement makes the query fail. A missing
measurement used only in the predicate contributes no matching timestamps.
Global time predicates combined with `AND` or `OR` select rows by timestamp
for both numeric and string measurements. Pass a heap-allocated query from
`QueryExpression::create` once. The reader takes ownership even on failure.
If you call `query.optimize()` yourself and it fails, supply a new predicate
with `set_expression()` before retrying. Changing the selected paths alone
cannot restore the consumed predicate.
If a global time predicate must be copied to a series, its `clone()` must
return an independent copy. Otherwise the query returns `E_INVALID_ARG` and
sets the result to `nullptr`. Keep a successful result open while reading
rows and release it with `reader.destroy_query_data_set(result)`.

For C++ tree queries, use the exact case of the full path from the result
metadata, especially when multiple devices share a measurement name.
The built-in `time` column accepts any capitalization.
Use `is_null` to distinguish a missing value from an empty string or blob.
Check the return code of `next(has_next)` before using `has_next`. If using
`ResultSetIterator`, check `getErrorCode()` after `hasNext()` returns false
or `next()` returns null. Only `E_OK` indicates normal completion. On a
read error, stop and release the result set.

C++ time filters enumerate closed intervals in ascending order with
`get_time_ranges()`. `IN` returns one point per distinct timestamp. `NOT IN`
returns the gaps between excluded timestamps, including any leading or trailing
interval within the signed 64-bit time domain. An empty `IN` list matches
nothing, and an empty `NOT IN` list matches the entire time domain.
`AndFilter` intersects its operands' intervals and `OrFilter` merges overlapping
intervals. Two empty operands yield an empty list for either operator. The
caller owns the returned vector and each `TimeRange` in it.

## Cross-Language Files

- Write with one binding and read with every binding required by the target
  system.
- Verify nulls, timestamps, textual values, `DATE`, and `BLOB` explicitly;
  language representations may differ even when the file type is compatible.
- Keep the writer and readers on compatible TsFile format/library versions.
