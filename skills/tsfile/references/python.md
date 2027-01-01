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

# Python SDK

Use this reference only for Python binding work. The Python package depends on
the C++ module in this source line; resolve the package version from
`python/pyproject.toml`.

## Table-Model Write

```python
from tsfile import (
    ColumnCategory,
    ColumnSchema,
    TableSchema,
    Tablet,
    TSDataType,
    TsFileTableWriter,
)

columns = [
    ColumnSchema("device", TSDataType.STRING, ColumnCategory.TAG),
    ColumnSchema("temperature", TSDataType.DOUBLE, ColumnCategory.FIELD),
]
schema = TableSchema("sensors", columns)
tablet = Tablet(
    schema.get_column_names(),
    [column.get_data_type() for column in schema.get_columns()],
    2,
)
tablet.add_timestamp(0, 1)
tablet.add_value_by_name("device", 0, "d1")
tablet.add_value_by_name("temperature", 0, 20.5)

with TsFileTableWriter("data.tsfile", schema) as writer:
    writer.write_table(tablet)
```

`ColumnSchema` exposes `get_column_name()` and `get_data_type()`; do not assume
it has a public `name` attribute.

Use `tablet.remove_column(name)` to discard a column and its buffered values.
`tablet.add_column(name, data_type)` appends a column with `None` in every row.
Existing columns retain their types and values across both operations.
`Tablet` stores column names in lowercase. You can use any capitalization
when reading or writing a value by column name or removing a column.

## Table-Model Read

```python
from tsfile import TsFileReader

with TsFileReader("data.tsfile") as reader:
    schemas = reader.get_all_table_schemas()
    schema = next(iter(schemas.values())) if isinstance(schemas, dict) else schemas[0]
    table_name = schema.get_table_name()
    with reader.query_table_by_row(
        table_name, ["device", "temperature"], limit=10
    ) as result:
        frame = result.read_data_frame(max_row_num=10)
```

`read_data_frame()` returns the next frame and `None` at EOF, like
`read_arrow_batch()`. With `batch_size > 0` each call consumes one native batch
(a batch may end early at a device boundary) and `max_row_num` must be omitted;
row-mode result sets return up to `max_row_num` rows (default 1024) per call.
Use `next()` for row-by-row reads, not between `read_data_frame()` calls.

```python
with reader.query_table("sensors", ["temperature"], batch_size=1024) as result:
    while (frame := result.read_data_frame()) is not None:
        consume(frame)
```

Integer and timestamp columns read as nullable `Int32`/`Int64`, so values above
2**53 stay exact.

## Tree-Model Write

Use `RowRecord.add_field(field_name, value, data_type)` to append measurements in
order. Each row starts with its own empty list unless you supply a field list.

```python
from tsfile import RowRecord, TimeseriesSchema, TSDataType, TsFileWriter

with TsFileWriter("tree.tsfile") as writer:
    writer.register_timeseries("root.d1", TimeseriesSchema("s1", TSDataType.INT64))
    row = RowRecord("root.d1", 1)
    row.add_field("s1", 42, TSDataType.INT64)
    writer.write_row_record(row)
```

For a `TSDataType.DATE` field holding a `datetime.date`, `get_date_value()` and
`get_object_value(TSDataType.DATE)` return the supplied date. `get_string_value()`
returns its `YYYY-MM-DD` representation. All three return `None` for a null field.

## Guidance

- Writers accept `allow_non_decreasing_timestamps=False`; this is process-wide.
  See `advanced-apis.md` for opt-in semantics.
- For persistent dataset indexes and bounded caches, see `dataframe-arrow.md`.
- Parallel controls: `set_parallel_read_enabled`, `set_parallel_write_enabled`,
  `set_thread_count` and matching `get_*` functions. Flags default to `True`,
  pool size to 6; counts outside `1..64` raise `InvalidArgumentError`.
  Configure before operations and never resize an in-use pool. Equivalent
  config keys: `parallel_read_enabled_`, `parallel_write_enabled_`, `thread_count_`.
- `TsFileReader` also accepts binary objects with `seek`, `tell`, and `read(size)`
  (e.g. fsspec streams); it retains the object, preserves its cursor, and does
  not close it. The caller owns the source. File objects are served through a
  block cache with sequential read-ahead (`read_cache_enabled_`,
  `read_cache_block_size_`, `read_cache_capacity_`,
  `read_cache_max_readahead_blocks_`; defaults on/256 KiB/256 MiB/8), so a
  remote scan issues roughly `file_size / block_size` requests. Local paths are
  not cached this way.
- `TsFileReader("s3://bucket/key", s3={...})` reads object storage natively
  over signed HTTP range requests when the build has libcurl
  (`s3_available()`); `oss://` works through the same S3-compatible API.
  `s3` keys: `endpoint`, `region`, `access_key_id`, `secret_access_key`,
  `session_token`, `path_style` (defaults to False for `oss://` and True for `s3://`), `connect_timeout_ms`,
  `request_timeout_ms`, `max_retries`, `prefetch_threads` (default 4, 0 =
  synchronous only). Single-thread builds read synchronously. With only a region,
  OSS uses `s3.oss-<region>.aliyuncs.com` and AWS China uses the
  `amazonaws.com.cn` suffix. Use environment credentials when the mapping omits all credential
  fields. To select anonymous access explicitly, pass both keys as empty
  strings. Provide an explicit credential pair and its optional session token
  together. Each range GET requires the strong ETag returned by HEAD. Reopen
  the reader if the object changes. The reader snapshots cache options at open and releases
  the GIL for network I/O and worker shutdown. Cached and in-flight payloads share its byte
  budget. Calls on one reader and its results are serialized, including close.
  Use separate readers for concurrent queries. Specify the bucket region for signed
  requests to custom or S3 Transfer Acceleration endpoints. HTTP 408 and 429 can be
  retried; other 4xx responses end the request immediately.
- For local paths, `set_file_read_backend(FileReadBackend.MMAP)`
  affects subsequently opened files; PREAD is default. See `advanced-apis.md`
  for backend semantics. File objects do not use this setting.
- Current bindings expose `query_table` and `query_table_by_row`; do not reuse
  older `get_table_names` or `read_table` examples without checking the target
  version.
- `query_table_on_tree(column_names, start_time, end_time, batch_size=0)` returns
  row-by-row results by default. A positive `batch_size` returns batches that
  `read_arrow_record_batch()` and `read_arrow_batch()` consume.
- Build `Expression` objects with `from tsfile import col`. Both table methods
  accept `tag_filter=col("site") == "east"` and `field_filter=col("temp") > 30`.
  Existing `tag_eq("site", "east")` is equivalent. Both forms lowercase column
  names like projections do. String literals retain their spelling.
  The optional positional arguments end with `tag_filter, batch_size, field_filter`.
  Compare boolean columns explicitly before combining conditions. Lossy integer conversions
  raise `TypeMismatchError` during binding. See `properties-filters.md` for
  floating-point rounding and expression depth limits.
- For repeated reads, `prepare_table_series(table_name, column_name, tag_filter)`
  requires exactly one matching device. Pass the handle to `query_prepared`
  or a list of aligned handles to `query_prepared_multi`. Close handles after
  use. Set `block_rows` for the block size and `limit` for the total rows.
  For automatic caching, see “Repeated point queries” in `python/README.md`.
- Schema collections may be lists or mappings depending on the binding layer;
  normalize them before reusable iteration.
- Use context managers for readers, writers, and results.
- Use `python/examples/example.py` and `python/tests/` as executable API
  documentation.
