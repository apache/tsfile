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

# C++ SDK

Use this reference only for C++ SDK work. Verify exact constructors and
ownership against public headers under `cpp/src/` in the target checkout.

## Table-Model Write

```cpp
storage::WriteFile file;
file.create("data.tsfile", O_WRONLY | O_CREAT | O_TRUNC, 0666);

storage::TableSchema schema(
    "sensors",
    {common::ColumnSchema("device", common::STRING, common::UNCOMPRESSED,
                          common::PLAIN, common::ColumnCategory::TAG),
     common::ColumnSchema("temperature", common::DOUBLE, common::UNCOMPRESSED,
                          common::PLAIN, common::ColumnCategory::FIELD)});

storage::TsFileTableWriter writer(&file, &schema);
storage::Tablet tablet(
    "sensors", {"device", "temperature"},
    {common::STRING, common::DOUBLE},
    {common::ColumnCategory::TAG, common::ColumnCategory::FIELD}, 1);
tablet.add_timestamp(0, 1);
tablet.add_value(0, "device", "d1");
tablet.add_value(0, "temperature", 20.5);
writer.write_table(tablet);
writer.flush();
writer.close();
```

Tablet columns can appear in any order. The writer matches them by name and
builds each device ID in the registered table's TAG order. If a tablet omits
a TAG before another supplied TAG, the omitted position is null. Even when
the tablet supplies column categories, an unknown column returns
`E_COLUMN_NOT_EXIST` and a type mismatch returns `E_TYPE_NOT_MATCH`.

The current method is `write_table(Tablet&)`, not `write_tablet`. Flush
buffered rows before closing as demonstrated by the maintained examples. Check
the return value of `close()` before treating the file as complete. It also
reports errors encountered while writing the Bloom filter and file index.
If building the Bloom filter fails, the writer discards the partial index.
If a Bloom path insertion runs out of memory, `close()` returns `E_OOM`.
In test builds, this also applies to Bloom hook lookup.
Repeated Bloom insertion failures on the same flushed data reuse the writer's
retained chunk metadata.
After the cause is resolved, you can retry `close()` directly or append more
rows before retrying.
If the sink fails while writing the footer, `close()` returns the write error.
The writer truncates the partial footer and seeks to the end of the chunk data.
After a successful rollback, you can append rows or retry `close()` directly.
If truncating or seeking fails, subsequent writes, `flush()`, `close()` and
both `add_tsfile_property()` overloads return `E_DATA_INCONSISTENCY`.
When adding a DATE by numeric column index, `Tablet::add_value` returns
`E_OUT_OF_RANGE` for an invalid index before converting the `std::tm` value.
Copying a `TableSchema` allocates storage for the copied columns and can throw
`std::bad_alloc` if that allocation fails.

## Table-Model Read

```cpp
storage::TsFileReader reader;
reader.open("data.tsfile");

storage::ResultSet* result = nullptr;
std::vector<std::string> columns{"device", "temperature"};
reader.query("sensors", columns, 0, 100, result);

bool has_next = false;
while (result->next(has_next) == common::E_OK && has_next) {
  double temperature = result->get_value<double>("temperature");
}
result->close();
reader.close();
```

C++ queries and recovery scans support complete chunks with table FIELD names
or tree measurement names longer than 1 MiB.

## Tree-Model Paths

A single measurement such as `s1` can use an empty device name (`""`).
Register and write it with that device name, then query it with `Path("s1")`.
This query also reads an empty device written by Java. If a file contains both
the C++ zero-segment device ID and Java's single empty-string segment, the
query selects the zero-segment ID.
The writer includes `.s1` in the file's Bloom filter, matching Java.
`TsFileReader::query_table_on_tree` can also read this measurement. An empty
device name contributes zero device-path columns to the result.
`query_table_on_tree` takes a trailing `batch_size`; a positive value returns
TsBlocks of up to that many rows instead of row-by-row results.

## Guidance

- Current readers use `query(..., ResultSet*&)`; do not reuse old
  `get_table_names()` or `read_table()` helpers without version verification.
- Prefer stack/RAII ownership where supported, but still follow explicit
  close/free requirements. Table result rows reuse string storage; copy values
  needed after advancing the result set.
- Use `cpp/examples/cpp_examples/` as executable API documentation.
