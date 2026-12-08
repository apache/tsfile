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

The current method is `write_table(Tablet&)`, not `write_tablet`. Flush
buffered rows before closing as demonstrated by the maintained examples.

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

Table FIELD names and tree measurement names are stored in chunk headers.
Queries and recovery read these names using their serialized byte length.
A name longer than 1 MiB can be read back and recovered if the file contains
the complete header. Recovery uses 64-bit file sizes and absolute offsets,
including when scanning and truncating past 2 GiB. If a read inside the
recorded file extent fails or returns fewer bytes than requested, recovery
returns an I/O error and preserves the file for a retry. Device IDs are
recovered segment by segment, including IDs larger than the read buffer.
Enumerating devices follows 64-bit offsets through every level of the device
index. An allocation failure while rebuilding the chunk or chunk group lists
returns `E_OOM` before truncation. A device with several recovered chunk
groups appends to its last group so queries preserve timestamp order. A torn
aligned chunk rolls back its whole group, while an intact group ending at EOF
can be recovered. Recovery and queries decode each aligned time chunk using
the encoding in its header, including across a change of writer settings.
If loading the root device index runs out of memory, the reader returns
`E_OOM` and can retry on the same file handle.

## Guidance

- Current readers use `query(..., ResultSet*&)`; do not reuse old
  `get_table_names()` or `read_table()` helpers without version verification.
- Prefer stack/RAII ownership where supported, but still follow explicit
  close/free requirements. Table result rows reuse string storage; copy values
  needed after advancing the result set.
- Use `cpp/examples/cpp_examples/` as executable API documentation.
- Verify with `./mvnw -P with-cpp clean verify` or the checkout's documented
  `cpp/build.sh` flow.
