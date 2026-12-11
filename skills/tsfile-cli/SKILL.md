---
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
name: tsfile-cli
description: >-
  Use the C++ tsfile-cli binary to inspect, preview, query, or export Apache
  TsFile files from the shell, or import strict CSV into a new table-model file.
---

# tsfile-cli

Use `tsfile-cli` from `PATH`, `cpp/build/<type>/bin/`, or
`cpp/target/build/bin/`. If the binary is missing and a checkout is available,
build it with `(cd cpp && bash build.sh -t=Debug)`.

Run `tsfile-cli <command> --help` for flags and result fields supported by the
installed binary. In a checkout, see `cpp/tools/README.md` relative to the
repository root.

## Inspect and read

- Use `ls` and `schema` to discover objects and columns. Use `head` with a limit
  for a preview, and `cat` for matching rows. Set `-t <table>` or `-d <device>`
  explicitly for multi-object input. Use one `-m` per selected column.
- Use CSV or NDJSON for pipelines. Keep diagnostics on stderr and check exit
  status before consuming the result. Use the CLI's limit and filters to
  bound the read.
- The CLI's `count` is a read-only per-column report. Use the sibling
  [TsFile skill](../tsfile/SKILL.md), when installed, for the Java tool that
  verifies or backfills persisted table point counts.

## Export and import

- Use `export` for committed output files. Select the output format with
  `--type` and use a new path. Multi-object export takes a new `--output-dir`.
- Use `write` for strict CSV with a `time` header and explicit TAG/FIELD
  declarations. Create a new output file and use strictly increasing
  timestamps per device. Use command help for the CSV NULL and escaping rules.
- Use the SDK to write Tree-model files or to write programmatically. Use the
  Java tools for directory imports, schema inference, Parquet, or Arrow input.
