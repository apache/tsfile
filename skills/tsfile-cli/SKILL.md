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

Use results only after exit code 0. On failure, check stderr. Code 1 indicates
invalid arguments, 2 covers input, query setup and read failures, and 3 covers
runtime and output failures.

## Inspect and read

- Use `ls`, `schema`, and `preview` to discover objects, columns, and numeric
  sparklines. Use `head` with a limit for a preview, and `cat` for matching
  rows. Set `-t <table>` or `-d <device>` explicitly for multi-object input.
  For `head`, `cat`, and `export`, pass one `-m` per selected FIELD. Table
  results always include time and all TAGs.
- Read commands also accept `s3://`, `oss://`, and `http(s)://` URIs (via
  cached range reads; configure `--s3-endpoint`/`--s3-region` or `TSFILE_S3_*`/
  `AWS_*` env vars), as well as globs (e.g. `'./lake/**/*.tsfile'`) and
  directories with `-r`/`--recursive` (or bare directories for `preview`)
  with automatic footer-level time-range and scope pruning.
- Use `--field-filter C OP [V]` (`eq|neq|lt|le|gt|ge|regexp|is-null|not-null`)
  with `--field-match all|any` for table FIELD predicate pushdown.
- Use `-f arrow-stream` (or `export --type arrow-stream`) to stream columnar
  Arrow IPC directly into DuckDB (`read_arrow('/dev/stdin')`), Polars, or
  PyArrow without disk staging.
- Use `repair (-o <out> | --in-place)` to recover and seal unclosed local
  TsFiles.
- TAG regexes match the entire UTF-8 byte string. A single `.` matches
  `A` but cannot match `西`. Use `eq` for literal values. With two or more
  `--tag-filter` options, specify `--tag-match all` or `--tag-match any`.
- Use CSV to distinguish NaN, infinities, and NULL. NDJSON maps all three
  to `null` and writes INT64 and TIMESTAMP values as decimal strings.
- `head` and `cat` stage stdout on disk. Bound the read with `-n` or filters
  and keep diagnostics on stderr.
- Use `analyze` to see where a file's bytes went or how well it compresses:
  `analyze` for the layout summary, `analyze --by column|type|encoding|compression`
  for grouped payload sizes. It reads only headers, accepts `-f` and `--by`
  but no scope flags, and is NULL (CSV `\N`, NDJSON `null`, table `n/a`) where a
  ratio or count is undefined, never zero. It is a size report, not a value
  query; use `stats` or `cat` for values.
- The CLI's `count` is a read-only per-column report. For the Java tool that
  verifies or backfills persisted table point counts, see the sibling
  `../tsfile/SKILL.md` if installed.

## Export and import

- Always pass `--type` and an explicit `-t` or `-d` to `export`. Use `-o` for
  atomic single-file output. For multiple objects, repeat `-t` or `-d` and use
  a new `--output-dir`. A failure can leave earlier files in place. Accept the
  batch only on exit code 0 and `"complete": true` in `_manifest.json`.
- Use `write` for strict CSV with a `time` header and explicit TAG/FIELD
  declarations. Create a new output file and use strictly increasing
  timestamps per device. Use command help for the CSV NULL and escaping rules.
- Avoid `RLE` and `TS_2DIFF` for FLOAT or DOUBLE when precision matters.
  The CLI scales these values to two decimal places. Before writing `ALP`,
  check that any Java readers support ALP v1 decoding.
- Use the SDK to write Tree-model files or to write programmatically. Use the
  Java tools for directory imports, schema inference, Parquet, or Arrow input.
