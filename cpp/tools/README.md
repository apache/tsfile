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

# tsfile-cli — TsFile Command-Line Tool

`tsfile-cli` is a single, pipe-friendly C++ command-line tool for inspecting **and**
importing Apache TsFile (`.tsfile`) files from the shell — the TsFile analogue of
`parquet-cli` / `pqrs`. Read commands print data to **stdout** and diagnostics to
**stderr**, so they compose with `awk`, `jq`, `sort`, and friends; the `write` command
imports CSV into a new `.tsfile`. It is built on the public `storage::TsFileReader`
and `storage::TsFileTableWriter` APIs and does not modify the storage engine.

## Building from source

The CLI is part of the C++ module and is built by default (CMake option `BUILD_TOOLS=ON`).
The CMake target is `tsfile_cli`; the produced executable is named `tsfile-cli`.

**Prerequisites:** a C++11 compiler (GCC / Clang / MSVC) and CMake ≥ 3.11. The
build resolves third-party dependencies automatically from compatible system
packages, verified source archives, or the remaining repository copies. No
separate install step is needed with the default dependency policy.

Choose any one of the following.

**1. Build script (recommended).** From `cpp/`:

```bash
bash build.sh -t=Debug      # -> cpp/build/Debug/bin/tsfile-cli
bash build.sh               # Release (default) -> cpp/build/Release/bin/tsfile-cli
bash build.sh install       # Release build, then run make install
```

**2. Maven (builds the whole C++ module).** From the repository root:

```bash
./mvnw clean package -P with-cpp   # -> cpp/target/build/bin/tsfile-cli
```

**3. Plain CMake.** From `cpp/`:

```bash
mkdir -p build/Debug && cd build/Debug
cmake ../.. -DCMAKE_BUILD_TYPE=Debug
make -j tsfile_cli                 # -> build/Debug/bin/tsfile-cli
```

Verify the binary:

```bash
./build/Debug/bin/tsfile-cli --version    # -> tsfile-cli (Apache TsFile C++) <version>
./build/Debug/bin/tsfile-cli --help
```

The executable links the `tsfile` shared library built alongside it. To run it from
anywhere, either run it in place by its full path, or explicitly install it with
`bash build.sh install`, `cmake --install .`, or `make install`. The install step places
the binary under `<prefix>/bin` and `libtsfile` under `<prefix>/lib`. The build script
does not install by default.

## Usage

```
tsfile-cli <command> [options] <file.tsfile>
tsfile-cli --help | --version | help
```

Run `tsfile-cli <command> --help` to see the syntax, defaults, and result
fields supported by the installed binary.

| Exit code | Meaning |
|---|---|
| `0` | Complete success |
| `1` | Usage or argument error, including invalid scope, projection, or TAG regex |
| `2` | Input, query setup, or read error, including a missing or corrupt TsFile, failed row decoding, or invalid CSV data |
| `3` | Runtime or output error, including a target conflict, write failure, or commit failure |

Check the exit code before using output.

### Reading

| Command | Description |
|---|---|
| `ls` | List selected-model objects as `model, object` rows |
| `schema` | List schema rows for devices or tables |
| `meta` | File summary: `size_bytes`, `format_version`, and `model` |
| `stats` | FIELD statistics with counts, null counts, time range, values, and source |
| `count` | Read-only per-column counts |
| `sketch` | Print the physical file sketch, optionally to `-o` |
| `analyze` | Explain where the bytes of one file went: payload sizes, compression, and chunk/page size distributions, optionally grouped with `--by` |
| `head` | First N rows (default 10; use `-n`) |
| `cat` | All matching rows (`arrow-stream` streams without staging) |
| `export` | Export one object to `-o`, or multiple objects to `--output-dir`, using `--type` |
| `preview` | Fast summary card with metadata, schema, numeric sparklines, and sample rows |
| `repair` | Recover and seal an unclosed local TsFile via `RestorableTsFileIOWriter` |

`ls`, `schema`, and `meta` read metadata. `stats` can scan when statistics
are unavailable, and table-model `count` scans rows. The Java
[`tsfile-table-point-count` tool](../../java/tools/README.md) checks and can
backfill persisted table-level point counts.

Shared options:

| Option | Meaning |
|---|---|
| `-f, --format table\|ndjson\|csv\|arrow-stream` | Output format; defaults to `table` (`arrow-stream` for `head`/`cat`) |
| `-d, --device <id>` / `-t, --table <name>` | Scope to one device / table (mutually exclusive) |
| `-m, --measurements <name>` | Repeat once per column. Only FIELD columns are valid for `head`, `cat`, `export`, and `stats` |
| `-n, --limit N` / `--offset N` | Max rows / rows to skip (`head`, `cat`, `export`, `preview`) |
| `--start <time>` / `--end <time>` | Inclusive raw int64 timestamp range (`head`, `cat`, `export`) |
| `--tag-filter C OP [V]` | Table TAG predicate for row reads; `OP` is `eq`, `neq`, `regexp`, `is-null`, or `not-null` |
| `--tag-match all\|any` | Required when more than one `--tag-filter` is supplied |
| `--by column\|type\|encoding\|compression` | Group `analyze` output; valid for `analyze` only |
| `--field-filter C OP [V]` | Table FIELD predicate for row reads; `OP` is `eq`, `neq`, `lt`, `le`, `gt`, `ge`, `regexp`, `is-null`, or `not-null` |
| `--field-match all\|any` | Required when more than one `--field-filter` is supplied |
| `--s3-endpoint <url>` / `--s3-region <region>` | Override endpoint/region for `s3://` and `oss://` URIs (or use `TSFILE_S3_*` / `AWS_*` env vars) |
| `--s3-path-style` / `--s3-virtual-hosted` | Force path-style or virtual-hosted S3 URLs |

### Remote URIs, Directories, Globs, Arrow IPC & Crash Recovery

- **Remote range reads**: pass `s3://bucket/key.tsfile`, `oss://bucket/key.tsfile`, or `http(s)://host/path.tsfile` to read commands (`ls`, `schema`, `meta`, `stats`, `count`, `sketch`, `head`, `cat`, `export`, `preview`). Built on `libtsfile`'s cached range-read stack (requires libcurl at build time).
- **Directory & glob pruning**: pass a glob (`'./lake/**/*.tsfile'`) or a directory with `-r`/`--recursive` (`tsfile-cli cat -r ./lake/`) to `head`, `cat`, `meta`, `ls`, or `preview` (`preview` also accepts bare directories directly). Row queries automatically prune files outside `--start`/`--end` or missing `-t`/`-d` using footer metadata only (use `-v` to log scanned vs pruned counts to stderr).
- **Arrow IPC streaming**: `-f arrow-stream` (and `export --type arrow-stream`) emits zero-dependency Apache Arrow IPC Stream RecordBatches directly to stdout for piping into DuckDB (`read_arrow('/dev/stdin')`), Polars, or PyArrow.
- **Crash recovery**: `tsfile-cli repair (-o <out.tsfile> | --in-place) <file.tsfile>` recovers and seals valid chunk groups from unclosed edge/PLC TsFiles. See [`integrations/README.md`](./integrations/README.md) for `yazi`, `fzf`, `rga`, and DuckDB/PyArrow pipeline snippets.

For `head` and `cat`, pass `-d` or `-t` when the selected model has multiple
objects. Table results include `time`, all TAG columns, and the selected
FIELD columns. A `regexp` TAG filter matches the entire UTF-8 byte string.
For example, `--tag-filter device regexp 'dev_.*'` selects devices with TAG
values starting with `dev_`. A single `.` matches `A` but cannot match the
three bytes of `西`. Use `--tag-filter region eq '西'` for an exact match.

`ndjson` emits one JSON object per line. INT64 and TIMESTAMP values are
decimal strings. BOOLEAN, INT32, and finite FLOAT and DOUBLE values are bare.
NULL and non-finite float values are JSON `null`. CSV follows RFC 4180.
CSV nulls are unquoted `\N`; empty strings are quoted as `""`. Non-null STRING/TEXT
values beginning with `\` gain one extra leading `\`, using the same encoding rule
as CSV input described below. Timestamps are raw int64 values.

`head` and `cat` stage all output formats on disk until reading succeeds.
Aligned `table` output uses an additional spool. Reserve temporary disk space
for the result. Use `-n` to limit the read, since piping to `head` only limits
what the next process sees.

`sketch` accepts physical-layout output only. With `-o`, `--force` permits
replacing a regular file.

### Analyzing storage

`analyze` explains where the bytes of one standalone file went. It is read-only,
needs no IoTDB instance, data directory, `.resource` or Mods file, and decodes no
values. It walks the data area once from the front, reads only chunk-group,
chunk and page headers, and seeks past every page payload. Chunk and page
byte counts come from those headers. Point counts come from page statistics;
the page of a single-page chunk carries none, so those counts come from the
metadata index (the chunk statistics when present, otherwise the series
statistics for a series that has a single chunk). A page header can be larger
than the 4 KiB first read when it carries STRING or TEXT statistics; the read
window then grows as needed, never past the end of the chunk.

```bash
tsfile-cli analyze data.tsfile                              # file layout summary
tsfile-cli analyze --by column -f csv data.tsfile           # one row per column
tsfile-cli analyze --by type data.tsfile                    # group by data type
tsfile-cli analyze --by encoding data.tsfile
tsfile-cli analyze --by compression -f ndjson data.tsfile
```

`analyze` accepts `-f/--format` and `--by` only. Scope and query flags
(`-d`, `-t`, `-m`, `-n`, `--start`, ...) are rejected with exit code `1`
instead of being ignored, as for `sketch`; the command always covers the whole
file. Exit codes follow the table above. A truncated or damaged file exits `2`,
reports the problem on stderr, and writes nothing to stdout: output is produced
only after the whole file has been read and its layout has reconciled.

Without `--by`, the result is one `metric,value` stream in every format:

| Metric | Meaning |
|---|---|
| `file_bytes` | Size of the file |
| `data_bytes` | From the first chunk-group marker up to the separator, headers included |
| `metadata_bytes` | Indexes and footer after the separator, without the footer length and trailing magic |
| `framing_bytes` | File header (magic and version), separator, footer length, trailing magic: always 18 |
| `chunk_groups`, `chunks`, `pages` | Physical object counts. Empty pages count as pages |
| `field_points` | Non-null values of FIELD columns. Time and TAGs are excluded |
| `compressed_bytes` | Sum of page payload sizes in page headers, headers excluded |
| `uncompressed_bytes` | Sum of encoded, pre-compression page payload sizes |
| `compression_ratio` | `uncompressed_bytes / compressed_bytes` |
| `file_bytes_per_field_point` | `file_bytes / field_points`; the whole file size, not only payload |
| `chunk_bytes_min`, `chunk_bytes_median`, `chunk_bytes_max` | Serialized chunk sizes, chunk header included |
| `page_bytes_min`, `page_bytes_median`, `page_bytes_max` | Serialized page sizes, page header included |

`file_bytes = data_bytes + metadata_bytes + framing_bytes` always holds. The
command also checks that the headers and payloads it walked add up to exactly
`data_bytes` (chunk-group headers, chunk headers, page headers, payloads and the
17-byte operation index range marker), and exits `2` if they do not. Page
header lengths are the real unsigned var-int lengths on disk, which can differ
from the Java-style lengths that `sketch` prints. The median of an even number
of objects is the lower of the two middle sizes, so it is always a size that
occurs in the file.

With `--by`, each row carries these measures, rounded to two decimals where
fractional:

| Field | Meaning |
|---|---|
| `chunks`, `pages` | Chunks and pages in the group |
| `points` | Non-null values for FIELD columns, timestamps for TIME columns |
| `compressed_bytes`, `uncompressed_bytes` | Payload sizes as above |
| `compression_ratio` | Ratio of the group totals |
| `payload_pct` | `100 * compressed_bytes / total compressed_bytes` of the file |

`--by column` keys rows by `object,column,category,data_type,encoding,compression`.
The object is the table for a table-model file, merging all devices of the
table, and the device for a tree-model file. Distinct physical types,
encodings and compressions of one column stay separate rows. `category` is
`FIELD` or `TIME`. The shared time chunk of an aligned series is written once per
chunk group and reported as the column `time` (type `VECTOR`) with `points`
counting each timestamp once, not once per value column. Non-aligned series
keep their timestamps inside the value payload, so they have no `time` row and
those bytes are part of the series. `--by type`, `--by encoding` and
`--by compression` aggregate the same measures by `data_type`, `encoding` or
`compression` alone; the `VECTOR` type is the shared time chunks. In every
grouping the payload totals add up to the file totals. Rows are ordered by
descending `compressed_bytes`, then by the key fields in text order, so output
is deterministic.

Ratios are computed from totals and are never `0.00` when undefined: a ratio
with a zero denominator (for example an all-null column that stores no payload,
or `file_bytes_per_field_point` of a file without values) is `NULL`. A point
count that the index cannot supply for a single-page chunk is `NULL` too, as
are the size distributions of a file without chunks. `NULL` is `\N` in CSV and
JSON `null` in NDJSON; in `table` format it is written `n/a`. NDJSON writes
INT64 values (byte and object counts) as decimal strings and ratios as bare
numbers.

Text output preserves well-formed UTF-8 and replaces malformed UTF-8 in names
and text with U+FFFD (`�`). This also applies to sketch output and export
manifests. BLOB values remain hexadecimal strings.
NDJSON output fails before writing rows if replacement would produce duplicate
column names.

```bash
BIN=cpp/build/Debug/bin/tsfile-cli
$BIN ls -f csv data.tsfile                          # list tables / devices
$BIN meta data.tsfile                               # quick file overview
$BIN count -t table1 -f csv data.tsfile             # exact row/column counts
$BIN cat -t table1 --tag-filter device eq dev_1 -m temp -f csv data.tsfile
$BIN cat -t table1 -m temp -m humidity --start 1700000000000 -n 10 -f csv data.tsfile
$BIN export -t table1 --type csv -o table1.csv data.tsfile
```

`export` requires `--type` and an explicit object scope. For a single object,
use `-o` to commit the file atomically. The `--force` option permits replacing
an existing regular file.

For multiple objects, repeat `-d` or repeat `-t` and pass a new `--output-dir`.
Each numbered file is committed separately. If a later object fails, earlier
files can remain in the directory. Treat the export as complete only when the
command exits with code 0 and `_manifest.json` contains `"complete": true`.
Use a new directory for a retry.

### Writing (import)

`tsfile-cli write` imports strict CSV rows into a **new table-model** `.tsfile`.
It never creates a tree-model file. The CSV must contain a unique header with the
reserved `time` column plus exactly the TAG and FIELD names declared on the command line.
Data rows are mapped by header name, not by physical column order. There is no type
inference.

Timestamps must be **strictly increasing per device**, where a device is identified by its
`tag` column values (rows that share the same tags form one device's timeline). Rows for
different tag combinations may freely interleave and reuse timestamps. Out-of-order input is
rejected with the offending line number, and a failed import leaves no output file behind.
`--output` must not already exist and must differ from the input file.

```
tsfile-cli write --table <name> [--tag <name> STRING]... --field <name> <TYPE>... \
                 -o <out.tsfile> (--input <csv> | --stdin) \
                 [--encoding <TYPE> <ENC>]... [--compression <TYPE> <COMP>]... [-v]
```

`TYPE` is one of `BOOLEAN, INT32, INT64, FLOAT, DOUBLE, STRING, TEXT, TIMESTAMP, DATE, BLOB`.
`DATE` cells are written as `YYYY-MM-DD`; `TIMESTAMP` cells as raw int64 timestamps.
By default each column uses the engine's default encoding and compression for its type.
`--encoding` and `--compression` override by canonical data type, applying to every declared
TAG/FIELD of that type; they do not target individual columns and do not affect `time`.

Encoding overrides are validated against the SDK encoder/decoder factories,
including ALP and GORILLA_V1 for FLOAT/DOUBLE, and RLE for BOOLEAN/FLOAT/DOUBLE.
The [lossless numeric encodings](../../docs/numeric-encodings.md) are opt-in.
For example, use `--encoding INT64 FASTPFOR --encoding DOUBLE ELF_PLUS`.
The CLI uses the same names as the SDK, including `FPCMP_R`, `FPCMP_S` and
`RANS8_NATIVE`. Both Java and C++ can read files written with these encodings
once they support their encoding IDs. Older readers cannot decode them.

GORILLA_V1 reserves NaN as its end marker: CSV NaN values are rejected with the
column and line number, without committing output; NULL and infinities remain valid.
For FLOAT and DOUBLE, `RLE` and `TS_2DIFF` use two-decimal scaling and may
lose precision. For example, a DOUBLE value of `1.23456` reads back as `1.23`
with either encoding.
`schema` and verbose write summaries report ALP by name. Java readers with
ALP v1 support can query these FLOAT and DOUBLE series. Java writers do not
encode ALP. Native build options control compression availability. LZMA2 is
opt-in.

| Option | Meaning |
|---|---|
| `--table <name>` | Output table name (lower-cased) |
| `--tag <name> STRING` | Ordered TAG column; may be repeated |
| `--field <name> <TYPE>` | Ordered FIELD column; may be repeated |
| `--encoding <TYPE> <ENC>` | Override encoding for all declared columns of the data type |
| `--compression <TYPE> <COMP>` | Override compression for all declared columns of the data type |
| `-o, --output <path>` | Output `.tsfile` (required; must not already exist) |
| `-i, --input <path>` / `--stdin` | Choose exactly one CSV input source |
| `-v, --verbose` | Print a creation summary to stderr after commit (otherwise silent on success) |

CSV input uses RFC 4180 quoting with comma separators. A null value is unquoted `\N`;
an empty string is `""`.

For non-null STRING/TEXT values beginning with a backslash, prepend **one extra
leading backslash** when preparing CSV, including inside quoted cells. `write`
recognizes the unquoted NULL marker first, then removes exactly one leading `\`
from STRING/TEXT cells beginning with `\\`. The decoded literal `\N` remains text.
Quoting a cell does not disable this prefix decoding.

| CSV cell | Imported value |
|---|---|
| `\N` | NULL |
| `""` | Empty string |
| `\\N` | Literal text `\N` |
| `"\N"` | Literal text `\N` (quoted alternative) |
| `\\path` | Text `\path` with one leading backslash |
| `\\\path` | Text `\\path` with two leading backslashes |
| `"\\a,b"` | Text `\a,b` with one leading backslash and a comma |

Use the same rule for manually authored CSV and output from `cat -f csv` or
`export --type csv`. Backslashes elsewhere in a value, header names, and non-text
columns are unaffected.

Header errors, unused or duplicate physical overrides, unknown types, and
incompatible encodings fail before data rows are read. Target-file problems
such as an existing output, a missing parent directory, or output equal to input return
exit code `3`.

The command is silent on success (Unix-style). With `-v`, it prints a post-commit summary
and the effective physical settings for each declared column.

```bash
# round-trip through a pipe
printf 'time,id1,s1\n0,dev,0\n1,dev,10\n' \
  | tsfile-cli write --table t1 --tag id1 STRING --field s1 INT64 -o out.tsfile --stdin
tsfile-cli count -f csv out.tsfile          # -> model,object,column,category,...
```

For tree-model writes, JSON input, or programmatic use, use the C++ SDK directly — see
`cpp/examples/cpp_examples/demo_write.cpp` (`TsFileTableWriter` / `TsFileWriter` + `Tablet`).

## Using the skill with a coding agent

Point your agent at the [tsfile-cli skill](../../skills/tsfile-cli/SKILL.md)
to use it directly from this checkout. If your agent discovers project skills
in `.agents/skills/`, run these commands from the repository root.

```bash
mkdir -p .agents/skills/tsfile-cli
cp skills/tsfile-cli/SKILL.md .agents/skills/tsfile-cli/SKILL.md
```

In a new session, ask your agent to use the `tsfile-cli` skill to inspect,
export, or import a `.tsfile`. Re-run the copy command to update an installed copy.

## Source layout

```text
cpp/tools/
├── tools_main.cc          # main(): forwards argv to run_cli
├── cli/                   # argument parsing, top-level dispatch, exit codes
├── source/                # remote URI (s3/oss/http) & directory/glob pruning
├── format/                # csv/ndjson/table/arrow-stream output + CSV input
├── commands/              # commands, preview, repair, sketch, stats
└── integrations/          # yazi, fzf, rga, and DuckDB/PyArrow snippets
```
