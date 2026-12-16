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
name: tsfile
description: >-
  Use the Apache TsFile SDKs and Java tools to design schemas, read and write
  files, import data, or check compatibility across languages and versions.
  Covers Java, Python, C++, and C, including Arrow and DataFrame integration.
  Use the tsfile-cli skill for shell operations with the C++ tsfile-cli binary.
---

# TsFile

Choose the Tree or Table model, then load the reference for the target binding.
Close writers to finalize the file and close readers and result sets to release
resources. Reopen generated files with the readers that need to consume them.

Run `scripts/resolve-version.sh` before selecting dependency versions or
version-sensitive calls. Pass `--root <checkout>` for a separate source tree.
Resolve repository paths such as `cpp/README.md` from the reported `tsfile_root`.
If it is `not-present`, use the bundled baseline, references, and examples.

Prefer public APIs, maintained examples, and tests from the target source or
release. Read [source policy](references/source-policy.md)
for conflicting versions or published-release claims and use
[the URL registry](references/docs-map.yaml) to locate official pages.

## SDK tasks

| Task | Reference |
| --- | --- |
| Choose a model, schema, or data type | [Core concepts](references/core-concepts.md) |
| Read or write through one binding | [Java](references/java.md), [Python](references/python.md), [C++](references/cpp.md), [C](references/c.md) |
| Choose pandas conversion, file datasets, or Arrow batches | [DataFrame and Arrow](references/dataframe-arrow.md) |
| Query with TAG or FIELD predicates, or access file properties | [Properties and filters](references/properties-filters.md) |
| Link the native library or configure parallel reads and writes | [C++ build and parallel I/O](references/cpp-build-write.md) |
| Check supported codecs or troubleshoot throughput | [Encoding and compression](references/encoding-compression.md), [Performance](references/performance.md) |
| Query by row, use metadata, recover a writer, or use specialized Java APIs | [Advanced APIs](references/advanced-apis.md) |
| Diagnose cross-version, build, or runtime compatibility | [Compatibility](references/compatibility.md) |

## Tool selection

- Use the [Java tools](references/java-tools.md) for CSV, Parquet, or Arrow
  imports that need schema inference or directory processing, and for checking
  or backfilling table point-count metadata. A backfill may replace the input
  file, so follow the mutation checks before running it.
- For shell inspection, preview, export, and explicit single-table CSV import,
  use the sibling `../tsfile-cli/SKILL.md` if installed. The CLI's `count`
  command reports per-column counts.

## Examples

Use the target checkout's examples in `java/examples/`, `python/examples/`, or
`cpp/examples/`. For a starter project without a compatible checkout, use the
appropriate template in `assets/`. The Java template requires
`-Dtsfile.version=<version>`. After editing a bundled template, run
`scripts/validate-assets.sh`. Use `scripts/example.py` for Python API metadata
or writer examples.
