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

# CLAUDE.md

This file provides repository-wide guidance for coding agents. `AGENTS.md` is a symbolic link to this file; edit this file to update both entry points.

## Project Overview

Apache TsFile is a columnar storage file format designed for time series data. The project provides implementations in three languages, each in its own top-level directory. The main branch is `develop`.

TsFile uses a hierarchical storage model: **Page → Chunk → ChunkGroup → File**. Data is organized by device, with each device's measurements stored as individual time series. Two write models exist: **aligned** (all measurements share timestamps) and **non-aligned** (independent timestamps per measurement).

## Repository Structure

| Directory | Language | Build System | Details |
|-----------|----------|--------------|---------|
| `java/`   | Java     | Maven        | [java/CLAUDE.md](java/CLAUDE.md) |
| `cpp/`    | C++      | CMake        | [cpp/CLAUDE.md](cpp/CLAUDE.md) |
| `python/` | Python   | setuptools + Cython | [python/CLAUDE.md](python/CLAUDE.md) |

The root `pom.xml` orchestrates all three via Maven profiles:

```bash
./mvnw clean verify -P with-java       # Java only
./mvnw clean verify -P with-cpp        # C++ only
./mvnw clean verify -P with-python     # Python (requires C++ built first)
```

### Local Iteration vs. Pre-Push Verification

These two entry points serve different purposes and are not interchangeable.

**While iterating**, run the already-built test artifacts directly for fast feedback:

```bash
./cpp/build/Release/lib/TsFile_Test                      # C++ test binary
./cpp/build/Release/lib/TsFile_Test --gtest_filter=Foo.*  # narrow to relevant cases
cd python && pytest tests/                                # Python tests
```

**Before committing or pushing**, run the Maven entry point that CI uses, from the repository root:

```bash
./mvnw -P with-cpp verify      # C++ changes
./mvnw -P with-python verify   # Python changes (also builds C++)
./mvnw -P with-java verify     # Java changes
```

These are smoke checks for a branch in flight. The checks required before pushing are scoped to the languages and surfaces you changed — including the C++ ASan run, Python binding sanitizer coverage where applicable, and formatting — and are defined under [Required Checks Before Pushing](#required-checks-before-pushing); they are not replaced by the commands above.

CI compiles, links, and packages through Maven, so running the test binary alone does not reproduce that pipeline. For example, a `constexpr` constant without an out-of-class definition links fine on macOS with the directly built binary but fails under Linux/LTO in CI.

## Cross-Module Dependencies

- **Python depends on C++**: The Python module uses Cython to bind to the C++ shared library (`libtsfile`). C++ must be built before Python (`-P with-python` implies C++ build).
- **Java is independent**: The Java implementation shares no build-time dependency with C++ or Python.
- All three implementations read/write the same TsFile binary format.

## Codec and File-Format Compatibility

- When adding or modifying encoders, decoders, or compression/decompression implementations, use the corresponding Java implementation in the current source version as the reference. Keep codec behavior and binary representation consistent with Java.
- The on-disk TsFile format must also remain consistent with Java for the same file-format version, including encoded/compressed payload structure, page/chunk headers, and metadata. Do not introduce language-specific file-format changes.
- For changes affecting codecs or the on-disk format, add or update regression tests covering codec behavior, boundary values, and block/page boundaries. Verify cross-language compatibility in both directions: Java must read files produced by the changed implementation, and the changed implementation must read Java-generated files.

## CLI and Skill Synchronization

- When SDK functionality is added or changed, review the corresponding CLI integration (`cpp/tools/` and `java/tools/`, as applicable) and synchronize commands, options, defaults, supported types/codecs, and errors in the same change. Reuse SDK capability information where available and add regression tests. If no CLI change is applicable, explain why in the change description.
- When a code change alters behavior, update the affected skill documentation in the same change. This includes API and CLI behavior, defaults, errors, build workflows, and encoding/compression or file-format behavior.
- Review `skills/tsfile/` for SDK and format changes, and `skills/tsfile-cli/` plus `cpp/tools/skills/tsfile-cli/` for CLI changes. Update the relevant `SKILL.md`, references, examples, and helper scripts as needed, keeping duplicated CLI documentation consistent.
- A behavior change is incomplete until the skill instructions and examples describe the resulting behavior accurately.

## Code Formatting

```bash
./mvnw spotless:apply    # Format all languages (Java: Google Java Format, C++: clang-format, Python: Black)
./mvnw spotless:check    # Check formatting without modifying
```

## Required Checks Before Pushing

Before pushing, run the checks for the languages and surfaces the change touches. The GitHub Actions workflows under `.github/workflows/` are split by language with path filters, so local verification mirrors that split. A change that touches several surfaces must satisfy every affected row.

| Changed surface | What must pass | Command (from the repository root) |
| --- | --- | --- |
| `java/**` only | Java build and tests | `./mvnw -P with-java verify` |
| `cpp/**`, except `cpp/src/cwrapper/**` | C++ build and tests, plus the C++ ASan run | `./mvnw -P with-cpp verify`, then `./mvnw clean verify -P with-cpp -Denable.asan=ON -Dbuild.type=RelWithDebInfo -Denable.lzma2=ON` |
| `cpp/src/cwrapper/**` or its public headers | The C++ checks above, plus the Python and Go bindings built on that C boundary | the C++ commands, then `./mvnw -P with-cpp clean package -DskipTests` to restore a non-sanitized native build, then `./mvnw -P with-python verify`, then `make -C go test vet` |
| C++ interfaces the Python binding declares directly — any `cdef extern` target in `python/tsfile/*.pxd` or `*.pyx`, such as `common/config/config.h`, `common/global.h`, and the `python_random_access_*_file.h` adapters | The C++ checks above, plus the Python extension build and tests | the C++ commands, then `./mvnw -P with-python verify` |
| `python/**` only | Python build and tests | `./mvnw -P with-python-only verify` |
| `go/**` only | Go tests, vet, and formatting | `make -C go test vet`, then `cd go && gofmt -l .` (must print nothing); add `make -C go race` for concurrency or lifetime changes |

- `spotless:check` is bound to each module's Maven lifecycle (Java and C++ in `validate`, Python in `process-sources`), so the `verify` commands above also enforce formatting for those languages. Do not pass `-Dspotless.skip=true` in these runs. Go formatting is not checked by `make test`, `make vet`, or CI, so check it explicitly.
- `with-python-only` reuses the C++ build under `cpp/target/build` and fails at `validate` when it is missing; produce it first with `./mvnw -P with-cpp -DskipTests package`. The same build provides the native library the Go module links against. If that directory was last produced by the C++ ASan run, clean and rebuild it first: ordinary (non-sanitized) Python and Go processes abort when they load instrumented libraries.
- cwrapper and the C++ interfaces the Python binding declares directly are shared boundaries: Python binds through Cython (via cwrapper and its own `cdef extern` declarations), Go through cgo, so changes to them are never C++-only changes.
- The Python binding sanitizer procedure (see `python/SANITIZER.md`) leaves instrumented Cython extensions in the build; clean and rebuild them without `TSFILE_SANITIZER` before running ordinary `pytest` again.

Shared build inputs are not scoped to one language: when a change touches the root `pom.xml`, `mvnw`, `.mvn/**`, `build.sh`, CMake files under `cpp/`, `cpp/third_party/**`, or `.github/workflows/**`, run the union of the rows above for every language those inputs affect.

Pure documentation-only changes are exempt from builds, tests, and sanitizer runs. For these changes, review the documentation for accuracy and consistency, verify referenced paths and commands, and run `git diff --check`. A change that also modifies code, executable scripts, or build/test configuration does not qualify for this exemption.

General rules apply to every run:

- Do not substitute focused tests, a build-only command, or an earlier revision's results for the required checks, and do not bypass tests, formatting, or other validation with skip flags in these verification runs.
- Inspect the applicable workflows in `.github/workflows/` for additional checks. When a change touches Python binding or ownership code, run the Python binding ASan/LSan procedure documented in `python/SANITIZER.md`; a successful ordinary Maven run does not establish that sanitizer checks passed.
- Codec and file-format changes keep the obligations in [Codec and File-Format Compatibility](#codec-and-file-format-compatibility); scoping the build checks does not relax the Java ↔ C++ cross-language verification.
- Check the actual test reports and exit statuses for the checks you ran. Record the commands and results before pushing. If a required check fails, is skipped, or cannot run in the current environment, report the blocker and do not push until it has passed on a supported environment.

## CI Path Filters

The GitHub Actions workflows under `.github/workflows/` use per-language `paths` whitelists so that documentation-only changes and unrelated language directories do not trigger builds. When adding a directory or shared build input that a workflow consumes, update that workflow's `paths` list in the same change. Markdown (`**.md`), `docs/**`, `skills/**`, `cpp/docs/**`, and other languages' source directories are intentionally excluded from the language test workflows.

## Internationalization

Java logs and exception messages use a runtime `ResourceBundle` approach so the same JAR can emit English or Simplified Chinese based on a JVM startup property. See `java/CLAUDE.md` for the convention. Switch language with `-Dtsfile.locale=zh`.

## License Header

Use the complete ASF source header in new TsFile-authored files that support comments.
Match the comment syntax to the file format. Use `<!-- -->` for Markdown, `/* */`
for Java and C++, and `#` for Python. Preserve third-party license and copyright
notices. [ASF source header policy](https://www.apache.org/legal/src-headers.html)

Keep license headers intact during bulk replacements and refactors. When adding
or restoring a standard header, check the full text including the disclaimer.
For generated sources, update the template that emits the header. ATR checks the
header wording separately from Maven RAT. [ATR license checks](https://releases.apache.org/docs/license-checks#lightweight-license-check)

## Git Commit

- Do NOT add `Co-Authored-By` trailer to commit messages.
