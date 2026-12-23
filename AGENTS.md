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

# AGENTS.md

Keep repository-wide coding agent instructions in this file and module-specific instructions in the module's `AGENTS.md`.

## Project Overview

Apache TsFile is a columnar storage file format designed for time series data. The project provides implementations in Java, C++, Python, and Go, each in its own top-level directory. The main branch is `develop`.

TsFile uses a hierarchical storage model: **Page → Chunk → ChunkGroup → File**. Data is organized by device, with each device's measurements stored as individual time series. Two write models exist: **aligned** (all measurements share timestamps) and **non-aligned** (independent timestamps per measurement).

## Repository Structure

| Directory | Language | Build System | Details |
|-----------|----------|--------------|---------|
| `java/`   | Java     | Maven        | [java/AGENTS.md](java/AGENTS.md) |
| `cpp/`    | C++      | CMake        | [cpp/AGENTS.md](cpp/AGENTS.md) |
| `python/` | Python   | setuptools + Cython | [python/AGENTS.md](python/AGENTS.md) |
| `go/`     | Go       | Make + cgo   | [go/README.md](go/README.md) |

The root `pom.xml` orchestrates Java, C++, and Python via Maven profiles:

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

**Before committing or pushing**, run the Maven / Make entry points matching the changed languages and triggered CI workflows, from the repository root:

```bash
./mvnw -P with-java verify     # Java changes
./mvnw -P with-cpp verify      # C++ changes
./mvnw -P with-python verify   # Python changes (also builds C++)
make -C go test vet            # Go changes
```

The checks required before pushing are scoped to the languages, surfaces, and `.github/workflows/` CI workflows your change triggers — including the C++ ASan run and Python binding sanitizer coverage only where applicable — and are defined under [Required Checks Before Pushing](#required-checks-before-pushing).

CI compiles, links, and packages through Maven, so running the C++ test binary alone does not reproduce that pipeline. For example, a `constexpr` constant without an out-of-class definition links fine on macOS with the directly built binary but fails under Linux/LTO in CI.

## Cross-Module Dependencies

- **Python and Go depend on C++**: The Python module uses Cython to bind to the C++ shared library (`libtsfile`), so `-P with-python` implies a C++ build. The Go module binds to `cpp/src/cwrapper/` via cgo and expects a pre-built native library under `cpp/target/build`.
- **Java is independent**: The Java implementation shares no build-time dependency with C++, Python, or Go.
- All implementations read/write the same TsFile binary format.

## Codec and File-Format Compatibility

- When adding or modifying encoders, decoders, or compression/decompression implementations, use the corresponding Java implementation in the current source version as the reference. Keep codec behavior and binary representation consistent with Java.
- The on-disk TsFile format must also remain consistent with Java for the same file-format version, including encoded/compressed payload structure, page/chunk headers, and metadata. Do not introduce language-specific file-format changes.
- For changes affecting codecs or the on-disk format, add or update regression tests covering codec behavior, boundary values, and block/page boundaries. Verify cross-language compatibility in both directions: Java must read files produced by the changed implementation, and the changed implementation must read Java-generated files.

## CLI and Skill Synchronization

- When SDK functionality is added or changed, review the corresponding CLI integration (`cpp/tools/` and `java/tools/`, as applicable) and synchronize commands, options, defaults, supported types/codecs, and errors in the same change. Reuse SDK capability information where available and add regression tests. If no CLI change is applicable, explain why in the change description.
- Update a skill only to correct misleading instructions or examples, remove obsolete workarounds, or add guidance needed to choose a tool, construct a call, handle a failure, or verify the result.
- Leave skills unchanged when a bug fix restores expected behavior and the existing guidance remains accurate and sufficient. Do not add notes solely to record a behavior change or restate an API default.
- Keep `skills/tsfile/` and `skills/tsfile-cli/` focused on task routing, operational constraints, and offline examples needed to complete a task. Link to the version-matched SDK documentation, examples, and CLI help for public behavior.
- Place implementation and performance notes with the relevant module or source. Keep build verification and CI procedures in the contributor documentation or workflow that runs them.

## Code Formatting

Run Spotless only for the language profile(s) your change touches:

```bash
./mvnw spotless:apply -P with-java       # Format Java (Google Java Format)
./mvnw spotless:apply -P with-cpp        # Format C++ (clang-format)
./mvnw spotless:apply -P with-python     # Format C++ and Python (Black)
./mvnw spotless:check -P with-java       # Check Java formatting without modifying
```

For Go code, check formatting with `cd go && gofmt -l .` (must print nothing).

## Required Checks Before Pushing

Before pushing, run **only the checks corresponding to the languages, surfaces, and `.github/workflows/` CI workflows triggered by your change**. Do not run unrelated language suites (for example, do not build/test C++, C++ ASan, Python, or Go for a Java-only change unless it alters codecs or the on-disk binary format and therefore requires cross-language compatibility verification). A change that touches multiple surfaces must satisfy every affected row.

| Changed surface | Triggered CI workflow(s) | What must pass | Command (from the repository root) |
| --- | --- | --- | --- |
| `java/**` only (non-`.md`) | `unit-test-java.yml` (plus `code-coverage.yml`, and `compatibility-test.yml` when touching `java/common/src/main/**`, `java/tsfile/src/main/**`, `java/*/pom.xml`, or `java/tsfile/src/test/java/org/apache/tsfile/compatibility/**`) | Java build, formatting, and tests | `./mvnw -P with-java verify` |
| `cpp/**` (non-`.md`, except `cpp/docs/**`, `cpp/src/cwrapper/**`, and Python-bound headers) | `unit-test-cpp.yml`, `unit-test-cpp-msvc.yml`, `cppcheck.yml`, `code-coverage.yml` (plus `compatibility-test.yml` for `cpp/src/**`, `cpp/CMakeLists.txt`, `cpp/cmake/**`, `cpp/third_party/**`; `unit-test-python*.yml` also watches `cpp/**`) | C++ build, formatting, and tests, plus the C++ ASan run | `./mvnw -P with-cpp verify -Denable.lzma2=ON`, then `./mvnw clean verify -P with-cpp -Denable.asan=ON -Dbuild.type=RelWithDebInfo -Denable.lzma2=ON` |
| `cpp/src/cwrapper/**` or its public headers | C++ workflows above, plus `unit-test-python.yml`, `unit-test-python-msvc.yml`, `unit-test-go.yml` | The C++ checks above, plus the Python and Go bindings built on that C boundary | the C++ commands, then `./mvnw -P with-cpp clean package -DskipTests` to restore a non-sanitized native build, then `./mvnw -P with-python verify`, then `make -C go test vet` |
| C++ interfaces the Python binding declares directly — any `cdef extern` target in `python/tsfile/*.pxd` or `*.pyx`, such as `common/config/config.h`, `common/global.h`, and the `python_random_access_*_file.h` adapters | C++ workflows above, plus `unit-test-python.yml`, `unit-test-python-msvc.yml` | The C++ checks above, plus the Python extension build and tests | the C++ commands, then `./mvnw -P with-cpp clean package -DskipTests` to restore a non-sanitized native build, then `./mvnw -P with-python verify` |
| `python/**` only (non-`.md`) | `unit-test-python.yml`, `unit-test-python-msvc.yml` | Python build, formatting, and tests | `./mvnw -P with-python-only verify` |
| `go/**` only (non-`.md`) | `unit-test-go.yml` | Go tests, vet, and formatting | `make -C go test vet`, then `cd go && gofmt -l .` (must print nothing); add `make -C go race` for concurrency or lifetime changes |
| Shared build/CI inputs (`pom.xml`, `mvnw`, `mvnw.cmd`, `.mvn/**`, `checkstyle.xml`, `compat/compatibility-matrix.csv`, `cpp/build.sh`, `cpp/CMakeLists.txt`, `cpp/cmake/**`, `cpp/third_party/**`, `.github/workflows/**`) | Every workflow whose `paths` filter matches the modified file(s) | The union of the rows above for every affected workflow/language | Inspect the matching `paths` filters in `.github/workflows/` and run the corresponding commands above |
| Pure documentation-only changes (`**.md`, `docs/**`, `skills/**`, `cpp/docs/**`) | None of the language test workflows | Doc accuracy, path/command verification, whitespace check | Review for accuracy and consistency, verify referenced paths and commands, and run `git diff --check` |

- `spotless:check` is bound to each module's Maven lifecycle (Java and C++ in `validate`, Python in `process-sources`), so the `verify` commands above also enforce formatting for those languages. Do not pass `-Dspotless.skip=true` in these runs. Go formatting is not checked by `make test`, `make vet`, or CI, so check it explicitly.
- `with-python-only` reuses the C++ build under `cpp/target/build` and fails at `validate` when it is missing; produce it first with `./mvnw -P with-cpp -DskipTests package`. The same build provides the native library the Go module links against. If that directory was last produced by the C++ ASan run, clean and rebuild it first: ordinary (non-sanitized) Python and Go processes abort when they load instrumented libraries.
- `cwrapper` and the C++ interfaces the Python binding declares directly are shared boundaries: Python binds through Cython (via `cwrapper` and its own `cdef extern` declarations), Go through cgo, so changes to them are never C++-only changes.
- The Python binding sanitizer procedure (see `python/SANITIZER.md`) leaves instrumented Cython extensions in the build; clean and rebuild them without `TSFILE_SANITIZER` before running ordinary `pytest` again.
- Pure documentation-only changes do not qualify for the exemption if the same change also modifies code, executable scripts, or build/test configuration.

General rules apply to every run:

- Do not substitute focused tests, a build-only command, or an earlier revision's results for the required checks of the affected surface(s), and do not bypass tests, formatting, or other validation with skip flags in these verification runs.
- Inspect the applicable workflows in `.github/workflows/` for additional checks triggered by your diff. When a change touches Python binding or ownership code, run the Python binding ASan/LSan procedure documented in `python/SANITIZER.md`; a successful ordinary Maven run does not establish that sanitizer checks passed.
- Codec and file-format changes keep the obligations in [Codec and File-Format Compatibility](#codec-and-file-format-compatibility); scoping the build checks does not relax the Java ↔ C++ cross-language verification.
- Check the actual test reports and exit statuses for the checks you ran. Record the commands and results before pushing. If a required check fails, is skipped, or cannot run in the current environment, report the blocker and do not push until it has passed on a supported environment.

### CI and Coverage

To reproduce a CI job, use the workflow from the same checkout for its platform, toolchain, and commands.

- For Java and C++ coverage, follow the [coverage workflow](.github/workflows/code-coverage.yml). The report-generation step produces Java JaCoCo XML files and a C++ LCOV trace file at `cpp/target/coverage_filtered.info`. The upload steps list the paths for each language.
- For Python, follow the [binding workflow](.github/workflows/unit-test-python.yml). If it builds Cython extensions with tracing for line coverage, reproduce those steps in a disposable checkout because the tracing build overwrites the in-place extensions. For memory and ownership checks, follow the [sanitizer guide](python/SANITIZER.md).

## CI Path Filters

Run `ruby skills/check_front_matter.rb` from the repository root after changing either skill entry point. The [skill workflow](.github/workflows/skills.yml) runs this check independently of the language builds.

The GitHub Actions workflows under `.github/workflows/` use per-language `paths` whitelists so that documentation-only changes and unrelated language directories do not trigger builds. When adding a directory or shared build input that a workflow consumes, update that workflow's `paths` list in the same change. Markdown (`**.md`), `docs/**`, `skills/**`, `cpp/docs/**`, and other languages' source directories are intentionally excluded from the language test workflows.

## Internationalization

Java logs and exception messages use a runtime `ResourceBundle` approach so the same JAR can emit English or Simplified Chinese based on a JVM startup property. See [java/AGENTS.md](java/AGENTS.md) for the convention. Switch language with `-Dtsfile.locale=zh`.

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
