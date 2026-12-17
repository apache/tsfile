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

# C++ Build and Parallel I/O

- For an installed SDK, set `CMAKE_PREFIX_PATH` to its prefix, call
  `find_package(TsFile CONFIG REQUIRED)`, and link `TsFile::tsfile`. This
  target supplies `TSFILE_STATIC` for static builds. Define it yourself when
  linking the MSVC static archive directly.
- Source builds default to shared. For a static build, use CMake
  `-DTSFILE_BUILD_SHARED=OFF`, Maven `-Dtsfile.build.shared=OFF`, or run
  `(cd cpp && bash build.sh --build-static)` from the repository root.
  Use separate build directories for shared and static libraries.
- Set `common::set_parallel_read_enabled`, `common::set_parallel_write_enabled`,
  and `common::set_thread_count` in `common/global.h` before starting I/O.
  Both flags default to enabled. Check the status when resizing the shared
  pool, and wait for active operations to finish before resizing it.
- Check every write status. Stop using a writer after a partially failed
  multi-column batch.

## Source Anchors

- Link selection: `cpp/CMakeLists.txt`, `cpp/src/CMakeLists.txt`,
  `cpp/build.sh`, `cpp/pom.xml`, and `cpp/README.md`
- Installed SDK: `cpp/cmake/TsFileConfig.cmake.in`,
  `cpp/cmake/libtsfile.pc.in`, and `packaging/README.md`
- Runtime API and defaults: `cpp/src/common/global.h`,
  `cpp/src/common/global.cc`, and `cpp/src/common/config/config.h`
- Write behavior: `cpp/src/writer/tsfile_writer.cc` and current writer tests
