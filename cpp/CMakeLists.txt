#[[
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

    https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
]]
cmake_minimum_required(VERSION 3.11)
option(TSFILE_MSVC_STATIC_RUNTIME
        "Use the static MSVC runtime throughout a portable bundled build" OFF)
if (POLICY CMP0091)
    # Use the runtime property for both /MD and /MT builds so exported SDK
    # metadata describes the actual compiler selection. Select this before
    # project() and inherit it in dependencies with older policy versions.
    cmake_policy(SET CMP0091 NEW)
    set(CMAKE_POLICY_DEFAULT_CMP0091 NEW)
endif ()
if (TSFILE_MSVC_STATIC_RUNTIME)
    if (NOT POLICY CMP0091)
        message(FATAL_ERROR "TSFILE_MSVC_STATIC_RUNTIME requires CMake 3.15+")
    endif ()
    set(CMAKE_MSVC_RUNTIME_LIBRARY "MultiThreaded$<$<CONFIG:Debug>:Debug>")
endif ()
project(TsFile_CPP)

if (DEFINED ToolChain)
    include(${CMAKE_SOURCE_DIR}/cmake/ToolChain.cmake)
    message(STATUS "Using ToolChain: ${CMAKE_TOOLCHAIN_FILE}")
else()
    message(STATUS "Not using ToolChain")
endif ()

if (POLICY CMP0079)
    cmake_policy(SET CMP0079 NEW)
endif ()
if (POLICY CMP0074)
    cmake_policy(SET CMP0074 NEW)
endif ()
set(TsFile_CPP_VERSION 2.6.0.dev)

include(GNUInstallDirs)
include(${CMAKE_CURRENT_SOURCE_DIR}/cmake/TsFilePublicHeaders.cmake)

# The package version identifies the source release. Development suffixes are
# intentionally removed from generated package metadata and never enter the
# SONAME.
string(REGEX MATCH "^[0-9]+\\.[0-9]+\\.[0-9]+" TSFILE_PACKAGE_VERSION
        "${TsFile_CPP_VERSION}")
if ("${TSFILE_PACKAGE_VERSION}" STREQUAL "")
    message(FATAL_ERROR
            "TsFile_CPP_VERSION must start with a semantic version: "
            "${TsFile_CPP_VERSION}")
endif ()
set(TSFILE_ARCHIVE_VERSION "${TSFILE_PACKAGE_VERSION}" CACHE STRING
        "Version used in portable archive names")
set(TSFILE_DEBIAN_PACKAGE_VERSION "${TSFILE_PACKAGE_VERSION}" CACHE STRING
        "Complete Debian package version")
set(TSFILE_RPM_PACKAGE_VERSION "${TSFILE_PACKAGE_VERSION}" CACHE STRING
        "RPM Version value")
set(TSFILE_RPM_PACKAGE_RELEASE "1" CACHE STRING
        "RPM Release value")
set(TSFILE_ABI_VERSION "2" CACHE STRING
        "TsFile shared-library ABI epoch (changes only on ABI breaks)")
if (NOT TSFILE_ABI_VERSION MATCHES "^[0-9]+$")
    message(FATAL_ERROR "TSFILE_ABI_VERSION must be a positive integer")
endif ()

include(${CMAKE_CURRENT_SOURCE_DIR}/cmake/DependencySource.cmake)
if (TSFILE_MSVC_STATIC_RUNTIME AND
        NOT TSFILE_DEPENDENCY_SOURCE STREQUAL "BUNDLED")
    message(FATAL_ERROR
            "TSFILE_MSVC_STATIC_RUNTIME requires TSFILE_DEPENDENCY_SOURCE=BUNDLED "
            "so prebuilt dependencies cannot introduce a different MSVC runtime")
endif ()
list(APPEND CMAKE_MODULE_PATH "${CMAKE_CURRENT_SOURCE_DIR}/cmake")

option(TSFILE_BUILD_SHARED "Build libtsfile as a shared library" ON)
message("cmake using: TSFILE_BUILD_SHARED=${TSFILE_BUILD_SHARED}")

if (MSVC)
    # MSVC does not provide a /std:c++11 flag; C++11 is its implicit baseline.
    # The lowest explicitly settable standard is /std:c++14. Without this flag,
    # the default varies by VS version (VS2017+ defaults to C++14 mode with some
    # C++17 extensions), so we pin it explicitly for reproducibility.
    set(CMAKE_CXX_FLAGS "$ENV{CXXFLAGS} /W3 /utf-8 /EHsc /bigobj /Zc:__cplusplus /std:c++14")
    add_definitions(-DNOMINMAX -D_CRT_SECURE_NO_WARNINGS -D_CRT_NONSTDC_NO_WARNINGS
                    -D_SCL_SECURE_NO_WARNINGS -D_WINSOCK_DEPRECATED_NO_WARNINGS)
    if (TSFILE_BUILD_SHARED)
        # Export all symbols of the tsfile shared library automatically so that
        # consumers do not need __declspec(dllexport) annotations.
        set(CMAKE_WINDOWS_EXPORT_ALL_SYMBOLS ON)
    endif ()
else ()
    set(CMAKE_CXX_FLAGS "$ENV{CXXFLAGS} -Wall")
endif ()

if (CMAKE_CXX_COMPILER_ID MATCHES "GNU")
    set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -Wunused -Wuninitialized -D__STDC_FORMAT_MACROS")
endif ()

message("cmake using: USE_CPP11=${USE_CPP11}")
# MSVC has no /std:c++11; CMake maps this to the closest supported standard
# (C++14 default on MSVC), which compiles the C++11 codebase fine.
set(TSFILE_CXX_STANDARD "11" CACHE STRING
        "C++ language standard used to build TsFile (11, 14, or 17)")
set_property(CACHE TSFILE_CXX_STANDARD PROPERTY STRINGS 11 14 17)
if (NOT TSFILE_CXX_STANDARD MATCHES "^(11|14|17)$")
    message(FATAL_ERROR
            "TSFILE_CXX_STANDARD must be one of 11, 14, or 17")
endif ()
set(CMAKE_CXX_STANDARD ${TSFILE_CXX_STANDARD})
set(CMAKE_CXX_STANDARD_REQUIRED OFF)
if (NOT MSVC)
    set(CMAKE_CXX_FLAGS
            "${CMAKE_CXX_FLAGS} -std=c++${TSFILE_CXX_STANDARD}")
endif ()

if (DEFINED ENV{CXX})
    set(CMAKE_CXX_COMPILER $ENV{CXX})
    message("cmake using: CXX=${CMAKE_CXX_COMPILER}")
endif ()

if (DEFINED ENV{CC})
    set(CMAKE_C_COMPILER $ENV{CC})
    message("cmake using: CC=${CMAKE_C_COMPILER}")
endif ()

message("cmake using: DEBUG_SE=${DEBUG_SE}")
if (${DEBUG_SE})
    add_definitions(-DDEBUG_SE=1)
    message("add_definitions -DDEBUG_SE=1")
endif ()

if (${COV_ENABLED})
    add_definitions(-DCOV_ENABLED=1)
    message("add_definitions -DCOV_ENABLED=1")
endif ()

option(ENABLE_MEM_STAT "Enable memory status" ON)

if (ENABLE_MEM_STAT)
    add_definitions(-DENABLE_MEM_STAT)
    message("add_definitions -DENABLE_MEM_STAT")
endif ()


# Sanitizer configuration. Declared before the build-type block because the
# Release flags below must know whether LTO may be used.
option(ENABLE_ASAN "Enable Address Sanitizer" OFF)
set(TSFILE_SANITIZER_CHECKS "address,undefined"
        CACHE STRING
        "Sanitizer checks passed to -fsanitize= when ENABLE_ASAN is ON (for example 'address' or 'address,undefined')")

if (NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE "Release" CACHE STRING "Choose the type of build." FORCE)
endif ()

# Build parallelism is set by the driver, not here: `cmake --build` honors only the
# CMAKE_BUILD_PARALLEL_LEVEL environment variable (never a cache variable of that
# name), so the Maven build passes --parallel and build.sh passes -j instead.

message("CMAKE BUILD TYPE " ${CMAKE_BUILD_TYPE})
# Tune Release builds for the build-host CPU (-march=native). OFF by default:
# native is non-portable (a binary built on a newer CPU can fault with an
# illegal instruction on an older one) and must not leak into CI artifacts or
# shipped wheels. On virtualized CI hosts native can even mis-detect the
# feature set (e.g. drop +crc), which breaks third_party/snappy's crc32 path.
# Turn ON only for local-only builds where the binary never leaves the machine.
option(TSFILE_ENABLE_NATIVE_ARCH
        "Tune Release builds for the build host CPU via -march=native (local-only, non-portable)"
        OFF)
# Keep optimization policy external by default (caller/toolchain/CMake defaults).
set(TSFILE_OPTIMIZATION_FLAGS ""
        CACHE STRING
        "Optional extra optimization flags for tsfile-cpp (e.g. -O3). Empty means inherit caller defaults.")
if (TSFILE_OPTIMIZATION_FLAGS)
    # Apply after CMake defaults for each config so explicit optimization can
    # override default -O flags in Release/RelWithDebInfo/Debug/MinSizeRel.
    set(CMAKE_CXX_FLAGS_DEBUG
            "${CMAKE_CXX_FLAGS_DEBUG} ${TSFILE_OPTIMIZATION_FLAGS}")
    set(CMAKE_CXX_FLAGS_RELEASE
            "${CMAKE_CXX_FLAGS_RELEASE} ${TSFILE_OPTIMIZATION_FLAGS}")
    set(CMAKE_CXX_FLAGS_RELWITHDEBINFO
            "${CMAKE_CXX_FLAGS_RELWITHDEBINFO} ${TSFILE_OPTIMIZATION_FLAGS}")
    set(CMAKE_CXX_FLAGS_MINSIZEREL
            "${CMAKE_CXX_FLAGS_MINSIZEREL} ${TSFILE_OPTIMIZATION_FLAGS}")
    message("cmake using: TSFILE_OPTIMIZATION_FLAGS=${TSFILE_OPTIMIZATION_FLAGS}")
else ()
    message("cmake using: TSFILE_OPTIMIZATION_FLAGS=<inherit>")
    # MSVC provides sensible per-configuration optimization flags by default; the
    # GCC-style flags below would be rejected by cl.exe, so skip them on MSVC.
    if (NOT MSVC)
        if (CMAKE_BUILD_TYPE STREQUAL "Debug")
            set(CMAKE_CXX_FLAGS_DEBUG "${CMAKE_CXX_FLAGS_DEBUG} -O0 -g")
        elseif (CMAKE_BUILD_TYPE STREQUAL "Release")
            # -flto + MinGW gcc + statically-linked antlr4_static produces
            # unresolved-reference errors at link time (LTO intermediate
            # objects can't see the .a's vtable thunks), so LTO is Linux/macOS
            # only. -march=native is portable poison for shipped/CI binaries
            # (see TSFILE_ENABLE_NATIVE_ARCH above): the default target for the
            # deployment platform is the portable baseline, and on macOS arm64
            # it still includes +crc so snappy's fast path stays available.
            if (ENABLE_ASAN)
                # LTO loses the stack frames sanitizer reports need, and its
                # additional optimization pipeline complicates symbolization.
                set(CMAKE_CXX_FLAGS_RELEASE "${CMAKE_CXX_FLAGS_RELEASE} -O3")
            elseif (MINGW OR WIN32)
                set(CMAKE_CXX_FLAGS_RELEASE "${CMAKE_CXX_FLAGS_RELEASE} -O3")
            elseif (TSFILE_ENABLE_NATIVE_ARCH)
                set(CMAKE_CXX_FLAGS_RELEASE "${CMAKE_CXX_FLAGS_RELEASE} -O3 -march=native -flto")
            else ()
                set(CMAKE_CXX_FLAGS_RELEASE "${CMAKE_CXX_FLAGS_RELEASE} -O3 -flto")
            endif ()
        elseif (CMAKE_BUILD_TYPE STREQUAL "RelWithDebInfo")
            set(CMAKE_CXX_FLAGS_RELWITHDEBINFO "${CMAKE_CXX_FLAGS_RELWITHDEBINFO} -O2 -g")
        elseif (CMAKE_BUILD_TYPE STREQUAL "MinSizeRel")
            set(CMAKE_CXX_FLAGS_MINSIZEREL "${CMAKE_CXX_FLAGS_MINSIZEREL} -ffunction-sections -fdata-sections -Os")
            set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -Wl,--gc-sections")
        endif ()
    endif ()
endif ()
message("CMAKE DEBUG: CMAKE_CXX_FLAGS=${CMAKE_CXX_FLAGS}")

if (ENABLE_ASAN)
    message("Address Sanitizer is enabled: checks=${TSFILE_SANITIZER_CHECKS}")
    if (MSVC)
        # MSVC ships AddressSanitizer; it requires Visual Studio 2019 16.9 or
        # newer (MSVC_VERSION >= 1928). Only the address sanitizer is available
        # (there is no UndefinedBehaviorSanitizer for MSVC).
        if (MSVC_VERSION LESS 1928)
            message(FATAL_ERROR
                "ENABLE_ASAN requires MSVC 19.28+ (Visual Studio 2019 16.9); "
                "detected MSVC_VERSION=${MSVC_VERSION}.")
        endif ()
        # /fsanitize=address is incompatible with the /RTC* runtime checks that
        # CMake injects into Debug builds, and with incremental linking. Strip
        # /RTC* from the per-config flags and force non-incremental linking.
        #
        # ASan also needs debug info: /Zi (compile) + /DEBUG (link). Without it
        # MSVC emits warning C5072 ("ASAN enabled without debug information
        # emission"), which the bundled googletest build promotes to an error
        # via /WX in Release builds, and ASan reports lose symbol/line info.
        add_compile_options(/fsanitize=address /Zi)
        foreach (flagsVar
                 CMAKE_C_FLAGS_DEBUG CMAKE_CXX_FLAGS_DEBUG
                 CMAKE_C_FLAGS_RELWITHDEBINFO CMAKE_CXX_FLAGS_RELWITHDEBINFO)
            string(REGEX REPLACE "/RTC[1csu]+" "" ${flagsVar} "${${flagsVar}}")
        endforeach ()
        add_link_options(/INCREMENTAL:NO /DEBUG)
    elseif (NOT WIN32)
        # Every TsFile target (libtsfile, the tools, the test executable) is
        # compiled with instrumentation, and every binary that contains
        # instrumented code links the sanitizer runtime dynamically: a macOS
        # dylib cannot carry unresolved __asan_* symbols, and embedding a
        # private runtime in both libtsfile and the executable is unsupported.
        #
        # Compile flags set here do not survive the CMAKE_CXX_FLAGS reset before
        # add_subdirectory(third_party); they are stored in
        # TSFILE_SANITIZER_COMPILE_FLAGS and re-applied for the TsFile targets
        # once the bundled third-party code is configured (so that code stays
        # uninstrumented). Link flags set here persist.
        set(TSFILE_SANITIZER_COMPILE_FLAGS
                "-fsanitize=${TSFILE_SANITIZER_CHECKS} -fno-omit-frame-pointer -g")
        set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} ${TSFILE_SANITIZER_COMPILE_FLAGS}")
        set(CMAKE_SHARED_LINKER_FLAGS
                "${CMAKE_SHARED_LINKER_FLAGS} -fsanitize=${TSFILE_SANITIZER_CHECKS}")
        set(CMAKE_EXE_LINKER_FLAGS
                "${CMAKE_EXE_LINKER_FLAGS} -fsanitize=${TSFILE_SANITIZER_CHECKS}")
    else ()
        message(WARNING
            "ENABLE_ASAN on Windows is only supported with the MSVC toolchain; "
            "ignoring it for the current generator.")
    endif ()
else ()
    message("Address Sanitizer is disabled.")
endif ()

option(BUILD_TEST "Build tests" ON)
message("cmake using: BUILD_TEST=${BUILD_TEST}")
if (BUILD_TEST)
    add_definitions(-DENABLE_TEST)
endif ()

option(BUILD_TOOLS "Build the tsfile command-line tools" ON)
message("cmake using: BUILD_TOOLS=${BUILD_TOOLS}")

option(BUILD_BENCHMARK "Build the file-backend benchmarks" OFF)
message("cmake using: BUILD_BENCHMARK=${BUILD_BENCHMARK}")

option(ENABLE_ANTLR4 "Enable ANTLR4 runtime" ON)
message("cmake using: ENABLE_ANTLR4=${ENABLE_ANTLR4}")

if (ENABLE_ANTLR4)
    include(${CMAKE_CURRENT_SOURCE_DIR}/cmake/ANTLR4Dependency.cmake)
endif ()

option(ENABLE_SNAPPY "Enable Google Snappy compression" ON)
message("cmake using: ENABLE_SNAPPY=${ENABLE_SNAPPY}")

if (ENABLE_SNAPPY)
    add_definitions(-DENABLE_SNAPPY)
    include(${CMAKE_CURRENT_SOURCE_DIR}/cmake/SnappyDependency.cmake)
endif()

option(ENABLE_LZ4 "Enable LZ4 compression" ON)
message("cmake using: ENABLE_LZ4=${ENABLE_LZ4}")

if (ENABLE_LZ4)
    add_definitions(-DENABLE_LZ4)
    include(${CMAKE_CURRENT_SOURCE_DIR}/cmake/LZ4Dependency.cmake)
endif()

option(ENABLE_LZOKAY "Enable LZOKAY compression" ON)
message("cmake using: ENABLE_LZOKAY=${ENABLE_LZOKAY}")

if (ENABLE_LZOKAY)
    add_definitions(-DENABLE_LZOKAY)
    include(${CMAKE_CURRENT_SOURCE_DIR}/cmake/LZOKAYDependency.cmake)
endif()

option(ENABLE_ZLIB "Enable Zlib compression" ON)
message("cmake using: ENABLE_ZLIB=${ENABLE_ZLIB}")

if (ENABLE_ZLIB)
    add_definitions(-DENABLE_ZLIB)
    add_definitions(-DENABLE_GZIP)
    include(${CMAKE_CURRENT_SOURCE_DIR}/cmake/ZLIBDependency.cmake)
endif()

option(ENABLE_ZSTD "Enable Zstandard compression" ON)
message("cmake using: ENABLE_ZSTD=${ENABLE_ZSTD}")

if (ENABLE_ZSTD)
    add_definitions(-DENABLE_ZSTD)
    include(${CMAKE_CURRENT_SOURCE_DIR}/cmake/ZSTDDependency.cmake)
endif ()

# LZMA2 is opt-in so this optional codec does not raise the CMake 3.11 baseline
# used by long-lived industrial and legacy toolchains. The verified bundled XZ
# Utils 5.8.3 build requires CMake 3.20 or newer; older CMake versions may still
# enable LZMA2 when a compatible system liblzma package is available.
option(ENABLE_LZMA2
        "Enable LZMA2 compression (bundled liblzma requires CMake 3.20+)"
        OFF)
message("cmake using: ENABLE_LZMA2=${ENABLE_LZMA2}")

if (ENABLE_LZMA2)
    add_definitions(-DENABLE_LZMA2)
    include(${CMAKE_CURRENT_SOURCE_DIR}/cmake/LibLZMADependency.cmake)
else ()
    message(STATUS
            "LZMA2 is disabled. It defaults to OFF so this optional codec "
            "does not raise the build-system floor for legacy toolchains; "
            "enable it explicitly with a compatible system liblzma or "
            "with bundled XZ Utils on CMake 3.20+.")
endif ()

option(ENABLE_THREADS "Enable multi-threaded read/write (requires pthreads)" ON)
message("cmake using: ENABLE_THREADS=${ENABLE_THREADS}")

if (ENABLE_THREADS)
    add_definitions(-DENABLE_THREADS)
    find_package(Threads REQUIRED)
    link_libraries(Threads::Threads)
endif()

option(ENABLE_SIMD "Enable SIMD acceleration" ON)
message("cmake using: ENABLE_SIMD=${ENABLE_SIMD}")

if (ENABLE_SIMD)
    add_definitions(-DENABLE_SIMD)
    include(${CMAKE_CURRENT_SOURCE_DIR}/cmake/SIMDeDependency.cmake)
endif()

# Native S3/OSS object-storage reads need an HTTP client with TLS. libcurl is
# optional: when it is missing the Python and C++ APIs still exist but report
# that native object-storage support was not built. find_package(CURL) only
# defines the CURL::libcurl target on CMake 3.12 and newer, so the CMake 3.11
# baseline keeps the feature disabled rather than relying on a target that the
# link step cannot resolve.
option(ENABLE_S3 "Enable native S3/OSS reads when libcurl is available" ON)
message("cmake using: ENABLE_S3=${ENABLE_S3}")
set(TSFILE_S3_ENABLED OFF)
if (ENABLE_S3)
    find_package(CURL 7.42 QUIET)
    if (CURL_FOUND AND TARGET CURL::libcurl)
        message(STATUS "native S3/OSS reads: enabled (libcurl ${CURL_VERSION_STRING})")
        add_definitions(-DTSFILE_ENABLE_S3)
        set(TSFILE_S3_ENABLED ON)
    elseif (CURL_FOUND)
        message(STATUS "native S3/OSS reads: disabled (CMake does not define CURL::libcurl)")
    else ()
        message(STATUS "native S3/OSS reads: disabled (libcurl not found)")
    endif ()
else ()
    message(STATUS "native S3/OSS reads: disabled by ENABLE_S3=OFF")
endif ()

# All libs will be stored here, including libtsfile, compress-encoding lib.
set(LIBRARY_OUTPUT_PATH ${PROJECT_BINARY_DIR}/lib)

# TsFile code will be stored here.
set(PROJECT_SRC_DIR ${PROJECT_SOURCE_DIR}/src)

# All include files will be installed here.
# Use global var so that tests may also use this
set(LIBRARY_INCLUDE_DIR ${PROJECT_BINARY_DIR}/include CACHE STRING "TsFile includes")
set(THIRD_PARTY_INCLUDE ${PROJECT_BINARY_DIR}/third_party)

set(SAVED_CXX_FLAGS "${CMAKE_CXX_FLAGS}")
if (MSVC)
    # MSVC does not provide a /std:c++11 flag; C++11 is its implicit baseline.
    # The lowest explicitly settable standard is /std:c++14. Without this flag,
    # the default varies by VS version (VS2017+ defaults to C++14 mode with some
    # C++17 extensions), so we pin it explicitly for reproducibility.
    set(CMAKE_CXX_FLAGS "$ENV{CXXFLAGS} /W3 /utf-8 /EHsc /bigobj /Zc:__cplusplus /std:c++14")
else ()
    set(CMAKE_CXX_FLAGS
            "$ENV{CXXFLAGS} -Wall -std=c++${TSFILE_CXX_STANDARD}")
endif ()
add_subdirectory(third_party)

# third_party intentionally rebuilds with a minimal CMAKE_CXX_FLAGS so bundled
# projects do not inherit TsFile's warning flags. Re-apply the sanitizer
# instrumentation for the TsFile targets that follow; without it TsFile sources
# would link the sanitizer runtime but carry no compiler-inserted checks.
if (ENABLE_ASAN AND NOT MSVC AND NOT WIN32)
    set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} ${TSFILE_SANITIZER_COMPILE_FLAGS}")
endif ()

# Keep the shared column types independent of all optional file codecs.
add_subdirectory(tsfile-common EXCLUDE_FROM_ALL)
if (COV_ENABLED)
    target_compile_options(tsfile_common_objects PRIVATE -fprofile-arcs -ftest-coverage)
endif ()
# Stage their headers at the same paths used by the installed C/C++ SDK.
file(GLOB_RECURSE _common_headers RELATIVE "${CMAKE_CURRENT_SOURCE_DIR}/tsfile-common/include"
        "${CMAKE_CURRENT_SOURCE_DIR}/tsfile-common/include/*.h")
foreach(_header IN LISTS _common_headers)
    configure_file("tsfile-common/include/${_header}" "${LIBRARY_INCLUDE_DIR}/${_header}" COPYONLY)
endforeach()

# CMake 3.11 cannot call target_link_libraries() on object-library targets, but
# directory-level link_libraries() initializes both their usage requirements
# and the final library's link dependencies. Apply every enabled project
# dependency before creating the object libraries below. The test target links
# these dependencies explicitly, so temporarily restore the original directory
# property while configuring downloaded GoogleTest targets.
set(_TSFILE_PROJECT_DEPENDENCIES "")
if (ENABLE_ANTLR4)
    list(APPEND _TSFILE_PROJECT_DEPENDENCIES TsFile::ANTLR4)
endif ()
if (ENABLE_SNAPPY)
    list(APPEND _TSFILE_PROJECT_DEPENDENCIES TsFile::Snappy)
endif ()
if (ENABLE_LZ4)
    list(APPEND _TSFILE_PROJECT_DEPENDENCIES TsFile::LZ4)
endif ()
if (ENABLE_LZOKAY)
    list(APPEND _TSFILE_PROJECT_DEPENDENCIES TsFile::LZOKAY)
endif ()
if (ENABLE_ZLIB)
    list(APPEND _TSFILE_PROJECT_DEPENDENCIES TsFile::ZLIB)
endif ()
if (ENABLE_ZSTD)
    list(APPEND _TSFILE_PROJECT_DEPENDENCIES TsFile::ZSTD)
endif ()
if (ENABLE_LZMA2)
    list(APPEND _TSFILE_PROJECT_DEPENDENCIES TsFile::LibLZMA)
endif ()
if (ENABLE_SIMD)
    list(APPEND _TSFILE_PROJECT_DEPENDENCIES TsFile::SIMDe)
endif ()
if (TSFILE_S3_ENABLED)
    list(APPEND _TSFILE_PROJECT_DEPENDENCIES TsFile::CURL)
endif ()

if (NOT "${_TSFILE_PROJECT_DEPENDENCIES}" STREQUAL "")
    get_property(_TSFILE_BASE_LINK_LIBRARIES
            DIRECTORY PROPERTY LINK_LIBRARIES)
    link_libraries(${_TSFILE_PROJECT_DEPENDENCIES})
    get_property(_TSFILE_PROJECT_LINK_LIBRARIES
            DIRECTORY PROPERTY LINK_LIBRARIES)
endif ()

add_subdirectory(src)
if (BUILD_BENCHMARK)
    find_package(Threads REQUIRED)
    add_executable(read_backend_benchmark
            bench_mark/bench_mark_src/read_backend_benchmark.cc)
    target_include_directories(read_backend_benchmark PRIVATE
            ${PROJECT_SRC_DIR})
    target_link_libraries(read_backend_benchmark PRIVATE
            tsfile Threads::Threads)

    add_executable(write_backend_benchmark
            bench_mark/bench_mark_src/write_backend_benchmark.cc)
    target_include_directories(write_backend_benchmark PRIVATE
            ${PROJECT_SRC_DIR})
    target_link_libraries(write_backend_benchmark PRIVATE
            tsfile Threads::Threads)

    add_executable(alp_vs_gorilla_benchmark
            bench_mark/alp_vs_gorilla_benchmark.cc)
    target_include_directories(alp_vs_gorilla_benchmark PRIVATE
            ${PROJECT_SRC_DIR})
    target_link_libraries(alp_vs_gorilla_benchmark PRIVATE
            tsfile Threads::Threads)

    add_executable(gorilla_v1_batch_decode_benchmark
            bench_mark/gorilla_v1_batch_decode_benchmark.cc)
    target_include_directories(gorilla_v1_batch_decode_benchmark PRIVATE
            ${PROJECT_SRC_DIR})
    target_link_libraries(gorilla_v1_batch_decode_benchmark PRIVATE
            tsfile Threads::Threads)

    add_executable(sprintz_batch_decode_benchmark
            bench_mark/sprintz_batch_decode_benchmark.cc)
    target_include_directories(sprintz_batch_decode_benchmark PRIVATE
            ${PROJECT_SRC_DIR})
    target_link_libraries(sprintz_batch_decode_benchmark PRIVATE
            tsfile Threads::Threads)

    if (ENABLE_SIMD)
        add_executable(alp_avx2_benchmark
                bench_mark/alp_avx2_benchmark.cc)
        target_include_directories(alp_avx2_benchmark PRIVATE
                ${PROJECT_SRC_DIR})
        target_link_libraries(alp_avx2_benchmark PRIVATE
                tsfile Threads::Threads)
    endif ()
endif ()
if (BUILD_TOOLS)
    add_subdirectory(tools)
endif ()
if (BUILD_TEST)
    # The test target links project dependencies explicitly. Do not make
    # downloaded GoogleTest targets inherit them, because their upstream
    # install export cannot export TsFile-owned targets.
    if (NOT "${_TSFILE_PROJECT_DEPENDENCIES}" STREQUAL "")
        set_property(DIRECTORY PROPERTY LINK_LIBRARIES
                "${_TSFILE_BASE_LINK_LIBRARIES}")
    endif ()
    add_subdirectory(test)
    if (TESTS_ENABLED)
        add_dependencies(TsFile_Test tsfile)
    endif ()
else()
    message("BUILD_TEST is OFF, skipping test directory")
endif ()

if (NOT "${_TSFILE_PROJECT_DEPENDENCIES}" STREQUAL "")
    set_property(DIRECTORY PROPERTY LINK_LIBRARIES
            "${_TSFILE_PROJECT_LINK_LIBRARIES}")
    unset(_TSFILE_BASE_LINK_LIBRARIES)
    unset(_TSFILE_PROJECT_LINK_LIBRARIES)
endif ()
unset(_TSFILE_PROJECT_DEPENDENCIES)

add_subdirectory(examples)

include(${CMAKE_CURRENT_SOURCE_DIR}/cmake/TsFileBuildConfig.cmake)

# Install the compatibility header closure from the generated staging tree. The
# staging tree is populated by the existing copy_* targets and contains only
# headers selected by the reviewed closure manifest. The closure is retained
# for source compatibility; it is not the final public API boundary.
foreach (header_dir IN LISTS TSFILE_PUBLIC_HEADER_CLOSURE)
    install(DIRECTORY "${LIBRARY_INCLUDE_DIR}/${header_dir}/"
            DESTINATION "${CMAKE_INSTALL_INCLUDEDIR}/tsfile/${header_dir}"
            COMPONENT development
            FILES_MATCHING PATTERN "*.h")
endforeach()
if (ENABLE_SIMD AND TSFILE_SIMDE_INCLUDE_ROOT)
    install(DIRECTORY "${TSFILE_SIMDE_INCLUDE_ROOT}/simde/"
            DESTINATION "${CMAKE_INSTALL_INCLUDEDIR}/simde"
            COMPONENT development
            FILES_MATCHING PATTERN "*.h")
endif ()
if (ENABLE_ANTLR4 AND TSFILE_ANTLR4_INCLUDE_ROOT)
    install(DIRECTORY "${TSFILE_ANTLR4_INCLUDE_ROOT}/"
            DESTINATION "${CMAKE_INSTALL_INCLUDEDIR}"
            COMPONENT development
            FILES_MATCHING PATTERN "*.h")
endif ()
if (ENABLE_ANTLR4 AND TSFILE_UTF8CPP_INCLUDE_ROOT)
    install(DIRECTORY "${TSFILE_UTF8CPP_INCLUDE_ROOT}/"
            DESTINATION "${CMAKE_INSTALL_INCLUDEDIR}"
            COMPONENT development
            FILES_MATCHING PATTERN "*.h")
endif ()

set(TSFILE_LICENSE_FILE "${CMAKE_CURRENT_SOURCE_DIR}/../LICENSE")
set(TSFILE_NOTICE_FILE "${CMAKE_CURRENT_SOURCE_DIR}/../NOTICE")
if (EXISTS "${TSFILE_LICENSE_FILE}")
    install(FILES "${TSFILE_LICENSE_FILE}"
            DESTINATION "${CMAKE_INSTALL_DATADIR}/doc/tsfile"
            COMPONENT runtime)
endif()
if (EXISTS "${TSFILE_NOTICE_FILE}")
    install(FILES "${TSFILE_NOTICE_FILE}"
            DESTINATION "${CMAKE_INSTALL_DATADIR}/doc/tsfile"
            COMPONENT runtime)
endif()

include(CMakePackageConfigHelpers)
set(TSFILE_CMAKE_INSTALL_DIR "${CMAKE_INSTALL_LIBDIR}/cmake/TsFile")
configure_package_config_file(
        "${CMAKE_CURRENT_SOURCE_DIR}/cmake/TsFileConfig.cmake.in"
        "${CMAKE_CURRENT_BINARY_DIR}/TsFileConfig.cmake"
        INSTALL_DESTINATION "${TSFILE_CMAKE_INSTALL_DIR}")
write_basic_package_version_file(
        "${CMAKE_CURRENT_BINARY_DIR}/TsFileConfigVersion.cmake"
        VERSION "${TSFILE_PACKAGE_VERSION}"
        COMPATIBILITY SameMajorVersion)
install(FILES
        "${CMAKE_CURRENT_BINARY_DIR}/TsFileConfig.cmake"
        "${CMAKE_CURRENT_BINARY_DIR}/TsFileConfigVersion.cmake"
        DESTINATION "${TSFILE_CMAKE_INSTALL_DIR}"
        COMPONENT development)

set(TSFILE_PKGCONFIG_CFLAGS "")
if (NOT TSFILE_BUILD_SHARED)
    string(APPEND TSFILE_PKGCONFIG_CFLAGS " -DTSFILE_STATIC")
    if (ENABLE_ANTLR4 AND (TSFILE_ANTLR4_SOURCE STREQUAL "BUNDLED" OR
            TSFILE_ANTLR4_SYSTEM_STATIC))
        string(APPEND TSFILE_PKGCONFIG_CFLAGS " -DANTLR4CPP_STATIC")
    endif ()
endif ()
foreach (_TSFILE_PUBLIC_FEATURE
        ENABLE_MEM_STAT
        ENABLE_SNAPPY
        ENABLE_LZ4
        ENABLE_LZOKAY
        ENABLE_ZLIB
        ENABLE_GZIP
        ENABLE_ZSTD
        ENABLE_LZMA2
        ENABLE_THREADS
        ENABLE_SIMD)
    if (${_TSFILE_PUBLIC_FEATURE})
        string(APPEND TSFILE_PKGCONFIG_CFLAGS
                " -D${_TSFILE_PUBLIC_FEATURE}")
    endif ()
endforeach ()
file(RELATIVE_PATH TSFILE_PKGCONFIG_PREFIX_RELATIVE
        "${CMAKE_INSTALL_FULL_LIBDIR}/pkgconfig" "${CMAKE_INSTALL_PREFIX}")
configure_file(
        "${CMAKE_CURRENT_SOURCE_DIR}/cmake/libtsfile.pc.in"
        "${CMAKE_CURRENT_BINARY_DIR}/libtsfile.pc.in"
        @ONLY)
file(GENERATE OUTPUT "${CMAKE_CURRENT_BINARY_DIR}/libtsfile-$<CONFIG>.pc"
        INPUT "${CMAKE_CURRENT_BINARY_DIR}/libtsfile.pc.in")
install(FILES "${CMAKE_CURRENT_BINARY_DIR}/libtsfile-$<CONFIG>.pc"
        DESTINATION "${CMAKE_INSTALL_LIBDIR}/pkgconfig"
        RENAME libtsfile.pc
        COMPONENT development)
unset(_TSFILE_PUBLIC_FEATURE)

# CPack is an opt-in local/package-builder integration. Native release jobs
# use BUNDLED dependencies so packages do not depend on third-party shared
# libraries installed on the build host.
option(TSFILE_ENABLE_CPACK
        "Enable CPack native package metadata generation" OFF)
if (TSFILE_ENABLE_CPACK)
    set(CPACK_PACKAGE_NAME "tsfile")
    set(CPACK_PACKAGE_VENDOR "Apache Software Foundation")
    set(CPACK_PACKAGE_DESCRIPTION_SUMMARY "Apache TsFile C++ library")
    set(CPACK_PACKAGE_DESCRIPTION
            "Columnar storage library and command-line tools for time series data")
    set(CPACK_PACKAGE_HOMEPAGE_URL "https://tsfile.apache.org/")
    set(CPACK_PACKAGE_CONTACT "dev@tsfile.apache.org")
    set(CPACK_RESOURCE_FILE_LICENSE "${TSFILE_LICENSE_FILE}")
    set(CPACK_PACKAGE_VERSION "${TSFILE_ARCHIVE_VERSION}")
    string(REPLACE "." ";" _TSFILE_PACKAGE_VERSION_PARTS
            "${TSFILE_PACKAGE_VERSION}")
    list(GET _TSFILE_PACKAGE_VERSION_PARTS 0 CPACK_PACKAGE_VERSION_MAJOR)
    list(GET _TSFILE_PACKAGE_VERSION_PARTS 1 CPACK_PACKAGE_VERSION_MINOR)
    list(GET _TSFILE_PACKAGE_VERSION_PARTS 2 CPACK_PACKAGE_VERSION_PATCH)

    set(CPACK_COMPONENTS_ALL runtime development tools)
    set(CPACK_COMPONENT_DEVELOPMENT_DEPENDS runtime)
    set(CPACK_COMPONENT_TOOLS_DEPENDS runtime)
    # Portable archives contain the complete runtime, SDK, and tools install
    # tree in one file. Native DEB and RPM generators remain componentized.
    set(CPACK_ARCHIVE_COMPONENT_INSTALL OFF)
    if (WIN32)
        set(CPACK_PACKAGE_FILE_NAME
                "tsfile-${TSFILE_ARCHIVE_VERSION}-windows-x86_64")
    endif ()
    set(CPACK_DEB_COMPONENT_INSTALL ON)
    set(CPACK_DEBIAN_FILE_NAME DEB-DEFAULT)
    set(CPACK_DEBIAN_PACKAGE_SHLIBDEPS ON)
    set(CPACK_DEBIAN_PACKAGE_VERSION "${TSFILE_DEBIAN_PACKAGE_VERSION}")
    set(CPACK_DEBIAN_RUNTIME_PACKAGE_NAME "tsfile")
    set(CPACK_DEBIAN_DEVELOPMENT_PACKAGE_NAME "tsfile-dev")
    set(CPACK_DEBIAN_TOOLS_PACKAGE_NAME "tsfile-tools")
    set(CPACK_DEBIAN_DEVELOPMENT_PACKAGE_DEPENDS
            "tsfile (= ${TSFILE_DEBIAN_PACKAGE_VERSION})")
    set(CPACK_DEBIAN_TOOLS_PACKAGE_DEPENDS
            "tsfile (= ${TSFILE_DEBIAN_PACKAGE_VERSION})")

    set(CPACK_RPM_COMPONENT_INSTALL ON)
    set(CPACK_RPM_FILE_NAME RPM-DEFAULT)
    set(CPACK_RPM_PACKAGE_LICENSE "Apache-2.0")
    set(CPACK_RPM_PACKAGE_VERSION "${TSFILE_RPM_PACKAGE_VERSION}")
    set(CPACK_RPM_PACKAGE_RELEASE "${TSFILE_RPM_PACKAGE_RELEASE}")
    set(CPACK_RPM_PACKAGE_AUTOREQPROV ON)
    set(CPACK_RPM_RUNTIME_PACKAGE_NAME "tsfile")
    set(CPACK_RPM_DEVELOPMENT_PACKAGE_NAME "tsfile-devel")
    set(CPACK_RPM_TOOLS_PACKAGE_NAME "tsfile-tools")
    set(CPACK_RPM_DEVELOPMENT_PACKAGE_REQUIRES
            "tsfile = ${TSFILE_RPM_PACKAGE_VERSION}-${TSFILE_RPM_PACKAGE_RELEASE}")
    set(CPACK_RPM_TOOLS_PACKAGE_REQUIRES
            "tsfile = ${TSFILE_RPM_PACKAGE_VERSION}-${TSFILE_RPM_PACKAGE_RELEASE}")

    include(CPack)
    unset(_TSFILE_PACKAGE_VERSION_PARTS)
endif ()
