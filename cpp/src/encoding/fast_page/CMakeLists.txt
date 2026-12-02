# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

cmake_minimum_required(VERSION 3.18)
project(fast_page_predict LANGUAGES CXX)
if(TARGET TsFile::ZSTD)
  set(fast_page_zstd TsFile::ZSTD)
else()
  find_path(ZSTD_INCLUDE_DIR zstd.h REQUIRED)
  find_library(ZSTD_LIBRARY NAMES zstd REQUIRED)
  add_library(fast_page_zstd_dependency UNKNOWN IMPORTED)
  set_target_properties(fast_page_zstd_dependency PROPERTIES
    IMPORTED_LOCATION "${ZSTD_LIBRARY}"
    INTERFACE_INCLUDE_DIRECTORIES "${ZSTD_INCLUDE_DIR}")
  set(fast_page_zstd fast_page_zstd_dependency)
endif()
add_executable(fast-page ../../../tools/fast_page.cpp)
target_compile_features(fast-page PRIVATE cxx_std_20)
target_include_directories(fast-page PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(fast-page PRIVATE ${fast_page_zstd})
option(FAST_PAGE_AVX2 "Build for an x86 processor with AVX2" OFF)
if(FAST_PAGE_AVX2)
  if(MSVC)
    target_compile_options(fast-page PRIVATE /arch:AVX2)
  else()
    target_compile_options(fast-page PRIVATE -mavx2)
  endif()
endif()

if(UNIX)
  add_library(fast-page-ranges SHARED page_ranges.cpp)
  target_compile_features(fast-page-ranges PRIVATE cxx_std_20)
  target_link_libraries(fast-page-ranges PRIVATE ${fast_page_zstd})
  if(FAST_PAGE_AVX2)
    target_compile_options(fast-page-ranges PRIVATE -mavx2)
  endif()
endif()

include(CTest)
if(BUILD_TESTING)
  find_package(Python3 COMPONENTS Interpreter REQUIRED)
  add_test(NAME fast_page_window
    COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/../../../test/encoding/fast_page_window_test.py $<TARGET_FILE:fast-page>)
endif()
