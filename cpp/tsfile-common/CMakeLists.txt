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
if(CMAKE_CURRENT_SOURCE_DIR STREQUAL CMAKE_SOURCE_DIR)
    project(TsFileCommon LANGUAGES CXX)
endif()

# TsFile embeds the objects in its shared or static SDK. Other consumers
# link the archive with their own compiler, ABI and runtime settings.
add_library(tsfile_common_objects OBJECT src/variant_array.cc)
target_include_directories(tsfile_common_objects PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/include")
target_compile_features(tsfile_common_objects PRIVATE cxx_std_11)
set_target_properties(tsfile_common_objects PROPERTIES POSITION_INDEPENDENT_CODE ON)

add_library(tsfile_common STATIC $<TARGET_OBJECTS:tsfile_common_objects>)
add_library(TsFile::common ALIAS tsfile_common)
target_include_directories(tsfile_common INTERFACE "${CMAKE_CURRENT_SOURCE_DIR}/include")
target_compile_features(tsfile_common INTERFACE cxx_std_11)
