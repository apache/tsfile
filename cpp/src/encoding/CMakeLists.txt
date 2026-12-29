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

message("Running in src/encoding directory")
set(CMAKE_POSITION_INDEPENDENT_CODE ON)
add_library(encoding_obj OBJECT
        numeric/numeric_codec.cc
        numeric/integer.cc
        numeric/floating.cc
        numeric/corad.cc
        numeric/prediction.cc
        numeric/fpzip.cc
        numeric/fpcompress.cc
        numeric/adaptive.cc
        numeric/bos.cc
        numeric/rans.cc)
file(GLOB_RECURSE HEADERS "${CMAKE_CURRENT_SOURCE_DIR}/*.h")
copy_to_dir(${HEADERS} "encoding_obj")
