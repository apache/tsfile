/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

#ifndef TSFILE_CLI_URI_SOURCE_H
#define TSFILE_CLI_URI_SOURCE_H

#include <cstdint>
#include <memory>
#include <ostream>
#include <string>

#include "file/random_access_read_file.h"
#include "file/s3_random_access_read_file.h"

namespace storage {
class TsFileReader;
}  // namespace storage

namespace tsfile_cli {

struct SourceOptions {
    std::string s3_endpoint;
    std::string s3_region;
    // -1 = auto (true for s3://, false for oss://), 0 = virtual-hosted,
    // 1 = path-style.
    int s3_path_style = -1;
    int32_t cache_block_size = 256 * 1024;
    int64_t cache_capacity_bytes = 64LL * 1024 * 1024;
    int32_t cache_max_readahead_blocks = 4;
    int32_t cache_prefetch_threads = 4;
};

bool is_s3_uri(const std::string& path);
bool is_http_uri(const std::string& path);
bool is_remote_uri(const std::string& path);

bool parse_s3_uri(const std::string& uri, std::string& scheme,
                  std::string& bucket, std::string& key,
                  std::string* error_message);

bool resolve_s3_options(const std::string& uri, const SourceOptions& opts,
                        storage::S3Options& out_options,
                        std::string* error_message);

// Open a local file or remote s3:// / oss:// / http(s):// URI as a
// RandomAccessReadFile. Remote sources are wrapped in a block cache.
int open_read_file(const std::string& path_or_uri, const SourceOptions& opts,
                   std::unique_ptr<storage::RandomAccessReadFile>& out_file,
                   int64_t* out_file_size, std::ostream& err);

// Open a TsFileReader backed by either a local file or a remote URI.
// When out_file_size is non-null it receives the byte length of the source.
int open_tsfile_reader(const std::string& path_or_uri,
                       const SourceOptions& opts, storage::TsFileReader& reader,
                       int64_t* out_file_size, std::ostream& err);

}  // namespace tsfile_cli

#endif  // TSFILE_CLI_URI_SOURCE_H
