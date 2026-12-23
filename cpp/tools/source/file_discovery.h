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

#ifndef TSFILE_CLI_FILE_DISCOVERY_H
#define TSFILE_CLI_FILE_DISCOVERY_H

#include <cstdint>
#include <ostream>
#include <string>
#include <vector>

#include "cli/cli_args.h"
#include "source/uri_source.h"

namespace tsfile_cli {

struct FileQuickMeta {
    std::string path;
    int64_t file_size_bytes = 0;
    unsigned char format_version = 0;
    std::string model;
    std::vector<std::string> tables;
    std::vector<std::string> devices;
    int64_t min_time = 0;
    int64_t max_time = 0;
    bool has_time_range = false;
    bool open_ok = false;
    std::string error;
};

bool is_glob_pattern(const std::string& path);
bool is_local_directory(const std::string& path);
bool wildcard_match_path(const std::string& pattern, const std::string& path);

// Resolve a single path, local directory (recursive *.tsfile), local glob
// pattern (supporting *, ?, **), or remote URI into an ordered list of sources.
// Sets is_multi_source = true when input is a directory or glob pattern.
int discover_tsfiles(const std::string& input_spec,
                     std::vector<std::string>& files, bool& is_multi_source,
                     std::ostream& err);

// Inspect footer/metadata only (no chunk data reads) for file-level pruning
// and discovery reporting.
bool inspect_file_quick_meta(const std::string& path_or_uri,
                             const SourceOptions& opts, FileQuickMeta& meta);

// Prune discovered files against args (--start/--end, -t/--table, -d/--device)
// and sort kept files chronologically by min_time (then path).
int prune_files_for_query(const std::vector<std::string>& files,
                          const ParsedArgs& args, const SourceOptions& opts,
                          std::vector<FileQuickMeta>& kept,
                          size_t& pruned_count, std::ostream& err);

}  // namespace tsfile_cli

#endif  // TSFILE_CLI_FILE_DISCOVERY_H
