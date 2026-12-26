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

#include "source/file_discovery.h"

#include <sys/stat.h>

#include <algorithm>
#include <limits>
#include <sstream>

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
// Windows defines IN/OUT as SAL parameter annotations, which conflicts with
// MetadataQuerier::LocateStatus::IN in TsFile reader headers.
#ifdef IN
#undef IN
#endif
#ifdef OUT
#undef OUT
#endif
#else
#include <dirent.h>
#endif

#include "cli/exit_codes.h"
#include "common/schema.h"
#include "common/statistic.h"
#include "reader/tsfile_reader.h"
#include "utils/storage_utils.h"

namespace tsfile_cli {
namespace {

std::string normalize_slashes(const std::string& path) {
    std::string out = path;
    for (size_t i = 0; i < out.size(); ++i) {
        if (out[i] == '\\') {
            out[i] = '/';
        }
    }
    while (out.size() > 1 && out.back() == '/') {
        out.pop_back();
    }
    return out;
}

bool ends_with(const std::string& s, const std::string& suffix) {
    return s.size() >= suffix.size() &&
           s.compare(s.size() - suffix.size(), suffix.size(), suffix) == 0;
}

bool match_segment(const char* pat, const char* str) {
    while (*pat != '\0') {
        if (*pat == '*') {
            while (*pat == '*') {
                ++pat;
            }
            if (*pat == '\0') {
                return true;
            }
            while (*str != '\0') {
                if (match_segment(pat, str)) {
                    return true;
                }
                ++str;
            }
            return false;
        }
        if (*str == '\0') {
            return false;
        }
        if (*pat == '?' || *pat == *str) {
            ++pat;
            ++str;
        } else {
            return false;
        }
    }
    return *str == '\0';
}

std::vector<std::string> split_segments(const std::string& s) {
    std::vector<std::string> out;
    size_t start = 0;
    while (start <= s.size()) {
        const size_t slash = s.find('/', start);
        if (slash == std::string::npos) {
            if (start < s.size()) {
                out.push_back(s.substr(start));
            }
            break;
        }
        if (slash > start) {
            out.push_back(s.substr(start, slash - start));
        }
        start = slash + 1;
    }
    return out;
}

bool match_segments(const std::vector<std::string>& pat, size_t pi,
                    const std::vector<std::string>& str, size_t si) {
    while (pi < pat.size()) {
        if (pat[pi] == "**") {
            while (pi < pat.size() && pat[pi] == "**") {
                ++pi;
            }
            if (pi == pat.size()) {
                return true;
            }
            for (size_t k = si; k <= str.size(); ++k) {
                if (match_segments(pat, pi, str, k)) {
                    return true;
                }
            }
            return false;
        }
        if (si >= str.size()) {
            return false;
        }
        if (!match_segment(pat[pi].c_str(), str[si].c_str())) {
            return false;
        }
        ++pi;
        ++si;
    }
    return si == str.size();
}

void walk_directory_recursive(const std::string& dir,
                              std::vector<std::string>& out_files) {
#ifdef _WIN32
    WIN32_FIND_DATAA data;
    std::string search = dir + "\\*";
    HANDLE h = FindFirstFileA(search.c_str(), &data);
    if (h == INVALID_HANDLE_VALUE) {
        return;
    }
    do {
        const std::string name = data.cFileName;
        if (name == "." || name == "..") continue;
        const std::string full = dir + "/" + name;
        if ((data.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY) != 0) {
            walk_directory_recursive(full, out_files);
        } else {
            out_files.push_back(full);
        }
    } while (FindNextFileA(h, &data));
    FindClose(h);
#else
    DIR* dp = opendir(dir.c_str());
    if (dp == nullptr) {
        return;
    }
    struct dirent* entry = nullptr;
    while ((entry = readdir(dp)) != nullptr) {
        const std::string name = entry->d_name;
        if (name == "." || name == "..") {
            continue;
        }
        const std::string full =
            (dir == "/") ? ("/" + name) : (dir + "/" + name);
        struct stat st;
        if (stat(full.c_str(), &st) != 0) {
            continue;
        }
        if (S_ISDIR(st.st_mode)) {
            walk_directory_recursive(full, out_files);
        } else if (S_ISREG(st.st_mode)) {
            out_files.push_back(full);
        }
    }
    closedir(dp);
#endif
}

std::string glob_base_dir(const std::string& norm_pattern) {
    const size_t first_wild = norm_pattern.find_first_of("*?");
    if (first_wild == std::string::npos) {
        return norm_pattern;
    }
    const size_t slash = norm_pattern.rfind('/', first_wild);
    if (slash == std::string::npos) {
        return ".";
    }
    if (slash == 0) {
        return "/";
    }
    return norm_pattern.substr(0, slash);
}

void update_time_bounds_from_index(storage::ITimeseriesIndex* idx,
                                   FileQuickMeta& meta) {
    if (idx == nullptr) return;
    auto accumulate = [&](storage::Statistic* st) {
        if (st == nullptr || st->get_count() <= 0) return;
        if (!meta.has_time_range) {
            meta.min_time = st->start_time_;
            meta.max_time = st->end_time_;
            meta.has_time_range = true;
        } else {
            meta.min_time = std::min(meta.min_time, st->start_time_);
            meta.max_time = std::max(meta.max_time, st->end_time_);
        }
    };
    if (auto* aligned = dynamic_cast<storage::AlignedTimeseriesIndex*>(idx)) {
        if (aligned->time_ts_idx_ != nullptr) {
            accumulate(aligned->time_ts_idx_->get_statistic());
        }
        if (aligned->value_ts_idx_ != nullptr) {
            accumulate(aligned->value_ts_idx_->get_statistic());
        }
    } else if (auto* multi =
                   dynamic_cast<storage::MultiAlignedTimeseriesIndex*>(idx)) {
        if (multi->time_ts_idx_ != nullptr) {
            accumulate(multi->time_ts_idx_->get_statistic());
        }
    } else {
        accumulate(idx->get_statistic());
    }
}

}  // namespace

bool is_glob_pattern(const std::string& path) {
    if (is_remote_uri(path)) {
        return false;
    }
    return path.find('*') != std::string::npos ||
           path.find('?') != std::string::npos;
}

bool is_local_directory(const std::string& path) {
    if (path.empty() || is_remote_uri(path)) {
        return false;
    }
    struct stat st;
    if (stat(path.c_str(), &st) != 0) {
        return false;
    }
#ifdef _WIN32
    return (st.st_mode & S_IFDIR) != 0;
#else
    return S_ISDIR(st.st_mode);
#endif
}

bool wildcard_match_path(const std::string& pattern, const std::string& path) {
    std::string norm_pat = normalize_slashes(pattern);
    std::string norm_path = normalize_slashes(path);
    if (norm_pat.size() >= 2 && norm_pat.compare(0, 2, "./") == 0) {
        norm_pat = norm_pat.substr(2);
    }
    if (norm_path.size() >= 2 && norm_path.compare(0, 2, "./") == 0) {
        norm_path = norm_path.substr(2);
    }
    const bool pat_abs = !norm_pat.empty() && norm_pat[0] == '/';
    const bool path_abs = !norm_path.empty() && norm_path[0] == '/';
    if (pat_abs != path_abs) {
        return false;
    }
    const std::vector<std::string> pat_segs = split_segments(norm_pat);
    const std::vector<std::string> path_segs = split_segments(norm_path);
    return match_segments(pat_segs, 0, path_segs, 0);
}

int discover_tsfiles(const std::string& input_spec,
                     std::vector<std::string>& files, bool& is_multi_source,
                     std::ostream& err) {
    files.clear();
    is_multi_source = false;
    if (input_spec.empty()) {
        err << "Error: missing input path or URI\n";
        return kExitUsage;
    }
    if (is_remote_uri(input_spec)) {
        files.push_back(input_spec);
        return kExitOk;
    }
    if (is_local_directory(input_spec)) {
        is_multi_source = true;
        std::vector<std::string> all_files;
        walk_directory_recursive(normalize_slashes(input_spec), all_files);
        for (size_t i = 0; i < all_files.size(); ++i) {
            if (ends_with(all_files[i], ".tsfile")) {
                files.push_back(all_files[i]);
            }
        }
        std::sort(files.begin(), files.end());
        if (files.empty()) {
            err << "Error: no .tsfile files found under directory '"
                << input_spec << "'\n";
            return kExitFile;
        }
        return kExitOk;
    }
    if (is_glob_pattern(input_spec)) {
        is_multi_source = true;
        const std::string norm_pat = normalize_slashes(input_spec);
        const std::string base = glob_base_dir(norm_pat);
        if (!is_local_directory(base)) {
            err << "Error: glob base directory does not exist: '" << base
                << "'\n";
            return kExitFile;
        }
        std::vector<std::string> all_files;
        walk_directory_recursive(base, all_files);
        for (size_t i = 0; i < all_files.size(); ++i) {
            if (wildcard_match_path(norm_pat, all_files[i])) {
                files.push_back(all_files[i]);
            }
        }
        std::sort(files.begin(), files.end());
        if (files.empty()) {
            err << "Error: no files matched pattern '" << input_spec << "'\n";
            return kExitFile;
        }
        return kExitOk;
    }
    files.push_back(input_spec);
    return kExitOk;
}

bool inspect_file_quick_meta(const std::string& path_or_uri,
                             const SourceOptions& opts, FileQuickMeta& meta) {
    meta = FileQuickMeta();
    meta.path = path_or_uri;
    storage::TsFileReader reader;
    std::ostringstream err_buf;
    int64_t fsize = -1;
    if (open_tsfile_reader(path_or_uri, opts, reader, &fsize, err_buf) !=
        kExitOk) {
        meta.error = err_buf.str();
        return false;
    }
    meta.file_size_bytes = fsize >= 0 ? fsize : 0;
    meta.format_version = reader.get_file_version();

    std::vector<std::shared_ptr<storage::TableSchema>> schemas;
    if (reader.get_all_table_schemas(schemas) == common::E_OK &&
        !schemas.empty()) {
        meta.model = "table";
        for (size_t i = 0; i < schemas.size(); ++i) {
            if (schemas[i]) {
                meta.tables.push_back(schemas[i]->get_table_name());
            }
        }
        std::sort(meta.tables.begin(), meta.tables.end());
    } else {
        meta.model = "tree";
    }

    std::vector<std::shared_ptr<storage::IDeviceID>> devices;
    if (reader.get_all_devices(devices) == common::E_OK) {
        for (size_t i = 0; i < devices.size(); ++i) {
            if (devices[i]) {
                meta.devices.push_back(devices[i]->get_device_name());
            }
        }
    }

    storage::DeviceTimeseriesMetadataMap ts_meta;
    if (reader.get_timeseries_metadata(ts_meta) == common::E_OK) {
        for (auto it = ts_meta.begin(); it != ts_meta.end(); ++it) {
            for (size_t j = 0; j < it->second.size(); ++j) {
                update_time_bounds_from_index(it->second[j].get(), meta);
            }
        }
    }

    reader.close();
    meta.open_ok = true;
    return true;
}

int prune_files_for_query(const std::vector<std::string>& files,
                          const ParsedArgs& args, const SourceOptions& opts,
                          std::vector<FileQuickMeta>& kept,
                          size_t& pruned_count, std::ostream& err) {
    kept.clear();
    pruned_count = 0;
    const std::string target_table = storage::to_lower(args.table);

    for (size_t i = 0; i < files.size(); ++i) {
        FileQuickMeta meta;
        if (!inspect_file_quick_meta(files[i], opts, meta)) {
            err << meta.error;
            if (!meta.error.empty() && meta.error.back() != '\n') {
                err << "\n";
            }
            return kExitFile;
        }

        // Scope pruning: table / device presence check.
        if (!target_table.empty()) {
            if (meta.model != "table" ||
                std::find(meta.tables.begin(), meta.tables.end(),
                          target_table) == meta.tables.end()) {
                ++pruned_count;
                continue;
            }
        }
        if (!args.device.empty()) {
            if (meta.model != "tree" ||
                std::find(meta.devices.begin(), meta.devices.end(),
                          args.device) == meta.devices.end()) {
                ++pruned_count;
                continue;
            }
        }

        // Time-range pruning from footer statistics (zero data-chunk reads).
        if (meta.has_time_range) {
            if (args.has_start && meta.max_time < args.start) {
                ++pruned_count;
                continue;
            }
            if (args.has_end && meta.min_time > args.end) {
                ++pruned_count;
                continue;
            }
        }

        kept.push_back(meta);
    }

    // Sort surviving files chronologically by min_time, then path.
    std::sort(kept.begin(), kept.end(),
              [](const FileQuickMeta& a, const FileQuickMeta& b) {
                  if (a.has_time_range != b.has_time_range) {
                      return a.has_time_range;
                  }
                  if (a.has_time_range && a.min_time != b.min_time) {
                      return a.min_time < b.min_time;
                  }
                  return a.path < b.path;
              });
    return kExitOk;
}

}  // namespace tsfile_cli
