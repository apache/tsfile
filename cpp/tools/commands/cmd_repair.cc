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

#include <fstream>
#include <string>

#include "cli/exit_codes.h"
#include "commands/commands.h"
#include "file/restorable_tsfile_io_writer.h"
#include "format/atomic_output.h"
#include "format/output_format.h"
#include "reader/tsfile_reader.h"
#include "source/file_discovery.h"
#include "source/uri_source.h"
#include "utils/errno_define.h"

namespace tsfile_cli {
namespace {

int64_t local_file_size(const std::string& path) {
    std::ifstream in(path.c_str(), std::ios::binary | std::ios::ate);
    if (!in.good()) {
        return -1;
    }
    return static_cast<int64_t>(in.tellg());
}

bool copy_file_bytes(const std::string& src, const std::string& dst,
                     std::ostream& err) {
    std::ifstream in(src.c_str(), std::ios::binary);
    if (!in.is_open()) {
        err << "Error: cannot open input file '" << src << "'\n";
        return false;
    }
    std::ofstream out(dst.c_str(), std::ios::binary | std::ios::trunc);
    if (!out.is_open()) {
        err << "Error: cannot open temporary file '" << dst << "'\n";
        return false;
    }
    char buf[65536];
    while (in.good()) {
        in.read(buf, sizeof(buf));
        const std::streamsize got = in.gcount();
        if (got > 0) {
            out.write(buf, got);
            if (!out.good()) {
                err << "Error: failed while copying '" << src << "'\n";
                return false;
            }
        }
    }
    out.flush();
    return out.good();
}

}  // namespace

int cmd_repair(const ParsedArgs& args, OutputFormat fmt, std::ostream& out,
               std::ostream& err) {
    if (is_remote_uri(args.file) || is_local_directory(args.file) ||
        is_glob_pattern(args.file)) {
        err << "Error: repair requires a single local .tsfile path\n";
        return kExitUsage;
    }
    const int64_t before_size = local_file_size(args.file);
    if (before_size < 0) {
        err << "Error: cannot open '" << args.file << "'\n";
        return kExitFile;
    }

    // Dry-run check first so we never corrupt or create outputs for
    // unrecoverable files.
    bool already_healthy = false;
    int64_t expected_trunc = before_size;
    long long recovered_groups = 0;
    {
        storage::RestorableTsFileIOWriter probe;
        const int pret = probe.open(args.file, /*truncate_corrupted=*/false);
        if (pret != common::E_OK) {
            err << "Error: file '" << args.file
                << "' is not a recoverable TsFile: "
                << error_code_message(pret) << "\n";
            probe.close();
            return kExitFile;
        }
        if (!probe.has_crashed() && !probe.can_write()) {
            already_healthy = true;
        } else if (probe.has_crashed() && probe.can_write()) {
            expected_trunc = probe.get_truncated_size();
            recovered_groups = static_cast<long long>(
                probe.get_recovered_chunk_group_metas().size());
        } else {
            err << "Error: file '" << args.file
                << "' cannot be repaired automatically\n";
            probe.close();
            return kExitFile;
        }
        probe.close();
    }

    std::string target_path = args.in_place ? args.file : args.output;
    std::string status = already_healthy ? "ALREADY_HEALTHY" : "REPAIRED";

    if (!args.in_place) {
        std::string tmp_path;
        const int prep = prepare_atomic_output(args.output, args.file,
                                               args.force, tmp_path, err);
        if (prep != kExitOk) {
            return prep;
        }
        if (!copy_file_bytes(args.file, tmp_path, err)) {
            remove_atomic_temp(tmp_path, err);
            return kExitRuntime;
        }
        if (!already_healthy) {
            storage::RestorableTsFileIOWriter repairer;
            const int oret =
                repairer.open(tmp_path, /*truncate_corrupted=*/true);
            if (oret != common::E_OK || !repairer.can_write()) {
                repairer.close();
                remove_atomic_temp(tmp_path, err);
                err << "Error: failed to open copy for recovery: "
                    << error_code_message(oret) << "\n";
                return kExitFile;
            }
            const int eret = repairer.end_file();
            repairer.close();
            if (eret != common::E_OK) {
                remove_atomic_temp(tmp_path, err);
                err << "Error: failed to seal recovered TsFile: "
                    << error_code_message(eret) << "\n";
                return kExitRuntime;
            }
        }
        // Verify repaired file opens cleanly before atomic commit.
        storage::TsFileReader verify_reader;
        if (verify_reader.open(tmp_path) != common::E_OK) {
            verify_reader.close();
            remove_atomic_temp(tmp_path, err);
            err << "Error: verification of repaired TsFile failed\n";
            return kExitFile;
        }
        verify_reader.close();

        const int commit_ret =
            commit_atomic_output(tmp_path, args.output, args.force, err);
        if (commit_ret != kExitOk) {
            remove_atomic_temp(tmp_path, err);
            return commit_ret;
        }
    } else if (!already_healthy) {
        storage::RestorableTsFileIOWriter repairer;
        const int oret = repairer.open(args.file, /*truncate_corrupted=*/true);
        if (oret != common::E_OK || !repairer.can_write()) {
            repairer.close();
            err << "Error: failed to open '" << args.file
                << "' for in-place recovery: " << error_code_message(oret)
                << "\n";
            return kExitFile;
        }
        const int eret = repairer.end_file();
        repairer.close();
        if (eret != common::E_OK) {
            err << "Error: failed to seal '" << args.file
                << "': " << error_code_message(eret) << "\n";
            return kExitRuntime;
        }
        storage::TsFileReader verify_reader;
        if (verify_reader.open(args.file) != common::E_OK) {
            verify_reader.close();
            err << "Error: verification of in-place repaired TsFile failed\n";
            return kExitFile;
        }
        verify_reader.close();
    }

    const int64_t after_size = local_file_size(target_path);
    RowWriter w(out, fmt,
                {"input", "output", "status", "bytes_before",
                 "truncated_offset", "bytes_after", "chunk_groups_recovered"},
                {common::STRING, common::STRING, common::STRING, common::INT64,
                 common::INT64, common::INT64, common::INT64},
                false);
    if (!w.write({args.file, target_path, status, std::to_string(before_size),
                  std::to_string(expected_trunc),
                  std::to_string(after_size >= 0 ? after_size : 0),
                  std::to_string(recovered_groups)},
                 {false, false, false, false, false, false, false}) ||
        !w.finish()) {
        err << "Error: failed to write repair summary\n";
        return kExitRuntime;
    }
    return kExitOk;
}

}  // namespace tsfile_cli
