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

#ifndef TSFILE_CLI_ANALYZE_LAYOUT_H
#define TSFILE_CLI_ANALYZE_LAYOUT_H

#include <cstdint>
#include <map>
#include <string>
#include <unordered_map>

#include "common/tsfile_common.h"

namespace storage {
class TsFileReader;
}  // namespace storage

namespace tsfile_cli {

// One physical column of the file. A table-model file groups by table, a
// tree-model file by device. The shared time chunk of an aligned series is
// reported once per object under the column name "time".
struct AnalyzeKey {
    std::string object;
    std::string column;
    bool is_time = false;
    common::TSDataType data_type = common::INVALID_DATATYPE;
    common::TSEncoding encoding = common::INVALID_ENCODING;
    common::CompressionType compression = common::INVALID_COMPRESSION;

    bool operator<(const AnalyzeKey& other) const;
};

struct AnalyzeTotals {
    uint64_t chunks = 0;
    uint64_t pages = 0;
    // Non-null values for FIELD columns, timestamps for TIME columns.
    uint64_t points = 0;
    uint64_t compressed_bytes = 0;
    uint64_t uncompressed_bytes = 0;
    // Single-page chunks whose point count could not be found in the index.
    // When non-zero, `points` is a lower bound and must be reported as
    // unavailable.
    uint64_t unresolved_chunks = 0;

    void add(const AnalyzeTotals& other);
};

// Exact distribution of object sizes. Memory is bounded by the number of
// distinct sizes, not by the number of objects.
class SizeDistribution {
   public:
    void add(uint64_t size);
    uint64_t count() const { return total_; }
    uint64_t min() const;
    uint64_t max() const;
    // Lower median: the value at rank ceil(count / 2), always an observed size.
    uint64_t median() const;

   private:
    std::map<uint64_t, uint64_t> counts_;
    uint64_t total_ = 0;
};

struct AnalyzeReport {
    int64_t file_bytes = 0;
    int64_t data_bytes = 0;
    int64_t metadata_bytes = 0;
    int64_t framing_bytes = 0;
    uint64_t chunk_groups = 0;
    std::map<AnalyzeKey, AnalyzeTotals> columns;
    // Serialized sizes including each object's own header.
    SizeDistribution chunk_sizes;
    SizeDistribution page_sizes;
};

// Walks the data area of one standalone TsFile front to back and aggregates
// payload sizes from chunk and page headers. Page payloads are skipped, never
// decoded.
class AnalyzeLayout {
   public:
    // `table_model` selects the table name rather than the device name as the
    // object of each chunk group. Returns common::E_OK, or an error code with
    // error() describing the problem. The walk also verifies that the bytes it
    // accounted for equal the size of the data area.
    int walk(const std::string& path, bool table_model);

    // Fills in point counts for single-page chunks, whose page header carries
    // no statistics, from the metadata index. Chunks missing from the index
    // stay marked as unresolved.
    int resolve_single_page_counts(storage::TsFileReader& reader);

    const AnalyzeReport& report() const { return report_; }
    const std::string& error() const { return error_; }

   private:
    int fail(int code, const std::string& message);

    AnalyzeReport report_;
    std::string error_;
    std::string path_;
    // Chunk header offset -> totals that await the chunk's point count.
    std::unordered_map<int64_t, AnalyzeTotals*> pending_;
};

}  // namespace tsfile_cli

#endif  // TSFILE_CLI_ANALYZE_LAYOUT_H
