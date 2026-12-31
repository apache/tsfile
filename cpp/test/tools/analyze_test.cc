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

#include <fcntl.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <fstream>
#include <map>
#include <memory>
#include <sstream>
#include <string>
#include <vector>

#include "cli/run_cli.h"
#include "cli_test_util.h"
#include "commands/analyze_layout.h"
#include "commands/sketch_layout.h"
#include "common/global.h"
#include "common/record.h"
#include "common/schema.h"
#include "common/tablet.h"
#include "file/write_file.h"
#include "reader/tsfile_reader.h"
#include "writer/tsfile_table_writer.h"
#include "writer/tsfile_tree_writer.h"
#include "writer/tsfile_writer.h"

namespace {

struct RunResult {
    int code = -1;
    std::string out;
    std::string err;
};

RunResult run(const std::vector<std::string>& args) {
    RunResult result;
    std::ostringstream out;
    std::ostringstream err;
    result.code = tsfile_cli::run_cli(args, out, err);
    result.out = out.str();
    result.err = err.str();
    return result;
}

std::string read_bytes(const std::string& path) {
    std::ifstream in(path.c_str(), std::ios::binary);
    std::ostringstream buf;
    buf << in.rdbuf();
    return buf.str();
}

void write_bytes(const std::string& path, const std::string& bytes) {
    std::ofstream out(path.c_str(), std::ios::binary | std::ios::trunc);
    out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
}

struct TempFile {
    std::string path;
    explicit TempFile(const std::string& p) : path(p) {}
    ~TempFile() {
        if (!path.empty()) {
            std::remove(path.c_str());
        }
    }
};

// Splits CSV output that never quotes a cell (no value in these fixtures needs
// quoting) into rows of cells.
std::vector<std::vector<std::string>> parse_csv(const std::string& text) {
    std::vector<std::vector<std::string>> rows;
    std::istringstream lines(text);
    std::string line;
    while (std::getline(lines, line)) {
        std::vector<std::string> cells;
        std::string cell;
        std::istringstream fields(line);
        while (std::getline(fields, cell, ',')) {
            cells.push_back(cell);
        }
        rows.push_back(cells);
    }
    return rows;
}

// Parsed CSV: header names plus cells addressable by header name.
struct Grid {
    std::vector<std::string> header;
    std::vector<std::vector<std::string>> rows;

    size_t col(const std::string& name) const {
        for (size_t i = 0; i < header.size(); ++i) {
            if (header[i] == name) {
                return i;
            }
        }
        ADD_FAILURE() << "no column " << name;
        return 0;
    }
    const std::string& cell(size_t row, const std::string& name) const {
        return rows[row][col(name)];
    }
};

Grid csv_grid(const std::string& text) {
    Grid grid;
    std::vector<std::vector<std::string>> all = parse_csv(text);
    if (all.empty()) {
        ADD_FAILURE() << "empty CSV";
        return grid;
    }
    grid.header = all[0];
    grid.rows.assign(all.begin() + 1, all.end());
    for (size_t i = 0; i < grid.rows.size(); ++i) {
        EXPECT_EQ(grid.rows[i].size(), grid.header.size()) << text;
    }
    return grid;
}

Grid analyze_csv(const std::string& path, const std::string& by = "") {
    std::vector<std::string> args = {"analyze", "-f", "csv"};
    if (!by.empty()) {
        args.push_back("--by");
        args.push_back(by);
    }
    args.push_back(path);
    RunResult result = run(args);
    EXPECT_EQ(result.code, 0) << result.err;
    EXPECT_TRUE(result.err.empty()) << result.err;
    return csv_grid(result.out);
}

std::map<std::string, std::string> metrics_of(const std::string& path) {
    Grid grid = analyze_csv(path);
    std::map<std::string, std::string> metrics;
    for (size_t i = 0; i < grid.rows.size(); ++i) {
        metrics[grid.cell(i, "metric")] = grid.cell(i, "value");
    }
    return metrics;
}

uint64_t to_u64(const std::string& text) {
    return static_cast<uint64_t>(std::stoull(text));
}

std::string two_decimals(uint64_t numerator, uint64_t denominator) {
    char buf[32];
    std::snprintf(
        buf, sizeof(buf), "%.2f",
        static_cast<double>(numerator) / static_cast<double>(denominator));
    return buf;
}

// Restores the global page size limit even when an assertion fails.
class PagePointLimit {
   public:
    explicit PagePointLimit(uint32_t limit)
        : saved_(common::g_config_value_.page_writer_max_point_num_) {
        common::g_config_value_.page_writer_max_point_num_ = limit;
    }
    ~PagePointLimit() {
        common::g_config_value_.page_writer_max_point_num_ = saved_;
    }

   private:
    uint32_t saved_;
};

int open_flags() {
    int flags = O_WRONLY | O_CREAT | O_TRUNC;
#ifdef _WIN32
    flags |= O_BINARY;
#endif
    return flags;
}

// A measurement description that can be turned into fresh schema objects any
// number of times (a MeasurementSchema owns writer state and must not be
// copied once it has been registered).
struct Spec {
    std::string name;
    common::TSDataType type;
    common::TSEncoding encoding;
    common::CompressionType compression;
};

std::vector<storage::MeasurementSchema*> new_schemas(
    const std::vector<Spec>& specs) {
    std::vector<storage::MeasurementSchema*> result;
    for (size_t i = 0; i < specs.size(); ++i) {
        result.push_back(new storage::MeasurementSchema(
            specs[i].name, specs[i].type, specs[i].encoding,
            specs[i].compression));
    }
    return result;
}

std::shared_ptr<std::vector<storage::MeasurementSchema>> tablet_schemas(
    const std::vector<Spec>& specs) {
    std::shared_ptr<std::vector<storage::MeasurementSchema>> result =
        std::make_shared<std::vector<storage::MeasurementSchema>>();
    for (size_t i = 0; i < specs.size(); ++i) {
        result->push_back(storage::MeasurementSchema(
            specs[i].name, specs[i].type, specs[i].encoding,
            specs[i].compression));
    }
    return result;
}

// Tree file with mixed codecs:
//   root.d1 non-aligned: s_a DOUBLE GORILLA/LZ4, s_b INT64 TS_2DIFF/ZSTD,
//                        s_c INT32 PLAIN/UNCOMPRESSED with 20% nulls
//   root.d2 aligned:     x DOUBLE GORILLA/SNAPPY, y INT64 TS_2DIFF/UNCOMPRESSED
//                        with every third value null
//   root.d3 aligned, ten rows (single-page chunks): p INT32 PLAIN/LZ4 that is
//                        entirely null, q BOOLEAN RLE/UNCOMPRESSED
// Pages hold at most `page_points` points, so the big devices get multi-page
// chunks, and a flush in the middle gives them a second chunk group.
std::string write_tree_file(uint32_t page_points) {
    storage::libtsfile_init();
    PagePointLimit limit(page_points);
    const std::string path =
        tsfile_cli_test::unique_temp_path("tsfile_cli_analyze_tree", ".tsfile");
    storage::TsFileWriter writer;
    if (writer.open(path, open_flags(), 0666) != common::E_OK) {
        return std::string();
    }
    const std::vector<Spec> d1 = {
        {"s_a", common::DOUBLE, common::GORILLA, common::LZ4},
        {"s_b", common::INT64, common::TS_2DIFF, common::ZSTD},
        {"s_c", common::INT32, common::PLAIN, common::UNCOMPRESSED}};
    const std::vector<Spec> d2 = {
        {"x", common::DOUBLE, common::GORILLA, common::SNAPPY},
        {"y", common::INT64, common::TS_2DIFF, common::UNCOMPRESSED}};
    const std::vector<Spec> d3 = {
        {"p", common::INT32, common::PLAIN, common::LZ4},
        {"q", common::BOOLEAN, common::RLE, common::UNCOMPRESSED}};
    if (writer.register_timeseries("root.d1", new_schemas(d1)) !=
            common::E_OK ||
        writer.register_aligned_timeseries("root.d2", new_schemas(d2)) !=
            common::E_OK ||
        writer.register_aligned_timeseries("root.d3", new_schemas(d3)) !=
            common::E_OK) {
        return std::string();
    }
    const int rows = 2500;
    int64_t base = 0;
    for (int round = 0; round < 4; ++round) {
        storage::Tablet t1("root.d1", tablet_schemas(d1), rows);
        storage::Tablet t2("root.d2", tablet_schemas(d2), rows);
        for (int i = 0; i < rows; ++i) {
            t1.add_timestamp(i, base + i);
            t1.add_value(i, 0u, 20.0 + (i % 97) * 0.25);
            t1.add_value(i, 1u, static_cast<int64_t>(base + i) * 7);
            if (i % 5 != 0) {
                t1.add_value(i, 2u, static_cast<int32_t>(i % 1000));
            }
            t2.add_timestamp(i, base + i);
            t2.add_value(i, 0u, 1.5 * (i % 13));
            if (i % 3 != 0) {
                t2.add_value(i, 1u, static_cast<int64_t>(i * 3));
            }
        }
        if (writer.write_tablet(t1) != common::E_OK ||
            writer.write_tablet_aligned(t2) != common::E_OK) {
            return std::string();
        }
        base += rows;
        if (round == 1 && writer.flush() != common::E_OK) {
            return std::string();
        }
    }
    storage::Tablet t3("root.d3", tablet_schemas(d3), 10);
    for (int i = 0; i < 10; ++i) {
        t3.add_timestamp(i, 100 + i);
        t3.add_value(i, 1u, (i % 2) == 0);
    }
    if (writer.write_tablet_aligned(t3) != common::E_OK ||
        writer.flush() != common::E_OK || writer.close() != common::E_OK) {
        return std::string();
    }
    return path;
}

// Table "t1" with TAG site (A, B, C) and four FIELD columns:
//   temp DOUBLE GORILLA/LZ4, status INT64 TS_2DIFF/ZSTD,
//   mode INT32 PLAIN/UNCOMPRESSED (null in every other 500-row page),
//   quiet INT64 PLAIN/SNAPPY (never written).
// Two flushed batches of 1500 rows per device make multi-page chunks, and a
// final batch of five rows per device makes single-page chunks.
struct TableFile {
    std::string path;
    uint64_t rows = 0;
};

TableFile write_table_file(uint32_t page_points) {
    storage::libtsfile_init();
    PagePointLimit limit(page_points);
    TableFile result;
    result.path = tsfile_cli_test::unique_temp_path("tsfile_cli_analyze_table",
                                                    ".tsfile");
    storage::WriteFile file;
    file.create(result.path, open_flags(), 0666);
    std::unique_ptr<storage::TableSchema> schema(new storage::TableSchema(
        "t1",
        {common::ColumnSchema("site", common::STRING, common::UNCOMPRESSED,
                              common::PLAIN, common::ColumnCategory::TAG),
         common::ColumnSchema("temp", common::DOUBLE, common::LZ4,
                              common::GORILLA, common::ColumnCategory::FIELD),
         common::ColumnSchema("status", common::INT64, common::ZSTD,
                              common::TS_2DIFF, common::ColumnCategory::FIELD),
         common::ColumnSchema("mode", common::INT32, common::UNCOMPRESSED,
                              common::PLAIN, common::ColumnCategory::FIELD),
         common::ColumnSchema("quiet", common::INT64, common::SNAPPY,
                              common::PLAIN, common::ColumnCategory::FIELD)}));
    std::unique_ptr<storage::TsFileTableWriter> writer(
        new storage::TsFileTableWriter(&file, schema.get()));
    const char* sites[] = {"A", "B", "C"};
    const int batches[] = {1500, 1500, 5};
    int64_t base = 0;
    for (int batch = 0; batch < 3; ++batch) {
        const int per_device = batches[batch];
        const int total = per_device * 3;
        storage::Tablet tablet(
            "t1", {"site", "temp", "status", "mode", "quiet"},
            {common::STRING, common::DOUBLE, common::INT64, common::INT32,
             common::INT64},
            {common::ColumnCategory::TAG, common::ColumnCategory::FIELD,
             common::ColumnCategory::FIELD, common::ColumnCategory::FIELD,
             common::ColumnCategory::FIELD},
            total);
        for (int row = 0; row < total; ++row) {
            const int device = row / per_device;
            const int i = row % per_device;
            tablet.add_timestamp(row, base + i);
            tablet.add_value(row, "site", sites[device]);
            tablet.add_value(row, "temp", 20.0 + (i % 97) * 0.25 + device);
            tablet.add_value(row, "status",
                             static_cast<int64_t>(base + i) * (device + 1));
            if ((i / 500) % 2 == 1 || per_device < 500) {
                tablet.add_value(row, "mode", static_cast<int32_t>(i % 1000));
            }
        }
        if (writer->write_table(tablet) != common::E_OK ||
            writer->flush() != common::E_OK) {
            result.path.clear();
            return result;
        }
        result.rows += static_cast<uint64_t>(total);
        base += per_device;
    }
    if (writer->close() != common::E_OK) {
        result.path.clear();
    }
    return result;
}

// Facts about every chunk and page, read independently of `analyze` through
// the layout model that `sketch` uses.
struct SketchFacts {
    struct Column {
        uint64_t chunks = 0;
        uint64_t pages = 0;
        uint64_t compressed = 0;
        uint64_t uncompressed = 0;
    };
    std::map<std::string, Column> by_column;  // "object|column"
    std::vector<uint64_t> chunk_sizes;
    std::vector<uint64_t> page_sizes;
    uint64_t groups = 0;
    uint64_t empty_pages = 0;
    uint64_t one_page_chunks = 0;
    uint64_t multi_page_chunks = 0;
    int64_t separator = 0;
};

SketchFacts sketch_facts(const std::string& path,
                         const std::string& table_name) {
    SketchFacts facts;
    tsfile_cli::SketchLayout layout;
    EXPECT_EQ(layout.load_file(path), common::E_OK);
    EXPECT_EQ(layout.scan_data_area(), common::E_OK);
    facts.separator = layout.separator_offset_;
    for (size_t g = 0; g < layout.groups_.size(); ++g) {
        const tsfile_cli::ChunkGroupSketch& group = layout.groups_[g];
        ++facts.groups;
        for (size_t c = 0; c < group.chunks.size(); ++c) {
            const tsfile_cli::ChunkSketch& chunk = group.chunks[c];
            const bool is_time =
                (static_cast<unsigned char>(chunk.header.chunk_type_) & 0x80) !=
                0;
            const std::string object =
                table_name.empty() ? group.device : table_name;
            SketchFacts::Column& column =
                facts.by_column[object + "|" +
                                (is_time ? "time"
                                         : chunk.header.measurement_name_)];
            ++column.chunks;
            facts.chunk_sizes.push_back(chunk.header_size +
                                        chunk.header.data_size_);
            if (chunk.pages.size() == 1) {
                ++facts.one_page_chunks;
            } else {
                ++facts.multi_page_chunks;
            }
            for (size_t p = 0; p < chunk.pages.size(); ++p) {
                const tsfile_cli::PageSketch& page = chunk.pages[p];
                ++column.pages;
                column.compressed += page.compressed_size;
                column.uncompressed += page.uncompressed_size;
                if (page.uncompressed_size == 0) {
                    ++facts.empty_pages;
                }
                // PageSketch::header_size is the Java display length; the real
                // on-disk length is the gap between the two offsets.
                facts.page_sizes.push_back(
                    static_cast<uint64_t>(page.data_offset -
                                          page.header_offset) +
                    page.compressed_size);
            }
        }
    }
    return facts;
}

uint64_t lower_median(std::vector<uint64_t> values) {
    std::sort(values.begin(), values.end());
    return values[(values.size() - 1) / 2];
}

// Sums non_null_count per "object|field" from `stats`.
std::map<std::string, uint64_t> stats_points(const std::string& path) {
    RunResult result = run({"stats", "-f", "csv", path});
    EXPECT_EQ(result.code, 0) << result.err;
    Grid grid = csv_grid(result.out);
    std::map<std::string, uint64_t> points;
    for (size_t i = 0; i < grid.rows.size(); ++i) {
        points[grid.cell(i, "object") + "|" + grid.cell(i, "field")] +=
            to_u64(grid.cell(i, "non_null_count"));
    }
    return points;
}

}  // namespace

TEST(AnalyzeSizeDistribution, MinMedianMaxForOddEvenAndEmpty) {
    tsfile_cli::SizeDistribution empty;
    EXPECT_EQ(empty.count(), 0u);

    tsfile_cli::SizeDistribution odd;
    for (uint64_t v : {50u, 10u, 30u, 30u, 90u}) {
        odd.add(v);
    }
    EXPECT_EQ(odd.count(), 5u);
    EXPECT_EQ(odd.min(), 10u);
    EXPECT_EQ(odd.median(), 30u);
    EXPECT_EQ(odd.max(), 90u);

    // The median of an even count is the lower of the two middle sizes, so it
    // is always a size that really occurs.
    tsfile_cli::SizeDistribution even;
    for (uint64_t v : {10u, 20u, 40u, 80u}) {
        even.add(v);
    }
    EXPECT_EQ(even.median(), 20u);

    tsfile_cli::SizeDistribution repeated;
    for (int i = 0; i < 4; ++i) {
        repeated.add(7);
    }
    repeated.add(1000);
    EXPECT_EQ(repeated.median(), 7u);
}

TEST(AnalyzeTree, SummaryReconcilesBytesAndMatchesSketchLayout) {
    TempFile file(write_tree_file(1000));
    ASSERT_FALSE(file.path.empty());
    const SketchFacts facts = sketch_facts(file.path, "");
    // The fixture must exercise what the issue asks for.
    EXPECT_GT(facts.one_page_chunks, 0u);
    EXPECT_GT(facts.multi_page_chunks, 0u);
    EXPECT_GT(facts.empty_pages, 0u);

    std::map<std::string, std::string> m = metrics_of(file.path);
    EXPECT_EQ(to_u64(m["file_bytes"]), read_bytes(file.path).size());
    EXPECT_EQ(to_u64(m["data_bytes"]) + to_u64(m["metadata_bytes"]) +
                  to_u64(m["framing_bytes"]),
              to_u64(m["file_bytes"]));
    EXPECT_EQ(to_u64(m["framing_bytes"]), 18u);
    EXPECT_EQ(to_u64(m["data_bytes"]),
              static_cast<uint64_t>(facts.separator) - 7);

    uint64_t chunks = 0, pages = 0, compressed = 0, uncompressed = 0;
    for (std::map<std::string, SketchFacts::Column>::const_iterator it =
             facts.by_column.begin();
         it != facts.by_column.end(); ++it) {
        chunks += it->second.chunks;
        pages += it->second.pages;
        compressed += it->second.compressed;
        uncompressed += it->second.uncompressed;
    }
    EXPECT_EQ(to_u64(m["chunk_groups"]), facts.groups);
    EXPECT_EQ(to_u64(m["chunks"]), chunks);
    EXPECT_EQ(to_u64(m["pages"]), pages);
    EXPECT_EQ(to_u64(m["compressed_bytes"]), compressed);
    EXPECT_EQ(to_u64(m["uncompressed_bytes"]), uncompressed);
    EXPECT_EQ(m["compression_ratio"], two_decimals(uncompressed, compressed));

    // field_points is the sum of non-null FIELD values reported by `stats`;
    // time and the shared aligned timestamps are excluded.
    uint64_t field_points = 0;
    std::map<std::string, uint64_t> expected = stats_points(file.path);
    for (std::map<std::string, uint64_t>::const_iterator it = expected.begin();
         it != expected.end(); ++it) {
        field_points += it->second;
    }
    EXPECT_EQ(to_u64(m["field_points"]), field_points);
    EXPECT_EQ(m["file_bytes_per_field_point"],
              two_decimals(to_u64(m["file_bytes"]), field_points));

    EXPECT_EQ(
        to_u64(m["chunk_bytes_min"]),
        *std::min_element(facts.chunk_sizes.begin(), facts.chunk_sizes.end()));
    EXPECT_EQ(
        to_u64(m["chunk_bytes_max"]),
        *std::max_element(facts.chunk_sizes.begin(), facts.chunk_sizes.end()));
    EXPECT_EQ(to_u64(m["chunk_bytes_median"]), lower_median(facts.chunk_sizes));
    EXPECT_EQ(
        to_u64(m["page_bytes_min"]),
        *std::min_element(facts.page_sizes.begin(), facts.page_sizes.end()));
    EXPECT_EQ(
        to_u64(m["page_bytes_max"]),
        *std::max_element(facts.page_sizes.begin(), facts.page_sizes.end()));
    EXPECT_EQ(to_u64(m["page_bytes_median"]), lower_median(facts.page_sizes));
    // An empty page is a one-byte object and counts as a page.
    EXPECT_EQ(to_u64(m["page_bytes_min"]), 1u);
}

TEST(AnalyzeTree, ByColumnMatchesSketchStatsAndCountsSharedTimeOnce) {
    TempFile file(write_tree_file(1000));
    ASSERT_FALSE(file.path.empty());
    const SketchFacts facts = sketch_facts(file.path, "");
    std::map<std::string, uint64_t> points = stats_points(file.path);
    Grid grid = analyze_csv(file.path, "column");
    ASSERT_EQ(grid.rows.size(), facts.by_column.size());

    std::map<std::string, size_t> seen;
    uint64_t compressed_sum = 0;
    uint64_t previous_compressed = UINT64_MAX;
    for (size_t i = 0; i < grid.rows.size(); ++i) {
        const std::string key =
            grid.cell(i, "object") + "|" + grid.cell(i, "column");
        ++seen[key];
        std::map<std::string, SketchFacts::Column>::const_iterator expected =
            facts.by_column.find(key);
        ASSERT_NE(expected, facts.by_column.end()) << key;
        EXPECT_EQ(to_u64(grid.cell(i, "chunks")), expected->second.chunks);
        EXPECT_EQ(to_u64(grid.cell(i, "pages")), expected->second.pages);
        EXPECT_EQ(to_u64(grid.cell(i, "compressed_bytes")),
                  expected->second.compressed);
        EXPECT_EQ(to_u64(grid.cell(i, "uncompressed_bytes")),
                  expected->second.uncompressed);
        const uint64_t row_compressed =
            to_u64(grid.cell(i, "compressed_bytes"));
        compressed_sum += row_compressed;
        EXPECT_LE(row_compressed, previous_compressed);
        previous_compressed = row_compressed;
        if (grid.cell(i, "category") == "FIELD") {
            EXPECT_EQ(to_u64(grid.cell(i, "points")), points[key]) << key;
        } else {
            EXPECT_EQ(grid.cell(i, "column"), "time");
            EXPECT_EQ(grid.cell(i, "data_type"), "VECTOR");
        }
    }
    // Shared aligned time is one row per aligned device and absent for the
    // non-aligned device, whose timestamps live inside the value payload.
    EXPECT_EQ(seen["root.d2|time"], 1u);
    EXPECT_EQ(seen["root.d3|time"], 1u);
    EXPECT_EQ(seen.count("root.d1|time"), 0u);
    for (size_t i = 0; i < grid.rows.size(); ++i) {
        if (grid.cell(i, "object") == "root.d2" &&
            grid.cell(i, "column") == "time") {
            // Four tablets of 2500 timestamps each, counted once although two
            // value columns share the chunks.
            EXPECT_EQ(to_u64(grid.cell(i, "points")), 10000u);
        }
        if (grid.cell(i, "object") == "root.d3" &&
            grid.cell(i, "column") == "time") {
            EXPECT_EQ(to_u64(grid.cell(i, "points")), 10u);
        }
    }
    std::map<std::string, std::string> m = metrics_of(file.path);
    EXPECT_EQ(compressed_sum, to_u64(m["compressed_bytes"]));
}

TEST(AnalyzeTree, AllNullColumnHasZeroPointsAndNullRatioNotZero) {
    TempFile file(write_tree_file(1000));
    ASSERT_FALSE(file.path.empty());
    Grid grid = analyze_csv(file.path, "column");
    bool found = false;
    for (size_t i = 0; i < grid.rows.size(); ++i) {
        if (grid.cell(i, "object") == "root.d3" &&
            grid.cell(i, "column") == "p") {
            found = true;
            EXPECT_EQ(grid.cell(i, "points"), "0");
            EXPECT_EQ(grid.cell(i, "compressed_bytes"), "0");
            EXPECT_EQ(grid.cell(i, "uncompressed_bytes"), "0");
            EXPECT_EQ(grid.cell(i, "pages"), "1");  // one empty page
            EXPECT_EQ(grid.cell(i, "compression_ratio"), "\\N");
        } else {
            EXPECT_NE(grid.cell(i, "compression_ratio"), "\\N");
        }
    }
    EXPECT_TRUE(found);

    RunResult table = run({"analyze", "--by", "column", file.path});
    ASSERT_EQ(table.code, 0) << table.err;
    EXPECT_NE(table.out.find("n/a"), std::string::npos) << table.out;

    RunResult json =
        run({"analyze", "--by", "column", "-f", "ndjson", file.path});
    ASSERT_EQ(json.code, 0) << json.err;
    EXPECT_NE(json.out.find("\"column\":\"p\""), std::string::npos);
    EXPECT_NE(json.out.find("\"compression_ratio\":null"), std::string::npos);
}

TEST(AnalyzeTree, GroupingsPreservePayloadTotalsAndKeepCodecsSeparate) {
    TempFile file(write_tree_file(1000));
    ASSERT_FALSE(file.path.empty());
    std::map<std::string, std::string> m = metrics_of(file.path);

    std::map<std::string, std::map<std::string, uint64_t>> compressed_of;
    const char* modes[] = {"column", "type", "encoding", "compression"};
    const char* key_columns[] = {"column", "data_type", "encoding",
                                 "compression"};
    for (size_t k = 0; k < 4; ++k) {
        Grid grid = analyze_csv(file.path, modes[k]);
        uint64_t sum_c = 0, sum_u = 0, sum_chunks = 0, sum_pages = 0;
        double pct = 0;
        for (size_t i = 0; i < grid.rows.size(); ++i) {
            sum_c += to_u64(grid.cell(i, "compressed_bytes"));
            sum_u += to_u64(grid.cell(i, "uncompressed_bytes"));
            sum_chunks += to_u64(grid.cell(i, "chunks"));
            sum_pages += to_u64(grid.cell(i, "pages"));
            pct += std::stod(grid.cell(i, "payload_pct"));
            compressed_of[modes[k]][grid.cell(i, key_columns[k])] +=
                to_u64(grid.cell(i, "compressed_bytes"));
        }
        EXPECT_EQ(sum_c, to_u64(m["compressed_bytes"])) << modes[k];
        EXPECT_EQ(sum_u, to_u64(m["uncompressed_bytes"])) << modes[k];
        EXPECT_EQ(sum_chunks, to_u64(m["chunks"])) << modes[k];
        EXPECT_EQ(sum_pages, to_u64(m["pages"])) << modes[k];
        EXPECT_NEAR(pct, 100.0, 0.01 * grid.rows.size() + 0.001) << modes[k];
    }
    // Every codec in the fixture shows up under its own key.
    EXPECT_EQ(compressed_of["compression"].count("UNCOMPRESSED"), 1u);
    EXPECT_EQ(compressed_of["compression"].count("LZ4"), 1u);
    EXPECT_EQ(compressed_of["compression"].count("ZSTD"), 1u);
    EXPECT_EQ(compressed_of["compression"].count("SNAPPY"), 1u);
    EXPECT_EQ(compressed_of["encoding"].count("GORILLA"), 1u);
    EXPECT_EQ(compressed_of["encoding"].count("TS_2DIFF"), 1u);
    EXPECT_EQ(compressed_of["encoding"].count("PLAIN"), 1u);
    EXPECT_EQ(compressed_of["encoding"].count("RLE"), 1u);
    EXPECT_EQ(compressed_of["type"].count("VECTOR"), 1u);

    // An UNCOMPRESSED group stores its payload as is.
    Grid by_compression = analyze_csv(file.path, "compression");
    for (size_t i = 0; i < by_compression.rows.size(); ++i) {
        if (by_compression.cell(i, "compression") == "UNCOMPRESSED") {
            EXPECT_EQ(by_compression.cell(i, "compressed_bytes"),
                      by_compression.cell(i, "uncompressed_bytes"));
            EXPECT_EQ(by_compression.cell(i, "compression_ratio"), "1.00");
        }
    }
    // VECTOR is the physical type of the shared time chunks, so its points are
    // the time rows of `--by column`.
    Grid by_type = analyze_csv(file.path, "type");
    uint64_t vector_points = 0;
    for (size_t i = 0; i < by_type.rows.size(); ++i) {
        if (by_type.cell(i, "data_type") == "VECTOR") {
            vector_points = to_u64(by_type.cell(i, "points"));
        }
    }
    uint64_t time_points = 0;
    Grid by_column = analyze_csv(file.path, "column");
    for (size_t i = 0; i < by_column.rows.size(); ++i) {
        if (by_column.cell(i, "category") == "TIME") {
            time_points += to_u64(by_column.cell(i, "points"));
        }
    }
    EXPECT_EQ(vector_points, time_points);
}

TEST(AnalyzeTable, SummaryAndByColumnMergeDevicesAndMatchStats) {
    TableFile table = write_table_file(500);
    TempFile file(table.path);
    ASSERT_FALSE(file.path.empty());
    const SketchFacts facts = sketch_facts(file.path, "t1");
    EXPECT_GT(facts.one_page_chunks, 0u);
    EXPECT_GT(facts.multi_page_chunks, 0u);
    EXPECT_GT(facts.empty_pages, 0u);

    std::map<std::string, std::string> m = metrics_of(file.path);
    EXPECT_EQ(to_u64(m["file_bytes"]), read_bytes(file.path).size());
    EXPECT_EQ(to_u64(m["data_bytes"]) + to_u64(m["metadata_bytes"]) +
                  to_u64(m["framing_bytes"]),
              to_u64(m["file_bytes"]));
    EXPECT_EQ(to_u64(m["chunk_groups"]), facts.groups);
    EXPECT_EQ(to_u64(m["chunk_bytes_median"]), lower_median(facts.chunk_sizes));
    EXPECT_EQ(to_u64(m["page_bytes_median"]), lower_median(facts.page_sizes));

    std::map<std::string, uint64_t> points = stats_points(file.path);
    Grid grid = analyze_csv(file.path, "column");
    ASSERT_EQ(grid.rows.size(), facts.by_column.size());
    std::map<std::string, size_t> seen;
    uint64_t field_points = 0;
    for (size_t i = 0; i < grid.rows.size(); ++i) {
        EXPECT_EQ(grid.cell(i, "object"), "t1");
        const std::string key = "t1|" + grid.cell(i, "column");
        ++seen[key];
        std::map<std::string, SketchFacts::Column>::const_iterator expected =
            facts.by_column.find(key);
        ASSERT_NE(expected, facts.by_column.end()) << key;
        EXPECT_EQ(to_u64(grid.cell(i, "chunks")), expected->second.chunks);
        EXPECT_EQ(to_u64(grid.cell(i, "pages")), expected->second.pages);
        EXPECT_EQ(to_u64(grid.cell(i, "compressed_bytes")),
                  expected->second.compressed);
        if (grid.cell(i, "category") == "FIELD") {
            EXPECT_EQ(to_u64(grid.cell(i, "points")), points[key]) << key;
            field_points += to_u64(grid.cell(i, "points"));
        } else {
            EXPECT_EQ(grid.cell(i, "column"), "time");
        }
    }
    EXPECT_EQ(to_u64(m["field_points"]), field_points);
    // TAG columns have no chunks of their own.
    EXPECT_EQ(seen.count("t1|site"), 0u);
}

TEST(AnalyzeTable, TimeChunksOfAllDevicesMergeIntoOneRowCountedOnce) {
    TableFile table = write_table_file(500);
    TempFile file(table.path);
    ASSERT_FALSE(file.path.empty());
    const SketchFacts facts = sketch_facts(file.path, "t1");
    Grid grid = analyze_csv(file.path, "column");
    size_t time_rows = 0;
    for (size_t i = 0; i < grid.rows.size(); ++i) {
        if (grid.cell(i, "category") == "TIME") {
            ++time_rows;
            // One time chunk per chunk group, shared by all value columns of
            // the device, and every timestamp of every device counted once.
            EXPECT_EQ(to_u64(grid.cell(i, "points")), table.rows);
            EXPECT_EQ(to_u64(grid.cell(i, "chunks")), facts.groups);
        }
    }
    EXPECT_EQ(time_rows, 1u);
}

TEST(AnalyzeOrdering, DescendingCompressedBytesThenKeyAndStableAcrossRuns) {
    // Three measurements that store identical data tie on every measure, so
    // the key decides the order.
    storage::libtsfile_init();
    TempFile file(
        tsfile_cli_test::unique_temp_path("tsfile_cli_analyze_tie", ".tsfile"));
    {
        storage::TsFileWriter writer;
        ASSERT_EQ(writer.open(file.path, open_flags(), 0666), common::E_OK);
        const std::vector<Spec> specs = {
            {"m_b", common::INT64, common::PLAIN, common::UNCOMPRESSED},
            {"m_a", common::INT64, common::PLAIN, common::UNCOMPRESSED},
            {"m_c", common::INT64, common::PLAIN, common::UNCOMPRESSED},
            {"big", common::INT64, common::PLAIN, common::UNCOMPRESSED}};
        ASSERT_EQ(writer.register_timeseries("root.tie", new_schemas(specs)),
                  common::E_OK);
        storage::Tablet tablet("root.tie", tablet_schemas(specs), 50);
        for (int i = 0; i < 50; ++i) {
            tablet.add_timestamp(i, i);
            for (unsigned c = 0; c < 4; ++c) {
                if (c < 3 || i % 2 == 0) {
                    tablet.add_value(i, c, static_cast<int64_t>(i));
                }
            }
        }
        ASSERT_EQ(writer.write_tablet(tablet), common::E_OK);
        ASSERT_EQ(writer.flush(), common::E_OK);
        ASSERT_EQ(writer.close(), common::E_OK);
    }
    Grid grid = analyze_csv(file.path, "column");
    ASSERT_EQ(grid.rows.size(), 4u);
    // m_a, m_b and m_c tie and are larger than "big", which skips every other
    // value. The tie is broken by key.
    EXPECT_EQ(grid.cell(0, "column"), "m_a");
    EXPECT_EQ(grid.cell(1, "column"), "m_b");
    EXPECT_EQ(grid.cell(2, "column"), "m_c");
    EXPECT_EQ(grid.cell(3, "column"), "big");
    EXPECT_EQ(grid.cell(0, "compressed_bytes"),
              grid.cell(2, "compressed_bytes"));
    EXPECT_GT(to_u64(grid.cell(2, "compressed_bytes")),
              to_u64(grid.cell(3, "compressed_bytes")));

    const char* modes[] = {"", "column", "type", "encoding", "compression"};
    for (size_t k = 0; k < 5; ++k) {
        std::vector<std::string> args = {"analyze", "-f", "csv"};
        if (modes[k][0] != '\0') {
            args.push_back("--by");
            args.push_back(modes[k]);
        }
        args.push_back(file.path);
        EXPECT_EQ(run(args).out, run(args).out) << modes[k];
    }

    TableFile table = write_table_file(500);
    TempFile table_file(table.path);
    ASSERT_FALSE(table.path.empty());
    Grid by_column = analyze_csv(table.path, "column");
    for (size_t i = 1; i < by_column.rows.size(); ++i) {
        EXPECT_GE(to_u64(by_column.cell(i - 1, "compressed_bytes")),
                  to_u64(by_column.cell(i, "compressed_bytes")));
    }
}

TEST(AnalyzeFormats, TableCsvAndNdjsonAreStableAndParseable) {
    TempFile file(write_tree_file(1000));
    ASSERT_FALSE(file.path.empty());

    RunResult text = run({"analyze", file.path});
    ASSERT_EQ(text.code, 0) << text.err;
    EXPECT_EQ(text.out.find("metric  "), 0u) << text.out;
    EXPECT_NE(text.out.find("compression_ratio"), std::string::npos);

    RunResult csv = run({"analyze", "-f", "csv", file.path});
    ASSERT_EQ(csv.code, 0) << csv.err;
    EXPECT_EQ(csv.out.find("metric,value\nfile_bytes,"), 0u) << csv.out;

    RunResult ndjson = run({"analyze", "-f", "ndjson", file.path});
    ASSERT_EQ(ndjson.code, 0) << ndjson.err;
    std::istringstream lines(ndjson.out);
    std::string line;
    size_t count = 0;
    while (std::getline(lines, line)) {
        ++count;
        EXPECT_EQ(line.find("{\"metric\":\""), 0u) << line;
        EXPECT_EQ(line[line.size() - 1], '}') << line;
        if (line.find("\"metric\":\"compression_ratio\"") !=
                std::string::npos ||
            line.find("\"metric\":\"file_bytes_per_field_point\"") !=
                std::string::npos) {
            // Ratios are bare JSON numbers.
            EXPECT_NE(line.find(",\"value\":"), std::string::npos);
            EXPECT_EQ(line.find("\"value\":\""), std::string::npos) << line;
        } else {
            // Byte counts are INT64, so NDJSON carries them as strings.
            EXPECT_NE(line.find(",\"value\":\""), std::string::npos) << line;
        }
    }
    EXPECT_EQ(count, 18u);

    RunResult grouped =
        run({"analyze", "--by", "compression", "-f", "ndjson", file.path});
    ASSERT_EQ(grouped.code, 0) << grouped.err;
    EXPECT_NE(grouped.out.find("{\"compression\":\""), std::string::npos);
    EXPECT_NE(grouped.out.find("\"chunks\":\""), std::string::npos);
    EXPECT_NE(grouped.out.find("\"payload_pct\":"), std::string::npos);
    EXPECT_EQ(grouped.out.find("\"payload_pct\":\""), std::string::npos);
}

TEST(AnalyzeEmptyFiles, UndefinedRatiosAreNullNeverZero) {
    for (int model = 0; model < 2; ++model) {
        TempFile file(model == 0 ? tsfile_cli_test::write_empty_table_fixture()
                                 : tsfile_cli_test::write_empty_tree_fixture());
        ASSERT_FALSE(file.path.empty());
        std::map<std::string, std::string> m = metrics_of(file.path);
        EXPECT_EQ(m["chunks"], "0");
        EXPECT_EQ(m["pages"], "0");
        EXPECT_EQ(m["field_points"], "0");
        EXPECT_EQ(m["compressed_bytes"], "0");
        EXPECT_EQ(m["compression_ratio"], "\\N");
        EXPECT_EQ(m["file_bytes_per_field_point"], "\\N");
        EXPECT_EQ(m["chunk_bytes_min"], "\\N");
        EXPECT_EQ(m["chunk_bytes_median"], "\\N");
        EXPECT_EQ(m["page_bytes_max"], "\\N");
        EXPECT_EQ(to_u64(m["data_bytes"]) + to_u64(m["metadata_bytes"]) +
                      to_u64(m["framing_bytes"]),
                  to_u64(m["file_bytes"]));

        RunResult text = run({"analyze", file.path});
        ASSERT_EQ(text.code, 0) << text.err;
        EXPECT_EQ(text.out.find("0.00"), std::string::npos) << text.out;
        EXPECT_NE(text.out.find("n/a"), std::string::npos) << text.out;

        RunResult json = run({"analyze", "-f", "ndjson", file.path});
        EXPECT_NE(
            json.out.find("\"metric\":\"compression_ratio\",\"value\":null"),
            std::string::npos)
            << json.out;

        EXPECT_TRUE(analyze_csv(file.path, "column").rows.empty());
    }
}

TEST(AnalyzeSafety, InputBytesAreNeverModified) {
    TempFile tree(write_tree_file(1000));
    TableFile table_file = write_table_file(500);
    TempFile table(table_file.path);
    ASSERT_FALSE(tree.path.empty());
    ASSERT_FALSE(table.path.empty());
    for (int i = 0; i < 2; ++i) {
        const std::string& path = i == 0 ? tree.path : table.path;
        const std::string before = read_bytes(path);
        EXPECT_EQ(run({"analyze", path}).code, 0);
        EXPECT_EQ(run({"analyze", "--by", "column", "-f", "csv", path}).code,
                  0);
        EXPECT_EQ(read_bytes(path), before);
    }
}

TEST(AnalyzeCorruptInput, TruncatedFileExitsTwoWithoutSummary) {
    TempFile source(write_tree_file(1000));
    ASSERT_FALSE(source.path.empty());
    const std::string bytes = read_bytes(source.path);
    const size_t cuts[] = {bytes.size() - 1,
                           bytes.size() - 20,
                           bytes.size() * 9 / 10,
                           bytes.size() / 2,
                           40,
                           5};
    for (size_t k = 0; k < sizeof(cuts) / sizeof(cuts[0]); ++k) {
        TempFile cut(tsfile_cli_test::unique_temp_path("tsfile_cli_analyze_cut",
                                                       ".tsfile"));
        write_bytes(cut.path, bytes.substr(0, cuts[k]));
        for (int by = 0; by < 2; ++by) {
            std::vector<std::string> args = {"analyze"};
            if (by == 1) {
                args.push_back("--by");
                args.push_back("column");
            }
            args.push_back(cut.path);
            RunResult result = run(args);
            EXPECT_EQ(result.code, 2) << "cut at " << cuts[k];
            EXPECT_TRUE(result.out.empty()) << result.out;
            EXPECT_FALSE(result.err.empty());
            EXPECT_EQ(result.err.find("Usage:"), std::string::npos);
        }
    }
}

TEST(AnalyzeCorruptInput, DamagedDataAreaWithIntactFooterExitsTwo) {
    TempFile source(write_tree_file(1000));
    ASSERT_FALSE(source.path.empty());
    const std::string bytes = read_bytes(source.path);
    int64_t first_chunk = -1;
    int64_t first_one_page_header = -1;
    int64_t first_size_byte = -1;
    {
        tsfile_cli::SketchLayout layout;
        ASSERT_EQ(layout.load_file(source.path), common::E_OK);
        ASSERT_EQ(layout.scan_data_area(), common::E_OK);
        for (size_t g = 0; g < layout.groups_.size(); ++g) {
            for (size_t c = 0; c < layout.groups_[g].chunks.size(); ++c) {
                const tsfile_cli::ChunkSketch& chunk =
                    layout.groups_[g].chunks[c];
                if (first_chunk < 0) {
                    first_chunk = chunk.offset;
                    // The data size var-int follows the type byte and the
                    // short name, which has a one-byte length prefix.
                    first_size_byte =
                        chunk.offset + 2 +
                        static_cast<int64_t>(
                            chunk.header.measurement_name_.size());
                }
                if (first_one_page_header < 0 && chunk.pages.size() == 1 &&
                    chunk.pages[0].uncompressed_size != 0) {
                    first_one_page_header = chunk.pages[0].header_offset;
                }
            }
        }
    }
    ASSERT_GE(first_chunk, 0);
    ASSERT_GE(first_one_page_header, 0);

    struct Damage {
        int64_t offset;
        char value;
        const char* what;
    };
    const Damage damages[] = {
        {first_chunk, 0x7F, "unknown marker"},
        // A zero uncompressed size turns the only page of the chunk into an
        // empty page and leaves unread bytes in the chunk.
        {first_one_page_header, 0x00, "page does not fill its chunk"},
        // A different data size makes the chunk end inside its neighbour.
        {first_size_byte, 0x7E, "wrong chunk data size"},
    };
    for (size_t k = 0; k < sizeof(damages) / sizeof(damages[0]); ++k) {
        std::string damaged = bytes;
        damaged[static_cast<size_t>(damages[k].offset)] = damages[k].value;
        TempFile file(tsfile_cli_test::unique_temp_path(
            "tsfile_cli_analyze_damaged", ".tsfile"));
        write_bytes(file.path, damaged);
        RunResult result = run({"analyze", file.path});
        EXPECT_EQ(result.code, 2) << damages[k].what << "\n" << result.out;
        EXPECT_TRUE(result.out.empty()) << damages[k].what << result.out;
        EXPECT_NE(result.err.find("cannot analyze"), std::string::npos)
            << damages[k].what << ": " << result.err;
    }
}

TEST(AnalyzeCorruptInput, DamagedHeaderBytesNeverCrashOrPrintPartialOutput) {
    TempFile source(write_tree_file(1000));
    ASSERT_FALSE(source.path.empty());
    const std::string bytes = read_bytes(source.path);
    std::vector<int64_t> offsets;
    {
        tsfile_cli::SketchLayout layout;
        ASSERT_EQ(layout.load_file(source.path), common::E_OK);
        ASSERT_EQ(layout.scan_data_area(), common::E_OK);
        for (size_t g = 0; g < layout.groups_.size(); ++g) {
            const tsfile_cli::ChunkGroupSketch& group = layout.groups_[g];
            for (int64_t o = group.offset;
                 o < group.offset + 1 + group.device_id_size; ++o) {
                offsets.push_back(o);
            }
            for (size_t c = 0; c < group.chunks.size(); ++c) {
                const tsfile_cli::ChunkSketch& chunk = group.chunks[c];
                for (int64_t o = chunk.offset;
                     o < chunk.offset + chunk.header_size; ++o) {
                    offsets.push_back(o);
                }
                for (size_t p = 0; p < chunk.pages.size(); ++p) {
                    for (int64_t o = chunk.pages[p].header_offset;
                         o < chunk.pages[p].data_offset; ++o) {
                        offsets.push_back(o);
                    }
                }
            }
        }
    }
    ASSERT_GT(offsets.size(), 100u);
    TempFile file(tsfile_cli_test::unique_temp_path("tsfile_cli_analyze_flip",
                                                    ".tsfile"));
    const char values[] = {0x00, static_cast<char>(0xFF), 0x05};
    size_t failures = 0;
    for (size_t i = 0; i < offsets.size(); ++i) {
        for (size_t v = 0; v < sizeof(values); ++v) {
            std::string damaged = bytes;
            damaged[static_cast<size_t>(offsets[i])] = values[v];
            if (damaged == bytes) {
                continue;
            }
            write_bytes(file.path, damaged);
            RunResult result = run({"analyze", file.path});
            // Either the damage is invisible to a header walk, or the file is
            // rejected without any partial output.
            ASSERT_TRUE(result.code == 0 || result.code == 2)
                << "offset " << offsets[i] << " value " << int(values[v])
                << " code " << result.code;
            if (result.code == 2) {
                ++failures;
                EXPECT_TRUE(result.out.empty());
                EXPECT_FALSE(result.err.empty());
            }
        }
    }
    EXPECT_GT(failures, 0u);
}

TEST(AnalyzeLayoutApi, MissingIndexEntryLeavesPointCountUnresolved) {
    TableFile table = write_table_file(500);
    TempFile file(table.path);
    TempFile other(tsfile_cli_test::write_empty_table_fixture());
    ASSERT_FALSE(file.path.empty());

    tsfile_cli::AnalyzeLayout layout;
    ASSERT_EQ(layout.walk(file.path, true), common::E_OK) << layout.error();
    // Resolve against an index that does not know these chunks.
    storage::TsFileReader reader;
    ASSERT_EQ(reader.open(other.path), common::E_OK);
    ASSERT_EQ(layout.resolve_single_page_counts(reader), common::E_OK);
    reader.close();
    uint64_t unresolved = 0;
    for (std::map<tsfile_cli::AnalyzeKey,
                  tsfile_cli::AnalyzeTotals>::const_iterator it =
             layout.report().columns.begin();
         it != layout.report().columns.end(); ++it) {
        unresolved += it->second.unresolved_chunks;
    }
    EXPECT_GT(unresolved, 0u);

    // With the real index nothing stays unresolved.
    tsfile_cli::AnalyzeLayout resolved;
    ASSERT_EQ(resolved.walk(file.path, true), common::E_OK);
    storage::TsFileReader real;
    ASSERT_EQ(real.open(file.path), common::E_OK);
    ASSERT_EQ(resolved.resolve_single_page_counts(real), common::E_OK);
    real.close();
    for (std::map<tsfile_cli::AnalyzeKey,
                  tsfile_cli::AnalyzeTotals>::const_iterator it =
             resolved.report().columns.begin();
         it != resolved.report().columns.end(); ++it) {
        EXPECT_EQ(it->second.unresolved_chunks, 0u);
    }
}

TEST(AnalyzeArgs, RejectsUnsupportedFlagsAndDocumentsFormulasInHelp) {
    TempFile file(write_tree_file(1000));
    ASSERT_FALSE(file.path.empty());
    const std::vector<std::vector<std::string>> bad = {
        {"analyze", "--by", "bogus", file.path},
        {"analyze", "--by", "column", "--by", "type", file.path},
        {"analyze", "--by"},
        {"stats", "--by", "column", file.path},
        {"sketch", "--by", "column", file.path},
        {"ls", "--by", "type", file.path},
        {"analyze", "-d", "root.d1", file.path},
        {"analyze", "-t", "t1", file.path},
        {"analyze", "-m", "s_a", file.path},
        {"analyze", "-n", "3", file.path},
        {"analyze", "--start", "1", file.path},
        {"analyze", "-o", "x.out", file.path},
        {"analyze", "--no-header", file.path},
        {"analyze", "--encoding", "INT64", "PLAIN", file.path},
        {"analyze", "--compression", "INT64", "LZ4", file.path}};
    for (size_t i = 0; i < bad.size(); ++i) {
        RunResult result = run(bad[i]);
        EXPECT_EQ(result.code, 1) << i << ": " << result.err;
        EXPECT_TRUE(result.out.empty()) << result.out;
        EXPECT_FALSE(result.err.empty());
    }
    EXPECT_EQ(run({"analyze"}).code, 1);
    RunResult absent = run({"analyze", file.path + ".missing"});
    EXPECT_EQ(absent.code, 2);
    EXPECT_TRUE(absent.out.empty());

    RunResult help = run({"analyze", "--help"});
    EXPECT_EQ(help.code, 0);
    EXPECT_TRUE(help.err.empty());
    const char* needles[] = {
        "Usage: tsfile-cli analyze",
        "Result fields:",
        "Formulas:",
        "compression_ratio = uncompressed_bytes / compressed_bytes",
        "payload_pct = 100 * group compressed_bytes",
        "file_bytes = data_bytes + metadata_bytes + framing_bytes",
        "file_bytes_per_field_point = file_bytes / field_points",
        "lower middle",
        "--by column|type|encoding|compression",
        "Examples:"};
    for (size_t i = 0; i < sizeof(needles) / sizeof(needles[0]); ++i) {
        EXPECT_NE(help.out.find(needles[i]), std::string::npos) << needles[i];
    }
}

TEST(AnalyzeCompatibility, SketchAndStatsOutputAreUnchangedByAnalyze) {
    TempFile file(write_tree_file(1000));
    ASSERT_FALSE(file.path.empty());
    const RunResult sketch_before = run({"sketch", file.path});
    const RunResult stats_before = run({"stats", "-f", "csv", file.path});
    ASSERT_EQ(sketch_before.code, 0);
    ASSERT_EQ(stats_before.code, 0);
    EXPECT_EQ(run({"analyze", file.path}).code, 0);
    EXPECT_EQ(run({"sketch", file.path}).out, sketch_before.out);
    EXPECT_EQ(run({"stats", "-f", "csv", file.path}).out, stats_before.out);
    // sketch still refuses --format and keeps its own contract.
    EXPECT_EQ(run({"sketch", "-f", "csv", file.path}).code, 1);
}

// ---------------------------------------------------------------------------
// Single-page chunks: where the point count comes from.
// ---------------------------------------------------------------------------

namespace {

struct SeriesShape {
    uint32_t chunk_count = 0;
    bool all_chunks_have_statistic = true;
    bool no_chunk_has_statistic = true;
    int64_t series_count = -1;
};

void note_chunks(storage::TimeseriesIndex* index, SeriesShape* shape) {
    common::SimpleList<storage::ChunkMeta*>* list =
        index->get_chunk_meta_list();
    shape->chunk_count = list->size();
    for (common::SimpleList<storage::ChunkMeta*>::Iterator it = list->begin();
         it != list->end(); it++) {
        const bool has = it.get()->statistic_ != nullptr;
        shape->all_chunks_have_statistic &= has;
        shape->no_chunk_has_statistic &= !has;
    }
    if (index->get_statistic() != nullptr) {
        shape->series_count = index->get_statistic()->get_count();
    }
}

// How the index stores the chunks of every series of the file, keyed by
// "device|measurement" and "device|time" for the shared time of an aligned
// device.
std::map<std::string, SeriesShape> index_shapes(const std::string& path) {
    std::map<std::string, SeriesShape> shapes;
    storage::TsFileReader reader;
    EXPECT_EQ(reader.open(path), common::E_OK);
    storage::DeviceTimeseriesMetadataMap metadata;
    EXPECT_EQ(reader.get_timeseries_metadata(metadata), common::E_OK);
    for (storage::DeviceTimeseriesMetadataMap::iterator device =
             metadata.begin();
         device != metadata.end(); ++device) {
        const std::string name = device->first->get_device_name();
        for (size_t i = 0; i < device->second.size(); ++i) {
            storage::ITimeseriesIndex* series = device->second[i].get();
            if (storage::AlignedTimeseriesIndex* aligned =
                    dynamic_cast<storage::AlignedTimeseriesIndex*>(series)) {
                note_chunks(aligned->time_ts_idx_, &shapes[name + "|time"]);
                note_chunks(
                    aligned->value_ts_idx_,
                    &shapes[name + "|" +
                            series->get_measurement_name().to_std_string()]);
            } else if (storage::TimeseriesIndex* plain =
                           dynamic_cast<storage::TimeseriesIndex*>(series)) {
                note_chunks(
                    plain,
                    &shapes[name + "|" +
                            series->get_measurement_name().to_std_string()]);
            }
        }
    }
    reader.close();
    return shapes;
}

// Four devices whose chunks all hold exactly one page:
//   root.solo   non-aligned, one chunk of five points
//   root.pair   non-aligned, two chunks of seven and three points
//   root.alone  aligned, one chunk per column (4 timestamps, v has a null)
//   root.apair  aligned, two chunks per column (6 and 2 timestamps)
std::string write_single_page_file() {
    storage::libtsfile_init();
    const std::string path =
        tsfile_cli_test::unique_temp_path("tsfile_cli_analyze_one", ".tsfile");
    storage::TsFileWriter writer;
    if (writer.open(path, open_flags(), 0666) != common::E_OK) {
        return std::string();
    }
    const std::vector<Spec> plain = {
        {"s", common::INT64, common::PLAIN, common::UNCOMPRESSED}};
    const std::vector<Spec> aligned = {
        {"v", common::INT32, common::PLAIN, common::UNCOMPRESSED}};
    if (writer.register_timeseries("root.solo", new_schemas(plain)) !=
            common::E_OK ||
        writer.register_timeseries("root.pair", new_schemas(plain)) !=
            common::E_OK ||
        writer.register_aligned_timeseries(
            "root.alone", new_schemas(aligned)) != common::E_OK ||
        writer.register_aligned_timeseries(
            "root.apair", new_schemas(aligned)) != common::E_OK) {
        return std::string();
    }
    struct Batch {
        const char* device;
        bool is_aligned;
        int rows;
        int skip_every;  // 0 for none
    };
    const Batch first[] = {{"root.solo", false, 5, 0},
                           {"root.pair", false, 7, 0},
                           {"root.alone", true, 4, 3},
                           {"root.apair", true, 6, 0}};
    const Batch second[] = {{"root.pair", false, 3, 0},
                            {"root.apair", true, 2, 0}};
    int64_t base = 0;
    for (int round = 0; round < 2; ++round) {
        const Batch* batches = round == 0 ? first : second;
        const size_t count = round == 0 ? 4 : 2;
        for (size_t b = 0; b < count; ++b) {
            const Batch& batch = batches[b];
            storage::Tablet tablet(
                batch.device,
                tablet_schemas(batch.is_aligned ? aligned : plain), batch.rows);
            for (int i = 0; i < batch.rows; ++i) {
                tablet.add_timestamp(i, base + i);
                if (batch.skip_every == 0 || i % batch.skip_every != 1) {
                    if (batch.is_aligned) {
                        tablet.add_value(i, 0u, static_cast<int32_t>(i));
                    } else {
                        tablet.add_value(i, 0u, static_cast<int64_t>(i));
                    }
                }
            }
            const int ret = batch.is_aligned
                                ? writer.write_tablet_aligned(tablet)
                                : writer.write_tablet(tablet);
            if (ret != common::E_OK) {
                return std::string();
            }
        }
        base += 100;
        if (writer.flush() != common::E_OK) {
            return std::string();
        }
    }
    if (writer.close() != common::E_OK) {
        return std::string();
    }
    return path;
}

}  // namespace

TEST(AnalyzeSinglePageChunks, UseChunkStatisticsOrFallBackToSeriesStatistics) {
    TempFile file(write_single_page_file());
    ASSERT_FALSE(file.path.empty());

    // The fixture must really contain both index layouts: a series with one
    // chunk keeps its statistics only at series level, a series with several
    // chunks keeps them on every chunk.
    std::map<std::string, SeriesShape> shapes = index_shapes(file.path);
    ASSERT_EQ(shapes.count("root.solo|s"), 1u);
    EXPECT_EQ(shapes["root.solo|s"].chunk_count, 1u);
    EXPECT_TRUE(shapes["root.solo|s"].no_chunk_has_statistic);
    EXPECT_EQ(shapes["root.solo|s"].series_count, 5);
    EXPECT_EQ(shapes["root.pair|s"].chunk_count, 2u);
    EXPECT_TRUE(shapes["root.pair|s"].all_chunks_have_statistic);
    EXPECT_EQ(shapes["root.alone|time"].chunk_count, 1u);
    EXPECT_TRUE(shapes["root.alone|time"].no_chunk_has_statistic);
    EXPECT_EQ(shapes["root.alone|v"].chunk_count, 1u);
    EXPECT_TRUE(shapes["root.alone|v"].no_chunk_has_statistic);
    EXPECT_EQ(shapes["root.apair|time"].chunk_count, 2u);
    EXPECT_TRUE(shapes["root.apair|time"].all_chunks_have_statistic);
    EXPECT_EQ(shapes["root.apair|v"].chunk_count, 2u);
    EXPECT_TRUE(shapes["root.apair|v"].all_chunks_have_statistic);

    // Every chunk is a single-page chunk, so no page header holds statistics
    // and every point count comes from the index.
    const SketchFacts facts = sketch_facts(file.path, "");
    EXPECT_EQ(facts.multi_page_chunks, 0u);
    EXPECT_EQ(facts.one_page_chunks, 9u);

    Grid grid = analyze_csv(file.path, "column");
    std::map<std::string, std::string> points;
    for (size_t i = 0; i < grid.rows.size(); ++i) {
        points[grid.cell(i, "object") + "|" + grid.cell(i, "column")] =
            grid.cell(i, "points");
    }
    EXPECT_EQ(points["root.solo|s"], "5");
    EXPECT_EQ(points["root.pair|s"], "10");
    EXPECT_EQ(points["root.alone|v"], "3");     // row 1 is null
    EXPECT_EQ(points["root.alone|time"], "4");  // series statistics
    EXPECT_EQ(points["root.apair|v"], "8");
    EXPECT_EQ(points["root.apair|time"], "8");  // chunk statistics, summed

    std::map<std::string, std::string> m = metrics_of(file.path);
    EXPECT_EQ(m["field_points"], "26");  // 5 + 10 + 3 + 8, time excluded
    EXPECT_NE(m["file_bytes_per_field_point"], "\\N");
}

// ---------------------------------------------------------------------------
// Page headers larger than the initial read window.
// ---------------------------------------------------------------------------

namespace {

std::string long_value(int row, size_t length) {
    std::string value(length, static_cast<char>('a' + row % 26));
    return value + std::to_string(row);
}

// Tree file whose STRING and TEXT statistics make page headers far larger than
// the 4 KiB read window:
//   root.text   non-aligned, s_str STRING and s_txt TEXT
//   root.atext  aligned, a_str STRING
// 30 rows per series in pages of ten points give three-page chunks, and five
// more rows after a flush give single-page chunks.
std::string write_long_statistics_file(size_t value_length) {
    storage::libtsfile_init();
    PagePointLimit limit(10);
    const std::string path =
        tsfile_cli_test::unique_temp_path("tsfile_cli_analyze_long", ".tsfile");
    storage::TsFileWriter writer;
    if (writer.open(path, open_flags(), 0666) != common::E_OK) {
        return std::string();
    }
    const std::vector<Spec> plain = {
        {"s_str", common::STRING, common::PLAIN, common::UNCOMPRESSED},
        {"s_txt", common::TEXT, common::PLAIN, common::LZ4}};
    const std::vector<Spec> aligned = {
        {"a_str", common::STRING, common::PLAIN, common::UNCOMPRESSED}};
    if (writer.register_timeseries("root.text", new_schemas(plain)) !=
            common::E_OK ||
        writer.register_aligned_timeseries(
            "root.atext", new_schemas(aligned)) != common::E_OK) {
        return std::string();
    }
    const int batches[] = {30, 5};
    int row_base = 0;
    for (int b = 0; b < 2; ++b) {
        const int rows = batches[b];
        storage::Tablet t1("root.text", tablet_schemas(plain), rows);
        storage::Tablet t2("root.atext", tablet_schemas(aligned), rows);
        for (int i = 0; i < rows; ++i) {
            const std::string value = long_value(row_base + i, value_length);
            t1.add_timestamp(i, row_base + i);
            t1.add_value(i, 0u, value.c_str());
            t1.add_value(i, 1u, value.c_str());
            t2.add_timestamp(i, row_base + i);
            t2.add_value(i, 0u, value.c_str());
        }
        if (writer.write_tablet(t1) != common::E_OK ||
            writer.write_tablet_aligned(t2) != common::E_OK ||
            writer.flush() != common::E_OK) {
            return std::string();
        }
        row_base += rows;
    }
    if (writer.close() != common::E_OK) {
        return std::string();
    }
    return path;
}

struct HeaderFacts {
    uint64_t largest_page_header = 0;
    int64_t largest_header_offset = -1;
    int64_t str_chunk_offset = -1;  // first multi-page chunk of s_str
    int64_t str_size_byte = -1;     // offset of its data size var-int
    uint32_t str_data_size = 0;
    int64_t str_first_header_offset = -1;
    uint64_t str_first_header_length = 0;
};

HeaderFacts header_facts(const std::string& path) {
    HeaderFacts facts;
    tsfile_cli::SketchLayout layout;
    EXPECT_EQ(layout.load_file(path), common::E_OK);
    EXPECT_EQ(layout.scan_data_area(), common::E_OK);
    for (size_t g = 0; g < layout.groups_.size(); ++g) {
        for (size_t c = 0; c < layout.groups_[g].chunks.size(); ++c) {
            const tsfile_cli::ChunkSketch& chunk = layout.groups_[g].chunks[c];
            for (size_t p = 0; p < chunk.pages.size(); ++p) {
                const uint64_t length = static_cast<uint64_t>(
                    chunk.pages[p].data_offset - chunk.pages[p].header_offset);
                if (length > facts.largest_page_header) {
                    facts.largest_page_header = length;
                    facts.largest_header_offset = chunk.pages[p].header_offset;
                }
            }
            if (facts.str_chunk_offset < 0 &&
                chunk.header.measurement_name_ == "s_str" &&
                chunk.pages.size() > 1) {
                facts.str_chunk_offset = chunk.offset;
                // marker, one-byte name length, name, then the data size.
                facts.str_size_byte =
                    chunk.offset + 2 +
                    static_cast<int64_t>(chunk.header.measurement_name_.size());
                facts.str_data_size = chunk.header.data_size_;
                facts.str_first_header_offset = chunk.pages[0].header_offset;
                facts.str_first_header_length = static_cast<uint64_t>(
                    chunk.pages[0].data_offset - chunk.pages[0].header_offset);
            }
        }
    }
    return facts;
}

size_t var_uint_width(const std::string& bytes, int64_t offset) {
    size_t width = 1;
    while ((static_cast<unsigned char>(
                bytes[static_cast<size_t>(offset) + width - 1]) &
            0x80) != 0) {
        ++width;
    }
    return width;
}

std::string encode_var_uint(uint32_t value) {
    std::string out;
    while (value >= 0x80) {
        out.push_back(static_cast<char>((value & 0x7F) | 0x80));
        value >>= 7;
    }
    out.push_back(static_cast<char>(value));
    return out;
}

}  // namespace

TEST(AnalyzeLongPageHeaders, HeadersAboveTheReadWindowAreWalkedAndReconcile) {
    TempFile file(write_long_statistics_file(6000));
    ASSERT_FALSE(file.path.empty());
    const HeaderFacts header = header_facts(file.path);
    // STRING statistics hold four values, so these headers span several
    // multiples of the 4 KiB window and need the probe to grow repeatedly.
    EXPECT_GT(header.largest_page_header, 16u * 1024u);
    ASSERT_GE(header.str_chunk_offset, 0);

    const SketchFacts facts = sketch_facts(file.path, "");
    EXPECT_GT(facts.one_page_chunks, 0u);
    EXPECT_GT(facts.multi_page_chunks, 0u);

    std::map<std::string, std::string> m = metrics_of(file.path);
    EXPECT_EQ(to_u64(m["data_bytes"]) + to_u64(m["metadata_bytes"]) +
                  to_u64(m["framing_bytes"]),
              to_u64(m["file_bytes"]));
    EXPECT_EQ(to_u64(m["data_bytes"]),
              static_cast<uint64_t>(facts.separator) - 7);
    uint64_t pages = 0, compressed = 0, uncompressed = 0;
    for (std::map<std::string, SketchFacts::Column>::const_iterator it =
             facts.by_column.begin();
         it != facts.by_column.end(); ++it) {
        pages += it->second.pages;
        compressed += it->second.compressed;
        uncompressed += it->second.uncompressed;
    }
    EXPECT_EQ(to_u64(m["pages"]), pages);
    EXPECT_EQ(to_u64(m["compressed_bytes"]), compressed);
    EXPECT_EQ(to_u64(m["uncompressed_bytes"]), uncompressed);
    // The page size distribution uses the real header length.
    EXPECT_EQ(
        to_u64(m["page_bytes_max"]),
        *std::max_element(facts.page_sizes.begin(), facts.page_sizes.end()));
    EXPECT_EQ(to_u64(m["page_bytes_median"]), lower_median(facts.page_sizes));
    // 35 values in each of the three columns.
    EXPECT_EQ(m["field_points"], "105");

    Grid grid = analyze_csv(file.path, "column");
    std::map<std::string, std::string> points;
    for (size_t i = 0; i < grid.rows.size(); ++i) {
        points[grid.cell(i, "object") + "|" + grid.cell(i, "column")] =
            grid.cell(i, "points");
    }
    EXPECT_EQ(points["root.text|s_str"], "35");
    EXPECT_EQ(points["root.text|s_txt"], "35");
    EXPECT_EQ(points["root.atext|a_str"], "35");
    EXPECT_EQ(points["root.atext|time"], "35");
}

TEST(AnalyzeLongPageHeaders, HeaderOfATableStringFieldAboveTheWindowIsWalked) {
    storage::libtsfile_init();
    PagePointLimit limit(10);
    TempFile file(tsfile_cli_test::unique_temp_path("tsfile_cli_analyze_longt",
                                                    ".tsfile"));
    {
        storage::WriteFile out;
        ASSERT_EQ(out.create(file.path, open_flags(), 0666), common::E_OK);
        storage::TableSchema schema(
            "notes",
            {common::ColumnSchema("site", common::STRING, common::UNCOMPRESSED,
                                  common::PLAIN, common::ColumnCategory::TAG),
             common::ColumnSchema("body", common::STRING, common::UNCOMPRESSED,
                                  common::PLAIN,
                                  common::ColumnCategory::FIELD)});
        storage::TsFileTableWriter writer(&out, &schema);
        storage::Tablet tablet(
            "notes", {"site", "body"}, {common::STRING, common::STRING},
            {common::ColumnCategory::TAG, common::ColumnCategory::FIELD}, 25);
        for (int i = 0; i < 25; ++i) {
            const std::string value = long_value(i, 5000);
            tablet.add_timestamp(i, i);
            tablet.add_value(i, "site", "A");
            tablet.add_value(i, "body", value.c_str());
        }
        ASSERT_EQ(writer.write_table(tablet), common::E_OK);
        ASSERT_EQ(writer.flush(), common::E_OK);
        ASSERT_EQ(writer.close(), common::E_OK);
    }
    const HeaderFacts header = header_facts(file.path);
    EXPECT_GT(header.largest_page_header, 16u * 1024u);
    const SketchFacts facts = sketch_facts(file.path, "notes");
    std::map<std::string, std::string> m = metrics_of(file.path);
    EXPECT_EQ(to_u64(m["pages"]), facts.page_sizes.size());
    EXPECT_EQ(to_u64(m["data_bytes"]),
              static_cast<uint64_t>(facts.separator) - 7);
    EXPECT_EQ(m["field_points"], "25");
}

TEST(AnalyzeLongPageHeaders, HeaderCutByItsChunkExitsTwoWithoutSummary) {
    TempFile source(write_long_statistics_file(6000));
    ASSERT_FALSE(source.path.empty());
    const std::string bytes = read_bytes(source.path);
    const HeaderFacts header = header_facts(source.path);
    ASSERT_GE(header.str_chunk_offset, 0);
    const size_t width = var_uint_width(bytes, header.str_size_byte);
    ASSERT_GE(width, 3u);  // the chunk spans several 6 KB values

    // Shrink the declared data size, keeping its encoded width, so that the
    // chunk ends inside the first page header: the header cannot be completed
    // within its chunk.
    const uint64_t header_length = header.str_first_header_length;
    ASSERT_GT(header_length, 16400u);
    std::vector<uint32_t> sizes;
    sizes.push_back(16384);
    sizes.push_back(16385);
    sizes.push_back(static_cast<uint32_t>(header_length / 2 + 8192));
    sizes.push_back(static_cast<uint32_t>(header_length - 1));
    for (size_t k = 0; k < sizes.size(); ++k) {
        ASSERT_EQ(encode_var_uint(sizes[k]).size(), width) << sizes[k];
        ASSERT_LT(sizes[k], header.str_data_size);
        std::string damaged = bytes;
        damaged.replace(static_cast<size_t>(header.str_size_byte), width,
                        encode_var_uint(sizes[k]));
        TempFile file(tsfile_cli_test::unique_temp_path(
            "tsfile_cli_analyze_cutheader", ".tsfile"));
        write_bytes(file.path, damaged);
        for (int by = 0; by < 2; ++by) {
            std::vector<std::string> args = {"analyze"};
            if (by == 1) {
                args.push_back("--by");
                args.push_back("column");
            }
            args.push_back(file.path);
            RunResult result = run(args);
            EXPECT_EQ(result.code, 2) << "data size " << sizes[k];
            EXPECT_TRUE(result.out.empty()) << result.out;
            EXPECT_NE(result.err.find("invalid page header"), std::string::npos)
                << result.err;
        }
    }

    // The file itself ends inside the long header: the footer is gone too.
    const size_t cut = static_cast<size_t>(header.str_first_header_offset) +
                       static_cast<size_t>(header_length / 2);
    TempFile truncated(tsfile_cli_test::unique_temp_path(
        "tsfile_cli_analyze_cutfile", ".tsfile"));
    write_bytes(truncated.path, bytes.substr(0, cut));
    RunResult result = run({"analyze", truncated.path});
    EXPECT_EQ(result.code, 2);
    EXPECT_TRUE(result.out.empty()) << result.out;
    EXPECT_FALSE(result.err.empty());
}

TEST(AnalyzeLongPageHeaders, LongNamesGrowChunkAndGroupHeaderProbes) {
    storage::libtsfile_init();
    TempFile file(tsfile_cli_test::unique_temp_path("tsfile_cli_analyze_names",
                                                    ".tsfile"));
    const std::string device = "root." + std::string(600, 'd');
    const std::string measurement = std::string(700, 'm');
    {
        storage::TsFileWriter writer;
        ASSERT_EQ(writer.open(file.path, open_flags(), 0666), common::E_OK);
        const std::vector<Spec> specs = {
            {measurement, common::INT32, common::PLAIN, common::UNCOMPRESSED}};
        ASSERT_EQ(writer.register_timeseries(device, new_schemas(specs)),
                  common::E_OK);
        storage::Tablet tablet(device, tablet_schemas(specs), 5);
        for (int i = 0; i < 5; ++i) {
            tablet.add_timestamp(i, i);
            tablet.add_value(i, 0u, static_cast<int32_t>(i));
        }
        ASSERT_EQ(writer.write_tablet(tablet), common::E_OK);
        ASSERT_EQ(writer.flush(), common::E_OK);
        ASSERT_EQ(writer.close(), common::E_OK);
    }
    Grid grid = analyze_csv(file.path, "column");
    ASSERT_EQ(grid.rows.size(), 1u);
    EXPECT_EQ(grid.cell(0, "object"), device);
    EXPECT_EQ(grid.cell(0, "column"), measurement);
    EXPECT_EQ(grid.cell(0, "points"), "5");
}

// ---------------------------------------------------------------------------
// A value chunk that is only a chunk header.
// ---------------------------------------------------------------------------

TEST(AnalyzeEmptyChunk, HeaderOnlyChunkIsOneChunkAndZeroPages) {
    storage::libtsfile_init();
    TempFile file(
        tsfile_cli_test::unique_temp_path("tsfile_cli_analyze_hdr", ".tsfile"));
    {
        storage::TsFileWriter writer;
        ASSERT_EQ(writer.open(file.path, open_flags(), 0666), common::E_OK);
        const std::vector<Spec> specs = {
            {"q", common::INT64, common::PLAIN, common::UNCOMPRESSED},
            {"p", common::INT32, common::PLAIN, common::UNCOMPRESSED}};
        ASSERT_EQ(
            writer.register_aligned_timeseries("root.e", new_schemas(specs)),
            common::E_OK);
        storage::Tablet tablet("root.e", tablet_schemas(specs), 6);
        for (int i = 0; i < 6; ++i) {
            tablet.add_timestamp(i, i);
            tablet.add_value(i, 0u, static_cast<int64_t>(i));
        }
        ASSERT_EQ(writer.write_tablet_aligned(tablet), common::E_OK);
        ASSERT_EQ(writer.flush(), common::E_OK);
        ASSERT_EQ(writer.close(), common::E_OK);
    }
    const std::string bytes = read_bytes(file.path);
    int64_t size_byte = -1;
    {
        tsfile_cli::SketchLayout layout;
        ASSERT_EQ(layout.load_file(file.path), common::E_OK);
        ASSERT_EQ(layout.scan_data_area(), common::E_OK);
        for (size_t g = 0; g < layout.groups_.size(); ++g) {
            for (size_t c = 0; c < layout.groups_[g].chunks.size(); ++c) {
                const tsfile_cli::ChunkSketch& chunk =
                    layout.groups_[g].chunks[c];
                if (chunk.header.measurement_name_ == "p") {
                    // The all-null column is written as one empty page.
                    ASSERT_EQ(chunk.pages.size(), 1u);
                    ASSERT_EQ(chunk.pages[0].uncompressed_size, 0u);
                    ASSERT_EQ(chunk.header.data_size_, 1u);
                    size_byte = chunk.offset + 2 + 1;
                }
            }
        }
    }
    ASSERT_GE(size_byte, 0);
    // Layout: data size 0x01, data type, compression, encoding, empty page
    // 0x00. Rewrite it as a data size of zero spelled with two var-int bytes
    // (0x80 0x00), followed by the same three codec bytes, with no page. The
    // chunk keeps its length, so every offset in the file stays valid.
    ASSERT_EQ(bytes[static_cast<size_t>(size_byte)], '\x01');
    ASSERT_EQ(bytes[static_cast<size_t>(size_byte) + 4], '\x00');
    std::string patched = bytes;
    patched[static_cast<size_t>(size_byte)] = '\x80';
    patched[static_cast<size_t>(size_byte) + 1] = '\x00';
    patched.replace(static_cast<size_t>(size_byte) + 2, 3,
                    bytes.substr(static_cast<size_t>(size_byte) + 1, 3));
    TempFile empty(tsfile_cli_test::unique_temp_path("tsfile_cli_analyze_hdr2",
                                                     ".tsfile"));
    write_bytes(empty.path, patched);

    std::map<std::string, std::string> before = metrics_of(file.path);
    std::map<std::string, std::string> after = metrics_of(empty.path);
    EXPECT_EQ(after["chunks"], before["chunks"]);
    EXPECT_EQ(to_u64(after["pages"]) + 1, to_u64(before["pages"]));
    EXPECT_EQ(after["data_bytes"], before["data_bytes"]);
    EXPECT_EQ(after["compressed_bytes"], before["compressed_bytes"]);
    EXPECT_EQ(after["chunk_bytes_min"], before["chunk_bytes_min"]);
    EXPECT_EQ(after["chunk_bytes_max"], before["chunk_bytes_max"]);
    EXPECT_EQ(after["field_points"], before["field_points"]);
    // The empty page was the only one-byte page; its header is gone.
    EXPECT_EQ(before["page_bytes_min"], "1");
    EXPECT_GT(to_u64(after["page_bytes_min"]), 1u);

    Grid grid = analyze_csv(empty.path, "column");
    bool found = false;
    for (size_t i = 0; i < grid.rows.size(); ++i) {
        if (grid.cell(i, "column") == "p") {
            found = true;
            EXPECT_EQ(grid.cell(i, "chunks"), "1");
            EXPECT_EQ(grid.cell(i, "pages"), "0");
            EXPECT_EQ(grid.cell(i, "points"), "0");
            EXPECT_EQ(grid.cell(i, "compressed_bytes"), "0");
            EXPECT_EQ(grid.cell(i, "compression_ratio"), "\\N");
        }
    }
    EXPECT_TRUE(found);
}

namespace {

std::string complex_tree_bytes() {
    return read_bytes(std::string(TSFILE_CPP_SOURCE_DIR) +
                      "/test/tools/fixtures/complex_tree.tsfile");
}

void expect_rejected(const std::string& path) {
    for (int by = 0; by < 2; ++by) {
        std::vector<std::string> args = {"analyze"};
        if (by == 1) {
            args.push_back("--by");
            args.push_back("column");
        }
        args.push_back(path);
        RunResult result = run(args);
        EXPECT_EQ(result.code, 2) << result.out;
        EXPECT_TRUE(result.out.empty()) << result.out;
        EXPECT_FALSE(result.err.empty());
    }
}

// Big-endian int64, as the footer stores metaOffset.
std::string be64(uint64_t value) {
    std::string out(8, '\0');
    for (int i = 0; i < 8; ++i) {
        out[i] = static_cast<char>(value >> (56 - 8 * i));
    }
    return out;
}

uint32_t var_uint_at(const std::string& bytes, size_t* pos) {
    uint32_t value = 0;
    for (int shift = 0;; shift += 7) {
        const unsigned char b = static_cast<unsigned char>(bytes[(*pos)++]);
        value |= static_cast<uint32_t>(b & 0x7F) << shift;
        if ((b & 0x80) == 0) {
            return value;
        }
    }
}

// The file with its metadata cut at `meta_end` and `suffix` appended to it.
std::string with_metadata_tail(const std::string& bytes, size_t meta_end,
                               const std::string& suffix) {
    const size_t tail = bytes.size() - 10;  // int32 size + magic
    uint32_t size = 0;
    for (int i = 0; i < 4; ++i) {
        size = (size << 8) | static_cast<unsigned char>(bytes[tail + i]);
    }
    const size_t meta_begin = tail - size;
    const std::string meta =
        bytes.substr(meta_begin, meta_end - meta_begin) + suffix;
    std::string out = bytes.substr(0, meta_begin) + meta;
    for (int i = 0; i < 4; ++i) {
        out += static_cast<char>(meta.size() >> (24 - 8 * i));
    }
    return out + bytes.substr(tail + 4);
}

}  // namespace

TEST(AnalyzeCorruptInput, SeparatorBeforeFooterMetaOffsetExitsTwo) {
    std::string bytes = complex_tree_bytes();
    ASSERT_GT(bytes.size(), 800u);
    ASSERT_EQ(bytes[228], '\0');  // the second chunk group marker
    ASSERT_EQ(bytes[796], '\x02');
    bytes[228] = '\x02';
    TempFile file(
        tsfile_cli_test::unique_temp_path("tsfile_cli_analyze_sep", ".tsfile"));
    write_bytes(file.path, bytes);
    expect_rejected(file.path);
}

TEST(AnalyzeCorruptInput, FooterMetaOffsetNotAtTheSeparatorExitsTwo) {
    const std::string bytes = complex_tree_bytes();
    const size_t field = bytes.rfind(be64(796));
    ASSERT_NE(field, std::string::npos);
    TempFile file(tsfile_cli_test::unique_temp_path("tsfile_cli_analyze_meta",
                                                    ".tsfile"));
    for (uint64_t wrong : {795u, 797u, 228u, 0u, 100000u}) {
        std::string damaged = bytes;
        damaged.replace(field, 8, be64(wrong));
        write_bytes(file.path, damaged);
        expect_rejected(file.path);
    }
}

TEST(AnalyzeCorruptInput, InvalidDataTypeOfSinglePageChunkExitsTwo) {
    std::string bytes = complex_tree_bytes();
    ASSERT_GT(bytes.size(), 800u);
    // Chunk at 17: marker, name "xx", data size, then the data type.
    ASSERT_EQ(bytes[17], '\x05');
    ASSERT_EQ(bytes.substr(19, 2), "xx");
    ASSERT_EQ(bytes[22], '\0');
    bytes[22] = static_cast<char>(0xFF);
    TempFile file(tsfile_cli_test::unique_temp_path("tsfile_cli_analyze_type",
                                                    ".tsfile"));
    write_bytes(file.path, bytes);
    expect_rejected(file.path);
}

TEST(AnalyzeFooter, AcceptsMetadataWithoutTrailingOptionalFields) {
    const std::string bytes = complex_tree_bytes();
    const size_t field = bytes.rfind(be64(796));
    ASSERT_NE(field, std::string::npos);
    const size_t after_meta_offset = field + 8;
    size_t after_bloom = after_meta_offset;
    const uint32_t bloom_bytes = var_uint_at(bytes, &after_bloom);
    ASSERT_GT(bloom_bytes, 0u);
    after_bloom += bloom_bytes;
    var_uint_at(bytes, &after_bloom);  // bit count
    var_uint_at(bytes, &after_bloom);  // hash function count

    const std::string variants[] = {
        with_metadata_tail(bytes, after_meta_offset, ""),
        with_metadata_tail(bytes, after_bloom, ""),
        // The empty Bloom filter of older C++ writers: three zero varints.
        with_metadata_tail(bytes, after_meta_offset, std::string(3, '\0')),
        with_metadata_tail(bytes, after_meta_offset, std::string(4, '\0'))};
    for (size_t i = 0; i < 4; ++i) {
        TempFile file(tsfile_cli_test::unique_temp_path(
            "tsfile_cli_analyze_footer", ".tsfile"));
        write_bytes(file.path, variants[i]);
        EXPECT_EQ(run({"count", file.path}).code, 0) << "variant " << i;
        RunResult result = run({"analyze", "-f", "csv", file.path});
        EXPECT_EQ(result.code, 0) << "variant " << i << ": " << result.err;
        EXPECT_NE(result.out.find("field_points,220"), std::string::npos)
            << "variant " << i << ": " << result.out;
        EXPECT_EQ(run({"sketch", file.path}).code, 0) << "variant " << i;
    }
}

TEST(AnalyzeSizes, LongStringTagInGroupHeader) {
    storage::libtsfile_init();
    TempFile file(
        tsfile_cli_test::unique_temp_path("tsfile_cli_analyze_tag", ".tsfile"));
    {
        storage::WriteFile out;
        ASSERT_EQ(out.create(file.path, open_flags(), 0666), common::E_OK);
        storage::TableSchema schema(
            "t1", {common::ColumnSchema("site", common::STRING,
                                        common::ColumnCategory::TAG),
                   common::ColumnSchema("v", common::INT64)});
        storage::TsFileTableWriter writer(&out, &schema);
        storage::Tablet tablet("t1", schema.get_measurement_names(),
                               schema.get_data_types(),
                               schema.get_column_categories(), 1);
        const std::string tag(70000, 'd');
        ASSERT_EQ(tablet.add_timestamp(0, 1), common::E_OK);
        ASSERT_EQ(tablet.add_value(0, "site", tag.c_str()), common::E_OK);
        ASSERT_EQ(tablet.add_value(0, "v", static_cast<int64_t>(7)),
                  common::E_OK);
        ASSERT_EQ(writer.write_table(tablet), common::E_OK);
        ASSERT_EQ(writer.flush(), common::E_OK);
        ASSERT_EQ(writer.close(), common::E_OK);
    }
    EXPECT_EQ(metrics_of(file.path)["field_points"], "1");
}

TEST(AnalyzeSizes, MeasurementNameLongerThanOneMebibyte) {
    storage::libtsfile_init();
    TempFile file(tsfile_cli_test::unique_temp_path("tsfile_cli_analyze_name",
                                                    ".tsfile"));
    const std::string name((1 << 20) + 1, 'n');
    {
        storage::WriteFile out;
        ASSERT_EQ(out.create(file.path, open_flags(), 0666), common::E_OK);
        storage::TsFileTreeWriter writer(&out);
        storage::MeasurementSchema measurement(name, common::INT64);
        std::string device = "root.db.d1";
        ASSERT_EQ(writer.register_timeseries(device, &measurement),
                  common::E_OK);
        storage::TsRecord record(device, 0);
        ASSERT_EQ(record.add_point(name, static_cast<int64_t>(7)),
                  common::E_OK);
        ASSERT_EQ(writer.write(record), common::E_OK);
        ASSERT_EQ(writer.flush(), common::E_OK);
        ASSERT_EQ(writer.close(), common::E_OK);
    }
    EXPECT_EQ(metrics_of(file.path)["field_points"], "1");
}

TEST(AnalyzeTable, TagOnlyTableCountsSinglePageTimestamps) {
    storage::libtsfile_init();
    TempFile file(tsfile_cli_test::unique_temp_path(
        "tsfile_cli_analyze_tagonly", ".tsfile"));
    {
        storage::WriteFile out;
        ASSERT_EQ(out.create(file.path, open_flags(), 0666), common::E_OK);
        storage::TableSchema schema(
            "t1", {common::ColumnSchema("site", common::STRING,
                                        common::ColumnCategory::TAG)});
        storage::TsFileTableWriter writer(&out, &schema);
        storage::Tablet tablet("t1", schema.get_measurement_names(),
                               schema.get_data_types(),
                               schema.get_column_categories(), 7);
        for (int i = 0; i < 7; ++i) {
            ASSERT_EQ(tablet.add_timestamp(i, i), common::E_OK);
            ASSERT_EQ(tablet.add_value(i, "site", i < 4 ? "a" : "b"),
                      common::E_OK);
        }
        ASSERT_EQ(writer.write_table(tablet), common::E_OK);
        ASSERT_EQ(writer.flush(), common::E_OK);
        ASSERT_EQ(writer.close(), common::E_OK);
    }
    // Two devices, each with a single-page TIME chunk and no value column.
    const SketchFacts facts = sketch_facts(file.path, "t1");
    ASSERT_EQ(facts.one_page_chunks, 2u);
    Grid grid = analyze_csv(file.path, "column");
    ASSERT_EQ(grid.rows.size(), 1u);
    EXPECT_EQ(grid.cell(0, "column"), "time");
    EXPECT_EQ(grid.cell(0, "chunks"), "2");
    EXPECT_EQ(grid.cell(0, "points"), "7");
    EXPECT_EQ(metrics_of(file.path)["field_points"], "0");
}

TEST(AnalyzeCorruptInput, NullTableNameInGroupHeaderExitsTwo) {
    TempFile source(write_table_file(500).path);
    ASSERT_FALSE(source.path.empty());
    std::string bytes = read_bytes(source.path);
    // Header, group marker, segment count, then the table name.
    ASSERT_EQ(bytes.substr(10, 2), "t1");
    bytes[9] = '\x01';  // the length of a null string
    TempFile file(tsfile_cli_test::unique_temp_path("tsfile_cli_analyze_null",
                                                    ".tsfile"));
    write_bytes(file.path, bytes);
    expect_rejected(file.path);
}

// The last chunk before metaOffset may be shorter than the slack a header probe
// would like to have after a long measurement name.
TEST(AnalyzeSizes, ShortLastChunkWithLongName) {
    storage::libtsfile_init();
    TempFile file(tsfile_cli_test::unique_temp_path("tsfile_cli_analyze_short",
                                                    ".tsfile"));
    const std::string name(300, 'n');
    {
        storage::WriteFile out;
        ASSERT_EQ(out.create(file.path, open_flags(), 0666), common::E_OK);
        storage::TableSchema schema(
            "t1", {common::ColumnSchema("site", common::STRING,
                                        common::ColumnCategory::TAG),
                   common::ColumnSchema(name, common::INT64)});
        storage::TsFileTableWriter writer(&out, &schema);
        storage::Tablet tablet("t1", schema.get_measurement_names(),
                               schema.get_data_types(),
                               schema.get_column_categories(), 1);
        ASSERT_EQ(tablet.add_timestamp(0, 1), common::E_OK);
        ASSERT_EQ(tablet.add_value(0, "site", "a"), common::E_OK);
        ASSERT_EQ(writer.write_table(tablet), common::E_OK);
        ASSERT_EQ(writer.flush(), common::E_OK);
        ASSERT_EQ(writer.close(), common::E_OK);
    }
    // C++ writers put a 17-byte operation index range before the separator.
    // Java's default writer does not, so cut it out and move metaOffset. Only
    // walk() is used below: the footer's index offsets are now stale.
    std::string bytes = read_bytes(file.path);
    int64_t separator = 0;
    {
        tsfile_cli::SketchLayout layout;
        ASSERT_EQ(layout.load_file(file.path), common::E_OK);
        ASSERT_EQ(layout.scan_data_area(), common::E_OK);
        separator = layout.separator_offset_;
        const tsfile_cli::ChunkSketch& last =
            layout.groups_.back().chunks.back();
        ASSERT_EQ(last.header.measurement_name_, name);
        ASSERT_LT(last.header.data_size_, 4u);
        ASSERT_EQ(last.offset + last.header_size + last.header.data_size_,
                  separator - 17);
    }
    const size_t field = bytes.rfind(be64(separator));
    ASSERT_NE(field, std::string::npos);
    bytes.replace(field, 8, be64(separator - 17));
    bytes.erase(static_cast<size_t>(separator - 17), 17);
    write_bytes(file.path, bytes);

    tsfile_cli::AnalyzeLayout walked;
    EXPECT_EQ(walked.walk(file.path, true), common::E_OK) << walked.error();
}
