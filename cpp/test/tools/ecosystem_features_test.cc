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
#include <sys/stat.h>

#include <cstdint>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <memory>
#include <sstream>
#include <string>
#include <vector>

#ifdef _WIN32
#include <direct.h>
#else
#include <unistd.h>
#endif

#include "cli/run_cli.h"
#include "cli_test_util.h"
#include "commands/sketch_layout.h"
#include "common/db_common.h"
#include "common/schema.h"
#include "common/tablet.h"
#include "file/memory_random_access_read_file.h"
#include "file/write_file.h"
#include "format/output_format.h"
#include "source/file_discovery.h"
#include "source/uri_source.h"
#include "writer/tsfile_table_writer.h"
#include "writer/tsfile_writer.h"

namespace {

void make_dir(const std::string& p) {
#ifdef _WIN32
    _mkdir(p.c_str());
#else
    mkdir(p.c_str(), 0755);
#endif
}

void remove_dir(const std::string& p) {
#ifdef _WIN32
    _rmdir(p.c_str());
#else
    rmdir(p.c_str());
#endif
}

std::string read_all_bytes(const std::string& path) {
    std::ifstream in(path.c_str(), std::ios::binary);
    std::ostringstream ss;
    ss << in.rdbuf();
    return ss.str();
}

void write_table_range_file(const std::string& path,
                            const std::string& table_name, int64_t t_start,
                            int count, const std::string& device,
                            double base_temp) {
    storage::libtsfile_init();
    std::remove(path.c_str());
    std::vector<storage::MeasurementSchema*> cols;
    cols.push_back(new storage::MeasurementSchema("device", common::STRING));
    cols.push_back(new storage::MeasurementSchema("temp", common::DOUBLE));
    cols.push_back(new storage::MeasurementSchema("label", common::STRING));
    cols.push_back(new storage::MeasurementSchema("active", common::BOOLEAN));
    std::vector<common::ColumnCategory> cats = {
        common::ColumnCategory::TAG, common::ColumnCategory::FIELD,
        common::ColumnCategory::FIELD, common::ColumnCategory::FIELD};
    auto* schema = new storage::TableSchema(table_name, cols, cats);

    storage::WriteFile wf;
    ASSERT_EQ(wf.create(path, O_CREAT | O_RDWR | O_TRUNC, 0644), common::E_OK);
    storage::TsFileTableWriter writer(&wf, schema);
    storage::Tablet tablet(
        {"device", "temp", "label", "active"},
        {common::STRING, common::DOUBLE, common::STRING, common::BOOLEAN},
        count);
    for (int i = 0; i < count; ++i) {
        tablet.add_timestamp(i, t_start + i);
        tablet.add_value(i, "device", device.c_str());
        if (i % 4 == 3) {
            // Leave temp NULL on every 4th row to test is-null/not-null and
            // Arrow validity bitmaps.
        } else {
            tablet.add_value(i, "temp", base_temp + static_cast<double>(i));
        }
        std::string lbl = "lbl_" + std::to_string(i);
        tablet.add_value(i, "label", lbl.c_str());
        tablet.add_value(i, "active", (i % 2) == 0);
    }
    ASSERT_EQ(writer.write_table(tablet), common::E_OK);
    ASSERT_EQ(writer.flush(), common::E_OK);
    ASSERT_EQ(writer.close(), common::E_OK);
    delete schema;
}

void write_unclosed_tsfile(const std::string& path) {
    write_table_range_file(path, "edge_sensors", 1000, 5, "plc1", 40.0);

    // Strip the footer & tail magic (leave header + flushed ChunkGroup intact),
    // plus append partial/corrupt trailing bytes to simulate edge power loss.
    tsfile_cli::SketchLayout layout;
    ASSERT_EQ(layout.load_file(path), common::E_OK);
    ASSERT_EQ(layout.scan_data_area(), common::E_OK);
    const int64_t cut_pos = layout.separator_offset_ > 0
                                ? layout.separator_offset_
                                : layout.file_metadata_pos_;
    layout.close();
    ASSERT_GT(cut_pos, tsfile_cli::kSketchFileHeaderSize);

    std::string raw = read_all_bytes(path);
    ASSERT_GT(static_cast<int64_t>(raw.size()), cut_pos);
    raw.resize(static_cast<size_t>(cut_pos));
    raw.push_back(static_cast<char>(0x01));
    raw.push_back(static_cast<char>(0x7F));
    std::ofstream out(path.c_str(), std::ios::binary | std::ios::trunc);
    out.write(raw.data(), static_cast<std::streamsize>(raw.size()));
    out.close();
}

uint32_t read_u32_le(const std::string& s, size_t off) {
    return static_cast<uint32_t>(static_cast<unsigned char>(s[off])) |
           (static_cast<uint32_t>(static_cast<unsigned char>(s[off + 1]))
            << 8) |
           (static_cast<uint32_t>(static_cast<unsigned char>(s[off + 2]))
            << 16) |
           (static_cast<uint32_t>(static_cast<unsigned char>(s[off + 3]))
            << 24);
}

}  // namespace

// ---------------------------------------------------------------------------
// P0: URI parsing, S3 option resolution, SketchLayout::load_source
// ---------------------------------------------------------------------------

TEST(EcosystemP0Test, UriDetectionAndS3OptionResolution) {
    EXPECT_TRUE(tsfile_cli::is_s3_uri("s3://my-bucket/dir/data.tsfile"));
    EXPECT_TRUE(tsfile_cli::is_s3_uri("OSS://my-bucket/a.tsfile"));
    EXPECT_TRUE(tsfile_cli::is_http_uri("https://example.com/a.tsfile"));
    EXPECT_TRUE(tsfile_cli::is_http_uri("http://127.0.0.1:9000/a.tsfile"));
    EXPECT_FALSE(tsfile_cli::is_remote_uri("/tmp/local.tsfile"));

    tsfile_cli::SourceOptions opts;
    opts.s3_endpoint = "https://s3.us-east-1.amazonaws.com";
    opts.s3_region = "us-east-1";
    storage::S3Options resolved;
    std::string err;
    ASSERT_TRUE(tsfile_cli::resolve_s3_options("s3://demo-bucket/2026/a.tsfile",
                                               opts, resolved, &err))
        << err;
    EXPECT_EQ(resolved.bucket, "demo-bucket");
    EXPECT_EQ(resolved.key, "2026/a.tsfile");
    EXPECT_EQ(resolved.endpoint, "https://s3.us-east-1.amazonaws.com");
    EXPECT_TRUE(resolved.path_style);

    // OSS defaults to virtual-hosted when path_style is auto.
    tsfile_cli::SourceOptions oss_opts;
    oss_opts.s3_region = "cn-beijing";
    ASSERT_TRUE(tsfile_cli::resolve_s3_options("oss://demo-oss/sub/file.tsfile",
                                               oss_opts, resolved, &err))
        << err;
    EXPECT_EQ(resolved.endpoint, "https://s3.oss-cn-beijing.aliyuncs.com");
    EXPECT_FALSE(resolved.path_style);

    // Missing key rejected.
    EXPECT_FALSE(tsfile_cli::resolve_s3_options("s3://only-bucket", opts,
                                                resolved, &err));
}

TEST(EcosystemP0Test, SketchLayoutSupportsGenericRandomAccessSource) {
    std::string path =
        tsfile_cli_test::unique_temp_path("tsfile_cli_mem_sketch", ".tsfile");
    write_table_range_file(path, "sensors", 100, 4, "d1", 10.0);
    std::string bytes = read_all_bytes(path);
    std::remove(path.c_str());

    std::unique_ptr<storage::RandomAccessReadFile> mem(
        new storage::MemoryRandomAccessReadFile(bytes.data(), bytes.size(),
                                                "s3://virtual/sensors.tsfile"));
    tsfile_cli::SketchLayout layout;
    ASSERT_EQ(layout.load_source("s3://virtual/sensors.tsfile", std::move(mem)),
              common::E_OK);
    ASSERT_EQ(layout.collect_metadata_layout(), common::E_OK);
    ASSERT_EQ(layout.scan_data_area(), common::E_OK);
    EXPECT_EQ(layout.head_magic_, "TsFile");
    EXPECT_EQ(layout.tail_magic_, "TsFile");
    layout.close();
}

// ---------------------------------------------------------------------------
// P0: Field filter pushdown (--field-filter / --field-match)
// ---------------------------------------------------------------------------

TEST(EcosystemP0Test, FieldFilterOperatorsAndCombiners) {
    std::string path =
        tsfile_cli_test::unique_temp_path("tsfile_cli_ff", ".tsfile");
    write_table_range_file(path, "sensors", 0, 8, "dev1", 20.0);

    // temp values: t=0:20, t=1:21, t=2:22, t=3:NULL, t=4:24, t=5:25, t=6:26,
    // t=7:NULL
    {
        std::ostringstream out, err;
        ASSERT_EQ(tsfile_cli::run_cli({"cat", "-t", "sensors", "--field-filter",
                                       "temp", "ge", "25.0", "-f", "csv", path},
                                      out, err),
                  0)
            << err.str();
        EXPECT_EQ(out.str(),
                  "time,device,temp,label,active\n"
                  "5,dev1,25,lbl_5,false\n"
                  "6,dev1,26,lbl_6,true\n");
    }
    // is-null check
    {
        std::ostringstream out, err;
        ASSERT_EQ(tsfile_cli::run_cli({"cat", "-t", "sensors", "--field-filter",
                                       "temp", "is-null", "-f", "csv", path},
                                      out, err),
                  0)
            << err.str();
        EXPECT_EQ(out.str(),
                  "time,device,temp,label,active\n"
                  "3,dev1,\\N,lbl_3,false\n"
                  "7,dev1,\\N,lbl_7,false\n");
    }
    // Multiple field filters with --field-match all
    {
        std::ostringstream out, err;
        ASSERT_EQ(tsfile_cli::run_cli(
                      {"cat", "-t", "sensors", "--field-filter", "temp", "gt",
                       "20.0", "--field-filter", "active", "eq", "true",
                       "--field-match", "all", "-f", "csv", path},
                      out, err),
                  0)
            << err.str();
        EXPECT_EQ(out.str(),
                  "time,device,temp,label,active\n"
                  "2,dev1,22,lbl_2,true\n"
                  "4,dev1,24,lbl_4,true\n"
                  "6,dev1,26,lbl_6,true\n");
    }
    // Regexp on STRING field
    {
        std::ostringstream out, err;
        ASSERT_EQ(tsfile_cli::run_cli(
                      {"cat", "-t", "sensors", "--field-filter", "label",
                       "regexp", "lbl_[01]", "-f", "csv", path},
                      out, err),
                  0)
            << err.str();
        EXPECT_EQ(out.str(),
                  "time,device,temp,label,active\n"
                  "0,dev1,20,lbl_0,true\n"
                  "1,dev1,21,lbl_1,false\n");
    }
    // Missing --field-match when >= 2 filters -> usage error
    {
        std::ostringstream out, err;
        EXPECT_EQ(tsfile_cli::run_cli(
                      {"cat", "-t", "sensors", "--field-filter", "temp", "gt",
                       "20", "--field-filter", "active", "eq", "true", path},
                      out, err),
                  1);
    }
    std::remove(path.c_str());
}

// ---------------------------------------------------------------------------
// P0: Multi-file directory & glob discovery + Time-range pruning
// ---------------------------------------------------------------------------

TEST(EcosystemP0Test, DirectoryGlobDiscoveryAndTimeRangePruning) {
    std::string dir = tsfile_cli_test::unique_temp_path("tsfile_cli_lake", "");
    make_dir(dir);
    std::string sub = dir + "/day2";
    make_dir(sub);

    std::string f1 = dir + "/part1.tsfile";
    std::string f2 = sub + "/part2.tsfile";
    std::string f3 = sub + "/part3.tsfile";
    write_table_range_file(f1, "sensors", 100, 3, "d1", 10.0);  // 100..102
    write_table_range_file(f2, "sensors", 200, 3, "d1", 20.0);  // 200..202
    write_table_range_file(f3, "sensors", 300, 3, "d1", 30.0);  // 300..302

    // Recursive directory scan (-r) with time-range pruning: only part2
    // survives.
    {
        std::ostringstream out, err;
        ASSERT_EQ(
            tsfile_cli::run_cli({"cat", "-r", "-t", "sensors", "--start", "200",
                                 "--end", "205", "-v", "-f", "csv", dir},
                                out, err),
            0)
            << err.str();
        EXPECT_NE(err.str().find("discovered=3 scanned=1 pruned=2"),
                  std::string::npos)
            << err.str();
        EXPECT_EQ(out.str(),
                  "time,device,temp,label,active\n"
                  "200,d1,20,lbl_0,true\n"
                  "201,d1,21,lbl_1,false\n"
                  "202,d1,22,lbl_2,true\n");
    }

    // Glob pattern (**/*.tsfile) + multi-file meta
    {
        std::ostringstream out, err;
        ASSERT_EQ(tsfile_cli::run_cli(
                      {"meta", "-f", "csv", dir + "/**/*.tsfile"}, out, err),
                  0)
            << err.str();
        EXPECT_NE(out.str().find("part1.tsfile"), std::string::npos);
        EXPECT_NE(out.str().find("part2.tsfile"), std::string::npos);
        EXPECT_NE(out.str().find("part3.tsfile"), std::string::npos);
        EXPECT_NE(out.str().find("sensors"), std::string::npos);
    }

    // meta -r on a single file emits the same extended discovery columns
    // (file, size_bytes, format_version, model, objects, min_time, max_time).
    {
        std::ostringstream out, err;
        ASSERT_EQ(
            tsfile_cli::run_cli({"meta", "-r", "-f", "csv", f1}, out, err), 0)
            << err.str();
        EXPECT_NE(out.str().find("file,size_bytes,format_version,model,objects,"
                                 "min_time,max_time"),
                  std::string::npos)
            << out.str();
        EXPECT_NE(out.str().find("sensors"), std::string::npos) << out.str();
    }

    // When all files are pruned by --start in arrow-stream mode, emit a
    // valid schema-only Arrow IPC stream (Schema + EOS) instead of 0 bytes.
    {
        std::ostringstream out, err;
        ASSERT_EQ(tsfile_cli::run_cli({"cat", "-r", "-t", "sensors", "--start",
                                       "999999", "-f", "arrow-stream", dir},
                                      out, err),
                  0)
            << err.str();
        const std::string bin = out.str();
        ASSERT_GE(bin.size(), 16u);
        EXPECT_EQ(read_u32_le(bin, 0), 0xFFFFFFFFu);
        const uint32_t schema_meta_len = read_u32_le(bin, 4);
        EXPECT_GT(schema_meta_len, 0u);
        EXPECT_EQ(bin.size(), 8u + schema_meta_len + 8u);
        EXPECT_EQ(read_u32_le(bin, bin.size() - 8), 0xFFFFFFFFu);
        EXPECT_EQ(read_u32_le(bin, bin.size() - 4), 0u);
    }

    // Cross-file head with offset + limit
    {
        std::ostringstream out, err;
        ASSERT_EQ(
            tsfile_cli::run_cli({"head", "-r", "-t", "sensors", "--offset", "2",
                                 "-n", "2", "-f", "csv", dir},
                                out, err),
            0)
            << err.str();
        EXPECT_EQ(out.str(),
                  "time,device,temp,label,active\n"
                  "102,d1,12,lbl_2,true\n"
                  "200,d1,20,lbl_0,true\n");
    }

    std::remove(f1.c_str());
    std::remove(f2.c_str());
    std::remove(f3.c_str());
    remove_dir(sub);
    remove_dir(dir);
}

// ---------------------------------------------------------------------------
// P1: Arrow IPC Stream output
// ---------------------------------------------------------------------------

TEST(EcosystemP1Test, ArrowIpcStreamFramingAndExport) {
    std::string path =
        tsfile_cli_test::unique_temp_path("tsfile_cli_arrow", ".tsfile");
    write_table_range_file(path, "sensors", 1000, 6, "devA", 15.5);

    std::ostringstream out, err;
    ASSERT_EQ(
        tsfile_cli::run_cli(
            {"cat", "-t", "sensors", "-f", "arrow-stream", path}, out, err),
        0)
        << err.str();
    const std::string bin = out.str();
    ASSERT_GE(bin.size(), 24u);

    // Must start with IPC continuation marker 0xFFFFFFFF and 8-byte aligned
    // metadata length for the Schema message.
    EXPECT_EQ(read_u32_le(bin, 0), 0xFFFFFFFFu);
    const uint32_t schema_meta_len = read_u32_le(bin, 4);
    EXPECT_GT(schema_meta_len, 0u);
    EXPECT_EQ(schema_meta_len % 8u, 0u);

    // Second message starts immediately after Schema (bodyLength=0) with
    // continuation 0xFFFFFFFF for the RecordBatch.
    const size_t rb_pos = 8u + schema_meta_len;
    ASSERT_LT(rb_pos + 8u, bin.size());
    EXPECT_EQ(read_u32_le(bin, rb_pos), 0xFFFFFFFFu);
    const uint32_t rb_meta_len = read_u32_le(bin, rb_pos + 4);
    EXPECT_GT(rb_meta_len, 0u);
    EXPECT_EQ(rb_meta_len % 8u, 0u);

    // Must end with Arrow IPC EOS marker: 0xFFFFFFFF followed by 0x00000000.
    EXPECT_EQ(read_u32_le(bin, bin.size() - 8), 0xFFFFFFFFu);
    EXPECT_EQ(read_u32_le(bin, bin.size() - 4), 0u);

    // Also verify export --type arrow-stream writes identical bytes.
    std::string exp_path =
        tsfile_cli_test::unique_temp_path("tsfile_cli_arrow_exp", ".arrows");
    std::ostringstream exp_out, exp_err;
    ASSERT_EQ(tsfile_cli::run_cli({"export", "-t", "sensors", "--type",
                                   "arrow-stream", "-o", exp_path, path},
                                  exp_out, exp_err),
              0)
        << exp_err.str();
    EXPECT_EQ(read_all_bytes(exp_path), bin);

    std::remove(exp_path.c_str());
    std::remove(path.c_str());
}

// ---------------------------------------------------------------------------
// P1: Preview command (sparklines + NDJSON)
// ---------------------------------------------------------------------------

TEST(EcosystemP1Test, PreviewCardAndNdjson) {
    std::string path =
        tsfile_cli_test::unique_temp_path("tsfile_cli_preview", ".tsfile");
    write_table_range_file(path, "sensors", 10, 10, "d1", 10.0);

    {
        std::ostringstream out, err;
        ASSERT_EQ(tsfile_cli::run_cli({"preview", path}, out, err), 0)
            << err.str();
        EXPECT_NE(out.str().find("TsFile Preview:"), std::string::npos);
        EXPECT_NE(out.str().find("Trends (first 64 rows):"), std::string::npos);
        EXPECT_NE(out.str().find("Sample (5 rows"), std::string::npos);
    }
    {
        std::ostringstream out, err;
        ASSERT_EQ(tsfile_cli::run_cli(
                      {"preview", "-f", "ndjson", "-n", "3", path}, out, err),
                  0)
            << err.str();
        const std::string json_out = out.str();
        EXPECT_NE(json_out.find("\"model\":\"table\""), std::string::npos)
            << json_out;
        EXPECT_NE(json_out.find("\"selected_object\":\"sensors\""),
                  std::string::npos)
            << json_out;
        EXPECT_NE(json_out.find("\"sample_row_count\":3"), std::string::npos)
            << json_out;
    }
    std::remove(path.c_str());
}

// ---------------------------------------------------------------------------
// P1: Repair (crash recovery with RestorableTsFileIOWriter)
// ---------------------------------------------------------------------------

TEST(EcosystemP1Test, RepairSealsUnclosedTsFile) {
    std::string crashed =
        tsfile_cli_test::unique_temp_path("tsfile_cli_crashed", ".tsfile");
    std::string fixed =
        tsfile_cli_test::unique_temp_path("tsfile_cli_fixed", ".tsfile");
    write_unclosed_tsfile(crashed);

    // 1. repair -o fixed.tsfile recovers and seals it atomically.
    {
        std::ostringstream out, err;
        ASSERT_EQ(tsfile_cli::run_cli(
                      {"repair", "-o", fixed, "-f", "csv", crashed}, out, err),
                  0)
            << err.str();
        EXPECT_NE(out.str().find("REPAIRED"), std::string::npos) << out.str();
    }

    // 2. repair on an already-sealed TsFile reports ALREADY_HEALTHY.
    {
        std::string fixed_copy = tsfile_cli_test::unique_temp_path(
            "tsfile_cli_fixed_copy", ".tsfile");
        std::ostringstream out, err;
        ASSERT_EQ(
            tsfile_cli::run_cli(
                {"repair", "-o", fixed_copy, "-f", "csv", fixed}, out, err),
            0)
            << err.str();
        EXPECT_NE(out.str().find("ALREADY_HEALTHY"), std::string::npos)
            << out.str();
        std::remove(fixed_copy.c_str());
    }

    // 3. Data is readable back cleanly from the repaired TsFile!
    // (When a table-model footer was lost before close,
    // RestorableTsFileIOWriter recovers columns in sorted order with
    // synthesized TAG names __level1..N.)
    {
        std::ostringstream out, err;
        ASSERT_EQ(
            tsfile_cli::run_cli(
                {"cat", "-t", "edge_sensors", "-f", "csv", fixed}, out, err),
            0)
            << err.str();
        EXPECT_NE(out.str().find("1000,plc1,true,lbl_0,40\n"),
                  std::string::npos)
            << out.str();
        EXPECT_NE(out.str().find("1003,plc1,false,lbl_3,\\N\n"),
                  std::string::npos)
            << out.str();
        EXPECT_NE(out.str().find("1004,plc1,true,lbl_4,44\n"),
                  std::string::npos)
            << out.str();
    }

    std::remove(crashed.c_str());
    std::remove(fixed.c_str());
}
