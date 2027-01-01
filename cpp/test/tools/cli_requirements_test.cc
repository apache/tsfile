/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * License); you may not use this file except in compliance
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

#include <gtest/gtest.h>

#include <cstdio>
#include <fstream>
#include <sstream>
#include <string>
#ifdef _WIN32
#include <windows.h>
#include <winioctl.h>
// Windows defines IN as a parameter annotation, which conflicts with
// MetadataQuerier::LocateStatus::IN in the TsFile reader headers.
#undef IN
#else
#include <sys/stat.h>
#include <unistd.h>
#endif

#include "cli/exit_codes.h"
#include "cli/run_cli.h"
#include "cli_test_util.h"
#include "commands/commands.h"
#include "commands/sketch_layout.h"
#include "commands/statistics.h"
#include "common/allocator/byte_stream.h"
#include "common/config/config.h"
#include "common/device_id.h"
#include "common/tsfile_common.h"
#include "file/local_random_access_read_file.h"
#include "reader/tsfile_reader.h"

namespace {

struct TableFixture {
    std::string path = tsfile_cli_test::write_table_fixture();
    ~TableFixture() { std::remove(path.c_str()); }
};

struct MultiTableFixture {
    std::string path = tsfile_cli_test::write_multi_table_fixture();
    ~MultiTableFixture() { std::remove(path.c_str()); }
};

class FailingMetadataReadFile : public storage::LocalRandomAccessReadFile {
   public:
    int read(int64_t offset, char* buffer, int32_t size,
             int32_t& read_size) override {
        ++reads;
        if (fail_reads || (fail_at > 0 && (persistent ? reads >= fail_at
                                                      : reads == fail_at))) {
            failed = true;
            fail_reads = persistent;
            read_size = 0;
            return short_read ? common::E_OK : common::E_FILE_READ_ERR;
        }
        return LocalRandomAccessReadFile::read(offset, buffer, size, read_size);
    }

    bool fail_reads = false;
    bool persistent = false;
    bool failed = false;
    bool short_read = false;
    int reads = 0;
    int fail_at = 0;
};

bool file_exists(const std::string& path) {
    std::ifstream in(path.c_str());
    return in.good();
}

std::string read_file(const std::string& path) {
    std::ifstream in(path.c_str(), std::ios::binary);
    std::ostringstream buf;
    buf << in.rdbuf();
    return buf.str();
}

std::string global_usage() {
    return "Usage: tsfile-cli <command> [options]\n"
           "Commands: ls schema meta stats count sketch head cat export write "
           "analyze preview repair\n"
           "Formats: table ndjson csv arrow-stream\n"
           "Common read options:\n"
           "  -f, --format table|ndjson|csv|arrow-stream  output format "
           "(default: table)\n"
           "  -d, --device <name>            select one tree-model device\n"
           "  -t, --table <name>             select one table-model table\n"
           "  -m, --measurements <name>      repeat for FIELD projection\n"
           "  -n, --limit N                  max rows for head/cat/preview\n"
           "      --offset N                 skip N matching rows\n"
           "      --start <int64>            inclusive lower time bound\n"
           "      --end <int64>              inclusive upper time bound\n"
           "      --field-filter C OP [V]    table FIELD predicate "
           "(eq|neq|lt|le|gt|ge|regexp|is-null|not-null)\n"
           "      --field-match all|any      combiner for multiple "
           "--field-filter flags\n"
           "Remote source options (s3://, oss://, http(s)://):\n"
           "      --s3-endpoint <url>        override S3/OSS endpoint URL\n"
           "      --s3-region <region>       override S3/OSS region\n"
           "      --s3-path-style            force path-style S3 URLs\n"
           "      --s3-virtual-hosted        force virtual-hosted S3 URLs\n"
           "Export options:\n"
           "  -o, --output <file>            single-object export target\n"
           "      --type table|ndjson|csv|arrow-stream  export file type\n"
           "      --force                    replace a regular output file\n"
           "Analyze options:\n"
           "      --by column|type|encoding|compression  group storage by "
           "key\n"
           "Write options:\n"
           "      --table <name>             target table name\n"
           "      --tag <name> STRING        declare a TAG column\n"
           "      --field <name> <type>      declare a FIELD column\n"
           "  -i, --input <file.csv>         input CSV file\n"
           "      --stdin                    read CSV from stdin\n"
           "  -o, --output <file>            destination .tsfile\n"
           "  -v, --verbose                  report details to stderr\n"
           "  -h, --help                     print help\n"
           "      --version                  print version\n";
}

}  // namespace

TEST(CliRequirements, FileSummaryPropagatesEveryMetadataReadFailure) {
    for (bool internal_indexes : {false, true}) {
        TableFixture fixture;
        if (internal_indexes) {
            const uint32_t saved =
                common::g_config_value_.max_degree_of_index_node_;
            ASSERT_EQ(storage::set_max_degree_of_index_node(2), common::E_OK);
            std::remove(fixture.path.c_str());
            fixture.path = tsfile_cli_test::write_tag_filter_fixture();
            ASSERT_EQ(storage::set_max_degree_of_index_node(saved),
                      common::E_OK);
        }
        tsfile_cli::ParsedArgs args;
        args.file = fixture.path;
        int first_read = 0;
        int last_read = 0;
        {
            auto* source = new FailingMetadataReadFile;
            ASSERT_EQ(source->open(fixture.path), common::E_OK);
            storage::TsFileReader reader;
            ASSERT_EQ(
                reader.open(
                    std::unique_ptr<storage::RandomAccessReadFile>(source)),
                common::E_OK);
            first_read = source->reads + 1;
            tsfile_cli::FileSummary summary;
            std::ostringstream err;
            ASSERT_EQ(
                tsfile_cli::collect_file_summary(args, reader, summary, err), 0)
                << err.str();
            EXPECT_EQ(summary.device_count, internal_indexes ? 3 : 1);
            EXPECT_GT(summary.series_count, 0);
            last_read = source->reads;
        }
        for (bool persistent : {false, true}) {
            for (bool short_read : {false, true}) {
                for (int fail_at = first_read; fail_at <= last_read;
                     ++fail_at) {
                    SCOPED_TRACE(::testing::Message()
                                 << internal_indexes << ":" << persistent << ":"
                                 << short_read << ":" << fail_at);
                    auto* source = new FailingMetadataReadFile;
                    ASSERT_EQ(source->open(fixture.path), common::E_OK);
                    storage::TsFileReader reader;
                    ASSERT_EQ(
                        reader.open(
                            std::unique_ptr<storage::RandomAccessReadFile>(
                                source)),
                        common::E_OK);
                    source->fail_at = fail_at;
                    source->persistent = persistent;
                    source->short_read = short_read;
                    tsfile_cli::FileSummary summary;
                    summary.file = "unchanged";
                    summary.device_count = -1;
                    std::ostringstream err;
                    EXPECT_EQ(tsfile_cli::collect_file_summary(args, reader,
                                                               summary, err),
                              2);
                    EXPECT_TRUE(source->failed);
                    EXPECT_EQ(summary.file, "unchanged");
                    EXPECT_EQ(summary.device_count, -1);
                    EXPECT_NE(err.str().find("failed to read"),
                              std::string::npos)
                        << err.str();
                }
            }
        }
    }
}

TEST(CliRequirements, TableStatsPropagateEveryMetadataReadFailure) {
    TableFixture fixture;
    const uint32_t saved = common::g_config_value_.max_degree_of_index_node_;
    ASSERT_EQ(storage::set_max_degree_of_index_node(2), common::E_OK);
    std::remove(fixture.path.c_str());
    fixture.path = tsfile_cli_test::write_tag_filter_fixture();
    ASSERT_EQ(storage::set_max_degree_of_index_node(saved), common::E_OK);
    tsfile_cli::ParsedArgs args;
    args.file = fixture.path;
    args.table = "t1";
    int first_read = 0;
    int last_read = 0;
    for (int fail_at = 0; fail_at <= last_read; ++fail_at) {
        if (fail_at > 0 && fail_at < first_read) {
            continue;
        }
        for (bool persistent : {false, true}) {
            for (bool short_read : {false, true}) {
                SCOPED_TRACE(::testing::Message()
                             << persistent << ":" << short_read << ":"
                             << fail_at);
                auto* source = new FailingMetadataReadFile;
                ASSERT_EQ(source->open(fixture.path), common::E_OK);
                storage::TsFileReader reader;
                ASSERT_EQ(
                    reader.open(
                        std::unique_ptr<storage::RandomAccessReadFile>(source)),
                    common::E_OK);
                // Match run_cli's model validation before command dispatch.
                std::vector<std::shared_ptr<storage::TableSchema>> schemas;
                std::vector<std::shared_ptr<storage::IDeviceID>> devices;
                ASSERT_EQ(reader.get_all_table_schemas(schemas), common::E_OK);
                ASSERT_EQ(reader.get_all_devices(devices), common::E_OK);
                first_read = source->reads + 1;
                source->fail_at = fail_at;
                source->persistent = persistent;
                source->short_read = short_read;
                std::ostringstream out;
                std::ostringstream err;
                const int ret = tsfile_cli::cmd_stats(
                    args, reader, tsfile_cli::OutputFormat::kCsv, out, err);
                if (fail_at == 0) {
                    ASSERT_EQ(ret, 0) << err.str();
                    EXPECT_TRUE(err.str().empty()) << err.str();
                    EXPECT_NE(out.str().find("table,t1,dev_a,s1,INT64,1,"),
                              std::string::npos);
                    EXPECT_NE(out.str().find("table,t1,dev_b,s1,INT64,2,"),
                              std::string::npos);
                    EXPECT_NE(out.str().find("table,t1,dev_c,s1,INT64,1,"),
                              std::string::npos);
                    last_read = source->reads;
                    ASSERT_GE(last_read, first_read);
                } else {
                    EXPECT_EQ(ret, 2);
                    EXPECT_TRUE(source->failed);
                    EXPECT_TRUE(out.str().empty()) << out.str();
                    EXPECT_NE(err.str().find("failed to read"),
                              std::string::npos)
                        << err.str();
                }
            }
        }
    }
}

TEST(CliRequirements, ModelDetectionPropagatesMetadataReadErrors) {
    TableFixture fixture;
    using Command =
        int (*)(const tsfile_cli::ParsedArgs&, storage::TsFileReader&,
                tsfile_cli::OutputFormat, std::ostream&, std::ostream&);
    const Command commands[] = {tsfile_cli::cmd_ls,    tsfile_cli::cmd_schema,
                                tsfile_cli::cmd_meta,  tsfile_cli::cmd_stats,
                                tsfile_cli::cmd_count, tsfile_cli::cmd_head,
                                tsfile_cli::cmd_cat};
    for (size_t i = 0; i < sizeof(commands) / sizeof(commands[0]); ++i) {
        for (bool persistent : {false, true}) {
            SCOPED_TRACE(::testing::Message() << i << ":" << persistent);
            auto* source = new FailingMetadataReadFile;
            ASSERT_EQ(source->open(fixture.path), common::E_OK);
            storage::TsFileReader reader;
            ASSERT_EQ(
                reader.open(
                    std::unique_ptr<storage::RandomAccessReadFile>(source)),
                common::E_OK);
            source->fail_reads = true;
            source->persistent = persistent;
            tsfile_cli::ParsedArgs args;
            args.file = fixture.path;
            std::ostringstream out;
            std::ostringstream err;
            EXPECT_EQ(commands[i](args, reader, tsfile_cli::OutputFormat::kCsv,
                                  out, err),
                      2);
            EXPECT_TRUE(source->failed);
            EXPECT_TRUE(out.str().empty()) << out.str();
            EXPECT_NE(err.str().find("failed to read"), std::string::npos)
                << err.str();
        }
    }
}

TEST(CliRequirements, MetadataFailurePrecedesModelOptionValidation) {
    TableFixture fixture;
    const std::string bytes = read_file(fixture.path);
    ASSERT_GT(bytes.size(), 17u);
    // Keep both magic strings and the metadata-size tail, but remove the
    // metadata body. Opening succeeds; the first schema read must fail.
    {
        std::ofstream file(fixture.path, std::ios::binary | std::ios::trunc);
        file.write(bytes.data(), 7);
        file.write(bytes.data() + bytes.size() - 10, 10);
    }
    storage::TsFileReader reader;
    ASSERT_EQ(reader.open(fixture.path), common::E_OK);
    reader.close();
    for (const std::string& command :
         {"ls", "schema", "meta", "stats", "count", "head", "cat"}) {
        for (bool table_option : {false, true}) {
            if (table_option && command != "head" && command != "cat" &&
                command != "schema") {
                continue;
            }
            SCOPED_TRACE(command + (table_option ? ":table" : ":auto"));
            std::vector<std::string> args = {command};
            if (table_option) {
                args.insert(args.end(), {"-t", "table1"});
            }
            args.push_back(fixture.path);
            std::ostringstream out;
            std::ostringstream err;
            EXPECT_EQ(tsfile_cli::run_cli(args, out, err), 2);
            EXPECT_TRUE(out.str().empty()) << out.str();
            EXPECT_NE(err.str().find("failed to read"), std::string::npos)
                << err.str();
        }
    }
}

TEST(CliRequirements, HelpListsExactlyCurrentCommandSurface) {
    std::ostringstream out;
    std::ostringstream err;
    int code = tsfile_cli::run_cli({"--help"}, out, err);
    EXPECT_EQ(code, 0);
    EXPECT_NE(out.str().find(
                  "ls schema meta stats count sketch head cat export write"),
              std::string::npos)
        << out.str();
    EXPECT_EQ(out.str().find("sample"), std::string::npos) << out.str();
    EXPECT_TRUE(err.str().empty());
}

TEST(CliRequirements, CommandHelpIsSpecificAndDocumentsSyntaxFieldsExamples) {
    const std::vector<std::string> commands = {
        "ls",   "schema", "meta",   "stats", "count",  "sketch",
        "head", "cat",    "export", "write", "analyze"};
    for (const auto& command : commands) {
        std::ostringstream out;
        std::ostringstream err;
        EXPECT_EQ(tsfile_cli::run_cli({command, "--help"}, out, err), 0)
            << command;
        EXPECT_TRUE(err.str().empty()) << command << ": " << err.str();
        EXPECT_NE(out.str().find("Usage: tsfile-cli " + command),
                  std::string::npos)
            << command << ": " << out.str();
        EXPECT_NE(out.str().find("Result fields:"), std::string::npos)
            << command << ": " << out.str();
        EXPECT_NE(out.str().find("Examples:"), std::string::npos)
            << command << ": " << out.str();
        EXPECT_EQ(out.str().find("Commands:"), std::string::npos)
            << command << ": " << out.str();
    }

    std::ostringstream meta_out;
    std::ostringstream meta_err;
    EXPECT_EQ(tsfile_cli::run_cli({"meta", "--help"}, meta_out, meta_err), 0);
    EXPECT_TRUE(meta_err.str().empty());
    EXPECT_NE(meta_out.str().find("Usage: tsfile-cli meta"), std::string::npos)
        << meta_out.str();
    EXPECT_NE(meta_out.str().find("Result fields:"), std::string::npos)
        << meta_out.str();
    EXPECT_NE(meta_out.str().find("size_bytes,format_version,model"),
              std::string::npos)
        << meta_out.str();
    EXPECT_NE(meta_out.str().find("Examples:"), std::string::npos)
        << meta_out.str();
    EXPECT_EQ(meta_out.str().find("Commands:"), std::string::npos)
        << meta_out.str();

    std::ostringstream write_out;
    std::ostringstream write_err;
    EXPECT_EQ(tsfile_cli::run_cli({"write", "-h"}, write_out, write_err), 0);
    EXPECT_TRUE(write_err.str().empty());
    EXPECT_NE(write_out.str().find("Usage: tsfile-cli write"),
              std::string::npos)
        << write_out.str();
    EXPECT_NE(write_out.str().find("--field <name> <type>"), std::string::npos)
        << write_out.str();
    EXPECT_NE(write_out.str().find("Default: success is silent"),
              std::string::npos)
        << write_out.str();
    EXPECT_NE(write_out.str().find("Examples:"), std::string::npos)
        << write_out.str();
    EXPECT_EQ(write_out.str().find("Commands:"), std::string::npos)
        << write_out.str();
}

TEST(CliRequirements, SampleIsNotACommand) {
    std::ostringstream out;
    std::ostringstream err;
    int code = tsfile_cli::run_cli({"sample", "x.tsfile"}, out, err);
    EXPECT_EQ(code, 1);
    EXPECT_TRUE(out.str().empty());
    EXPECT_NE(err.str().find("Unknown command"), std::string::npos)
        << err.str();
}

TEST(CliRequirements, VersionIncludesConcreteBuildMetadata) {
    std::ostringstream out;
    std::ostringstream err;
    int code = tsfile_cli::run_cli({"--version"}, out, err);
    EXPECT_EQ(code, 0);
    EXPECT_TRUE(err.str().empty());
    EXPECT_NE(out.str().find("tsfile-cli "), std::string::npos) << out.str();
    EXPECT_NE(out.str().find(" tsfile="), std::string::npos) << out.str();
    EXPECT_NE(out.str().find(" commit="), std::string::npos) << out.str();
    EXPECT_NE(out.str().find(" built="), std::string::npos) << out.str();
    EXPECT_EQ(out.str().find("unknown"), std::string::npos) << out.str();
}

TEST(CliRequirements, FormatVocabularyIsTableNdjsonCsvOnly) {
    TableFixture f;

    std::ostringstream ndjson_out;
    std::ostringstream ndjson_err;
    EXPECT_EQ(tsfile_cli::run_cli({"cat", "-m", "s1", "--start", "0", "--end",
                                   "0", "-f", "ndjson", f.path},
                                  ndjson_out, ndjson_err),
              0)
        << ndjson_err.str();
    EXPECT_EQ(ndjson_out.str(),
              "{\"time\":\"0\",\"id1\":\"id1_field_1\",\"id2\":"
              "\"id2_field_2\",\"s1\":\"0\"}\n");

    std::ostringstream json_out;
    std::ostringstream json_err;
    EXPECT_EQ(
        tsfile_cli::run_cli({"cat", "-f", "json", f.path}, json_out, json_err),
        1);
    EXPECT_TRUE(json_out.str().empty());

    std::ostringstream tsv_out;
    std::ostringstream tsv_err;
    EXPECT_EQ(
        tsfile_cli::run_cli({"cat", "-f", "tsv", f.path}, tsv_out, tsv_err), 1);
    EXPECT_TRUE(tsv_out.str().empty());
}

TEST(CliRequirements, DuplicateSingletonOptionsAreUsageErrors) {
    TableFixture f;
    std::ostringstream out;
    std::ostringstream err;
    int code = tsfile_cli::run_cli({"cat", "-f", "csv", "-f", "ndjson", f.path},
                                   out, err);
    EXPECT_EQ(code, 1);
    EXPECT_TRUE(out.str().empty());
    EXPECT_NE(err.str().find("--format specified more than once"),
              std::string::npos)
        << err.str();

    const std::vector<std::vector<std::string>> duplicate_singletons = {
        {"cat", "-n", "1", "--limit", "2", f.path},
        {"cat", "--offset", "0", "--offset", "1", f.path},
        {"cat", "--start", "0", "--start", "1", f.path},
        {"cat", "--end", "1", "--end", "2", f.path},
        {"export", "-t", "table1", "--type", "csv", "-o", "a.csv", "--output",
         "b.csv", f.path},
        {"export", "-t", "table1", "--type", "csv", "--output-dir", "a",
         "--output-dir", "b", f.path},
        {"export", "-t", "table1", "--type", "csv", "-o", "a.csv", "--force",
         "--force", f.path},
    };
    for (const std::vector<std::string>& args : duplicate_singletons) {
        std::ostringstream dup_out;
        std::ostringstream dup_err;
        EXPECT_EQ(tsfile_cli::run_cli(args, dup_out, dup_err), 1)
            << dup_err.str();
        EXPECT_TRUE(dup_out.str().empty());
        EXPECT_NE(dup_err.str().find("specified more than once"),
                  std::string::npos)
            << dup_err.str();
    }
}

TEST(CliRequirements, PositionalFileMustBeFinalUnlessAfterDoubleDash) {
    TableFixture f;

    std::ostringstream bad_out;
    std::ostringstream bad_err;
    int bad_code =
        tsfile_cli::run_cli({"cat", f.path, "-f", "csv"}, bad_out, bad_err);
    EXPECT_EQ(bad_code, 1);
    EXPECT_TRUE(bad_out.str().empty());
    EXPECT_NE(bad_err.str().find("Unexpected argument after file"),
              std::string::npos)
        << bad_err.str();

    std::ostringstream ok_out;
    std::ostringstream ok_err;
    int ok_code =
        tsfile_cli::run_cli({"cat", "-m", "s1", "--", f.path}, ok_out, ok_err);
    EXPECT_EQ(ok_code, 0) << ok_err.str();
    EXPECT_TRUE(ok_err.str().empty());
}

TEST(CliRequirements, MeasurementOptionRepeatsAndRejectsCommaLists) {
    TableFixture f;
    std::ostringstream comma_out;
    std::ostringstream comma_err;
    EXPECT_EQ(tsfile_cli::run_cli({"cat", "-m", "s1,s2", f.path}, comma_out,
                                  comma_err),
              1);

    std::ostringstream dup_out;
    std::ostringstream dup_err;
    EXPECT_EQ(tsfile_cli::run_cli({"cat", "-m", "s1", "-m", "s1", f.path},
                                  dup_out, dup_err),
              1);
    EXPECT_NE(dup_err.str().find("specified more than once"), std::string::npos)
        << dup_err.str();
}

TEST(CliRequirements, MetaOnlyReturnsSizeFormatVersionAndModel) {
    TableFixture f;
    std::ostringstream out;
    std::ostringstream err;
    int code = tsfile_cli::run_cli({"meta", "-f", "csv", f.path}, out, err);
    EXPECT_EQ(code, 0) << err.str();
    EXPECT_TRUE(err.str().empty());
    EXPECT_EQ(out.str().substr(
                  0, std::string("size_bytes,format_version,model\n").size()),
              "size_bytes,format_version,model\n")
        << out.str();
    EXPECT_EQ(out.str().find("path"), std::string::npos) << out.str();
    EXPECT_EQ(out.str().find("device_count"), std::string::npos) << out.str();
}

TEST(CliRequirements, LsReturnsModelAndObjectFields) {
    TableFixture f;
    std::ostringstream out;
    std::ostringstream err;
    int code = tsfile_cli::run_cli({"ls", "-f", "csv", f.path}, out, err);
    EXPECT_EQ(code, 0) << err.str();
    EXPECT_EQ(out.str(), "model,object\ntable,table1\n");
}

TEST(CliRequirements, SchemaReturnsFixedSevenFieldContract) {
    TableFixture f;
    std::ostringstream out;
    std::ostringstream err;
    int code = tsfile_cli::run_cli({"schema", "-f", "csv", f.path}, out, err);
    EXPECT_EQ(code, 0) << err.str();
    EXPECT_EQ(out.str().substr(
                  0, std::string("model,object,column,category,data_type,"
                                 "encoding,compression\n")
                         .size()),
              "model,object,column,category,data_type,encoding,compression\n")
        << out.str();
    EXPECT_NE(out.str().find("table,table1,id1,TAG,STRING"), std::string::npos)
        << out.str();
    EXPECT_NE(out.str().find("table,table1,s1,FIELD,INT64"), std::string::npos)
        << out.str();
}

TEST(CliRequirements, HeadCatAndExportRejectOffsetWithZeroLimit) {
    TableFixture f;
    std::string out_path = tsfile_cli_test::unique_temp_path(
        "tsfile_cli_zero_limit_export", ".csv");

    std::ostringstream head_out;
    std::ostringstream head_err;
    EXPECT_EQ(tsfile_cli::run_cli({"head", "-n", "0", "--offset", "1", f.path},
                                  head_out, head_err),
              1);
    EXPECT_TRUE(head_out.str().empty());

    std::ostringstream cat_out;
    std::ostringstream cat_err;
    EXPECT_EQ(tsfile_cli::run_cli({"cat", "-n", "0", "--offset", "1", f.path},
                                  cat_out, cat_err),
              1);
    EXPECT_TRUE(cat_out.str().empty());

    std::ostringstream export_out;
    std::ostringstream export_err;
    EXPECT_EQ(
        tsfile_cli::run_cli({"export", "-t", "table1", "--type", "csv", "-o",
                             out_path, "-n", "0", "--offset", "1", f.path},
                            export_out, export_err),
        1);
    EXPECT_TRUE(export_out.str().empty());
    EXPECT_FALSE(file_exists(out_path));
    std::remove(out_path.c_str());
}

TEST(CliRequirements, HeadAndCatRequireScopeForMultiObjectFiles) {
    MultiTableFixture f;

    std::ostringstream cat_out;
    std::ostringstream cat_err;
    EXPECT_EQ(tsfile_cli::run_cli({"cat", "-m", "s1", "-f", "csv", f.path},
                                  cat_out, cat_err),
              1);
    EXPECT_TRUE(cat_out.str().empty());
    EXPECT_NE(cat_err.str().find("requires -t/--table"), std::string::npos)
        << cat_err.str();

    std::ostringstream head_out;
    std::ostringstream head_err;
    EXPECT_EQ(tsfile_cli::run_cli({"head", "-m", "s1", "-f", "csv", f.path},
                                  head_out, head_err),
              1);
    EXPECT_TRUE(head_out.str().empty());
    EXPECT_NE(head_err.str().find("requires -t/--table"), std::string::npos)
        << head_err.str();
}

TEST(CliRequirements, WriteUsesExplicitTagAndFieldOptions) {
    std::string csv =
        tsfile_cli_test::unique_temp_path("tsfile_cli_req_in", ".csv");
    {
        std::ofstream o(csv.c_str());
        o << "time,id1,s1\n0,dev,0\n1,dev,10\n";
    }
    std::string out_path =
        tsfile_cli_test::unique_temp_path("tsfile_cli_req_out", ".tsfile");

    std::ostringstream wout;
    std::ostringstream werr;
    int wc = tsfile_cli::run_cli(
        {"write", "--table", "t1", "--tag", "id1", "STRING", "--field", "s1",
         "INT64", "-i", csv, "-o", out_path},
        wout, werr);
    EXPECT_EQ(wc, 0) << werr.str();
    EXPECT_TRUE(file_exists(out_path));

    std::ostringstream rout;
    std::ostringstream rerr;
    EXPECT_EQ(tsfile_cli::run_cli({"cat", "-m", "s1", "-f", "csv", out_path},
                                  rout, rerr),
              0)
        << rerr.str();
    EXPECT_EQ(rout.str(), "time,id1,s1\n0,dev,0\n1,dev,10\n");

    std::remove(csv.c_str());
    std::remove(out_path.c_str());
}

TEST(CliRequirements, WriteMapsInputByHeaderName) {
    std::string csv =
        tsfile_cli_test::unique_temp_path("tsfile_cli_header_order", ".csv");
    {
        std::ofstream o(csv.c_str());
        o << "temp,time,site\n21.5,1000,beijing\n22.0,2000,shanghai\n";
    }
    std::string out_path = tsfile_cli_test::unique_temp_path(
        "tsfile_cli_header_order_out", ".tsfile");

    std::ostringstream wout;
    std::ostringstream werr;
    int wc = tsfile_cli::run_cli(
        {"write", "--table", "sensors", "--tag", "site", "STRING", "--field",
         "temp", "FLOAT", "-i", csv, "-o", out_path},
        wout, werr);
    EXPECT_EQ(wc, 0) << werr.str();

    std::ostringstream rout;
    std::ostringstream rerr;
    EXPECT_EQ(tsfile_cli::run_cli(
                  {"cat", "-t", "sensors", "-f", "csv", out_path}, rout, rerr),
              0)
        << rerr.str();
    EXPECT_EQ(rout.str(),
              "time,site,temp\n1000,beijing,21.5\n2000,shanghai,22\n");

    std::remove(csv.c_str());
    std::remove(out_path.c_str());
}

TEST(CliRequirements, WriteRejectsHeaderShapeErrorsBeforeCreatingOutput) {
    struct Case {
        const char* name;
        const char* content;
        const char* needle;
    };
    const Case cases[] = {
        {"missing", "time,site\n1000,beijing\n", "missing required column"},
        {"undeclared", "time,site,temp,status\n1000,beijing,21.5,true\n",
         "undeclared column"},
        {"duplicate", "time,site,temp,TEMP\n1000,beijing,21.5,22.0\n",
         "conflict"},
    };
    for (const Case& c : cases) {
        std::string csv = tsfile_cli_test::unique_temp_path(
            std::string("tsfile_cli_header_") + c.name, ".csv");
        {
            std::ofstream o(csv.c_str());
            o << c.content;
        }
        std::string out_path = tsfile_cli_test::unique_temp_path(
            std::string("tsfile_cli_header_out_") + c.name, ".tsfile");

        std::ostringstream out;
        std::ostringstream err;
        int code = tsfile_cli::run_cli(
            {"write", "--table", "sensors", "--tag", "site", "STRING",
             "--field", "temp", "FLOAT", "-i", csv, "-o", out_path},
            out, err);
        EXPECT_EQ(code, 2) << c.name << " " << err.str();
        EXPECT_TRUE(out.str().empty());
        EXPECT_NE(err.str().find(c.needle), std::string::npos)
            << c.name << " " << err.str();
        EXPECT_FALSE(file_exists(out_path));

        std::remove(csv.c_str());
        std::remove(out_path.c_str());
    }
}

TEST(CliRequirements, WriteAppliesAndValidatesTypePhysicalOverrides) {
    std::string csv =
        tsfile_cli_test::unique_temp_path("tsfile_cli_type_override", ".csv");
    {
        std::ofstream o(csv.c_str());
        o << "time,site,temp,humidity\n"
             "1000,beijing,21.0,40.5\n"
             "2000,beijing,21.5,41.0\n";
    }
    std::string out_path = tsfile_cli_test::unique_temp_path(
        "tsfile_cli_type_override_out", ".tsfile");

    std::ostringstream wout;
    std::ostringstream werr;
    int wc = tsfile_cli::run_cli(
        {"write",      "--table",      "sensors",  "--tag",
         "site",       "STRING",       "--field",  "temp",
         "FLOAT",      "--field",      "humidity", "FLOAT",
         "--encoding", "FLOAT",        "GORILLA",  "--compression",
         "FLOAT",      "UNCOMPRESSED", "-i",       csv,
         "-o",         out_path},
        wout, werr);
    EXPECT_EQ(wc, 0) << werr.str();

    std::ostringstream schema_out;
    std::ostringstream schema_err;
    EXPECT_EQ(
        tsfile_cli::run_cli({"schema", "-t", "sensors", "-f", "csv", out_path},
                            schema_out, schema_err),
        0)
        << schema_err.str();
    EXPECT_NE(schema_out.str().find(
                  "table,sensors,temp,FIELD,FLOAT,GORILLA,UNCOMPRESSED\n"),
              std::string::npos)
        << schema_out.str();
    EXPECT_NE(schema_out.str().find(
                  "table,sensors,humidity,FIELD,FLOAT,GORILLA,UNCOMPRESSED\n"),
              std::string::npos)
        << schema_out.str();

    std::ostringstream dup_out;
    std::ostringstream dup_err;
    EXPECT_EQ(tsfile_cli::run_cli(
                  {"write", "--table", "sensors", "--field", "temp", "FLOAT",
                   "--encoding", "FLOAT", "GORILLA", "--encoding", "FLOAT",
                   "PLAIN", "--stdin", "-o", "unused.tsfile"},
                  dup_out, dup_err),
              1);
    EXPECT_NE(dup_err.str().find("specified more than once"), std::string::npos)
        << dup_err.str();

    std::ostringstream unused_out;
    std::ostringstream unused_err;
    EXPECT_EQ(tsfile_cli::run_cli({"write", "--table", "sensors", "--field",
                                   "temp", "FLOAT", "--encoding", "DOUBLE",
                                   "GORILLA", "--stdin", "-o", "unused.tsfile"},
                                  unused_out, unused_err),
              1);
    EXPECT_NE(unused_err.str().find("not used"), std::string::npos)
        << unused_err.str();

    std::ostringstream bad_out;
    std::ostringstream bad_err;
    EXPECT_EQ(tsfile_cli::run_cli({"write", "--table", "binary_data", "--field",
                                   "payload", "BLOB", "--encoding", "BLOB",
                                   "GORILLA", "--stdin", "-o", "unused.tsfile"},
                                  bad_out, bad_err),
              1);
    EXPECT_NE(bad_err.str().find("not supported"), std::string::npos)
        << bad_err.str();

    std::remove(csv.c_str());
    std::remove(out_path.c_str());
}

TEST(CliRequirements, WriteRejectsExistingOutputWithoutTruncating) {
    std::string csv =
        tsfile_cli_test::unique_temp_path("tsfile_cli_existing_in", ".csv");
    {
        std::ofstream o(csv.c_str());
        o << "time,s1\n0,10\n";
    }
    std::string out_path =
        tsfile_cli_test::unique_temp_path("tsfile_cli_existing_out", ".tsfile");
    {
        std::ofstream o(out_path.c_str());
        o << "keep-me";
    }

    std::ostringstream out;
    std::ostringstream err;
    int code = tsfile_cli::run_cli({"write", "--table", "t1", "--field", "s1",
                                    "INT64", "-i", csv, "-o", out_path},
                                   out, err);
    EXPECT_EQ(code, 3);
    EXPECT_EQ(read_file(out_path), "keep-me");

    std::remove(csv.c_str());
    std::remove(out_path.c_str());
}

TEST(CliRequirements, WriteRejectsNonRegularInputBeforeCreatingOutput) {
#ifndef _WIN32
    std::string dir =
        tsfile_cli_test::unique_temp_path("tsfile_cli_input_dir", "");
    ASSERT_EQ(mkdir(dir.c_str(), 0777), 0);
    std::string out_path = tsfile_cli_test::unique_temp_path(
        "tsfile_cli_input_dir_out", ".tsfile");

    std::ostringstream out;
    std::ostringstream err;
    int code = tsfile_cli::run_cli({"write", "--table", "t1", "--field", "s1",
                                    "INT64", "-i", dir, "-o", out_path},
                                   out, err);
    EXPECT_EQ(code, 2);
    EXPECT_FALSE(file_exists(out_path));

    rmdir(dir.c_str());
#endif
}

TEST(CliRequirements, WriteRejectsNonCanonicalTimeLexemesAsInputErrors) {
    const char* bad_times[] = {"+1", "01", "-0"};
    for (const char* bad_time : bad_times) {
        std::string csv =
            tsfile_cli_test::unique_temp_path("tsfile_cli_bad_time", ".csv");
        {
            std::ofstream o(csv.c_str());
            o << "time,s1\n" << bad_time << ",10\n";
        }
        std::string out_path = tsfile_cli_test::unique_temp_path(
            "tsfile_cli_bad_time_out", ".tsfile");
        std::ostringstream out;
        std::ostringstream err;
        int code =
            tsfile_cli::run_cli({"write", "--table", "t1", "--field", "s1",
                                 "INT64", "-i", csv, "-o", out_path},
                                out, err);
        EXPECT_EQ(code, 2) << bad_time << " " << err.str();
        EXPECT_FALSE(file_exists(out_path)) << bad_time;
        std::remove(csv.c_str());
        std::remove(out_path.c_str());
    }
}

TEST(CliRequirements, WriteTargetFailuresAreRuntimeErrors) {
    std::string csv =
        tsfile_cli_test::unique_temp_path("tsfile_cli_target", ".csv");
    {
        std::ofstream o(csv.c_str(), std::ios::binary);
        o << "time,s1\n0,1\n";
    }

    std::ostringstream same_out;
    std::ostringstream same_err;
    EXPECT_EQ(tsfile_cli::run_cli({"write", "--table", "t1", "--field", "s1",
                                   "INT64", "-i", csv, "-o", csv},
                                  same_out, same_err),
              3);
    EXPECT_TRUE(same_out.str().empty());
    EXPECT_NE(same_err.str().find("same as the input"), std::string::npos)
        << same_err.str();
    EXPECT_EQ(read_file(csv), "time,s1\n0,1\n");

    std::string parent =
        tsfile_cli_test::unique_temp_path("tsfile_cli_missing_parent", "");
    std::string child = parent + "/out.tsfile";
    std::ostringstream parent_out;
    std::ostringstream parent_err;
    EXPECT_EQ(tsfile_cli::run_cli({"write", "--table", "t1", "--field", "s1",
                                   "INT64", "-i", csv, "-o", child},
                                  parent_out, parent_err),
              3);
    EXPECT_TRUE(parent_out.str().empty());
    EXPECT_NE(parent_err.str().find("cannot create output"), std::string::npos)
        << parent_err.str();
    EXPECT_FALSE(file_exists(child));

    std::remove(csv.c_str());
}

TEST(CliRequirements, WriteCsvNullAndEmptyStringRemainDistinctTags) {
    std::string csv =
        tsfile_cli_test::unique_temp_path("tsfile_cli_tag_null", ".csv");
    {
        std::ofstream o(csv.c_str());
        o << "time,site,temp\n1000,\\N,21.0\n1000,\"\",22.0\n";
    }
    std::string out_path =
        tsfile_cli_test::unique_temp_path("tsfile_cli_tag_null_out", ".tsfile");
    std::ostringstream out;
    std::ostringstream err;
    ASSERT_EQ(tsfile_cli::run_cli(
                  {"write", "--table", "sensors", "--tag", "site", "STRING",
                   "--field", "temp", "FLOAT", "-i", csv, "-o", out_path},
                  out, err),
              0)
        << err.str();

    std::ostringstream cat_out;
    std::ostringstream cat_err;
    ASSERT_EQ(
        tsfile_cli::run_cli({"cat", "-t", "sensors", "-f", "ndjson", out_path},
                            cat_out, cat_err),
        0)
        << cat_err.str();
    EXPECT_NE(cat_out.str().find("\"site\":null"), std::string::npos)
        << cat_out.str();
    EXPECT_NE(cat_out.str().find("\"site\":\"\""), std::string::npos)
        << cat_out.str();
    EXPECT_NE(cat_out.str().find("\"temp\":21"), std::string::npos)
        << cat_out.str();
    EXPECT_NE(cat_out.str().find("\"temp\":22"), std::string::npos)
        << cat_out.str();

    std::ostringstream count_out;
    std::ostringstream count_err;
    ASSERT_EQ(tsfile_cli::run_cli({"count", "-t", "sensors", "-m", "site", "-f",
                                   "csv", out_path},
                                  count_out, count_err),
              0)
        << count_err.str();
    EXPECT_NE(count_out.str().find("table,sensors,site,TAG,2,2"),
              std::string::npos)
        << count_out.str();

    std::remove(csv.c_str());
    std::remove(out_path.c_str());
}

TEST(CliRequirements, WriteRejectsUnterminatedQuotedCsvField) {
    std::string csv =
        tsfile_cli_test::unique_temp_path("tsfile_cli_unclosed_quote", ".csv");
    {
        std::ofstream o(csv.c_str());
        o << "time,site,temp\n1000,\"beijing,21.0\n";
    }
    std::string out_path = tsfile_cli_test::unique_temp_path(
        "tsfile_cli_unclosed_quote_out", ".tsfile");
    std::ostringstream out;
    std::ostringstream err;
    EXPECT_EQ(tsfile_cli::run_cli(
                  {"write", "--table", "sensors", "--tag", "site", "STRING",
                   "--field", "temp", "FLOAT", "-i", csv, "-o", out_path},
                  out, err),
              2);
    EXPECT_TRUE(out.str().empty());
    EXPECT_NE(err.str().find("unterminated quoted CSV field"),
              std::string::npos)
        << err.str();
    EXPECT_FALSE(file_exists(out_path));

    std::remove(csv.c_str());
    std::remove(out_path.c_str());
}

TEST(CliRequirements, LegacyColumnsOptionIsRejected) {
    std::ostringstream out;
    std::ostringstream err;
    int code = tsfile_cli::run_cli({"write", "--table", "t1", "--columns",
                                    "legacy", "-o", "x.tsfile", "--stdin"},
                                   out, err);
    EXPECT_EQ(code, 1);
    EXPECT_TRUE(out.str().empty());
    EXPECT_NE(err.str().find("Unknown flag: --columns"), std::string::npos)
        << err.str();
}

TEST(CliRequirements, WriteRejectsImplicitInputAndFormatFlag) {
    std::ostringstream implicit_out;
    std::ostringstream implicit_err;
    EXPECT_EQ(tsfile_cli::run_cli({"write", "--table", "t1", "--field", "s1",
                                   "INT64", "-o", "x.tsfile", "in.csv"},
                                  implicit_out, implicit_err),
              1);
    EXPECT_NE(
        implicit_err.str().find("choose exactly one of --input or --stdin"),
        std::string::npos)
        << implicit_err.str();

    std::ostringstream format_out;
    std::ostringstream format_err;
    EXPECT_EQ(
        tsfile_cli::run_cli({"write", "--table", "t1", "--field", "s1", "INT64",
                             "-f", "csv", "--stdin", "-o", "x.tsfile"},
                            format_out, format_err),
        1);
    EXPECT_NE(format_err.str().find("--format is not valid"), std::string::npos)
        << format_err.str();
}

TEST(CliRequirements, ExportWritesSingleObjectAtomically) {
    TableFixture f;
    std::string out_path =
        tsfile_cli_test::unique_temp_path("tsfile_cli_export", ".csv");

    std::ostringstream out;
    std::ostringstream err;
    int code = tsfile_cli::run_cli({"export", "-t", "table1", "-o", out_path,
                                    "--type", "csv", "-m", "s1", f.path},
                                   out, err);
    EXPECT_EQ(code, 0) << err.str();
    EXPECT_TRUE(out.str().empty());

    std::ostringstream cat_out;
    std::ostringstream cat_err;
    EXPECT_EQ(tsfile_cli::run_cli(
                  {"cat", "-t", "table1", "-m", "s1", "-f", "csv", f.path},
                  cat_out, cat_err),
              0)
        << cat_err.str();
    EXPECT_EQ(read_file(out_path), cat_out.str());

    std::remove(out_path.c_str());
}

#ifndef _WIN32
TEST(CliRequirements, ExportForceRejectsSymlinkAndSpecialTargets) {
    TableFixture f;
    std::string sentinel =
        tsfile_cli_test::unique_temp_path("tsfile_cli_export_sentinel", ".txt");
    std::string symlink_path =
        tsfile_cli_test::unique_temp_path("tsfile_cli_export_link", ".csv");
    {
        std::ofstream file(sentinel.c_str());
        file << "sentinel";
    }
    ASSERT_EQ(symlink(sentinel.c_str(), symlink_path.c_str()), 0);

    std::ostringstream link_out;
    std::ostringstream link_err;
    EXPECT_EQ(tsfile_cli::run_cli({"export", "-t", "table1", "-o", symlink_path,
                                   "--type", "csv", "--force", f.path},
                                  link_out, link_err),
              3);
    EXPECT_EQ(read_file(sentinel), "sentinel");

    std::string fifo_path =
        tsfile_cli_test::unique_temp_path("tsfile_cli_export_fifo", ".csv");
    ASSERT_EQ(mkfifo(fifo_path.c_str(), 0600), 0);
    std::ostringstream fifo_out;
    std::ostringstream fifo_err;
    EXPECT_EQ(tsfile_cli::run_cli({"export", "-t", "table1", "-o", fifo_path,
                                   "--type", "csv", "--force", f.path},
                                  fifo_out, fifo_err),
              3);

    std::remove(symlink_path.c_str());
    std::remove(sentinel.c_str());
    std::remove(fifo_path.c_str());
}
#endif

TEST(CliRequirements, ExportWritesMultiObjectManifestAndNumberedFiles) {
    MultiTableFixture f;
    std::string dir =
        tsfile_cli_test::unique_temp_path("tsfile_cli_multi_export", "");

    std::ostringstream out;
    std::ostringstream err;
    int code = tsfile_cli::run_cli(
        {"export", "-t", "sensors_a", "-t", "sensors_b", "--output-dir", dir,
         "--type", "csv", "-m", "s1", f.path},
        out, err);
    EXPECT_EQ(code, 0) << err.str();
    EXPECT_TRUE(out.str().empty());
    EXPECT_EQ(read_file(dir + "/0001.csv"),
              "time,id1,s1\n0,sensors_a_tag,10\n");
    EXPECT_EQ(read_file(dir + "/0002.csv"),
              "time,id1,s1\n0,sensors_b_tag,20\n");
    std::string manifest = read_file(dir + "/_manifest.json");
    EXPECT_NE(manifest.find("\"complete\": true"), std::string::npos)
        << manifest;
    EXPECT_NE(manifest.find("\"file\":\"0001.csv\""), std::string::npos)
        << manifest;
    EXPECT_NE(manifest.find("\"object\":\"sensors_b\""), std::string::npos)
        << manifest;
    EXPECT_NE(manifest.find("\"rows\":\"1\""), std::string::npos) << manifest;

    std::remove((dir + "/0001.csv").c_str());
    std::remove((dir + "/0002.csv").c_str());
    std::remove((dir + "/_manifest.json").c_str());
#ifndef _WIN32
    rmdir(dir.c_str());
#endif
}

TEST(CliRequirements, MultipleTagFiltersRequireAndHonorTagMatch) {
    std::string path = tsfile_cli_test::write_tag_filter_fixture();
    std::ostringstream missing_out;
    std::ostringstream missing_err;
    EXPECT_EQ(tsfile_cli::run_cli(
                  {"cat", "-m", "s1", "--tag-filter", "id1", "eq", "dev_a",
                   "--tag-filter", "id1", "eq", "dev_c", "-f", "csv", path},
                  missing_out, missing_err),
              1);

    std::ostringstream out;
    std::ostringstream err;
    EXPECT_EQ(
        tsfile_cli::run_cli({"cat", "-m", "s1", "--tag-filter", "id1", "eq",
                             "dev_a", "--tag-filter", "id1", "eq", "dev_c",
                             "--tag-match", "any", "-f", "csv", path},
                            out, err),
        0)
        << err.str();
    EXPECT_EQ(out.str(), "time,id1,s1\n0,dev_a,10\n3,dev_c,40\n");
    std::remove(path.c_str());
}

TEST(CliRequirements, SketchRejectsRegularResultFormat) {
    TableFixture f;
    std::ostringstream out;
    std::ostringstream err;
    int code = tsfile_cli::run_cli({"sketch", "-f", "csv", f.path}, out, err);
    EXPECT_EQ(code, 1);
    EXPECT_EQ(out.str(), "");
    EXPECT_EQ(err.str(),
              "Error: sketch does not accept --format; its output follows "
              "printSketch\n" +
                  global_usage());
}

TEST(CliRequirements, SketchWritesStdoutAndAtomicOutput) {
    TableFixture f;
    std::ostringstream stdout_out;
    std::ostringstream stdout_err;
    ASSERT_EQ(tsfile_cli::run_cli({"sketch", f.path}, stdout_out, stdout_err),
              0)
        << stdout_err.str();
    EXPECT_EQ(stdout_err.str(), "");

    std::string output =
        tsfile_cli_test::unique_temp_path("tsfile_cli_sketch", ".txt");
    std::ostringstream file_out;
    std::ostringstream file_err;
    ASSERT_EQ(tsfile_cli::run_cli({"sketch", "-o", output, f.path}, file_out,
                                  file_err),
              0)
        << file_err.str();
    EXPECT_EQ(file_out.str(), "");
    EXPECT_EQ(file_err.str(), "");
    EXPECT_EQ(read_file(output), stdout_out.str());

    const std::string sentinel = "do not replace";
    {
        std::ofstream existing(output.c_str(), std::ios::binary);
        existing << sentinel;
    }
    std::ostringstream no_force_out;
    std::ostringstream no_force_err;
    EXPECT_EQ(tsfile_cli::run_cli({"sketch", "-o", output, f.path},
                                  no_force_out, no_force_err),
              3);
    EXPECT_EQ(no_force_out.str(), "");
    EXPECT_EQ(no_force_err.str(),
              "Error: output target '" + output +
                  "' already exists; use --force to replace a regular file\n");
    EXPECT_EQ(read_file(output), sentinel);

    std::ostringstream force_out;
    std::ostringstream force_err;
    ASSERT_EQ(tsfile_cli::run_cli({"sketch", "-o", output, "--force", f.path},
                                  force_out, force_err),
              0)
        << force_err.str();
    EXPECT_EQ(force_out.str(), "");
    EXPECT_EQ(force_err.str(), "");
    EXPECT_EQ(read_file(output), stdout_out.str());

    const std::string source_before = read_file(f.path);
    std::ostringstream alias_out;
    std::ostringstream alias_err;
    EXPECT_EQ(tsfile_cli::run_cli({"sketch", "-o", f.path, "--force", f.path},
                                  alias_out, alias_err),
              3);
    EXPECT_EQ(alias_out.str(), "");
    EXPECT_EQ(alias_err.str(), "Error: output target '" + f.path +
                                   "' is the same as the input file '" +
                                   f.path + "'\n");
    EXPECT_EQ(read_file(f.path), source_before);
    std::remove(output.c_str());
}

TEST(CliRequirements, ModelDetectionPrefersTableSchemaAndFallsBackToTree) {
    TableFixture table;
    storage::TsFileReader table_reader;
    ASSERT_EQ(table_reader.open(table.path), common::E_OK);
    EXPECT_FALSE(table_reader.get_all_table_schemas().empty());
    EXPECT_FALSE(table_reader.get_all_device_ids().empty());
    table_reader.close();

    std::ostringstream table_out;
    std::ostringstream table_err;
    ASSERT_EQ(tsfile_cli::run_cli({"ls", "-f", "csv", table.path}, table_out,
                                  table_err),
              0)
        << table_err.str();
    EXPECT_EQ(table_out.str(), "model,object\ntable,table1\n");

    std::string tree_path = tsfile_cli_test::write_sparse_tree_fixture();
    storage::TsFileReader tree_reader;
    ASSERT_EQ(tree_reader.open(tree_path), common::E_OK);
    EXPECT_TRUE(tree_reader.get_all_table_schemas().empty());
    EXPECT_FALSE(tree_reader.get_all_device_ids().empty());
    tree_reader.close();

    std::ostringstream tree_out;
    std::ostringstream tree_err;
    ASSERT_EQ(
        tsfile_cli::run_cli({"ls", "-f", "csv", tree_path}, tree_out, tree_err),
        0)
        << tree_err.str();
    EXPECT_EQ(tree_out.str(), "model,object\ntree,root.test.d1\n");
    std::remove(tree_path.c_str());
}

namespace {

std::string drain_byte_stream(common::ByteStream& bs) {
    std::string out(bs.total_size(), '\0');
    uint32_t read_len = 0;
    if (!out.empty()) {
        bs.read_buf(&out[0], static_cast<uint32_t>(out.size()), read_len);
    }
    return out;
}

}  // namespace

TEST(CliRequirements, SketchLayoutHandles64BitChunkAdvanceWithoutWraparound) {
    // Construct a sparse TsFile where chunk.header_size +
    // chunk.header.data_size_ equals 2^32 (wraps to 0 in uint32_t arithmetic).
    // SketchLayout::scan_data_area must advance in 64-bit arithmetic instead of
    // looping indefinitely.
    const std::string path =
        tsfile_cli_test::unique_temp_path("tsfile_sketch_wrap", ".tsfile");

    common::ByteStream group_bs(64, common::MOD_DEFAULT);
    ASSERT_EQ(common::SerializationUtil::write_char(
                  storage::CHUNK_GROUP_HEADER_MARKER, group_bs),
              common::E_OK);
    storage::StringArrayDeviceID dev("d1");
    ASSERT_EQ(dev.serialize(group_bs), common::E_OK);
    const std::string group_bytes = drain_byte_stream(group_bs);

    storage::ChunkHeader header;
    header.chunk_type_ = storage::ONLY_ONE_PAGE_CHUNK_HEADER_MARKER;
    header.measurement_name_ = "s1";
    header.data_size_ = 0xFFFFFFFFu;
    header.data_type_ = common::INT32;
    header.compression_type_ = common::UNCOMPRESSED;
    header.encoding_type_ = common::PLAIN;

    common::ByteStream probe_bs(64, common::MOD_DEFAULT);
    ASSERT_EQ(header.serialize_to(probe_bs), common::E_OK);
    const uint32_t header_size = probe_bs.total_size();
    ASSERT_GT(header_size, 0u);
    header.data_size_ = static_cast<uint32_t>(0x100000000ULL - header_size);

    common::ByteStream header_bs(64, common::MOD_DEFAULT);
    ASSERT_EQ(header.serialize_to(header_bs), common::E_OK);
    ASSERT_EQ(header_bs.total_size(), header_size);
    const std::string header_bytes = drain_byte_stream(header_bs);

    common::ByteStream meta_bs(64, common::MOD_DEFAULT);
    ASSERT_EQ(common::SerializationUtil::write_var_uint(0, meta_bs),
              common::E_OK);
    ASSERT_EQ(common::SerializationUtil::write_var_uint(0, meta_bs),
              common::E_OK);
    ASSERT_EQ(common::SerializationUtil::write_i64(0, meta_bs), common::E_OK);
    ASSERT_EQ(common::SerializationUtil::write_var_uint(0, meta_bs),
              common::E_OK);
    ASSERT_EQ(common::SerializationUtil::write_var_int(0, meta_bs),
              common::E_OK);
    const std::string meta_bytes = drain_byte_stream(meta_bs);

    common::ByteStream tail_bs(16, common::MOD_DEFAULT);
    ASSERT_EQ(common::SerializationUtil::write_ui32(
                  static_cast<uint32_t>(meta_bytes.size()), tail_bs),
              common::E_OK);
    const std::string tail_size_bytes = drain_byte_stream(tail_bs);

    const int64_t chunk_offset = tsfile_cli::kSketchFileHeaderSize +
                                 static_cast<int64_t>(group_bytes.size());
    const int64_t sep_offset = chunk_offset +
                               static_cast<int64_t>(header_size) +
                               static_cast<int64_t>(header.data_size_);

    {
        std::ofstream out(path.c_str(), std::ios::binary | std::ios::trunc);
        ASSERT_TRUE(out.good());
#ifdef _WIN32
        // Seeking alone does not make a Windows file sparse. Mark the open
        // fixture before writing beyond the 4 GiB gap to avoid allocating it.
        HANDLE file = CreateFileA(
            path.c_str(), GENERIC_WRITE, FILE_SHARE_READ | FILE_SHARE_WRITE,
            nullptr, OPEN_EXISTING, FILE_ATTRIBUTE_NORMAL, nullptr);
        ASSERT_NE(file, INVALID_HANDLE_VALUE) << GetLastError();
        DWORD bytes_returned = 0;
        const BOOL sparse =
            DeviceIoControl(file, FSCTL_SET_SPARSE, nullptr, 0, nullptr, 0,
                            &bytes_returned, nullptr);
        const DWORD sparse_error = sparse ? ERROR_SUCCESS : GetLastError();
        ASSERT_TRUE(CloseHandle(file)) << GetLastError();
        if (!sparse) {
            out.close();
            std::remove(path.c_str());
            if (sparse_error == ERROR_INVALID_FUNCTION ||
                sparse_error == ERROR_NOT_SUPPORTED) {
                GTEST_SKIP() << "The test volume does not support sparse files "
                             << "(Windows error " << sparse_error << ").";
            }
            FAIL() << "FSCTL_SET_SPARSE failed with Windows error "
                   << sparse_error;
        }
#endif
        out.write(storage::MAGIC_STRING_TSFILE,
                  storage::MAGIC_STRING_TSFILE_LEN);
        const char version = storage::VERSION_NUM_BYTE;
        out.write(&version, 1);
        out.write(group_bytes.data(),
                  static_cast<std::streamsize>(group_bytes.size()));
        out.write(header_bytes.data(),
                  static_cast<std::streamsize>(header_bytes.size()));
        out.seekp(static_cast<std::streamoff>(sep_offset));
        ASSERT_TRUE(out.good());
        const char sep = storage::SEPARATOR_MARKER;
        out.write(&sep, 1);
        out.write(meta_bytes.data(),
                  static_cast<std::streamsize>(meta_bytes.size()));
        out.write(tail_size_bytes.data(),
                  static_cast<std::streamsize>(tail_size_bytes.size()));
        out.write(storage::MAGIC_STRING_TSFILE,
                  storage::MAGIC_STRING_TSFILE_LEN);
        ASSERT_TRUE(out.good());
    }

    tsfile_cli::SketchLayout layout;
    ASSERT_EQ(layout.load_file(path), common::E_OK);
    EXPECT_EQ(layout.scan_data_area(), common::E_OK);
    ASSERT_EQ(layout.groups_.size(), 1u);
    EXPECT_EQ(layout.groups_[0].chunks.size(), 1u);
    EXPECT_EQ(layout.separator_offset_, sep_offset);
    EXPECT_FALSE(layout.blockers_.empty());
    layout.close();
    std::remove(path.c_str());
}

TEST(CliRequirements, SketchLayoutRejectsCyclicMetadataIndexNode) {
    // Construct a TsFile whose root INTERNAL_DEVICE MetaIndexNode points to a
    // child INTERNAL_DEVICE node whose own child offset points back to itself.
    const std::string path =
        tsfile_cli_test::unique_temp_path("tsfile_sketch_cycle", ".tsfile");

    common::PageArena pa;
    pa.init(1024, common::MOD_DEFAULT);
    const int64_t node_offset = tsfile_cli::kSketchFileHeaderSize + 1;

    auto make_internal_node_bytes = [&](int64_t child_offset,
                                        int64_t end_offset) {
        storage::MetaIndexNode node(&pa);
        node.node_type_ = storage::INTERNAL_DEVICE;
        node.end_offset_ = end_offset;
        std::shared_ptr<storage::IDeviceID> dev =
            std::make_shared<storage::StringArrayDeviceID>("d1");
        node.children_.push_back(
            std::make_shared<storage::DeviceMetaIndexEntry>(dev, child_offset));
        common::ByteStream bs(128, common::MOD_DEFAULT);
        EXPECT_EQ(node.serialize_to(bs), common::E_OK);
        return drain_byte_stream(bs);
    };

    const std::string probe_node =
        make_internal_node_bytes(node_offset, node_offset + 64);
    const int64_t node_end =
        node_offset + static_cast<int64_t>(probe_node.size());
    const std::string cyclic_node =
        make_internal_node_bytes(node_offset, node_end);
    ASSERT_EQ(cyclic_node.size(), probe_node.size());

    common::ByteStream meta_bs(256, common::MOD_DEFAULT);
    ASSERT_EQ(common::SerializationUtil::write_var_uint(1, meta_bs),
              common::E_OK);
    ASSERT_EQ(
        common::SerializationUtil::write_var_str(std::string("t1"), meta_bs),
        common::E_OK);
    ASSERT_EQ(meta_bs.write_buf(cyclic_node.data(),
                                static_cast<uint32_t>(cyclic_node.size())),
              common::E_OK);
    ASSERT_EQ(common::SerializationUtil::write_var_uint(0, meta_bs),
              common::E_OK);
    ASSERT_EQ(common::SerializationUtil::write_i64(node_offset, meta_bs),
              common::E_OK);
    ASSERT_EQ(common::SerializationUtil::write_var_uint(0, meta_bs),
              common::E_OK);
    ASSERT_EQ(common::SerializationUtil::write_var_int(0, meta_bs),
              common::E_OK);
    const std::string meta_bytes = drain_byte_stream(meta_bs);

    common::ByteStream tail_bs(16, common::MOD_DEFAULT);
    ASSERT_EQ(common::SerializationUtil::write_ui32(
                  static_cast<uint32_t>(meta_bytes.size()), tail_bs),
              common::E_OK);
    const std::string tail_size_bytes = drain_byte_stream(tail_bs);

    {
        std::ofstream out(path.c_str(), std::ios::binary | std::ios::trunc);
        ASSERT_TRUE(out.good());
        out.write(storage::MAGIC_STRING_TSFILE,
                  storage::MAGIC_STRING_TSFILE_LEN);
        const char version = storage::VERSION_NUM_BYTE;
        out.write(&version, 1);
        const char sep = storage::SEPARATOR_MARKER;
        out.write(&sep, 1);
        out.write(cyclic_node.data(),
                  static_cast<std::streamsize>(cyclic_node.size()));
        out.write(meta_bytes.data(),
                  static_cast<std::streamsize>(meta_bytes.size()));
        out.write(tail_size_bytes.data(),
                  static_cast<std::streamsize>(tail_size_bytes.size()));
        out.write(storage::MAGIC_STRING_TSFILE,
                  storage::MAGIC_STRING_TSFILE_LEN);
        ASSERT_TRUE(out.good());
    }

    tsfile_cli::SketchLayout layout;
    ASSERT_EQ(layout.load_file(path), common::E_OK);
    EXPECT_EQ(layout.collect_metadata_layout(), common::E_TSFILE_CORRUPTED);
    layout.close();

    std::ostringstream stdout_out;
    std::ostringstream stdout_err;
    EXPECT_EQ(tsfile_cli::run_cli({"sketch", path}, stdout_out, stdout_err),
              tsfile_cli::kExitFile);
    EXPECT_NE(stdout_out.str().find("[Blockers]"), std::string::npos);
    EXPECT_NE(stdout_out.str().find("metadata layout parsing stopped"),
              std::string::npos);
    EXPECT_EQ(stdout_out.str().find("IndexOfTimerseriesIndex Tree"),
              std::string::npos);
    EXPECT_NE(stdout_err.str().find("Cannot load file"), std::string::npos);

    const std::string output =
        tsfile_cli_test::unique_temp_path("tsfile_sketch_cycle", ".txt");
    std::ostringstream file_out;
    std::ostringstream file_err;
    EXPECT_EQ(
        tsfile_cli::run_cli({"sketch", "-o", output, path}, file_out, file_err),
        tsfile_cli::kExitFile);
    EXPECT_TRUE(file_out.str().empty());
    EXPECT_NE(file_err.str().find("Cannot load file"), std::string::npos);
    EXPECT_FALSE(file_exists(output));
    std::remove(output.c_str());
    std::remove(path.c_str());
}

TEST(CliRequirements, SketchLayoutRejectsCycleAtPhysicalRootOffset) {
    const std::string path = tsfile_cli_test::unique_temp_path(
        "tsfile_sketch_root_cycle", ".tsfile");
    const int64_t metadata_offset = tsfile_cli::kSketchFileHeaderSize + 1;

    common::ByteStream meta_bs(256, common::MOD_DEFAULT);
    ASSERT_EQ(common::SerializationUtil::write_var_uint(1, meta_bs),
              common::E_OK);
    ASSERT_EQ(
        common::SerializationUtil::write_var_str(std::string("t1"), meta_bs),
        common::E_OK);
    const int64_t root_offset = metadata_offset + meta_bs.total_size();

    common::PageArena pa;
    pa.init(1024, common::MOD_DEFAULT);
    storage::MetaIndexNode root(&pa);
    root.node_type_ = storage::INTERNAL_DEVICE;
    root.children_.push_back(std::make_shared<storage::DeviceMetaIndexEntry>(
        std::make_shared<storage::StringArrayDeviceID>("d1"), root_offset));
    common::ByteStream probe_bs(128, common::MOD_DEFAULT);
    ASSERT_EQ(root.serialize_to(probe_bs), common::E_OK);
    root.end_offset_ = root_offset + probe_bs.total_size();
    ASSERT_EQ(root.serialize_to(meta_bs), common::E_OK);
    ASSERT_EQ(common::SerializationUtil::write_var_uint(0, meta_bs),
              common::E_OK);
    ASSERT_EQ(common::SerializationUtil::write_i64(metadata_offset, meta_bs),
              common::E_OK);
    ASSERT_EQ(common::SerializationUtil::write_var_uint(0, meta_bs),
              common::E_OK);
    ASSERT_EQ(common::SerializationUtil::write_var_int(0, meta_bs),
              common::E_OK);
    const std::string meta_bytes = drain_byte_stream(meta_bs);

    common::ByteStream tail_bs(16, common::MOD_DEFAULT);
    ASSERT_EQ(common::SerializationUtil::write_ui32(
                  static_cast<uint32_t>(meta_bytes.size()), tail_bs),
              common::E_OK);
    const std::string tail_size_bytes = drain_byte_stream(tail_bs);
    {
        std::ofstream out(path.c_str(), std::ios::binary | std::ios::trunc);
        ASSERT_TRUE(out.good());
        out.write(storage::MAGIC_STRING_TSFILE,
                  storage::MAGIC_STRING_TSFILE_LEN);
        const char version = storage::VERSION_NUM_BYTE;
        out.write(&version, 1);
        const char sep = storage::SEPARATOR_MARKER;
        out.write(&sep, 1);
        out.write(meta_bytes.data(),
                  static_cast<std::streamsize>(meta_bytes.size()));
        out.write(tail_size_bytes.data(),
                  static_cast<std::streamsize>(tail_size_bytes.size()));
        out.write(storage::MAGIC_STRING_TSFILE,
                  storage::MAGIC_STRING_TSFILE_LEN);
        ASSERT_TRUE(out.good());
    }

    tsfile_cli::SketchLayout layout;
    ASSERT_EQ(layout.load_file(path), common::E_OK);
    ASSERT_EQ(layout.footer_.roots.size(), 1u);
    const int64_t display_offset = layout.footer_.roots[0].node_offset;
    ASSERT_NE(display_offset, root_offset);
    EXPECT_EQ(layout.collect_metadata_layout(), common::E_TSFILE_CORRUPTED);
    // Reject the root reference before reading and collecting the root again,
    // but retain the Java-compatible display offset in the sketch layout.
    ASSERT_EQ(layout.metadata_nodes_.size(), 1u);
    EXPECT_EQ(layout.metadata_nodes_[0].offset, display_offset);
    EXPECT_EQ(layout.footer_.roots[0].node_offset, display_offset);
    layout.close();
    std::remove(path.c_str());
}
