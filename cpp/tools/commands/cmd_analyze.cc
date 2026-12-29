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

#include <algorithm>
#include <cstdio>
#include <map>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include "cli/exit_codes.h"
#include "commands/analyze_layout.h"
#include "commands/commands.h"
#include "format/output_format.h"
#include "reader/tsfile_reader.h"
#include "utils/errno_define.h"

namespace tsfile_cli {
namespace {

// Builds one output row. A value that cannot be computed (for example a ratio
// whose denominator is zero) is NULL in CSV and NDJSON and is spelled `n/a` in
// the table format, so it is never mistaken for a measured zero.
class RowBuilder {
   public:
    explicit RowBuilder(OutputFormat fmt) : fmt_(fmt) {}

    RowBuilder& text(const std::string& value) {
        push(value, false, common::STRING);
        return *this;
    }

    RowBuilder& integer(uint64_t value) {
        push(std::to_string(value), false, common::INT64);
        return *this;
    }

    RowBuilder& integer_or_unavailable(bool available, uint64_t value) {
        if (available) {
            return integer(value);
        }
        return unavailable(common::INT64);
    }

    // Ratio of two byte or point totals, unavailable for a zero denominator.
    RowBuilder& ratio(uint64_t numerator, uint64_t denominator,
                      double scale = 1.0) {
        if (denominator == 0) {
            return unavailable(common::DOUBLE);
        }
        char buf[64];
        std::snprintf(buf, sizeof(buf), "%.2f",
                      scale * static_cast<double>(numerator) /
                          static_cast<double>(denominator));
        push(buf, false, common::DOUBLE);
        return *this;
    }

    RowBuilder& unavailable(common::TSDataType type) {
        if (fmt_ == OutputFormat::kTable) {
            push("n/a", false, common::STRING);
        } else {
            push("", true, type);
        }
        return *this;
    }

    bool write(RowWriter* writer) const {
        return writer->write(cells_, nulls_, types_);
    }

   private:
    void push(const std::string& value, bool null, common::TSDataType type) {
        cells_.push_back(value);
        nulls_.push_back(null);
        types_.push_back(type);
    }

    OutputFormat fmt_;
    std::vector<std::string> cells_;
    std::vector<bool> nulls_;
    std::vector<common::TSDataType> types_;
};

struct Totals {
    AnalyzeTotals all;
    AnalyzeTotals field;
};

Totals sum_columns(const AnalyzeReport& report) {
    Totals totals;
    for (std::map<AnalyzeKey, AnalyzeTotals>::const_iterator it =
             report.columns.begin();
         it != report.columns.end(); ++it) {
        totals.all.add(it->second);
        if (!it->first.is_time) {
            totals.field.add(it->second);
        }
    }
    return totals;
}

bool write_distribution(RowWriter* writer, OutputFormat fmt, const char* prefix,
                        const SizeDistribution& sizes) {
    const bool present = sizes.count() > 0;
    const std::string name(prefix);
    RowBuilder min_row(fmt);
    min_row.text(name + "_min").integer_or_unavailable(present, sizes.min());
    RowBuilder median_row(fmt);
    median_row.text(name + "_median")
        .integer_or_unavailable(present, sizes.median());
    RowBuilder max_row(fmt);
    max_row.text(name + "_max").integer_or_unavailable(present, sizes.max());
    return min_row.write(writer) && median_row.write(writer) &&
           max_row.write(writer);
}

int write_summary(const AnalyzeReport& report, OutputFormat fmt,
                  std::ostream& out, std::ostream& err) {
    const Totals totals = sum_columns(report);
    const bool points_known = totals.field.unresolved_chunks == 0;
    RowWriter writer(out, fmt, {"metric", "value"},
                     {common::STRING, common::INT64}, false);
    bool ok = true;
    const auto add = [&](const std::string& name, uint64_t value) {
        RowBuilder row(fmt);
        row.text(name).integer(value);
        ok = ok && row.write(&writer);
    };
    add("file_bytes", static_cast<uint64_t>(report.file_bytes));
    add("data_bytes", static_cast<uint64_t>(report.data_bytes));
    add("metadata_bytes", static_cast<uint64_t>(report.metadata_bytes));
    add("framing_bytes", static_cast<uint64_t>(report.framing_bytes));
    add("chunk_groups", report.chunk_groups);
    add("chunks", totals.all.chunks);
    add("pages", totals.all.pages);
    {
        RowBuilder row(fmt);
        row.text("field_points")
            .integer_or_unavailable(points_known, totals.field.points);
        ok = ok && row.write(&writer);
    }
    add("compressed_bytes", totals.all.compressed_bytes);
    add("uncompressed_bytes", totals.all.uncompressed_bytes);
    {
        RowBuilder row(fmt);
        row.text("compression_ratio")
            .ratio(totals.all.uncompressed_bytes, totals.all.compressed_bytes);
        ok = ok && row.write(&writer);
    }
    {
        RowBuilder row(fmt);
        row.text("file_bytes_per_field_point");
        if (points_known) {
            row.ratio(static_cast<uint64_t>(report.file_bytes),
                      totals.field.points);
        } else {
            row.unavailable(common::DOUBLE);
        }
        ok = ok && row.write(&writer);
    }
    ok = ok &&
         write_distribution(&writer, fmt, "chunk_bytes", report.chunk_sizes);
    ok =
        ok && write_distribution(&writer, fmt, "page_bytes", report.page_sizes);
    if (!ok || !writer.finish()) {
        err << "Error: failed to write output\n";
        return kExitRuntime;
    }
    return kExitOk;
}

struct GroupRow {
    std::vector<std::string> key;
    AnalyzeTotals totals;
};

bool group_row_before(const GroupRow& lhs, const GroupRow& rhs) {
    if (lhs.totals.compressed_bytes != rhs.totals.compressed_bytes) {
        return lhs.totals.compressed_bytes > rhs.totals.compressed_bytes;
    }
    return lhs.key < rhs.key;
}

std::vector<std::string> group_key(const std::string& by,
                                   const AnalyzeKey& key) {
    const std::string type = tsdatatype_name(key.data_type);
    const std::string encoding = tsencoding_name(key.encoding);
    const std::string compression = compression_name(key.compression);
    if (by == "column") {
        return {key.object, key.column, key.is_time ? "TIME" : "FIELD",
                type,       encoding,   compression};
    }
    if (by == "type") {
        return {type};
    }
    if (by == "encoding") {
        return {encoding};
    }
    return {compression};
}

std::vector<std::string> key_header(const std::string& by) {
    if (by == "column") {
        return {"object",    "column",   "category",
                "data_type", "encoding", "compression"};
    }
    if (by == "type") {
        return {"data_type"};
    }
    return {by};
}

int write_grouped(const AnalyzeReport& report, const std::string& by,
                  OutputFormat fmt, std::ostream& out, std::ostream& err) {
    if (by == "column") {
        OutputNameValidator validator;
        for (std::map<AnalyzeKey, AnalyzeTotals>::const_iterator it =
                 report.columns.begin();
             it != report.columns.end(); ++it) {
            if (!validator.add_column(it->first.object, it->first.column)) {
                err << "Error: " << validator.error() << "\n";
                return kExitFile;
            }
        }
    }
    std::map<std::vector<std::string>, AnalyzeTotals> groups;
    for (std::map<AnalyzeKey, AnalyzeTotals>::const_iterator it =
             report.columns.begin();
         it != report.columns.end(); ++it) {
        groups[group_key(by, it->first)].add(it->second);
    }
    uint64_t total_compressed = 0;
    std::vector<GroupRow> rows;
    for (std::map<std::vector<std::string>, AnalyzeTotals>::const_iterator it =
             groups.begin();
         it != groups.end(); ++it) {
        GroupRow row;
        row.key = it->first;
        row.totals = it->second;
        total_compressed += it->second.compressed_bytes;
        rows.push_back(row);
    }
    std::sort(rows.begin(), rows.end(), group_row_before);

    std::vector<std::string> header = key_header(by);
    std::vector<common::TSDataType> types(header.size(), common::STRING);
    const char* const measures[] = {"chunks",
                                    "pages",
                                    "points",
                                    "compressed_bytes",
                                    "uncompressed_bytes",
                                    "compression_ratio",
                                    "payload_pct"};
    for (size_t i = 0; i < 7; ++i) {
        header.push_back(measures[i]);
        types.push_back(i < 5 ? common::INT64 : common::DOUBLE);
    }
    RowWriter writer(out, fmt, header, types, false);
    for (size_t i = 0; i < rows.size(); ++i) {
        const AnalyzeTotals& totals = rows[i].totals;
        RowBuilder row(fmt);
        for (size_t k = 0; k < rows[i].key.size(); ++k) {
            row.text(rows[i].key[k]);
        }
        row.integer(totals.chunks)
            .integer(totals.pages)
            .integer_or_unavailable(totals.unresolved_chunks == 0,
                                    totals.points)
            .integer(totals.compressed_bytes)
            .integer(totals.uncompressed_bytes)
            .ratio(totals.uncompressed_bytes, totals.compressed_bytes)
            .ratio(totals.compressed_bytes, total_compressed, 100.0);
        if (!row.write(&writer)) {
            err << "Error: failed to write output\n";
            return kExitRuntime;
        }
    }
    if (!writer.finish()) {
        err << "Error: failed to write output\n";
        return kExitRuntime;
    }
    return kExitOk;
}

}  // namespace

int cmd_analyze(const ParsedArgs& args, storage::TsFileReader& reader,
                OutputFormat fmt, std::ostream& out, std::ostream& err) {
    bool table_model = false;
    const int model_ret = resolve_table_model(args, reader, table_model, err);
    if (model_ret != kExitOk) {
        return model_ret;
    }
    AnalyzeLayout layout;
    int ret = layout.walk(args.file, table_model);
    if (ret == common::E_OK) {
        ret = layout.resolve_single_page_counts(reader);
    }
    if (ret != common::E_OK) {
        err << "Error: cannot analyze " << args.file << ": " << layout.error()
            << " (" << error_code_message(ret) << ", code " << ret << ")\n";
        return kExitFile;
    }

    // Nothing reaches stdout until the whole report has been built, so a
    // failure never leaves a partial or misleading summary behind.
    std::ostringstream body;
    const int code =
        args.by.empty()
            ? write_summary(layout.report(), fmt, body, err)
            : write_grouped(layout.report(), args.by, fmt, body, err);
    if (code != kExitOk) {
        return code;
    }
    out << body.str();
    out.flush();
    if (!out.good()) {
        err << "Error: failed to write output\n";
        return kExitRuntime;
    }
    return kExitOk;
}

}  // namespace tsfile_cli
