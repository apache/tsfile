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
#include <cmath>
#include <cstdio>
#include <iomanip>
#include <limits>
#include <map>
#include <sstream>
#include <string>
#include <vector>

#include "cli/exit_codes.h"
#include "commands/commands.h"
#include "commands/statistics.h"
#include "common/schema.h"
#include "format/output_format.h"
#include "format/result_set_format.h"
#include "reader/tsfile_reader.h"
#include "utils/storage_utils.h"

namespace tsfile_cli {
namespace {

std::string format_human_bytes(int64_t bytes) {
    if (bytes < 0) return "unknown";
    const char* units[] = {"B", "KB", "MB", "GB", "TB"};
    double val = static_cast<double>(bytes);
    size_t u = 0;
    while (val >= 1024.0 && u + 1 < 5) {
        val /= 1024.0;
        ++u;
    }
    std::ostringstream ss;
    if (u == 0) {
        ss << bytes << " B";
    } else {
        ss << std::fixed << std::setprecision(1) << val << " " << units[u];
    }
    return ss.str();
}

bool is_numeric_type(common::TSDataType t) {
    return t == common::INT32 || t == common::INT64 || t == common::FLOAT ||
           t == common::DOUBLE;
}

std::string render_sparkline(const std::vector<double>& values,
                             size_t max_points = 32) {
    static const char* kBlocks[8] = {"▁", "▂", "▃", "▄", "▅", "▆", "▇", "█"};
    std::vector<double> finite;
    finite.reserve(values.size());
    for (size_t i = 0; i < values.size(); ++i) {
        if (std::isfinite(values[i])) {
            finite.push_back(values[i]);
        }
    }
    if (finite.empty()) {
        return "";
    }
    // Downsample evenly if more points than width.
    std::vector<double> bins;
    if (finite.size() <= max_points) {
        bins = finite;
    } else {
        bins.reserve(max_points);
        for (size_t i = 0; i < max_points; ++i) {
            const size_t start = (i * finite.size()) / max_points;
            const size_t end = ((i + 1) * finite.size()) / max_points;
            double sum = 0.0;
            size_t cnt = 0;
            for (size_t j = start; j < end && j < finite.size(); ++j) {
                sum += finite[j];
                ++cnt;
            }
            bins.push_back(cnt > 0 ? (sum / static_cast<double>(cnt)) : 0.0);
        }
    }
    double lo = bins[0];
    double hi = bins[0];
    for (size_t i = 1; i < bins.size(); ++i) {
        if (bins[i] < lo) lo = bins[i];
        if (bins[i] > hi) hi = bins[i];
    }
    std::string out;
    const double span = hi - lo;
    for (size_t i = 0; i < bins.size(); ++i) {
        int idx = 3;
        if (span > 0.0) {
            double norm = (bins[i] - lo) / span;
            if (norm < 0.0) norm = 0.0;
            if (norm > 1.0) norm = 1.0;
            idx = static_cast<int>(std::floor(norm * 7.0 + 0.5));
            if (idx < 0) idx = 0;
            if (idx > 7) idx = 7;
        }
        out += kBlocks[idx];
    }
    return out;
}

struct SparkInfo {
    std::string column;
    common::TSDataType type = common::INVALID_DATATYPE;
    std::vector<double> samples;
    long long non_nulls = 0;
    long long nulls = 0;
    double min_val = 0.0;
    double max_val = 0.0;
    bool has_val = false;
    std::string sparkline;
};

struct PreviewData {
    FileSummary summary;
    unsigned char format_version = 0;
    std::vector<std::string> objects;
    std::string selected_object;
    std::vector<std::string> schema_lines;
    std::vector<std::string> sample_header;
    std::vector<common::TSDataType> sample_types;
    std::vector<std::vector<std::string>> sample_rows;
    std::vector<std::vector<bool>> sample_nulls;
    std::vector<SparkInfo> sparks;
};

void collect_preview_samples(const ParsedArgs& args,
                             storage::TsFileReader& reader,
                             bool table_model, const std::string& object,
                             int sample_limit, int spark_sample_limit,
                             bool compute_sparkline, PreviewData& data) {
    if (object.empty()) return;

    std::vector<std::string> cols;
    std::string strip_prefix;
    storage::ResultSet* rs = nullptr;
    int qret = common::E_OK;
    const int fetch_limit =
        compute_sparkline ? std::max(sample_limit, spark_sample_limit)
                          : sample_limit;

    if (table_model) {
        std::shared_ptr<storage::TableSchema> schema;
        if (reader.get_table_schema(object, schema) != common::E_OK ||
            !schema) {
            return;
        }
        auto measurements = schema->get_measurement_schemas();
        auto categories = schema->get_column_categories();
        for (size_t i = 0; i < measurements.size(); ++i) {
            if (!measurements[i]) continue;
            cols.push_back(measurements[i]->measurement_name_);
            std::ostringstream ss;
            const char* cat = "FIELD";
            if (i < categories.size()) {
                if (categories[i] == common::ColumnCategory::TAG) cat = "TAG";
                else if (categories[i] == common::ColumnCategory::ATTRIBUTE)
                    cat = "ATTRIBUTE";
                else if (categories[i] == common::ColumnCategory::TIME)
                    cat = "TIME";
            }
            ss << replace_invalid_utf8(measurements[i]->measurement_name_)
               << " (" << cat << ", "
               << tsdatatype_name(measurements[i]->data_type_);
            if (cat[0] == 'F') {
                ss << ", " << tsencoding_name(measurements[i]->encoding_) << "/"
                   << compression_name(measurements[i]->compression_type_);
            }
            ss << ")";
            data.schema_lines.push_back(ss.str());
        }
        if (cols.empty()) return;
        qret = reader.queryByRow(object, cols, 0, fetch_limit, rs);
    } else {
        strip_prefix = object;
        auto did = std::make_shared<storage::StringArrayDeviceID>(object);
        std::vector<storage::MeasurementSchema> sch;
        if (reader.get_timeseries_schema(did, sch) != common::E_OK) {
            return;
        }
        for (size_t i = 0; i < sch.size(); ++i) {
            cols.push_back(object + "." + sch[i].measurement_name_);
            std::ostringstream ss;
            ss << replace_invalid_utf8(sch[i].measurement_name_) << " (FIELD, "
               << tsdatatype_name(sch[i].data_type_) << ", "
               << tsencoding_name(sch[i].encoding_) << "/"
               << compression_name(sch[i].compression_type_) << ")";
            data.schema_lines.push_back(ss.str());
        }
        if (cols.empty()) return;
        qret = reader.queryByRow(cols, 0, fetch_limit, rs);
    }

    if (qret != common::E_OK || rs == nullptr) {
        if (rs != nullptr) reader.destroy_query_data_set(rs);
        return;
    }

    auto meta = rs->get_metadata();
    const uint32_t ncol = meta->get_column_count();
    const std::string pfx =
        strip_prefix.empty() ? std::string() : strip_prefix + ".";
    for (uint32_t i = 1; i <= ncol; ++i) {
        std::string name = meta->get_column_name(i);
        if (!pfx.empty() && name.size() > pfx.size() &&
            name.compare(0, pfx.size(), pfx) == 0) {
            name = name.substr(pfx.size());
        }
        data.sample_header.push_back(name);
        data.sample_types.push_back(meta->get_column_type(i));
    }

    // Track numeric FIELD sparklines (skip column 1 which is time).
    std::map<uint32_t, size_t> spark_map;
    if (compute_sparkline) {
        for (uint32_t i = 2; i <= ncol; ++i) {
            if (is_numeric_type(data.sample_types[i - 1])) {
                SparkInfo info;
                info.column = data.sample_header[i - 1];
                info.type = data.sample_types[i - 1];
                spark_map[i] = data.sparks.size();
                data.sparks.push_back(info);
            }
        }
    }

    bool has_next = false;
    int seen = 0;
    while (rs->next(has_next) == common::E_OK && has_next &&
           seen < fetch_limit) {
        if (seen < sample_limit) {
            std::vector<std::string> cells(ncol);
            std::vector<bool> nulls(ncol, false);
            for (uint32_t i = 1; i <= ncol; ++i) {
                if (rs->is_null(i)) {
                    nulls[i - 1] = true;
                } else {
                    cells[i - 1] =
                        cell_to_string(rs, i, data.sample_types[i - 1]);
                }
            }
            data.sample_rows.push_back(std::move(cells));
            data.sample_nulls.push_back(std::move(nulls));
        }
        for (auto it = spark_map.begin(); it != spark_map.end(); ++it) {
            const uint32_t col = it->first;
            SparkInfo& info = data.sparks[it->second];
            if (rs->is_null(col)) {
                ++info.nulls;
                continue;
            }
            double v = 0.0;
            switch (info.type) {
                case common::INT32:
                    v = static_cast<double>(rs->get_value<int32_t>(col));
                    break;
                case common::INT64:
                    v = static_cast<double>(rs->get_value<int64_t>(col));
                    break;
                case common::FLOAT:
                    v = static_cast<double>(rs->get_value<float>(col));
                    break;
                case common::DOUBLE:
                    v = rs->get_value<double>(col);
                    break;
                default:
                    continue;
            }
            ++info.non_nulls;
            if (std::isfinite(v)) {
                info.samples.push_back(v);
                if (!info.has_val) {
                    info.min_val = v;
                    info.max_val = v;
                    info.has_val = true;
                } else {
                    if (v < info.min_val) info.min_val = v;
                    if (v > info.max_val) info.max_val = v;
                }
            }
        }
        ++seen;
    }

    for (size_t i = 0; i < data.sparks.size(); ++i) {
        data.sparks[i].sparkline = render_sparkline(data.sparks[i].samples, 32);
    }
    reader.destroy_query_data_set(rs);
    (void)args;
}

std::string fmt_num(double v) {
    std::ostringstream ss;
    ss << std::setprecision(6) << v;
    return ss.str();
}

}  // namespace

int cmd_preview(const ParsedArgs& args, storage::TsFileReader& reader,
                OutputFormat fmt, std::ostream& out, std::ostream& err,
                int64_t known_file_size) {
    PreviewData data;
    const int sum_ret =
        collect_file_summary(args, reader, data.summary, err, known_file_size);
    if (sum_ret != kExitOk) {
        return sum_ret;
    }
    data.format_version = reader.get_file_version();
    const bool table_model = (data.summary.model == "table");

    if (table_model) {
        for (auto& ts : sorted_table_schemas(reader)) {
            if (ts) data.objects.push_back(ts->get_table_name());
        }
        if (!args.table.empty()) {
            const std::string target = storage::to_lower(args.table);
            if (std::find(data.objects.begin(), data.objects.end(), target) ==
                data.objects.end()) {
                err << "Error: table '" << args.table << "' does not exist\n";
                return kExitUsage;
            }
            data.selected_object = target;
        } else if (!data.objects.empty()) {
            data.selected_object = data.objects[0];
        }
    } else {
        for (auto& dev : reader.get_all_device_ids()) {
            if (dev) data.objects.push_back(dev->get_device_name());
        }
        if (!args.device.empty()) {
            if (std::find(data.objects.begin(), data.objects.end(),
                          args.device) == data.objects.end()) {
                err << "Error: device '" << args.device << "' does not exist\n";
                return kExitUsage;
            }
            data.selected_object = args.device;
        } else if (!data.objects.empty()) {
            data.selected_object = data.objects[0];
        }
    }

    const int sample_limit =
        args.limit >= 0 ? static_cast<int>(std::min<long long>(args.limit, 100))
                        : 5;
    collect_preview_samples(args, reader, table_model, data.selected_object,
                            sample_limit, 64, !args.no_sparkline, data);

    if (fmt == OutputFormat::kJson) {
        out << "{";
        out << "\"file\":\"" << json_escape(replace_invalid_utf8(args.file))
            << "\",";
        out << "\"size_bytes\":" << data.summary.file_size_bytes << ",";
        out << "\"size_human\":\""
            << json_escape(format_human_bytes(data.summary.file_size_bytes))
            << "\",";
        out << "\"format_version\":"
            << static_cast<int>(data.format_version) << ",";
        out << "\"model\":\"" << json_escape(data.summary.model) << "\",";
        out << "\"objects\":[";
        for (size_t i = 0; i < data.objects.size(); ++i) {
            if (i > 0) out << ",";
            out << "\"" << json_escape(replace_invalid_utf8(data.objects[i]))
                << "\"";
        }
        out << "],";
        out << "\"selected_object\":\""
            << json_escape(replace_invalid_utf8(data.selected_object)) << "\",";
        if (data.summary.has_time_range) {
            out << "\"min_time\":\"" << data.summary.start_time << "\",";
            out << "\"max_time\":\"" << data.summary.end_time << "\",";
        } else {
            out << "\"min_time\":null,\"max_time\":null,";
        }
        out << "\"schema\":[";
        for (size_t i = 0; i < data.schema_lines.size(); ++i) {
            if (i > 0) out << ",";
            out << "\"" << json_escape(data.schema_lines[i]) << "\"";
        }
        out << "],\"sparklines\":[";
        for (size_t i = 0; i < data.sparks.size(); ++i) {
            if (i > 0) out << ",";
            const SparkInfo& s = data.sparks[i];
            out << "{\"column\":\""
                << json_escape(replace_invalid_utf8(s.column)) << "\","
                << "\"type\":\"" << tsdatatype_name(s.type) << "\","
                << "\"sampled\":" << s.non_nulls << ","
                << "\"nulls\":" << s.nulls << ",";
            if (s.has_val) {
                out << "\"min\":" << fmt_num(s.min_val) << ","
                    << "\"max\":" << fmt_num(s.max_val) << ",";
            } else {
                out << "\"min\":null,\"max\":null,";
            }
            out << "\"sparkline\":\"" << json_escape(s.sparkline) << "\"}";
        }
        out << "],\"sample_row_count\":" << data.sample_rows.size() << "}\n";
        out.flush();
        return out.good() ? kExitOk : kExitRuntime;
    }

    // Human-readable terminal preview card (ideal for yazi / fzf / interactive).
    out << "TsFile Preview: " << replace_invalid_utf8(args.file) << "\n";
    out << "  Size:    " << format_human_bytes(data.summary.file_size_bytes)
        << " (" << data.summary.file_size_bytes << " bytes)  |  Format: v"
        << static_cast<int>(data.format_version)
        << "  |  Model: " << data.summary.model << "\n";
    out << "  Objects: " << data.objects.size() << " ("
        << (table_model ? "tables" : "devices") << ")";
    if (!data.objects.empty()) {
        out << " [";
        const size_t show = std::min<size_t>(data.objects.size(), 5);
        for (size_t i = 0; i < show; ++i) {
            if (i > 0) out << ", ";
            out << replace_invalid_utf8(data.objects[i]);
        }
        if (data.objects.size() > show) {
            out << ", ... +" << (data.objects.size() - show);
        }
        out << "]";
    }
    out << "\n";
    if (data.summary.has_time_range) {
        out << "  Time:    [" << data.summary.start_time << " .. "
            << data.summary.end_time << "]\n";
    } else {
        out << "  Time:    <empty>\n";
    }

    if (!data.schema_lines.empty()) {
        out << "\nSchema (" << replace_invalid_utf8(data.selected_object)
            << "):\n";
        for (size_t i = 0; i < data.schema_lines.size(); ++i) {
            out << "  - " << data.schema_lines[i] << "\n";
        }
    }

    if (!args.no_sparkline && !data.sparks.empty()) {
        out << "\nTrends (first 64 rows):\n";
        for (size_t i = 0; i < data.sparks.size(); ++i) {
            const SparkInfo& s = data.sparks[i];
            out << "  " << std::left << std::setw(16)
                << replace_invalid_utf8(s.column) << " "
                << (s.sparkline.empty() ? "(no finite values)" : s.sparkline);
            if (s.has_val) {
                out << "  min=" << fmt_num(s.min_val)
                    << " max=" << fmt_num(s.max_val);
            }
            if (s.nulls > 0) {
                out << " nulls=" << s.nulls;
            }
            out << "\n";
        }
    }

    if (!data.sample_header.empty() && !data.sample_rows.empty()) {
        out << "\nSample (" << data.sample_rows.size() << " rows from "
            << replace_invalid_utf8(data.selected_object) << "):\n";
        RowWriter w(out, OutputFormat::kTable, data.sample_header,
                    data.sample_types, false);
        for (size_t i = 0; i < data.sample_rows.size(); ++i) {
            if (!w.write(data.sample_rows[i], data.sample_nulls[i])) {
                err << "Error: failed to write preview sample\n";
                return kExitRuntime;
            }
        }
        if (!w.finish()) {
            err << "Error: failed to finish preview sample\n";
            return kExitRuntime;
        }
    }

    out.flush();
    return out.good() ? kExitOk : kExitRuntime;
}

}  // namespace tsfile_cli
