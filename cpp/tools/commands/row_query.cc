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

#include <algorithm>
#include <cerrno>
#include <climits>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <ctime>
#include <limits>
#include <memory>
#include <regex>
#include <set>
#include <sstream>
#include <string>
#include <vector>

#include "cli/exit_codes.h"
#include "commands/commands.h"
#include "common/datatype/date_converter.h"
#include "common/device_id.h"
#include "common/schema.h"
#include "format/arrow_ipc_writer.h"
#include "format/result_set_format.h"
#include "format/staged_output.h"
#include "reader/expression.h"
#include "reader/tsfile_reader.h"
#include "source/file_discovery.h"
#include "source/uri_source.h"
#include "utils/storage_utils.h"

namespace tsfile_cli {
namespace {

bool can_push_down_row_window(const ParsedArgs& args, long long offset,
                              long long limit) {
    return !args.has_start && !args.has_end && !args.has_field_filter &&
           offset == 0 && (limit < 0 || limit <= INT_MAX);
}

int to_reader_row_bound(long long value) {
    return value < 0 ? -1 : static_cast<int>(value);
}

int resolve_table_fields(const ParsedArgs& args,
                         const std::shared_ptr<storage::TableSchema>& schema,
                         std::vector<std::string>& fields, std::ostream& err) {
    if (!schema) {
        err << "Error: table '" << args.table << "' does not exist\n";
        return kExitUsage;
    }
    auto measurements = schema->get_measurement_schemas();
    auto categories = schema->get_column_categories();
    for (size_t i = 0; i < measurements.size(); ++i) {
        if (i < categories.size() && measurements[i] &&
            categories[i] == common::ColumnCategory::TAG) {
            fields.push_back(measurements[i]->measurement_name_);
        }
    }
    if (args.measurements.empty()) {
        for (size_t i = 0; i < measurements.size(); ++i) {
            if (i < categories.size() && measurements[i] &&
                categories[i] == common::ColumnCategory::FIELD) {
                fields.push_back(measurements[i]->measurement_name_);
            }
        }
        return kExitOk;
    }
    for (const std::string& requested : args.measurements) {
        const int index = schema->find_column_index(requested);
        if (index < 0 || static_cast<size_t>(index) >= measurements.size() ||
            !measurements[index]) {
            err << "Error: FIELD '" << requested
                << "' does not exist in table '" << schema->get_table_name()
                << "'\n";
            return kExitUsage;
        }
        const common::ColumnCategory category =
            static_cast<size_t>(index) < categories.size()
                ? categories[index]
                : common::ColumnCategory::FIELD;
        if (category != common::ColumnCategory::FIELD) {
            err << "Error: column '" << requested
                << "' is not a FIELD in table '" << schema->get_table_name()
                << "'\n";
            return kExitUsage;
        }
        fields.push_back(measurements[index]->measurement_name_);
    }
    return kExitOk;
}

int resolve_tree_paths(const ParsedArgs& args, storage::TsFileReader& reader,
                       std::vector<std::string>& paths, std::ostream& err) {
    auto devices = reader.get_all_device_ids();
    std::shared_ptr<storage::IDeviceID> target_device;
    for (const auto& device : devices) {
        if (device && device->get_device_name() == args.device) {
            target_device = device;
            break;
        }
    }
    if (!target_device) {
        err << "Error: device '" << args.device << "' does not exist\n";
        return kExitUsage;
    }
    std::vector<storage::MeasurementSchema> schemas;
    if (reader.get_timeseries_schema(target_device, schemas) != common::E_OK) {
        err << "Error: failed to read schema for device '" << args.device
            << "'\n";
        return kExitFile;
    }
    std::set<std::string> known;
    for (const auto& schema : schemas) {
        known.insert(schema.measurement_name_);
    }
    for (const std::string& requested : args.measurements) {
        if (known.find(requested) == known.end()) {
            err << "Error: FIELD '" << requested
                << "' does not exist in device '" << args.device << "'\n";
            return kExitUsage;
        }
    }
    paths = collect_tree_query_paths(args, reader);
    if (paths.empty()) {
        err << "Error: device '" << args.device << "' has no FIELD columns\n";
        return kExitUsage;
    }
    return kExitOk;
}

struct RowQuerySelection {
    bool table_model = false;
    std::string object;
    // Table column names or fully qualified tree paths, as required by query.
    std::vector<std::string> columns;
};

int resolve_row_query_selection(const ParsedArgs& args,
                                storage::TsFileReader& reader,
                                RowQuerySelection& selection,
                                std::ostream& err) {
    int ret = resolve_table_model(args, reader, selection.table_model, err);
    if (ret != kExitOk) return ret;
    if (selection.table_model) {
        selection.object = args.table;
        if (selection.object.empty()) {
            std::vector<std::shared_ptr<storage::TableSchema>> schemas;
            const int schemas_ret = reader.get_all_table_schemas(schemas);
            if (schemas_ret != common::E_OK) {
                err << "Error: failed to read table schemas: "
                    << error_code_message(schemas_ret) << "\n";
                return kExitFile;
            }
            if (schemas.empty() || !schemas[0]) {
                err << "Error: no table found in file\n";
                return kExitRuntime;
            }
            if (schemas.size() != 1) {
                err << "Error: head/cat requires -t/--table when the file "
                       "contains multiple tables\n";
                return kExitUsage;
            }
            selection.object = schemas[0]->get_table_name();
        }
        std::shared_ptr<storage::TableSchema> schema;
        const int schema_ret =
            reader.get_table_schema(selection.object, schema);
        if (schema_ret != common::E_OK) {
            if (schema_ret == common::E_TABLE_NOT_EXIST) {
                err << "Error: table '" << selection.object
                    << "' does not exist\n";
                return kExitUsage;
            }
            err << "Error: failed to read schema for table '"
                << selection.object << "': " << error_code_message(schema_ret)
                << "\n";
            return kExitFile;
        }
        ret = resolve_table_fields(args, schema, selection.columns, err);
    } else {
        if (args.has_tag_filter) {
            err << "Error: tag filter flags are only valid for table model\n";
            return kExitUsage;
        }
        if (args.has_field_filter) {
            err << "Error: field filter flags are only valid for table model\n";
            return kExitUsage;
        }
        ParsedArgs effective_args = args;
        if (effective_args.device.empty()) {
            auto devices = reader.get_all_device_ids();
            if (devices.empty() || !devices[0]) {
                err << "Error: no device found in file\n";
                return kExitRuntime;
            }
            if (devices.size() != 1) {
                err << "Error: head/cat requires -d/--device when the file "
                       "contains multiple devices\n";
                return kExitUsage;
            }
            effective_args.device = devices[0]->get_device_name();
        }
        selection.object = effective_args.device;
        ret =
            resolve_tree_paths(effective_args, reader, selection.columns, err);
    }
    if (ret != kExitOk) return ret;

    // Validate the selected schema before time/row filters can remove columns
    // from the reader's result metadata, including entirely empty results.
    std::vector<std::string> header = {"time"};
    for (const std::string& column : selection.columns) {
        header.push_back(selection.table_model
                             ? column
                             : column.substr(selection.object.size() + 1));
    }
    const std::string error = validate_column_names(header);
    if (!error.empty()) {
        err << "Error: " << error << "\n";
        return kExitFile;
    }
    return kExitOk;
}

int build_table_tag_filter(const ParsedArgs& args,
                           storage::TsFileReader& reader,
                           const std::string& table_name, std::ostream& err,
                           storage::Expression::Ptr& ret_filter) {
    if (!args.has_tag_filter) {
        return kExitOk;
    }
    std::shared_ptr<storage::TableSchema> schema;
    const int schema_ret = reader.get_table_schema(table_name, schema);
    if (schema_ret != common::E_OK) {
        if (schema_ret == common::E_TABLE_NOT_EXIST) {
            err << "Error: no schema found for table " << table_name << "\n";
            return kExitUsage;
        }
        err << "Error: failed to read schema for table " << table_name << ": "
            << error_code_message(schema_ret) << "\n";
        return kExitFile;
    }

    using E = storage::Expression;
    E::Ptr combined;
    for (const auto& spec : args.tag_filters) {
        E::Ptr filter;
        switch (spec.op) {
            case ParsedArgs::TagFilterOp::kEq:
            case ParsedArgs::TagFilterOp::kNeq:
                filter = E::compare(spec.column,
                                    spec.op == ParsedArgs::TagFilterOp::kEq
                                        ? E::CompareOp::EQ
                                        : E::CompareOp::NE,
                                    E::Literal::string(spec.value));
                break;
            case ParsedArgs::TagFilterOp::kRegexp:
                try {
                    std::regex pattern(spec.value);
                    (void)pattern;
                } catch (const std::regex_error&) {
                    err << "Error: invalid regular expression for TAG '"
                        << spec.column << "'\n";
                    return kExitUsage;
                }
                // CLI patterns match the entire TAG value, including
                // alternatives.
                filter = E::regexp(spec.column, "^(?:" + spec.value + ")$");
                break;
            case ParsedArgs::TagFilterOp::kIsNull:
                filter = E::is_null(spec.column);
                break;
            case ParsedArgs::TagFilterOp::kNotNull:
                filter = E::is_not_null(spec.column);
                break;
            case ParsedArgs::TagFilterOp::kNone:
                break;
        }
        if (!filter || schema->find_id_column_order(spec.column) < 0) {
            err << "Error: invalid tag filter column '" << spec.column
                << "' for table " << table_name << "\n";
            return kExitUsage;
        }
        if (!combined) {
            combined = std::move(filter);
        } else if (args.tag_match == "any") {
            combined = E::or_filter(std::move(combined), std::move(filter));
        } else {
            combined = E::and_filter(std::move(combined), std::move(filter));
        }
    }
    ret_filter = std::move(combined);
    return kExitOk;
}

bool parse_field_literal(common::TSDataType type, const std::string& raw,
                         storage::Expression::Literal& out, std::string& err) {
    using L = storage::Expression::Literal;
    switch (type) {
        case common::BOOLEAN: {
            const std::string low = storage::to_lower(raw);
            if (low == "true" || low == "1") {
                out = L::boolean(true);
                return true;
            }
            if (low == "false" || low == "0") {
                out = L::boolean(false);
                return true;
            }
            err = "expected BOOLEAN literal (true/false), got '" + raw + "'";
            return false;
        }
        case common::INT32: {
            char* endp = nullptr;
            errno = 0;
            long long v = std::strtoll(raw.c_str(), &endp, 10);
            if (raw.empty() || endp == nullptr || *endp != '\0' ||
                errno == ERANGE || v < INT32_MIN || v > INT32_MAX) {
                err = "expected INT32 literal, got '" + raw + "'";
                return false;
            }
            out = L::int32(static_cast<int32_t>(v));
            return true;
        }
        case common::INT64:
        case common::TIMESTAMP: {
            char* endp = nullptr;
            errno = 0;
            long long v = std::strtoll(raw.c_str(), &endp, 10);
            if (raw.empty() || endp == nullptr || *endp != '\0' ||
                errno == ERANGE) {
                err = "expected INT64/TIMESTAMP literal, got '" + raw + "'";
                return false;
            }
            out = L::int64(static_cast<int64_t>(v));
            return true;
        }
        case common::DATE: {
            int y = 0, m = 0, d = 0;
            if (raw.size() != 10 || raw[4] != '-' || raw[7] != '-' ||
                std::sscanf(raw.c_str(), "%d-%d-%d", &y, &m, &d) != 3) {
                err = "expected DATE literal YYYY-MM-DD, got '" + raw + "'";
                return false;
            }
            std::tm tm_val = std::tm();
            tm_val.tm_year = y - 1900;
            tm_val.tm_mon = m - 1;
            tm_val.tm_mday = d;
            int32_t packed = 0;
            if (common::DateConverter::date_to_int(tm_val, packed) !=
                common::E_OK) {
                err = "invalid DATE literal '" + raw + "'";
                return false;
            }
            out = L::int32(packed);
            return true;
        }
        case common::FLOAT: {
            char* endp = nullptr;
            errno = 0;
            float v = std::strtof(raw.c_str(), &endp);
            if (raw.empty() || endp == nullptr || *endp != '\0' ||
                errno == ERANGE || !std::isfinite(v)) {
                err = "expected finite FLOAT literal, got '" + raw + "'";
                return false;
            }
            out = L::float32(v);
            return true;
        }
        case common::DOUBLE: {
            char* endp = nullptr;
            errno = 0;
            double v = std::strtod(raw.c_str(), &endp);
            if (raw.empty() || endp == nullptr || *endp != '\0' ||
                errno == ERANGE || !std::isfinite(v)) {
                err = "expected finite DOUBLE literal, got '" + raw + "'";
                return false;
            }
            out = L::float64(v);
            return true;
        }
        case common::STRING:
        case common::TEXT:
            out = L::string(raw);
            return true;
        default:
            err = "field filter comparison is not supported for column type " +
                  std::string(tsdatatype_name(type));
            return false;
    }
}

int build_table_field_filter(const ParsedArgs& args,
                             storage::TsFileReader& reader,
                             const std::string& table_name, std::ostream& err,
                             storage::Expression::Ptr& ret_filter) {
    if (!args.has_field_filter) {
        return kExitOk;
    }
    std::shared_ptr<storage::TableSchema> schema;
    const int schema_ret = reader.get_table_schema(table_name, schema);
    if (schema_ret != common::E_OK || !schema) {
        if (schema_ret == common::E_TABLE_NOT_EXIST) {
            err << "Error: no schema found for table " << table_name << "\n";
            return kExitUsage;
        }
        err << "Error: failed to read schema for table " << table_name << ": "
            << error_code_message(schema_ret) << "\n";
        return kExitFile;
    }

    auto measurements = schema->get_measurement_schemas();
    auto categories = schema->get_column_categories();
    using E = storage::Expression;
    E::Ptr combined;
    for (const auto& spec : args.field_filters) {
        const int col_idx = schema->find_column_index(spec.column);
        if (col_idx < 0 || static_cast<size_t>(col_idx) >= measurements.size() ||
            !measurements[col_idx]) {
            err << "Error: invalid field filter column '" << spec.column
                << "' for table " << table_name << "\n";
            return kExitUsage;
        }
        const common::ColumnCategory cat =
            static_cast<size_t>(col_idx) < categories.size()
                ? categories[col_idx]
                : common::ColumnCategory::FIELD;
        if (cat != common::ColumnCategory::FIELD) {
            err << "Error: column '" << spec.column
                << "' is not a FIELD in table " << table_name
                << " (use --tag-filter for TAG columns)\n";
            return kExitUsage;
        }
        const common::TSDataType col_type = measurements[col_idx]->data_type_;
        const std::string canonical_col =
            measurements[col_idx]->measurement_name_;

        E::Ptr filter;
        switch (spec.op) {
            case ParsedArgs::FieldFilterOp::kIsNull:
                filter = E::is_null(canonical_col);
                break;
            case ParsedArgs::FieldFilterOp::kNotNull:
                filter = E::is_not_null(canonical_col);
                break;
            case ParsedArgs::FieldFilterOp::kRegexp: {
                if (col_type != common::STRING && col_type != common::TEXT) {
                    err << "Error: regexp --field-filter is only supported for "
                           "STRING/TEXT columns (got "
                        << tsdatatype_name(col_type) << ")\n";
                    return kExitUsage;
                }
                try {
                    std::regex pattern(spec.value);
                    (void)pattern;
                } catch (const std::regex_error&) {
                    err << "Error: invalid regular expression for FIELD '"
                        << spec.column << "'\n";
                    return kExitUsage;
                }
                filter =
                    E::regexp(canonical_col, "^(?:" + spec.value + ")$");
                break;
            }
            case ParsedArgs::FieldFilterOp::kEq:
            case ParsedArgs::FieldFilterOp::kNeq:
            case ParsedArgs::FieldFilterOp::kLt:
            case ParsedArgs::FieldFilterOp::kLe:
            case ParsedArgs::FieldFilterOp::kGt:
            case ParsedArgs::FieldFilterOp::kGe: {
                E::Literal lit;
                std::string lit_err;
                if (!parse_field_literal(col_type, spec.value, lit, lit_err)) {
                    err << "Error: invalid value for --field-filter '"
                        << spec.column << "': " << lit_err << "\n";
                    return kExitUsage;
                }
                E::CompareOp cmp = E::CompareOp::EQ;
                if (spec.op == ParsedArgs::FieldFilterOp::kNeq)
                    cmp = E::CompareOp::NE;
                else if (spec.op == ParsedArgs::FieldFilterOp::kLt)
                    cmp = E::CompareOp::LT;
                else if (spec.op == ParsedArgs::FieldFilterOp::kLe)
                    cmp = E::CompareOp::LE;
                else if (spec.op == ParsedArgs::FieldFilterOp::kGt)
                    cmp = E::CompareOp::GT;
                else if (spec.op == ParsedArgs::FieldFilterOp::kGe)
                    cmp = E::CompareOp::GE;
                filter = E::compare(canonical_col, cmp, lit);
                break;
            }
            case ParsedArgs::FieldFilterOp::kNone:
                break;
        }
        if (!filter) {
            err << "Error: failed to construct field filter for '"
                << spec.column << "'\n";
            return kExitUsage;
        }
        if (!combined) {
            combined = std::move(filter);
        } else if (args.field_match == "any") {
            combined = E::or_filter(std::move(combined), std::move(filter));
        } else {
            combined = E::and_filter(std::move(combined), std::move(filter));
        }
    }
    ret_filter = std::move(combined);
    return kExitOk;
}

}  // namespace

std::vector<std::string> collect_tree_query_paths(
    const ParsedArgs& args, storage::TsFileReader& reader) {
    std::vector<std::string> paths;
    const bool has_projection = !args.measurements.empty();
    auto include_measurement = [&](const std::string& m) {
        return !has_projection ||
               std::find(args.measurements.begin(), args.measurements.end(),
                         m) != args.measurements.end();
    };

    if (!args.device.empty()) {
        // A single device was requested: resolve its series and keep only the
        // ones matching the projection. Filtering against the device's real
        // schema means a provided measurement that doesn't exist on the device
        // is dropped rather than queried blindly (matching the no-device path).
        auto did = std::make_shared<storage::StringArrayDeviceID>(args.device);
        std::vector<storage::MeasurementSchema> sch;
        if (reader.get_timeseries_schema(did, sch) == 0) {
            for (auto& m : sch) {
                if (include_measurement(m.measurement_name_)) {
                    paths.push_back(args.device + "." + m.measurement_name_);
                }
            }
        }
        return paths;
    }

    // No device filter: collect every device/series from a single whole-file
    // metadata call instead of querying each device one by one.
    storage::DeviceTimeseriesMetadataMap meta =
        reader.get_timeseries_metadata();
    for (auto& kv : meta) {
        if (!kv.first) {
            continue;
        }
        const std::string dev = kv.first->get_device_name();
        for (auto& ts : kv.second) {
            if (!ts) {
                continue;
            }
            const std::string m = ts->get_measurement_name().to_std_string();
            if (include_measurement(m)) {
                paths.push_back(dev + "." + m);
            }
        }
    }
    return paths;
}

int validate_row_query_names(const ParsedArgs& args,
                             storage::TsFileReader& reader, std::ostream& err) {
    RowQuerySelection selection;
    return resolve_row_query_selection(args, reader, selection, err);
}

int run_row_query(const ParsedArgs& args, storage::TsFileReader& reader,
                  OutputFormat fmt, std::ostream& out, std::ostream& err,
                  long long offset, long long limit, long long* emitted_rows,
                  bool stage_output) {
    const int64_t start = args.has_start ? static_cast<int64_t>(args.start)
                                         : std::numeric_limits<int64_t>::min();
    const int64_t end = args.has_end ? static_cast<int64_t>(args.end)
                                     : std::numeric_limits<int64_t>::max();

    RowQuerySelection selection;
    const int selection_ret =
        resolve_row_query_selection(args, reader, selection, err);
    if (selection_ret != kExitOk) return selection_ret;

    storage::ResultSet* rs = nullptr;
    int qret = 0;
    const bool push_down = can_push_down_row_window(args, offset, limit);
    const std::string tree_device_prefix =
        selection.table_model ? "" : selection.object;
    storage::Expression::Ptr tag_filter;
    storage::Expression::Ptr field_filter;
    if (selection.table_model) {
        const int filter_ret = build_table_tag_filter(
            args, reader, selection.object, err, tag_filter);
        if (filter_ret != kExitOk) return filter_ret;
        const int field_filter_ret = build_table_field_filter(
            args, reader, selection.object, err, field_filter);
        if (field_filter_ret != kExitOk) return field_filter_ret;
        if (push_down) {
            qret = reader.queryByRow(selection.object, selection.columns,
                                     to_reader_row_bound(offset),
                                     to_reader_row_bound(limit), rs,
                                     tag_filter.get(), field_filter.get());
        } else {
            qret = reader.query(selection.object, selection.columns, start, end,
                                rs, tag_filter.get(), field_filter.get());
        }
    } else if (push_down) {
        qret = reader.queryByRow(selection.columns, to_reader_row_bound(offset),
                                 to_reader_row_bound(limit), rs);
    } else {
        qret = reader.query(selection.columns, start, end, rs);
    }

    if (qret != 0 || rs == nullptr) {
        err << "Error: query failed: " << error_code_message(qret) << "\n";
        if (rs != nullptr) {
            reader.destroy_query_data_set(rs);
        }
        return kExitFile;
    }

    // Arrow IPC streams directly to the destination (zero staging) so pipes
    // into DuckDB/Polars/PyArrow start consuming batches immediately.
    if (fmt == OutputFormat::kArrowStream) {
        std::string output_error;
        const int wret = push_down
                             ? emit_result_set_arrow_ipc(
                                   rs, out, 0, -1, emitted_rows, &output_error,
                                   tree_device_prefix)
                             : emit_result_set_arrow_ipc(
                                   rs, out, offset, limit, emitted_rows,
                                   &output_error, tree_device_prefix);
        reader.destroy_query_data_set(rs);
        if (!output_error.empty()) {
            err << "Error: " << output_error << "\n";
            return wret == common::E_FILE_WRITE_ERR ? kExitRuntime : kExitFile;
        }
        if (wret == common::E_OUT_OF_RANGE) {
            err << "Error: offset exceeds matched row count\n";
            return kExitUsage;
        }
        if (wret != common::E_OK) {
            err << "Error: failed to read rows: " << error_code_message(wret)
                << "\n";
            return wret == common::E_FILE_WRITE_ERR ? kExitRuntime : kExitFile;
        }
        return kExitOk;
    }

    // Stdout is staged on disk so late input failures publish nothing without
    // retaining the complete result in memory. Export already owns a temp file.
    std::unique_ptr<StagedOutput> staged;
    if (stage_output) {
        staged.reset(new StagedOutput());
        if (!staged->is_open()) {
            reader.destroy_query_data_set(rs);
            err << "Error: cannot create temporary row output\n";
            return kExitRuntime;
        }
    }
    std::ostream& destination = staged ? staged->stream() : out;
    std::string output_error;
    int wret = push_down ? emit_result_set(rs, fmt, args.no_header, destination,
                                           0, -1, emitted_rows, &output_error,
                                           tree_device_prefix)
                         : emit_result_set(rs, fmt, args.no_header, destination,
                                           offset, limit, emitted_rows,
                                           &output_error, tree_device_prefix);
    reader.destroy_query_data_set(rs);
    if (!output_error.empty()) {
        err << "Error: " << output_error << "\n";
        return kExitFile;
    }
    if (wret == common::E_OK) {
        if (staged) {
            if (!staged->publish(out)) wret = common::E_FILE_WRITE_ERR;
        } else {
            out.flush();
        }
        if (!out.good()) {
            wret = common::E_FILE_WRITE_ERR;
        }
    }
    if (wret == common::E_OUT_OF_RANGE) {
        err << "Error: offset exceeds matched row count\n";
        return kExitUsage;
    }
    if (wret != 0) {
        err << "Error: failed to read rows: " << error_code_message(wret)
            << "\n";
        return wret == common::E_FILE_WRITE_ERR ? kExitRuntime : kExitFile;
    }
    return kExitOk;
}

int run_multi_file_row_query(const ParsedArgs& args, const SourceOptions& opts,
                             OutputFormat fmt, std::ostream& out,
                             std::ostream& err, long long offset,
                             long long limit) {
    std::vector<std::string> files;
    bool is_multi = false;
    const int disc_ret = discover_tsfiles(args.file, files, is_multi, err);
    if (disc_ret != kExitOk) {
        return disc_ret;
    }
    std::vector<FileQuickMeta> kept;
    size_t pruned = 0;
    const int prune_ret =
        prune_files_for_query(files, args, opts, kept, pruned, err);
    if (prune_ret != kExitOk) {
        return prune_ret;
    }
    if (args.verbose) {
        err << "[tsfile-cli] discovered=" << files.size()
            << " scanned=" << kept.size() << " pruned=" << pruned << "\n";
    }
    if (kept.empty()) {
        if (offset > 0) {
            err << "Error: offset exceeds matched row count\n";
            return kExitUsage;
        }
        if (fmt == OutputFormat::kArrowStream) {
            // Emit a schema-only Arrow IPC stream (Schema + EOS) from the
            // first discovered file matching the requested object scope so
            // downstream SQL/Arrow consumers still receive the projected
            // schema over an empty relation when all files are pruned.
            const int64_t q_start = args.has_start
                                        ? static_cast<int64_t>(args.start)
                                        : std::numeric_limits<int64_t>::min();
            const int64_t q_end = args.has_end
                                      ? static_cast<int64_t>(args.end)
                                      : std::numeric_limits<int64_t>::max();
            for (size_t fi = 0; fi < files.size(); ++fi) {
                storage::TsFileReader reader;
                std::ostringstream open_err;
                if (open_tsfile_reader(files[fi], opts, reader, nullptr,
                                       open_err) != kExitOk) {
                    continue;
                }
                ParsedArgs one_args = args;
                one_args.file = files[fi];
                RowQuerySelection selection;
                std::ostringstream sel_err;
                if (resolve_row_query_selection(one_args, reader, selection,
                                                sel_err) != kExitOk) {
                    reader.close();
                    continue;
                }
                storage::ResultSet* rs = nullptr;
                int qret = 0;
                storage::Expression::Ptr tag_filter;
                storage::Expression::Ptr field_filter;
                if (selection.table_model) {
                    const int tf_ret = build_table_tag_filter(
                        one_args, reader, selection.object, err, tag_filter);
                    if (tf_ret != kExitOk) {
                        reader.close();
                        return tf_ret;
                    }
                    const int ff_ret = build_table_field_filter(
                        one_args, reader, selection.object, err, field_filter);
                    if (ff_ret != kExitOk) {
                        reader.close();
                        return ff_ret;
                    }
                    qret = reader.query(selection.object, selection.columns,
                                        q_start, q_end, rs, tag_filter.get(),
                                        field_filter.get());
                } else {
                    qret = reader.query(selection.columns, q_start, q_end, rs);
                }
                if (qret != 0 || rs == nullptr) {
                    if (rs != nullptr) reader.destroy_query_data_set(rs);
                    reader.close();
                    err << "Error: query failed on '" << files[fi]
                        << "': " << error_code_message(qret) << "\n";
                    return kExitFile;
                }
                auto meta = rs->get_metadata();
                const uint32_t ncol = meta->get_column_count();
                const std::string pfx = selection.table_model
                                            ? std::string()
                                            : selection.object + ".";
                std::vector<std::string> hdr;
                std::vector<common::TSDataType> types;
                hdr.reserve(ncol);
                types.reserve(ncol);
                for (uint32_t c = 1; c <= ncol; ++c) {
                    std::string cname = meta->get_column_name(c);
                    if (!pfx.empty() && cname.size() > pfx.size() &&
                        cname.compare(0, pfx.size(), pfx) == 0) {
                        cname = cname.substr(pfx.size());
                    }
                    hdr.push_back(cname);
                    types.push_back(meta->get_column_type(c));
                }
                ArrowIpcStreamWriter empty_writer(out, hdr, types);
                const bool ok =
                    empty_writer.write_schema() && empty_writer.finish();
                reader.destroy_query_data_set(rs);
                reader.close();
                if (!ok) {
                    err << "Error: " << empty_writer.error() << "\n";
                    return kExitRuntime;
                }
                out.flush();
                return out.good() ? kExitOk : kExitRuntime;
            }
        }
        return kExitOk;
    }

    const int64_t start = args.has_start ? static_cast<int64_t>(args.start)
                                         : std::numeric_limits<int64_t>::min();
    const int64_t end = args.has_end ? static_cast<int64_t>(args.end)
                                     : std::numeric_limits<int64_t>::max();

    long long rem_offset = offset;
    long long rem_limit = limit;
    long long total_emitted = 0;

    std::unique_ptr<ArrowIpcStreamWriter> arrow_writer;
    std::unique_ptr<RowWriter> text_writer;
    std::vector<std::string> canonical_header;
    std::vector<common::TSDataType> canonical_types;

    for (size_t fi = 0; fi < kept.size(); ++fi) {
        if (rem_limit == 0) {
            break;
        }
        storage::TsFileReader reader;
        const int open_ret =
            open_tsfile_reader(kept[fi].path, opts, reader, nullptr, err);
        if (open_ret != kExitOk) {
            return open_ret;
        }
        ParsedArgs one_args = args;
        one_args.file = kept[fi].path;
        RowQuerySelection selection;
        const int sel_ret =
            resolve_row_query_selection(one_args, reader, selection, err);
        if (sel_ret != kExitOk) {
            reader.close();
            return sel_ret;
        }

        storage::ResultSet* rs = nullptr;
        int qret = 0;
        storage::Expression::Ptr tag_filter;
        storage::Expression::Ptr field_filter;
        if (selection.table_model) {
            const int tf_ret = build_table_tag_filter(
                one_args, reader, selection.object, err, tag_filter);
            if (tf_ret != kExitOk) {
                reader.close();
                return tf_ret;
            }
            const int ff_ret = build_table_field_filter(
                one_args, reader, selection.object, err, field_filter);
            if (ff_ret != kExitOk) {
                reader.close();
                return ff_ret;
            }
            qret = reader.query(selection.object, selection.columns, start, end,
                                rs, tag_filter.get(), field_filter.get());
        } else {
            qret = reader.query(selection.columns, start, end, rs);
        }
        if (qret != 0 || rs == nullptr) {
            err << "Error: query failed on '" << kept[fi].path
                << "': " << error_code_message(qret) << "\n";
            if (rs != nullptr) reader.destroy_query_data_set(rs);
            reader.close();
            return kExitFile;
        }

        auto meta = rs->get_metadata();
        const uint32_t ncol = meta->get_column_count();
        const std::string pfx =
            selection.table_model ? std::string() : selection.object + ".";
        std::vector<std::string> hdr;
        std::vector<common::TSDataType> types;
        hdr.reserve(ncol);
        types.reserve(ncol);
        for (uint32_t c = 1; c <= ncol; ++c) {
            std::string cname = meta->get_column_name(c);
            if (!pfx.empty() && cname.size() > pfx.size() &&
                cname.compare(0, pfx.size(), pfx) == 0) {
                cname = cname.substr(pfx.size());
            }
            hdr.push_back(cname);
            types.push_back(meta->get_column_type(c));
        }

        if (canonical_header.empty()) {
            canonical_header = hdr;
            canonical_types = types;
            if (fmt == OutputFormat::kArrowStream) {
                arrow_writer.reset(new ArrowIpcStreamWriter(
                    out, canonical_header, canonical_types));
                if (!arrow_writer->write_schema()) {
                    err << "Error: " << arrow_writer->error() << "\n";
                    reader.destroy_query_data_set(rs);
                    reader.close();
                    return kExitFile;
                }
            } else {
                text_writer.reset(new RowWriter(out, fmt, canonical_header,
                                                canonical_types, false));
                if (!text_writer->error().empty()) {
                    err << "Error: " << text_writer->error() << "\n";
                    reader.destroy_query_data_set(rs);
                    reader.close();
                    return kExitFile;
                }
            }
        } else if (hdr != canonical_header || types != canonical_types) {
            err << "Error: incompatible schema in '" << kept[fi].path
                << "' during multi-file query\n";
            reader.destroy_query_data_set(rs);
            reader.close();
            return kExitFile;
        }

        if (fmt == OutputFormat::kArrowStream) {
            const int aret = arrow_writer->append_result_set(
                rs, rem_offset, rem_limit, total_emitted);
            reader.destroy_query_data_set(rs);
            reader.close();
            if (aret != common::E_OK) {
                err << "Error: failed to stream Arrow IPC rows: "
                    << error_code_message(aret) << "\n";
                return aret == common::E_FILE_WRITE_ERR ? kExitRuntime
                                                        : kExitFile;
            }
        } else {
            bool has_next = false;
            int rcode = common::E_OK;
            while ((rcode = rs->next(has_next)) == common::E_OK && has_next) {
                if (rem_offset > 0) {
                    --rem_offset;
                    continue;
                }
                if (rem_limit == 0) {
                    break;
                }
                std::vector<std::string> cells(ncol);
                std::vector<bool> nulls(ncol, false);
                for (uint32_t c = 1; c <= ncol; ++c) {
                    if (rs->is_null(c)) {
                        nulls[c - 1] = true;
                    } else {
                        cells[c - 1] = cell_to_string(rs, c, types[c - 1]);
                    }
                }
                if (!text_writer->write(cells, nulls)) {
                    reader.destroy_query_data_set(rs);
                    reader.close();
                    err << "Error: failed to write row output\n";
                    return kExitRuntime;
                }
                ++total_emitted;
                if (rem_limit > 0) {
                    --rem_limit;
                }
            }
            reader.destroy_query_data_set(rs);
            reader.close();
            if (rcode != common::E_OK) {
                err << "Error: failed to read rows from '" << kept[fi].path
                    << "': " << error_code_message(rcode) << "\n";
                return kExitFile;
            }
        }
    }

    if (rem_offset > 0) {
        err << "Error: offset exceeds matched row count\n";
        return kExitUsage;
    }
    if (arrow_writer && !arrow_writer->finish()) {
        err << "Error: " << arrow_writer->error() << "\n";
        return kExitRuntime;
    }
    if (text_writer && !text_writer->finish()) {
        err << "Error: failed to flush row output\n";
        return kExitRuntime;
    }
    out.flush();
    return out.good() ? kExitOk : kExitRuntime;
}

}  // namespace tsfile_cli
