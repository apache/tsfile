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

#include "reader/table_query_executor.h"

#include "utils/db_utils.h"

namespace storage {

// FIELD filter trees deeper than this are rejected by every entry point
// (C wrapper, Cython builder and this executor): the recursive clone()/bind()/
// is_valid() traversals would otherwise overflow the stack.
constexpr int kMaxFieldFilterHeight = 512;

int TableQueryExecutor::query(const std::string& table_name,
                              const std::vector<std::string>& columns,
                              Filter* time_filter, Filter* tag_filter,
                              Filter* field_filter, ResultSet*& ret_qds) {
    // Adopt both filters immediately so every error return and any exception
    // frees them unless they are handed to the block reader below.
    std::unique_ptr<Filter> time_filter_guard(time_filter);
    std::unique_ptr<Filter> field_filter_guard(field_filter);
    int ret = common::E_OK;
    TsFileMeta* file_metadata = nullptr;
    ret_qds = nullptr;
    if (RET_FAIL(tsfile_io_reader_->get_tsfile_meta(file_metadata))) {
        return ret;
    }
    common::PageArena pa;
    pa.init(512, common::MOD_TSFILE_READER);
    MetaIndexNode* table_root = nullptr;
    std::shared_ptr<TableSchema> table_schema;
    // A schema-only table has no device-level index.  Resolve the schema
    // first, then leave table_root null so DeviceMetaIterator yields an empty
    // result set with the correct columns instead of reporting "table does
    // not exist".
    if (RET_FAIL(file_metadata->get_table_schema(table_name, table_schema))) {
        ret_qds = nullptr;
        return ret;
    }
    file_metadata->get_table_metaindex_node(table_name, table_root);
    std::vector<std::string> lower_case_column_names(columns);
    for (auto& column : lower_case_column_names) {
        to_lowercase_inplace(column);
    }
    std::shared_ptr<ColumnMapping> column_mapping =
        std::make_shared<ColumnMapping>();
    for (size_t i = 0; i < lower_case_column_names.size(); ++i) {
        column_mapping->add(lower_case_column_names[i], static_cast<int>(i),
                            *table_schema);
    }
    std::vector<common::TSDataType> data_types;
    data_types.reserve(lower_case_column_names.size());
    for (size_t i = 0; i < lower_case_column_names.size(); ++i) {
        auto ind = table_schema->find_column_index(lower_case_column_names[i]);
        if (ind < 0) {
            return common::E_COLUMN_NOT_EXIST;
        }
        data_types.push_back(table_schema->get_data_types()[ind]);
    }
    if (auto* aligned_filter =
            dynamic_cast<AlignedFieldFilter*>(field_filter_guard.get())) {
        // Matches the C wrapper limit: deeper caller-built trees would
        // overflow the recursive clone()/bind()/is_valid() traversals.
        if (aligned_filter->height() > kMaxFieldFilterHeight) {
            return common::E_INVALID_ARG;
        }
        if (!aligned_filter->is_valid()) {
            return common::E_INVALID_ARG;
        }
        // The filter may have been created against another schema; reject
        // literals that the queried schema would silently narrow.
        ret = aligned_filter->check_exact_literals(*table_schema);
        if (ret != common::E_OK) {
            return ret;
        }
        ret =
            column_mapping->add_filter_columns(*aligned_filter, *table_schema);
        if (ret != common::E_OK) {
            return ret;
        }
    }

    auto device_task_iterator =
        std::unique_ptr<DeviceTaskIterator>(new DeviceTaskIterator(
            lower_case_column_names, table_root, column_mapping,
            meta_data_querier_, tag_filter, table_schema));

    std::unique_ptr<TsBlockReader> tsblock_reader;
    switch (table_query_ordering_) {
        case TableQueryOrdering::DEVICE:
            tsblock_reader = std::unique_ptr<DeviceOrderedTsBlockReader>(
                new DeviceOrderedTsBlockReader(
                    std::move(device_task_iterator), meta_data_querier_,
                    block_size_, tsfile_io_reader_, time_filter_guard.get(),
                    field_filter_guard.get()));
            // Ownership moves to the reader only after it is constructed, so a
            // throwing allocation above cannot leak the filters.
            time_filter_guard.release();
            field_filter_guard.release();
            break;
        case TableQueryOrdering::TIME:
        default:
            ret_qds = nullptr;
            return common::E_UNSUPPORTED_ORDER;
    }
    assert(tsblock_reader != nullptr);
    ret_qds =
        new TableResultSet(std::move(tsblock_reader), lower_case_column_names,
                           data_types, return_mode_);
    return ret;
}

int TableQueryExecutor::query(const std::string& table_name,
                              const std::vector<std::string>& columns,
                              Filter* time_filter, Filter* tag_filter,
                              Filter* field_filter, int offset, int limit,
                              ResultSet*& ret_qds) {
    // Adopt both filters immediately so every error return and any exception
    // frees them unless they are handed to the block reader below.
    std::unique_ptr<Filter> time_filter_guard(time_filter);
    std::unique_ptr<Filter> field_filter_guard(field_filter);
    int ret = common::E_OK;
    TsFileMeta* file_metadata = nullptr;
    ret_qds = nullptr;
    if (RET_FAIL(tsfile_io_reader_->get_tsfile_meta(file_metadata))) {
        return ret;
    }
    common::PageArena pa;
    pa.init(512, common::MOD_TSFILE_READER);
    MetaIndexNode* table_root = nullptr;
    std::shared_ptr<TableSchema> table_schema;
    if (RET_FAIL(file_metadata->get_table_schema(table_name, table_schema))) {
        ret_qds = nullptr;
        return ret;
    }
    file_metadata->get_table_metaindex_node(table_name, table_root);
    std::vector<std::string> lower_case_column_names(columns);
    for (auto& column : lower_case_column_names) {
        to_lowercase_inplace(column);
    }
    std::shared_ptr<ColumnMapping> column_mapping =
        std::make_shared<ColumnMapping>();
    for (size_t i = 0; i < lower_case_column_names.size(); ++i) {
        column_mapping->add(lower_case_column_names[i], static_cast<int>(i),
                            *table_schema);
    }
    std::vector<common::TSDataType> data_types;
    data_types.reserve(lower_case_column_names.size());
    for (size_t i = 0; i < lower_case_column_names.size(); ++i) {
        auto ind = table_schema->find_column_index(lower_case_column_names[i]);
        if (ind < 0) {
            return common::E_COLUMN_NOT_EXIST;
        }
        data_types.push_back(table_schema->get_data_types()[ind]);
    }
    if (auto* aligned_filter =
            dynamic_cast<AlignedFieldFilter*>(field_filter_guard.get())) {
        // Matches the C wrapper limit: deeper caller-built trees would
        // overflow the recursive clone()/bind()/is_valid() traversals.
        if (aligned_filter->height() > kMaxFieldFilterHeight) {
            return common::E_INVALID_ARG;
        }
        if (!aligned_filter->is_valid()) {
            return common::E_INVALID_ARG;
        }
        // The filter may have been created against another schema; reject
        // literals that the queried schema would silently narrow.
        ret = aligned_filter->check_exact_literals(*table_schema);
        if (ret != common::E_OK) {
            return ret;
        }
        ret =
            column_mapping->add_filter_columns(*aligned_filter, *table_schema);
        if (ret != common::E_OK) {
            return ret;
        }
    }

    auto device_task_iterator =
        std::unique_ptr<DeviceTaskIterator>(new DeviceTaskIterator(
            lower_case_column_names, table_root, column_mapping,
            meta_data_querier_, tag_filter, table_schema));

    std::unique_ptr<TsBlockReader> tsblock_reader;
    switch (table_query_ordering_) {
        case TableQueryOrdering::DEVICE:
            tsblock_reader = std::unique_ptr<DeviceOrderedTsBlockReader>(
                new DeviceOrderedTsBlockReader(
                    std::move(device_task_iterator), meta_data_querier_,
                    block_size_, tsfile_io_reader_, time_filter_guard.get(),
                    field_filter_guard.get(), offset, limit));
            // Ownership moves to the reader only after it is constructed, so a
            // throwing allocation above cannot leak the filters.
            time_filter_guard.release();
            field_filter_guard.release();
            break;
        case TableQueryOrdering::TIME:
        default:
            ret_qds = nullptr;
            return common::E_UNSUPPORTED_ORDER;
    }
    assert(tsblock_reader != nullptr);
    ret_qds =
        new TableResultSet(std::move(tsblock_reader), lower_case_column_names,
                           data_types, return_mode_);
    return ret;
}

int TableQueryExecutor::query_on_tree(
    const std::vector<std::shared_ptr<IDeviceID>>& devices,
    const std::vector<std::string>& tag_columns,
    const std::vector<std::string>& field_columns, Filter* time_filter,
    ResultSet*& ret_qds) {
    // Adopt the time filter immediately so every error return and any
    // exception frees it unless it is handed to the block reader below.
    std::unique_ptr<Filter> time_filter_guard(time_filter);
    common::PageArena pa;
    pa.init(512, common::MOD_TSFILE_READER);
    int ret = common::E_OK;
    ret_qds = nullptr;
    TsFileMeta* file_meta = nullptr;
    if (RET_FAIL(tsfile_io_reader_->get_tsfile_meta(file_meta))) {
        return ret;
    }
    std::unordered_set<MetaIndexNode*> table_inodes;
    for (auto const& device : devices) {
        MetaIndexNode* table_inode = nullptr;
        if (RET_FAIL(file_meta->get_table_metaindex_node(
                device->get_table_name(), table_inode))) {
            return ret;
        }
        table_inodes.insert(table_inode);
    }

    std::vector<common::ColumnSchema> col_schema;
    for (auto const& tag : tag_columns) {
        col_schema.emplace_back(tag, common::TSDataType::STRING,
                                common::ColumnCategory::TAG);
    }

    std::unordered_map<std::string, common::TSDataType> column_types_map;

    for (auto const& device : devices) {
        bool all_collected = true;
        for (const auto& field_col : field_columns) {
            if (column_types_map.find(field_col) == column_types_map.end()) {
                all_collected = false;
                break;
            }
        }
        if (all_collected) {
            break;
        }

        std::unordered_set<std::string> measurements(field_columns.begin(),
                                                     field_columns.end());
        std::vector<ITimeseriesIndex*> index(measurements.size());
        if (RET_FAIL(tsfile_io_reader_->get_timeseries_indexes(
                device, measurements, index, pa))) {
            return ret;
        }

        for (auto* ts_index : index) {
            if (ts_index != nullptr) {
                std::string measurement_name =
                    ts_index->get_measurement_name().to_std_string();
                if (column_types_map.find(measurement_name) ==
                    column_types_map.end()) {
                    common::TSDataType type = ts_index->get_data_type();
                    column_types_map[measurement_name] = type;
                }
            }
        }
    }

    for (const auto& field_col : field_columns) {
        if (column_types_map.find(field_col) != column_types_map.end()) {
            col_schema.emplace_back(field_col, column_types_map[field_col],
                                    common::ColumnCategory::FIELD);
        } else {
            col_schema.emplace_back(field_col,
                                    common::TSDataType::INVALID_DATATYPE,
                                    common::ColumnCategory::FIELD);
        }
    }

    // Tree-derived (virtual) tables are case-sensitive: keep the original
    // casing of device path segments and measurement names so that
    // case-distinct series (e.g. "temperature" vs "Temperature") map to
    // separate columns instead of colliding.
    auto schema = std::make_shared<TableSchema>("default", col_schema,
                                                /*virtual_table=*/true);
    std::shared_ptr<ColumnMapping> column_mapping =
        std::make_shared<ColumnMapping>();
    for (size_t i = 0; i < col_schema.size(); ++i) {
        column_mapping->add(col_schema[i].column_name_, i, *schema);
    }
    std::vector<common::TSDataType> datatypes = schema->get_data_types();
    std::vector<MetaIndexNode*> index_nodes(table_inodes.begin(),
                                            table_inodes.end());
    auto device_task_iterator =
        std::unique_ptr<DeviceTaskIterator>(new DeviceTaskIterator(
            schema->get_measurement_names(), index_nodes, column_mapping,
            meta_data_querier_, nullptr, schema));
    std::unique_ptr<TsBlockReader> tsblock_reader;
    switch (table_query_ordering_) {
        case TableQueryOrdering::DEVICE:
            tsblock_reader = std::unique_ptr<DeviceOrderedTsBlockReader>(
                new DeviceOrderedTsBlockReader(
                    std::move(device_task_iterator), meta_data_querier_,
                    block_size_, tsfile_io_reader_, time_filter_guard.get(),
                    nullptr));
            // Ownership moves to the reader only after it is constructed.
            time_filter_guard.release();
            break;
        case TableQueryOrdering::TIME:
        default:
            return common::E_UNSUPPORTED_ORDER;
    }
    assert(tsblock_reader != nullptr);
    ret_qds = new TableResultSet(std::move(tsblock_reader),
                                 schema->get_measurement_names(),
                                 schema->get_data_types());
    return ret;
}

void TableQueryExecutor::destroy_query_data_set(ResultSet* qds) { delete qds; }
}  // end namespace storage
