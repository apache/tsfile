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

#include "qds_without_timegenerator.h"

#include "utils/errno_define.h"
#include "utils/util_define.h"

using namespace common;

namespace storage {

int QDSWithoutTimeGenerator::init(TsFileIOReader* io_reader,
                                  QueryExpression* qe) {
    remaining_offset_ = 0;
    remaining_limit_ = -1;
    is_single_path_ = false;
    return init_internal(io_reader, qe);
}

int QDSWithoutTimeGenerator::init_prepared(
    TsFileIOReader* io_reader, const std::shared_ptr<PreparedSeries>& prepared,
    Filter* owned_time_filter, int offset, int limit,
    const std::string& column_name) {
    pa_.reset();
    pa_.init(512, common::MOD_TSFILE_READER);
    io_reader_ = io_reader;
    qe_ = nullptr;
    owned_time_filter_ = owned_time_filter;
    remaining_offset_ = offset;
    remaining_limit_ = limit;
    is_single_path_ = true;
    index_lookup_.insert({"time", 0});

    TsFileSeriesScanIterator* ssi = nullptr;
    int ret =
        io_reader_->alloc_prepared_ssi(prepared, ssi, pa_, owned_time_filter_);
    if (ret == E_NO_MORE_DATA) {
        // Preserve the normal empty-result contract even when the global
        // statistic rejects the range before an SSI is allocated.
        row_record_ = new RowRecord(1);
        result_set_metadata_ = std::make_shared<ResultSetMetadata>(
            std::vector<std::string>(), std::vector<common::TSDataType>());
        return E_OK;
    }
    if (ret != E_OK) {
        return ret;
    }
    const bool table_aligned = ssi->is_multi_value();
    ssi->set_row_range(offset, table_aligned ? -1 : limit);
    ssi_vec_.push_back(ssi);
    tsblocks_.resize(1);
    time_iters_.resize(1);
    value_iters_.resize(1);
    row_record_ = new RowRecord(2);
    index_lookup_.insert({column_name, 1});
    if (RET_FAIL(load_next_tsblock(0, true))) {
        return ret;
    }
    remaining_offset_ = ssi->get_row_offset();
    if (!table_aligned) {
        remaining_limit_ = ssi->get_row_limit();
    }
    result_set_metadata_ = std::make_shared<ResultSetMetadata>(
        std::vector<std::string>(1, column_name),
        std::vector<common::TSDataType>(1, ssi->get_data_type()));
    return E_OK;
}

int QDSWithoutTimeGenerator::init(TsFileIOReader* io_reader,
                                  QueryExpression* qe, int offset, int limit) {
    remaining_offset_ = offset;
    remaining_limit_ = limit;
    is_single_path_ = false;
    return init_internal(io_reader, qe);
}

int QDSWithoutTimeGenerator::init(TsFileIOReader* io_reader,
                                  QueryExpression* query,
                                  const Expression& predicate, int offset,
                                  int limit) {
    remaining_offset_ = offset;
    remaining_limit_ = limit;
    qe_ = query;
    int ret =
        AlignedFieldFilter::from_expression(predicate, row_predicate_, false);
    if (ret != E_OK) return ret;
    return init_internal(io_reader, query);
}

namespace {
// Resolve short measurement names against the projection. A predicate may
// also name a full path on a device absent from the projection.
int resolve_series(const std::string& reference,
                   const std::vector<Path>& selected, Path& path) {
    const Path* match = nullptr;
    for (const auto& candidate : selected) {
        if (candidate.full_path_ == reference) {
            path = candidate;
            return E_OK;
        }
        if (candidate.measurement_ == reference) {
            if (match && match->full_path_ != candidate.full_path_)
                return E_INVALID_ARG;
            match = &candidate;
        }
    }
    if (match) {
        path = *match;
        return E_OK;
    }
    try {
        path = Path(reference);
    } catch (const std::runtime_error&) {
        return E_INVALID_PATH;
    }
    if (path.full_path_ != path.measurement_) return E_OK;
    if (selected.empty()) return E_INVALID_PATH;
    const auto device = selected.front().device_id_->get_device_name();
    for (const auto& candidate : selected)
        if (candidate.device_id_->get_device_name() != device)
            return E_INVALID_ARG;
    path.device_id_ = selected.front().device_id_;
    path.full_path_ = device + "." + path.measurement_;
    return E_OK;
}
}  // namespace

int QDSWithoutTimeGenerator::init_internal(TsFileIOReader* io_reader,
                                           QueryExpression* qe) {
    int ret = E_OK;  // cppcheck-suppress unreadVariable
    pa_.reset();
    pa_.init(512, common::MOD_TSFILE_READER);
    io_reader_ = io_reader;
    qe_ = qe;

    std::vector<Path> paths = qe_->selected_series_;
    const size_t selected_count = paths.size();
    size_t projected_count = 0;
    std::map<std::string, std::string> filter_paths;
    if (row_predicate_) {
        for (const auto& path : paths) {
            if (!path.device_id_ || path.measurement_.empty())
                return E_INVALID_PATH;
        }
        for (const auto& name : row_predicate_->referenced_columns()) {
            Path path;
            int status = resolve_series(name, qe_->selected_series_, path);
            if (status != E_OK) return status;
            filter_paths[name] = path.full_path_;
            if (std::none_of(paths.begin(), paths.end(), [&](const Path& p) {
                    return p.full_path_ == path.full_path_;
                }))
                paths.push_back(path);
        }
    }
    const size_t origin_path_count = paths.size();
    std::vector<Path> valid_paths;
    std::vector<std::string> column_names;
    std::vector<common::TSDataType> data_types;
    // Data type per valid path, captured from the timeseries index right after
    // alloc_ssi — while itimeseries_index_ is still live.  load_next_tsblock()
    // may later destroy() the SSI (e.g. when limit==0 yields no TsBlock), which
    // clears the index, so this must be recorded up front.
    std::vector<common::TSDataType> ssi_data_types;
    column_names.reserve(origin_path_count);
    data_types.reserve(origin_path_count);
    ssi_data_types.reserve(origin_path_count);
    Expression* global_time_expression = qe->expression_;
    Filter* global_time_filter = nullptr;
    if (!row_predicate_ && global_time_expression != nullptr) {
        global_time_filter = global_time_expression->filter_;
    }
    index_lookup_.insert({"time", 0});
    for (size_t i = 0; i < origin_path_count; i++) {
        TsFileSeriesScanIterator* ssi = nullptr;
        common::TSDataType empty_series_type = common::INVALID_DATATYPE;
        ret = io_reader_->alloc_ssi(paths[i].device_id_, paths[i].measurement_,
                                    ssi, pa_, global_time_filter,
                                    &empty_series_type);
        if (ret == E_MEASUREMENT_NOT_EXIST || ret == E_DEVICE_NOT_EXIST ||
            ret == E_NOT_EXIST) {
            // Java-aligned: silently skip paths whose device or measurement
            // doesn't exist in this file.
            ret = E_OK;
            continue;
        }
        if (ret != E_OK && ret != E_NO_MORE_DATA) {
            for (auto* allocated : ssi_vec_) {
                if (allocated) io_reader_->revert_ssi(allocated);
            }
            ssi_vec_.clear();
            return ret;
        }
        const size_t col_idx = ssi_vec_.size();
        if (i < selected_count) {
            ++projected_count;
            index_lookup_.insert({paths[i].measurement_, col_idx + 1});
            index_lookup_.insert({paths[i].full_path_, col_idx + 1});
            column_names.push_back(paths[i].full_path_);
        }
        valid_paths.push_back(paths[i]);
        ssi_vec_.push_back(ssi);
        ssi_data_types.push_back(ssi ? ssi->get_data_type()
                                     : empty_series_type);
        ret = E_OK;
    }

    size_t path_count = valid_paths.size();
    is_single_path_ = (path_count == 1 && !row_predicate_);
    // Only push offset/limit to SSI for single-path; multi-path applies at
    // merge.
    for (size_t i = 0; i < path_count; i++) {
        if (ssi_vec_[i] != nullptr) {
            ssi_vec_[i]->set_row_range(is_single_path_ ? remaining_offset_ : 0,
                                       is_single_path_ ? remaining_limit_ : -1);
        }
    }
    row_record_ = new RowRecord(projected_count + 1);
    tsblocks_.resize(path_count);
    time_iters_.resize(path_count);
    value_iters_.resize(path_count);

    if (row_predicate_) {
        predicate_row_arena_.init(512, common::MOD_TSFILE_READER);
        filter_only_row_.reset(new RowRecord(path_count - projected_count));
        AlignedFieldFilter::SeriesBindings bindings;
        std::map<std::string, size_t> indices;
        for (size_t i = 0; i < path_count; ++i) {
            indices.emplace(valid_paths[i].full_path_, i);
            predicate_fields_.push_back(
                i < projected_count
                    ? row_record_->get_field(i + 1)
                    : filter_only_row_->get_field(i - projected_count));
        }
        for (const auto& entry : filter_paths) {
            auto found = indices.find(entry.second);
            if (found == indices.end()) return E_COLUMN_NOT_EXIST;
            size_t i = found->second;
            bindings.emplace(entry.first, std::make_pair(i, ssi_data_types[i]));
        }
        if (RET_FAIL(row_predicate_->bind_series(bindings))) return ret;
    }

    for (size_t i = 0; i < path_count; i++) {
        if (ssi_vec_[i] == nullptr) {
            // Empty-in-range column: keep it NULL with its real data type.
            if (i < projected_count) data_types.push_back(ssi_data_types[i]);
            continue;
        }
        if (RET_FAIL(load_next_tsblock(i, true))) {
            return ret;
        }
        // Prefer the type carried by the value iterator, but fall back to the
        // timeseries-index type captured before load_next_tsblock() when no
        // TsBlock was produced (e.g. limit==0 skips every row, or the series is
        // empty).  Emitting NULL_TYPE here would surface an invalid datatype
        // (254) to callers that map the metadata onto their own type enums.
        common::TSDataType col_type = value_iters_[i] != nullptr
                                          ? value_iters_[i]->get_data_type()
                                          : ssi_data_types[i];
        if (i < projected_count) data_types.push_back(col_type);
    }
    // Single-path: SSI may have consumed offset/limit by skipping chunks/pages
    // during first load_next_tsblock(); sync so QDS does not double-apply.
    if (is_single_path_ && ssi_vec_[0] != nullptr) {
        remaining_offset_ = ssi_vec_[0]->get_row_offset();
        remaining_limit_ = ssi_vec_[0]->get_row_limit();
    }
    result_set_metadata_ =
        std::make_shared<ResultSetMetadata>(column_names, data_types);
    return E_OK;  // ignore invalid timeseries
}

void QDSWithoutTimeGenerator::close() {
    if (row_record_ != nullptr) {
        delete row_record_;
        row_record_ = nullptr;
    }
    for (size_t i = 0; i < time_iters_.size(); i++) {
        delete time_iters_[i];
        time_iters_[i] = nullptr;
    }
    time_iters_.clear();
    for (size_t i = 0; i < value_iters_.size(); i++) {
        delete value_iters_[i];
        value_iters_[i] = nullptr;
    }
    value_iters_.clear();
    heap_time_.clear();

    ASSERT(ssi_vec_.size() == tsblocks_.size());
    for (size_t i = 0; i < ssi_vec_.size(); i++) {
        if (ssi_vec_[i] != nullptr) {
            ssi_vec_[i]->revert_tsblock();
        }
    }
    for (size_t i = 0; i < ssi_vec_.size(); i++) {
        TsFileSeriesScanIterator* ssi = ssi_vec_[i];
        if (ssi != nullptr) {
            io_reader_->revert_ssi(ssi);
        }
    }
    ssi_vec_.clear();
    tsblocks_.clear();
    if (qe_ != nullptr) {
        delete qe_;
        qe_ = nullptr;
    }
    if (owned_time_filter_ != nullptr) {
        delete owned_time_filter_;
        owned_time_filter_ = nullptr;
    }
    pa_.destroy();
}

int QDSWithoutTimeGenerator::next(bool& has_next) {
    has_next = false;
    if (read_error_ != E_OK) {
        return read_error_;
    }
    // For single path, apply offset/limit at row level.
    if (is_single_path_) {
        while (true) {
            row_record_->reset();
            if (heap_time_.size() == 0) {
                has_next = false;
                return E_OK;
            }
            if (remaining_limit_ == 0) {
                has_next = false;
                return E_OK;
            }
            int64_t time = heap_time_.begin()->first;
            bool skip_row = remaining_offset_ > 0;
            if (skip_row) {
                remaining_offset_--;
            } else {
                row_record_->set_timestamp(time);
                row_record_->get_field(0)->set_value(INT64, &time,
                                                     get_len(INT64), pa_);
            }

            uint32_t len = 0;
            uint32_t idx = heap_time_.begin()->second;
            bool is_null_val = false;
            auto val_datatype = value_iters_[idx]->get_data_type();
            void* val_ptr = value_iters_[idx]->read(&len, &is_null_val);
            if (!skip_row) {
                if (!is_null_val) {
                    row_record_->get_field(idx + 1)->set_value(
                        val_datatype, val_ptr, len, pa_);
                }
            }
            value_iters_[idx]->next();

            heap_time_.erase(heap_time_.begin());

            if (!time_iters_[idx]->end()) {
                int64_t timev = *(int64_t*)(time_iters_[idx]->read(&len));
                heap_time_.insert(std::make_pair(timev, idx));
                time_iters_[idx]->next();
            } else {
                read_error_ = load_next_tsblock(idx, false);
                if (read_error_ != E_OK) {
                    return read_error_;
                }
            }

            if (skip_row) {
                continue;
            }

            // Emit this row and decrement limit.
            if (remaining_limit_ > 0) {
                remaining_limit_--;
            }
            has_next = true;
            return E_OK;
        }
    }

    // Multi-path: apply offset/limit at merge layer.
    while (true) {
        row_record_->reset();
        if (filter_only_row_) {
            filter_only_row_->reset();
            predicate_row_arena_.reset();
        }
        if (heap_time_.size() == 0) {
            has_next = false;
            return E_OK;
        }
        // Check limit (limit == 0 means no more rows needed).
        if (remaining_limit_ == 0) {
            has_next = false;
            return E_OK;
        }

        // Start at the first entry so every path at this timestamp is merged.
        auto iter = heap_time_.begin();
        int64_t time = iter->first;
        row_record_->set_timestamp(time);
        row_record_->get_field(0)->set_value(INT64, &time, get_len(INT64), pa_);

        const auto count = heap_time_.count(time);
        for (size_t i = 0; i < count; ++i) {
            uint32_t len = 0;
            bool is_null_val = false;
            auto val_datatype = value_iters_[iter->second]->get_data_type();
            void* val_ptr =
                value_iters_[iter->second]->read(&len, &is_null_val);
            if (!is_null_val) {
                auto* field = row_predicate_
                                  ? predicate_fields_[iter->second]
                                  : row_record_->get_field(iter->second + 1);
                field->set_value(val_datatype, val_ptr, len,
                                 row_predicate_ ? predicate_row_arena_ : pa_);
            }
            value_iters_[iter->second]->next();
            if (!time_iters_[iter->second]->end()) {
                int64_t timev =
                    *(int64_t*)(time_iters_[iter->second]->read(&len));
                heap_time_.insert(std::make_pair(timev, iter->second));
                time_iters_[iter->second]->next();
            } else {
                // Pass merge_cursor (current time) as min_time_hint
                // to help SSI skip chunks/pages that are entirely before
                // the current merge position.
                read_error_ =
                    load_next_tsblock_with_hint(iter->second, false, time);
                if (read_error_ != E_OK) {
                    return read_error_;
                }
            }
            iter = heap_time_.erase(iter);
        }

        if (row_predicate_) {
            bool accepted;
            read_error_ =
                row_predicate_->evaluate_row(predicate_fields_, accepted);
            if (read_error_ != E_OK) return read_error_;
            if (!accepted) continue;
        }
        // Apply offset: skip this row.
        if (remaining_offset_ > 0) {
            remaining_offset_--;
            continue;
        }

        // Emit this row and decrement limit.
        if (remaining_limit_ > 0) {
            remaining_limit_--;
        }
        has_next = true;
        return E_OK;
    }
}

bool QDSWithoutTimeGenerator::is_null(const std::string& column_name) {
    auto iter = index_lookup_.find(column_name);
    if (iter == index_lookup_.end()) {
        return true;
    } else {
        return is_null(iter->second + 1);
    }
}

bool QDSWithoutTimeGenerator::is_null(uint32_t column_index) {
    return row_record_->get_field(column_index - 1) == nullptr ||
           row_record_->get_field(column_index - 1)->type_ == NULL_TYPE;
}

RowRecord* QDSWithoutTimeGenerator::get_row_record() { return row_record_; }

std::shared_ptr<ResultSetMetadata> QDSWithoutTimeGenerator::get_metadata() {
    return result_set_metadata_;
}

int QDSWithoutTimeGenerator::load_next_tsblock(uint32_t index, bool alloc_mem) {
    if (tsblocks_[index] != nullptr) {
        delete time_iters_[index];
        time_iters_[index] = nullptr;
        delete value_iters_[index];
        value_iters_[index] = nullptr;
        tsblocks_[index]->reset();
    }

    int ret = ssi_vec_[index]->get_next(tsblocks_[index], alloc_mem);
    if (IS_SUCC(ret)) {
        time_iters_[index] = new ColIterator(0, tsblocks_[index]);
        uint32_t len = 0;
        int64_t time = *(int64_t*)(time_iters_[index]->read(&len));
        time_iters_[index]->next();
        heap_time_.insert(std::pair<uint64_t, uint32_t>(time, index));
        value_iters_[index] = new ColIterator(1, tsblocks_[index]);
    } else if (ret == E_NO_MORE_DATA) {
        if (time_iters_[index]) {
            delete time_iters_[index];
            time_iters_[index] = nullptr;
        }
        if (value_iters_[index]) {
            delete value_iters_[index];
            value_iters_[index] = nullptr;
        }
        if (tsblocks_[index]) {
            ssi_vec_[index]->destroy();
            tsblocks_[index] = nullptr;
        }
        ret = E_OK;
    }
    return ret;
}

int QDSWithoutTimeGenerator::load_next_tsblock_with_hint(
    uint32_t index, bool alloc_mem, int64_t min_time_hint) {
    if (tsblocks_[index] != nullptr) {
        delete time_iters_[index];
        time_iters_[index] = nullptr;
        delete value_iters_[index];
        value_iters_[index] = nullptr;
        tsblocks_[index]->reset();
    }

    int ret = ssi_vec_[index]->get_next(tsblocks_[index], alloc_mem, nullptr,
                                        min_time_hint);
    if (IS_SUCC(ret)) {
        time_iters_[index] = new ColIterator(0, tsblocks_[index]);
        uint32_t len = 0;
        int64_t time = *(int64_t*)(time_iters_[index]->read(&len));
        time_iters_[index]->next();
        heap_time_.insert(std::pair<uint64_t, uint32_t>(time, index));
        value_iters_[index] = new ColIterator(1, tsblocks_[index]);
    } else if (ret == E_NO_MORE_DATA) {
        if (time_iters_[index]) {
            delete time_iters_[index];
            time_iters_[index] = nullptr;
        }
        if (value_iters_[index]) {
            delete value_iters_[index];
            value_iters_[index] = nullptr;
        }
        if (tsblocks_[index]) {
            ssi_vec_[index]->destroy();
            tsblocks_[index] = nullptr;
        }
        ret = E_OK;
    }
    return ret;
}

}  // namespace storage
