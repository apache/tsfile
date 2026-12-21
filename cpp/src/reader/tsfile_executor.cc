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

#include "tsfile_executor.h"

#include "expression.h"
#include "qds_with_timegenerator.h"
#include "qds_without_timegenerator.h"
#include "reader/block/prepared_series_tsblock_reader.h"
#include "reader/filter/time_operator.h"
#include "reader/prepared_series.h"
#include "reader/table_result_set.h"

using namespace common;

namespace storage {

TsFileExecutor::TsFileExecutor()
    : io_reader_(),
      data_scan_iter_(),
      tsblocks_(),
      time_iters_(),
      value_iters_(),
      is_inited_(false) {}

TsFileExecutor::~TsFileExecutor() {}

int TsFileExecutor::init(RandomAccessReadFile* read_file) {
    int ret = E_OK;
    io_reader_.reset();
    if (RET_FAIL(io_reader_.init(read_file))) {
    } else {
        is_inited_ = true;
    }
    return ret;
}

int TsFileExecutor::init(const std::string& file_path) {
    int ret = E_OK;
    io_reader_.reset();
    if (RET_FAIL(io_reader_.init(file_path))) {
    } else {
        is_inited_ = true;
    }
    return ret;
}

namespace {

template <typename DataSet, typename... Args>
int init_query_result(TsFileIOReader* reader,
                      std::unique_ptr<QueryExpression> query,
                      ResultSet*& result, Args... args) {
    std::unique_ptr<DataSet> data_set(new DataSet);
    // Both result set implementations adopt the query at the start of init().
    const int ret = data_set->init(reader, query.release(), args...);
    result = ret == E_OK ? data_set.release() : nullptr;
    return ret;
}

}  // namespace

int TsFileExecutor::execute(QueryExpression* query_expr, ResultSet*& ret_qds) {
    ASSERT(is_inited_);
    std::unique_ptr<QueryExpression> query(query_expr);
    ret_qds = nullptr;
    if (!query) {
        return E_INVALID_ARG;
    }
    if (query->has_filter_) {
        auto* root =
            query->optimize(query->expression_, query->selected_series_);
        if (!root) {
            return E_INVALID_ARG;
        }
        if (root->type_ != GLOBALTIME_EXPR) {
            return init_query_result<QDSWithTimeGenerator>(
                &io_reader_, std::move(query), ret_qds);
        }
    }
    return init_query_result<QDSWithoutTimeGenerator>(
        &io_reader_, std::move(query), ret_qds);
}

int TsFileExecutor::execute(QueryExpression* query_expr, ResultSet*& ret_qds,
                            int offset, int limit) {
    ASSERT(is_inited_);
    if (!query_expr) {
        ret_qds = nullptr;
        return E_INVALID_ARG;
    }
    return init_query_result<QDSWithoutTimeGenerator>(
        &io_reader_, std::unique_ptr<QueryExpression>(query_expr), ret_qds,
        offset, limit);
}

int TsFileExecutor::prepare_series(const FileGeneration& generation,
                                   const PreparedLocator& locator,
                                   std::shared_ptr<PreparedSeries>& prepared) {
    ASSERT(is_inited_);
    return io_reader_.prepare_series(generation, locator, prepared);
}

int TsFileExecutor::prepare_series(
    const FileGeneration& generation, const PreparedLocator& locator,
    const std::shared_ptr<PreparedSeries>& aligned_time_owner,
    std::shared_ptr<PreparedSeries>& prepared) {
    ASSERT(is_inited_);
    return io_reader_.prepare_series(generation, locator, aligned_time_owner,
                                     prepared);
}

int TsFileExecutor::execute_prepared(
    const std::shared_ptr<PreparedSeries>& prepared, int64_t start_time,
    int64_t end_time, int offset, int limit, const std::string& column_name,
    ResultSet*& ret_qds, uint32_t block_rows) {
    ASSERT(is_inited_);
    ret_qds = nullptr;
    if (prepared == nullptr || offset < 0) {
        return E_INVALID_ARG;
    }
    auto tsblock_reader = std::unique_ptr<PreparedSeriesTsBlockReader>(
        new PreparedSeriesTsBlockReader());
    int ret = tsblock_reader->init(
        &io_reader_, prepared,
        TimeFilter::Ptr(new TimeBetween(start_time, end_time, false)), offset,
        limit, block_rows);
    if (ret != E_OK) {
        return ret;
    }
    std::vector<std::string> column_names(1, column_name);
    std::vector<common::TSDataType> data_types(
        1, tsblock_reader->value_data_type());
    ret_qds = new TableResultSet(std::move(tsblock_reader), column_names,
                                 data_types, RETURN_BATCH);
    return E_OK;
}

int TsFileExecutor::execute_prepared_multi(
    const std::vector<std::shared_ptr<PreparedSeries>>& prepared,
    int64_t start_time, int64_t end_time, int offset, int limit,
    ResultSet*& ret_qds, uint32_t block_rows) {
    ASSERT(is_inited_);
    ret_qds = nullptr;
    if (prepared.empty() || offset < 0) {
        return E_INVALID_ARG;
    }

    auto tsblock_reader = std::unique_ptr<PreparedSeriesTsBlockReader>(
        new PreparedSeriesTsBlockReader());
    int ret = tsblock_reader->init_multi(
        &io_reader_, prepared,
        TimeFilter::Ptr(new TimeBetween(start_time, end_time, false)), offset,
        limit, block_rows);
    if (ret != E_OK) {
        return ret;
    }

    std::vector<std::string> column_names;
    column_names.reserve(prepared.size());
    for (const auto& entry : prepared) {
        column_names.push_back(
            entry->index()->get_measurement_name().to_std_string());
    }
    std::vector<common::TSDataType> data_types =
        tsblock_reader->value_data_types();
    ret_qds =
        new TableResultSet(std::move(tsblock_reader), std::move(column_names),
                           std::move(data_types), RETURN_BATCH);
    return E_OK;
}

void TsFileExecutor::destroy_query_data_set(ResultSet* qds) {
    delete qds;
    qds = nullptr;
}

}  // namespace storage
