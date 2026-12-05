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
#ifndef READER_TSFILE_EXECUTOR_H
#define READER_TSFILE_EXECUTOR_H

#include <map>
#include <memory>

#include "file/random_access_read_file.h"
#include "query_executor.h"
#include "result_set.h"

namespace storage {

class TsFileExecutor  // : public QueryExecutor
{
   public:
    TsFileExecutor();
    ~TsFileExecutor();
    int init(RandomAccessReadFile* read_file);
    int init(const std::string& file_path);
    int execute(QueryExpression* query_expr, ResultSet*& ret_qds);
    int execute(const std::vector<Path>& paths, const Expression& predicate,
                ResultSet*& result);
    int execute(QueryExpression* query_expr, ResultSet*& ret_qds, int offset,
                int limit);
    int prepare_series(const FileGeneration& generation,
                       const PreparedLocator& locator,
                       std::shared_ptr<PreparedSeries>& prepared);
    int prepare_series(
        const FileGeneration& generation, const PreparedLocator& locator,
        const std::shared_ptr<PreparedSeries>& aligned_time_owner,
        std::shared_ptr<PreparedSeries>& prepared);
    int execute_prepared(const std::shared_ptr<PreparedSeries>& prepared,
                         int64_t start_time, int64_t end_time, int offset,
                         int limit, const std::string& column_name,
                         ResultSet*& ret_qds, uint32_t block_rows = 0);
    int execute_prepared_multi(
        const std::vector<std::shared_ptr<PreparedSeries>>& prepared,
        int64_t start_time, int64_t end_time, int offset, int limit,
        ResultSet*& ret_qds, uint32_t block_rows = 0);
    void destroy_query_data_set(ResultSet* qds);
    int get_tsfile_meta(TsFileMeta*& tsfile_meta) {
        return io_reader_.get_tsfile_meta(tsfile_meta);
    }
    TsFileMeta* get_tsfile_meta() { return io_reader_.get_tsfile_meta(); }
    TsFileIOReader* get_tsfile_io_reader() { return &io_reader_; }

   private:
    int execute_may_with_global_timefilter(QueryExpression* qe,
                                           ResultSet*& ret_qds);
    int execute_with_timegenerator(QueryExpression* qe, ResultSet*& ret_qds);

   private:
    TsFileIOReader io_reader_;
    QueryExpression* query_exprs_;
    std::vector<TsFileSeriesScanIterator*> data_scan_iter_;
    std::vector<common::TsBlock*> tsblocks_;
    std::vector<common::ColIterator*> time_iters_;
    std::vector<common::ColIterator*> value_iters_;
    bool is_inited_;
};

}  // namespace storage

#endif  // READER_TSFILE_EXECUTOR_H
