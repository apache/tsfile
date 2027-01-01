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
#ifndef READER_TABLE_QUERY_EXECUTOR_H
#define READER_TABLE_QUERY_EXECUTOR_H

#include <memory>

#include "common/schema.h"
#include "file/random_access_read_file.h"
#include "reader/block/device_ordered_tsblock_reader.h"
#include "reader/block/tsblock_reader.h"
#include "reader/column_mapping.h"
#include "reader/filter/field_filter.h"
#include "reader/filter/tag_filter.h"
#include "reader/filter/time_filter.h"
#include "reader/meta_data_querier.h"
#include "reader/task/device_task_iterator.h"
#include "result_set.h"
#include "table_result_set.h"
#include "utils/errno_define.h"
namespace storage {

class DeviceTaskIterator;

class TableQueryExecutor {
   public:
    enum class TableQueryOrdering { TIME, DEVICE };

    TableQueryExecutor(IMetadataQuerier* meta_data_querier,
                       TsFileIOReader* tsfile_io_reader,
                       TableQueryOrdering table_query_ordering,
                       int block_size = 1024)
        : meta_data_querier_(meta_data_querier),
          tsfile_io_reader_(tsfile_io_reader),
          table_query_ordering_(table_query_ordering),
          block_size_(block_size) {}
    explicit TableQueryExecutor(RandomAccessReadFile* read_file)
        : table_query_ordering_(TableQueryOrdering::DEVICE), block_size_(1024) {
        tsfile_io_reader_ = new TsFileIOReader();
        tsfile_io_reader_->init(read_file);
        meta_data_querier_ = new MetadataQuerier(tsfile_io_reader_);
    }
    ~TableQueryExecutor() {
        if (meta_data_querier_ != nullptr) {
            delete meta_data_querier_;
            meta_data_querier_ = nullptr;
        }
        if (tsfile_io_reader_ != nullptr) {
            delete tsfile_io_reader_;
            tsfile_io_reader_ = nullptr;
        }
    }
    int get_whole_file_metadata(TsFileMeta*& metadata) const {
        return meta_data_querier_->get_whole_file_metadata(metadata);
    }

    // FIELD filters apply to both aligned and non-aligned table devices.
    // FieldFilter uses chunk and page pruning where possible and
    // otherwise evaluates merged rows. In the non-aligned path, candidate
    // timestamps are the union of the projected and filter-referenced FIELD
    // series; values absent at a candidate timestamp are NULL. OFFSET/LIMIT
    // count accepted rows. A valid empty time range returns an empty result for
    // either layout.
    int query(const std::shared_ptr<TableSchema>& table_schema,
              MetaIndexNode* table_root,
              const std::vector<std::string>& columns,
              TimeFilter::Ptr time_filter, int offset, int limit,
              ResultSet*& result, TagFilter::Ptr tag_filter,
              FieldFilter::Ptr field_filter, int batch_size);
    int query_on_tree(const std::vector<std::shared_ptr<IDeviceID>>& devices,
                      const std::vector<std::string>& tag_columns,
                      const std::vector<std::string>& field_columns,
                      TimeFilter::Ptr time_filter, ResultSet*& ret_qds,
                      int batch_size = -1);
    void destroy_query_data_set(ResultSet* qds);

   private:
    IMetadataQuerier* meta_data_querier_;
    TsFileIOReader* tsfile_io_reader_;
    TableQueryOrdering table_query_ordering_;
    int32_t block_size_;
};

}  // namespace storage

#endif  // READER_TABLE_QUERY_EXECUTOR_H
