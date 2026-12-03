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
#ifndef READER_DEVICE_ORDERED_TSBLOCK_READER_H
#define READER_DEVICE_ORDERED_TSBLOCK_READER_H
#include "reader/block/single_device_tsblock_reader.h"
#include "reader/block/tsblock_reader.h"
#include "reader/meta_data_querier.h"
#include "reader/task/device_task_iterator.h"
namespace storage {

class DeviceTaskIterator;
class SingleDeviceTsBlockReader;

class DeviceOrderedTsBlockReader : public TsBlockReader {
   public:
    explicit DeviceOrderedTsBlockReader(
        std::unique_ptr<DeviceTaskIterator> device_task_iterator,
        IMetadataQuerier* metadata_querier, int32_t block_size,
        TsFileIOReader* tsfile_io_reader, Filter* time_filter,
        AlignedFieldFilter::Ptr field_filter, int row_offset = 0,
        int row_limit = -1)
        : device_task_iterator_(std::move(device_task_iterator)),
          metadata_querier_(metadata_querier),
          block_size_(block_size),
          tsfile_io_reader_(tsfile_io_reader),
          time_filter_(time_filter),
          field_filter_(std::move(field_filter)),
          remaining_offset_(row_offset),
          remaining_limit_(row_limit) {}
    ~DeviceOrderedTsBlockReader() override { close(); }

    int has_next(bool& has_next) override;
    int next(common::TsBlock*& ret_block) override;
    void close() override;

   private:
    std::unique_ptr<DeviceTaskIterator> device_task_iterator_;
    IMetadataQuerier* metadata_querier_;
    int32_t block_size_;
    SingleDeviceTsBlockReader* current_reader_ = nullptr;
    TsFileIOReader* tsfile_io_reader_;
    Filter* time_filter_ = nullptr;
    AlignedFieldFilter::Ptr field_filter_ = nullptr;
    int remaining_offset_ = 0;
    int remaining_limit_ = -1;
    // Output block shared by the per-device readers this iterator creates.
    // Each device otherwise allocates (and faults in) its own block and column
    // buffers; the layout is identical across devices, so one block is enough.
    ReusableTsBlock reusable_block_;
};
}  // namespace storage

#endif  // READER_DEVICE_ORDERED_TSBLOCK_READER_H