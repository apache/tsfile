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
#ifndef READER_SINGLE_DEVICE_TSBLOCK_READER_H
#define READER_SINGLE_DEVICE_TSBLOCK_READER_H

#include "common/tsblock/tsblock.h"
#include "reader/block/tsblock_reader.h"
#include "reader/filter/aligned_field_filter.h"
#include "reader/filter/filter.h"
#include "reader/filter/selection_mask.h"
#include "reader/imeta_data_querier.h"
#include "reader/task/device_query_task.h"

namespace storage {

class DeviceQueryTask;
class MeasurementColumnContext;
class IdColumnContext;

// One output TsBlock shared by every device a reader visits. A device-ordered
// scan builds the same time+value layout for each series; allocating a fresh
// block (and faulting in its per-column buffers) per device is a large share of
// the query cost once the table is wide, so the layout is kept and only rebuilt
// when the column count or value types change.
class ReusableTsBlock {
   public:
    ReusableTsBlock() {}
    ~ReusableTsBlock() { release(); }
    ReusableTsBlock(const ReusableTsBlock&) = delete;
    ReusableTsBlock& operator=(const ReusableTsBlock&) = delete;

    // Returns a block matching `wanted` (time + value columns), reusing the
    // previous buffers when the shape matches. The caller resets it before use.
    common::TsBlock* acquire(const common::TupleDesc& wanted,
                             uint32_t max_rows) {
        bool rebuild = block_ == nullptr || max_rows_ != max_rows ||
                       desc_.get_column_count() != wanted.get_column_count();
        if (!rebuild) {
            for (uint32_t i = 0; i < wanted.get_column_count(); i++) {
                if (desc_[i].data_type_ != wanted[i].data_type_) {
                    rebuild = true;
                    break;
                }
            }
        }
        if (rebuild) {
            release();
            for (uint32_t i = 0; i < wanted.get_column_count(); i++) {
                desc_.push_back(wanted[i]);
            }
            max_rows_ = max_rows;
            block_ = new common::TsBlock(&desc_, max_rows_);
            if (block_->init() != common::E_OK) {
                delete block_;
                block_ = nullptr;
            }
#ifdef ENABLE_TEST
            ++build_count_;
#endif
            return block_;
        }
        // Same layout: refresh names in place, the block points at desc_.
        for (uint32_t i = 0; i < wanted.get_column_count(); i++) {
            desc_[i] = wanted[i];
        }
        return block_;
    }

    void release() {
        if (block_ != nullptr) {
            delete block_;
            block_ = nullptr;
        }
        desc_.release();
        max_rows_ = 0;
    }

#ifdef ENABLE_TEST
    // Blocks allocated so far; a reuse of a matching layout does not count.
    size_t TEST_build_count() const { return build_count_; }
#endif

   private:
    common::TupleDesc desc_;
    common::TsBlock* block_ = nullptr;
    uint32_t max_rows_ = 0;
#ifdef ENABLE_TEST
    size_t build_count_ = 0;
#endif
};

class SingleDeviceTsBlockReader : public TsBlockReader {
   public:
    explicit SingleDeviceTsBlockReader(DeviceQueryTask* device_query_task,
                                       uint32_t block_size,
                                       IMetadataQuerier* metadata_querier,
                                       TsFileIOReader* tsfile_io_reader,
                                       Filter* time_filter,
                                       Filter* field_filter);
    // Qualified call: close() is virtual, but a destructor must not dispatch
    // to derived overrides.
    ~SingleDeviceTsBlockReader() { SingleDeviceTsBlockReader::close(); }
    int has_next(bool& has_next) override;
    int next(common::TsBlock*& ret_block) override;
    int init(DeviceQueryTask* device_query_task, uint32_t block_size,
             Filter* time_filter, Filter* field_filter);
    int init(DeviceQueryTask* device_query_task, uint32_t block_size,
             Filter* time_filter, Filter* field_filter, int row_offset,
             int row_limit);
    void close() override;

    // Borrow a block that can be reused across devices (see ReusableTsBlock).
    void set_reusable_block(ReusableTsBlock* block) { reusable_block_ = block; }

    int get_remaining_offset() const { return remaining_offset_; }
    int get_remaining_limit() const { return remaining_limit_; }
    int32_t get_dense_row_count() const { return dense_row_count_; }

   private:
    int init_internal(DeviceQueryTask* device_query_task, uint32_t block_size,
                      Filter* time_filter, Filter* field_filter);
    int construct_column_context(const ITimeseriesIndex* time_series_index,
                                 Filter* time_filter, int ssi_offset,
                                 int ssi_limit);
    int fill_measurements(
        std::vector<MeasurementColumnContext*>& column_contexts);
    int fill_ids();
    int satisfy_field_filter(bool& satisfied);
    int advance_column(MeasurementColumnContext* column_context);
    void remove_column_context(MeasurementColumnContext* column_context);
    int32_t compute_dense_row_count(
        const std::vector<ITimeseriesIndex*>& ts_indexes);
    // Fast path for aligned data: all columns share the same timestamps,
    // so no per-row merge-sort is needed.
    int has_next_aligned(bool& has_next);
    int has_next_aligned_filtered(bool& has_next);

    DeviceQueryTask* device_query_task_;
    Filter* field_filter_;
    AlignedFieldFilter* aligned_field_filter_ = nullptr;
    uint32_t block_size_;
    common::TsBlock* current_block_ = nullptr;
    std::vector<common::ColAppender*> col_appenders_;
    common::RowAppender* row_appender_ = nullptr;
    common::TupleDesc tuple_desc_;
    bool last_block_returned_ = true;
    std::map<std::string, MeasurementColumnContext*> field_column_contexts_;
    // Borrowed from field_column_contexts_; it supplies timestamps, not values.
    MeasurementColumnContext* time_only_context_ = nullptr;
    std::map<std::string, IdColumnContext> id_column_contexts_;
    int64_t next_time_ = 0;
    int64_t time_column_index_ = 0;
    TsFileIOReader* tsfile_io_reader_;
    common::PageArena pa_;
    int remaining_offset_ = 0;
    int remaining_limit_ = -1;
    int32_t dense_row_count_ = -1;
    bool row_offset_pushed_to_ssi_ = false;
    // Populated in init() when every field column comes from an aligned chunk.
    // Provides cache-friendly vector iteration for has_next_aligned().
    bool all_aligned_ = false;
    uint32_t aligned_col_count_ = 0;
    std::vector<MeasurementColumnContext*> aligned_vec_;
    SelectionMask aligned_filter_mask_;
    uint32_t aligned_filter_next_row_ = 0;
    bool aligned_filter_mask_valid_ = false;
    // Output block owned by the enclosing device-ordered reader and handed to
    // this device's aligned multi-value reader, so the per-column buffers
    // survive across devices. Null when this reader owns nothing (standalone).
    ReusableTsBlock* reusable_block_ = nullptr;
};

class MeasurementColumnContext {
   public:
    explicit MeasurementColumnContext(TsFileIOReader* tsfile_io_reader)
        : tsfile_io_reader_(tsfile_io_reader) {}

    virtual ~MeasurementColumnContext() = default;

    virtual void fill_into(
        std::vector<common::ColAppender*>& col_appenders) = 0;

    virtual void remove_from(std::map<std::string, MeasurementColumnContext*>&
                                 column_context_map) = 0;

    virtual int get_next_tsblock(bool alloc_mem) = 0;

    virtual int get_current_time(int64_t& time) = 0;

    virtual int get_current_value(char*& value, uint32_t& len) = 0;

    virtual int move_iter() = 0;

    virtual int get_ssi_row_offset() const {
        return ssi_ ? ssi_->get_row_offset() : 0;
    }
    virtual void consume_ssi_row_offset(int count) {
        if (ssi_) ssi_->consume_row_offset(count);
    }

    virtual uint32_t available_rows() const = 0;
    virtual int bulk_copy_into(std::vector<common::ColAppender*>& col_appenders,
                               common::ColAppender* time_appender,
                               common::RowAppender* row_appender,
                               uint32_t count) = 0;
    virtual int skip_rows(uint32_t count) = 0;

   protected:
    TsFileIOReader* tsfile_io_reader_;
    TsFileSeriesScanIterator* ssi_ = nullptr;
    common::TsBlock* tsblock_ = nullptr;
    common::ColIterator* time_iter_ = nullptr;
    common::ColIterator* value_iter_ = nullptr;
};

class SingleMeasurementColumnContext : public MeasurementColumnContext {
   public:
    explicit SingleMeasurementColumnContext(TsFileIOReader* tsfile_io_reader)
        : MeasurementColumnContext(tsfile_io_reader) {}
    ~SingleMeasurementColumnContext() override {
        if (time_iter_) {
            delete time_iter_;
            time_iter_ = nullptr;
        }
        if (value_iter_) {
            delete value_iter_;
            value_iter_ = nullptr;
        }
        if (ssi_) {
            ssi_->revert_tsblock();
        }
        tsfile_io_reader_->revert_ssi(ssi_);
        ssi_ = nullptr;
    }

    void fill_into(std::vector<common::ColAppender*>& col_appenders) override;
    void remove_from(std::map<std::string, MeasurementColumnContext*>&
                         column_context_map) override;
    int init(DeviceQueryTask* device_query_task,
             const ITimeseriesIndex* time_series_index, Filter* time_filter,
             const std::vector<int32_t>& pos_in_result, common::PageArena& pa,
             int ssi_offset = 0, int ssi_limit = -1);
    int get_next_tsblock(bool alloc_mem) override;
    int get_current_time(int64_t& time) override;
    int get_current_value(char*& value, uint32_t& len) override;
    int move_iter() override;
    uint32_t available_rows() const override;
    int bulk_copy_into(std::vector<common::ColAppender*>& col_appenders,
                       common::ColAppender* time_appender,
                       common::RowAppender* row_appender,
                       uint32_t count) override;
    int skip_rows(uint32_t count) override;

   private:
    std::string column_name_;
    std::vector<int32_t> pos_in_result_;
};

class VectorMeasurementColumnContext final : public MeasurementColumnContext {
   public:
    explicit VectorMeasurementColumnContext(TsFileIOReader* tsfile_io_reader)
        : MeasurementColumnContext(tsfile_io_reader) {}
    ~VectorMeasurementColumnContext() override;

    void fill_into(std::vector<common::ColAppender*>& col_appenders) override;
    void remove_from(std::map<std::string, MeasurementColumnContext*>&
                         column_context_map) override;
    int init(DeviceQueryTask* device_query_task,
             const std::vector<std::string>& measurement_names,
             Filter* time_filter,
             std::vector<std::vector<int32_t>>& pos_in_result,
             common::PageArena& pa, AlignedFieldFilter* field_filter = nullptr,
             int ssi_offset = 0, int ssi_limit = -1,
             ReusableTsBlock* reusable_block = nullptr);
    int get_next_tsblock(bool alloc_mem) override;
    int get_current_time(int64_t& time) override;
    int get_current_value(char*& value, uint32_t& len) override;
    int move_iter() override;
    uint32_t available_rows() const override;
    int bulk_copy_into(std::vector<common::ColAppender*>& col_appenders,
                       common::ColAppender* time_appender,
                       common::RowAppender* row_appender,
                       uint32_t count) override;
    int skip_rows(uint32_t count) override;
    int evaluate_filter(const AlignedFieldFilter& filter, SelectionMask& mask);
    int filtered_bulk_copy_into(
        std::vector<common::ColAppender*>& col_appenders,
        common::ColAppender* time_appender,
        common::ColAppender* extra_time_appender,
        common::RowAppender* row_appender, const SelectionMask& mask,
        uint32_t& source_row, int& remaining_offset, int& remaining_limit,
        uint32_t& copied, bool& block_exhausted);

   private:
    // These helpers never load another SSI TsBlock: callers may still hold a
    // selection mask and source-row cursor belonging to the current block.
    void copy_rows_in_current_block(
        std::vector<common::ColAppender*>& col_appenders,
        common::ColAppender* time_appender,
        common::ColAppender* extra_time_appender,
        common::RowAppender* row_appender, uint32_t count);
    void skip_rows_in_current_block(uint32_t count);

    std::vector<std::string> column_names_;
    std::vector<std::vector<int32_t>> pos_in_result_;
    std::vector<common::ColIterator*> value_iters_;
    bool exhausted_ = false;
};

class IdColumnContext {
   public:
    explicit IdColumnContext(const std::vector<int32_t>& pos_in_result,
                             int32_t pos_in_device_id)
        : pos_in_result_(pos_in_result), pos_in_device_id_(pos_in_device_id) {}
    const std::vector<int32_t> pos_in_result_;
    const int32_t pos_in_device_id_;
};
}  // namespace storage

#endif  // READER_SINGLE_DEVICE_TSBLOCK_READER_H
