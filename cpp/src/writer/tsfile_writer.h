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
#ifndef WRITER_TSFILE_WRITER_H
#define WRITER_TSFILE_WRITER_H

#include <fcntl.h>

#include <climits>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "common/container/simple_vector.h"
#include "common/device_id.h"
#include "common/record.h"
#include "common/schema.h"
#include "common/tablet.h"

namespace storage {
class RandomAccessWriteFile;
class ChunkWriter;
class TsFileIOWriter;
class RestorableTsFileIOWriter;
}  // namespace storage

namespace storage {

extern int libtsfile_init();
extern void libtsfile_destroy();
// Returns common::E_INVALID_ARG when count would freeze the chunk writers
// (i.e. less than 1); leaves the field untouched on rejection.
extern int set_page_max_point_count(uint32_t page_max_ponint_count);
// Returns common::E_INVALID_ARG when degree < 2 (which collapses the index
// tree); leaves the field untouched on rejection.
extern int set_max_degree_of_index_node(uint32_t max_degree_of_index_node);

// A single TsFileWriter is safe to share across threads: every public
// operation that touches the writer's internal state (schema map, chunk
// writers, the underlying IO buffer, and flush/close bookkeeping) is
// serialized by an internal recursive mutex, so concurrent writes to
// different devices no longer race.  Note that calls are serialized rather
// than truly parallel; for independent, fully parallel write throughput use
// one writer per thread instead.
class TsFileWriter {
   public:
    TsFileWriter();
    ~TsFileWriter();
    void destroy();

    int open(const std::string& file_path, int flags, mode_t mode);
    int open(const std::string& file_path);
    int init(storage::RandomAccessWriteFile* write_file);
    /** Like init(RandomAccessWriteFile*) but the writer takes ownership of
     * @p write_file and deletes it on destroy(). */
    int init(std::unique_ptr<storage::RandomAccessWriteFile> write_file);
    int init(storage::RestorableTsFileIOWriter* rw);

    void set_generate_table_schema(bool generate_table_schema);
    int register_timeseries(const std::string& device_id,
                            const MeasurementSchema& measurement_schema);
    int register_timeseries(
        const std::string& device_path,
        const std::vector<MeasurementSchema*>& measurement_schema_vec);
    // Register the complete measurement list for an aligned device once.
    // This overload fixes the device to a single measurement. Later aligned
    // or non-aligned registration for that device returns E_INVALID_ARG,
    // including before writing, after flush, and after recovery.
    int register_aligned_timeseries(
        const std::string& device_id,
        const MeasurementSchema& measurement_schema);
    // The list must be nonempty with distinct, non-null schemas. Ownership
    // transfers to the writer only when the entire registration succeeds.
    int register_aligned_timeseries(
        const std::string& device_id,
        const std::vector<MeasurementSchema*>& measurement_schemas);
    int register_table(const std::shared_ptr<TableSchema>& table_schema);
    int write_record(const TsRecord& record);
    int write_tablet(const Tablet& tablet);
    int write_record_aligned(const TsRecord& record);
    int write_tablet_aligned(const Tablet& tablet);
    int write_tree(const Tablet& tablet);
    int write_tree(const TsRecord& record);
    int write_table(Tablet& tablet);

    /** Add or replace a binary file-level property while the writer is open. */
    int add_tsfile_property(const std::string& key, const uint8_t* value,
                            uint32_t value_len);
    int add_tsfile_property(const std::string& key,
                            const std::vector<uint8_t>& value);

    typedef std::map<std::shared_ptr<IDeviceID>, MeasurementSchemaGroup*,
                     IDeviceIDComparator>
        DeviceSchemasMap;
    typedef std::map<std::shared_ptr<IDeviceID>, MeasurementSchemaGroup*,
                     IDeviceIDComparator>::iterator DeviceSchemasMapIter;

    typedef std::unordered_map<std::string, std::shared_ptr<TableSchema>>
        TableSchemasMap;
    typedef std::unordered_map<std::string,
                               std::shared_ptr<TableSchema>>::iterator
        TableSchemasMapIter;

    DeviceSchemasMap* get_schema_group_map() { return &schemas_; }
    std::shared_ptr<TableSchema> get_table_schema(
        const std::string& table_name) const;
    int64_t calculate_mem_size_for_all_group();
    int64_t calculate_meta_mem_size() const;
    int check_memory_size_and_may_flush_chunks();
    /*
     * Flush buffer to disk file, but do not writer file index part.
     * TsFileWriter allows user to flush many times.
     */
    int flush();

    /*
     * Flushes remaining buffered data, writes the file index and footer, and
     * closes the file. Any flush failure is returned without finalizing the
     * file, so the caller can handle the error and retry if possible.
     */
    int close();

   private:
    int write_point(storage::ChunkWriter* chunk_writer, int64_t timestamp,
                    common::TSDataType data_type, const DataPoint& point);
    bool check_chunk_group_empty(MeasurementSchemaGroup* chunk_group,
                                 bool is_aligned);
    int write_point_aligned(ValueChunkWriter* value_chunk_writer,
                            int64_t timestamp, common::TSDataType data_type,
                            const DataPoint& point);
    /*
     * Create (once) the value chunk writer that carries one measurement of an
     * aligned device.  Aligned devices keep every registered measurement in
     * lock-step with the time column, so the writer has to exist before the
     * first row of that device is written.
     */
    int ensure_aligned_value_chunk_writer(
        storage::MeasurementSchema* measurement_schema);
    int maybe_seal_aligned_pages_together(
        TimeChunkWriter* time_chunk_writer,
        common::SimpleVector<ValueChunkWriter*>& value_chunk_writers,
        int32_t time_pages_before,
        const std::vector<int32_t>& value_pages_before);
    int flush_chunk_group(MeasurementSchemaGroup* chunk_group, bool is_aligned);
    int flush_chunk_group_encoded(MeasurementSchemaGroup* chunk_group,
                                  bool is_aligned);

    // Numeric columns (bool/int32/int64/float/double) share one body:
    // non-aligned ChunkWriter skips null rows entirely.  Defined in the .cc;
    // every instantiation lives in that translation unit.
    template <typename T>
    int write_typed_column(storage::ChunkWriter* chunk_writer,
                           int64_t* timestamps, T* col_values,
                           common::BitMap& col_notnull_bitmap,
                           uint32_t start_idx, uint32_t end_idx);
    int write_typed_column(ChunkWriter* chunk_writer, int64_t* timestamps,
                           Tablet::StringColumn* string_col,
                           common::BitMap& col_notnull_bitmap,
                           uint32_t start_idx, uint32_t end_idx);

    template <typename MeasurementNamesGetter>
    int do_check_schema(
        std::shared_ptr<IDeviceID> device_id,
        MeasurementNamesGetter& measurement_names,
        common::SimpleVector<storage::ChunkWriter*>& chunk_writers,
        common::SimpleVector<common::TSDataType>& data_types);

    template <typename MeasurementNamesGetter>
    int do_check_schema_aligned(
        std::shared_ptr<IDeviceID> device_id,
        MeasurementNamesGetter& measurement_names,
        storage::TimeChunkWriter*& time_chunk_writer,
        common::SimpleVector<storage::ValueChunkWriter*>& value_chunk_writers,
        common::SimpleVector<common::TSDataType>& data_types);
    int do_check_schema_table(
        std::shared_ptr<IDeviceID> device_id, Tablet& tablet,
        storage::TimeChunkWriter*& time_chunk_writer,
        common::SimpleVector<storage::ValueChunkWriter*>& value_chunk_writers);

    int do_check_and_prepare_tablet(Tablet& tablet);
    // std::vector<storage::ChunkWriter*> &chunk_writers);
    int write_column(storage::ChunkWriter* chunk_writer, const Tablet&,
                     int col_idx, uint32_t start_idx = 0,
                     uint32_t end_idx = UINT32_MAX);
    int time_write_column(TimeChunkWriter* time_chunk_writer,
                          const Tablet& tablet, uint32_t start_idx = 0,
                          uint32_t end_idx = UINT32_MAX);
    int register_timeseries(const std::string& device_path,
                            MeasurementSchema* measurement_schema);
    std::vector<std::pair<std::shared_ptr<IDeviceID>, int>>
    split_tablet_by_device(const Tablet& tablet);

   private:
    // Serializes every public operation so one writer can be shared across
    // threads.  Recursive because flush() is reached both directly and from
    // write_record/write_tablet/write_table via check_memory_size..., and
    // because close() calls flush().
    mutable std::recursive_mutex write_mutex_;
    storage::RandomAccessWriteFile* write_file_;
    storage::TsFileIOWriter* io_writer_;
    // device_id -> MeasurementSchemaGroup
    DeviceSchemasMap schemas_;
    bool start_file_done_;
    // record count since last flush
    int64_t record_count_since_last_flush_;
    // record count for next memory check
    int64_t record_count_for_next_mem_check_;
    bool write_file_created_;
    bool io_writer_owned_;  // false when init(RestorableTsFileIOWriter*)
    // Only the recovery init path sets this true: subsequent writes must
    // refuse timestamps <= the recovered per-device last_time_ so the chunk
    // ordering invariants preserved by RestorableTsFileIOWriter are not
    // broken by appending older data.
    bool enforce_recovered_last_time_order_ = false;
    bool table_aligned_ = true;
    // Set once a partial-write failure leaves the per-column chunk writers
    // out of sync (e.g. parallel aligned tablet write where one task fails
    // mid-way while others succeed).  Subsequent write/flush/close calls
    // refuse to operate so that the on-disk file isn't sealed with row
    // counts that disagree between time and value columns.
    bool unrecoverable_ = false;
    // Test-only accessor for the unrecoverable contract: real triggers
    // (parallel task failure, out-of-order timestamps across multiple chunk
    // writers) are hard to drive deterministically, but the contract —
    // flush/close refuse — can be unit-tested directly.
    friend class TsFileWriterUnrecoverableTest;

    // After recovery (enforce_recovered_last_time_order_), returns true when
    // `timestamp` must be rejected because it would land at or before a
    // flushed chunk's end_time for this device. With
    // allow_non_decreasing_timestamps_ enabled only strictly decreasing
    // timestamps are rejected; otherwise equality is rejected too.
    bool recovered_last_time_order_violated(
        const std::shared_ptr<IDeviceID>& device_id, int64_t timestamp) const;

    // Non-aligned pre-validation.  Both helpers reject a whole record /
    // tablet before any column is written when a timestamp would violate the
    // configured order (strictly increasing by default, non-decreasing when
    // allow_non_decreasing_timestamps_ is enabled).  They mirror exactly
    // which rows the non-aligned path actually writes: every point of a
    // record, and every non-null row of every tablet column.  The tablet
    // check also applies the recovered per-device floor to each column's
    // first written row, which can differ from tablet.timestamps_[0] when the
    // leading rows are null.
    int check_record_timestamp_order(
        common::SimpleVector<storage::ChunkWriter*>& chunk_writers,
        int64_t timestamp);
    int check_tablet_timestamp_order(
        const Tablet& tablet, const std::shared_ptr<IDeviceID>& device_id,
        common::SimpleVector<storage::ChunkWriter*>& chunk_writers,
        uint32_t start_idx, uint32_t end_idx);

    int write_column_batch(storage::ChunkWriter* chunk_writer,
                           const Tablet& tablet, int col_idx,
                           uint32_t start_idx, uint32_t end_idx);
    int time_write_column_batch(TimeChunkWriter* time_chunk_writer,
                                const Tablet& tablet, uint32_t start_idx,
                                uint32_t end_idx);
    int value_write_column_batch(ValueChunkWriter* value_chunk_writer,
                                 const Tablet& tablet, int col_idx,
                                 uint32_t start_idx, uint32_t end_idx);
};

}  // end namespace storage

#endif  // WRITER_TSFILE_WRITER_H
