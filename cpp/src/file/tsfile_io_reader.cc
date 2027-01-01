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

#include "file/tsfile_io_reader.h"

#include <limits>

#include "common/allocator/alloc_base.h"
#include "file/local_random_access_read_file.h"
#include "reader/prepared_series.h"

using namespace common;

namespace storage {
#ifdef ENABLE_TEST
int64_t TsFileIOReader::TEST_reader_memory_bytes() const {
    return ModStat::get_instance().get_stat(MOD_TSFILE_READER);
}
#endif

int TsFileIOReader::init(const std::string& file_path) {
    int ret = E_OK;
    LocalRandomAccessReadFile* local_file = new LocalRandomAccessReadFile;
    read_file_ = local_file;
    read_file_created_ = true;
    if (RET_FAIL(local_file->open(file_path))) {
    }
    return ret;
}

int TsFileIOReader::init(RandomAccessReadFile* read_file) {
    if (IS_NULL(read_file)) {
        ASSERT(false);
        return E_INVALID_ARG;
    }
    read_file_created_ = false;
    read_file_ = read_file;
    return E_OK;
}

void TsFileIOReader::reset() {
    if (read_file_ != nullptr) {
        if (read_file_created_) {
            read_file_->close();
            delete read_file_;
        }
        read_file_ = nullptr;
        // Drop everything that lives inside tsfile_meta_page_arena_ before
        // the arena is released: the index graph and the bloom filter are
        // both allocated there, and touching them afterwards is a
        // use-after-free (traps under MSVC debug heap and ASan).  Destroying
        // the bloom filter first releases its separately allocated bit set;
        // tsfile_meta_'s destructor would otherwise dereference the freed
        // BloomFilter object.
        if (tsfile_meta_.bloom_filter_ != nullptr) {
            tsfile_meta_.bloom_filter_->destroy();
            tsfile_meta_.bloom_filter_ = nullptr;
        }
        tsfile_meta_.table_metadata_index_node_map_.clear();
        tsfile_meta_page_arena_.destroy();
        {
            std::lock_guard<std::mutex> lk(device_node_cache_mu_);
            device_node_cache_.clear();
        }
        {
            std::lock_guard<std::mutex> lk(index_node_cache_mu_);
            index_node_cache_.clear();
        }
        tsfile_meta_ready_ = false;
    }
}

int TsFileIOReader::alloc_ssi(
    // NOLINTNEXTLINE(performance-unnecessary-value-param)  // public ABI
    std::shared_ptr<IDeviceID> device_id, const std::string& measurement_name,
    TsFileSeriesScanIterator*& ssi, common::PageArena& pa,
    Filter* time_filter) {
    return alloc_ssi(std::move(device_id), measurement_name, ssi, pa,
                     time_filter, nullptr);
}

int TsFileIOReader::alloc_ssi(
    // NOLINTNEXTLINE(performance-unnecessary-value-param)  // public ABI
    std::shared_ptr<IDeviceID> device_id, const std::string& measurement_name,
    TsFileSeriesScanIterator*& ssi, common::PageArena& pa, Filter* time_filter,
    common::TSDataType* out_series_type) {
    int ret = E_OK;
    if (RET_FAIL(load_tsfile_meta_if_necessary())) {
    } else if (!bloom_filter_contains(device_id->get_device_name(),
                                      measurement_name)) {
        // The measurement is absent from this file (the bloom filter has no
        // false negatives). Report it as not-found rather than E_NO_MORE_DATA
        // so callers can tell a missing series apart from one that exists but
        // has no data in the query range.
        return E_NOT_EXIST;
    } else {
        void* ssi_buf =
            mem_alloc(sizeof(TsFileSeriesScanIterator), MOD_TSFILE_READER);
        if (IS_NULL(ssi_buf)) return E_OOM;
        ssi = new (ssi_buf) TsFileSeriesScanIterator;
        ssi->init(device_id, measurement_name, read_file_, time_filter, pa);
        if (RET_FAIL(load_timeseries_index_for_ssi(device_id, measurement_name,
                                                   ssi))) {
        } else if (time_filter != nullptr &&
                   !filter_stasify(ssi->itimeseries_index_, time_filter)) {
            ret = E_NO_MORE_DATA;
            if (out_series_type != nullptr) {
                *out_series_type = ssi->get_data_type();
            }
        } else if (RET_FAIL(ssi->init_chunk_reader())) {
        }
        if (ret != E_OK) {
            ssi->destroy();
            mem_free(ssi);
            ssi = nullptr;
        }
    }
    return ret;
}

namespace {
int load_exact_timeseries_index(RandomAccessReadFile* read_file,
                                uint64_t offset, uint32_t length,
                                PageArena& arena, TimeseriesIndex*& index) {
    if (read_file == nullptr || length == 0 ||
        length > static_cast<uint32_t>(std::numeric_limits<int32_t>::max()) ||
        offset > static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) ||
        offset > static_cast<uint64_t>(read_file->file_size()) ||
        length > static_cast<uint64_t>(read_file->file_size()) - offset) {
        return E_TSFILE_CORRUPTED;
    }
    char* bytes = static_cast<char*>(arena.alloc(length));
    void* index_memory = arena.alloc(sizeof(TimeseriesIndex));
    if (bytes == nullptr || index_memory == nullptr) {
        return E_OOM;
    }
    int32_t read_length = 0;
    int ret = read_file->read(static_cast<int64_t>(offset), bytes,
                              static_cast<int32_t>(length), read_length);
    if (ret != E_OK || read_length != static_cast<int32_t>(length)) {
        return ret == E_OK ? E_TSFILE_CORRUPTED : ret;
    }
    ByteStream stream;
    stream.wrap_from(bytes, length);
    index = new (index_memory) TimeseriesIndex;
    ret = index->deserialize_from(stream, &arena);
    if (ret != E_OK || stream.read_pos() != length) {
        index = nullptr;
        return ret == E_OK ? E_TSFILE_CORRUPTED : ret;
    }
    index->set_metadata_range(static_cast<int64_t>(offset), length);
    return E_OK;
}
}  // namespace

int TsFileIOReader::prepare_series(const FileGeneration& generation,
                                   const PreparedLocator& locator,
                                   std::shared_ptr<PreparedSeries>& prepared) {
    return prepare_series(generation, locator, nullptr, prepared);
}

int TsFileIOReader::prepare_series(
    const FileGeneration& generation, const PreparedLocator& locator,
    const std::shared_ptr<PreparedSeries>& aligned_time_owner,
    std::shared_ptr<PreparedSeries>& prepared) {
    prepared.reset();
    uint64_t actual_size = 0;
    uint64_t actual_fingerprint = 0;
    if (read_file_ == nullptr || generation.file_size == 0 ||
        locator.value_metadata_length == 0 || locator.layout > 1) {
        return E_INVALID_ARG;
    }
    if (!generation.trust_index &&
        (read_file_->generation(actual_size, actual_fingerprint) != E_OK ||
         actual_size != generation.file_size ||
         (generation.file_fingerprint != 0 &&
          actual_fingerprint != generation.file_fingerprint))) {
        return E_INVALID_ARG;
    }
    std::shared_ptr<PreparedSeries> candidate =
        std::make_shared<PreparedSeries>(generation, locator);
    TimeseriesIndex* value_index = nullptr;
    int ret = load_exact_timeseries_index(
        read_file_, locator.value_metadata_offset,
        locator.value_metadata_length, candidate->arena(), value_index);
    if (ret != E_OK) {
        return ret;
    }
    if (locator.layout == 0) {
        candidate->set_index(value_index);
    } else {
        if (locator.time_metadata_length == 0) {
            return E_NOT_SUPPORT;
        }
        TimeseriesIndex* time_index = nullptr;
        if (aligned_time_owner != nullptr) {
            const FileGeneration& owner_generation =
                aligned_time_owner->generation();
            const PreparedLocator& owner_locator =
                aligned_time_owner->locator();
            auto* owner_index = dynamic_cast<AlignedTimeseriesIndex*>(
                aligned_time_owner->index());
            if (owner_generation.mapped_index_identity !=
                    generation.mapped_index_identity ||
                owner_generation.file_id != generation.file_id ||
                owner_generation.file_size != generation.file_size ||
                owner_generation.file_fingerprint !=
                    generation.file_fingerprint ||
                owner_locator.layout != 1 ||
                owner_locator.time_metadata_offset !=
                    locator.time_metadata_offset ||
                owner_locator.time_metadata_length !=
                    locator.time_metadata_length ||
                owner_index == nullptr ||
                owner_index->time_ts_idx_ == nullptr) {
                return E_INVALID_ARG;
            }
            time_index = owner_index->time_ts_idx_;
            candidate->set_aligned_time_owner(aligned_time_owner);
        } else {
            ret = load_exact_timeseries_index(
                read_file_, locator.time_metadata_offset,
                locator.time_metadata_length, candidate->arena(), time_index);
            if (ret != E_OK) {
                return ret;
            }
        }
        if (time_index->get_chunk_meta_list()->size() !=
            value_index->get_chunk_meta_list()->size()) {
            return E_NOT_SUPPORT;
        }
        void* aligned_memory =
            candidate->arena().alloc(sizeof(AlignedTimeseriesIndex));
        if (aligned_memory == nullptr) {
            return E_OOM;
        }
        AlignedTimeseriesIndex* aligned =
            new (aligned_memory) AlignedTimeseriesIndex;
        aligned->time_ts_idx_ = time_index;
        aligned->value_ts_idx_ = value_index;
        candidate->set_index(aligned);
    }
    prepared = candidate;
    return E_OK;
}

int TsFileIOReader::alloc_prepared_ssi(
    const std::shared_ptr<PreparedSeries>& prepared,
    TsFileSeriesScanIterator*& ssi, common::PageArena& pa,
    Filter* time_filter) {
    ssi = nullptr;
    if (prepared == nullptr || prepared->index() == nullptr) {
        return E_INVALID_ARG;
    }
    if (time_filter != nullptr) {
        // A device's value statistics exclude NULL cells, but their timestamps
        // still belong to the aligned rows the query must return.  Prune on the
        // shared time index instead, which has no NULLs; this mirrors
        // alloc_prepared_multi_ssi() and the aligned page/chunk filtering.
        ITimeseriesIndex* filter_index = prepared->index();
        if (auto* aligned =
                dynamic_cast<AlignedTimeseriesIndex*>(filter_index)) {
            if (aligned->time_ts_idx_ != nullptr) {
                filter_index = aligned->time_ts_idx_;
            }
        }
        if (!filter_stasify(filter_index, time_filter)) {
            return E_NO_MORE_DATA;
        }
    }
    void* memory =
        mem_alloc(sizeof(TsFileSeriesScanIterator), MOD_TSFILE_READER);
    if (memory == nullptr) {
        return E_OOM;
    }
    ssi = new (memory) TsFileSeriesScanIterator;
    int ret = ssi->init_prepared(prepared, read_file_, time_filter, pa);
    if (ret == E_OK) {
        ret = ssi->init_chunk_reader();
    }
    if (ret != E_OK) {
        ssi->destroy();
        mem_free(ssi);
        ssi = nullptr;
    }
    return ret;
}

int TsFileIOReader::alloc_prepared_multi_ssi(
    const std::vector<std::shared_ptr<PreparedSeries>>& prepared,
    TsFileSeriesScanIterator*& ssi, common::PageArena& pa,
    Filter* time_filter) {
    ssi = nullptr;
    if (prepared.empty() || prepared.front() == nullptr ||
        prepared.front()->index() == nullptr) {
        return E_INVALID_ARG;
    }
    auto* first_aligned =
        dynamic_cast<AlignedTimeseriesIndex*>(prepared.front()->index());
    if (first_aligned == nullptr || first_aligned->time_ts_idx_ == nullptr) {
        return E_NOT_SUPPORT;
    }
    if (time_filter != nullptr &&
        !filter_stasify(first_aligned->time_ts_idx_, time_filter)) {
        return E_NO_MORE_DATA;
    }

    void* memory =
        mem_alloc(sizeof(TsFileSeriesScanIterator), MOD_TSFILE_READER);
    if (memory == nullptr) {
        return E_OOM;
    }
    ssi = new (memory) TsFileSeriesScanIterator;
    int ret = ssi->init_prepared_multi(prepared, read_file_, time_filter, pa);
    if (ret == E_OK) {
        ret = ssi->init_chunk_reader();
    }
    if (ret != E_OK) {
        ssi->destroy();
        mem_free(ssi);
        ssi = nullptr;
    }
    return ret;
}

int TsFileIOReader::alloc_multi_ssi(
    // NOLINTNEXTLINE(performance-unnecessary-value-param)  // public ABI
    std::shared_ptr<IDeviceID> device_id,
    const std::vector<std::string>& measurement_names,
    TsFileSeriesScanIterator*& ssi, common::PageArena& pa, Filter* time_filter,
    const FieldFilter* field_filter) {
    int ret = E_OK;
    if (RET_FAIL(load_tsfile_meta_if_necessary())) return ret;

    void* ssi_buf =
        mem_alloc(sizeof(TsFileSeriesScanIterator), MOD_TSFILE_READER);
    if (IS_NULL(ssi_buf)) return E_OOM;
    ssi = new (ssi_buf) TsFileSeriesScanIterator;
    ssi->init(device_id, measurement_names.empty() ? "" : measurement_names[0],
              read_file_, time_filter, pa, field_filter);

    auto& ssi_pa = ssi->timeseries_index_pa_;

    // Use cached device measurement node (avoids repeated file I/O)
    CachedDeviceNode cached;
    if (RET_FAIL(get_cached_device_node(device_id, ssi_pa, cached))) {
        ssi->destroy();
        mem_free(ssi);
        ssi = nullptr;
        return ret;
    }
    auto top_node = cached.top_node;
    if (!cached.is_aligned) {
        ssi->destroy();
        mem_free(ssi);
        ssi = nullptr;
        // An empty measurement list requests only the shared aligned clock.
        // Independent series have no such clock and yield no candidate rows.
        // Named requests still fall back to individual column contexts.
        return measurement_names.empty() ? E_NO_MORE_DATA : E_NOT_SUPPORT;
    }

    // Get time column metadata
    TimeseriesIndex* time_ts_idx = nullptr;
    if (RET_FAIL(get_time_column_metadata(top_node, time_ts_idx, ssi_pa))) {
        ssi->destroy();
        mem_free(ssi);
        ssi = nullptr;
        return ret;
    }

    // Create MultiAlignedTimeseriesIndex
    void* multi_buf = ssi_pa.alloc(sizeof(MultiAlignedTimeseriesIndex));
    if (IS_NULL(multi_buf)) {
        ssi->destroy();
        mem_free(ssi);
        ssi = nullptr;
        return E_OOM;
    }
    auto* multi_idx = new (multi_buf) MultiAlignedTimeseriesIndex;
    multi_idx->time_ts_idx_ = time_ts_idx;
    // Publish ownership before any later failure so destroy() releases the
    // vector backing storage, including a partially resolved name list.
    ssi->itimeseries_index_ = multi_idx;

    // Batch-load all measurement TimeseriesIndex entries in a single pass over
    // the index tree — cheaper than N separate binary searches + file reads.
    std::vector<ITimeseriesIndex*> all_ts_idxs;
    {
        // Leaf entry deleters access arena-owned nodes. Release the entries
        // before any error path destroys the iterator and its arena.
        std::vector<std::pair<std::shared_ptr<IMetaIndexEntry>, int64_t>>
            all_leaves;
        if (RET_FAIL(get_all_leaf(top_node, all_leaves, ssi_pa))) {
        } else {
            ret = do_load_all_timeseries_index(all_leaves, ssi_pa, all_ts_idxs);
        }
    }
    if (RET_FAIL(ret)) {
        ssi->destroy();
        mem_free(ssi);
        ssi = nullptr;
        return ret;
    }
    std::unordered_map<std::string, TimeseriesIndex*> name_to_idx;
    for (ITimeseriesIndex* idx : all_ts_idxs) {
        auto* ts = static_cast<TimeseriesIndex*>(idx);
        name_to_idx[ts->get_measurement_name().to_std_string()] = ts;
    }
    for (const auto& meas_name : measurement_names) {
        auto it = name_to_idx.find(meas_name);
        if (it == name_to_idx.end()) {
            ssi->destroy();
            mem_free(ssi);
            ssi = nullptr;
            return E_NOT_EXIST;
        }
        multi_idx->value_ts_idxs_.push_back(it->second);
    }

    // Skip global statistic filter for multi — per-chunk filtering still works.

    if (RET_FAIL(ssi->init_chunk_reader())) {
        ssi->destroy();
        mem_free(ssi);
        ssi = nullptr;
    }
    return ret;
}

void TsFileIOReader::revert_ssi(TsFileSeriesScanIterator* ssi) {
    if (ssi != nullptr) {
        ssi->destroy();
        mem_free(ssi);
    }
}

int TsFileIOReader::get_device_timeseries_meta_without_chunk_meta(
    // NOLINTNEXTLINE(performance-unnecessary-value-param)  // public ABI
    std::shared_ptr<IDeviceID> device_id,
    std::vector<ITimeseriesIndex*>& timeseries_indexs, PageArena& pa) {
    int ret = E_OK;
    if (RET_FAIL(load_tsfile_meta_if_necessary())) {
        return ret;
    }
    std::shared_ptr<IMetaIndexEntry> meta_index_entry;
    int64_t end_offset;
    // Keep the shared time index in filtered metadata so table statistics
    // can derive null counts from the footer.
    if (RET_FAIL(load_device_index_entry(
            std::make_shared<DeviceIDComparable>(device_id), meta_index_entry,
            end_offset))) {
    } else if (RET_FAIL(get_device_timeseries_meta_by_offset(
                   meta_index_entry->get_offset(), end_offset,
                   timeseries_indexs, pa))) {
    }
    return ret;
}

int TsFileIOReader::get_device_timeseries_meta_by_offset(
    int64_t start_offset, int64_t end_offset,
    std::vector<ITimeseriesIndex*>& timeseries_indexs, PageArena& pa) {
    int ret = E_OK;
    if (RET_FAIL(load_tsfile_meta_if_necessary())) {
        return ret;
    }

    std::vector<std::pair<std::shared_ptr<IMetaIndexEntry>, int64_t>>
        meta_index_entry_list;
    bool is_aligned = false;
    TimeseriesIndex* time_timeseries_index = nullptr;

    ASSERT(start_offset < end_offset);
    const int32_t read_size = end_offset - start_offset;
    int32_t ret_read_len = 0;
    char* data_buf = (char*)pa.alloc(read_size);
    void* m_idx_node_buf = pa.alloc(sizeof(MetaIndexNode));
    if (IS_NULL(data_buf) || IS_NULL(m_idx_node_buf)) {
        return E_OOM;
    }
    auto* top_node_ptr = new (m_idx_node_buf) MetaIndexNode(&pa);
    auto top_node = std::shared_ptr<MetaIndexNode>(top_node_ptr,
                                                   MetaIndexNode::self_deleter);
    if (RET_FAIL(read_file_->read(start_offset, data_buf, read_size,
                                  ret_read_len))) {
        return ret;
    } else if (ret_read_len != read_size) {
        return E_FILE_READ_ERR;
    }
    if (RET_FAIL(top_node->deserialize_from(data_buf, read_size))) {
        return ret;
    }

    is_aligned = is_aligned_device(top_node);
    if (is_aligned) {
        if (RET_FAIL(get_time_column_metadata(top_node, time_timeseries_index,
                                              pa))) {
            return ret;
        }
    }

    if (RET_FAIL(get_all_leaf(top_node, meta_index_entry_list, pa))) {
        return ret;
    }

    if (RET_FAIL(do_load_all_timeseries_index(meta_index_entry_list, pa,
                                              timeseries_indexs))) {
        return ret;
    }

    if (is_aligned && time_timeseries_index != nullptr) {
        for (size_t i = 0; i < timeseries_indexs.size(); i++) {
            void* buf = pa.alloc(sizeof(AlignedTimeseriesIndex));
            if (IS_NULL(buf)) {
                return E_OOM;
            }
            auto* aligned_ts_idx = new (buf) AlignedTimeseriesIndex;
            aligned_ts_idx->time_ts_idx_ = time_timeseries_index;
            aligned_ts_idx->value_ts_idx_ =
                dynamic_cast<TimeseriesIndex*>(timeseries_indexs[i]);
            if (aligned_ts_idx->value_ts_idx_ == nullptr) {
                return E_TYPE_NOT_MATCH;
            }
            timeseries_indexs[i] = aligned_ts_idx;
        }
    }
    return ret;
}

bool TsFileIOReader::filter_stasify(ITimeseriesIndex* ts_index,
                                    Filter* time_filter) {
    ASSERT(ts_index->get_statistic() != nullptr);
    return time_filter->satisfy(ts_index->get_statistic());
}

bool TsFileIOReader::bloom_filter_contains(
    const std::string& device_name, const std::string& measurement_name) {
    BloomFilter* bf = tsfile_meta_.bloom_filter_;
    if (bf == nullptr || bf->is_empty()) {
        return true;  // no bloom filter — assume present
    }
    common::String dev_str, meas_str;
    dev_str.buf_ = const_cast<char*>(device_name.c_str());
    dev_str.len_ = static_cast<uint32_t>(device_name.size());
    meas_str.buf_ = const_cast<char*>(measurement_name.c_str());
    meas_str.len_ = static_cast<uint32_t>(measurement_name.size());
    return bf->contains(dev_str, meas_str);
}

int TsFileIOReader::load_tsfile_meta_if_necessary() {
    int ret = E_OK;
    if (!tsfile_meta_ready_) {
        if (RET_FAIL(load_tsfile_meta())) {
            // log_err("load_tsfile_meta error, ret=%d", ret);
            return ret;
        } else {
            tsfile_meta_ready_ = true;
        }
    }
    return ret;
}

int TsFileIOReader::load_tsfile_meta() {
    const int32_t TSFILE_READ_IO_SIZE = 1024;  // TODO make it configurable
    const int32_t TAIL_MAGIC_AND_META_SIZE_SIZE =
        10;  // magic(6B) + meta_size(4B)

    int ret = E_OK;
    uint32_t tsfile_meta_size = 0;
    int64_t read_offset = 0;
    int32_t ret_read_len = 0;

    // Step 1: reader the tsfile_meta_size
    // 1.1 prepare reader buffer
    const int64_t fsize = file_size();
    if (fsize < TAIL_MAGIC_AND_META_SIZE_SIZE) {
        return E_TSFILE_CORRUPTED;
    }
    const int32_t alloc_size = static_cast<int32_t>(
        UTIL_MIN(static_cast<int64_t>(TSFILE_READ_IO_SIZE), fsize));
    char* read_buf = (char*)mem_alloc(alloc_size, MOD_TSFILE_READER);
    if (IS_NULL(read_buf)) {
        return E_OOM;
    }
    // 1.2 reader data from file
    read_offset = fsize - alloc_size;
    ret_read_len = 0;
    if (RET_FAIL(read_file_->read(read_offset, read_buf, alloc_size,
                                  ret_read_len))) {
    } else if (ret_read_len != alloc_size) {
        ret = E_FILE_READ_ERR;
        // log_err("do not reader enough data from tsfile, want-size=%d,
        // reader-size=%d, file=%s", alloc_size, ret_read_len,
        // get_file_path().c_str());
    }
    // 1.3 deserialize tsfile_meta_size
    if (IS_SUCC(ret)) {
        // deserialize tsfile_meta_size
        char* size_buf = read_buf + alloc_size - TAIL_MAGIC_AND_META_SIZE_SIZE;
        tsfile_meta_size = SerializationUtil::read_ui32(size_buf);
        if (tsfile_meta_size == 0 ||
            tsfile_meta_size > fsize - TAIL_MAGIC_AND_META_SIZE_SIZE) {
            ret = E_TSFILE_CORRUPTED;
        } else if (tsfile_meta_size > std::numeric_limits<int32_t>::max()) {
            ret = E_OVERFLOW;
        }
    }

    // Step 2: reader TsFileMeta
    if (IS_SUCC(ret)) {
        // 2.1 prepare enough buffer (use the previous buffer if can).
        char* tsfile_meta_buf = nullptr;
        if (tsfile_meta_size + TAIL_MAGIC_AND_META_SIZE_SIZE >
            (uint32_t)alloc_size) {
            // prepare buffer to re-reader from start of tsfile_meta
            char* old_read_buf = read_buf;
            read_buf = (char*)mem_realloc(read_buf, tsfile_meta_size);
            if (IS_NULL(read_buf)) {
                read_buf = old_read_buf;
                ret = E_OOM;
            } else if (RET_FAIL(read_file_->read(
                           fsize - tsfile_meta_size -
                               TAIL_MAGIC_AND_META_SIZE_SIZE,
                           read_buf, tsfile_meta_size, ret_read_len))) {
            } else if (tsfile_meta_size != (uint32_t)ret_read_len) {
                ret = E_FILE_READ_ERR;
                // log_err("do not reader enough data from tsfile, want-size=%d,
                // reader-size=%d, file=%s", tsfile_meta_size, ret_read_len,
                // get_file_path().c_str());
            } else {
                tsfile_meta_buf = read_buf;
            }
        } else {
            // the previous buffer has contained the TsFileMeta data
            tsfile_meta_buf = read_buf + alloc_size - tsfile_meta_size -
                              TAIL_MAGIC_AND_META_SIZE_SIZE;
            // DEBUG_hex_dump_buf("tsfile_meta_buf=", tsfile_meta_buf,
            // tsfile_meta_size);
        }
        if (IS_SUCC(ret)) {
            ByteStream tsfile_meta_bs;
            tsfile_meta_bs.wrap_from(tsfile_meta_buf, tsfile_meta_size);
            if (RET_FAIL(tsfile_meta_.deserialize_from(tsfile_meta_bs))) {
            }
#if DEBUG_SE
            std::cout << "load tsfile_meta, ret=" << ret
                      << ", tsfile_meta_=" << tsfile_meta_ << std::endl;
#endif
        }
    }
    mem_free(read_buf);
    return ret;
}

std::string TsFileIOReader::device_node_cache_key(
    const std::shared_ptr<IDeviceID>& device_id) {
    // Length-prefixed, null-flagged encoding: for each segment emit either
    // "N;" (null) or "<len>:<bytes>;".  Distinct segment sequences always map
    // to distinct keys, so a real null tag never aliases the literal "null".
    std::string key;
    for (const std::string* seg : device_id->get_segments()) {
        if (seg == nullptr) {
            key += "N;";
        } else {
            key += std::to_string(seg->size());
            key += ':';
            key += *seg;
            key += ';';
        }
    }
    return key;
}

int TsFileIOReader::get_cached_device_node(
    const std::shared_ptr<IDeviceID>& device_id, common::PageArena& pa,
    CachedDeviceNode& out) {
    std::string dev_name = device_node_cache_key(device_id);

    {
        std::lock_guard<std::mutex> lk(device_node_cache_mu_);
        if (device_node_cache_.tryGetCopy(dev_name, out)) {
            return E_OK;
        }
    }

    // Read the device meta index outside the lock. Concurrent misses may do
    // duplicate I/O, but the cache is re-checked before insertion below.
    int ret = E_OK;
    std::shared_ptr<IMetaIndexEntry> device_index_entry;
    int64_t device_ie_end_offset = 0;
    if (RET_FAIL(load_device_index_entry(
            std::make_shared<DeviceIDComparable>(device_id), device_index_entry,
            device_ie_end_offset, &pa))) {
        return ret;
    }

    int64_t start_offset = device_index_entry->get_offset(),
            end_offset = device_ie_end_offset;
    ASSERT(start_offset < end_offset);
    const int64_t read_size_i64 = end_offset - start_offset;
    if (read_size_i64 <= 0) {
        return E_TSFILE_CORRUPTED;
    }
    if (read_size_i64 > INT32_MAX) {
        return E_OVERFLOW;
    }
    const int32_t read_size = static_cast<int32_t>(read_size_i64);
    int32_t ret_read_len = 0;

    std::unique_ptr<char[]> data_buf(new (std::nothrow) char[read_size]);
    if (data_buf == nullptr) {
        return E_OOM;
    }
    if (RET_FAIL(read_file_->read(start_offset, data_buf.get(), read_size,
                                  ret_read_len))) {
        return ret;
    } else if (ret_read_len != read_size) {
        return E_FILE_READ_ERR;
    }

    // Give every cached node its own arena. The CachedDeviceNode keeps this
    // arena alive for users that copied the entry, while LRU eviction releases
    // the cache's ownership and therefore reclaims unused metadata pages.
    CachedDeviceNode candidate;
    candidate.arena = std::make_shared<common::PageArena>();
    candidate.arena->init(512, common::MOD_TSFILE_READER);
    void* m_idx_node_buf = candidate.arena->alloc(sizeof(MetaIndexNode));
    if (IS_NULL(m_idx_node_buf)) {
        return E_OOM;
    }
    auto* top_node_ptr =
        new (m_idx_node_buf) MetaIndexNode(candidate.arena.get());
    candidate.top_node = std::shared_ptr<MetaIndexNode>(
        top_node_ptr, MetaIndexNode::self_deleter);
    if (RET_FAIL(
            candidate.top_node->deserialize_from(data_buf.get(), read_size))) {
        return ret;
    }
    candidate.is_aligned = is_aligned_device(candidate.top_node);

    {
        std::lock_guard<std::mutex> lk(device_node_cache_mu_);
        if (device_node_cache_.tryGetCopy(dev_name, out)) {
            return E_OK;
        }
        device_node_cache_.insert(dev_name, candidate);
        out = candidate;
    }
    return E_OK;
}

int TsFileIOReader::load_timeseries_index_for_ssi(
    const std::shared_ptr<IDeviceID>& device_id,
    const std::string& measurement_name, TsFileSeriesScanIterator*& ssi) {
    int ret = E_OK;
    auto& pa = ssi->timeseries_index_pa_;

    CachedDeviceNode cached;
    if (RET_FAIL(get_cached_device_node(device_id, pa, cached))) {
        return ret;
    }
    auto top_node = cached.top_node;
    bool is_aligned = cached.is_aligned;

    TimeseriesIndex* timeseries_index = nullptr;
    if (is_aligned) {
        if (RET_FAIL(
                get_time_column_metadata(top_node, timeseries_index, pa))) {
            return ret;
        }
    }

    std::shared_ptr<IMetaIndexEntry> measurement_index_entry;
    int64_t measurement_ie_end_offset = 0;
    if (RET_FAIL(load_measurement_index_entry(measurement_name, top_node,
                                              measurement_index_entry,
                                              measurement_ie_end_offset, pa))) {
        return ret;
    } else if (RET_FAIL(do_load_timeseries_index(
                   measurement_name, measurement_index_entry->get_offset(),
                   measurement_ie_end_offset, ssi->timeseries_index_pa_,
                   ssi->itimeseries_index_, is_aligned))) {
        return ret;
    }
    if (is_aligned) {
        auto* aligned_timeseries_index =
            dynamic_cast<AlignedTimeseriesIndex*>(ssi->itimeseries_index_);
        if (aligned_timeseries_index) {
            aligned_timeseries_index->time_ts_idx_ = timeseries_index;
        }
    }

#if DEBUG_SE
    if (measurement_index_entry.name_.len_) {
        std::cout << "load timeseries index: "
                  << *((TimeseriesIndex*)ssi->itimeseries_index_) << std::endl;
    } else {
        std::cout << "load aligned timeseries index: "
                  << *((AlignedTimeseriesIndex*)ssi->itimeseries_index_)
                  << std::endl;
    }
#endif
    return ret;
}

int TsFileIOReader::load_device_index_entry(
    // NOLINTNEXTLINE(performance-unnecessary-value-param)  // public ABI
    std::shared_ptr<IComparable> device_name,
    std::shared_ptr<IMetaIndexEntry>& device_index_entry, int64_t& end_offset) {
    return load_device_index_entry(device_name, device_index_entry, end_offset,
                                   nullptr);
}

int TsFileIOReader::load_device_index_entry(
    std::shared_ptr<IComparable> device_name,
    std::shared_ptr<IMetaIndexEntry>& device_index_entry, int64_t& end_offset,
    common::PageArena* result_pa) {
    int ret = E_OK;
    std::shared_ptr<DeviceIDComparable> device_id_comparable =
        std::dynamic_pointer_cast<DeviceIDComparable>(device_name);
    if (device_id_comparable == nullptr) {
        return E_INVALID_DATA_POINT;
    }
    std::string table_name = device_id_comparable->device_id_->get_table_name();
    auto it = tsfile_meta_.table_metadata_index_node_map_.find(table_name);
    if (it == tsfile_meta_.table_metadata_index_node_map_.end() ||
        it->second == nullptr) {
        return E_DEVICE_NOT_EXIST;
    }
    auto index_node = it->second;
    if (index_node->node_type_ == LEAF_DEVICE) {
        ret = index_node->binary_search_children(
            device_name, true, device_index_entry, end_offset,
            result_pa ? *result_pa : *index_node->pa_);
    } else {
        ret = search_from_internal_node(device_name, true, index_node,
                                        device_index_entry, end_offset,
                                        result_pa);
    }
    if (ret == E_NOT_EXIST) {
        // Single-node tree paths use zero segments for the empty device.
        // Java writes one empty segment. Prefer the exact ID if both exist.
        if (table_name.empty() &&
            device_id_comparable->device_id_->segment_num() == 0) {
            auto java_empty_device = std::make_shared<StringArrayDeviceID>(
                std::vector<std::string>{""});
            return load_device_index_entry(
                std::make_shared<DeviceIDComparable>(java_empty_device),
                device_index_entry, end_offset, result_pa);
        }
        ret = E_DEVICE_NOT_EXIST;
    }
#if DEBUG_SE
    std::cout << "load_device_index_entry, device_index_entry={"
              << device_index_entry << "}, end_offset=" << end_offset
              << std::endl;
#endif
    return ret;
}

int TsFileIOReader::load_measurement_index_entry(
    const std::string& measurement_name_str,
    const std::shared_ptr<MetaIndexNode>& top_node,
    std::shared_ptr<IMetaIndexEntry>& ret_measurement_index_entry,
    int64_t& ret_end_offset, common::PageArena& result_pa) {
    int ret = E_OK;
    // search from top_node in top-down way
    auto measurement_name =
        std::make_shared<StringComparable>(measurement_name_str);
    if (top_node->node_type_ == LEAF_MEASUREMENT) {
        ret = top_node->binary_search_children(
            measurement_name, /*exact*/ false, ret_measurement_index_entry,
            ret_end_offset, result_pa);
    } else {
        ret = search_from_internal_node(measurement_name, false, top_node,
                                        ret_measurement_index_entry,
                                        ret_end_offset, &result_pa);
    }
    if (ret == E_NOT_EXIST) {
        ret = E_MEASUREMENT_NOT_EXIST;
    }
    return ret;
}

int TsFileIOReader::load_all_measurement_index_entry(
    int64_t start_offset, int64_t end_offset, common::PageArena& pa,
    std::vector<std::pair<std::shared_ptr<IMetaIndexEntry>, int64_t>>&
        ret_measurement_index_entry) {
#if DEBUG_SE
    std::cout << "load_measurement_index_entry: measurement_name_str= "
              << ", start_offset=" << start_offset
              << ", end_offset=" << end_offset << std::endl;
#endif
    ASSERT(start_offset < end_offset);
    int ret = E_OK;
    // 1. load top measuremnt_index_node
    const int32_t read_size = (int32_t)(end_offset - start_offset);
    int32_t ret_read_len = 0;
    char* data_buf = (char*)pa.alloc(read_size);
    void* m_idx_node_buf = pa.alloc(sizeof(MetaIndexNode));
    if (IS_NULL(data_buf) || IS_NULL(m_idx_node_buf)) {
        return E_OOM;
    }
    auto* top_node_ptr = new (m_idx_node_buf) MetaIndexNode(&pa);
    auto top_node = std::shared_ptr<MetaIndexNode>(top_node_ptr,
                                                   MetaIndexNode::self_deleter);
    if (RET_FAIL(read_file_->read(start_offset, data_buf, read_size,
                                  ret_read_len))) {
    } else if (ret_read_len != read_size) {
        ret = E_FILE_READ_ERR;
    } else if (RET_FAIL(top_node->deserialize_from(data_buf, read_size))) {
    }
#if DEBUG_SE
    std::cout
        << "load_measurement_index_entry deserialize MetaIndexNode, top_node="
        << *top_node << " at file pos " << start_offset << " to " << end_offset
        << std::endl;
#endif
    // 2. search from top_node in top-down way
    if (IS_SUCC(ret)) {
        ret = get_all_leaf(top_node, ret_measurement_index_entry, pa);
    }
    if (ret == E_NOT_EXIST) {
        ret = E_MEASUREMENT_NOT_EXIST;
    }
    return ret;
}

int TsFileIOReader::read_device_meta_index(int64_t start_offset,
                                           int64_t end_offset,
                                           common::PageArena& pa,
                                           MetaIndexNode*& device_meta_index,
                                           bool leaf) {
    int ret = E_OK;
    ASSERT(start_offset < end_offset);
    const int32_t read_size = (int32_t)(end_offset - start_offset);
    int32_t ret_read_len = 0;
    char* data_buf = (char*)pa.alloc(read_size);
    void* m_idx_node_buf = pa.alloc(sizeof(MetaIndexNode));
    if (IS_NULL(data_buf) || IS_NULL(m_idx_node_buf)) {
        return E_OOM;
    }
    device_meta_index = new (m_idx_node_buf) MetaIndexNode(&pa);
    if (RET_FAIL(read_file_->read(start_offset, data_buf, read_size,
                                  ret_read_len))) {
        return ret;
    } else if (ret_read_len != read_size) {
        return E_FILE_READ_ERR;
    }
    if (!leaf) {
        ret = device_meta_index->device_deserialize_from(data_buf, read_size);
    } else {
        ret = device_meta_index->deserialize_from(data_buf, read_size);
    }
    return ret;
}

int TsFileIOReader::get_device_time_index(std::shared_ptr<IDeviceID> device_id,
                                          TimeseriesIndex*& index,
                                          common::PageArena& pa) {
    index = nullptr;
    CachedDeviceNode cached;
    int ret = get_cached_device_node(device_id, pa, cached);
    if (ret != common::E_OK) return ret;
    if (!cached.is_aligned) return common::E_NOT_SUPPORT;
    return get_time_column_metadata(cached.top_node, index, pa);
}

int TsFileIOReader::get_timeseries_indexes(
    // NOLINTNEXTLINE(performance-unnecessary-value-param)  // public ABI
    std::shared_ptr<IDeviceID> device_id,
    const std::unordered_set<std::string>& measurement_names,
    std::vector<ITimeseriesIndex*>& timeseries_indexs, common::PageArena& pa) {
    int ret = E_OK;
    std::shared_ptr<IMetaIndexEntry> device_index_entry;
    int64_t device_ie_end_offset = 0;
    std::shared_ptr<IMetaIndexEntry> measurement_index_entry;
    int64_t measurement_ie_end_offset = 0;
    if (RET_FAIL(load_device_index_entry(
            std::make_shared<DeviceIDComparable>(device_id), device_index_entry,
            device_ie_end_offset, &pa))) {
        return ret;
    }

    int64_t start_offset = device_index_entry->get_offset(),
            end_offset = device_ie_end_offset;
    ASSERT(start_offset < end_offset);
    const int32_t read_size = end_offset - start_offset;
    int32_t ret_read_len = 0;
    char* data_buf = (char*)pa.alloc(read_size);
    void* m_idx_node_buf = pa.alloc(sizeof(MetaIndexNode));
    if (IS_NULL(data_buf) || IS_NULL(m_idx_node_buf)) {
        return E_OOM;
    }
    auto* top_node_ptr = new (m_idx_node_buf) MetaIndexNode(&pa);
    auto top_node = std::shared_ptr<MetaIndexNode>(top_node_ptr,
                                                   MetaIndexNode::self_deleter);

    if (RET_FAIL(read_file_->read(start_offset, data_buf, read_size,
                                  ret_read_len))) {
        return ret;
    } else if (ret_read_len != read_size) {
        return E_FILE_READ_ERR;
    } else if (RET_FAIL(top_node->deserialize_from(data_buf, read_size))) {
        return ret;
    }

    bool is_aligned = is_aligned_device(top_node);
    TimeseriesIndex* time_timeseries_index = nullptr;
    if (is_aligned) {
        if (RET_FAIL(get_time_column_metadata(top_node, time_timeseries_index,
                                              pa))) {
            return ret;
        }
    }

    // A missing/empty projection has no aligned index to carry this owner.
    // Release its heap-backed members while the caller's arena is still live.
    auto destroy_index = [](TimeseriesIndex* index) {
        if (index) index->~TimeseriesIndex();
    };
    std::unique_ptr<TimeseriesIndex, decltype(destroy_index)> unclaimed_time(
        time_timeseries_index, destroy_index);

    // A wide projection is served better by one pass over the measurement index
    // tree and one pread of the whole TimeseriesIndex range than by a binary
    // search, a pread, a deserialize into a scratch arena and a clone per
    // measurement. A narrow projection keeps the per-measurement path: walking
    // the tree would deserialize every column's index to find a handful.
    static constexpr size_t kBatchLoadMinMeasurements = 16;
    if (measurement_names.size() >= kBatchLoadMinMeasurements) {
        std::vector<std::pair<std::shared_ptr<IMetaIndexEntry>, int64_t>>
            leaf_entries;
        if (RET_FAIL(get_all_leaf(top_node, leaf_entries, pa))) {
            return ret;
        }
        std::vector<ITimeseriesIndex*> loaded_indexes;
        if (RET_FAIL(do_load_all_timeseries_index(leaf_entries, pa,
                                                  loaded_indexes))) {
            return ret;
        }
        std::unordered_map<std::string, ITimeseriesIndex*> name_to_index;
        name_to_index.reserve(loaded_indexes.size());
        for (ITimeseriesIndex* loaded : loaded_indexes) {
            if (!measurement_names.count(
                    loaded->get_measurement_name().to_std_string())) {
                static_cast<TimeseriesIndex*>(loaded)->~TimeseriesIndex();
                continue;
            }
            if (is_aligned) {
                void* aligned_buf = pa.alloc(sizeof(AlignedTimeseriesIndex));
                if (IS_NULL(aligned_buf)) {
                    return E_OOM;
                }
                auto* aligned_ts_idx = new (aligned_buf) AlignedTimeseriesIndex;
                aligned_ts_idx->value_ts_idx_ =
                    static_cast<TimeseriesIndex*>(loaded);
                aligned_ts_idx->time_ts_idx_ = time_timeseries_index;
                name_to_index[aligned_ts_idx->get_measurement_name()
                                  .to_std_string()] = aligned_ts_idx;
            } else {
                name_to_index[loaded->get_measurement_name().to_std_string()] =
                    loaded;
            }
        }
        if (!name_to_index.empty()) unclaimed_time.release();
        int64_t idx = 0;
        for (const auto& measurement_name : measurement_names) {
            const auto it = name_to_index.find(measurement_name);
            timeseries_indexs[idx++] =
                it != name_to_index.end() ? it->second : nullptr;
        }
        return ret;
    }

    int64_t idx = 0;
    for (const auto& measurement_name : measurement_names) {
        timeseries_indexs[idx] = nullptr;
        ret = load_measurement_index_entry(measurement_name, top_node,
                                           measurement_index_entry,
                                           measurement_ie_end_offset, pa);
        if (ret == E_MEASUREMENT_NOT_EXIST || ret == E_NOT_EXIST) {
            ret = E_OK;
            idx++;
            continue;
        }
        if (RET_FAIL(ret)) {
            return ret;
        }

        ret = do_load_timeseries_index(
            measurement_name, measurement_index_entry->get_offset(),
            measurement_ie_end_offset, pa, timeseries_indexs[idx], is_aligned);
        if (ret == E_NOT_EXIST) {
            ret = E_OK;
            idx++;
            continue;
        }
        if (RET_FAIL(ret)) {
            return ret;
        }
        if (is_aligned) {
            AlignedTimeseriesIndex* aligned_timeseries_index =
                dynamic_cast<AlignedTimeseriesIndex*>(timeseries_indexs[idx]);
            if (aligned_timeseries_index) {
                aligned_timeseries_index->time_ts_idx_ = time_timeseries_index;
                unclaimed_time.release();
            }
        }

        idx++;
    }
    return ret;
}

/*
 * @target_name device_name or measurement_name
 * @index_node  leaf device node or leaf measurement node
 */
int TsFileIOReader::search_from_leaf_node(
    const std::shared_ptr<IComparable>& target_name,
    const std::shared_ptr<MetaIndexNode>& index_node,
    std::shared_ptr<IMetaIndexEntry>& ret_index_entry,
    int64_t& ret_end_offset) {
    int ret = E_OK;
    ret = index_node->binary_search_children(target_name, true, ret_index_entry,
                                             ret_end_offset);
    return ret;
}

int TsFileIOReader::get_cached_index_node(int64_t start_offset,
                                          int64_t end_offset, bool is_device,
                                          CachedIndexNode& out) {
    {
        std::lock_guard<std::mutex> lk(index_node_cache_mu_);
        if (index_node_cache_.tryGetCopy(start_offset, out)) {
            return E_OK;
        }
    }

    if (start_offset >= end_offset) {
        return E_TSFILE_CORRUPTED;
    }
    const int64_t read_size_i64 = end_offset - start_offset;
    if (read_size_i64 > INT32_MAX) {
        return E_OVERFLOW;
    }
    const int32_t read_size = static_cast<int32_t>(read_size_i64);
    auto arena = std::make_shared<common::PageArena>();
    arena->init(512, common::MOD_TSFILE_READER);
    void* node_buf = arena->alloc(sizeof(MetaIndexNode));
    if (IS_NULL(node_buf)) {
        return E_OOM;
    }
    // The read buffer is only needed while deserializing; keeping it in the
    // cached arena would pin read_size bytes per cached node until eviction.
    std::unique_ptr<char[]> data_buf(new (std::nothrow) char[read_size]);
    if (data_buf == nullptr) {
        return E_OOM;
    }
    auto* node_ptr = new (node_buf) MetaIndexNode(arena.get());
    std::shared_ptr<MetaIndexNode> node(node_ptr, MetaIndexNode::self_deleter);
    int32_t ret_read_len = 0;
    int ret =
        read_file_->read(start_offset, data_buf.get(), read_size, ret_read_len);
    if (RET_FAIL(ret)) {
        return ret;
    } else if (ret_read_len != read_size) {
        return E_FILE_READ_ERR;
    }
    if (is_device) {
        ret = node->device_deserialize_from(data_buf.get(), read_size);
    } else {
        ret = node->deserialize_from(data_buf.get(), read_size);
    }
    if (ret != E_OK) {
        return ret;
    }

    CachedIndexNode entry;
    entry.arena = arena;
    entry.node = node;
    {
        std::lock_guard<std::mutex> lk(index_node_cache_mu_);
#ifdef ENABLE_TEST
        ++index_node_cache_misses_;
#endif
        // Re-check under the lock: another query may have loaded the same
        // node while we were reading it outside the lock.  Replacing an
        // existing entry would move-assign over it, and the old entry must
        // be released through its own assignment (node before arena).
        CachedIndexNode existing;
        if (index_node_cache_.tryGetCopy(start_offset, existing)) {
            out = std::move(existing);
            return E_OK;
        }
        index_node_cache_.insert(start_offset, entry);
    }
    out = std::move(entry);
    return E_OK;
}

int TsFileIOReader::search_from_internal_node(
    const std::shared_ptr<IComparable>& target_name, bool is_device,
    const std::shared_ptr<MetaIndexNode>& index_node,
    std::shared_ptr<IMetaIndexEntry>& ret_index_entry, int64_t& ret_end_offset,
    common::PageArena* result_pa) {
    int ret = E_OK;
    PageArena& output_pa = result_pa == nullptr ? *index_node->pa_ : *result_pa;
    std::shared_ptr<IMetaIndexEntry> index_entry;
    int64_t end_offset = 0;

    ASSERT(index_node->node_type_ == INTERNAL_MEASUREMENT ||
           index_node->node_type_ == INTERNAL_DEVICE);
    if (RET_FAIL(index_node->binary_search_children(
            target_name, /*exact_search=*/false, index_entry, end_offset,
            output_pa))) {
        return ret;
    }

    while (IS_SUCC(ret)) {
        const int64_t start_offset = index_entry->get_offset();
#if DEBUG_SE
        std::cout << "search_from_internal_node, end_offset=" << end_offset
                  << ", index_entry.offset_=" << start_offset << std::endl;
#endif
        ASSERT(end_offset > start_offset &&
               end_offset - start_offset < (1 << 30));
        // Served from the index-node cache when it is the same node as a
        // previous lookup: one leaf covers up to max_degree_of_index_node
        // devices, so an uncached walk would re-read and re-deserialize the
        // same node for every device in it.
        // Keep the arena alive for as long as the node is used: the cache
        // may evict this entry (and release its arena) concurrently.
        CachedIndexNode cur_level;
        if (RET_FAIL(get_cached_index_node(start_offset, end_offset, is_device,
                                           cur_level))) {
            return ret;
        }
        if (cur_level.node->node_type_ == LEAF_DEVICE) {
            return cur_level.node->binary_search_children(
                target_name, /*exact_search=*/true, ret_index_entry,
                ret_end_offset, output_pa);
        } else if (cur_level.node->node_type_ == LEAF_MEASUREMENT) {
            return cur_level.node->binary_search_children(
                target_name, /*exact_search=*/false, ret_index_entry,
                ret_end_offset, output_pa);
        } else {
            ret = cur_level.node->binary_search_children(
                target_name, /*exact_search=*/false, index_entry, end_offset,
                output_pa);
        }
    }
    return ret;
}

bool TsFileIOReader::is_aligned_device(
    const std::shared_ptr<MetaIndexNode>& measurement_node) {
    if (measurement_node->children_.empty()) {
        return false;
    }
    auto entry = measurement_node->children_[0];
    return entry->get_name().is_null() ||
           entry->get_name().to_std_string() == "";
}

int TsFileIOReader::get_time_column_metadata(
    const std::shared_ptr<MetaIndexNode>& measurement_node,
    TimeseriesIndex*& ret_timeseries_index, PageArena& pa) {
    int ret = E_OK;
    if (!is_aligned_device(measurement_node)) {
        return ret;
    }
    char* ti_buf = nullptr;
    int64_t start_idx = 0, end_idx = 0;
    int ret_read_len = 0;
    if (measurement_node->node_type_ == LEAF_MEASUREMENT) {
        ByteStream buffer;
        if (measurement_node->children_.size() > 1) {
            start_idx = measurement_node->children_[0]->get_offset();
            end_idx = measurement_node->children_[1]->get_offset();
            ti_buf = pa.alloc(end_idx - start_idx);
            if (RET_FAIL(read_file_->read(start_idx, ti_buf,
                                          end_idx - start_idx, ret_read_len))) {
                return ret;
            }
        } else {
            start_idx = measurement_node->children_[0]->get_offset();
            end_idx = measurement_node->end_offset_;
            ti_buf = pa.alloc(end_idx - start_idx);
            if (RET_FAIL(read_file_->read(start_idx, ti_buf,
                                          end_idx - start_idx, ret_read_len))) {
                return ret;
            }
        }
        if (ret_read_len != end_idx - start_idx) {
            return E_FILE_READ_ERR;
        }
        buffer.wrap_from(ti_buf, end_idx - start_idx);
        void* buf = pa.alloc(sizeof(TimeseriesIndex));
        if (IS_NULL(buf)) {
            return E_OOM;
        }
        ret_timeseries_index = new (buf) TimeseriesIndex;
        if (RET_FAIL(ret_timeseries_index->deserialize_from(buffer, &pa))) {
            return ret;
        }
        if (buffer.read_pos() > UINT32_MAX) {
            return E_OVERFLOW;
        }
        ret_timeseries_index->set_metadata_range(
            start_idx, static_cast<uint32_t>(buffer.read_pos()));
    } else if (measurement_node->node_type_ == INTERNAL_MEASUREMENT) {
        start_idx = measurement_node->children_[0]->get_offset();
        end_idx = measurement_node->children_[1]->get_offset();
        ti_buf = pa.alloc(end_idx - start_idx);
        if (RET_FAIL(read_file_->read(start_idx, ti_buf, end_idx - start_idx,
                                      ret_read_len))) {
            return ret;
        } else if (ret_read_len != end_idx - start_idx) {
            return E_FILE_READ_ERR;
        }
        std::shared_ptr<MetaIndexNode> meta_index_node =
            std::make_shared<MetaIndexNode>(&pa);
        if (RET_FAIL(meta_index_node->deserialize_from(ti_buf,
                                                       end_idx - start_idx))) {
            return ret;
        }
        return get_time_column_metadata(meta_index_node, ret_timeseries_index,
                                        pa);
    }
    return ret;
}

int TsFileIOReader::do_load_timeseries_index(
    const std::string& measurement_name_str, int64_t start_offset,
    int64_t end_offset, PageArena& in_timeseries_index_pa,
    ITimeseriesIndex*& ret_timeseries_index, bool is_aligned) {
    ASSERT(end_offset > start_offset);
    int ret = E_OK;
    int32_t read_size = (int32_t)(end_offset - start_offset);
    int32_t ret_read_len = 0;
    char* ti_buf = (char*)mem_alloc(read_size, MOD_TSFILE_READER);
    if (IS_NULL(ti_buf)) {
        return E_OOM;
    }
    if (RET_FAIL(
            read_file_->read(start_offset, ti_buf, read_size, ret_read_len))) {
    } else if (ret_read_len != read_size) {
        ret = E_FILE_READ_ERR;
    } else {
        ByteStream bs;
        bs.wrap_from(ti_buf, read_size);
        const String target_measurement_name(
            (char*)measurement_name_str.c_str(),
            strlen(measurement_name_str.c_str()));
        bool found = false;
#if DEBUG_SE
        std::cout << "do_load_timeseries_index, reader file at " << start_offset
                  << " to " << end_offset << std::endl;
#endif
        while (IS_SUCC(ret) && bs.has_remaining()) {
            TimeseriesIndex cur_timeseries_index;
            PageArena cur_timeseries_index_pa;
            cur_timeseries_index_pa.init(512, MOD_TSFILE_READER);  // TODO 512
            const uint64_t relative_start = bs.read_pos();
            if (RET_FAIL(cur_timeseries_index.deserialize_from(
                    bs, &cur_timeseries_index_pa))) {
            } else if (bs.read_pos() < relative_start ||
                       bs.read_pos() - relative_start > UINT32_MAX) {
                ret = E_OVERFLOW;
            } else {
                cur_timeseries_index.set_metadata_range(
                    start_offset + relative_start,
                    static_cast<uint32_t>(bs.read_pos() - relative_start));
            }
            if (RET_FAIL(ret)) {
            } else if (is_aligned &&
                       cur_timeseries_index.get_measurement_name().equal_to(
                           target_measurement_name)) {
                void* buf = in_timeseries_index_pa.alloc(
                    sizeof(AlignedTimeseriesIndex));
                if (IS_NULL(buf)) {
                    return E_OOM;
                }
                AlignedTimeseriesIndex* aligned_ts_idx =
                    new (buf) AlignedTimeseriesIndex;
                buf = in_timeseries_index_pa.alloc(sizeof(TimeseriesIndex));
                if (IS_NULL(buf)) {
                    return E_OOM;
                }
                aligned_ts_idx->value_ts_idx_ = new (buf) TimeseriesIndex;
                aligned_ts_idx->value_ts_idx_->clone_from(
                    cur_timeseries_index, &in_timeseries_index_pa);
                ret_timeseries_index = aligned_ts_idx;
                found = true;
                break;
            } else if (!is_aligned &&
                       cur_timeseries_index.get_measurement_name().equal_to(
                           target_measurement_name)) {
                void* buf =
                    in_timeseries_index_pa.alloc(sizeof(TimeseriesIndex));
                auto ts_idx = new (buf) TimeseriesIndex;
                ts_idx->clone_from(cur_timeseries_index,
                                   &in_timeseries_index_pa);
                ret_timeseries_index = ts_idx;
                found = true;
                break;
            }
        }  // end while
        if (!found && IS_SUCC(ret)) {
            // Every complete entry in the range was scanned without a match.
            // A deserialization error mid-entry (E_PARTIAL_READ, E_OOM, ...)
            // is propagated instead of being masked as a missing series.
            ret = E_NOT_EXIST;
        }
    }
    mem_free(ti_buf);
    return ret;
}

namespace {
// True when consecutive leaf entries of one device's measurement index end
// exactly where the next one starts, i.e. they tile one file range.
bool leaf_entries_tile_range(
    const std::vector<std::pair<std::shared_ptr<IMetaIndexEntry>, int64_t>>&
        entries) {
    for (size_t i = 1; i < entries.size(); i++) {
        if (entries[i].first->get_offset() != entries[i - 1].second) {
            return false;
        }
    }
    return true;
}
}  // namespace

int TsFileIOReader::do_load_timeseries_index_range(
    int64_t start_offset, int64_t end_offset, common::PageArena& pa,
    std::vector<ITimeseriesIndex*>& ts_indexs) {
    int ret = E_OK;
    const int64_t read_size_i64 = end_offset - start_offset;
    if (read_size_i64 <= 0) {
        return E_TSFILE_CORRUPTED;
    }
    if (read_size_i64 > INT32_MAX) {
        return E_OVERFLOW;
    }
    const int32_t read_size = static_cast<int32_t>(read_size_i64);
    // The raw bytes are needed only while the indexes are parsed, so they are
    // heap-allocated and released below instead of coming from the caller's
    // arena: a wide device's whole range would otherwise stay resident for as
    // long as the arena lives.
    char* ti_buf = static_cast<char*>(mem_alloc(read_size, MOD_TSFILE_READER));
    if (IS_NULL(ti_buf)) {
        return E_OOM;
    }
    int32_t ret_read_len = 0;
    if (RET_FAIL(
            read_file_->read(start_offset, ti_buf, read_size, ret_read_len))) {
        mem_free(ti_buf);
        return ret;
    } else if (ret_read_len != read_size) {
        mem_free(ti_buf);
        return E_FILE_READ_ERR;
    }
    ByteStream bs;
    bs.wrap_from(ti_buf, read_size);
    while (bs.has_remaining()) {
        const uint64_t relative_start = bs.read_pos();
        void* buf = pa.alloc(sizeof(TimeseriesIndex));
        if (IS_NULL(buf)) {
            mem_free(ti_buf);
            return E_OOM;
        }
        auto ts_idx = new (buf) TimeseriesIndex;
        if (RET_FAIL(ts_idx->deserialize_from(bs, &pa))) {
            mem_free(ti_buf);
            return ret;
        }
        if (bs.read_pos() < relative_start ||
            bs.read_pos() - relative_start > UINT32_MAX) {
            mem_free(ti_buf);
            return E_OVERFLOW;
        }
        ts_idx->set_metadata_range(
            start_offset + relative_start,
            static_cast<uint32_t>(bs.read_pos() - relative_start));
        if (ts_idx->get_measurement_name().len_ == 0) continue;
        ts_indexs.push_back(ts_idx);
    }
    mem_free(ti_buf);
    return E_OK;
}

int TsFileIOReader::do_load_all_timeseries_index(
    std::vector<std::pair<std::shared_ptr<IMetaIndexEntry>, int64_t>>&
        index_node_entry_list,
    common::PageArena& in_timeseries_index_pa,
    std::vector<ITimeseriesIndex*>& ts_indexs) {
    int ret = E_OK;
    if (index_node_entry_list.empty()) {
        return ret;
    }
    // The leaf entries usually tile one contiguous file range, so the whole
    // device's TimeseriesIndex blocks can be read back-to-back with a single
    // pread instead of one syscall per measurement (4500 of them on a wide
    // table). Fall back to per-entry reads if the entries do not tile, or if
    // the combined range does not fit one read buffer.
    if (leaf_entries_tile_range(index_node_entry_list) &&
        index_node_entry_list.back().second -
                index_node_entry_list.front().first->get_offset() <=
            INT32_MAX) {
        return do_load_timeseries_index_range(
            index_node_entry_list.front().first->get_offset(),
            index_node_entry_list.back().second, in_timeseries_index_pa,
            ts_indexs);
    }
    for (const auto& index_node_entry : index_node_entry_list) {
        if (RET_FAIL(do_load_timeseries_index_range(
                index_node_entry.first->get_offset(), index_node_entry.second,
                in_timeseries_index_pa, ts_indexs))) {
            return ret;
        }
    }
    return ret;
}

int TsFileIOReader::get_all_leaf(
    const std::shared_ptr<MetaIndexNode>& index_node,
    std::vector<std::pair<std::shared_ptr<IMetaIndexEntry>, int64_t>>&
        index_node_entry_list,
    common::PageArena& pa) {
    int ret = E_OK;
    if (index_node->node_type_ == LEAF_MEASUREMENT ||
        index_node->node_type_ == LEAF_DEVICE) {
        for (size_t i = 0; i < index_node->children_.size(); i++) {
            if (i + 1 < index_node->children_.size()) {
                index_node_entry_list.push_back(
                    std::make_pair(index_node->children_[i],
                                   index_node->children_[i + 1]->get_offset()));
            } else {
                index_node_entry_list.push_back(std::make_pair(
                    index_node->children_[i], index_node->end_offset_));
            }
        }
    } else {
        // read next level index node
        for (size_t i = 0; i < index_node->children_.size(); i++) {
            int64_t end_offset = index_node->end_offset_;
            if (i + 1 < index_node->children_.size()) {
                end_offset = index_node->children_[i + 1]->get_offset();
            }
            const int read_size =
                end_offset - index_node->children_[i]->get_offset();
#if DEBUG_SE
            std::cout << "search_from_internal_node, end_offset=" << end_offset
                      << ", index_entry.offset_="
                      << index_node->children_[i]->get_offset() << std::endl;
#endif
            ASSERT(read_size > 0 && read_size < (1 << 30));
            // Allocate the intermediate node and its children from @pa (which
            // outlives index_node_entry_list), not a function-local PageArena:
            // the leaf entries collected below are shared_ptrs into this
            // node's arena and must stay valid after this call returns. A
            // local arena freed the entries on scope exit -> use-after-free in
            // do_load_all_timeseries_index().
            void* buf = pa.alloc(sizeof(MetaIndexNode));
            char* data_buf = (char*)pa.alloc(read_size);
            if (IS_NULL(buf) || IS_NULL(data_buf)) {
                return E_OOM;
            }
            auto* cur_level_index_node_ptr = new (buf) MetaIndexNode(&pa);
            auto cur_level_index_node = std::shared_ptr<MetaIndexNode>(
                cur_level_index_node_ptr, MetaIndexNode::self_deleter);

            int32_t ret_read_len = 0;
            if (RET_FAIL(
                    read_file_->read(index_node->children_[i]->get_offset(),
                                     data_buf, read_size, ret_read_len))) {
            } else if (read_size != ret_read_len) {
                ret = E_FILE_READ_ERR;
            } else if (RET_FAIL(cur_level_index_node->deserialize_from(
                           data_buf, read_size))) {
            } else {
                ret = get_all_leaf(cur_level_index_node, index_node_entry_list,
                                   pa);
            }
            if (RET_FAIL(ret)) {
                return ret;
            }
        }
    }
    return ret;
}
#if 0
int TsFileIOReader::get_next(const std::string &device_path,
                             const std::string &measurement_name,
                             TsBlock *ret_tsblock,
                             TimeRange &ret_time_range)
{
  int ret = E_OK;
  if (RET_FAIL(load_timeseries_index_if_necessary(device_path, measurement_name))) {
    return ret;
  }
  return get_next_page(ret_tsblock);
}

int TsFileIOReader::get_next_page(TsBlock *ret_tsblock)
{
  int ret = E_OK;

  if (!chunk_reader_.has_more_data()) {
    // has finished reading current chunk
    if (has_next_chunk()) {
      cursor_to_next_chunk();
      ChunkMeta *next_chunk_meta = chunk_meta_cursor_.get();
      if (RET_FAIL(init_next_chunk_reader(next_chunk_meta))) {
      }
    } else {
      // has finished reading all chunks of this tsfile
      ret = E_NO_MORE_DATA;
    }
  } // end if (!chunk_reader_.has_more_data())

  if (IS_SUCC(ret)) {
    ret = chunk_reader_.get_next_page(ret_tsblock);
  }
  return ret;
}

int TsFileIOReader::init_first_chunk_reader(ChunkMeta *cm,
                                            RandomAccessReadFile *read_file,
                                            const ColumnDesc &col_desc)
{
  ASSERT(!chunk_reader_.has_more_data());
  int ret = E_OK;
  if (RET_FAIL(chunk_reader_.init(read_file,
                                  timeseries_index_.get_measurement_name(),
                                  col_desc.type_,
                                  col_desc.encoding_))) {
  } else if (RET_FAIL(chunk_reader_.load_by_meta(cm))) {
  }
  return ret;
}

int TsFileIOReader::init_next_chunk_reader(ChunkMeta *cm)
{
  ASSERT(!chunk_reader_.has_more_data());
  chunk_reader_.reset();
  return chunk_reader_.load_by_meta(cm);
}

int TsFileIOReader::load_timeseries_index_if_necessary(const std::string &device_path,
                                                       const std::string &measurement_name)
{
  int ret = E_OK;
  if (col_desc.ts_id_ != timeseries_index_.get_ts_id()) {
    if (RET_FAIL(load_timeseries_index(col_desc))) {
      //log_err("load timeseries_index error, ret=%d", ret);
    } else {
      chunk_meta_cursor_ = timeseries_index_.get_chunk_meta_list()->begin();
      ChunkMeta *next_chunk_meta = chunk_meta_cursor_.get();
      if (RET_FAIL(init_first_chunk_reader(next_chunk_meta, read_file_, col_desc))) {
      } else {
        cursor_to_next_chunk();
      }
    }
  } else {
    // timeseries_index_ is ready
  }
  return ret;
}

// TODO add a result cache for load_timeseries_index
int TsFileIOReader::load_timeseries_index(const ColumnDesc &col_desc)
{
  int ret = E_OK;

  if (RET_FAIL(load_tsfile_meta_if_necessary())) {
    return ret;
  }

  MetaIndexEntry device_index_entry;
  int64_t device_ie_end_offset = 0;
  MetaIndexEntry measurement_index_entry;
  int64_t measurement_ie_end_offset = 0;

  if (RET_FAIL(load_device_index_entry(col_desc, device_index_entry, device_ie_end_offset))) {
  } else if (RET_FAIL(load_measurement_index_entry(col_desc, device_index_entry.offset_,
                                                   device_ie_end_offset, measurement_index_entry,
                                                   measurement_ie_end_offset))) {
  } else if (RET_FAIL(do_load_timeseries_index(col_desc, measurement_index_entry.offset_,
                                               measurement_ie_end_offset))) {
  } else {
#if STORAGE_ENGIEN_DEBUG
    std::cout << "load timeseries index: " << timeseries_index_ << std::endl;
#endif
  }
  return ret;
}
#endif
}  // end namespace storage
