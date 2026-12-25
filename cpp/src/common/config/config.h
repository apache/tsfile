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
#ifndef COMMON_CONFIG_CONFIG_H
#define COMMON_CONFIG_CONFIG_H

#include <cstdint>

#include "utils/db_utils.h"

namespace common {

/** Backend used by local LocalRandomAccessReadFile instances. */
enum class FileReadBackend : uint8_t {
    AUTO = 0,
    MMAP = 1,
    PREAD = 2,
};

extern TSFILE_API const CompressionType kTimeCompressionDefault;
extern TSFILE_API const CompressionType kValueCompressionDefault;

typedef struct ConfigValue {
    uint32_t tsblock_mem_inc_step_size_ =
        8000;  // tsblock memory self-increment step size
    uint32_t tsblock_max_memory_ =
        2 * 1024 * 1024;  // the maximum memory of a single tsblock
    uint32_t page_writer_max_point_num_ = 10000;
    uint32_t page_writer_max_memory_bytes_ = 128 * 1024;
    uint32_t max_degree_of_index_node_ = 256;
    double tsfile_index_bloom_filter_error_percent_ = 0.05;
    TSEncoding time_encoding_type_ = TS_2DIFF;
    TSDataType time_data_type_ = INT64;
    CompressionType time_compress_type_ = kTimeCompressionDefault;
    int64_t chunk_group_size_threshold_ = 128 * 1024 * 1024;
    int32_t record_count_for_next_mem_check_ = 100;
    // Retained for ABI compatibility. The native writer has never supported
    // encryption. Requesting it now fails instead of marking plaintext as
    // encrypted.
    bool encrypt_flag_ = false;
    TSEncoding boolean_encoding_type_ = PLAIN;
    TSEncoding int32_encoding_type_ = TS_2DIFF;
    TSEncoding int64_encoding_type_ = TS_2DIFF;
    TSEncoding float_encoding_type_ = GORILLA;
    TSEncoding double_encoding_type_ = GORILLA;
    TSEncoding string_encoding_type_ = PLAIN;
    CompressionType default_compression_type_ = kValueCompressionDefault;
    // These switches survive explicit configuration resets.
    bool parallel_read_enabled_ = true;
    bool parallel_write_enabled_ = true;
    // Size of the single global worker pool (common::g_thread_pool_) shared by
    // the parallel write and parallel read paths.  The pool is (re)created from
    // this value in init_common().  Like sync_on_close_/encrypt_flag_ it keeps
    // its in-class default rather than being reset by init_config_value(), so a
    // set_thread_count() call made before libtsfile_init() actually sizes the
    // pool instead of being clobbered by the init-time defaults.
    int32_t thread_count_ = 6;
    // Durability knob: when true (default), TsFileIOWriter::end_file() issues
    // an fsync() before closing so that a process / OS crash cannot leave a
    // partially-flushed file behind. Disabling this trades durability for
    // throughput: writes return success as soon as data is in the page cache.
    // Only set to false if the caller drives its own fsync policy.
    bool sync_on_close_ = true;
    // When true, a timestamp equal to the previous one is accepted; only a
    // strictly decreasing timestamp is rejected with E_OUT_OF_ORDER. Equal
    // timestamps are preserved as separate rows (no write-time dedup). Like
    // thread_count_/sync_on_close_ it keeps its in-class default rather than
    // being reset by init_config_value(), so a setter called before
    // libtsfile_init() is not clobbered.
    bool allow_non_decreasing_timestamps_ = false;
    // Block cache for non-local byte sources: a Python file object today, a
    // native object-storage backend later.  A source opened from a path never
    // goes through this cache (pread/mmap plus the OS page cache is cheaper).
    // Remote reads arrive as small, scattered page reads; serving them out of
    // block-aligned cache entries with sequential read-ahead collapses a full
    // scan into roughly file_size / block_size requests.
    //
    // Like thread_count_/sync_on_close_ these keep their in-class defaults
    // instead of being reset by init_config_value(), so a setter called before
    // the first reader is not clobbered by init-time defaults.
    bool read_cache_enabled_ = true;
    uint32_t read_cache_block_size_ = 256 * 1024;
    uint32_t read_cache_capacity_ = 256 * 1024 * 1024;
    uint32_t read_cache_max_readahead_blocks_ = 8;
} ConfigValue;

extern void init_config_value();
extern TSEncoding get_value_encoder(TSDataType data_type);
extern CompressionType get_default_compressor();
// In the future, configuration items need to be dynamically adjusted according
// to the level
extern void set_config_value();
// Public config setters: validate at the entry point and return
// E_INVALID_ARG when the requested value is outside the supported range.
// On rejection the underlying field is left untouched so the writer keeps
// running with whatever value it had before — callers that don't check the
// return are no worse off than they were before validation existed.
extern int config_set_page_max_point_count(uint32_t page_max_point_count);
extern int config_set_max_degree_of_index_node(
    uint32_t max_degree_of_index_node);

}  // namespace common

#endif  // COMMON_CONFIG_CONFIG_H
