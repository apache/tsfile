/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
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

#ifndef TSFILE_PYTHON_READER_SOURCE_H
#define TSFILE_PYTHON_READER_SOURCE_H

#include <Python.h>

#include <algorithm>
#include <memory>
#include <utility>

#include "common/global.h"
#include "file/cached_random_access_read_file.h"

namespace tsfile_python {

// Snapshot with the GIL held, before an open does any blocking I/O.
inline storage::ReadCacheOptions read_cache_options() {
    const auto& config = common::g_config_value_;
    storage::ReadCacheOptions options;
    options.capacity_bytes =
        config.read_cache_enabled_ ? config.read_cache_capacity_ : 0;
    options.block_size =
        std::min<uint32_t>(config.read_cache_block_size_, INT32_MAX);
    options.max_readahead_blocks =
        std::min<uint32_t>(config.read_cache_max_readahead_blocks_, INT32_MAX);
    return options;
}

// Cython metadata calls may enter with the GIL, while native decode workers
// enter without it. Never hold the GIL while waiting for a cache load: its
// owner may be inside the Python file object's read() and need the GIL back.
class ReleaseGILIfHeld {
   public:
    ReleaseGILIfHeld()
        : state_(PyGILState_Check() ? PyEval_SaveThread() : nullptr) {}
    ~ReleaseGILIfHeld() {
        if (state_ != nullptr) PyEval_RestoreThread(state_);
    }

   private:
    PyThreadState* state_;
};

class PythonReaderSource : public storage::RandomAccessReadFile {
   public:
    explicit PythonReaderSource(
        std::unique_ptr<storage::RandomAccessReadFile> source,
        const storage::ReadCacheOptions& options)
        : source_(storage::make_cached_read_file(std::move(source), options)) {}

    ~PythonReaderSource() override {
        ReleaseGILIfHeld release;
        source_.reset();
    }
    bool is_opened() const override {
        ReleaseGILIfHeld release;
        return source_->is_opened();
    }
    int64_t file_size() const override { return source_->file_size(); }
    const std::string& file_path() const override {
        return source_->file_path();
    }
    int generation(uint64_t& size, uint64_t& fingerprint) const override {
        ReleaseGILIfHeld release;
        return source_->generation(size, fingerprint);
    }
    int read(int64_t offset, char* buffer, int32_t size,
             int32_t& read_size) override {
        ReleaseGILIfHeld release;
        return source_->read(offset, buffer, size, read_size);
    }
    void close() override {
        ReleaseGILIfHeld release;
        source_->close();
    }

   private:
    std::unique_ptr<storage::RandomAccessReadFile> source_;
};

}  // namespace tsfile_python
#endif  // TSFILE_PYTHON_READER_SOURCE_H
