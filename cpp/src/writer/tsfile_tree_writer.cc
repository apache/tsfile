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

#include "writer/tsfile_tree_writer.h"

#include "file/restorable_tsfile_io_writer.h"
#include "utils/errno_define.h"

namespace storage {

struct TsFileTreeWriter::State {
    TsFileWriter writer;
    const int init_result;

    template <typename Sink>
    State(Sink* sink, uint64_t memory_threshold)
        : init_result(writer.init(sink)) {
        if (init_result == common::E_OK) {
            common::g_config_value_.chunk_group_size_threshold_ =
                memory_threshold;
        }
    }
};

TsFileTreeWriter::TsFileTreeWriter(storage::RandomAccessWriteFile* writer_file,
                                   uint64_t memory_threshold)
    : state_(std::make_shared<State>(writer_file, memory_threshold)) {}

TsFileTreeWriter::TsFileTreeWriter(
    storage::RestorableTsFileIOWriter* restorable_writer,
    uint64_t memory_threshold)
    : state_(std::make_shared<State>(restorable_writer, memory_threshold)) {}

int TsFileTreeWriter::register_timeseries(std::string& device_id,
                                          MeasurementSchema* schema) {
    if (state_->init_result != common::E_OK) return state_->init_result;
    return state_->writer.register_timeseries(device_id, *schema);
}

int TsFileTreeWriter::register_timeseries(
    // NOLINTNEXTLINE(performance-unnecessary-value-param)  // public ABI
    std::string& device_id, std::vector<MeasurementSchema*> schemas) {
    if (state_->init_result != common::E_OK) return state_->init_result;
    return state_->writer.register_aligned_timeseries(device_id, schemas);
}

int TsFileTreeWriter::write(const Tablet& tablet) {
    if (state_->init_result != common::E_OK) return state_->init_result;
    return state_->writer.write_tree(tablet);
}

int TsFileTreeWriter::write(const TsRecord& record) {
    if (state_->init_result != common::E_OK) return state_->init_result;
    return state_->writer.write_tree(record);
}

int TsFileTreeWriter::flush() {
    if (state_->init_result != common::E_OK) return state_->init_result;
    return state_->writer.flush();
}

int TsFileTreeWriter::close() {
    if (state_->init_result != common::E_OK) return state_->init_result;
    return state_->writer.close();
}

}  // namespace storage
