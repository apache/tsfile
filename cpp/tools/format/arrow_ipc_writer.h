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

#ifndef TSFILE_CLI_ARROW_IPC_WRITER_H
#define TSFILE_CLI_ARROW_IPC_WRITER_H

#include <cstdint>
#include <ostream>
#include <string>
#include <vector>

#include "common/db_common.h"
#include "reader/result_set.h"

namespace tsfile_cli {

// Self-contained, zero-dependency Apache Arrow IPC Streaming Format writer
// (FlatBuffers V5 encapsulated messages) for streaming TsFile ResultSets into
// DuckDB, Polars, PyArrow, DataFusion, and other Arrow-native consumers.
int emit_result_set_arrow_ipc(storage::ResultSet* rs, std::ostream& out,
                              long long offset, long long limit,
                              long long* emitted_rows,
                              std::string* output_error,
                              const std::string& strip_device_prefix = "",
                              int32_t batch_rows = 4096);

// Multi-file Arrow IPC streamer: writes one Schema message, streams batches
// across multiple ResultSets (skipping duplicate Schema headers), and ends
// with a single EOS marker.
class ArrowIpcStreamWriter {
   public:
    ArrowIpcStreamWriter(std::ostream& out,
                         std::vector<std::string> column_names,
                         std::vector<common::TSDataType> column_types,
                         int32_t batch_rows = 4096);
    ~ArrowIpcStreamWriter();

    bool write_schema();
    int append_result_set(storage::ResultSet* rs, long long& remaining_offset,
                          long long& remaining_limit, long long& emitted_rows);
    bool finish();

    const std::string& error() const { return error_; }

   private:
    struct ColumnBuilder;
    bool flush_batch();

    std::ostream& out_;
    std::vector<std::string> column_names_;
    std::vector<common::TSDataType> column_types_;
    int32_t batch_rows_;
    bool schema_written_ = false;
    bool finished_ = false;
    int64_t buffered_rows_ = 0;
    std::vector<ColumnBuilder> builders_;
    std::string error_;
};

}  // namespace tsfile_cli

#endif  // TSFILE_CLI_ARROW_IPC_WRITER_H
