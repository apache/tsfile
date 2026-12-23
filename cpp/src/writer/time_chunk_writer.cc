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

#include "time_chunk_writer.h"

#include <algorithm>
#include <limits>

#include "common/logger/elog.h"

using namespace common;

namespace storage {

int TimeChunkWriter::init(const ColumnSchema& col_schema) {
    return init(col_schema.column_name_, col_schema.encoding_,
                col_schema.compression_);
}

int TimeChunkWriter::init(const std::string& measurement_name,
                          TSEncoding encoding,
                          CompressionType compression_type) {
    int ret =
        StatisticFactory::alloc_statistic(common::VECTOR, chunk_statistic_);
    if (ret != E_OK) return ret;
    if (RET_FAIL(time_page_writer_.init(encoding, compression_type))) {
        destroy();
        return ret;
    }
    chunk_header_.measurement_name_ = measurement_name;
    chunk_header_.data_type_ = common::VECTOR;
    chunk_header_.compression_type_ = compression_type;
    chunk_header_.encoding_type_ = encoding;
    return E_OK;
}

void TimeChunkWriter::reset() {
    if (chunk_statistic_ != nullptr) {
        chunk_statistic_->reset();
    }
    clear_first_page();
    time_page_writer_.reset();
    chunk_header_.reset();
    chunk_data_.reset();
    num_of_pages_ = 0;
    seal_status_ = E_OK;
}

void TimeChunkWriter::destroy() {
    clear_first_page();
    time_page_writer_.destroy();
    if (chunk_statistic_ != nullptr) {
        StatisticFactory::free(chunk_statistic_);
        chunk_statistic_ = nullptr;
    }
    chunk_data_.destroy();
    chunk_header_.reset();
    num_of_pages_ = 0;
    seal_status_ = E_OK;
}

int TimeChunkWriter::seal_cur_page(bool end_chunk) {
    if (seal_status_ != E_OK) return seal_status_;
    int ret = E_OK;
    if (end_chunk && !has_current_page_data()) {
        if (first_page_pending_) ret = write_first_page_data(false);
    } else {
        ret = write_page(end_chunk);
    }
    // A failed seal may have consumed the encoder or written part of a page.
    // Return the original error once and refuse to publish this chunk.
    if (ret != E_OK) seal_status_ = E_DATA_INCONSISTENCY;
    return ret;
}

int TimeChunkWriter::write_page(bool end_chunk) {
    int ret = E_OK;
    // Until page two is merged, the chunk statistic is exactly page one's
    // statistic. Write it now so we never need a separate snapshot.
    if (first_page_pending_ && RET_FAIL(write_first_page_data(true))) {
        return ret;
    }
    if (RET_FAIL(
            chunk_statistic_->merge_with(time_page_writer_.get_statistic()))) {
        return ret;
    }

    // A single-page chunk omits page statistics. Defer its payload until we
    // know whether a second page follows.
    const bool first = num_of_pages_ == 0;
    const bool defer = first && !end_chunk;
    ret = time_page_writer_.write_to_chunk(chunk_data_, /*header*/ true,
                                           /*stat*/ !first, /*data*/ !defer);
    if (IS_SUCC(ret) && defer) {
        first_page_data_ = time_page_writer_.get_cur_page_data();
        time_page_writer_.release_cur_page_data();
        first_page_pending_ = true;
    } else {
        time_page_writer_.destroy_page_data();
    }
    time_page_writer_.reset();
    if (IS_SUCC(ret)) {
        ++num_of_pages_;
    }
    return ret;
}

int TimeChunkWriter::write_first_page_data(bool with_statistic) {
    int ret = E_OK;
    if (with_statistic &&
        RET_FAIL(chunk_statistic_->serialize_to(chunk_data_))) {
        return ret;
    }
    if (RET_FAIL(chunk_data_.write_buf(first_page_data_.compressed_buf_,
                                       first_page_data_.compressed_size_))) {
        return ret;
    }
    clear_first_page();
    return E_OK;
}

int TimeChunkWriter::end_encode_chunk() {
    const int ret = seal_cur_page(/*end_chunk*/ true);
    if (IS_SUCC(ret)) {
        chunk_header_.data_size_ = chunk_data_.total_size();
        chunk_header_.num_of_pages_ = num_of_pages_;
    }
    return ret;
}

int64_t TimeChunkWriter::estimate_max_series_mem_size() {
    return chunk_data_.total_size() +
           time_page_writer_.estimate_max_mem_size() +
           PageHeader::estimat_max_page_header_size_without_statistics() +
           get_typed_statistic_sizeof(
               time_page_writer_.get_statistic()->get_type());
}

bool TimeChunkWriter::hasData() {
    return num_of_pages_ > 0 || (time_page_writer_.get_statistic() != nullptr &&
                                 time_page_writer_.get_statistic()->count_ > 0);
}

int64_t TimeChunkWriter::get_last_time() {
    int64_t last = std::numeric_limits<int64_t>::min();
    if (chunk_statistic_ != nullptr && chunk_statistic_->get_count() > 0) {
        last = chunk_statistic_->get_end_time();
    }
    if (time_page_writer_.get_statistic() != nullptr &&
        time_page_writer_.get_statistic()->get_count() > 0) {
        last =
            std::max(last, time_page_writer_.get_statistic()->get_end_time());
    }
    return last;
}

}  // end namespace storage
