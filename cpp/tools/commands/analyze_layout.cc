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

#include "commands/analyze_layout.h"

#include <algorithm>
#include <exception>
#include <functional>
#include <limits>
#include <memory>
#include <tuple>
#include <vector>

#include "commands/layout_parse.h"
#include "commands/sketch_layout.h"
#include "common/constant/tsfile_constant.h"
#include "common/device_id.h"
#include "file/local_random_access_read_file.h"
#include "reader/tsfile_reader.h"
#include "utils/errno_define.h"

namespace tsfile_cli {
namespace {

constexpr int64_t kInitialHeaderProbe = 256;
constexpr int64_t kMinReadWindow = 4096;
constexpr int64_t kMaxChunkHeaderProbe = 1 << 20;
constexpr int64_t kMaxGroupHeaderProbe = 64 << 10;
// A page header holds up to four statistic strings for STRING columns and two
// for TEXT columns, so it can be as large as the values written to the column.
constexpr int64_t kMaxPageHeaderProbe = 64 << 20;
constexpr int64_t kOperationIndexRangeBytes = 1 + 16;

// A small read-ahead window over the data area. Page payloads are skipped by
// advancing the position, so only header bytes are normally read.
class FileWindow {
   public:
    FileWindow(storage::LocalRandomAccessReadFile* file, int64_t limit)
        : file_(file), limit_(limit) {}

    // Returns a pointer to min(want, end - offset) readable bytes at `offset`,
    // valid until the next call, or nullptr on a read error. `end` is the
    // exclusive end of the object being decoded (the chunk for a page header),
    // so a refill never reads past it.
    const char* at(int64_t offset, int64_t want, int64_t end) {
        end = std::min<int64_t>(end, limit_);
        if (offset < 0 || offset >= end || want <= 0) {
            return nullptr;
        }
        want = std::min<int64_t>(want, end - offset);
        if (offset < buf_offset_ || offset + want > buf_offset_ + buf_len_) {
            const int64_t len = std::min<int64_t>(
                std::max<int64_t>(want, kMinReadWindow), end - offset);
            buf_.assign(static_cast<size_t>(len), '\0');
            int32_t got = 0;
            const int ret = file_->read(offset, buf_.data(),
                                        static_cast<int32_t>(len), got);
            if (ret != common::E_OK || got != static_cast<int32_t>(len)) {
                buf_len_ = 0;
                return nullptr;
            }
            buf_offset_ = offset;
            buf_len_ = len;
        }
        return buf_.data() + (offset - buf_offset_);
    }

   private:
    storage::LocalRandomAccessReadFile* file_;
    int64_t limit_;
    std::vector<char> buf_;
    int64_t buf_offset_ = 0;
    int64_t buf_len_ = 0;
};

// True when a decoder failed only because the probe ended inside the header,
// so a larger probe can still succeed. Any other failure is a damaged header.
bool needs_more_bytes(int ret) {
    return common::deserialize_buf_not_enough(ret) ||
           ret == common::E_BUF_NOT_ENOUGH;
}

// Decodes a header of unknown length that starts at `offset` and must end at
// or before `end`. The probe starts small and grows fourfold while the decoder
// reports that the header continues, up to `max_probe`, `end` or the file,
// whichever comes first. A header that does not fit is corrupted.
int decode_with_growing_probe(
    FileWindow* window, int64_t offset, int64_t end, int64_t max_probe,
    const std::function<int(const char*, int32_t)>& decode) {
    const int64_t available = std::min<int64_t>(end - offset, max_probe);
    if (available <= 0) {
        return common::E_TSFILE_CORRUPTED;
    }
    int64_t probe = std::min<int64_t>(kInitialHeaderProbe, available);
    for (;;) {
        const char* data = window->at(offset, probe, end);
        if (data == nullptr) {
            return common::E_TSFILE_CORRUPTED;
        }
        int ret = common::E_TSFILE_CORRUPTED;
        try {
            ret = decode(data, static_cast<int32_t>(probe));
        } catch (const std::exception&) {
            // A damaged length field can ask for an impossible allocation.
            return common::E_TSFILE_CORRUPTED;
        }
        if (ret == common::E_OK) {
            return common::E_OK;
        }
        if (!needs_more_bytes(ret) || probe >= available) {
            return common::E_TSFILE_CORRUPTED;
        }
        probe = std::min<int64_t>(available, probe * 4);
    }
}

std::string at_offset(int64_t offset) {
    return " at offset " + std::to_string(offset);
}

}  // namespace

bool AnalyzeKey::operator<(const AnalyzeKey& other) const {
    return std::tie(object, column, is_time, data_type, encoding, compression) <
           std::tie(other.object, other.column, other.is_time, other.data_type,
                    other.encoding, other.compression);
}

void AnalyzeTotals::add(const AnalyzeTotals& other) {
    chunks += other.chunks;
    pages += other.pages;
    points += other.points;
    compressed_bytes += other.compressed_bytes;
    uncompressed_bytes += other.uncompressed_bytes;
    unresolved_chunks += other.unresolved_chunks;
}

void SizeDistribution::add(uint64_t size) {
    ++counts_[size];
    ++total_;
}

uint64_t SizeDistribution::min() const {
    return counts_.empty() ? 0 : counts_.begin()->first;
}

uint64_t SizeDistribution::max() const {
    return counts_.empty() ? 0 : counts_.rbegin()->first;
}

uint64_t SizeDistribution::median() const {
    if (total_ == 0) {
        return 0;
    }
    const uint64_t rank = (total_ + 1) / 2;
    uint64_t seen = 0;
    for (std::map<uint64_t, uint64_t>::const_iterator it = counts_.begin();
         it != counts_.end(); ++it) {
        seen += it->second;
        if (seen >= rank) {
            return it->first;
        }
    }
    return counts_.rbegin()->first;
}

int AnalyzeLayout::fail(int code, const std::string& message) {
    error_ = message;
    return code;
}

int AnalyzeLayout::walk(const std::string& path, bool table_model) {
    report_ = AnalyzeReport();
    error_.clear();
    pending_.clear();

    int64_t file_size = 0;
    int64_t data_limit = 0;
    {
        // Reuse the footer parsing of `sketch` for the file size and the start
        // of the TsFileMetadata, so both commands agree on what a corrupt or
        // truncated file is.
        SketchLayout layout;
        const int ret = layout.load_file(path);
        if (ret != common::E_OK) {
            return fail(
                ret, "cannot read the file footer: " + layout.error_text(ret));
        }
        if (!layout.metadata_loaded_) {
            return fail(common::E_TSFILE_CORRUPTED,
                        layout.blockers_.empty() ? "cannot read the file footer"
                                                 : layout.blockers_.front());
        }
        file_size = layout.file_size_;
        data_limit = layout.file_metadata_pos_;
        layout.close();
    }

    storage::LocalRandomAccessReadFile file;
    int ret = file.open(path);
    if (ret != common::E_OK) {
        return fail(ret, "cannot open the file for reading");
    }
    FileWindow window(&file, data_limit);

    uint64_t group_header_bytes = 0;
    uint64_t chunk_header_bytes = 0;
    uint64_t page_header_bytes = 0;
    uint64_t payload_bytes = 0;
    uint64_t operation_range_bytes = 0;

    int64_t separator = -1;
    bool in_group = false;
    std::string object;
    int64_t pos = kSketchFileHeaderSize;
    while (pos < data_limit) {
        const char* marker_byte = window.at(pos, 1, data_limit);
        if (marker_byte == nullptr) {
            return fail(common::E_TSFILE_CORRUPTED,
                        "cannot read the data area" + at_offset(pos));
        }
        const unsigned char marker = static_cast<unsigned char>(marker_byte[0]);
        if (marker == static_cast<unsigned char>(storage::SEPARATOR_MARKER)) {
            separator = pos;
            break;
        }
        if (marker ==
            static_cast<unsigned char>(storage::CHUNK_GROUP_HEADER_MARKER)) {
            std::shared_ptr<storage::IDeviceID> device_id;
            uint32_t id_size = 0;
            ret = decode_with_growing_probe(
                &window, pos + 1, data_limit, kMaxGroupHeaderProbe,
                [&](const char* data, int32_t len) {
                    return decode_chunk_group_id(data, len, &device_id,
                                                 &id_size);
                });
            if (ret != common::E_OK || id_size == 0) {
                return fail(common::E_TSFILE_CORRUPTED,
                            "invalid chunk group header" + at_offset(pos));
            }
            object = table_model ? device_id->get_table_name()
                                 : device_id->get_device_name();
            in_group = true;
            ++report_.chunk_groups;
            group_header_bytes += 1 + id_size;
            pos += 1 + static_cast<int64_t>(id_size);
            continue;
        }
        if (marker ==
            static_cast<unsigned char>(storage::OPERATION_INDEX_RANGE)) {
            if (kOperationIndexRangeBytes > data_limit - pos) {
                return fail(common::E_TSFILE_CORRUPTED,
                            "truncated operation index range" + at_offset(pos));
            }
            operation_range_bytes += kOperationIndexRangeBytes;
            pos += kOperationIndexRangeBytes;
            continue;
        }
        if (!is_chunk_marker(marker)) {
            return fail(
                common::E_TSFILE_CORRUPTED,
                "unknown marker " + std::to_string(marker) + at_offset(pos));
        }
        if (!in_group) {
            return fail(common::E_TSFILE_CORRUPTED,
                        "chunk outside of a chunk group" + at_offset(pos));
        }

        storage::ChunkHeader header;
        uint32_t header_size = 0;
        ret = decode_with_growing_probe(
            &window, pos, data_limit, kMaxChunkHeaderProbe,
            [&](const char* data, int32_t len) {
                return decode_chunk_header(data, len, &header, &header_size);
            });
        if (ret != common::E_OK || header_size == 0) {
            return fail(common::E_TSFILE_CORRUPTED,
                        "invalid chunk header" + at_offset(pos));
        }
        const int64_t data_offset = pos + static_cast<int64_t>(header_size);
        const int64_t chunk_end =
            data_offset + static_cast<int64_t>(header.data_size_);
        if (chunk_end > data_limit) {
            return fail(common::E_TSFILE_CORRUPTED,
                        "chunk overruns the data area" + at_offset(pos));
        }

        const bool is_time = (marker & storage::TIME_COLUMN_MASK) != 0;
        const bool one_page = is_one_page_chunk(static_cast<char>(marker));
        AnalyzeTotals chunk_totals;
        chunk_totals.chunks = 1;
        bool has_page_statistic = false;
        bool has_non_empty_page = false;
        int64_t page_pos = data_offset;
        while (page_pos < chunk_end) {
            PageHeaderInfo page;
            ret = decode_with_growing_probe(
                &window, page_pos, chunk_end, kMaxPageHeaderProbe,
                [&](const char* data, int32_t len) {
                    return decode_page_header(data, len, !one_page,
                                              header.data_type_, &page);
                });
            if (ret != common::E_OK) {
                return fail(common::E_TSFILE_CORRUPTED,
                            "invalid page header" + at_offset(page_pos));
            }
            const int64_t page_end = page_pos + page.header_size +
                                     static_cast<int64_t>(page.compressed_size);
            if (page_end > chunk_end) {
                return fail(common::E_TSFILE_CORRUPTED,
                            "page overruns its chunk" + at_offset(page_pos));
            }
            ++chunk_totals.pages;
            chunk_totals.compressed_bytes += page.compressed_size;
            chunk_totals.uncompressed_bytes += page.uncompressed_size;
            page_header_bytes += page.header_size;
            payload_bytes += page.compressed_size;
            if (page.has_statistic) {
                has_page_statistic = true;
                chunk_totals.points += static_cast<uint64_t>(page.count);
            }
            if (page.uncompressed_size != 0) {
                has_non_empty_page = true;
            }
            report_.page_sizes.add(page.header_size + page.compressed_size);
            page_pos = page_end;
            if (one_page) {
                break;
            }
        }
        if (page_pos != chunk_end) {
            return fail(
                common::E_TSFILE_CORRUPTED,
                "chunk pages do not fill the chunk data size" + at_offset(pos));
        }
        chunk_header_bytes += header_size;
        report_.chunk_sizes.add(static_cast<uint64_t>(header_size) +
                                header.data_size_);

        AnalyzeKey key;
        key.object = object;
        key.column = is_time ? "time" : header.measurement_name_;
        key.is_time = is_time;
        key.data_type = header.data_type_;
        key.encoding = header.encoding_type_;
        key.compression = header.compression_type_;
        AnalyzeTotals& totals = report_.columns[key];
        // A single-page chunk keeps its statistics only in the index. A chunk
        // that holds nothing but empty pages has no values to count.
        if (!has_page_statistic && has_non_empty_page) {
            chunk_totals.unresolved_chunks = 1;
            pending_[pos] = &totals;
        }
        totals.add(chunk_totals);
        pos = chunk_end;
    }
    if (separator < 0) {
        return fail(common::E_TSFILE_CORRUPTED,
                    "missing the separator marker after the data area");
    }

    report_.file_bytes = file_size;
    report_.data_bytes = separator - kSketchFileHeaderSize;
    report_.metadata_bytes = file_size - kSketchFileTailSize - (separator + 1);
    report_.framing_bytes = kSketchFileHeaderSize + 1 + kSketchFileTailSize;
    if (report_.data_bytes + report_.metadata_bytes + report_.framing_bytes !=
        report_.file_bytes) {
        return fail(common::E_TSFILE_CORRUPTED,
                    "file layout does not reconcile with the file size");
    }
    const uint64_t accounted = group_header_bytes + chunk_header_bytes +
                               page_header_bytes + payload_bytes +
                               operation_range_bytes;
    if (accounted != static_cast<uint64_t>(report_.data_bytes)) {
        return fail(common::E_TSFILE_CORRUPTED,
                    "walked " + std::to_string(accounted) +
                        " bytes of a data area of " +
                        std::to_string(report_.data_bytes) + " bytes");
    }
    return common::E_OK;
}

int AnalyzeLayout::resolve_single_page_counts(storage::TsFileReader& reader) {
    if (pending_.empty()) {
        return common::E_OK;
    }
    storage::DeviceTimeseriesMetadataMap metadata;
    const int ret = reader.get_timeseries_metadata(metadata);
    if (ret != common::E_OK) {
        return fail(ret, "cannot read the timeseries metadata index");
    }
    std::function<void(storage::TimeseriesIndex*)> apply =
        [&](storage::TimeseriesIndex* index) {
            if (index == nullptr || pending_.empty()) {
                return;
            }
            common::SimpleList<storage::ChunkMeta*>* list =
                index->get_chunk_meta_list();
            if (list == nullptr) {
                return;
            }
            const uint32_t chunk_count = list->size();
            for (common::SimpleList<storage::ChunkMeta*>::Iterator it =
                     list->begin();
                 it != list->end(); it++) {
                storage::ChunkMeta* chunk = it.get();
                if (chunk == nullptr) {
                    continue;
                }
                std::unordered_map<int64_t, AnalyzeTotals*>::iterator found =
                    pending_.find(chunk->offset_of_chunk_header_);
                if (found == pending_.end()) {
                    continue;
                }
                // A series with one chunk stores its statistics only once, at
                // the series level.
                storage::Statistic* statistic =
                    chunk->statistic_ != nullptr
                        ? chunk->statistic_
                        : (chunk_count == 1 ? index->get_statistic() : nullptr);
                if (statistic == nullptr) {
                    continue;
                }
                found->second->points +=
                    static_cast<uint64_t>(statistic->get_count());
                --found->second->unresolved_chunks;
                pending_.erase(found);
            }
        };
    // An aligned series exposes the same time index once per value column, so
    // resolved chunks leave the pending set and are never counted twice.
    for (storage::DeviceTimeseriesMetadataMap::iterator device =
             metadata.begin();
         device != metadata.end(); ++device) {
        for (size_t i = 0; i < device->second.size(); ++i) {
            storage::ITimeseriesIndex* series = device->second[i].get();
            if (series == nullptr) {
                continue;
            }
            if (storage::MultiAlignedTimeseriesIndex* multi =
                    dynamic_cast<storage::MultiAlignedTimeseriesIndex*>(
                        series)) {
                apply(multi->time_ts_idx_);
                for (size_t v = 0; v < multi->value_ts_idxs_.size(); ++v) {
                    apply(multi->value_ts_idxs_[v]);
                }
            } else if (storage::AlignedTimeseriesIndex* aligned =
                           dynamic_cast<storage::AlignedTimeseriesIndex*>(
                               series)) {
                apply(aligned->time_ts_idx_);
                apply(aligned->value_ts_idx_);
            } else if (storage::TimeseriesIndex* plain =
                           dynamic_cast<storage::TimeseriesIndex*>(series)) {
                apply(plain);
            }
        }
    }
    return common::E_OK;
}

}  // namespace tsfile_cli
