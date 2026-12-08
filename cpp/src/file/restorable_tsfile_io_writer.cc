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

#include "file/restorable_tsfile_io_writer.h"

#include <fcntl.h>

#include <algorithm>
#include <cstring>
#include <limits>
#include <memory>
#include <vector>

#include "common/allocator/byte_stream.h"
#include "common/device_id.h"
#include "common/statistic.h"
#include "common/tsfile_common.h"
#include "compress/compressor_factory.h"
#include "encoding/decoder_factory.h"
#include "file/utf8_file_open.h"
#include "reader/read_chunk_header.h"
#include "utils/errno_define.h"
#ifdef ENABLE_TEST
#include "utils/injection.h"
#endif

#ifdef _WIN32
#include <io.h>
#include <sys/stat.h>
ssize_t pread(int fd, void* buf, size_t count, uint64_t offset);
#else
#include <sys/stat.h>
#include <unistd.h>
#endif

using namespace common;

namespace storage {

namespace {

const int HEADER_LEN = MAGIC_STRING_TSFILE_LEN + 1;  // magic + version
const int BUF_SIZE = 4096;
const unsigned char kTimeChunkTypeMask = 0x80;
const unsigned char kValueChunkTypeMask = 0x40;

// -----------------------------------------------------------------------------
// Self-check helpers: read file, parse chunk header, recover chunk statistics
// -----------------------------------------------------------------------------

struct SelfCheckReader {
    int fd_ = -1;
    int64_t file_size_ = -1;

    ~SelfCheckReader() { close(); }

    int open(const std::string& path) {
        int open_flags = O_RDONLY;
#ifdef _WIN32
        open_flags |= _O_BINARY;
#endif
        fd_ = file_internal::open_utf8(path, open_flags);
        if (fd_ < 0) {
            return E_FILE_OPEN_ERR;
        }
#ifdef _WIN32
        struct __stat64 st;
        if (_fstat64(fd_, &st) < 0) {
#else
        struct stat st;
        if (fstat(fd_, &st) < 0) {
#endif
            close();
            return E_FILE_STAT_ERR;
        }
        file_size_ = st.st_size;
        return E_OK;
    }

    void close() {
        if (fd_ >= 0) {
#ifdef _WIN32
            ::_close(fd_);
#else
            ::close(fd_);
#endif
        }
        fd_ = -1;
        file_size_ = -1;
    }

    int64_t file_size() const { return file_size_; }

    int read(int64_t offset, char* buf, int32_t buf_size, int32_t& read_len) {
        read_len = 0;
        if (fd_ < 0) {
            return E_FILE_READ_ERR;
        }
        ssize_t n = ::pread(fd_, buf, buf_size, offset);
#ifdef ENABLE_TEST
        DBUG_EXECUTE_IF("self_check_short_read", n = 0;);
#endif
        if (n != buf_size) {
            return E_FILE_READ_ERR;
        }
        read_len = static_cast<int32_t>(n);
        return E_OK;
    }
};

// Supply the device ID decoder with a buffered view of the remaining file.
// Only consumed bytes advance pos; read-ahead can include the next marker.
class DeviceIDInput {
   public:
    DeviceIDInput(SelfCheckReader& reader, int64_t& pos)
        : reader_(reader), pos_(pos) {}
    uint64_t remaining_size() const { return reader_.file_size() - pos_; }

    int read_buf(char* dest, uint32_t size, uint32_t& read_len) {
        read_len = 0;
        if (size > remaining_size()) return E_PARTIAL_READ;
        while (read_len < size) {
            if (next_ == end_) {
                const int32_t needed = static_cast<int32_t>(size - read_len);
                int32_t n = 0;
                if (needed >= BUF_SIZE) {
                    int ret = reader_.read(pos_, dest + read_len, needed, n);
                    if (ret != E_OK) return ret;
                    pos_ += n;
                    read_len += n;
                    return E_OK;
                }
                const int32_t fetch = static_cast<int32_t>(
                    std::min<uint64_t>(BUF_SIZE, remaining_size()));
                int ret = reader_.read(pos_, buf_, fetch, end_);
                if (ret != E_OK) return ret;
                next_ = 0;
            }
            const uint32_t n =
                std::min<uint32_t>(end_ - next_, size - read_len);
            std::memcpy(dest + read_len, buf_ + next_, n);
            next_ += n;
            pos_ += n;
            read_len += n;
        }
        return E_OK;
    }

   private:
    SelfCheckReader& reader_;
    int64_t& pos_;
    char buf_[BUF_SIZE];
    int32_t next_ = 0;
    int32_t end_ = 0;
};

/**
 * Parse chunk header at chunk_start and compute total chunk size (header +
 * data). Does not read full chunk data; used to advance scan position.
 */
static int parse_chunk_header_and_skip(SelfCheckReader& reader,
                                       int64_t chunk_start,
                                       int64_t& bytes_consumed,
                                       ChunkHeader& header) {
    int32_t buf_size = BUF_SIZE;
    ChunkBuffer buf(static_cast<char*>(mem_alloc(buf_size, MOD_CHUNK_READER)));
    if (!buf) return common::E_OOM;

    int32_t read_len = 0;
    int ret = read_chunk_header(&reader, chunk_start, header, buf, buf_size,
                                read_len);
    if (ret != E_OK) {
        return common::deserialize_buf_not_enough(ret) ? E_TSFILE_CORRUPTED
                                                       : ret;
    }
    const int64_t total =
        static_cast<int64_t>(header.serialized_size_) + header.data_size_;
    if (total > reader.file_size() - chunk_start) {
        return E_TSFILE_CORRUPTED;
    }
    bytes_consumed = total;
    return E_OK;
}

/**
 * Recover chunk-level statistic from chunk data so that tail metadata can be
 * generated correctly after recovery (aligned with Java TsFileSequenceReader
 * selfCheck). Multi-page: merge each page header's statistic. Single-page:
 * decode page data and update stat. For aligned value chunks, time_batch
 * (from the time chunk in the same group) must be provided.
 */
static int recover_chunk_statistic(
    const ChunkHeader& chdr, const char* chunk_data, int32_t data_size,
    Statistic* out_stat, common::PageArena* pa,
    const std::vector<int64_t>* time_batch = nullptr,
    std::vector<int64_t>* out_time_batch = nullptr) {
    if (chunk_data == nullptr || data_size <= 0 || out_stat == nullptr) {
        return E_OK;
    }
    common::ByteStream bs;
    bs.wrap_from(const_cast<char*>(chunk_data),
                 static_cast<uint32_t>(data_size));
    // Multi-page chunk: high bits of chunk_type_ are 0x00, low 6 bits =
    // CHUNK_HEADER_MARKER
    const bool multi_page =
        (static_cast<unsigned char>(chdr.chunk_type_) & 0x3F) ==
        static_cast<unsigned char>(CHUNK_HEADER_MARKER);

    if (multi_page) {
        while (bs.remaining_size() > 0) {
            PageHeader ph;
            int ret = ph.deserialize_from(bs, true, chdr.data_type_);
            if (ret != common::E_OK) {
                return ret;
            }
            uint32_t comp = ph.compressed_size_;
            if (ph.statistic_ != nullptr) {
                if (out_stat->merge_with(ph.statistic_) != common::E_OK) {
                    ph.reset();
                    return common::E_TSFILE_CORRUPTED;
                }
            }
            ph.reset();
            bs.wrapped_buf_advance_read_pos(comp);
        }
        return E_OK;
    }

    // Single-page chunk: statistic is not in page header; decompress and decode
    // to fill out_stat. is_time_column: bit 0x80 in chunk_type_ indicates time
    // column (aligned model).
    const bool is_time_column = (static_cast<unsigned char>(chdr.chunk_type_) &
                                 kTimeChunkTypeMask) != 0;
    PageHeader ph;
    int ret = ph.deserialize_from(bs, false, chdr.data_type_);
    if (ret == common::E_OK && ph.uncompressed_size_ == 0 &&
        (static_cast<unsigned char>(chdr.chunk_type_) & kValueChunkTypeMask) !=
            0) {
        // A single all-null aligned value page has no payload or statistics.
        return bs.remaining_size() == 0 ? common::E_OK
                                        : common::E_TSFILE_CORRUPTED;
    }
    if (ret != common::E_OK || ph.compressed_size_ == 0 ||
        bs.remaining_size() < ph.compressed_size_) {
        // Align with Java selfCheck behavior: malformed/incomplete page in this
        // chunk is treated as corrupted data.
        return common::E_TSFILE_CORRUPTED;
    }
    const char* compressed_ptr =
        chunk_data + (data_size - static_cast<int32_t>(bs.remaining_size()));
    char* uncompressed_buf = nullptr;
    uint32_t uncompressed_size = 0;
    Compressor* compressor =
        CompressorFactory::alloc_compressor(chdr.compression_type_);
    if (compressor == nullptr) {
        return common::E_OOM;
    }
    ret = compressor->reset(false);
    if (ret != common::E_OK) {
        CompressorFactory::free(compressor);
        return ret;
    }
    ret = compressor->uncompress(const_cast<char*>(compressed_ptr),
                                 ph.compressed_size_, uncompressed_buf,
                                 uncompressed_size);
    if (ret != common::E_OK || uncompressed_buf == nullptr ||
        uncompressed_size != ph.uncompressed_size_) {
        if (uncompressed_buf != nullptr) {
            compressor->after_uncompress(uncompressed_buf);
        }
        CompressorFactory::free(compressor);
        return (ret == common::E_OK) ? common::E_TSFILE_CORRUPTED : ret;
    }
    if (is_time_column) {
        /* Time chunk: uncompressed = raw time stream only (no var_uint). */
        Decoder* time_decoder = DecoderFactory::alloc_value_decoder(
            chdr.encoding_type_, common::INT64);
        if (time_decoder == nullptr) {
            compressor->after_uncompress(uncompressed_buf);
            CompressorFactory::free(compressor);
            return common::E_OOM;
        }
        common::ByteStream time_in;
        time_in.wrap_from(uncompressed_buf, uncompressed_size);
        time_decoder->reset();
        int64_t t;
        if (out_time_batch != nullptr) {
            out_time_batch->clear();
        }
        while (time_decoder->has_remaining(time_in)) {
            ret = time_decoder->read_int64(t, time_in);
            if (ret != common::E_OK) {
                break;
            }
            out_stat->update(t);
            if (out_time_batch != nullptr) {
                out_time_batch->push_back(t);
            }
        }
        DecoderFactory::free(time_decoder);
        compressor->after_uncompress(uncompressed_buf);
        CompressorFactory::free(compressor);
        return ret;
    }

    /* Value chunk: parse layout and decode. */
    const char* value_buf = nullptr;
    uint32_t value_buf_size = 0;
    std::vector<int64_t> time_decode_buf;
    const std::vector<int64_t>* times = nullptr;
    // For aligned pages, retain the per-row not-null bitmap so the stat-update
    // loop can skip null positions and bind each decoded value to its real
    // timestamp.  Without this we'd hand non-null values to times[0..N-1] and
    // get wrong start/end/first/last stats on sparse columns.
    const char* aligned_bitmap = nullptr;
    uint32_t aligned_num_values = 0;
    bool is_aligned_page = false;

    if (time_batch != nullptr && !time_batch->empty()) {
        // Aligned value page: uncompressed layout = uint32(num_values) + bitmap
        // + value_buf
        if (uncompressed_size < 4) {
            compressor->after_uncompress(uncompressed_buf);
            CompressorFactory::free(compressor);
            return E_OK;
        }
        uint32_t num_values =
            (static_cast<uint32_t>(
                 static_cast<unsigned char>(uncompressed_buf[0]))
             << 24) |
            (static_cast<uint32_t>(
                 static_cast<unsigned char>(uncompressed_buf[1]))
             << 16) |
            (static_cast<uint32_t>(
                 static_cast<unsigned char>(uncompressed_buf[2]))
             << 8) |
            (static_cast<uint32_t>(
                static_cast<unsigned char>(uncompressed_buf[3])));
        uint32_t bitmap_size = (num_values + 7) / 8;
        if (uncompressed_size < 4 + bitmap_size) {
            compressor->after_uncompress(uncompressed_buf);
            CompressorFactory::free(compressor);
            return E_OK;
        }
        value_buf = uncompressed_buf + 4 + bitmap_size;
        value_buf_size = uncompressed_size - 4 - bitmap_size;
        times = time_batch;
        aligned_bitmap = uncompressed_buf + 4;
        aligned_num_values = std::min<uint32_t>(
            num_values, static_cast<uint32_t>(time_batch->size()));
        is_aligned_page = true;
    } else {
        // Non-aligned value page: var_uint(time_buf_size) + time_buf +
        // value_buf
        int var_size = 0;
        uint32_t time_buf_size = 0;
        ret = common::SerializationUtil::read_var_uint(
            time_buf_size, uncompressed_buf,
            static_cast<int>(uncompressed_size), &var_size);
        if (ret != common::E_OK ||
            static_cast<uint32_t>(var_size) + time_buf_size >
                uncompressed_size) {
            compressor->after_uncompress(uncompressed_buf);
            CompressorFactory::free(compressor);
            return (ret == common::E_OK) ? common::E_TSFILE_CORRUPTED : ret;
        }
        const char* time_buf = uncompressed_buf + var_size;
        value_buf = time_buf + time_buf_size;
        value_buf_size =
            uncompressed_size - static_cast<uint32_t>(var_size) - time_buf_size;
        Decoder* time_decoder = DecoderFactory::alloc_time_decoder();
        if (time_decoder == nullptr) {
            compressor->after_uncompress(uncompressed_buf);
            CompressorFactory::free(compressor);
            return common::E_OOM;
        }
        common::ByteStream time_in;
        time_in.wrap_from(const_cast<char*>(time_buf), time_buf_size);
        time_decoder->reset();
        time_decode_buf.clear();
        int64_t t;
        while (time_decoder->has_remaining(time_in)) {
            if (time_decoder->read_int64(t, time_in) != common::E_OK) {
                break;
            }
            time_decode_buf.push_back(t);
        }
        DecoderFactory::free(time_decoder);
        times = &time_decode_buf;
    }

    Decoder* value_decoder = DecoderFactory::alloc_value_decoder(
        chdr.encoding_type_, chdr.data_type_);
    if (value_decoder == nullptr) {
        compressor->after_uncompress(uncompressed_buf);
        CompressorFactory::free(compressor);
        return common::E_OOM;
    }
    common::ByteStream value_in;
    value_in.wrap_from(const_cast<char*>(value_buf), value_buf_size);
    value_decoder->reset();
    size_t idx = 0;
    const size_t num_times = times->size();
    // For aligned pages the value stream only stores non-null rows; advance
    // `idx` past null bitmap entries so each decoded value pairs with the
    // matching timestamp. Non-aligned pages have no bitmap (every row is
    // present), so we keep the dense walk.
    auto bitmap_is_valid = [&](size_t row) -> bool {
        if (!is_aligned_page) return true;
        if (row >= aligned_num_values) return false;
        // Aligned value-page bitmap: MSB-first within each byte, bit set
        // means the row is NOT null.
        unsigned char byte =
            static_cast<unsigned char>(aligned_bitmap[row / 8]);
        return (byte & static_cast<unsigned char>(0x80 >> (row % 8))) != 0;
    };
    while (idx < num_times && value_decoder->has_remaining(value_in)) {
        if (!bitmap_is_valid(idx)) {
            idx++;
            continue;
        }
        int64_t t = (*times)[idx];
        switch (chdr.data_type_) {
            case common::BOOLEAN: {
                bool v;
                if (value_decoder->read_boolean(v, value_in) == common::E_OK) {
                    out_stat->update(t, v);
                }
                break;
            }
            case common::INT32:
            case common::DATE: {
                int32_t v;
                if (value_decoder->read_int32(v, value_in) == common::E_OK) {
                    out_stat->update(t, v);
                }
                break;
            }
            case common::INT64:
            case common::TIMESTAMP: {
                int64_t v;
                if (value_decoder->read_int64(v, value_in) == common::E_OK) {
                    out_stat->update(t, v);
                }
                break;
            }
            case common::FLOAT: {
                float v;
                if (value_decoder->read_float(v, value_in) == common::E_OK) {
                    out_stat->update(t, v);
                }
                break;
            }
            case common::DOUBLE: {
                double v;
                if (value_decoder->read_double(v, value_in) == common::E_OK) {
                    out_stat->update(t, v);
                }
                break;
            }
            case common::TEXT:
            case common::BLOB:
            case common::STRING: {
                common::String v;
                if (pa != nullptr && value_decoder->read_String(
                                         v, *pa, value_in) == common::E_OK) {
                    out_stat->update(t, v);
                }
                break;
            }
            default:
                break;
        }
        idx++;
    }
    DecoderFactory::free(value_decoder);
    compressor->after_uncompress(uncompressed_buf);
    CompressorFactory::free(compressor);
    return E_OK;
}

}  // namespace

RestorableTsFileIOWriter::RestorableTsFileIOWriter()
    : TsFileIOWriter(),
      write_file_(nullptr),
      write_file_owned_(false),
      truncated_size_(-1),
      crashed_(false),
      can_write_(false) {
    self_check_arena_.init(512, MOD_TSFILE_READER);
}

RestorableTsFileIOWriter::~RestorableTsFileIOWriter() { close(); }

void RestorableTsFileIOWriter::close() {
    if (write_file_owned_ && write_file_ != nullptr) {
        write_file_->close();
        delete write_file_;
        write_file_ = nullptr;
        write_file_owned_ = false;
    }
    // Run the base writer's cleanup (frees post-recovery appended chunk
    // metadata) before tearing down self_check_arena_ that backs the
    // recovered ChunkGroupMeta entries.  Base destroy() only touches entries
    // it allocated itself (tracked in appended_chunk_metas_ /
    // appended_chunk_group_metas_), so it never dereferences self_check
    // arena memory.
    TsFileIOWriter::destroy();
    for (ChunkGroupMeta* cgm : self_check_recovered_cgm_) {
        cgm->device_id_.reset();
    }
    self_check_recovered_cgm_.clear();
    aligned_devices_.clear();
    self_check_arena_.destroy();
}

int RestorableTsFileIOWriter::open(const std::string& file_path,
                                   bool truncate_corrupted) {
    if (write_file_ != nullptr) {
        return E_ALREADY_EXIST;
    }

    file_path_ = file_path;
    write_file_ = new WriteFile();
    write_file_owned_ = true;

    // O_RDWR|O_CREAT without O_TRUNC: preserve existing file content
#ifdef _WIN32
    const int flags = O_RDWR | O_CREAT | O_BINARY;
#else
    const int flags = O_RDWR | O_CREAT;
#endif
    const mode_t mode = 0644;

    int ret = write_file_->create(file_path_, flags, mode);
    if (ret != E_OK) {
        close();
        return ret;
    }

    ret = self_check(truncate_corrupted);
    if (ret != E_OK) {
        close();
        return ret;
    }

    return E_OK;
}

int RestorableTsFileIOWriter::self_check(bool truncate_corrupted) try {
    SelfCheckReader reader;
    // Use a separate read-only handle for self-check: on Windows, sharing the
    // O_RDWR fd can cause stale/cached reads when detecting a complete file.
    int ret = reader.open(file_path_);
    if (ret != E_OK) {
        return ret;
    }

    const int64_t file_size = reader.file_size();

    // --- Empty file: treat as crashed, allow writing from scratch ---
    if (file_size == 0) {
        reader.close();
        truncated_size_ = 0;
        crashed_ = true;
        can_write_ = true;
        if (write_file_->seek_to_end() != E_OK) {
            return E_FILE_READ_ERR;
        }
        ret = init(write_file_);
        if (ret != E_OK) {
            return ret;
        }
        ret = start_file();
        if (ret != E_OK) {
            return ret;
        }
        return E_OK;
    }

    // --- File too short or invalid header => not a valid TsFile ---
    if (file_size < HEADER_LEN) {
        reader.close();
        truncated_size_ = TSFILE_CHECK_INCOMPATIBLE;
        return E_TSFILE_CORRUPTED;
    }

    char header_buf[HEADER_LEN];
    int32_t read_len = 0;
    ret = reader.read(0, header_buf, HEADER_LEN, read_len);
    if (ret != E_OK) {
        truncated_size_ = TSFILE_CHECK_INCOMPATIBLE;
        return ret;
    }

    if (memcmp(header_buf, MAGIC_STRING_TSFILE, MAGIC_STRING_TSFILE_LEN) != 0) {
        reader.close();
        truncated_size_ = TSFILE_CHECK_INCOMPATIBLE;
        return E_TSFILE_CORRUPTED;
    }

    if (header_buf[MAGIC_STRING_TSFILE_LEN] != VERSION_NUM_BYTE) {
        reader.close();
        truncated_size_ = TSFILE_CHECK_INCOMPATIBLE;
        return E_TSFILE_CORRUPTED;
    }

    // --- Completeness check (aligned with Java isComplete()) ---
    // Require size >= 2*magic + version_byte and tail magic same as head magic.
    bool is_complete = false;
    if (file_size >= MAGIC_STRING_TSFILE_LEN * 2 + 1) {
        char tail_buf[MAGIC_STRING_TSFILE_LEN];
        ret = reader.read(file_size - MAGIC_STRING_TSFILE_LEN, tail_buf,
                          MAGIC_STRING_TSFILE_LEN, read_len);
        if (ret != E_OK) {
            truncated_size_ = TSFILE_CHECK_INCOMPATIBLE;
            return ret;
        }
        is_complete =
            memcmp(tail_buf, MAGIC_STRING_TSFILE, MAGIC_STRING_TSFILE_LEN) == 0;
    }

    // --- File is complete: no recovery, close write handle and return ---
    if (is_complete) {
        reader.close();
        truncated_size_ = TSFILE_CHECK_COMPLETE;
        crashed_ = false;
        can_write_ = false;
        write_file_->close();
        delete write_file_;
        write_file_ = nullptr;
        write_file_owned_ = false;
        return E_OK;
    }

    // --- Recovery path: scan from header to find last valid truncation point
    // ---
    int64_t truncated = HEADER_LEN;
    int64_t pos = HEADER_LEN;

    // Recover schema and chunk group meta (aligned with Java selfCheck).
    // cur_group_time_batch: timestamps decoded from time chunk, used by aligned
    // value chunks.
    std::shared_ptr<IDeviceID> cur_device_id;
    ChunkGroupMeta* cur_cgm = nullptr;
    std::vector<int64_t> cur_group_time_batch;

    int64_t group_start = HEADER_LEN;
    bool group_is_aligned = false;
    auto flush_chunk_group = [&]() {
        if (cur_cgm == nullptr) return;
        if (!cur_cgm->chunk_meta_list_.empty()) {
            // Publish the group only after its chunks have passed the scan.
            // Track it for cleanup before assigning the shared device ID.
            self_check_recovered_cgm_.push_back(cur_cgm);
            cur_cgm->init(cur_device_id);
            get_schema()->update_table_schema(cur_cgm);
            if (group_is_aligned) aligned_devices_.insert(cur_device_id);
        }
        cur_cgm = nullptr;
    };

    while (pos < file_size) {
        unsigned char marker;
        ret = reader.read(pos, reinterpret_cast<char*>(&marker), 1, read_len);
        if (ret != E_OK) {
            break;
        }
        pos += 1;

        if (marker == static_cast<unsigned char>(SEPARATOR_MARKER)) {
            truncated = pos - 1;
            flush_chunk_group();
            break;
        }

        if (marker == static_cast<unsigned char>(CHUNK_GROUP_HEADER_MARKER)) {
            truncated = pos - 1;
            flush_chunk_group();
            group_start = truncated;
            group_is_aligned = false;
            cur_group_time_batch.clear();
            DeviceIDInput input(reader, pos);
            auto device = std::make_shared<StringArrayDeviceID>();
            ret = device->deserialize_from(input);
            if (ret != E_OK) break;
            cur_device_id = std::move(device);
            void* group_buf = self_check_arena_.alloc(sizeof(ChunkGroupMeta));
            if (group_buf == nullptr) {
                ret = common::E_OOM;
                break;
            }
            cur_cgm = new (group_buf) ChunkGroupMeta(&self_check_arena_);
            continue;
        }

        if (marker == static_cast<unsigned char>(OPERATION_INDEX_RANGE)) {
            truncated = pos - 1;
            flush_chunk_group();
            cur_device_id.reset();
            if (file_size - pos < 16) {
                break;
            }
            char range_buf[16];
            ret = reader.read(pos, range_buf, 16, read_len);
            if (ret != E_OK) {
                break;
            }
            pos += 16;
            truncated = pos;
            continue;
        }

        if (marker == static_cast<unsigned char>(CHUNK_HEADER_MARKER) ||
            marker ==
                static_cast<unsigned char>(ONLY_ONE_PAGE_CHUNK_HEADER_MARKER) ||
            (marker & 0x3F) ==
                static_cast<unsigned char>(CHUNK_HEADER_MARKER) ||
            (marker & 0x3F) ==
                static_cast<unsigned char>(ONLY_ONE_PAGE_CHUNK_HEADER_MARKER)) {
            group_is_aligned |=
                (marker & (kTimeChunkTypeMask | kValueChunkTypeMask)) != 0;
            int64_t chunk_start = pos - 1;
            int64_t consumed = 0;
            ChunkHeader chdr;
            ret = parse_chunk_header_and_skip(reader, chunk_start, consumed,
                                              chdr);
            if (ret != E_OK) {
                break;
            }
            pos = chunk_start + consumed;
            if (cur_cgm != nullptr) {
                void* cm_buf = self_check_arena_.alloc(sizeof(ChunkMeta));
                if (IS_NULL(cm_buf)) {
                    ret = common::E_OOM;
                    break;
                }
                auto* cm = new (cm_buf) ChunkMeta();
                Statistic* stat = StatisticFactory::alloc_statistic_with_pa(
                    static_cast<common::TSDataType>(chdr.data_type_),
                    &self_check_arena_);
                if (IS_NULL(stat)) {
                    ret = common::E_OOM;
                    break;
                }
                stat->reset();
                if (chdr.data_size_ > 0) {
                    if (chdr.data_size_ > std::numeric_limits<int32_t>::max()) {
                        ret = E_OVERFLOW;
                        break;
                    }
                    const int32_t size = static_cast<int32_t>(chdr.data_size_);
                    std::unique_ptr<char[]> chunk_data(
                        new (std::nothrow) char[size]);
                    if (!chunk_data) {
                        ret = common::E_OOM;
                        break;
                    }
                    ret = reader.read(chunk_start + chdr.serialized_size_,
                                      chunk_data.get(), size, read_len);
                    if (ret == E_OK) {
                        ret = recover_chunk_statistic(
                            chdr, chunk_data.get(), size, stat,
                            &self_check_arena_, &cur_group_time_batch,
                            &cur_group_time_batch);
                    }
                    if (ret != E_OK) break;
                }
                ret = cm->init(
                    common::String(chdr.measurement_name_),
                    static_cast<common::TSDataType>(chdr.data_type_),
                    chunk_start, stat, 0,
                    static_cast<common::TSEncoding>(chdr.encoding_type_),
                    static_cast<common::CompressionType>(
                        chdr.compression_type_),
                    self_check_arena_);
                if (ret != E_OK) break;
                ret = cur_cgm->push(cm);
                if (ret != E_OK) break;
            }
            truncated = pos;
            continue;
        }

        truncated_size_ = TSFILE_CHECK_INCOMPATIBLE;
        flush_chunk_group();
        reader.close();
        return E_TSFILE_CORRUPTED;
    }

    // Allocation, I/O and representational limits do not identify a corrupt
    // tail. Preserve the file so recovery can be retried.
    if (ret == common::E_OOM || ret == E_FILE_READ_ERR || ret == E_OVERFLOW) {
        truncated_size_ = TSFILE_CHECK_INCOMPATIBLE;
        reader.close();
        return ret;
    }

    if (ret != E_OK && cur_cgm != nullptr && group_is_aligned) {
        // Time and value chunks describe the same rows. A torn chunk makes
        // every chunk in this group unsafe to publish independently.
        truncated = group_start;
    } else {
        flush_chunk_group();
    }
    get_schema()->finalize_table_schemas();
    reader.close();
    truncated_size_ = truncated;

    // Build the writer's metadata before changing the file. Either list may
    // need another arena page while attaching the recovered groups.
    ret = init(write_file_);
    if (ret != E_OK) return ret;
    for (ChunkGroupMeta* cgm : self_check_recovered_cgm_) {
        ret = push_chunk_group_meta(cgm);
        if (ret != E_OK) {
            truncated_size_ = TSFILE_CHECK_INCOMPATIBLE;
            return ret;
        }
    }

    // --- Optionally truncate file to last valid offset ---
    if (truncate_corrupted && truncated < file_size) {
        ret = write_file_->truncate(truncated);
        if (ret != E_OK) {
            return ret;
        }
    }

    if (write_file_->seek_to_end() != E_OK) {
        return E_FILE_READ_ERR;
    }

    crashed_ = true;
    can_write_ = true;

    // --- Restore write_stream_ logical position from existing file size ---
    const int64_t restored_size = write_file_->get_position();
    if (restored_size > 0) {
        ret = restore_recovered_file_position(restored_size);
        if (ret != E_OK) {
            return ret;
        }
    }

    return E_OK;
} catch (const std::bad_alloc&) {
    truncated_size_ = TSFILE_CHECK_INCOMPATIBLE;
    return common::E_OOM;
}

bool RestorableTsFileIOWriter::is_device_aligned(
    const std::shared_ptr<IDeviceID>& device) const {
    return device != nullptr &&
           aligned_devices_.find(device) != aligned_devices_.end();
}

TsFileIOWriter* RestorableTsFileIOWriter::get_tsfile_io_writer() {
    return can_write_ ? this : nullptr;
}

RandomAccessWriteFile* RestorableTsFileIOWriter::get_write_file() {
    return can_write_ ? write_file_ : nullptr;
}

std::string RestorableTsFileIOWriter::get_file_path() const {
    return file_path_;
}

}  // namespace storage
