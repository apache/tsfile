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
#include <map>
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

#ifdef _WIN32
#include <io.h>
#include <sys/stat.h>
#include <windows.h>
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

/**
 * Lightweight read-only file handle for self-check only.
 * Use init_from_fd() when WriteFile is already open to avoid opening the file
 * twice (fixes Windows file sharing and ensures we read the same content).
 */
struct SelfCheckReader {
    int fd_;
    int64_t file_size_;
    bool own_fd_;  // if false, do not close fd_

    SelfCheckReader() : fd_(-1), file_size_(-1), own_fd_(true) {}

    int init_from_fd(int fd) {
        fd_ = fd;
        own_fd_ = false;
        if (fd_ < 0) {
            return E_FILE_OPEN_ERR;
        }
#ifdef _WIN32
        struct __stat64 st;
        if (_fstat64(fd_, &st) < 0) {
            return E_FILE_STAT_ERR;
        }
        file_size_ = st.st_size;
#else
        struct stat st;
        if (fstat(fd_, &st) < 0) {
            return E_FILE_STAT_ERR;
        }
        file_size_ = st.st_size;
#endif
        return E_OK;
    }

    int open(const std::string& path) {
        int open_flags = O_RDONLY;
#ifdef _WIN32
        open_flags |= _O_BINARY;
#endif
        fd_ = file_internal::open_utf8(path, open_flags);
        if (fd_ < 0) {
            return E_FILE_OPEN_ERR;
        }
        own_fd_ = true;
#ifdef _WIN32
        struct __stat64 st;
        if (_fstat64(fd_, &st) < 0) {
            close();
            return E_FILE_STAT_ERR;
        }
        file_size_ = st.st_size;
#else
        struct stat st;
        if (fstat(fd_, &st) < 0) {
            close();
            return E_FILE_STAT_ERR;
        }
        file_size_ = st.st_size;
#endif
        return E_OK;
    }

    void close() {
        if (own_fd_ && fd_ >= 0) {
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
        if (n < 0) {
            return E_FILE_READ_ERR;
        }
        read_len = static_cast<int32_t>(n);
        return E_OK;
    }
};

#ifdef _WIN32
ssize_t pread(int fd, void* buf, size_t count, uint64_t offset) {
    DWORD read_bytes = 0;
    OVERLAPPED ov = {};
    ov.OffsetHigh = (DWORD)((offset >> 32) & 0xFFFFFFFF);
    ov.Offset = (DWORD)(offset & 0xFFFFFFFF);
    HANDLE h = (HANDLE)_get_osfhandle(fd);
    if (!ReadFile(h, buf, (DWORD)count, &read_bytes, &ov)) {
        if (GetLastError() != ERROR_HANDLE_EOF) {
            return -1;
        }
    }
    return (ssize_t)read_bytes;
}
#endif

/**
 * Parse chunk header at chunk_start and compute total chunk size (header +
 * data). Does not read full chunk data; used to advance scan position.
 */
static int parse_chunk_header_and_skip(SelfCheckReader& reader,
                                       int64_t chunk_start,
                                       int64_t& bytes_consumed,
                                       ChunkHeader& header) {
    int32_t buf_size = BUF_SIZE;
    ChunkReadAheadBuffer buf(
        static_cast<char*>(mem_alloc(buf_size, MOD_CHUNK_READER)));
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
    std::vector<int64_t>* out_time_batch = nullptr, bool strict = false) {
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
            if (comp > bs.remaining_size()) {
                ph.reset();
                return common::E_TSFILE_CORRUPTED;
            }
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
        // Malformed/incomplete page in this chunk is treated as corrupted
        // data, matching the pre-existing recovery behavior.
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
        Decoder* time_decoder = DecoderFactory::alloc_time_decoder();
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
            if (time_decoder->read_int64(t, time_in) != common::E_OK) {
                if (strict) {
                    DecoderFactory::free(time_decoder);
                    compressor->after_uncompress(uncompressed_buf);
                    CompressorFactory::free(compressor);
                    return common::E_TSFILE_CORRUPTED;
                }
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
        return E_OK;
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
            return strict ? common::E_TSFILE_CORRUPTED : E_OK;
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
            return strict ? common::E_TSFILE_CORRUPTED : E_OK;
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
                if (strict) {
                    DecoderFactory::free(time_decoder);
                    compressor->after_uncompress(uncompressed_buf);
                    CompressorFactory::free(compressor);
                    return common::E_TSFILE_CORRUPTED;
                }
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
    // In strict (append) mode the page must decode completely: a truncated
    // page (e.g. a PLAIN FLOAT page cut short) must be rejected, not
    // silently recorded with fewer values than its timestamps promise.
    if (strict) {
        bool incomplete = false;
        for (size_t row = idx; row < num_times; row++) {
            if (bitmap_is_valid(row)) {
                incomplete = true;
                break;
            }
        }
        if (incomplete) {
            DecoderFactory::free(value_decoder);
            compressor->after_uncompress(uncompressed_buf);
            CompressorFactory::free(compressor);
            return common::E_TSFILE_CORRUPTED;
        }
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
      can_write_(false),
      append_on_complete_(false) {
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

int RestorableTsFileIOWriter::open_write_file(const std::string& file_path) {
    file_path_ = file_path;
    append_on_complete_ = false;
    write_file_ = new WriteFile();
    write_file_owned_ = true;

    // O_RDWR|O_CREAT without O_TRUNC: preserve existing file content
#ifdef _WIN32
    const int flags = O_RDWR | O_CREAT | O_BINARY;
#else
    const int flags = O_RDWR | O_CREAT;
#endif
    const mode_t mode = 0644;

    return write_file_->create(file_path_, flags, mode);
}

int RestorableTsFileIOWriter::open(const std::string& file_path,
                                   bool truncate_corrupted) {
    if (write_file_ != nullptr) {
        return E_ALREADY_EXIST;
    }

    int ret = open_write_file(file_path);
    if (ret != E_OK) {
        close();
        return ret;
    }

    ret = self_check(truncate_corrupted, kSalvage);
    if (ret != E_OK) {
        close();
        return ret;
    }

    return E_OK;
}

int RestorableTsFileIOWriter::open_for_append(const std::string& file_path) {
    if (write_file_ != nullptr) {
        return E_ALREADY_EXIST;
    }

    int ret = open_write_file(file_path);
    if (ret != E_OK) {
        close();
        return ret;
    }

    // A file that never got a footer has to go through the salvage path to
    // become writable at all, so trimming an unreadable tail is not optional
    // here even though the caller asked to append.
    ret = self_check(true, kAppend);
    if (ret != E_OK) {
        close();
        return ret;
    }

    return E_OK;
}

int RestorableTsFileIOWriter::adopt_recovered_file(
    int64_t truncate_to, bool salvage_happened,
    const std::vector<ChunkGroupMeta*>& recovered_cgm_list) {
    // truncate_to is -1 when the caller decided the file's length already is
    // right: recovery without truncation, or nothing to remove.
    if (truncate_to >= 0) {
        int ret = write_file_->truncate(truncate_to);
        if (ret != E_OK) {
            return ret;
        }
    }

    if (write_file_->seek_to_end() != E_OK) {
        return E_FILE_READ_ERR;
    }

    // Only now is the file really writable, and only now is it known whether
    // anything was lost: a caller that reads has_crashed() to decide whether it
    // needs to look for missing data must not be told a clean append crashed.
    crashed_ = salvage_happened;
    can_write_ = true;

    int ret = init(write_file_);
    if (ret != E_OK) {
        return ret;
    }
    // Merge recovered properties without losing the timestamp policy
    // init() just recorded from the active config (Java selfCheck merge).
    for (const auto& property : recovered_properties_) {
        tsfile_properties_.emplace(property.first, property.second);
    }

    // --- Restore write_stream_ logical position from existing file size ---
    const int64_t restored_size = write_file_->get_position();
    if (restored_size > 0) {
        ret = restore_recovered_file_position(restored_size);
        if (ret != E_OK) {
            return ret;
        }
    }

    // Attach recovered ChunkGroupMeta entries to the base writer.  These
    // live in self_check_arena_ and are *not* tracked in
    // appended_chunk_group_metas_ — base destroy() leaves them alone, and
    // close() resets their device_id_ refs before tearing down the arena.
    for (ChunkGroupMeta* cgm : recovered_cgm_list) {
        push_chunk_group_meta(cgm);
    }

    return E_OK;
}

int RestorableTsFileIOWriter::self_check(bool truncate_corrupted,
                                         CheckMode mode) {
    // A reused instance must not carry the previous file's properties.
    recovered_properties_.clear();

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
    if (ret != E_OK || read_len != HEADER_LEN) {
        reader.close();
        truncated_size_ = TSFILE_CHECK_INCOMPATIBLE;
        return E_TSFILE_CORRUPTED;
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
        if (ret == E_OK && read_len == MAGIC_STRING_TSFILE_LEN &&
            memcmp(tail_buf, MAGIC_STRING_TSFILE, MAGIC_STRING_TSFILE_LEN) ==
                0) {
            is_complete = true;
        }
    }

    // The scan walks the chunk region. For a file that was written but never
    // closed that region ends at the end of the file; for a closed file being
    // opened for append it ends where its metadata tail begins, so that the
    // scan never reads metadata bytes as if they were chunks.
    int64_t scan_limit = file_size;
    int64_t metadata_start = -1;
    // True when the file carries a footer and the caller asked to append, so
    // the footer's metadata body is what gets discarded below.
    bool trim_tail = false;

    // --- File is complete ---
    if (is_complete) {
        if (mode == kSalvage) {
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

        // Appending: the cut goes at the separator byte the writer put down
        // ahead of the metadata tail. Its offset is not derivable from the
        // footer's length field, because the timeseries index entries written
        // between the separator and the metadata body are not counted by that
        // length — the separator's position is only recorded as
        // TsFileMeta::meta_offset_ inside the body itself, so the body is read
        // back to get it. Deserializing the body doubles as the check that
        // this footer really is one this class can append behind.
        const int64_t tail_len = MAGIC_STRING_TSFILE_LEN + 4;  // magic + i32
        char size_buf[4];
        ret = reader.read(file_size - tail_len, size_buf, 4, read_len);
        if (ret != E_OK || read_len != 4) {
            reader.close();
            truncated_size_ = TSFILE_CHECK_INCOMPATIBLE;
            return E_TSFILE_CORRUPTED;
        }
        const uint32_t meta_size =
            common::SerializationUtil::read_ui32(size_buf);
        const int64_t meta_body_start =
            static_cast<int64_t>(file_size) - tail_len - meta_size;
        if (meta_size == 0 || meta_body_start < HEADER_LEN) {
            reader.close();
            truncated_size_ = TSFILE_CHECK_INCOMPATIBLE;
            return E_TSFILE_CORRUPTED;
        }
        std::vector<char> meta_body(static_cast<size_t>(meta_size));
        ret = reader.read(meta_body_start, meta_body.data(),
                          static_cast<int32_t>(meta_size), read_len);
        if (ret != E_OK || read_len != static_cast<int32_t>(meta_size)) {
            reader.close();
            truncated_size_ = TSFILE_CHECK_INCOMPATIBLE;
            return E_TSFILE_CORRUPTED;
        }
        TsFileMeta tsfile_meta(&self_check_arena_);
        common::ByteStream meta_body_stream;
        meta_body_stream.wrap_from(meta_body.data(),
                                   static_cast<int32_t>(meta_size));
        if (tsfile_meta.deserialize_from(meta_body_stream) != E_OK ||
            tsfile_meta.meta_offset_ < HEADER_LEN ||
            tsfile_meta.meta_offset_ >= meta_body_start) {
            reader.close();
            truncated_size_ = TSFILE_CHECK_INCOMPATIBLE;
            return E_TSFILE_CORRUPTED;
        }
        // Encrypted chunks cannot be validated by scanning plaintext page
        // statistics, and closing would rewrite the footer with this
        // writer's unencrypted defaults. Refuse before any truncation.
        const auto encrypt_level_it =
            tsfile_meta.tsfile_properties_.find("encryptLevel");
        if (encrypt_level_it != tsfile_meta.tsfile_properties_.end() &&
            (encrypt_level_it->second.is_null ||
             encrypt_level_it->second.value.size() != 1 ||
             encrypt_level_it->second.value[0] != '0')) {
            reader.close();
            truncated_size_ = TSFILE_CHECK_INCOMPATIBLE;
            return E_TSFILE_CORRUPTED;
        }
        metadata_start = tsfile_meta.meta_offset_;
        recovered_properties_ = tsfile_meta.tsfile_properties_;
        // Preserve the footers table schemas (names and TAG/FIELD
        // categories) so appended rows keep the original schema instead
        // of the synthesized __levelN names (#923).
        recovered_schemas_ = tsfile_meta.table_schemas_;
        schema_seeded_from_footer_ = true;
        // The footer offset and the exact-consumption scan below are the
        // validity checks; no particular byte at the cut is required (#923).
        scan_limit = metadata_start;
        trim_tail = true;
    }

    // --- Recovery path: scan from header to find last valid truncation point
    // ---
    int64_t truncated = HEADER_LEN;
    int64_t pos = HEADER_LEN;
    std::vector<char> buf(BUF_SIZE);

    // Recover schema and chunk group meta (aligned with Java selfCheck).
    // cur_group_time_batch: timestamps decoded from time chunk, used by aligned
    // value chunks.
    std::shared_ptr<IDeviceID> cur_device_id;
    ChunkGroupMeta* cur_cgm = nullptr;
    std::vector<ChunkGroupMeta*> recovered_cgm_list;
    std::vector<int64_t> cur_group_time_batch;
    // The writer keeps one ChunkGroupMeta per device and appends every chunk
    // of that device to it, so several chunk-group sections in the file can
    // belong to the same recovered meta. Merge them by device identity;
    // otherwise a later append reuses the first meta while the other metas
    // stay after it in the footer, which scrambles the chunk order.
    std::map<std::shared_ptr<IDeviceID>, ChunkGroupMeta*, IDeviceIDComparator>
        recovered_cgm_by_device;

    auto flush_chunk_group = [this, &cur_device_id, &cur_cgm]() {
        if (cur_cgm != nullptr && cur_device_id != nullptr) {
            get_schema()->update_table_schema(cur_cgm);
            cur_cgm = nullptr;
        }
    };

    while (pos < scan_limit) {
        unsigned char marker;
        ret = reader.read(pos, reinterpret_cast<char*>(&marker), 1, read_len);
        if (ret != E_OK || read_len != 1) {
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
            cur_group_time_batch.clear();
            int seg_len = 0;
            ret = reader.read(pos, buf.data(), BUF_SIZE, read_len);
            if (ret != E_OK || read_len < 1) {
                break;
            }
            ByteStream bs;
            bs.wrap_from(buf.data(), read_len);
            cur_device_id = std::make_shared<StringArrayDeviceID>("init");
            ret = cur_device_id->deserialize(bs);
            if (ret != E_OK) {
                break;
            }
            seg_len = bs.read_pos();
            pos += seg_len;
            auto recovered_it = recovered_cgm_by_device.find(cur_device_id);
            if (recovered_it != recovered_cgm_by_device.end()) {
                cur_cgm = recovered_it->second;
                cur_device_id = cur_cgm->device_id_;
                continue;
            }
            cur_cgm = new (self_check_arena_.alloc(sizeof(ChunkGroupMeta)))
                ChunkGroupMeta(&self_check_arena_);
            cur_cgm->init(cur_device_id);
            recovered_cgm_by_device.emplace(cur_device_id, cur_cgm);
            recovered_cgm_list.push_back(cur_cgm);
            self_check_recovered_cgm_.push_back(cur_cgm);
            continue;
        }

        if (marker == static_cast<unsigned char>(OPERATION_INDEX_RANGE)) {
            truncated = pos - 1;
            flush_chunk_group();
            cur_device_id.reset();
            if (pos + 2 * 8 > scan_limit) {
                break;
            }
            char range_buf[16];
            ret = reader.read(pos, range_buf, 16, read_len);
            if (ret != E_OK || read_len != 16) {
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
            int64_t chunk_start = pos - 1;
            int64_t consumed = 0;
            ChunkHeader chdr;
            ret = parse_chunk_header_and_skip(reader, chunk_start, consumed,
                                              chdr);
            if (ret != E_OK) {
                break;
            }
            pos = chunk_start + consumed;
            truncated = pos;
            if (cur_cgm != nullptr) {
                void* cm_buf = self_check_arena_.alloc(sizeof(ChunkMeta));
                if (IS_NULL(cm_buf)) {
                    ret = common::E_OOM;
                    break;
                }
                auto* cm = new (cm_buf) ChunkMeta();
                common::String mname;
                mname.dup_from(chdr.measurement_name_, self_check_arena_);
                Statistic* stat = StatisticFactory::alloc_statistic_with_pa(
                    static_cast<common::TSDataType>(chdr.data_type_),
                    &self_check_arena_);
                if (IS_NULL(stat)) {
                    ret = common::E_OOM;
                    break;
                }
                stat->reset();
                if (chdr.data_size_ > 0) {
                    const int32_t header_len = chdr.serialized_size_;
                    if (header_len > 0 &&
                        chunk_start + consumed <= scan_limit) {
                        std::vector<char> chunk_data(chdr.data_size_);
                        int32_t read_len = 0;
                        ret = reader.read(chunk_start + header_len,
                                          chunk_data.data(), chdr.data_size_,
                                          read_len);
                        if (ret == E_OK && read_len == chdr.data_size_) {
                            ret = recover_chunk_statistic(
                                chdr, chunk_data.data(), chdr.data_size_, stat,
                                &self_check_arena_, &cur_group_time_batch,
                                &cur_group_time_batch, trim_tail);
                        }
                        if (ret != E_OK) {
                            break;
                        }
                    } else if (mode == kAppend) {
                        // Salvage is content to record a chunk it cannot decode
                        // and leave its statistics empty. Appending is not:
                        // those statistics are what the footer this call
                        // regenerates will claim the file holds.
                        ret = E_TSFILE_CORRUPTED;
                        break;
                    }
                }
                cm->init(mname,
                         static_cast<common::TSDataType>(chdr.data_type_),
                         chunk_start, stat, 0,
                         static_cast<common::TSEncoding>(chdr.encoding_type_),
                         static_cast<common::CompressionType>(
                             chdr.compression_type_),
                         self_check_arena_);
                cur_cgm->push(cm);
                if (cur_device_id != nullptr &&
                    (static_cast<unsigned char>(chdr.chunk_type_) &
                     kTimeChunkTypeMask) != 0) {
                    // For aligned series, a time chunk implies this device
                    // uses aligned layout. Record it so recovered writer state
                    // can keep alignment behavior consistent.
                    aligned_devices_.insert(cur_device_id);
                }
            }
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
        // The arena does not run the unfinished group's destructor.
        if (cur_cgm != nullptr) {
            cur_cgm->device_id_.reset();
        }
        truncated_size_ = TSFILE_CHECK_INCOMPATIBLE;
        reader.close();
        return ret;
    }

    flush_chunk_group();
    // Seed recovered schemas from the footer before finalizing, so the
    // scan-built schemas inherit the original table/column names and
    // TAG categories instead of synthesized __levelN columns (#923).
    if (schema_seeded_from_footer_) {
        for (auto& entry : recovered_schemas_) {
            // Footer schemas are final as written: keep finalize from
            // synthesizing __levelN TAG columns into them.
            entry.second->mark_finalized();
            get_schema()->register_table_schema(entry.second);
        }
    }
    get_schema()->finalize_table_schemas();
    reader.close();

    if (trim_tail && ret == E_OK && truncated == metadata_start) {
        // The scan consumed everything up to the footer this class can append
        // behind. Drop only the metadata tail; the chunks are known-good.
        truncated_size_ = static_cast<int64_t>(file_size) - metadata_start;
        append_on_complete_ = true;
        return adopt_recovered_file(metadata_start, false, recovered_cgm_list);
    }
    // The file looked complete, but its chunk region was damaged (truncated or
    // corrupted data). That is the same salvage situation as any other damaged
    // tail: keep the readable prefix, cut where the scan stopped, and report
    // has_crashed() so callers know data was lost. The scan ran with
    // trim_tail=true, so statistics were validated strictly; a chunk it could
    // not decode never reached recovered_cgm_list.
    // Fall through to salvage below.

    truncated_size_ = truncated;

    // --- Optionally truncate file to last valid offset ---
    const bool do_truncate =
        truncate_corrupted && truncated < static_cast<int64_t>(file_size);
    return adopt_recovered_file(do_truncate ? truncated : -1, true,
                                recovered_cgm_list);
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
