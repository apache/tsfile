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

#include "reader/chunk_codec.h"

#include "compress/compressor_factory.h"
#include "encoding/decoder_factory.h"
#include "file/random_access_read_file.h"

namespace storage {

int read_chunk_with_codecs(RandomAccessReadFile* file, int64_t offset,
                           ChunkHeader& header, ChunkReadAheadBuffer& buffer,
                           int32_t& capacity, int32_t& length,
                           Decoder*& decoder, Compressor*& compressor,
                           bool time) {
    // A failed read must not overwrite the identity of the cached instances.
    // In particular a partial header may already have decoded its data type.
    const auto old_encoding = header.encoding_type_;
    const auto old_type = header.data_type_;
    const auto old_compression = header.compression_type_;
    int ret = read_chunk_header(file, offset, header, buffer, capacity, length);
    if (ret != common::E_OK) {
        header.encoding_type_ = old_encoding;
        header.data_type_ = old_type;
        header.compression_type_ = old_compression;
        return ret;
    }
    // reset() released any borrowed decompression buffer before this read.
    const auto encoding = header.encoding_type_;
    const auto type = header.data_type_;
    const auto compression = header.compression_type_;
    if (encoding != old_encoding || type != old_type) {
        DecoderFactory::free(decoder);
        decoder = nullptr;
    }
    if (compression != old_compression) {
        CompressorFactory::free(compressor);
        compressor = nullptr;
    }
    if (encoding >= common::ENCODING_COUNT || compression > common::LZMA2) {
        return common::E_TSFILE_CORRUPTED;
    }
    if (decoder) {
        decoder->reset();
    } else {
        ret =
            time ? DecoderFactory::alloc_time_decoder(encoding, decoder)
                 : DecoderFactory::alloc_value_decoder(encoding, type, decoder);
        if (ret != common::E_OK) return ret;
    }
    if (compressor) return compressor->reset(false);
    return CompressorFactory::alloc_compressor(compression, compressor);
}

}  // namespace storage
