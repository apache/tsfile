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

#ifndef COMPRESS_COMPRESSOR_FACTORY_H
#define COMPRESS_COMPRESSOR_FACTORY_H

#include "common/allocator/alloc_base.h"
#include "common/db_common.h"
#include "uncompressed_compressor.h"

#ifdef ENABLE_SNAPPY
#include "snappy_compressor.h"
#endif

#ifdef ENABLE_GZIP
#include "gzip_compressor.h"
#endif

#ifdef ENABLE_LZOKAY
#include "lzo_compressor.h"
#endif

#ifdef ENABLE_LZ4
#include "lz4_compressor.h"
#endif

#ifdef ENABLE_ZSTD
#include "zstd_compressor.h"
#endif

#ifdef ENABLE_LZMA2
#include "lzma2_compressor.h"
#endif

namespace storage {

class CompressorFactory {
    template <typename T>
    static int create(Compressor*& compressor) {
        return common::alloc_object<T>(common::MOD_COMPRESSOR_OBJ, compressor);
    }

   public:
    static int alloc_compressor(common::CompressionType type,
                                Compressor*& compressor) {
        compressor = nullptr;
        switch (type) {
            case common::UNCOMPRESSED:
                return create<UncompressedCompressor>(compressor);
#ifdef ENABLE_SNAPPY
            case common::SNAPPY:
                return create<SnappyCompressor>(compressor);
#endif
#ifdef ENABLE_GZIP
            case common::GZIP:
                return create<GZIPCompressor>(compressor);
#endif
#ifdef ENABLE_LZOKAY
            case common::LZO:
                return create<LZOCompressor>(compressor);
#endif
#ifdef ENABLE_LZ4
            case common::LZ4:
                return create<LZ4Compressor>(compressor);
#endif
#ifdef ENABLE_ZSTD
            case common::ZSTD:
                return create<ZstdCompressor>(compressor);
#endif
#ifdef ENABLE_LZMA2
            case common::LZMA2:
                return create<LZMA2Compressor>(compressor);
#endif
            default:
                // Known compression types may be disabled at build time.
                return type <= common::LZMA2 ? common::E_NOT_SUPPORT
                                             : common::E_INVALID_ARG;
        }
    }

    // Compressors are placement-new'd into mem_alloc() storage, so freeing
    // that storage alone skips ~Compressor().  Any resource a compressor
    // retains outside its own object (e.g. LZ4's reused decompression
    // buffer) would leak; run the (virtual) destructor first.
    static void free(Compressor* c) {
        if (c == nullptr) {
            return;
        }
        c->~Compressor();
        common::mem_free(c);
    }
};

}  // end namespace storage

#endif  // COMPRESS_COMPRESSOR_FACTORY_H
