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
#ifndef COMPRESS_LZ4_COMPRESSOR_H
#define COMPRESS_LZ4_COMPRESSOR_H

#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "common/allocator/byte_stream.h"
#include "common/logger/elog.h"
#include "compressor.h"
#include "lz4.h"
#include "utils/errno_define.h"
#include "utils/util_define.h"

#define UNCOMPRESSED_TIME 5

namespace storage {

class LZ4Compressor : public Compressor {
   public:
    LZ4Compressor()
        : compressed_buf_(nullptr),
          uncompressed_buf_(nullptr),
          uncompressed_buf_capacity_(0){};
    ~LZ4Compressor() { LZ4Compressor::destroy(); }
    // Owns the reused decompression buffer; a copy would double-free it.
    LZ4Compressor(const LZ4Compressor&) = delete;
    LZ4Compressor& operator=(const LZ4Compressor&) = delete;
    // @for_compress
    //  true  - for compression
    //  false - for uncompression
    int reset(bool for_compress) OVERRIDE;
    void destroy() OVERRIDE;
    int compress(char* uncompressed_buf, uint32_t uncompressed_buf_len,
                 char*& compressed_buf, uint32_t& compressed_buf_len) OVERRIDE;
    void after_compress(char* compressed_buf) OVERRIDE;
    int uncompress(char* compressed_buf, uint32_t compressed_buf_len,
                   char*& uncompressed_buf,
                   uint32_t& uncompressed_buf_len) OVERRIDE;
    void after_uncompress(char* uncompressed_buf) OVERRIDE;

   private:
    char* compressed_buf_;
    // Reused across uncompress() calls; owned by this compressor and freed in
    // destroy(). uncompressed_buf_capacity_ tracks its allocated size.
    char* uncompressed_buf_;
    uint32_t uncompressed_buf_capacity_;

    int uncompress(char* compressed_buf, uint32_t compressed_buf_len,
                   char*& uncompressed_buf, uint32_t& uncompressed_buf_len,
                   float ratio);
};

}  // end namespace storage
#endif  // COMPRESS_LZ4_COMPRESSOR_H
