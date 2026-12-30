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

#ifndef TSFILE_READER_CHUNK_CODEC_H
#define TSFILE_READER_CHUNK_CODEC_H

#include "reader/read_chunk_header.h"

namespace storage {
class RandomAccessReadFile;
class Decoder;
class Compressor;

// Load a physical header and reuse only compatible reader instances.
// ChunkHeader::reset preserves the three codec fields across chunks.
int read_chunk_with_codecs(RandomAccessReadFile* file, int64_t offset,
                           ChunkHeader& header, ChunkReadAheadBuffer& buffer,
                           int32_t& capacity, int32_t& length,
                           Decoder*& decoder, Compressor*& compressor,
                           bool time = false);
}  // namespace storage
#endif  // TSFILE_READER_CHUNK_CODEC_H
