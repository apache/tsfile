/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

#pragma once
#include <cstddef>
#include <cstdint>

namespace tsfile::sampling {
struct Entry {
    int64_t offset;
    int32_t bytes, unpacked;
};
struct Piece {
    int32_t page, first, end, dest;
};
struct Counts {
    int64_t bytes = 0, calls = 0;
};

// Entries and row counts describe the same non-null FLOAT pages for both calls.
// Each piece copies [first, end) to dest in the output. Reads reorder pieces in
// place. Policy 0 reads and decodes the full page, 1 reads the full page and
// decodes hit blocks, and 2 reads the range needed for the hit blocks.
extern "C" {
void *open_predictive_directory(int fd, int pages, const Entry *entries,
                                const int *lengths, size_t *memory);
int read_predictive_ranges(void *context, int fd, const Entry *entries,
                           const int *lengths, Piece *pieces, int count,
                           float *out, int output_words, int policy,
                           Counts *stats);
void close_predictive_directory(void *context);
int predictive_block_width();
}
}  // namespace tsfile::sampling
