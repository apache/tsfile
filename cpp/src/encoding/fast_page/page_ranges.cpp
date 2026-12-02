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

// Page-level predictive formats. Cache only block boundaries and a mode tag.
// A value dictionary is fetched from the file on every hit to a dictionary
// page.
#include "page_ranges.hpp"

#include <unistd.h>

#include <cerrno>
#include <cstdio>
#include <memory>

#include "fast_page.hpp"

namespace tsfile::sampling {
using Bytes = page_fast::Bytes;
static void require(bool ok, const char *message) {
    if (!ok) throw std::runtime_error(message);
}
template <class T>
static T load(const void *p) {
    T v;
    std::memcpy(&v, p, sizeof(v));
    return v;
}
static void fetch(int fd, int64_t pos, size_t n, Bytes &data, Counts &counts) {
    data.resize(n);
    size_t done = 0;
    while (done < n) {
        auto got = pread(fd, data.data() + done, n - done, pos + done);
        if (got < 0 && errno == EINTR) continue;
        require(got > 0, "incomplete pread");
        done += got;
        counts.bytes += got;
        counts.calls++;
    }
}

namespace page_ranges {
#ifndef PREDICTIVE_BLOCK_WIDTH
#define PREDICTIVE_BLOCK_WIDTH 1024
#endif
constexpr int width = PREDICTIVE_BLOCK_WIDTH;
static_assert(width >= 128 && width <= 4096 && 4096 % width == 0);
struct Header {
    uint16_t offsets[4096 / width + 1];
    uint16_t extra;
    uint8_t mode;
    int table_pos() const { return 3 + extra; }
    int table_bytes(int blocks) const { return 2 * (blocks + 1); }
};
struct Context {
    std::vector<Header> pages;
};

void read_into(int fd, int64_t from, uint8_t *dest, size_t length, Counts &io) {
    while (length) {
        auto n = pread(fd, dest, length, from);
        if (n < 0 && errno == EINTR) continue;
        require(n > 0, "incomplete predictive page");
        from += n;
        dest += n;
        length -= n;
        io.bytes += n;
        ++io.calls;
    }
}

template <class View>
void restore(const View &view, int n, const Piece *pieces, int start, int stop,
             bool decode_all, std::vector<uint32_t> &decoded, float *out) {
    unsigned mask = 0;
    for (int i = start; i < stop; ++i)
        for (int b = pieces[i].first / width; b <= (pieces[i].end - 1) / width;
             ++b)
            mask |= 1u << b;
    if (decode_all) mask = UINT32_MAX >> (32 - (n + width - 1) / width);
    decoded.resize(n);
    for (int b = 0; mask; ++b, mask >>= 1)
        if (mask & 1)
            view.decode_block(
                b, std::span(decoded).subspan(b * width,
                                              std::min(width, n - b * width)));
    for (int i = start; i < stop; ++i) {
        const auto &p = pieces[i];
        std::memcpy(out + p.dest, decoded.data() + p.first,
                    4 * (p.end - p.first));
    }
}
}  // namespace page_ranges

extern "C" void *open_predictive_directory(int fd, int pages,
                                           const Entry *entries,
                                           const int *lengths, size_t *memory) {
    using namespace page_ranges;
    try {
        require(pages > 0, "bad predictive catalog");
        auto ctx = std::make_unique<Context>();
        ctx->pages.resize(pages);
        Counts io;
        Bytes tmp;
        for (int p = 0; p < pages; ++p) {
            int n = lengths[p], blocks = (n + width - 1) / width,
                bitmap = 4 + (n + 7) / 8;
            require(n > 0 && n <= 4096 && entries[p].bytes >= bitmap + 5,
                    "bad predictive length");
            fetch(fd, entries[p].offset, bitmap + 5, tmp, io);
            require(
                __builtin_bswap32(load<uint32_t>(tmp.data())) == unsigned(n),
                "row count mismatch");
            for (int r = 0; r < n; ++r)
                require(tmp[4 + r / 8] & (0x80u >> (r % 8)), "nullable page");
            Header &h = ctx->pages[p];
            const uint8_t *body = tmp.data() + bitmap;
            h.mode = body[0];
            require(h.mode == 1 || h.mode == 2, "unknown predictive format");
            h.extra = load<uint16_t>(body + 1);
            if (h.mode == 1) require(h.extra == 0, "coordinates header");
            if (h.mode == 2) require(h.extra >= 3, "empty codebook");
            int table = h.table_pos(), tbytes = h.table_bytes(blocks),
                base = bitmap + table + tbytes;
            require(base < entries[p].bytes, "directory outside page");
            fetch(fd, entries[p].offset + bitmap + table, tbytes, tmp, io);
            for (int b = 0; b <= blocks; ++b) {
                uint32_t off = load<uint16_t>(tmp.data() + 2 * b);
                require(off <= UINT16_MAX &&
                            (b ? off > h.offsets[b - 1] : off == 0),
                        "invalid block offset");
                h.offsets[b] = uint16_t(off);
            }
            require(base + h.offsets[blocks] == entries[p].bytes,
                    "inconsistent page extent");
        }
        *memory = sizeof(Context) + ctx->pages.capacity() * sizeof(Header);
        return ctx.release();
    } catch (const std::exception &e) {
        std::fprintf(stderr, "%s\n", e.what());
        return nullptr;
    }
}

extern "C" int read_predictive_ranges(void *context, int fd,
                                      const Entry *entries, const int *lengths,
                                      Piece *pieces, int count, float *out,
                                      int output_words, int policy,
                                      Counts *stats) {
    using namespace page_ranges;
    try {
        require(policy >= 0 && policy <= 2 && count > 0 && output_words > 0,
                "invalid batch or policy");
        const auto &ctx = *static_cast<const Context *>(context);
        for (int i = 0; i < count; ++i) {
            const auto &p = pieces[i];
            require(p.page >= 0 && size_t(p.page) < ctx.pages.size() &&
                        p.first >= 0 && p.end > p.first &&
                        p.end <= lengths[p.page] && p.dest >= 0 &&
                        p.end - p.first <= output_words &&
                        p.dest <= output_words - (p.end - p.first),
                    "invalid piece");
        }
        std::sort(pieces, pieces + count, [&](const Piece &a, const Piece &b) {
            return a.page != b.page
                       ? entries[a.page].offset < entries[b.page].offset
                       : a.first < b.first;
        });
        Bytes body;
        std::vector<uint32_t> decoded;
        Counts io;
        for (int i = 0; i < count;) {
            int p = pieces[i].page, stop = i + 1, last = pieces[i].end;
            while (stop < count && pieces[stop].page == p) {
                last = std::max(last, pieces[stop].end);
                ++stop;
            }
            int n = lengths[p], bitmap = 4 + (n + 7) / 8,
                blocks = (n + width - 1) / width;
            const auto &h = ctx.pages[p];
            int table = h.table_pos(), payload = table + h.table_bytes(blocks);
            body.resize(entries[p].bytes - bitmap);
            body[0] = h.mode;
            std::memcpy(body.data() + 1, &h.extra, 2);
            for (int b = 0; b <= blocks; ++b) {
                std::memcpy(body.data() + table + 2 * b, &h.offsets[b], 2);
            }
            // One contiguous read. On dictionary pages it also brings the
            // shared table.
            int begin =
                h.mode == 2 ? 3 : payload + h.offsets[pieces[i].first / width];
            int end = payload + h.offsets[(last + width - 1) / width];
            if (policy != 2) {
                begin = h.mode == 2 ? 3 : payload;
                end = payload + h.offsets[blocks];
            }
            read_into(fd, entries[p].offset + bitmap + begin,
                      body.data() + begin, end - begin, io);
            restore(page_fast::PageView(body, n, width), n, pieces, i, stop,
                    policy == 0, decoded, out);
            i = stop;
        }
        *stats = io;
        return 0;
    } catch (const std::exception &e) {
        std::fprintf(stderr, "%s\n", e.what());
        return -1;
    }
}
extern "C" void close_predictive_directory(void *p) {
    delete static_cast<page_ranges::Context *>(p);
}

extern "C" int predictive_block_width() { return page_ranges::width; }

}  // namespace tsfile::sampling
