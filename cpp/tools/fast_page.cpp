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

#include "fast_page.hpp"

#include <charconv>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <string_view>

namespace fs = std::filesystem;
using page_fast::Ablation;
using page_fast::Bytes;
using page_fast::Mode;
using page_fast::View;

struct FileInput {
    std::ifstream in;
    size_t size;

    explicit FileInput(const fs::path &path)
        : in(path, std::ios::binary), size(fs::file_size(path)) {
        if (!in) throw std::runtime_error("Cannot open input");
    }
    void read_at(size_t offset, void *dst, size_t count) {
        if (offset > size || count > size - offset)
            throw std::runtime_error("Truncated input");
        in.seekg(static_cast<std::streamoff>(offset));
        if (!in.read(static_cast<char *>(dst),
                     static_cast<std::streamsize>(count)))
            throw std::runtime_error("Read failed");
    }
};

void write_file(const fs::path &path, const void *data, size_t bytes) {
    std::ofstream out(path, std::ios::binary);
    if (!out.write(static_cast<const char *>(data),
                   static_cast<std::streamsize>(bytes)) ||
        !out.flush())
        throw std::runtime_error("Write failed");
}

unsigned number(std::string_view text) {
    unsigned value = 0;
    const char *last = text.data() + text.size();
    const auto parsed = std::from_chars(text.data(), last, value);
    if (parsed.ec != std::errc{} || parsed.ptr != last)
        throw std::runtime_error("Invalid integer");
    return value;
}

Ablation ablation(std::string_view name) {
    if (name == "full") return Ablation::full;
    if (name == "no-dictionary") return Ablation::no_dictionary;
    if (name == "no-coordinates") return Ablation::no_coordinates;
    if (name == "no-integer-deltas") return Ablation::no_integer_deltas;
    if (name == "no-integer-zstd") return Ablation::no_integer_zstd;
    throw std::runtime_error("Unknown encoder configuration");
}

// The eight-byte standalone envelope provides row count and block width.
// Bytes following it are the encoder's unchanged value-page body.
void encode(const fs::path &input, const fs::path &output, unsigned width,
            Ablation config) {
    FileInput source(input);
    if (!source.size || source.size % 4 || source.size > 4096 * 4 || !width ||
        width > 4096)
        throw std::runtime_error(
            "Expected 1 to 4096 binary32 words and a width in [1,4096]");
    std::vector<uint32_t> words(source.size / 4);
    source.read_at(0, words.data(), source.size);
    Bytes body = page_fast::encode(words, width, config);
    Bytes file{'F', 'P', 'P', '1'};
    page_fast::put(file, static_cast<uint16_t>(words.size()));
    page_fast::put(file, static_cast<uint16_t>(width));
    page_fast::append(file, body.data(), body.size());
    write_file(output, file.data(), file.size());
    std::cout << "rows=" << words.size() << " raw_bytes=" << source.size
              << " body_bytes=" << body.size() << " mode="
              << (body[0] == static_cast<uint8_t>(Mode::dictionary)
                      ? "dictionary"
                      : "coordinates")
              << '\n';
}

enum class Policy { full_all, full_hit, range_hit };
Policy policy(std::string_view name) {
    if (name == "full-all") return Policy::full_all;
    if (name == "full-hit") return Policy::full_hit;
    if (name == "range-hit") return Policy::range_hit;
    throw std::runtime_error("Unknown read policy");
}

void sample(const fs::path &input, const fs::path &output, unsigned start,
            unsigned count, Policy which) {
    FileInput file(input);
    std::array<uint8_t, 11> header{};
    file.read_at(0, header.data(), header.size());
    if (std::memcmp(header.data(), "FPP1", 4))
        throw std::runtime_error("Invalid signature");
    const size_t rows = page_fast::read<uint16_t>(header, 4),
                 width = page_fast::read<uint16_t>(header, 6);
    if (!rows || rows > 4096 || !width || width > 4096 || start >= rows ||
        !count || count > rows - start)
        throw std::runtime_error(
            "Invalid page dimensions or out-of-range window");
    const bool is_dict = header[8] == static_cast<uint8_t>(Mode::dictionary);
    const size_t extra = page_fast::read<uint16_t>(header, 9);
    if ((is_dict && extra < 3) ||
        (!is_dict &&
         (header[8] != static_cast<uint8_t>(Mode::coordinates) || extra)))
        throw std::runtime_error("Invalid page header");
    const size_t blocks = (rows + width - 1) / width, directory = 3 + extra,
                 payload = directory + 2 * (blocks + 1);
    if (8 + payload > file.size || file.size - 8 - payload > UINT16_MAX)
        throw std::runtime_error("Invalid page length");
    Bytes body(file.size - 8);
    std::copy(header.begin() + 8, header.end(), body.begin());
    file.read_at(8 + directory, body.data() + directory, 2 * (blocks + 1));
    auto offset = [&](size_t k) {
        return page_fast::read<uint16_t>(body, directory + 2 * k);
    };
    if (offset(0) != 0 || offset(blocks) != body.size() - payload)
        throw std::runtime_error("Directory does not span the payload");
    for (size_t b = 0; b < blocks; ++b)
        if (offset(b) >= offset(b + 1))
            throw std::runtime_error("Invalid block offsets");

    const size_t first = start / width, last = (start + count - 1) / width;
    const bool selective = which == Policy::range_hit;
    const size_t begin = is_dict ? 3 : payload + offset(selective ? first : 0);
    const size_t end = payload + offset(selective ? last + 1 : blocks);
    file.read_at(8 + begin, body.data() + begin, end - begin);
    const page_fast::PageView view(body, rows, width);
    const size_t decode_first = which == Policy::full_all ? 0 : first;
    const size_t decode_last = which == Policy::full_all ? blocks - 1 : last;
    std::vector<uint32_t> result(count), block;
    size_t decoded_words = 0;
    for (size_t b = decode_first; b <= decode_last; ++b) {
        size_t base = b * width;
        block.resize(std::min(width, rows - base));
        view.decode_block(b, block);
        decoded_words += block.size();
        size_t lo = std::max<size_t>(base, start),
               hi = std::min<size_t>(base + block.size(), start + count);
        if (lo < hi)
            std::copy_n(block.begin() + (lo - base), hi - lo,
                        result.begin() + (lo - start));
    }
    write_file(output, result.data(), result.size() * 4);
    std::cout << "requested_bytes=" << end - begin
              << " decoded_words=" << decoded_words << " output_words=" << count
              << '\n';
}

int main(int argc, char **argv) try {
    if (argc < 4)
        throw std::runtime_error(
            "encode INPUT.f32 PAGE.fpp [WIDTH [CONFIG]] or "
            "sample PAGE.fpp OUTPUT.f32 START COUNT POLICY");
    if (fs::exists(argv[3]) && fs::equivalent(argv[2], argv[3]))
        throw std::runtime_error("Input and output refer to the same file");
    const std::string_view cmd = argv[1];
    if (cmd == "encode" && argc <= 6)
        encode(argv[2], argv[3], argc > 4 ? number(argv[4]) : 1024,
               argc > 5 ? ablation(argv[5]) : Ablation::full);
    else if (cmd == "sample" && argc == 7)
        sample(argv[2], argv[3], number(argv[4]), number(argv[5]),
               policy(argv[6]));
    else
        throw std::runtime_error("Invalid command or arguments");
    return 0;
} catch (const std::exception &ex) {
    std::cerr << ex.what() << '\n';
    return 1;
}
