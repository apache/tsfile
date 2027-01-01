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

// Per-call cost of single-window point queries on a many-series table
// (apache/tsfile#1080): one table, one STRING TAG, FLOAT PLAIN values, a
// BOOLEAN "valid" column, TS_2DIFF time, no compression, 10,000-point pages.
// Every timed call reads one window of `window` rows of one series, cycling
// through all series, and reports the median ms per call over `calls` calls.
//
//   ./point_query_benchmark [--series=N] [--points=N] [--window=N]
//       [--calls=N] [--rounds=N] [--warmup=N] [--case=INDEX] [--file=PATH]
//       [--threads=N] [--parallel-read=0|1] [--same-series] [--verify]
//
// --verify folds every returned value into a checksum (outside the timed
// region) so two builds can be compared for identical results.

#include <fcntl.h>
#include <stdint.h>
#include <sys/stat.h>

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <iomanip>
#include <iostream>
#include <memory>
#include <string>
#include <vector>

#include "common/global.h"
#include "common/schema.h"
#include "common/tablet.h"
#include "common/tsblock/tsblock.h"
#include "file/write_file.h"
#include "reader/expression.h"
#include "reader/table_result_set.h"
#include "reader/tsfile_reader.h"
#include "writer/tsfile_table_writer.h"

namespace {

using Clock = std::chrono::steady_clock;

const int64_t kStepMs = 300000;  // 5-minute interval
const uint32_t kPagePoints = 10000;

struct Options {
    int series = 323;
    int points = 105120;
    int window = 2048;
    int calls = 2000;
    int rounds = 5;
    int warmup = 200;
    int only_case = -1;
    int threads = 0;         // 0 keeps the library default pool size
    int parallel_read = -1;  // -1 keeps the library default
    bool same_series = false;
    bool verify = false;
    std::string file = "point_query_benchmark.tsfile";
};

bool parse_int(const std::string& arg, const char* name, int& out) {
    const std::string prefix = std::string("--") + name + "=";
    if (arg.compare(0, prefix.size(), prefix) != 0) return false;
    out = std::atoi(arg.c_str() + prefix.size());
    return true;
}

std::string series_name(int s) {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "series_%05d", s);
    return buf;
}

uint64_t mix(uint64_t x) {
    x ^= x >> 33;
    x *= 0xff51afd7ed558ccdULL;
    x ^= x >> 33;
    x *= 0xc4ceb9fe1a85ec53ULL;
    x ^= x >> 33;
    return x;
}

bool file_exists(const std::string& path) {
    struct stat st;
    return stat(path.c_str(), &st) == 0;
}

int write_file(const Options& opt) {
    std::remove(opt.file.c_str());
    common::g_config_value_.page_writer_max_point_num_ = kPagePoints;
    // Keep the byte limit out of the way so pages split on point count only.
    common::g_config_value_.page_writer_max_memory_bytes_ = 64 * 1024 * 1024;
    storage::WriteFile out;
    int flags = O_WRONLY | O_CREAT | O_TRUNC;
    int ret = out.create(opt.file, flags, 0666);
    if (ret != common::E_OK) return ret;
    std::vector<common::ColumnSchema> columns;
    columns.emplace_back("series_id", common::STRING,
                         common::ColumnCategory::TAG);
    columns.emplace_back("value", common::FLOAT, common::UNCOMPRESSED,
                         common::PLAIN, common::ColumnCategory::FIELD);
    columns.emplace_back("valid", common::BOOLEAN, common::UNCOMPRESSED,
                         common::PLAIN, common::ColumnCategory::FIELD);
    storage::TableSchema schema("t", columns);
    storage::TsFileTableWriter writer(&out, &schema);
    if (writer.get_error() != common::E_OK) return writer.get_error();
    const int chunk_rows = 10 * kPagePoints;
    for (int s = 0; s < opt.series; ++s) {
        const std::string name = series_name(s);
        for (int base = 0; base < opt.points; base += chunk_rows) {
            const int rows = std::min(chunk_rows, opt.points - base);
            storage::Tablet tablet(
                "t", {"series_id", "value", "valid"},
                {common::STRING, common::FLOAT, common::BOOLEAN},
                {common::ColumnCategory::TAG, common::ColumnCategory::FIELD,
                 common::ColumnCategory::FIELD},
                rows);
            for (int r = 0; r < rows; ++r) {
                const int64_t i = base + r;
                tablet.add_timestamp(r, i * kStepMs);
                tablet.add_value(r, "series_id", name.c_str());
                tablet.add_value(
                    r, "value",
                    static_cast<float>(mix(s * 1000003ULL + i) % 100000) /
                        100.0f);
                tablet.add_value(r, "valid", (mix(i + 7) % 10) != 0);
            }
            ret = writer.write_table(tablet);
            if (ret != common::E_OK) return ret;
        }
    }
    return writer.close();
}

struct Call {
    int series;
    int64_t first;  // first row index of the window
};

// Deterministic plan shared by every case so each case reads identical windows.
std::vector<Call> plan_calls(const Options& opt) {
    std::vector<Call> calls;
    const int64_t max_first = std::max(1, opt.points - opt.window);
    for (int i = 0; i < opt.calls; ++i) {
        Call c;
        c.series = opt.same_series ? 0 : (i * 37) % opt.series;
        c.first = static_cast<int64_t>(mix(i + 1) % max_first);
        calls.push_back(c);
    }
    return calls;
}

struct Result {
    double median_ms;
    double min_ms;
    double p90_ms;
    uint64_t checksum;
    uint64_t rows;
};

uint64_t fold(common::TsBlock* block) {
    uint64_t sum = 0;
    common::RowIterator rows(block);
    while (rows.has_next()) {
        for (uint32_t c = 0; c < rows.get_column_count(); ++c) {
            uint32_t len = 0;
            bool is_null = false;
            const char* p = rows.read(c, &len, &is_null);
            if (is_null) {
                sum = sum * 31 + 7;
            } else {
                for (uint32_t k = 0; k < len; ++k) {
                    sum = sum * 131 + static_cast<unsigned char>(p[k]);
                }
            }
        }
        rows.next();
    }
    return sum;
}

// Drains a result set; returns the row count (or -1 on error).
int64_t drain(storage::ResultSet* rs, bool verify, uint64_t& checksum) {
    auto* table = dynamic_cast<storage::TableResultSet*>(rs);
    if (table == nullptr) return -1;
    int64_t rows = 0;
    common::TsBlock* block = nullptr;
    int ret;
    while ((ret = table->get_next_tsblock(block)) == common::E_OK) {
        rows += block->get_row_count();
        if (verify) checksum = checksum * 1000003 + fold(block);
    }
    return ret == common::E_NO_MORE_DATA ? rows : -1;
}

typedef int (*CaseFn)(storage::TsFileReader& reader, const Options& opt,
                      const Call& call, storage::ResultSet*& rs, void* ctx);

struct Prepared {
    std::vector<std::shared_ptr<storage::PreparedSeries>> value;
    std::vector<std::shared_ptr<storage::PreparedSeries>> valid;
};

template <typename Fn>
Result run_case(storage::TsFileReader& reader, const Options& opt,
                const std::vector<Call>& calls, Fn fn) {
    std::vector<double> ms;
    ms.reserve(calls.size());
    Result r = {0, 0, 0, 0, 0};
    for (size_t i = 0; i < calls.size(); ++i) {
        storage::ResultSet* rs = nullptr;
        uint64_t checksum = 0;
        const auto t0 = Clock::now();
        int ret = fn(calls[i], rs);
        int64_t rows = -1;
        if (ret == common::E_OK && rs != nullptr) {
            rows = drain(rs, false, checksum);
        }
        const auto t1 = Clock::now();
        if (ret != common::E_OK || rows < 0) {
            std::cerr << "query failed ret=" << ret << " rows=" << rows
                      << std::endl;
            std::exit(2);
        }
        ms.push_back(
            std::chrono::duration<double, std::milli>(t1 - t0).count());
        r.rows += rows;
        if (opt.verify) {
            // Re-run once outside the timed region to fold values.
            storage::ResultSet* rs2 = nullptr;
            storage::ResultSet* old = rs;
            reader.destroy_query_data_set(old);
            if (fn(calls[i], rs2) == common::E_OK && rs2 != nullptr) {
                uint64_t cs = 0;
                drain(rs2, true, cs);
                r.checksum = r.checksum * 1000003 + cs;
                reader.destroy_query_data_set(rs2);
            }
        } else {
            reader.destroy_query_data_set(rs);
        }
    }
    std::sort(ms.begin(), ms.end());
    r.median_ms = ms[ms.size() / 2];
    r.min_ms = ms.front();
    r.p90_ms = ms[ms.size() * 9 / 10];
    return r;
}

}  // namespace

int main(int argc, char** argv) {
    Options opt;
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (parse_int(a, "series", opt.series) ||
            parse_int(a, "points", opt.points) ||
            parse_int(a, "window", opt.window) ||
            parse_int(a, "calls", opt.calls) ||
            parse_int(a, "rounds", opt.rounds) ||
            parse_int(a, "warmup", opt.warmup) ||
            parse_int(a, "case", opt.only_case) ||
            parse_int(a, "threads", opt.threads) ||
            parse_int(a, "parallel-read", opt.parallel_read)) {
            continue;
        }
        if (a.compare(0, 7, "--file=") == 0) {
            opt.file = a.substr(7);
        } else if (a == "--same-series") {
            opt.same_series = true;
        } else if (a == "--verify") {
            opt.verify = true;
        } else {
            std::cerr << "unknown argument " << a << std::endl;
            return 1;
        }
    }
    storage::libtsfile_init();
    if (!file_exists(opt.file)) {
        std::cerr << "writing " << opt.file << " (" << opt.series << " x "
                  << opt.points << ")..." << std::endl;
        int ret = write_file(opt);
        if (ret != common::E_OK) {
            std::cerr << "write failed " << ret << std::endl;
            return 1;
        }
    }
    if (opt.threads > 0 &&
        common::set_thread_count(opt.threads) != common::E_OK) {
        std::cerr << "set_thread_count failed" << std::endl;
        return 1;
    }
    if (opt.parallel_read >= 0) {
        common::set_parallel_read_enabled(opt.parallel_read != 0);
    }
    storage::TsFileReader reader;
    int ret = reader.open(opt.file);
    if (ret != common::E_OK) {
        std::cerr << "open failed " << ret << std::endl;
        return 1;
    }

    // Prepared handles are resolved once per series, outside the timed loops.
    Prepared prepared;
    prepared.value.resize(opt.series);
    prepared.valid.resize(opt.series);
    for (int s = 0; s < opt.series; ++s) {
        auto filter = storage::Expression::compare(
            "series_id", storage::Expression::CompareOp::EQ,
            storage::Expression::Literal::string(series_name(s)));
        if (reader.prepare_table_series("t", "value", filter.get(),
                                        prepared.value[s]) != common::E_OK ||
            reader.prepare_table_series("t", "valid", filter.get(),
                                        prepared.valid[s]) != common::E_OK) {
            std::cerr << "prepare failed for series " << s << std::endl;
            return 1;
        }
    }

    const std::vector<Call> calls = plan_calls(opt);
    const int win = opt.window;
    const int64_t last_ts = static_cast<int64_t>(opt.points) * kStepMs;

    struct Case {
        const char* name;
        std::function<int(const Call&, storage::ResultSet*&)> fn;
    };
    std::vector<Case> cases;
    cases.push_back(
        {"query_table batch_size=window",
         [&](const Call& c, storage::ResultSet*& rs) {
             auto filter = storage::Expression::compare(
                 "series_id", storage::Expression::CompareOp::EQ,
                 storage::Expression::Literal::string(series_name(c.series)));
             return reader.query("t", {"value"}, c.first * kStepMs,
                                 (c.first + win - 1) * kStepMs, rs,
                                 filter.get(), nullptr, win);
         }});
    cases.push_back({"query_prepared time range, limit=window",
                     [&](const Call& c, storage::ResultSet*& rs) {
                         return reader.query_prepared(
                             prepared.value[c.series], c.first * kStepMs,
                             (c.first + win - 1) * kStepMs, 0, win, rs, win);
                     }});
    cases.push_back({"query_prepared time range, no limit, block_rows=window",
                     [&](const Call& c, storage::ResultSet*& rs) {
                         return reader.query_prepared(
                             prepared.value[c.series], c.first * kStepMs,
                             (c.first + win - 1) * kStepMs, 0, -1, rs, win);
                     }});
    cases.push_back({"query_prepared time range, no limit, default block_rows",
                     [&](const Call& c, storage::ResultSet*& rs) {
                         return reader.query_prepared(
                             prepared.value[c.series], c.first * kStepMs,
                             (c.first + win - 1) * kStepMs, 0, -1, rs);
                     }});
    cases.push_back({"query_prepared 'valid' only, time range, limit",
                     [&](const Call& c, storage::ResultSet*& rs) {
                         return reader.query_prepared(
                             prepared.valid[c.series], c.first * kStepMs,
                             (c.first + win - 1) * kStepMs, 0, win, rs, win);
                     }});
    cases.push_back(
        {"query_prepared_multi 2 cols, time range",
         [&](const Call& c, storage::ResultSet*& rs) {
             std::vector<std::shared_ptr<storage::PreparedSeries>> cols;
             cols.push_back(prepared.value[c.series]);
             cols.push_back(prepared.valid[c.series]);
             return reader.query_prepared_multi(cols, c.first * kStepMs,
                                                (c.first + win - 1) * kStepMs,
                                                0, -1, rs, win);
         }});
    cases.push_back(
        {"query_prepared_multi 2 cols, offset/limit",
         [&](const Call& c, storage::ResultSet*& rs) {
             std::vector<std::shared_ptr<storage::PreparedSeries>> cols;
             cols.push_back(prepared.value[c.series]);
             cols.push_back(prepared.valid[c.series]);
             return reader.query_prepared_multi(
                 cols, 0, last_ts, static_cast<int>(c.first), win, rs, win);
         }});
    cases.push_back({"query_prepared 1 col, offset/limit",
                     [&](const Call& c, storage::ResultSet*& rs) {
                         return reader.query_prepared(
                             prepared.value[c.series], 0, last_ts,
                             static_cast<int>(c.first), win, rs, win);
                     }});

    // Warm-up pass so the page cache and allocator are hot.
    for (size_t k = 0; k < cases.size(); ++k) {
        if (opt.only_case >= 0 && static_cast<int>(k) != opt.only_case)
            continue;
        std::vector<Call> warm(
            calls.begin(),
            calls.begin() + std::min<size_t>(opt.warmup, calls.size()));
        if (!warm.empty()) run_case(reader, opt, warm, cases[k].fn);
    }

    std::cout << "series=" << opt.series << " points=" << opt.points
              << " window=" << win << " calls/round=" << opt.calls
              << " rounds=" << opt.rounds
              << " threads=" << common::g_config_value_.thread_count_
              << " parallel_read="
              << common::g_config_value_.parallel_read_enabled_
              << (opt.same_series ? " same-series" : " cycling-series")
              << std::endl;
    std::cout << std::fixed << std::setprecision(4);
    for (size_t k = 0; k < cases.size(); ++k) {
        if (opt.only_case >= 0 && static_cast<int>(k) != opt.only_case)
            continue;
        std::vector<double> medians;
        Result last = {0, 0, 0, 0, 0};
        for (int r = 0; r < opt.rounds; ++r) {
            last = run_case(reader, opt, calls, cases[k].fn);
            medians.push_back(last.median_ms);
        }
        std::sort(medians.begin(), medians.end());
        std::cout << std::left << std::setw(56) << cases[k].name << std::right
                  << " median_ms=" << medians[medians.size() / 2]
                  << " round_min=" << medians.front()
                  << " round_max=" << medians.back() << " p90=" << last.p90_ms
                  << " rows/call="
                  << (last.rows / std::max<size_t>(1, calls.size()));
        if (opt.verify) std::cout << " checksum=" << last.checksum;
        std::cout << std::endl;
    }
    reader.close();
    storage::libtsfile_destroy();
    return 0;
}
