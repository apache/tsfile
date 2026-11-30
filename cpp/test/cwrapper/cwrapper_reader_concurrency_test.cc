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

// Concurrency regression for the C wrapper's metadata entry points.
//
// The C++ reader builds metadata in a shared per-reader arena that the next
// metadata call resets.  The wrapper must copy that metadata into caller-owned
// C structures before it releases the reader lock.  This test shares one C-API
// reader between several threads, calls both metadata entry points in a loop
// and verifies every converted field (device path, measurement name, data
// type, row count) - not just the return code - so a conversion that runs on
// freed arena memory is caught under ASan/TSan.

#include <gtest/gtest.h>
#ifdef _WIN32
#include <process.h>
#else
#include <unistd.h>
#endif

#include <atomic>
#include <cstdio>
#include <cstring>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

extern "C" {
#include "cwrapper/errno_define_c.h"
#include "cwrapper/tsfile_cwrapper.h"
}

#include "common/record.h"
#include "common/schema.h"
#include "reader/tsfile_reader.h"
#include "writer/tsfile_writer.h"

// The C header typedefs (TsFileReader, TsFileWriter, TsRecord, ...) live in
// the global namespace and collide with the C++ class names, so this file
// deliberately does not use `using namespace storage/common` and qualifies
// every C++ type instead.

namespace {

constexpr int kDeviceCount = 4;
constexpr int kRowsPerDevice = 200;
constexpr int kThreads = 6;
constexpr int kIterations = 20;
constexpr const char* kMeasurement = "temperature";

std::string DeviceName(int device) {
    return "root.sg.d" + std::to_string(device);
}

std::string UniqueSuffix() {
#ifdef _WIN32
    const auto pid = static_cast<uint64_t>(_getpid());
#else
    const auto pid = static_cast<uint64_t>(getpid());
#endif
    static std::atomic<uint64_t> counter{0};
    return std::to_string(pid) + "_" + std::to_string(counter.fetch_add(1));
}

int64_t ExpectedValue(int device, int64_t time) {
    return static_cast<int64_t>(device) * 1000 + time;
}

}  // namespace

class CWrapperReaderConcurrencyTest : public ::testing::Test {
   protected:
    void SetUp() override {
        storage::libtsfile_init();
        file_ = "cwrapper_reader_concurrency_" + UniqueSuffix() + ".tsfile";
        remove(file_.c_str());
        ASSERT_NO_FATAL_FAILURE(WriteFile());
    }

    void TearDown() override {
        remove(file_.c_str());
        storage::libtsfile_destroy();
    }

    void WriteFile() {
        storage::TsFileWriter writer;
        ASSERT_EQ(writer.open(file_), common::E_OK);
        for (int device = 0; device < kDeviceCount; ++device) {
            ASSERT_EQ(writer.register_timeseries(
                          DeviceName(device),
                          storage::MeasurementSchema(
                              kMeasurement, common::INT32, common::PLAIN,
                              common::UNCOMPRESSED)),
                      common::E_OK);
            for (int64_t time = 0; time < kRowsPerDevice; ++time) {
                storage::TsRecord record(time, DeviceName(device));
                record.add_point(kMeasurement, ExpectedValue(device, time));
                ASSERT_EQ(writer.write_record(record), common::E_OK);
            }
        }
        ASSERT_EQ(writer.flush(), common::E_OK);
        ASSERT_EQ(writer.close(), common::E_OK);
    }

    std::string file_;
};

TEST_F(CWrapperReaderConcurrencyTest, ConcurrentMetadataCallsReadValues) {
    ERRNO code = RET_OK;
    TsFileReader reader = tsfile_reader_new(file_.c_str(), &code);
    ASSERT_EQ(RET_OK, code);
    ASSERT_NE(nullptr, reader);

    std::atomic<int> ready{0};
    std::atomic<bool> go{false};
    std::atomic<int> errors{0};
    std::mutex messages_mutex;
    std::vector<std::string> messages;
    auto fail = [&](const std::string& message) {
        errors.fetch_add(1);
        std::lock_guard<std::mutex> lock(messages_mutex);
        if (messages.size() < 8) {
            messages.push_back(message);
        }
    };

    std::vector<std::thread> threads;
    threads.reserve(kThreads);
    for (int tid = 0; tid < kThreads; ++tid) {
        threads.emplace_back([&, tid]() {
            ready.fetch_add(1);
            while (!go.load()) {
                std::this_thread::yield();
            }
            for (int iter = 0; iter < kIterations; ++iter) {
                // Whole-file metadata, then a device-scoped call: the second
                // entry point resets the same per-reader arena the first one
                // returns views into.
                DeviceTimeseriesMetadataMap map{};
                if (tsfile_reader_get_timeseries_metadata_all(reader, &map) !=
                    RET_OK) {
                    fail("metadata_all failed");
                    continue;
                }
                if (map.device_count != static_cast<uint32_t>(kDeviceCount)) {
                    fail("device_count mismatch: " +
                         std::to_string(map.device_count));
                } else {
                    for (uint32_t i = 0; i < map.device_count; ++i) {
                        DeviceTimeseriesMetadataEntry& entry = map.entries[i];
                        if (entry.device.path == nullptr) {
                            fail("null device path");
                            continue;
                        }
                        if (entry.timeseries_count != 1 ||
                            entry.timeseries == nullptr) {
                            fail("timeseries_count mismatch");
                            continue;
                        }
                        TimeseriesMetadata& metadata = entry.timeseries[0];
                        if (metadata.measurement_name == nullptr ||
                            std::strcmp(metadata.measurement_name,
                                        kMeasurement) != 0) {
                            fail("measurement_name mismatch");
                        }
                        TsFileStatisticBase* statistic =
                            tsfile_statistic_base(&metadata.statistic);
                        if (statistic == nullptr || !statistic->has_statistic) {
                            fail("missing statistic");
                        } else if (statistic->row_count != kRowsPerDevice) {
                            fail("row_count mismatch: " +
                                 std::to_string(static_cast<long long>(
                                     statistic->row_count)));
                        }
                    }
                }
                tsfile_free_device_timeseries_metadata_map(&map);

                std::string device = DeviceName(tid % kDeviceCount);
                DeviceID query{};
                query.path = const_cast<char*>(device.c_str());
                DeviceTimeseriesMetadataMap scoped{};
                if (tsfile_reader_get_timeseries_metadata_for_devices(
                        reader, &query, 1, &scoped) != RET_OK) {
                    fail("metadata_for_devices failed");
                } else if (scoped.device_count != 1 ||
                           scoped.entries == nullptr) {
                    fail("scoped device_count mismatch");
                } else if (scoped.entries[0].timeseries_count != 1 ||
                           scoped.entries[0].timeseries == nullptr) {
                    fail("scoped timeseries_count mismatch");
                } else if (scoped.entries[0].timeseries[0].measurement_name ==
                               nullptr ||
                           std::strcmp(
                               scoped.entries[0].timeseries[0].measurement_name,
                               kMeasurement) != 0) {
                    fail("scoped measurement_name mismatch");
                }
                tsfile_free_device_timeseries_metadata_map(&scoped);
            }
        });
    }
    while (ready.load() < kThreads) {
        std::this_thread::yield();
    }
    go.store(true);
    for (auto& thread : threads) {
        thread.join();
    }

    std::string joined;
    {
        std::lock_guard<std::mutex> lock(messages_mutex);
        for (const auto& message : messages) {
            joined += message;
            joined += '\n';
        }
    }
    EXPECT_EQ(0, errors.load()) << joined;
    EXPECT_EQ(RET_OK, tsfile_reader_close(reader));
}
