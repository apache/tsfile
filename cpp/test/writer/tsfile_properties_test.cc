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

#include <fcntl.h>
#include <gtest/gtest.h>

#include <cstdio>
#include <vector>

#include "common/constant/tsfile_constant.h"
#include "common/global.h"
#include "file/write_file.h"
#include "reader/tsfile_reader.h"
#include "writer/tsfile_writer.h"

namespace storage {

namespace {

std::vector<uint8_t> Bytes(const std::string& value) {
    return std::vector<uint8_t>(value.begin(), value.end());
}

// allow_non_decreasing_timestamps_ is process-global; restore it on scope exit
// so an ASSERT failure cannot leak the setting into later tests.
class ScopedAllowNonDecreasingTimestamps {
   public:
    explicit ScopedAllowNonDecreasingTimestamps(bool value) {
        common::set_allow_non_decreasing_timestamps(value);
    }
    ~ScopedAllowNonDecreasingTimestamps() {
        common::set_allow_non_decreasing_timestamps(false);
    }
};

class TsFilePropertiesTest : public ::testing::Test {
   protected:
    void SetUp() override {
        libtsfile_init();
        // CTest runs cases of one binary in parallel; a shared file name would
        // let two cases truncate or remove each other's fixture mid-test.
        const ::testing::TestInfo* info =
            ::testing::UnitTest::GetInstance()->current_test_info();
        file_name_ = std::string("tsfile_properties_test_") +
                     (info == nullptr ? std::string("unknown")
                                      : std::string(info->name())) +
                     ".tsfile";
        std::remove(file_name_.c_str());
    }

    void TearDown() override {
        std::remove(file_name_.c_str());
        libtsfile_destroy();
    }

    std::string file_name_;
};

TEST_F(TsFilePropertiesTest, RejectsUnsupportedEncryptionBeforeCreatingFile) {
    TsFileWriter writer;
    const bool original = common::g_config_value_.encrypt_flag_;
    common::g_config_value_.encrypt_flag_ = true;
    const int result = writer.open(file_name_);
    common::g_config_value_.encrypt_flag_ = original;
    ASSERT_EQ(common::E_NOT_SUPPORT, result);
    // open uses O_EXCL, so this also checks the rejected open left no file.
    ASSERT_EQ(common::E_OK, writer.open(file_name_));
    EXPECT_EQ(common::E_OK, writer.close());
}

TEST_F(TsFilePropertiesTest, RejectsUnsupportedEncryptionWithExistingSink) {
    WriteFile sink;
    ASSERT_EQ(common::E_OK,
              sink.create(file_name_, O_RDWR | O_CREAT | O_EXCL, 0666));
    TsFileWriter writer;
    const bool original = common::g_config_value_.encrypt_flag_;
    common::g_config_value_.encrypt_flag_ = true;
    const int result = writer.init(&sink);
    common::g_config_value_.encrypt_flag_ = original;
    ASSERT_EQ(common::E_NOT_SUPPORT, result);
    EXPECT_NE(common::E_OK, writer.close());
    ASSERT_EQ(common::E_OK, writer.init(&sink));
    EXPECT_EQ(common::E_OK, writer.close());
}

TEST_F(TsFilePropertiesTest, WriterPreservesBinaryNullAndEmptyValues) {
    TsFileWriter writer;
    ASSERT_EQ(common::E_OK, writer.open(file_name_));

    const std::vector<uint8_t> first_value = {'f', 'i', 'r', 's', 't'};
    ASSERT_EQ(common::E_OK,
              writer.add_tsfile_property("overwritten", first_value));
    ASSERT_EQ(common::E_OK, writer.flush());

    const std::vector<uint8_t> binary_value = {0x00, 0x7F, 0x80, 0xFF, 0x00};
    ASSERT_EQ(common::E_OK,
              writer.add_tsfile_property("overwritten", binary_value));
    std::vector<uint8_t> copied_value = {0x10, 0x20, 0x30};
    ASSERT_EQ(common::E_OK, writer.add_tsfile_property("copied", copied_value));
    copied_value[0] = 0xFF;
    const std::string embedded_null_key("embedded\0key", 12);
    ASSERT_EQ(common::E_OK,
              writer.add_tsfile_property(embedded_null_key, binary_value));
    ASSERT_EQ(common::E_OK,
              writer.add_tsfile_property("empty", std::vector<uint8_t>()));
    ASSERT_EQ(common::E_OK, writer.add_tsfile_property("null", nullptr, 0));
    ASSERT_EQ(common::E_INVALID_ARG,
              writer.add_tsfile_property("invalid", nullptr, 1));
    ASSERT_EQ(common::E_OK,
              writer.add_tsfile_property("encryptLevel", Bytes("custom")));
    ASSERT_EQ(common::E_OK,
              writer.add_tsfile_property("encryptType", Bytes("custom")));
    ASSERT_EQ(common::E_OK,
              writer.add_tsfile_property("encryptKey", Bytes("custom")));
    ASSERT_EQ(common::E_OK, writer.close());
    ASSERT_EQ(common::E_FILE_WRITE_ERR,
              writer.add_tsfile_property("closed", binary_value));

    TsFileReader reader;
    ASSERT_EQ(common::E_OK, reader.open(file_name_));
    TsFileProperties properties = reader.get_tsfile_properties();

    ASSERT_FALSE(properties.at("overwritten").is_null);
    EXPECT_EQ(binary_value, properties.at("overwritten").value);
    ASSERT_FALSE(properties.at("empty").is_null);
    EXPECT_TRUE(properties.at("empty").value.empty());
    EXPECT_EQ((std::vector<uint8_t>{0x10, 0x20, 0x30}),
              properties.at("copied").value);
    EXPECT_EQ(binary_value, properties.at(embedded_null_key).value);
    EXPECT_TRUE(properties.at("null").is_null);
    EXPECT_TRUE(properties.at("null").value.empty());

    EXPECT_EQ(0u, properties.count("encryptLevel"));
    EXPECT_EQ(0u, properties.count("encryptType"));
    EXPECT_EQ(0u, properties.count("encryptKey"));
    EXPECT_EQ(common::E_OK, reader.close());
}

// A writer created with allow_non_decreasing_timestamps_ must record the
// policy in the file metadata so downstream readers can tell the file may
// contain duplicate timestamps.
TEST_F(TsFilePropertiesTest, RecordsAllowNonDecreasingTimestampsPolicy) {
    {
        ScopedAllowNonDecreasingTimestamps guard(true);
        TsFileWriter writer;
        ASSERT_EQ(common::E_OK, writer.open(file_name_));
        ASSERT_EQ(common::E_OK, writer.close());
    }

    TsFileReader reader;
    ASSERT_EQ(common::E_OK, reader.open(file_name_));
    TsFileProperties properties = reader.get_tsfile_properties();
    auto it = properties.find(TSFILE_PROP_ALLOW_NON_DECREASING_TIMESTAMPS);
    ASSERT_NE(it, properties.end());
    EXPECT_FALSE(it->second.is_null);
    EXPECT_EQ(Bytes("true"), it->second.value);
    EXPECT_EQ(common::E_OK, reader.close());
}

// Flag off keeps the metadata free of the policy property, so existing files
// are byte-for-byte unchanged.
TEST_F(TsFilePropertiesTest, OmitsPolicyPropertyWhenFlagOff) {
    {
        ScopedAllowNonDecreasingTimestamps guard(false);
        TsFileWriter writer;
        ASSERT_EQ(common::E_OK, writer.open(file_name_));
        ASSERT_EQ(common::E_OK, writer.close());
    }

    TsFileReader reader;
    ASSERT_EQ(common::E_OK, reader.open(file_name_));
    TsFileProperties properties = reader.get_tsfile_properties();
    EXPECT_EQ(properties.find(TSFILE_PROP_ALLOW_NON_DECREASING_TIMESTAMPS),
              properties.end());
    EXPECT_EQ(common::E_OK, reader.close());
}

}  // namespace

}  // namespace storage
