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
#include "utils/date_utils.h"

#include <gtest/gtest.h>

#ifndef _WIN32
#include <cstdlib>
#include <ctime>
#include <string>
#endif

namespace common {

TEST(DateUtilsTest, ArrowDate32CalendarDays) {
    const struct {
        int32_t yyyymmdd;
        int32_t days;
    } cases[] = {
        {10000101, -354285}, {19000301, -25508}, {19691231, -1},
        {19700101, 0},       {20000229, 11016},  {21000301, 47541},
        {99991231, 2932896},
    };
    for (const auto& date : cases) {
        SCOPED_TRACE(date.yyyymmdd);
        EXPECT_EQ(date.days, YYYYMMDDToDaysSinceEpoch(date.yyyymmdd));
        EXPECT_EQ(date.yyyymmdd, DaysSinceEpochToYYYYMMDD(date.days));
    }
}

TEST(DateUtilsTest, UnrepresentablePackedDate) {
    EXPECT_EQ(0, DaysSinceEpochToYYYYMMDD(INT32_MIN));
    EXPECT_EQ(0, DaysSinceEpochToYYYYMMDD(INT32_MAX));
}

#ifndef _WIN32
TEST(DateUtilsTest, ArrowDate32IgnoresLocalTimeZone) {
    const char* tz = std::getenv("TZ");
    const bool had_tz = tz != nullptr;
    const std::string original_tz = had_tz ? tz : "";
    for (const char* zone :
         {"Asia/Singapore", "America/Los_Angeles", "Pacific/Apia"}) {
        SCOPED_TRACE(zone);
        EXPECT_EQ(0, setenv("TZ", zone, 1));
        tzset();
        // Singapore's UTC offset changed after 1970. Los Angeles observes DST.
        EXPECT_EQ(19905, YYYYMMDDToDaysSinceEpoch(20240701));
        // Apia skipped this local date when it moved across the date line.
        EXPECT_EQ(20111230, DaysSinceEpochToYYYYMMDD(15338));
    }
    if (had_tz) {
        setenv("TZ", original_tz.c_str(), 1);
    } else {
        unsetenv("TZ");
    }
    tzset();
}
#endif

}  // namespace common
