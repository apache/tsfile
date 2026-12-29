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
#ifndef UTILS_DATE_UTILS_H
#define UTILS_DATE_UTILS_H

#include <stdint.h>

namespace common {

// Both TsFile DATE and Arrow date32 represent calendar days. Counting seconds
// between local times loses a day when the UTC offset changes. Start each
// Gregorian year in March so that any leap day falls at the end of the year.
// Number of days from 0000-03-01 to 1970-01-01.
constexpr int32_t kDaysFromMarchYearZeroToEpoch = 719468;

inline int32_t YYYYMMDDToDaysSinceEpoch(int32_t yyyymmdd) {
    const int32_t month = yyyymmdd / 100 % 100;
    const int32_t day = yyyymmdd % 100;
    const int32_t year = yyyymmdd / 10000 - (month <= 2);
    const int32_t march_month = month <= 2 ? month + 9 : month - 3;

    // From March, each block of five months contains 153 days.
    const int32_t day_of_year = (153 * march_month + 2) / 5 + day - 1;
    return 365 * year + year / 4 - year / 100 + year / 400 + day_of_year -
           kDaysFromMarchYearZeroToEpoch;
}

inline int32_t DaysSinceEpochToYYYYMMDD(int32_t days) {
    // Use wide intermediates for the full range of Arrow date32 values.
    const int64_t march_days =
        static_cast<int64_t>(days) + kDaysFromMarchYearZeroToEpoch;
    if (march_days < 0) {
        return 0;
    }

    // A Gregorian 400-year cycle has 146097 days. Within a century each
    // four-year cycle has 1461 days, with the century exception at the end.
    const int64_t century = (4 * march_days + 3) / 146097;
    const int64_t day_of_century = march_days - 146097 * century / 4;
    const int64_t year_of_century = (4 * day_of_century + 3) / 1461;
    const int64_t day_of_year = day_of_century - 1461 * year_of_century / 4;

    const int64_t march_month = (5 * day_of_year + 2) / 153;
    const int64_t day = day_of_year - (153 * march_month + 2) / 5 + 1;
    const int64_t month = march_month < 10 ? march_month + 3 : march_month - 9;
    const int64_t year = 100 * century + year_of_century + (month <= 2);
    const int64_t yyyymmdd = year * 10000 + month * 100 + day;
    return yyyymmdd <= INT32_MAX ? static_cast<int32_t>(yyyymmdd) : 0;
}

}  // namespace common

#endif  // UTILS_DATE_UTILS_H
