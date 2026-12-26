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
#ifndef COMMON_ALLOCATOR_MY_STRING_H
#define COMMON_ALLOCATOR_MY_STRING_H

#include <string.h>

#include <algorithm>
#include <iostream>

#include "common/allocator/page_arena.h"
#include "utils/errno_define.h"

namespace common {

// String that use PageArena
struct String {
    char* buf_;
    uint32_t len_;

    // Keep empty values distinguishable from null values without an allocation.
    static char* empty_value_buffer() {
        static char empty_value = 0;
        return &empty_value;
    }

    String() : buf_(nullptr), len_(0) {}
    String(char* buf, uint32_t len) : buf_(buf), len_(len) {}

    // NOTE:
    // This constructor accepts a const char* to preserve constness for possible
    // future copying. The internal buf_ must be considered read-only.
    String(const char* buf, uint32_t len)
        : buf_(const_cast<char*>(buf)), len_(len) {}

    String(const std::string& str, common::PageArena& pa)
        : buf_(nullptr), len_(0) {
        dup_from(str, pa);
    }
    String(const std::string& str) {
        buf_ = (char*)str.c_str();
        len_ = str.size();
    }
    FORCE_INLINE bool is_null() const { return buf_ == nullptr && len_ == 0; }
    FORCE_INLINE void reset() {
        len_ = 0;
        buf_ = nullptr;
    }
    FORCE_INLINE int dup_from(const std::string& str, common::PageArena& pa) {
        len_ = str.size();
        if (UNLIKELY(len_ == 0)) {
            buf_ = empty_value_buffer();
            return common::E_OK;
        }
        buf_ = pa.alloc(len_);
        if (IS_NULL(buf_)) {
            return common::E_OOM;
        }
        memcpy(buf_, str.c_str(), len_);
        return common::E_OK;
    }

    FORCE_INLINE bool operator==(const String& other) const {
        return equal_to(other);
    }

    FORCE_INLINE int dup_from(const String& str, common::PageArena& pa) {
        len_ = str.len_;
        if (UNLIKELY(len_ == 0)) {
            buf_ = str.is_null() ? nullptr : empty_value_buffer();
            return common::E_OK;
        }
        buf_ = pa.alloc(len_);
        if (IS_NULL(buf_)) {
            return common::E_OOM;
        }
        memcpy(buf_, str.buf_, len_);
        return common::E_OK;
    }

    FORCE_INLINE int dup_from(const char* str, uint32_t len,
                              common::PageArena& pa) {
        len_ = len;
        if (UNLIKELY(len_ == 0)) {
            buf_ = str == nullptr ? nullptr : empty_value_buffer();
            return common::E_OK;
        }
        buf_ = pa.alloc(len_);
        if (IS_NULL(buf_)) {
            return common::E_OOM;
        }
        memcpy(buf_, str, len_);
        return common::E_OK;
    }

    FORCE_INLINE int build_from(const String& s1, const String& s2,
                                common::PageArena& pa) {
        len_ = s1.len_ + s2.len_;
        if (UNLIKELY(len_ == 0)) {
            buf_ = empty_value_buffer();
            return common::E_OK;
        }
        buf_ = pa.alloc(len_);
        if (IS_NULL(buf_)) {
            return common::E_OOM;
        }
        memcpy(buf_, s1.buf_, s1.len_);
        memcpy(buf_ + s1.len_, s2.buf_, s2.len_);
        return common::E_OK;
    }
    FORCE_INLINE void shallow_copy_from(const String& src) {
        buf_ = src.buf_;
        len_ = src.len_;
    }
    FORCE_INLINE bool equal_to(const String& that) const {
        return (is_null() == that.is_null() && len_ == 0 && that.len_ == 0) ||
               (is_null() == that.is_null() && (len_ == that.len_) &&
                (0 == memcmp(buf_, that.buf_, len_)));
    }

    // FORCE_INLINE bool equal_to(const std::string &that)
    // {
    //   return (len_ == 0 && that.size() == 0)
    //          || ((len_ == that.len_) && (0 == memcmp(buf_, that.c_str(),
    //          len_)));
    // }

    // strict less than. If @this equals to @that, return false.
    FORCE_INLINE bool less_than(const String& that) const {
        return compare(that) < 0;
    }

    // return = 0, if this = that
    // return < 0, if this < that
    // return > 0, if this > that
    FORCE_INLINE int compare(const String& that) const {
        if (is_null() && that.is_null()) {
            return 0;
        }
        if (is_null()) {
            return -1;
        }
        if (that.is_null()) {
            return 1;
        }
        uint32_t min_len = std::min(len_, that.len_);
        int cmp_res = memcmp(buf_, that.buf_, min_len);
        if (cmp_res == 0) {
            return len_ - that.len_;
        } else {
            return cmp_res;
        }
    }

    FORCE_INLINE void max(const String& that, common::PageArena& pa) {
        if (compare(that) < 0) {
            this->dup_from(that, pa);
        }
    }

    FORCE_INLINE void min(const String& that, common::PageArena& pa) {
        if (compare(that) > 0) {
            this->dup_from(that, pa);
        }
    }

    bool operator<(const String& other) const {
        if (this->is_null() && other.is_null()) {
            return false;
        }
        if (this->is_null()) {
            return true;
        }
        if (other.is_null()) {
            return false;
        }

        int min_len = std::min(this->len_, other.len_);
        int cmp = std::memcmp(this->buf_, other.buf_, min_len);
        if (cmp != 0) {
            return cmp < 0;
        }

        return this->len_ < other.len_;
    }
    std::string to_std_string() const {
        return is_null() ? std::string() : std::string(buf_, len_);
    }

#ifndef NDEBUG
    friend std::ostream& operator<<(std::ostream& os, const String& s) {
        os << s.len_ << "@";
        for (uint32_t i = 0; i < s.len_; i++) {
            os << s.buf_[i];
        }
        return os;
    }
#endif  // ifndef NDEBUG
};

struct StringLessThan {
    FORCE_INLINE bool operator()(const String& s1, const String& s2) const {
        return s1.less_than(s2);
    }
};

}  // end namespace common
#endif  // COMMON_ALLOCATOR_MY_STRING_H
