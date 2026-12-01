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

#ifndef COMMON_ALLOCATOR_PAGE_ARENA_H
#define COMMON_ALLOCATOR_PAGE_ARENA_H

#include <cstddef>

#include "alloc_base.h"

namespace common {

/*
 * Not Thread Safe
 */
class PageArena {
   public:
    explicit PageArena(AllocModID mid = __FIRST_MOD_ID,
                       BaseAllocator& base_allocator = g_base_allocator)
        : page_size_(0),
          mid_(mid),
          base_allocator_(base_allocator),
          dummy_head_() {}
    ~PageArena() { destroy(); }
    void init(uint32_t page_size, AllocModID mid) {
        page_size_ = page_size;
        mid_ = mid;
    }

    char* alloc(uint32_t size);
    FORCE_INLINE void destroy() { reset(); }
    void reset();

    // Returns the number of bytes actually consumed across all pages.
    // This is the precise M_meta size: metadata structs are not data-encoded,
    // so arena used bytes == metadata memory exactly.
    int64_t get_total_used_bytes() const {
        int64_t total = 0;
        Page* p = dummy_head_.next_;
        while (p) {
            total += p->cur_alloc_ - reinterpret_cast<char*>(p + 1);
            p = p->next_;
        }
        return total;
    }

#ifdef ENABLE_TEST
    int TEST_get_page_count() const {
        int count = 0;
        Page* p = dummy_head_.next_;
        while (p) {
            p = p->next_;
            count++;
        }
        return count;
    }
#endif

   private:
    class Page {
       public:
        Page() : next_(nullptr), page_end_(nullptr), cur_alloc_(nullptr) {}
        Page(uint32_t page_size, Page* next_page) {
            next_ = next_page;
            cur_alloc_ =
                (char*)this + sizeof(Page);  // equals to (char*)(this+1)
            page_end_ = cur_alloc_ + page_size;
        }
        INLINE char* alloc(uint32_t size,
                           size_t alignment = alignof(std::max_align_t)) {
            // Compute the padding in address space and advance the pointer
            // instead of casting an integer back to a pointer (which
            // pessimizes aliasing analysis).
            const uintptr_t misalignment =
                reinterpret_cast<uintptr_t>(cur_alloc_) & (alignment - 1);
            const uintptr_t padding =
                (alignment - misalignment) & (alignment - 1);
            char* ret = cur_alloc_ + padding;
            if (ret + size > page_end_) {
                return nullptr;
            }

            cur_alloc_ = ret + size;
            return ret;
        }

       public:
        Page* next_;
        char* page_end_;
        char* cur_alloc_;  // buf_'s current offset
    };

   private:
    uint32_t page_size_;
    AllocModID mid_;
    BaseAllocator& base_allocator_;
    Page dummy_head_;
};

}  // end namespace common
#endif  // COMMON_ALLOCATOR_PAGE_ARENA_H
