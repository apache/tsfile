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

#ifndef SPRINTZ_ENCODER_H
#define SPRINTZ_ENCODER_H

#include <algorithm>
#include <cstring>
#include <sstream>
#include <string>

#include "decoder.h"

namespace storage {
class SprintzEncoder : public Encoder {
   public:
    virtual ~SprintzEncoder() override = default;

    void set_predict_method(const std::string& method) {
        predict_method_ = method;
    }

    virtual void reset() override {
        byte_cache_.reset();
        is_first_cached_ = false;
        group_num_ = 0;
    }

    virtual int get_one_item_max_size() = 0;

    virtual void bit_pack() = 0;

   protected:
    SprintzEncoder()
        : block_size_(kBlockSize),
          group_max_(16),
          group_num_(0),
          bit_width_(0),
          byte_cache_(1024, common::MOD_ENCODER_OBJ),
          predict_method_("fire"),
          is_first_cached_(false) {}

    enum { kBlockSize = 8, kFullBlockSize = kBlockSize + 1 };

    int flush_cached_bytes(common::ByteStream& out_stream) {
        int ret = common::E_OK;
        if (byte_cache_.total_size() > 0) {
            if (RET_FAIL(common::SerializationUtil::chunk_read_all_data(
                    byte_cache_, out_stream))) {
                return ret;
            }
        }
        byte_cache_.reset();
        group_num_ = 0;
        return ret;
    }

    // Consume pending + full 9-value blocks directly from caller storage so
    // batch callers avoid per-value dispatch and retain only the 0..8 tail.
    template <typename T, typename EmitBlockFn>
    int batch_encode_integer(const T* values, uint32_t count, T* pending,
                             int& pending_count,
                             common::ByteStream& out_stream,
                             EmitBlockFn&& emit_block) {
        if (count == 0) {
            return common::E_OK;
        }
        if (values == nullptr) {
            return common::E_INVALID_ARG;
        }
        uint32_t offset = 0;
        if (pending_count > 0) {
            const uint32_t need =
                static_cast<uint32_t>(kFullBlockSize - pending_count);
            const uint32_t copy = std::min(count, need);
            std::memcpy(pending + pending_count, values,
                        static_cast<size_t>(copy) * sizeof(T));
            pending_count += static_cast<int>(copy);
            offset += copy;
            if (pending_count == kFullBlockSize) {
                int ret = emit_block(pending, out_stream);
                pending_count = 0;
                is_first_cached_ = false;
                if (ret != common::E_OK) {
                    return ret;
                }
            }
        }
        while (count - offset >= static_cast<uint32_t>(kFullBlockSize)) {
            int ret = emit_block(values + offset, out_stream);
            if (ret != common::E_OK) {
                return ret;
            }
            offset += static_cast<uint32_t>(kFullBlockSize);
        }
        const uint32_t rem = count - offset;
        if (rem > 0) {
            std::memcpy(pending, values + offset,
                        static_cast<size_t>(rem) * sizeof(T));
            pending_count = static_cast<int>(rem);
            is_first_cached_ = true;
        }
        return common::E_OK;
    }

   protected:
    int block_size_;  // Size of each compressed block, default 8
    int group_max_;   // Maximum number of groups, default 16
    int group_num_;   // Current group count
    int bit_width_;   // Current bit width being used
    common::ByteStream byte_cache_{};
    std::string
        predict_method_{};  // Prediction method, e.g. "delta", "fire", etc.
    bool is_first_cached_;  // Whether the first value has been cached
};
}  // namespace storage

#endif  // SPRINTZ_ENCODER_H
