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

#include "encoding/numeric/numeric_codec.h"

#include "common/allocator/alloc_base.h"
#include "encoding/numeric/block.h"

namespace storage {
namespace numeric {
namespace {

using common::ByteStream;
using common::TSDataType;
using common::TSEncoding;

void encode(TSEncoding codec, TSDataType type, const Words& values,
            Writer& out) {
    switch (codec) {
        case common::DBP:
        case common::FASTPFOR:
        case common::LECO:
        case common::SIMPLE8B:
        case common::SVB:
            return encode_integer(codec, values, width(type), out);
        case common::ELF:
        case common::ELF_PLUS:
        case common::PONGO:
        case common::BUFF:
        case common::CORAD:
            return encode_floating(codec, values, out);
        case common::FPC:
        case common::PFPC:
        case common::FPCMP_R:
        case common::FPCMP_S:
        case common::SPDP:
        case common::FPZIP:
            return encode_prediction(codec, values, out);
        case common::BOS:
        case common::RANS8_NATIVE:
            return encode_adaptive(codec, values, type, out);
        default:
            throw InvalidBlock();
    }
}

void decode(TSEncoding codec, TSDataType type, Reader& in, Words& values) {
    switch (codec) {
        case common::DBP:
        case common::FASTPFOR:
        case common::LECO:
        case common::SIMPLE8B:
        case common::SVB:
            return decode_integer(codec, in, values, width(type));
        case common::ELF:
        case common::ELF_PLUS:
        case common::PONGO:
        case common::BUFF:
        case common::CORAD:
            return decode_floating(codec, in, values);
        case common::FPC:
        case common::PFPC:
        case common::FPCMP_R:
        case common::FPCMP_S:
        case common::SPDP:
        case common::FPZIP:
            return decode_prediction(codec, in, values);
        case common::BOS:
        case common::RANS8_NATIVE:
            return decode_adaptive(codec, in, values, type);
        default:
            throw InvalidBlock();
    }
}

class BlockEncoder final : public Encoder {
   public:
    void init(TSEncoding codec, TSDataType type) {
        codec_ = codec;
        type_ = type;
    }

    // A page reset can leave thousands of idle columns in the writer.
    // Release their storage, but keep it across block flushes within a page.
    void reset() override { Words().swap(values_); }
    void destroy() override { reset(); }

    int get_max_byte_size() override {
        // A block flush retains the scratch space, including for 32-bit
        // columns.
        const size_t pending =
            values_.empty() ? 0 : HEADER + values_.size() * width(type_);
        return static_cast<int>(
            std::max(pending, values_.capacity() * sizeof(uint64_t)));
    }

    int encode(bool, ByteStream&) override { return common::E_TYPE_NOT_MATCH; }
    int encode(common::String, ByteStream&) override {
        return common::E_TYPE_NOT_MATCH;
    }
    int encode(int32_t value, ByteStream& out) override {
        if (type_ != common::INT32 && type_ != common::DATE)
            return common::E_TYPE_NOT_MATCH;
        return append(static_cast<uint32_t>(value), out);
    }
    int encode(int64_t value, ByteStream& out) override {
        if (type_ != common::INT64 && type_ != common::TIMESTAMP)
            return common::E_TYPE_NOT_MATCH;
        return append(static_cast<uint64_t>(value), out);
    }
    int encode(float value, ByteStream& out) override {
        if (type_ != common::FLOAT) return common::E_TYPE_NOT_MATCH;
        return append(copy_bits<uint32_t>(value), out);
    }
    int encode(double value, ByteStream& out) override {
        if (type_ != common::DOUBLE) return common::E_TYPE_NOT_MATCH;
        return append(copy_bits<uint64_t>(value), out);
    }

    int flush(ByteStream& out) override {
        if (values_.empty()) return common::E_OK;
        try {
            size_t n = values_.size();
            size_t raw_size = n * width(type_);
            Writer payload(raw_size);
            numeric::encode(codec_, type_, values_, payload);
            bool raw = payload.size() >= raw_size;
            size_t length = raw ? raw_size : payload.size();
            Writer block(HEADER + length);
            block.octet(VERSION);
            block.octet(raw ? 1 : 0);
            block.put(n, 16);
            block.put(length, 16);
            if (raw) {
                block.raw(values_, width(type_));
            } else {
                block.append(payload.bytes());
            }
            const int ret = out.write_buf(block.bytes().data(),
                                          static_cast<uint32_t>(block.size()));
            if (ret == common::E_OK) values_.clear();
            return ret;
        } catch (const std::bad_alloc&) {
            return common::E_OOM;
        } catch (const InvalidBlock&) {
            return common::E_ENCODE_ERR;
        }
    }

   private:
    int append(uint64_t value, ByteStream& out) {
        if (values_.size() == CAPACITY) return common::E_ENCODE_ERR;
        try {
            values_.push_back(value);
        } catch (const std::bad_alloc&) {
            return common::E_OOM;
        }
        return values_.size() == CAPACITY ? flush(out) : common::E_OK;
    }
    TSEncoding codec_ = common::INVALID_ENCODING;
    TSDataType type_ = common::UNKNOWN;
    Words values_;
};

void read_bytes(ByteStream& in, uint8_t* dest, uint32_t length) {
    require(length <= in.remaining_size());
    uint32_t bytes = 0;
    require(in.read_buf(dest, length, bytes) == common::E_OK &&
            bytes == length);
}

class BlockDecoder final : public Decoder {
   public:
    void init(TSEncoding codec, TSDataType type) {
        codec_ = codec;
        type_ = type;
    }
    bool owns_resources() const override { return true; }
    void destroy() override {
        reset();
        Words().swap(values_);
    }
    void reset() override {
        values_.clear();
        pos_ = 0;
    }
    bool has_remaining(const ByteStream& in) override {
        return pos_ < values_.size() || in.has_remaining();
    }
    int read_boolean(bool&, ByteStream&) override {
        return common::E_TYPE_NOT_MATCH;
    }
    int read_String(common::String&, common::PageArena&, ByteStream&) override {
        return common::E_TYPE_NOT_MATCH;
    }
    int read_int32(int32_t& value, ByteStream& in) override {
        if (type_ != common::INT32 && type_ != common::DATE)
            return common::E_TYPE_NOT_MATCH;
        return next<uint32_t>(value, in);
    }
    int read_int64(int64_t& value, ByteStream& in) override {
        if (type_ != common::INT64 && type_ != common::TIMESTAMP)
            return common::E_TYPE_NOT_MATCH;
        return next<uint64_t>(value, in);
    }
    int read_float(float& value, ByteStream& in) override {
        if (type_ != common::FLOAT) return common::E_TYPE_NOT_MATCH;
        return next<uint32_t>(value, in);
    }
    int read_double(double& value, ByteStream& in) override {
        if (type_ != common::DOUBLE) return common::E_TYPE_NOT_MATCH;
        return next<uint64_t>(value, in);
    }

   private:
    void load(ByteStream& in) {
        uint8_t h[HEADER];
        read_bytes(in, h, HEADER);
        const size_t n = h[2] | (h[3] << 8);
        const uint32_t len = h[4] | (h[5] << 8);
        const size_t raw = n * width(type_);
        require(h[0] == VERSION && n > 0 && n <= CAPACITY && len > 0);
        require(h[1] == 0 ? len < raw : h[1] == 1 && len == raw);
        values_.resize(n);
        if (h[1] && width(type_) == 8 && little_endian()) {
            read_bytes(in, reinterpret_cast<uint8_t*>(values_.data()), len);
            pos_ = 0;
            return;
        }
        Bytes bytes(len);
        read_bytes(in, bytes.data(), len);
        Reader fields(bytes);
        if (h[1]) {
            for (uint64_t& v : values_) v = fields.get(8 * width(type_));
        } else {
            numeric::decode(codec_, type_, fields, values_);
            if (width(type_) == 4) {
                for (uint64_t v : values_) require(v <= UINT32_MAX);
            }
        }
        fields.finish();
        pos_ = 0;
    }

    template <typename Word, typename T>
    int next(T& value, ByteStream& in) {
        if (pos_ == values_.size()) {
            try {
                load(in);
            } catch (const std::bad_alloc&) {
                reset();
                return common::E_OOM;
            } catch (const InvalidBlock&) {
                reset();
                return common::E_DECODE_ERR;
            }
        }
        value = copy_bits<T>(static_cast<Word>(values_[pos_++]));
        return common::E_OK;
    }
    TSEncoding codec_ = common::INVALID_ENCODING;
    TSDataType type_ = common::UNKNOWN;
    Words values_;
    size_t pos_ = 0;
};

}  // namespace

int new_encoder(TSEncoding encoding, TSDataType type, Encoder*& encoder) {
    encoder = nullptr;
    if (!common::supports_numeric_block(encoding, type))
        return common::E_INVALID_ARG;
    BlockEncoder* instance = nullptr;
    const int ret =
        common::alloc_object<BlockEncoder>(common::MOD_ENCODER_OBJ, instance);
    if (ret == common::E_OK) {
        instance->init(encoding, type);
        encoder = instance;
    }
    return ret;
}

int new_decoder(TSEncoding encoding, TSDataType type, Decoder*& decoder) {
    decoder = nullptr;
    if (!common::supports_numeric_block(encoding, type))
        return common::E_INVALID_ARG;
    BlockDecoder* instance = nullptr;
    const int ret =
        common::alloc_object<BlockDecoder>(common::MOD_DECODER_OBJ, instance);
    if (ret == common::E_OK) {
        instance->init(encoding, type);
        decoder = instance;
    }
    return ret;
}

}  // namespace numeric
}  // namespace storage
