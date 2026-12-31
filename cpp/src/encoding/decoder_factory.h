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

#ifndef ENCODING_DECODER_FACTORY_H
#define ENCODING_DECODER_FACTORY_H

#include "alp/alp_decoder.h"
#include "camel_decoder.h"
#include "chimp_decoder.h"
#include "common/allocator/alloc_base.h"
#include "common/global.h"
#include "decoder.h"
#include "dictionary_decoder.h"
#include "double_sprintz_decoder.h"
#include "encoding/int32_rle_decoder.h"
#include "encoding/int64_rle_decoder.h"
#include "float_rle_decoder.h"
#include "float_sprintz_decoder.h"
#include "gorilla_decoder.h"
#include "gorilla_v1_decoder.h"
#include "int32_sprintz_decoder.h"
#include "int64_sprintz_decoder.h"
#include "numeric/numeric_codec.h"
#include "plain_decoder.h"
#include "rlbe_decoder.h"
#include "ts2diff_decoder.h"
#include "zigzag_decoder.h"

namespace storage {
class DecoderFactory {
    template <typename T>
    static int create(Decoder*& decoder) {
        return common::alloc_object<T>(common::MOD_DECODER_OBJ, decoder);
    }

   public:
    static int alloc_time_decoder(Decoder*& decoder) {
        return alloc_time_decoder(common::g_config_value_.time_encoding_type_,
                                  decoder);
    }

    static int alloc_time_decoder(common::TSEncoding encoding,
                                  Decoder*& decoder) {
        decoder = nullptr;
        switch (encoding) {
            case common::PLAIN:
                return create<PlainDecoder>(decoder);
            case common::TS_2DIFF:
                return create<LongTS2DIFFDecoder>(decoder);
            default:
                return common::E_INVALID_ARG;
        }
    }

    static int alloc_value_decoder(common::TSEncoding encoding,
                                   common::TSDataType data_type,
                                   Decoder*& decoder) {
        using namespace common;
        decoder = nullptr;
        if (data_type == UNKNOWN || data_type == VECTOR || data_type > STRING) {
            return E_TYPE_NOT_SUPPORTED;
        }

        if (is_numeric_block_encoding(encoding)) {
            if (!supports_numeric_block(encoding, data_type))
                return E_INVALID_ARG;
            return numeric::new_decoder(encoding, data_type, decoder);
        }

        switch (encoding) {
            case PLAIN:
                return create<PlainDecoder>(decoder);

            case DICTIONARY:
                switch (data_type) {
                    case STRING:
                    case TEXT:
                        return create<DictionaryDecoder>(decoder);
                    default:
                        return E_INVALID_ARG;
                }

            case RLE:
                switch (data_type) {
                    case BOOLEAN:
                    case INT32:
                    case DATE:
                        return create<Int32RleDecoder>(decoder);
                    case INT64:
                    case TIMESTAMP:
                        return create<Int64RleDecoder>(decoder);
                    case FLOAT:
                        return create<FloatRLEDecoder>(decoder);
                    case DOUBLE:
                        return create<DoubleRLEDecoder>(decoder);
                    default:
                        return E_INVALID_ARG;
                }

            case GORILLA:
                switch (data_type) {
                    case INT32:
                    case DATE:
                        return create<IntGorillaDecoder>(decoder);
                    case INT64:
                    case TIMESTAMP:
                        return create<LongGorillaDecoder>(decoder);
                    case FLOAT:
                        return create<FloatGorillaDecoder>(decoder);
                    case DOUBLE:
                        return create<DoubleGorillaDecoder>(decoder);
                    default:
                        return E_INVALID_ARG;
                }

            case CHIMP:
                switch (data_type) {
                    case INT32:
                    case DATE:
                        return create<IntChimpDecoder>(decoder);
                    case INT64:
                    case TIMESTAMP:
                        return create<LongChimpDecoder>(decoder);
                    case FLOAT:
                        return create<FloatChimpDecoder>(decoder);
                    case DOUBLE:
                        return create<DoubleChimpDecoder>(decoder);
                    default:
                        return E_INVALID_ARG;
                }

            case TS_2DIFF:
                switch (data_type) {
                    case INT32:
                    case DATE:
                        return create<IntTS2DIFFDecoder>(decoder);
                    case INT64:
                    case TIMESTAMP:
                        return create<LongTS2DIFFDecoder>(decoder);
                    case FLOAT:
                        return create<FloatTS2DIFFDecoder>(decoder);
                    case DOUBLE:
                        return create<DoubleTS2DIFFDecoder>(decoder);
                    default:
                        return E_INVALID_ARG;
                }

            case ZIGZAG:
                switch (data_type) {
                    case INT32:
                    case DATE:
                        return create<IntZigzagDecoder>(decoder);
                    case INT64:
                    case TIMESTAMP:
                        return create<LongZigzagDecoder>(decoder);
                    default:
                        return E_INVALID_ARG;
                }

            case SPRINTZ:
                switch (data_type) {
                    case INT32:
                    case DATE:
                        return create<Int32SprintzDecoder>(decoder);
                    case INT64:
                    case TIMESTAMP:
                        return create<Int64SprintzDecoder>(decoder);
                    case FLOAT:
                        return create<FloatSprintzDecoder>(decoder);
                    case DOUBLE:
                        return create<DoubleSprintzDecoder>(decoder);
                    default:
                        return E_INVALID_ARG;
                }

            case RLBE:
                switch (data_type) {
                    case INT32:
                    case DATE:
                        return create<IntRLBEDecoder>(decoder);
                    case INT64:
                    case TIMESTAMP:
                        return create<LongRLBEDecoder>(decoder);
                    case FLOAT:
                        return create<FloatRLBEDecoder>(decoder);
                    case DOUBLE:
                        return create<DoubleRLBEDecoder>(decoder);
                    default:
                        return E_INVALID_ARG;
                }

            case CAMEL:
                switch (data_type) {
                    case DOUBLE:
                        return create<CamelDecoder>(decoder);
                    default:
                        return E_INVALID_ARG;
                }

            case GORILLA_V1:
                switch (data_type) {
                    case FLOAT:
                        return create<FloatGorillaV1Decoder>(decoder);
                    case DOUBLE:
                        return create<DoubleGorillaV1Decoder>(decoder);
                    default:
                        return E_INVALID_ARG;
                }

            case ALP:
                switch (data_type) {
                    case FLOAT:
                        return create<FloatAlpDecoder>(decoder);
                    case DOUBLE:
                        return create<DoubleAlpDecoder>(decoder);
                    default:
                        return E_INVALID_ARG;
                }

            case DIFF:
            case BITMAP:
            case REGULAR:
            case FREQ:
                return E_NOT_SUPPORT;
            default:
                return E_INVALID_ARG;
        }
    }

    // Placement-new'ed decoders must have their destructor run before the
    // object memory is released: decoders such as Int32RleDecoder (and the
    // FLOAT/DOUBLE RLE wrappers around them) hold heap buffers that are only
    // freed by the destructor.  This mirrors EncoderFactory::free(), which
    // runs destroy() before releasing the object, so callers must not call
    // ~Decoder() themselves.
    static void free(Decoder* decoder) {
        if (decoder == nullptr) {
            return;
        }
        decoder->~Decoder();
        common::mem_free(decoder);
    }
};
}  // end namespace storage
#endif  // ENCODING_DECODER_FACTORY_H
