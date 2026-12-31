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

#ifndef ENCODING_ENCODER_FACTORY_H
#define ENCODING_ENCODER_FACTORY_H

#include <cstdint>
#include <map>
#include <string>

#include "alp/alp_encoder.h"
#include "camel_encoder.h"
#include "chimp_encoder.h"
#include "common/allocator/alloc_base.h"
#include "common/global.h"
#include "dictionary_encoder.h"
#include "double_sprintz_encoder.h"
#include "encoder.h"
#include "encoding/int32_rle_encoder.h"
#include "encoding/int64_rle_encoder.h"
#include "float_rle_encoder.h"
#include "float_sprintz_encoder.h"
#include "gorilla_encoder.h"
#include "gorilla_v1_encoder.h"
#include "int32_sprintz_encoder.h"
#include "int64_sprintz_encoder.h"
#include "numeric/numeric_codec.h"
#include "plain_encoder.h"
#include "rlbe_encoder.h"
#include "ts2diff_encoder.h"
#include "utils/unicode.h"
#include "zigzag_encoder.h"

namespace storage {

class EncoderFactory {
    template <typename T>
    static int create(Encoder*& encoder) {
        return common::alloc_object<T>(common::MOD_ENCODER_OBJ, encoder);
    }

   public:
    static int alloc_time_encoder(Encoder*& encoder) {
        return alloc_time_encoder(common::g_config_value_.time_encoding_type_,
                                  encoder);
    }

    static int alloc_time_encoder(common::TSEncoding encoding,
                                  Encoder*& encoder) {
        encoder = nullptr;
        switch (encoding) {
            case common::PLAIN:
                return create<PlainEncoder>(encoder);
            case common::TS_2DIFF:
                return create<LongTS2DIFFEncoder>(encoder);
            default:
                return common::E_INVALID_ARG;
        }
    }

    static int alloc_value_encoder(common::TSEncoding encoding,
                                   common::TSDataType data_type,
                                   Encoder*& encoder) {
        using namespace common;
        encoder = nullptr;
        if (data_type == UNKNOWN || data_type == VECTOR || data_type > STRING) {
            return E_TYPE_NOT_SUPPORTED;
        }

        if (is_numeric_block_encoding(encoding)) {
            if (!supports_numeric_block(encoding, data_type))
                return E_INVALID_ARG;
            return numeric::new_encoder(encoding, data_type, encoder);
        }

        switch (encoding) {
            case PLAIN:
                return create<PlainEncoder>(encoder);

            case DICTIONARY:
                switch (data_type) {
                    case STRING:
                    case TEXT:
                        return create<DictionaryEncoder>(encoder);
                    default:
                        return E_INVALID_ARG;
                }

            case RLE:
                switch (data_type) {
                    case BOOLEAN:
                    case INT32:
                    case DATE:
                        return create<Int32RleEncoder>(encoder);
                    case INT64:
                    case TIMESTAMP:
                        return create<Int64RleEncoder>(encoder);
                    case FLOAT:
                        return create<FloatRLEEncoder>(encoder);
                    case DOUBLE:
                        return create<DoubleRLEEncoder>(encoder);
                    default:
                        return E_INVALID_ARG;
                }

            case TS_2DIFF:
                switch (data_type) {
                    case INT32:
                    case DATE:
                        return create<IntTS2DIFFEncoder>(encoder);
                    case INT64:
                    case TIMESTAMP:
                        return create<LongTS2DIFFEncoder>(encoder);
                    case FLOAT:
                        return create<FloatTS2DIFFEncoder>(encoder);
                    case DOUBLE:
                        return create<DoubleTS2DIFFEncoder>(encoder);
                    default:
                        return E_INVALID_ARG;
                }

            case GORILLA:
                switch (data_type) {
                    case INT32:
                    case DATE:
                        return create<IntGorillaEncoder>(encoder);
                    case INT64:
                    case TIMESTAMP:
                        return create<LongGorillaEncoder>(encoder);
                    case FLOAT:
                        return create<FloatGorillaEncoder>(encoder);
                    case DOUBLE:
                        return create<DoubleGorillaEncoder>(encoder);
                    default:
                        return E_INVALID_ARG;
                }

            case CHIMP:
                switch (data_type) {
                    case INT32:
                    case DATE:
                        return create<IntChimpEncoder>(encoder);
                    case INT64:
                    case TIMESTAMP:
                        return create<LongChimpEncoder>(encoder);
                    case FLOAT:
                        return create<FloatChimpEncoder>(encoder);
                    case DOUBLE:
                        return create<DoubleChimpEncoder>(encoder);
                    default:
                        return E_INVALID_ARG;
                }

            case ZIGZAG:
                switch (data_type) {
                    case INT32:
                    case DATE:
                        return create<IntZigzagEncoder>(encoder);
                    case INT64:
                    case TIMESTAMP:
                        return create<LongZigzagEncoder>(encoder);
                    default:
                        return E_INVALID_ARG;
                }

            case SPRINTZ:
                switch (data_type) {
                    case INT32:
                    case DATE:
                        return create<Int32SprintzEncoder>(encoder);
                    case INT64:
                    case TIMESTAMP:
                        return create<Int64SprintzEncoder>(encoder);
                    case FLOAT:
                        return create<FloatSprintzEncoder>(encoder);
                    case DOUBLE:
                        return create<DoubleSprintzEncoder>(encoder);
                    default:
                        return E_INVALID_ARG;
                }

            case RLBE:
                switch (data_type) {
                    case INT32:
                    case DATE:
                        return create<IntRLBEEncoder>(encoder);
                    case INT64:
                    case TIMESTAMP:
                        return create<LongRLBEEncoder>(encoder);
                    case FLOAT:
                        return create<FloatRLBEEncoder>(encoder);
                    case DOUBLE:
                        return create<DoubleRLBEEncoder>(encoder);
                    default:
                        return E_INVALID_ARG;
                }

            case CAMEL:
                switch (data_type) {
                    case DOUBLE:
                        return create<CamelEncoder>(encoder);
                    default:
                        return E_INVALID_ARG;
                }

            case GORILLA_V1:
                switch (data_type) {
                    case FLOAT:
                        return create<FloatGorillaV1Encoder>(encoder);
                    case DOUBLE:
                        return create<DoubleGorillaV1Encoder>(encoder);
                    default:
                        return E_INVALID_ARG;
                }

            case ALP:
                switch (data_type) {
                    case FLOAT:
                        return create<FloatAlpEncoder>(encoder);
                    case DOUBLE:
                        return create<DoubleAlpEncoder>(encoder);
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

    static int alloc_value_encoder(
        common::TSEncoding encoding, common::TSDataType data_type,
        const std::map<std::string, std::string>& props, Encoder*& encoder) {
        const int ret = alloc_value_encoder(encoding, data_type, encoder);
        if (ret != common::E_OK || encoding != common::TS_2DIFF ||
            (data_type != common::FLOAT && data_type != common::DOUBLE)) {
            return ret;
        }
        const auto it = props.find("max_point_number");
        if (it == props.end()) return ret;

        // Invalid text or overflow selects zero. Negative values keep the
        // encoder's default precision.
        int32_t precision;
        if (!common::parse_unicode_int32(it->second, precision)) precision = 0;
        if (precision < 0) return ret;

        if (data_type == common::FLOAT) {
            static_cast<FloatTS2DIFFEncoder*>(encoder)->set_max_point_number(
                precision);
        } else {
            static_cast<DoubleTS2DIFFEncoder*>(encoder)->set_max_point_number(
                precision);
        }
        return ret;
    }

    static void free(Encoder* encoder) {
        if (encoder == nullptr) {
            return;
        }
        encoder->destroy();
        encoder->~Encoder();
        common::mem_free(encoder);
    }
};

}  // end namespace storage
#endif  // ENCODING_ENCODER_FACTORY_H
