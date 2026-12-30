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

#ifndef TSFILE_ENCODING_NUMERIC_CODEC_H
#define TSFILE_ENCODING_NUMERIC_CODEC_H

#include "common/db_common.h"
#include "encoding/decoder.h"
#include "encoding/encoder.h"

namespace storage {
namespace numeric {

// Used by the public, inline factories. Block format details stay private to
// the library so including an SDK header does not compile every codec.
TSFILE_API int new_encoder(common::TSEncoding encoding, common::TSDataType type,
                           Encoder*& encoder);
TSFILE_API int new_decoder(common::TSEncoding encoding, common::TSDataType type,
                           Decoder*& decoder);

}  // namespace numeric
}  // namespace storage
#endif  // TSFILE_ENCODING_NUMERIC_CODEC_H
