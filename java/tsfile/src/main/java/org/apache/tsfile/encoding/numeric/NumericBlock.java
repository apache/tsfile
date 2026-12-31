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

package org.apache.tsfile.encoding.numeric;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;

import java.util.Collections;

import static org.apache.tsfile.encoding.numeric.BitInput.require;

/** Common representation is an unsigned word, with zero extension for 32-bit types. */
final class NumericBlock {
  static final int VERSION = 1;
  static final int CAPACITY = 1024;
  static final int HEADER = 6;

  private NumericBlock() {}

  static boolean supports(TSEncoding encoding, TSDataType type) {
    return encoding.isNumericBlock()
        && TSEncoding.TYPE_SUPPORTED_ENCODINGS
            .getOrDefault(type, Collections.emptySet())
            .contains(encoding);
  }

  static int width(TSDataType type) {
    return type == TSDataType.FLOAT || type == TSDataType.INT32 || type == TSDataType.DATE ? 4 : 8;
  }

  static int bits(long x) {
    return Long.SIZE - Long.numberOfLeadingZeros(x);
  }

  static long zigzag(long x) {
    return (x << 1) ^ (x >> 63);
  }

  static long signed(long x) {
    return (x >>> 1) ^ -(x & 1);
  }

  static byte[] encode(TSEncoding encoding, TSDataType type, long[] words, int n) {
    int width = width(type);
    BitOutput out = new BitOutput(n * width);
    switch (encoding) {
      case DBP, FASTPFOR, LECO, SIMPLE8B, SVB ->
          IntegerCodecs.encode(encoding, words, n, width, out);
      case ELF, ELF_PLUS, PONGO, BUFF, CORAD -> FloatingCodecs.encode(encoding, words, n, out);
      case FPC, PFPC, FPCMP_R, FPCMP_S, FPZIP, SPDP ->
          PredictionCodecs.encode(encoding, words, n, out);
      case BOS, RANS8_NATIVE -> AdaptiveCodecs.encode(encoding, words, n, type, out);
      default -> throw new AssertionError(encoding);
    }
    return out.bytes();
  }

  static void decode(TSEncoding encoding, TSDataType type, BitInput in, long[] words, int n) {
    int width = width(type);
    switch (encoding) {
      case DBP, FASTPFOR, LECO, SIMPLE8B, SVB ->
          IntegerCodecs.decode(encoding, in, words, n, width);
      case ELF, ELF_PLUS, PONGO, BUFF, CORAD -> FloatingCodecs.decode(encoding, in, words, n);
      case FPC, PFPC, FPCMP_R, FPCMP_S, FPZIP, SPDP ->
          PredictionCodecs.decode(encoding, in, words, n);
      case BOS, RANS8_NATIVE -> AdaptiveCodecs.decode(encoding, in, words, n, type);
      default -> throw new AssertionError(encoding);
    }
    if (width == 4) {
      for (int i = 0; i < n; i++) {
        require((words[i] >>> 32) == 0);
      }
    }
  }
}
