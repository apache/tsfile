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

package org.apache.tsfile.encoding.encoder;

import org.apache.tsfile.common.conf.TSFileConfig;

import java.io.ByteArrayOutputStream;

/** Double-precision Gorilla V1 encoder with merged control/header/payload bit writes. */
public class DoublePrecisionEncoderV1 extends GorillaEncoderV1 {

  private static final int NEW_WINDOW_HEADER_BITS =
      2 + TSFileConfig.LEADING_ZERO_BITS_LENGTH_64BIT + TSFileConfig.DOUBLE_VALUE_LENGTH;
  private static final int NEW_WINDOW_CONTROL_SHIFT =
      TSFileConfig.LEADING_ZERO_BITS_LENGTH_64BIT + TSFileConfig.DOUBLE_VALUE_LENGTH;
  private static final int NEW_WINDOW_MAX_MERGED_PAYLOAD = Long.SIZE - NEW_WINDOW_HEADER_BITS;

  private long preValue;

  public DoublePrecisionEncoderV1() {}

  @Override
  public void encode(double value, ByteArrayOutputStream out) {
    long nextValue = Double.doubleToLongBits(value);
    if (!flag) {
      flag = true;
      preValue = nextValue;
      leadingZeroNum = Long.numberOfLeadingZeros(nextValue);
      tailingZeroNum = Long.numberOfTrailingZeros(nextValue);
      writeFirstLongLE(nextValue);
      return;
    }

    long xor = nextValue ^ preValue;
    if (xor == 0L) {
      writeBit(false, out);
      return;
    }

    int lzTmp = Long.numberOfLeadingZeros(xor);
    int tzTmp = Long.numberOfTrailingZeros(xor);
    if (lzTmp >= leadingZeroNum && tzTmp >= tailingZeroNum) {
      int sigBits = TSFileConfig.VALUE_BITS_LENGTH_64BIT - leadingZeroNum - tailingZeroNum;
      long payload = xor >>> tailingZeroNum;
      if (sigBits <= Long.SIZE - 2) {
        writeCleanBits((2L << sigBits) | payload, sigBits + 2, out);
      } else {
        writeCleanBits(2L, 2, out);
        writeCleanBits(payload, sigBits, out);
      }
    } else {
      int sigBits = TSFileConfig.VALUE_BITS_LENGTH_64BIT - lzTmp - tzTmp;
      long header =
          (3L << NEW_WINDOW_CONTROL_SHIFT)
              | ((long) lzTmp << TSFileConfig.DOUBLE_VALUE_LENGTH)
              | sigBits;
      long payload = xor >>> tzTmp;
      if (sigBits <= NEW_WINDOW_MAX_MERGED_PAYLOAD) {
        writeCleanBits((header << sigBits) | payload, NEW_WINDOW_HEADER_BITS + sigBits, out);
      } else {
        writeCleanBits(header, NEW_WINDOW_HEADER_BITS, out);
        writeCleanBits(payload, sigBits, out);
      }
    }

    preValue = nextValue;
    leadingZeroNum = Long.numberOfLeadingZeros(nextValue);
    tailingZeroNum = Long.numberOfTrailingZeros(nextValue);
  }

  @Override
  public void flush(ByteArrayOutputStream out) {
    encode(Double.NaN, out);
    clearBuffer(out);
    reset();
  }

  @Override
  public int getOneItemMaxSize() {
    return 10;
  }

  @Override
  public long getMaxByteSize() {
    return 20;
  }
}
