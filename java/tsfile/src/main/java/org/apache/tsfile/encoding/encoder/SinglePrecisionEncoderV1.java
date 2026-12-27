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

/** Single-precision Gorilla V1 encoder with single-call merged bit writes across all branches. */
public class SinglePrecisionEncoderV1 extends GorillaEncoderV1 {

  private static final int NEW_WINDOW_HEADER_BITS =
      2 + TSFileConfig.LEADING_ZERO_BITS_LENGTH_32BIT + TSFileConfig.FLOAT_VALUE_LENGTH;
  private static final int NEW_WINDOW_CONTROL_SHIFT =
      TSFileConfig.LEADING_ZERO_BITS_LENGTH_32BIT + TSFileConfig.FLOAT_VALUE_LENGTH;

  private int preValue;

  public SinglePrecisionEncoderV1() {}

  @Override
  public void encode(float value, ByteArrayOutputStream out) {
    int nextValue = Float.floatToIntBits(value);
    if (!flag) {
      flag = true;
      preValue = nextValue;
      leadingZeroNum = Integer.numberOfLeadingZeros(nextValue);
      tailingZeroNum = Integer.numberOfTrailingZeros(nextValue);
      writeFirstIntLE(nextValue);
      return;
    }

    int xor = nextValue ^ preValue;
    if (xor == 0) {
      writeBit(false, out);
      return;
    }

    int lzTmp = Integer.numberOfLeadingZeros(xor);
    int tzTmp = Integer.numberOfTrailingZeros(xor);
    if (lzTmp >= leadingZeroNum && tzTmp >= tailingZeroNum) {
      int sigBits = TSFileConfig.VALUE_BITS_LENGTH_32BIT - leadingZeroNum - tailingZeroNum;
      long payload = Integer.toUnsignedLong(xor) >>> tailingZeroNum;
      writeCleanBits((2L << sigBits) | payload, sigBits + 2, out);
    } else {
      int sigBits = TSFileConfig.VALUE_BITS_LENGTH_32BIT - lzTmp - tzTmp;
      long header =
          (3L << NEW_WINDOW_CONTROL_SHIFT)
              | ((long) lzTmp << TSFileConfig.FLOAT_VALUE_LENGTH)
              | sigBits;
      long payload = Integer.toUnsignedLong(xor) >>> tzTmp;
      writeCleanBits((header << sigBits) | payload, NEW_WINDOW_HEADER_BITS + sigBits, out);
    }

    preValue = nextValue;
    leadingZeroNum = Integer.numberOfLeadingZeros(nextValue);
    tailingZeroNum = Integer.numberOfTrailingZeros(nextValue);
  }

  @Override
  public void flush(ByteArrayOutputStream out) {
    encode(Float.NaN, out);
    clearBuffer(out);
    reset();
  }

  @Override
  public int getOneItemMaxSize() {
    return 6;
  }

  @Override
  public long getMaxByteSize() {
    return 12;
  }
}
