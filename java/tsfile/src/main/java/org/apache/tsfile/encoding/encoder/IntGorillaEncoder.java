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

import java.io.ByteArrayOutputStream;

import static org.apache.tsfile.common.conf.TSFileConfig.GORILLA_ENCODING_ENDING_INTEGER;
import static org.apache.tsfile.common.conf.TSFileConfig.LEADING_ZERO_BITS_LENGTH_32BIT;
import static org.apache.tsfile.common.conf.TSFileConfig.MEANINGFUL_XOR_BITS_LENGTH_32BIT;
import static org.apache.tsfile.common.conf.TSFileConfig.VALUE_BITS_LENGTH_32BIT;

/** 32-bit Gorilla V2 encoder with single-call merged bit writes across all branches. */
public class IntGorillaEncoder extends GorillaEncoderV2 {

  private static final int ONE_ITEM_MAX_SIZE =
      (2
                  + LEADING_ZERO_BITS_LENGTH_32BIT
                  + MEANINGFUL_XOR_BITS_LENGTH_32BIT
                  + VALUE_BITS_LENGTH_32BIT)
              / Byte.SIZE
          + 1;
  private static final int NEW_WINDOW_CONTROL_SHIFT =
      LEADING_ZERO_BITS_LENGTH_32BIT + MEANINGFUL_XOR_BITS_LENGTH_32BIT;
  private static final int NEW_WINDOW_HEADER_BITS = 2 + NEW_WINDOW_CONTROL_SHIFT;

  private int storedValue = 0;

  // Bit mask of the currently stored Gorilla window. A non-zero xor that is a subset of this
  // mask reuses the window without computing leading/trailing zero counts.
  private int storedMask;

  @Override
  public final int getOneItemMaxSize() {
    return ONE_ITEM_MAX_SIZE;
  }

  @Override
  public final void encode(int value, ByteArrayOutputStream out) {
    if (firstValueWasWritten) {
      compressValue(value, out);
    } else {
      storedValue = value;
      writeCleanBits(Integer.toUnsignedLong(value), VALUE_BITS_LENGTH_32BIT, out);
      firstValueWasWritten = true;
    }
  }

  @Override
  public void flush(ByteArrayOutputStream out) {
    encode(GORILLA_ENCODING_ENDING_INTEGER, out);
    flushRemainingBits(out);
    reset();
  }

  @Override
  protected void reset() {
    super.reset();
    storedValue = 0;
    storedMask = 0;
  }

  private void compressValue(int value, ByteArrayOutputStream out) {
    int xor = storedValue ^ value;
    storedValue = value;

    if (xor == 0) {
      skipBit(out);
      return;
    }

    if ((xor & ~storedMask) == 0) {
      int sigBits = VALUE_BITS_LENGTH_32BIT - storedLeadingZeros - storedTrailingZeros;
      long payload = Integer.toUnsignedLong(xor) >>> storedTrailingZeros;
      writeCleanBits((2L << sigBits) | payload, sigBits + 2, out);
    } else {
      int leadingZeros = Integer.numberOfLeadingZeros(xor);
      int trailingZeros = Integer.numberOfTrailingZeros(xor);
      int sigBits = VALUE_BITS_LENGTH_32BIT - leadingZeros - trailingZeros;
      long header =
          (3L << NEW_WINDOW_CONTROL_SHIFT)
              | ((long) leadingZeros << MEANINGFUL_XOR_BITS_LENGTH_32BIT)
              | (sigBits - 1);
      long payload = Integer.toUnsignedLong(xor) >>> trailingZeros;
      writeCleanBits((header << sigBits) | payload, NEW_WINDOW_HEADER_BITS + sigBits, out);
      storedLeadingZeros = leadingZeros;
      storedTrailingZeros = trailingZeros;
      storedMask = sigBits == VALUE_BITS_LENGTH_32BIT ? -1 : ((1 << sigBits) - 1) << trailingZeros;
    }
  }
}
