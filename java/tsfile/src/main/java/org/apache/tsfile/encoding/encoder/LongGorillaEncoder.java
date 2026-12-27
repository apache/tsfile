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

import static org.apache.tsfile.common.conf.TSFileConfig.GORILLA_ENCODING_ENDING_LONG;
import static org.apache.tsfile.common.conf.TSFileConfig.LEADING_ZERO_BITS_LENGTH_64BIT;
import static org.apache.tsfile.common.conf.TSFileConfig.MEANINGFUL_XOR_BITS_LENGTH_64BIT;
import static org.apache.tsfile.common.conf.TSFileConfig.VALUE_BITS_LENGTH_64BIT;

/** 64-bit Gorilla V2 encoder with merged control/metadata/payload bit writes. */
public class LongGorillaEncoder extends GorillaEncoderV2 {

  private static final int ONE_ITEM_MAX_SIZE =
      (2
                  + LEADING_ZERO_BITS_LENGTH_64BIT
                  + MEANINGFUL_XOR_BITS_LENGTH_64BIT
                  + VALUE_BITS_LENGTH_64BIT)
              / Byte.SIZE
          + 1;
  private static final int NEW_WINDOW_CONTROL_SHIFT =
      LEADING_ZERO_BITS_LENGTH_64BIT + MEANINGFUL_XOR_BITS_LENGTH_64BIT;
  private static final int NEW_WINDOW_HEADER_BITS = 2 + NEW_WINDOW_CONTROL_SHIFT;
  private static final int NEW_WINDOW_MAX_MERGED_PAYLOAD = Long.SIZE - NEW_WINDOW_HEADER_BITS;

  private long storedValue = 0L;

  // Bit mask of the currently stored Gorilla window. A non-zero xor that is a subset of this
  // mask reuses the window without computing leading/trailing zero counts.
  private long storedMask;

  @Override
  public final int getOneItemMaxSize() {
    return ONE_ITEM_MAX_SIZE;
  }

  @Override
  public final void encode(long value, ByteArrayOutputStream out) {
    if (firstValueWasWritten) {
      compressValue(value, out);
    } else {
      storedValue = value;
      writeCleanBits(value, VALUE_BITS_LENGTH_64BIT, out);
      firstValueWasWritten = true;
    }
  }

  @Override
  public void flush(ByteArrayOutputStream out) {
    encode(GORILLA_ENCODING_ENDING_LONG, out);
    flushRemainingBits(out);
    reset();
  }

  @Override
  protected void reset() {
    super.reset();
    storedValue = 0L;
    storedMask = 0L;
  }

  private void compressValue(long value, ByteArrayOutputStream out) {
    long xor = storedValue ^ value;
    storedValue = value;

    if (xor == 0L) {
      skipBit(out);
      return;
    }

    if ((xor & ~storedMask) == 0L) {
      int sigBits = VALUE_BITS_LENGTH_64BIT - storedLeadingZeros - storedTrailingZeros;
      long payload = xor >>> storedTrailingZeros;
      if (sigBits <= Long.SIZE - 2) {
        writeCleanBits((2L << sigBits) | payload, sigBits + 2, out);
      } else {
        writeCleanBits(2L, 2, out);
        writeCleanBits(payload, sigBits, out);
      }
    } else {
      int leadingZeros = Long.numberOfLeadingZeros(xor);
      int trailingZeros = Long.numberOfTrailingZeros(xor);
      int sigBits = VALUE_BITS_LENGTH_64BIT - leadingZeros - trailingZeros;
      long header =
          (3L << NEW_WINDOW_CONTROL_SHIFT)
              | ((long) leadingZeros << MEANINGFUL_XOR_BITS_LENGTH_64BIT)
              | (sigBits - 1);
      long payload = xor >>> trailingZeros;
      if (sigBits <= NEW_WINDOW_MAX_MERGED_PAYLOAD) {
        writeCleanBits((header << sigBits) | payload, NEW_WINDOW_HEADER_BITS + sigBits, out);
      } else {
        writeCleanBits(header, NEW_WINDOW_HEADER_BITS, out);
        writeCleanBits(payload, sigBits, out);
      }
      storedLeadingZeros = leadingZeros;
      storedTrailingZeros = trailingZeros;
      storedMask =
          sigBits == VALUE_BITS_LENGTH_64BIT ? -1L : ((1L << sigBits) - 1L) << trailingZeros;
    }
  }
}
