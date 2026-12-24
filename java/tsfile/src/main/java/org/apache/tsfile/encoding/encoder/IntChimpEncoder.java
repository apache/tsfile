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

import org.apache.tsfile.file.metadata.enums.TSEncoding;

import java.io.ByteArrayOutputStream;
import java.util.Arrays;

import static org.apache.tsfile.common.conf.TSFileConfig.LEADING_ZERO_BITS_LENGTH_32BIT;
import static org.apache.tsfile.common.conf.TSFileConfig.MEANINGFUL_XOR_BITS_LENGTH_32BIT;
import static org.apache.tsfile.common.conf.TSFileConfig.VALUE_BITS_LENGTH_32BIT;

/**
 * High-throughput 32-bit Chimp128-style encoder with zero-allocation epoch reset and single-call
 * bit writes.
 */
public class IntChimpEncoder extends GorillaEncoderV2 {

  private static final int PREVIOUS_VALUES = 64;
  private static final int INDEX_MASK = PREVIOUS_VALUES - 1;
  private static final int PREVIOUS_VALUES_LOG2 = 6;
  private static final int THRESHOLD = 5 + PREVIOUS_VALUES_LOG2;
  private static final int SET_LSB = (1 << (THRESHOLD + 1)) - 1;
  private static final int INDICES_SIZE = 1 << (THRESHOLD + 1);
  private static final int CASE_ZERO_METADATA_LENGTH = PREVIOUS_VALUES_LOG2 + 2;
  private static final int CASE_ONE_METADATA_LENGTH = PREVIOUS_VALUES_LOG2 + 10;
  private static final int EPOCH_RESET_LIMIT = 1 << 30;

  private static final int ONE_ITEM_MAX_SIZE =
      (2
                  + LEADING_ZERO_BITS_LENGTH_32BIT
                  + MEANINGFUL_XOR_BITS_LENGTH_32BIT
                  + VALUE_BITS_LENGTH_32BIT)
              / Byte.SIZE
          + 1;

  protected static final short[] LEADING_REPRESENTATION = {
    0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6, 7, 7, 7, 7, 7, 7, 7, 7,
    7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7
  };

  protected static final short[] LEADING_ROUND = {
    0, 0, 0, 0, 0, 0, 0, 0, 8, 8, 8, 8, 12, 12, 12, 12, 16, 16, 18, 18, 20, 20, 22, 22, 24, 24, 24,
    24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24,
    24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24
  };

  // Packs (LEADING_ROUND[nlz] << 3) | LEADING_REPRESENTATION[nlz] into one 64-byte cache line.
  private static final short[] LEADING_PACKED = new short[64];

  static {
    for (int i = 0; i < 64; i++) {
      LEADING_PACKED[i] = (short) ((LEADING_ROUND[i] << 3) | LEADING_REPRESENTATION[i]);
    }
  }

  private final int[] storedValues = new int[PREVIOUS_VALUES];
  private final int[] indices = new int[INDICES_SIZE];
  // Starts at PREVIOUS_VALUES so zero-initialized slots are strictly outside the active window.
  private int index = PREVIOUS_VALUES;
  private int current = 0;

  public IntChimpEncoder() {
    this.setType(TSEncoding.CHIMP);
  }

  @Override
  public final int getOneItemMaxSize() {
    return ONE_ITEM_MAX_SIZE;
  }

  @Override
  protected void reset() {
    super.reset();
    this.current = 0;
    int nextBase = (this.index + PREVIOUS_VALUES + INDEX_MASK) & ~INDEX_MASK;
    if (nextBase < 0 || nextBase > EPOCH_RESET_LIMIT) {
      Arrays.fill(this.indices, 0);
      nextBase = PREVIOUS_VALUES;
    }
    this.index = nextBase;
  }

  @Override
  public void flush(ByteArrayOutputStream out) {
    encode(Integer.MIN_VALUE, out);
    flushRemainingBits(out);
    reset();
  }

  @Override
  public final void encode(int value, ByteArrayOutputStream out) {
    if (firstValueWasWritten) {
      compressValue(value, out);
    } else {
      storedValues[0] = value;
      writeCleanBits(Integer.toUnsignedLong(value), VALUE_BITS_LENGTH_32BIT, out);
      indices[value & SET_LSB] = index;
      firstValueWasWritten = true;
    }
  }

  private void compressValue(int value, ByteArrayOutputStream out) {
    int key = value & SET_LSB;
    int currIndex = indices[key];
    int xor;
    int previousIndex;
    int trailingZeros = 0;

    if ((index - currIndex) < PREVIOUS_VALUES) {
      int candidateSlot = currIndex & INDEX_MASK;
      int tempXor = value ^ storedValues[candidateSlot];
      trailingZeros = Integer.numberOfTrailingZeros(tempXor);
      if (trailingZeros > THRESHOLD) {
        previousIndex = candidateSlot;
        xor = tempXor;
      } else {
        previousIndex = current;
        xor = storedValues[current] ^ value;
      }
    } else {
      previousIndex = current;
      xor = storedValues[current] ^ value;
    }

    if (xor == 0) {
      writeCleanBits(previousIndex, CASE_ZERO_METADATA_LENGTH, out);
      storedLeadingZeros = VALUE_BITS_LENGTH_32BIT + 1;
    } else {
      int packed = LEADING_PACKED[Integer.numberOfLeadingZeros(xor)];
      int leadingZeros = packed >>> 3;
      int leadingRep = packed & 7;

      if (trailingZeros > THRESHOLD) {
        int sigBits = VALUE_BITS_LENGTH_32BIT - leadingZeros - trailingZeros;
        long meta =
            ((long) (PREVIOUS_VALUES + previousIndex) << 8) | ((long) leadingRep << 5) | sigBits;
        long payload = Integer.toUnsignedLong(xor) >>> trailingZeros;
        writeCleanBits((meta << sigBits) | payload, CASE_ONE_METADATA_LENGTH + sigBits, out);
        storedLeadingZeros = VALUE_BITS_LENGTH_32BIT + 1;
      } else if (leadingZeros == storedLeadingZeros) {
        int sigBits = VALUE_BITS_LENGTH_32BIT - leadingZeros;
        writeCleanBits((2L << sigBits) | Integer.toUnsignedLong(xor), 2 + sigBits, out);
      } else {
        storedLeadingZeros = leadingZeros;
        int sigBits = VALUE_BITS_LENGTH_32BIT - leadingZeros;
        writeCleanBits(
            ((24L | leadingRep) << sigBits) | Integer.toUnsignedLong(xor), 5 + sigBits, out);
      }
    }

    current = (current + 1) & INDEX_MASK;
    storedValues[current] = value;
    index++;
    indices[key] = index;
  }

  @Override
  public long getRetainedByteSize() {
    return (long) storedValues.length * Integer.BYTES + (long) indices.length * Integer.BYTES;
  }
}
