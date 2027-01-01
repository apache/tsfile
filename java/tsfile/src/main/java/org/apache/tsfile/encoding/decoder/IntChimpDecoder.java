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

package org.apache.tsfile.encoding.decoder;

import org.apache.tsfile.file.metadata.enums.TSEncoding;

import java.nio.ByteBuffer;

import static org.apache.tsfile.common.conf.TSFileConfig.VALUE_BITS_LENGTH_32BIT;

/**
 * This class includes code modified from Panagiotis Liakos chimp project.
 *
 * <p>Copyright: 2022- Panagiotis Liakos, Katia Papakonstantinopoulou and Yannis Kotidis
 *
 * <p>Project page: https://github.com/panagiotisl/chimp
 *
 * <p>License: http://www.apache.org/licenses/LICENSE-2.0
 */
public class IntChimpDecoder extends GorillaDecoderV2 {

  private static final short[] LEADING_REPRESENTATION = {0, 8, 12, 16, 18, 20, 22, 24};
  private static final int PREVIOUS_VALUES = 64;
  private static final int PREVIOUS_VALUES_LOG2 = (int) (Math.log(PREVIOUS_VALUES) / Math.log(2));
  private static final int CASE_ONE_METADATA_LENGTH = PREVIOUS_VALUES_LOG2 + 8;

  protected int storedValue = 0;
  protected int storedValues[] = new int[PREVIOUS_VALUES];
  protected int current = 0;

  public IntChimpDecoder() {
    this.setType(TSEncoding.CHIMP);
    this.hasNext = true;
    firstValueWasRead = false;
    storedLeadingZeros = Integer.MAX_VALUE;
    storedTrailingZeros = 0;
    this.current = 0;
    this.storedValue = 0;
    this.storedValues = new int[PREVIOUS_VALUES];
  }

  @Override
  public void reset() {
    super.reset();

    this.current = 0;
    this.storedValue = 0;
    this.storedValues = new int[PREVIOUS_VALUES];
  }

  @Override
  public final int readInt(ByteBuffer in) {
    int returnValue = storedValue;
    if (!firstValueWasRead) {
      ensureReader(in);
      storedValue = (int) reader.readBits(VALUE_BITS_LENGTH_32BIT);
      storedValues[current] = storedValue;
      firstValueWasRead = true;
      returnValue = storedValue;
    }
    cacheNext(in);
    return returnValue;
  }

  @Override
  public int readInts(ByteBuffer in, int[] values, int offset, int count) {
    // count is authoritative for batch decode; a real value may equal the Chimp ending marker.
    if (count <= 0) {
      return 0;
    }
    ensureReader(in);
    if (!firstValueWasRead) {
      storedValue = (int) reader.readBits(VALUE_BITS_LENGTH_32BIT);
      storedValues[current] = storedValue;
      firstValueWasRead = true;
    }
    int produced = 0;
    while (produced < count) {
      values[offset + produced++] = storedValue;
      storedValue = readNextDirect();
    }
    syncReader(in);
    return produced;
  }

  @Override
  public boolean supportsBatch() {
    return true;
  }

  protected int cacheNext(ByteBuffer in) {
    readNext(in);
    syncReader(in);
    return storedValues[current];
  }

  protected boolean isEndingValue(int value) {
    return value == Integer.MIN_VALUE;
  }

  protected boolean useWindowFastPath() {
    return false;
  }

  protected int readNext(ByteBuffer in) {
    ensureReader(in);
    return readNextDirect();
  }

  protected int readNextDirect() {
    if (useWindowFastPath() && reader.remainingBits() >= 48) {
      long window = reader.peekBits(48);
      int control = (int) ((window >>> 46) & 3L);
      int nextValue = storedValue;
      int totalBits;
      switch (control) {
        case 3:
          {
            int leading = LEADING_REPRESENTATION[(int) ((window >>> 43) & 7L)];
            int payloadBits = VALUE_BITS_LENGTH_32BIT - leading;
            int payload = (int) ((window >>> (48 - 5 - payloadBits)) & lowMaskLong(payloadBits));
            nextValue = storedValue ^ payload;
            storedLeadingZeros = leading;
            totalBits = 5 + payloadBits;
            break;
          }
        case 2:
          {
            int reuseBits = VALUE_BITS_LENGTH_32BIT - storedLeadingZeros;
            int reusePayload = (int) ((window >>> (48 - 2 - reuseBits)) & lowMaskLong(reuseBits));
            nextValue = storedValue ^ reusePayload;
            totalBits = 2 + reuseBits;
            break;
          }
        case 1:
          {
            int metadata = (int) ((window >>> 32) & 0x3FFFL);
            int previousIndex = (metadata >>> 8) & 0x3F;
            int leading = LEADING_REPRESENTATION[(metadata >>> 5) & 7];
            int significantBits = metadata & 0x1F;
            int baseValue = storedValues[previousIndex];
            if (significantBits == 0) {
              significantBits = VALUE_BITS_LENGTH_32BIT;
            }
            int trailingBits = VALUE_BITS_LENGTH_32BIT - significantBits - leading;
            int payloadBits = VALUE_BITS_LENGTH_32BIT - leading - trailingBits;
            int xor = (int) ((window >>> (48 - 16 - payloadBits)) & lowMaskLong(payloadBits));
            xor <<= trailingBits;
            nextValue = baseValue ^ xor;
            storedLeadingZeros = leading;
            storedTrailingZeros = trailingBits;
            totalBits = 16 + payloadBits;
            break;
          }
        default:
          {
            int index = (int) ((window >>> 40) & 0x3FL);
            nextValue = storedValues[index];
            totalBits = 8;
            break;
          }
      }
      reader.consume(totalBits);
      storedValue = nextValue;
      current = (current + 1) & (PREVIOUS_VALUES - 1);
      storedValues[current] = storedValue;
      if (isEndingValue(storedValue)) {
        hasNext = false;
      }
      return storedValue;
    }
    // read the two control bits
    int controlBits = (int) reader.readBits(2);
    int value;
    switch (controlBits) {
      case 3:
        // case 11: read the length of the number of leading
        // zeros in the next 3 bits, then read the
        // meaningful bits of the XORed value.
        storedLeadingZeros = LEADING_REPRESENTATION[(int) reader.readBits(3)];
        value = (int) reader.readBits(VALUE_BITS_LENGTH_32BIT - storedLeadingZeros);
        storedValue = storedValue ^ value;
        current = (current + 1) & (PREVIOUS_VALUES - 1);
        storedValues[current] = storedValue;
        if (isEndingValue(storedValue)) {
          hasNext = false;
        }
        return storedValue;
      // case 10: use the previous leading zeros and
      // and just read the meaningful XORed value.
      case 2:
        value = (int) reader.readBits(VALUE_BITS_LENGTH_32BIT - storedLeadingZeros);
        storedValue = storedValue ^ value;
        current = (current + 1) & (PREVIOUS_VALUES - 1);
        storedValues[current] = storedValue;
        if (isEndingValue(storedValue)) {
          hasNext = false;
        }
        return storedValue;
      // case 01:  read the index of the previous value, the length of
      // the number of leading zeros in the next 3 bits, then read
      // the length of the meaningful XORed value in the next 5
      // bits. Finally read the meaningful bits of the XORed value.
      case 1:
        int fill = CASE_ONE_METADATA_LENGTH;
        int temp = (int) reader.readBits(fill);
        int index = temp >>> (fill -= PREVIOUS_VALUES_LOG2) & (1 << PREVIOUS_VALUES_LOG2) - 1;
        storedLeadingZeros = LEADING_REPRESENTATION[temp >>> (fill -= 3) & (1 << 3) - 1];
        int significantBits = temp >>> (fill -= 5) & (1 << 5) - 1;
        storedValue = storedValues[index];
        if (significantBits == 0) {
          significantBits = VALUE_BITS_LENGTH_32BIT;
        }
        storedTrailingZeros = VALUE_BITS_LENGTH_32BIT - significantBits - storedLeadingZeros;
        value =
            (int)
                reader.readBits(VALUE_BITS_LENGTH_32BIT - storedLeadingZeros - storedTrailingZeros);
        value <<= storedTrailingZeros;
        storedValue = storedValue ^ value;
        current = (current + 1) & (PREVIOUS_VALUES - 1);
        storedValues[current] = storedValue;
        if (isEndingValue(storedValue)) {
          hasNext = false;
        }
        return storedValue;
      // case 00: the values are identical, just read
      // the index of the previous value
      default:
        int previousIndex = (int) reader.readBits(PREVIOUS_VALUES_LOG2);
        storedValue = storedValues[previousIndex];
        current = (current + 1) & (PREVIOUS_VALUES - 1);
        storedValues[current] = storedValue;
        if (isEndingValue(storedValue)) {
          hasNext = false;
        }
        return storedValue;
    }
  }

  private static long lowMaskLong(int bits) {
    return bits == VALUE_BITS_LENGTH_32BIT ? 0xFFFFFFFFL : (1L << bits) - 1L;
  }
}
