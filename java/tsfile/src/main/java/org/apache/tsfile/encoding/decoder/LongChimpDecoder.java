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

import static org.apache.tsfile.common.conf.TSFileConfig.VALUE_BITS_LENGTH_64BIT;

/**
 * This class includes code modified from Panagiotis Liakos chimp project.
 *
 * <p>Copyright: 2022- Panagiotis Liakos, Katia Papakonstantinopoulou and Yannis Kotidis
 *
 * <p>Project page: https://github.com/panagiotisl/chimp
 *
 * <p>License: http://www.apache.org/licenses/LICENSE-2.0
 */
public class LongChimpDecoder extends GorillaDecoderV2 {

  private static final short[] LEADING_REPRESENTATION = {0, 8, 12, 16, 18, 20, 22, 24};
  private static final int PREVIOUS_VALUES = 128;
  private static final int PREVIOUS_VALUES_LOG2 = (int) (Math.log(PREVIOUS_VALUES) / Math.log(2));
  private static final int CASE_ONE_METADATA_LENGTH = PREVIOUS_VALUES_LOG2 + 9;

  protected long storedValue = 0;
  protected long storedValues[] = new long[PREVIOUS_VALUES];
  protected int current = 0;

  public LongChimpDecoder() {
    this.setType(TSEncoding.CHIMP);
    this.hasNext = true;
    firstValueWasRead = false;
    storedLeadingZeros = Integer.MAX_VALUE;
    storedTrailingZeros = 0;
    this.current = 0;
    this.storedValue = 0;
    this.storedValues = new long[PREVIOUS_VALUES];
  }

  @Override
  public void reset() {
    super.reset();

    this.current = 0;
    this.storedValue = 0;
    this.storedValues = new long[PREVIOUS_VALUES];
  }

  @Override
  public final long readLong(ByteBuffer in) {
    long returnValue = storedValue;
    if (!firstValueWasRead) {
      ensureReader(in);
      storedValue = reader.readBits(VALUE_BITS_LENGTH_64BIT);
      storedValues[current] = storedValue;
      firstValueWasRead = true;
      returnValue = storedValue;
    }
    cacheNext(in);
    return returnValue;
  }

  @Override
  public int readLongs(ByteBuffer in, long[] values, int offset, int count) {
    // count is authoritative for batch decode; a real value may equal the Chimp ending marker.
    if (count <= 0) {
      return 0;
    }
    ensureReader(in);
    if (!firstValueWasRead) {
      storedValue = reader.readBits(VALUE_BITS_LENGTH_64BIT);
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

  protected long cacheNext(ByteBuffer in) {
    readNext(in);
    syncReader(in);
    return storedValues[current];
  }

  protected boolean isEndingValue(long value) {
    return value == Long.MIN_VALUE;
  }

  protected long readNext(ByteBuffer in) {
    ensureReader(in);
    return readNextDirect();
  }

  protected boolean useWindowFastPath() {
    return false;
  }

  protected long readNextDirect() {
    if (useWindowFastPath() && reader.remainingBits() >= 56) {
      long window = reader.peekBits(56);
      int control = (int) ((window >>> 54) & 3L);
      long nextValue = storedValue;
      int totalBits;
      switch (control) {
        case 3:
          {
            int leading = LEADING_REPRESENTATION[(int) ((window >>> 51) & 7L)];
            int payloadBits = VALUE_BITS_LENGTH_64BIT - leading;
            int total = 5 + payloadBits;
            if (total <= 56) {
              long payload = (window >>> (56 - 5 - payloadBits)) & lowMaskLong(payloadBits);
              nextValue = storedValue ^ payload;
              storedLeadingZeros = leading;
              totalBits = total;
              break;
            }
            totalBits = -1;
            break;
          }
        case 2:
          {
            int reuseBits = VALUE_BITS_LENGTH_64BIT - storedLeadingZeros;
            int total = 2 + reuseBits;
            if (total <= 56) {
              long payload = (window >>> (56 - 2 - reuseBits)) & lowMaskLong(reuseBits);
              nextValue = storedValue ^ payload;
              totalBits = total;
              break;
            }
            totalBits = -1;
            break;
          }
        case 1:
          {
            long metadata = (window >>> 38) & 0xFFFFL;
            int previousIndex = (int) ((metadata >>> 9) & 0x7FL);
            int leading = LEADING_REPRESENTATION[(int) ((metadata >>> 6) & 7L)];
            int significantBits = (int) (metadata & 0x3FL);
            long baseValue = storedValues[previousIndex];
            if (significantBits == 0) {
              significantBits = VALUE_BITS_LENGTH_64BIT;
            }
            int trailingBits = VALUE_BITS_LENGTH_64BIT - significantBits - leading;
            int payloadBits = VALUE_BITS_LENGTH_64BIT - leading - trailingBits;
            int total = 18 + payloadBits;
            if (total <= 56) {
              long payload = (window >>> (56 - 18 - payloadBits)) & lowMaskLong(payloadBits);
              payload <<= trailingBits;
              nextValue = baseValue ^ payload;
              storedLeadingZeros = leading;
              storedTrailingZeros = trailingBits;
              totalBits = total;
              break;
            }
            totalBits = -1;
            break;
          }
        default:
          {
            int previousIndex = (int) ((window >>> 47) & 0x7FL);
            nextValue = storedValues[previousIndex];
            totalBits = 9;
            break;
          }
      }
      if (totalBits > 0) {
        reader.consume(totalBits);
        storedValue = nextValue;
        current = (current + 1) & (PREVIOUS_VALUES - 1);
        storedValues[current] = storedValue;
        if (isEndingValue(storedValue)) {
          hasNext = false;
        }
        return storedValue;
      }
    }
    // read the two control bits
    int controlBits = (int) reader.readBits(2);
    long value;
    switch (controlBits) {
      // case 11: read the length of the number of leading
      // zeros in the next 3 bits, then read the
      // meaningful bits of the XORed value.
      case 3:
        storedLeadingZeros = LEADING_REPRESENTATION[(int) reader.readBits(3)];
        value = reader.readBits(VALUE_BITS_LENGTH_64BIT - storedLeadingZeros);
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
        value = reader.readBits(VALUE_BITS_LENGTH_64BIT - storedLeadingZeros);
        storedValue = storedValue ^ value;
        current = (current + 1) & (PREVIOUS_VALUES - 1);
        storedValues[current] = storedValue;
        if (isEndingValue(storedValue)) {
          hasNext = false;
        }
        return storedValue;
      // case 01:  read the index of the previous value, the length of
      // the number of leading zeros in the next 3 bits, then read
      // the length of the meaningful XORed value in the next 6
      // bits. Finally read the meaningful bits of the XORed value.
      case 1:
        int fill = CASE_ONE_METADATA_LENGTH;
        int temp = (int) reader.readBits(fill);
        int index = temp >>> (fill -= PREVIOUS_VALUES_LOG2) & (1 << PREVIOUS_VALUES_LOG2) - 1;
        storedLeadingZeros = LEADING_REPRESENTATION[temp >>> (fill -= 3) & (1 << 3) - 1];
        int significantBits = temp >>> (fill -= 6) & (1 << 6) - 1;
        storedValue = storedValues[index];
        if (significantBits == 0) {
          significantBits = VALUE_BITS_LENGTH_64BIT;
        }
        storedTrailingZeros = VALUE_BITS_LENGTH_64BIT - significantBits - storedLeadingZeros;
        value = reader.readBits(VALUE_BITS_LENGTH_64BIT - storedLeadingZeros - storedTrailingZeros);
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
    return bits == VALUE_BITS_LENGTH_64BIT ? -1L : (1L << bits) - 1L;
  }
}
