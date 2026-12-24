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

import org.apache.tsfile.common.bitStream.BitOutputStream;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.utils.PublicBAOS;

import java.io.ByteArrayOutputStream;
import java.io.IOException;

/**
 * High-throughput Camel double encoder with division-free digit counting, branchless decimal length
 * detection, and merged bit-stream writes.
 */
public class CamelEncoder extends Encoder {

  private static final int BITS_FOR_FIRST_VALUE = 64;
  private static final int BITS_FOR_LEADING_ZEROS = 6;
  private static final int BITS_FOR_SIGNIFICANT_BITS = 6;
  private static final int DOUBLE_TOTAL_BITS = 64;
  private static final int DOUBLE_MANTISSA_BITS = 52;
  private static final int DECIMAL_MAX_COUNT = 10;

  private static final int GORILLA_NEW_HEADER_BITS =
      2 + BITS_FOR_LEADING_ZEROS + BITS_FOR_SIGNIFICANT_BITS;
  private static final int GORILLA_NEW_MAX_MERGED = Long.SIZE - GORILLA_NEW_HEADER_BITS;

  public static final long[] powers = new long[DECIMAL_MAX_COUNT];
  public static final long[] threshold = new long[DECIMAL_MAX_COUNT];
  private static final double[] POWERS_DOUBLE = new double[DECIMAL_MAX_COUNT + 1];

  static {
    POWERS_DOUBLE[0] = 1.0;
    long p = 1L;
    for (int l = 1; l <= DECIMAL_MAX_COUNT; l++) {
      p *= 10L;
      powers[l - 1] = p;
      POWERS_DOUBLE[l] = (double) p;
      threshold[l - 1] = p >>> l;
    }
  }

  private final GorillaEncoder gorillaEncoder;
  private long storedVal = 0L;
  private boolean isFirst = true;
  long previousValue = 0L;
  private boolean hasPending = false;

  private final BitOutputStream out;
  private final PublicBAOS baos = new PublicBAOS();
  private final byte[] headerScratch = new byte[5];

  public CamelEncoder() {
    super(TSEncoding.CAMEL);
    this.out = new BitOutputStream(baos);
    this.gorillaEncoder = new GorillaEncoder();
  }

  @Override
  public void encode(double value, ByteArrayOutputStream out) {
    try {
      addValue(value);
      hasPending = true;
    } catch (IOException ignored) {
    }
  }

  @Override
  public void flush(ByteArrayOutputStream out) throws IOException {
    if (!hasPending) {
      return;
    }
    int writtenBits = close();
    int hLen = EncodingBitUtils.writeSignedVarInt(writtenBits, headerScratch, 0);
    out.write(headerScratch, 0, hLen);
    out.write(baos.getBuf(), 0, baos.size());
    baos.reset();
    this.out.reset(baos);
    resetState();
  }

  private void resetState() {
    this.isFirst = true;
    this.storedVal = 0L;
    this.previousValue = 0L;
    this.hasPending = false;
    this.gorillaEncoder.leadingZeros = Integer.MAX_VALUE;
    this.gorillaEncoder.trailingZeros = 0;
  }

  @Override
  public int getOneItemMaxSize() {
    return 8;
  }

  @Override
  public long getMaxByteSize() {
    return 1L + baos.size() + 16L;
  }

  @Override
  public long getRetainedByteSize() {
    return (long) baos.getBuf().length + out.retainedBytes() + headerScratch.length;
  }

  @Override
  public int getPendingByteCount() {
    return out.getPendingByteCount();
  }

  public class GorillaEncoder {
    private int leadingZeros = Integer.MAX_VALUE;
    private int trailingZeros = 0;

    public void encode(double value, BitOutputStream out) throws IOException {
      encodeBits(Double.doubleToLongBits(value), out);
    }

    final void encodeBits(long curr, BitOutputStream out) throws IOException {
      if (isFirst) {
        out.writeCleanBits(curr, BITS_FOR_FIRST_VALUE);
        previousValue = curr;
        isFirst = false;
        return;
      }

      long xor = curr ^ previousValue;
      if (xor == 0L) {
        out.writeBit(false);
      } else {
        int leading = Long.numberOfLeadingZeros(xor);
        int trailing = Long.numberOfTrailingZeros(xor);
        if (leading >= leadingZeros && trailing >= trailingZeros) {
          int sigBits = DOUBLE_TOTAL_BITS - leadingZeros - trailingZeros;
          long payload = xor >>> trailingZeros;
          if (sigBits <= Long.SIZE - 2) {
            out.writeCleanBits((2L << sigBits) | payload, 2 + sigBits);
          } else {
            out.writeCleanBits(2L, 2);
            out.writeCleanBits(payload, sigBits);
          }
        } else {
          int sigBits = DOUBLE_TOTAL_BITS - leading - trailing;
          long header =
              (3L << (BITS_FOR_LEADING_ZEROS + BITS_FOR_SIGNIFICANT_BITS))
                  | ((long) leading << BITS_FOR_SIGNIFICANT_BITS)
                  | (sigBits - 1);
          long payload = xor >>> trailing;
          if (sigBits <= GORILLA_NEW_MAX_MERGED) {
            out.writeCleanBits((header << sigBits) | payload, GORILLA_NEW_HEADER_BITS + sigBits);
          } else {
            out.writeCleanBits(header, GORILLA_NEW_HEADER_BITS);
            out.writeCleanBits(payload, sigBits);
          }
          leadingZeros = leading;
          trailingZeros = trailing;
        }
      }
      previousValue = curr;
    }

    public void close(BitOutputStream out) throws IOException {
      out.close();
    }
  }

  public void addValue(double value) throws IOException {
    if (isFirst) {
      long rawBits = Double.doubleToRawLongBits(value);
      isFirst = false;
      storedVal = (long) value;
      out.writeCleanBits(rawBits, BITS_FOR_FIRST_VALUE);
      previousValue = Double.doubleToLongBits(value);
      return;
    }
    long rawBits = Double.doubleToLongBits(value);
    compressValue(rawBits);
    previousValue = rawBits;
  }

  public int close() throws IOException {
    out.close();
    return out.getBitsWritten();
  }

  private void compressValue(long rawBits) throws IOException {
    long signBit = rawBits >>> 63;
    long absBits = rawBits & 0x7FFF_FFFF_FFFF_FFFFL;
    double absVal = Double.longBitsToDouble(absBits);

    if (Double.isNaN(absVal) || absVal == 0.0 || absVal >= 1e11 || absVal < 1e-10) {
      out.writeCleanBits(signBit << 1, 2);
      gorillaEncoder.encodeBits(Double.doubleToLongBits(absVal), out);
      return;
    }

    long integerPart = (long) absVal;
    int numDigits = countDigits(integerPart);
    if (numDigits >= DECIMAL_MAX_COUNT) {
      out.writeCleanBits(signBit << 1, 2);
      gorillaEncoder.encodeBits(Double.doubleToLongBits(absVal), out);
      return;
    }

    int maxDec = DECIMAL_MAX_COUNT - numDigits;
    int decimalCount = 0;
    double scaled = absVal;
    while (scaled > (long) scaled) {
      if (++decimalCount > maxDec) {
        out.writeCleanBits(signBit << 1, 2);
        gorillaEncoder.encodeBits(Double.doubleToLongBits(absVal), out);
        return;
      }
      scaled = absVal * POWERS_DOUBLE[decimalCount];
    }

    long decimalValue;
    if (decimalCount == 0) {
      decimalCount = 1;
      decimalValue = 0L;
    } else {
      decimalValue = ((long) scaled) - integerPart * powers[decimalCount - 1];
    }

    out.writeCleanBits((signBit << 1) | 1L, 2);
    long diff = integerPart - storedVal;
    storedVal = integerPart;
    BitOutputStream.writeVarLong(diff, out);
    compressDecimalValue(decimalValue, decimalCount);
  }

  private void compressDecimalValue(long decimalValue, int decimalCount) throws IOException {
    int idx = decimalCount - 1;
    long thresh = threshold[idx];
    int m;
    if (decimalValue >= thresh) {
      m = (int) (decimalValue % thresh);
      double powDouble = POWERS_DOUBLE[decimalCount];
      long xor =
          Double.doubleToLongBits((double) decimalValue / powDouble + 1.0)
              ^ Double.doubleToLongBits((double) m / powDouble + 1.0);
      long xorBits = xor >>> (DOUBLE_MANTISSA_BITS - decimalCount);
      long header = ((((long) idx << 1) | 1L) << decimalCount) | xorBits;
      out.writeCleanBits(header, 5 + decimalCount);
    } else {
      m = (int) decimalValue;
      out.writeCleanBits((long) idx << 1, 5);
    }
    BitOutputStream.writeVarInt(m, out);
  }

  /** Division-free digit count for {@code 0 <= v < 1e11}. */
  private static int countDigits(long v) {
    if (v < 100_000L) {
      if (v < 100L) {
        return v < 10L ? 1 : 2;
      }
      if (v < 10_000L) {
        return v < 1_000L ? 3 : 4;
      }
      return 5;
    }
    if (v < 100_000_000L) {
      if (v < 10_000_000L) {
        return v < 1_000_000L ? 6 : 7;
      }
      return 8;
    }
    if (v < 10_000_000_000L) {
      return v < 1_000_000_000L ? 9 : 10;
    }
    return 11;
  }

  public int getWrittenBits() {
    return out.getBitsWritten();
  }

  public ByteArrayOutputStream getByteArrayOutputStream() {
    return this.baos;
  }

  public GorillaEncoder getGorillaEncoder() {
    return gorillaEncoder;
  }

  public enum CamelInnerEncodingType {
    GORILLA(0),
    CAMEL(1);

    private final int code;

    CamelInnerEncodingType(int code) {
      this.code = code;
    }

    public int getCode() {
      return code;
    }
  }
}
