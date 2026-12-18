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

package org.apache.tsfile.st.reference;

/**
 * GORILLA encoder for FLOAT (32 bits) and DOUBLE (64 bits), bit-compatible with the standard {@code
 * SinglePrecisionEncoderV2}/{@code DoublePrecisionEncoderV2}. Each value is written into the value
 * area as it arrives; the state is a few fields.
 *
 * <p>Stream: first value raw (32/64 bits); then per value {@code 0} (same as previous) or {@code 1}
 * followed by {@code 0} + the meaningful XOR bits (previous leading/trailing zeros still cover the
 * XOR) or {@code 1} + leading zeros (5/6 bits) + meaningful bit count minus one (5/6 bits) + the
 * meaningful bits. The stream ends with the encoded end marker (the canonical NaN) followed by 1-8
 * zero bits: like the standard encoder, a full zero byte is added when the marker ends on a byte
 * boundary.
 */
final class Gorilla {

  private final byte[] buf;
  private final int start;
  private final long limitBits;
  private final int valueBits;
  private final int leadingBits;
  private final int lengthBits;
  private final long endMarker;

  private long bitPos;
  private boolean firstWritten;
  private long stored;
  private int storedLeading;
  private int storedTrailing;

  Gorilla(byte[] buf, int start, int limit, boolean doublePrecision) {
    this.buf = buf;
    this.start = start;
    this.limitBits = (long) limit * 8;
    this.valueBits = doublePrecision ? 64 : 32;
    this.leadingBits = doublePrecision ? 6 : 5;
    this.lengthBits = doublePrecision ? 6 : 5;
    this.endMarker =
        doublePrecision
            ? Double.doubleToRawLongBits(Double.NaN)
            : Float.floatToRawIntBits(Float.NaN) & 0xFFFFFFFFL;
    reset();
  }

  void reset() {
    bitPos = (long) start * 8;
    firstWritten = false;
    stored = 0;
    storedLeading = Integer.MAX_VALUE;
    storedTrailing = 0;
  }

  /** Worst-case bits of one value after the first: 2 control bits + leading + length + value. */
  private int worstBits() {
    return 2 + leadingBits + lengthBits + valueBits;
  }

  /** True if the value (as raw bits) and, after it, the end marker still fit. */
  boolean fits(long bits) {
    return bitPos + bitsFor(bits) + worstBits() + 8 <= limitBits;
  }

  private long mask() {
    return valueBits == 64 ? -1L : 0xFFFFFFFFL;
  }

  private int leadingZeros(long xor) {
    return valueBits == 64
        ? Long.numberOfLeadingZeros(xor)
        : Integer.numberOfLeadingZeros((int) xor);
  }

  private int trailingZeros(long xor) {
    return valueBits == 64
        ? Long.numberOfTrailingZeros(xor)
        : Integer.numberOfTrailingZeros((int) xor);
  }

  /** Bits the value would take now (without changing the state). */
  private int bitsFor(long bits) {
    bits &= mask();
    if (!firstWritten) {
      return valueBits;
    }
    long xor = stored ^ bits;
    if (xor == 0) {
      return 1;
    }
    int lead = leadingZeros(xor);
    int trail = trailingZeros(xor);
    if (lead >= storedLeading && trail >= storedTrailing) {
      return 2 + valueBits - storedLeading - storedTrailing;
    }
    return 2 + leadingBits + lengthBits + valueBits - lead - trail;
  }

  void appendFloat(float v) {
    append(Float.floatToRawIntBits(v) & 0xFFFFFFFFL);
  }

  void appendDouble(double v) {
    append(Double.doubleToRawLongBits(v));
  }

  private void put(long value, int bits) {
    ByteWriter.putBits(buf, bitPos, value, bits);
    bitPos += bits;
  }

  void append(long bits) {
    bits &= mask();
    if (!firstWritten) {
      stored = bits;
      put(bits, valueBits);
      firstWritten = true;
      return;
    }
    long xor = stored ^ bits;
    stored = bits;
    if (xor == 0) {
      put(0, 1);
      return;
    }
    int lead = leadingZeros(xor);
    int trail = trailingZeros(xor);
    if (lead >= storedLeading && trail >= storedTrailing) {
      put(0b10, 2);
      int significant = valueBits - storedLeading - storedTrailing;
      put(xor >>> storedTrailing, significant);
    } else {
      put(0b11, 2);
      int significant = valueBits - lead - trail;
      put(lead, leadingBits);
      put(significant - 1, lengthBits);
      put(xor >>> trail, significant);
      storedLeading = lead;
      storedTrailing = trail;
    }
  }

  /** Writes the end marker and the padding; returns the end of the stream. */
  int finish() {
    append(endMarker);
    put(0, 8 - (int) (bitPos & 7));
    return (int) (bitPos >>> 3);
  }

  /** Bytes used so far (rounded up). */
  int used() {
    return (int) ((bitPos + 7) >>> 3);
  }
}
