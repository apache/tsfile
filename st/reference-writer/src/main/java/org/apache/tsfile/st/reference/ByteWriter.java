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

import java.nio.charset.StandardCharsets;

/**
 * Writes the encodings of the TsFile format into a caller-supplied byte array. Nothing is allocated
 * and nothing grows: every method writes at the given offset and returns the offset after the
 * written bytes.
 */
public final class ByteWriter {

  /** Largest value a {@code uvarint3} field can hold (2^21 - 1). */
  public static final int UVARINT3_MAX = (1 << 21) - 1;

  /** Longest string (in UTF-8 bytes) whose length fits into a single zigzag-varint byte. */
  public static final int ZSTR_MAX_BYTES = 63;

  private ByteWriter() {}

  public static int putByte(byte[] buf, int off, int value) {
    buf[off] = (byte) value;
    return off + 1;
  }

  public static int putInt(byte[] buf, int off, int value) {
    buf[off] = (byte) (value >>> 24);
    buf[off + 1] = (byte) (value >>> 16);
    buf[off + 2] = (byte) (value >>> 8);
    buf[off + 3] = (byte) value;
    return off + 4;
  }

  public static int putLong(byte[] buf, int off, long value) {
    for (int i = 7; i >= 0; i--) {
      buf[off + 7 - i] = (byte) (value >>> (i * 8));
    }
    return off + 8;
  }

  public static int putFloat(byte[] buf, int off, float value) {
    return putInt(buf, off, Float.floatToRawIntBits(value));
  }

  public static int putDouble(byte[] buf, int off, double value) {
    return putLong(buf, off, Double.doubleToRawLongBits(value));
  }

  /** Unsigned LEB128, minimal length. */
  public static int putUvarint(byte[] buf, int off, int value) {
    if (value < 0) {
      throw new IllegalArgumentException("uvarint value must not be negative: " + value);
    }
    while ((value & ~0x7F) != 0) {
      buf[off++] = (byte) ((value & 0x7F) | 0x80);
      value >>>= 7;
    }
    buf[off++] = (byte) value;
    return off;
  }

  /** Number of bytes {@link #putUvarint} writes for the value. */
  public static int uvarintSize(int value) {
    int size = 1;
    while ((value & ~0x7F) != 0) {
      size++;
      value >>>= 7;
    }
    return size;
  }

  /**
   * Size field of a chunk or page header: unsigned LEB128 in the shortest form, as the standard
   * writer writes it; the value must be below 2^21, so it takes at most 3 bytes.
   */
  public static int putSize(byte[] buf, int off, int value) {
    checkSize(value);
    return putUvarint(buf, off, value);
  }

  /** Number of bytes {@link #putSize} writes for the value. */
  public static int sizeFieldBytes(int value) {
    checkSize(value);
    return uvarintSize(value);
  }

  private static void checkSize(int value) {
    if (value < 0 || value > UVARINT3_MAX) {
      throw new IllegalArgumentException(
          "size field value out of range (0.." + UVARINT3_MAX + "): " + value);
    }
  }

  /** Unsigned LEB128 padded to exactly 3 bytes; value must be below 2^21. */
  public static int putUvarint3(byte[] buf, int off, int value) {
    if (value < 0 || value > UVARINT3_MAX) {
      throw new IllegalArgumentException(
          "uvarint3 value out of range (0.." + UVARINT3_MAX + "): " + value);
    }
    buf[off] = (byte) ((value & 0x7F) | 0x80);
    buf[off + 1] = (byte) (((value >>> 7) & 0x7F) | 0x80);
    buf[off + 2] = (byte) ((value >>> 14) & 0x7F);
    return off + 3;
  }

  /** Fills in a {@code uvarint3} field reserved earlier. */
  public static void patchUvarint3(byte[] buf, int off, int value) {
    putUvarint3(buf, off, value);
  }

  /** String: length as one zigzag-varint byte ({@code n << 1}, n at most 63), then UTF-8 bytes. */
  public static int putZstr(byte[] buf, int off, byte[] utf8) {
    if (utf8.length > ZSTR_MAX_BYTES) {
      throw new IllegalArgumentException(
          "String longer than " + ZSTR_MAX_BYTES + " UTF-8 bytes: " + utf8.length);
    }
    buf[off++] = (byte) (utf8.length << 1);
    System.arraycopy(utf8, 0, buf, off, utf8.length);
    return off + utf8.length;
  }

  public static int putZstr(byte[] buf, int off, String s) {
    return putZstr(buf, off, s.getBytes(StandardCharsets.UTF_8));
  }

  public static int putBytes(byte[] buf, int off, byte[] bytes) {
    System.arraycopy(bytes, 0, buf, off, bytes.length);
    return off + bytes.length;
  }

  /**
   * Writes the lowest {@code bits} bits of {@code value} MSB-first starting at bit position {@code
   * bitPos} (bit 0 = most significant bit of {@code buf[0]}). Bits outside the written range are
   * kept, the written bits are replaced.
   */
  public static void putBits(byte[] buf, long bitPos, long value, int bits) {
    while (bits > 0) {
      int index = (int) (bitPos >>> 3);
      int used = (int) (bitPos & 7);
      int free = 8 - used;
      int n = Math.min(free, bits);
      int chunk = (int) ((value >>> (bits - n)) & ((1 << n) - 1));
      int shift = free - n;
      int mask = ((1 << n) - 1) << shift;
      buf[index] = (byte) ((buf[index] & ~mask) | (chunk << shift));
      bits -= n;
      bitPos += n;
    }
  }

  /** Reads {@code bits} bits MSB-first from bit position {@code bitPos} (inverse of putBits). */
  public static long getBits(byte[] buf, long bitPos, int bits) {
    long value = 0;
    while (bits > 0) {
      int index = (int) (bitPos >>> 3);
      int used = (int) (bitPos & 7);
      int free = 8 - used;
      int n = Math.min(free, bits);
      int chunk = ((buf[index] & 0xFF) >>> (free - n)) & ((1 << n) - 1);
      value = (value << n) | chunk;
      bits -= n;
      bitPos += n;
    }
    return value;
  }

  public static long getLong(byte[] buf, int off) {
    long v = 0;
    for (int i = 0; i < 8; i++) {
      v = (v << 8) | (buf[off + i] & 0xFF);
    }
    return v;
  }

  public static int getInt(byte[] buf, int off) {
    return ((buf[off] & 0xFF) << 24)
        | ((buf[off + 1] & 0xFF) << 16)
        | ((buf[off + 2] & 0xFF) << 8)
        | (buf[off + 3] & 0xFF);
  }
}
