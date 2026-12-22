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

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;

/** Package-private low-level bit and byte primitives backed by JDK VarHandles. */
final class EncodingBitUtils {

  static final VarHandle SHORT_BE =
      MethodHandles.byteArrayViewVarHandle(short[].class, ByteOrder.BIG_ENDIAN);
  static final VarHandle INT_BE =
      MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.BIG_ENDIAN);
  static final VarHandle INT_LE =
      MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.LITTLE_ENDIAN);
  static final VarHandle LONG_BE =
      MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.BIG_ENDIAN);
  static final VarHandle LONG_LE =
      MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);

  private EncodingBitUtils() {}

  /** Writes an unsigned 32-bit LEB128 varint directly into {@code dst} and returns new pos. */
  static int writeUnsignedVarInt(int value, byte[] dst, int pos) {
    if ((value & ~0x7F) == 0) {
      dst[pos] = (byte) value;
      return pos + 1;
    }
    dst[pos++] = (byte) ((value & 0x7F) | 0x80);
    value >>>= 7;
    if ((value & ~0x7F) == 0) {
      dst[pos] = (byte) value;
      return pos + 1;
    }
    dst[pos++] = (byte) ((value & 0x7F) | 0x80);
    value >>>= 7;
    if ((value & ~0x7F) == 0) {
      dst[pos] = (byte) value;
      return pos + 1;
    }
    dst[pos++] = (byte) ((value & 0x7F) | 0x80);
    value >>>= 7;
    if ((value & ~0x7F) == 0) {
      dst[pos] = (byte) value;
      return pos + 1;
    }
    dst[pos++] = (byte) ((value & 0x7F) | 0x80);
    value >>>= 7;
    dst[pos] = (byte) value;
    return pos + 1;
  }

  /** Writes a ZigZag-encoded signed 32-bit varint (TsFile writeVarInt wire format). */
  static int writeSignedVarInt(int value, byte[] dst, int pos) {
    return writeUnsignedVarInt((value << 1) ^ (value >> 31), dst, pos);
  }

  /** Writes a ZigZag-encoded signed 64-bit varint directly into {@code dst}. */
  static int writeSignedVarLong(long value, byte[] dst, int pos) {
    long u = (value << 1) ^ (value >> 63);
    if ((u & ~0x7FL) == 0) {
      dst[pos] = (byte) u;
      return pos + 1;
    }
    dst[pos++] = (byte) ((u & 0x7FL) | 0x80);
    u >>>= 7;
    if ((u & ~0x7FL) == 0) {
      dst[pos] = (byte) u;
      return pos + 1;
    }
    dst[pos++] = (byte) ((u & 0x7FL) | 0x80);
    u >>>= 7;
    while ((u & ~0x7FL) != 0) {
      dst[pos++] = (byte) ((u & 0x7FL) | 0x80);
      u >>>= 7;
    }
    dst[pos] = (byte) u;
    return pos + 1;
  }

  /** Writes the low {@code (bitWidth + 7) >>> 3} bytes of {@code value} in little-endian order. */
  static int writeIntLittleEndianPadded(int value, int bitWidth, byte[] dst, int pos) {
    int byteCount = (bitWidth + 7) >>> 3;
    switch (byteCount) {
      case 1:
        dst[pos] = (byte) value;
        return pos + 1;
      case 2:
        dst[pos] = (byte) value;
        dst[pos + 1] = (byte) (value >>> 8);
        return pos + 2;
      case 3:
        dst[pos] = (byte) value;
        dst[pos + 1] = (byte) (value >>> 8);
        dst[pos + 2] = (byte) (value >>> 16);
        return pos + 3;
      default:
        INT_LE.set(dst, pos, value);
        return pos + 4;
    }
  }

  /**
   * Writes the low {@code (bitWidth + 7) >>> 3} bytes of {@code value}, matching the legacy {@code
   * BytesUtils.longToBytes(value, byteCount)} big-endian padded layout.
   */
  static int writeLongLittleEndianPadded(long value, int bitWidth, byte[] dst, int pos) {
    int byteCount = (bitWidth + 7) >>> 3;
    if (byteCount == Long.BYTES) {
      LONG_BE.set(dst, pos, value);
      return pos + Long.BYTES;
    }
    for (int i = 0; i < byteCount; i++) {
      dst[pos + i] = (byte) (value >>> ((byteCount - 1 - i) << 3));
    }
    return pos + byteCount;
  }

  /**
   * Packs 8 ints (MSB-first, {@code width} bits each, 1..32) directly into {@code dst[dstOff..]},
   * producing the exact wire layout of {@code IntPacker.pack8Values}. Caller must ensure {@code
   * dst.length >= dstOff + width}.
   */
  static void pack8Ints(int[] src, int srcOff, byte[] dst, int dstOff, int width) {
    long mask = width == Integer.SIZE ? 0xFFFFFFFFL : (1L << width) - 1L;
    if (width <= Byte.SIZE) {
      long acc =
          ((src[srcOff] & mask) << (7 * width))
              | ((src[srcOff + 1] & mask) << (6 * width))
              | ((src[srcOff + 2] & mask) << (5 * width))
              | ((src[srcOff + 3] & mask) << (4 * width))
              | ((src[srcOff + 4] & mask) << (3 * width))
              | ((src[srcOff + 5] & mask) << (2 * width))
              | ((src[srcOff + 6] & mask) << width)
              | (src[srcOff + 7] & mask);
      if (width == Byte.SIZE) {
        LONG_BE.set(dst, dstOff, acc);
      } else {
        long aligned = acc << (Long.SIZE - (width << 3));
        for (int i = 0; i < width; i++) {
          dst[dstOff + i] = (byte) (aligned >>> (56 - (i << 3)));
        }
      }
      return;
    }
    if (width == Integer.SIZE) {
      for (int i = 0; i < 8; i++) {
        INT_BE.set(dst, dstOff + (i << 2), src[srcOff + i]);
      }
      return;
    }
    long acc = 0L;
    int bits = 0;
    int pos = dstOff;
    for (int i = 0; i < 8; i++) {
      acc = (acc << width) | (src[srcOff + i] & mask);
      bits += width;
      if (bits >= Integer.SIZE) {
        bits -= Integer.SIZE;
        INT_BE.set(dst, pos, (int) (acc >>> bits));
        pos += Integer.BYTES;
      }
    }
    // 8 * width is always byte-aligned, so remaining bits is in {0, 8, 16, 24}.
    if (bits >= Short.SIZE) {
      bits -= Short.SIZE;
      SHORT_BE.set(dst, pos, (short) (acc >>> bits));
      pos += Short.BYTES;
    }
    if (bits == Byte.SIZE) {
      dst[pos] = (byte) acc;
    }
  }

  /**
   * Packs 8 longs (MSB-first, {@code width} bits each, 1..64) directly into {@code dst[dstOff..]},
   * producing the exact wire layout of {@code LongPacker.pack8Values}.
   */
  static void pack8Longs(long[] src, int srcOff, byte[] dst, int dstOff, int width) {
    if (width == Long.SIZE) {
      for (int i = 0; i < 8; i++) {
        LONG_BE.set(dst, dstOff + (i << 3), src[srcOff + i]);
      }
      return;
    }
    long mask = (1L << width) - 1L;
    if (width <= Byte.SIZE) {
      long acc =
          ((src[srcOff] & mask) << (7 * width))
              | ((src[srcOff + 1] & mask) << (6 * width))
              | ((src[srcOff + 2] & mask) << (5 * width))
              | ((src[srcOff + 3] & mask) << (4 * width))
              | ((src[srcOff + 4] & mask) << (3 * width))
              | ((src[srcOff + 5] & mask) << (2 * width))
              | ((src[srcOff + 6] & mask) << width)
              | (src[srcOff + 7] & mask);
      if (width == Byte.SIZE) {
        LONG_BE.set(dst, dstOff, acc);
      } else {
        long aligned = acc << (Long.SIZE - (width << 3));
        for (int i = 0; i < width; i++) {
          dst[dstOff + i] = (byte) (aligned >>> (56 - (i << 3)));
        }
      }
      return;
    }
    if (width <= Integer.SIZE) {
      long acc = 0L;
      int bits = 0;
      int pos = dstOff;
      for (int i = 0; i < 8; i++) {
        acc = (acc << width) | (src[srcOff + i] & mask);
        bits += width;
        if (bits >= Integer.SIZE) {
          bits -= Integer.SIZE;
          INT_BE.set(dst, pos, (int) (acc >>> bits));
          pos += Integer.BYTES;
        }
      }
      if (bits >= Short.SIZE) {
        bits -= Short.SIZE;
        SHORT_BE.set(dst, pos, (short) (acc >>> bits));
        pos += Short.BYTES;
      }
      if (bits == Byte.SIZE) {
        dst[pos] = (byte) acc;
      }
      return;
    }
    long acc = 0L;
    int bits = 0;
    int pos = dstOff;
    for (int i = 0; i < 8; i++) {
      long v = src[srcOff + i] & mask;
      int free = Long.SIZE - bits;
      if (width < free) {
        acc = (acc << width) | v;
        bits += width;
      } else {
        int rem = width - free;
        long word = bits == 0 ? (v >>> rem) : ((acc << free) | (v >>> rem));
        LONG_BE.set(dst, pos, word);
        pos += Long.BYTES;
        acc = v;
        bits = rem;
      }
    }
    if (bits > 0) {
      int tailBytes = bits >>> 3;
      long aligned = acc << (Long.SIZE - bits);
      for (int i = 0; i < tailBytes; i++) {
        dst[pos + i] = (byte) (aligned >>> (56 - (i << 3)));
      }
    }
  }

  /**
   * Packs {@code count} ints (MSB-first, {@code width} bits each, 1..32) into {@code
   * dst[dstOff..]}. Returns number of bytes written: {@code (count * width + 7) >>> 3}.
   */
  static int packInts(int[] src, int count, int width, byte[] dst, int dstOff) {
    if (width == 0 || count == 0) {
      return 0;
    }
    if (width == Integer.SIZE) {
      for (int i = 0; i < count; i++) {
        INT_BE.set(dst, dstOff + (i << 2), src[i]);
      }
      return count << 2;
    }
    if (width == 8) {
      for (int i = 0; i < count; i++) {
        dst[dstOff + i] = (byte) src[i];
      }
      return count;
    }
    if (width == 16) {
      int pos = dstOff;
      for (int i = 0; i < count; i++) {
        int v = src[i];
        dst[pos++] = (byte) (v >>> 8);
        dst[pos++] = (byte) v;
      }
      return count << 1;
    }
    long mask = (1L << width) - 1L;
    long acc = 0L;
    int bits = 0;
    int pos = dstOff;
    for (int i = 0; i < count; i++) {
      acc = (acc << width) | (src[i] & mask);
      bits += width;
      if (bits >= Integer.SIZE) {
        bits -= Integer.SIZE;
        INT_BE.set(dst, pos, (int) (acc >>> bits));
        pos += Integer.BYTES;
      }
    }
    if (bits > 0) {
      int tailBytes = (bits + 7) >>> 3;
      long aligned = acc << (Long.SIZE - bits);
      for (int i = 0; i < tailBytes; i++) {
        dst[pos + i] = (byte) (aligned >>> (56 - (i << 3)));
      }
      pos += tailBytes;
    }
    return pos - dstOff;
  }

  /**
   * Packs {@code count} longs (MSB-first, {@code width} bits each, 1..64) into {@code
   * dst[dstOff..]}. Returns number of bytes written: {@code (count * width + 7) >>> 3}.
   */
  static int packLongs(long[] src, int count, int width, byte[] dst, int dstOff) {
    if (width == 0 || count == 0) {
      return 0;
    }
    if (width == Long.SIZE) {
      for (int i = 0; i < count; i++) {
        LONG_BE.set(dst, dstOff + (i << 3), src[i]);
      }
      return count << 3;
    }
    if (width == 8) {
      for (int i = 0; i < count; i++) {
        dst[dstOff + i] = (byte) src[i];
      }
      return count;
    }
    if (width == 16) {
      int pos = dstOff;
      for (int i = 0; i < count; i++) {
        long v = src[i];
        dst[pos++] = (byte) (v >>> 8);
        dst[pos++] = (byte) v;
      }
      return count << 1;
    }
    if (width == Integer.SIZE) {
      for (int i = 0; i < count; i++) {
        INT_BE.set(dst, dstOff + (i << 2), (int) src[i]);
      }
      return count << 2;
    }
    long mask = (1L << width) - 1L;
    int pos = dstOff;
    if (width <= Integer.SIZE) {
      long acc = 0L;
      int bits = 0;
      for (int i = 0; i < count; i++) {
        acc = (acc << width) | (src[i] & mask);
        bits += width;
        if (bits >= Integer.SIZE) {
          bits -= Integer.SIZE;
          INT_BE.set(dst, pos, (int) (acc >>> bits));
          pos += Integer.BYTES;
        }
      }
      if (bits > 0) {
        int tailBytes = (bits + 7) >>> 3;
        long aligned = acc << (Long.SIZE - bits);
        for (int i = 0; i < tailBytes; i++) {
          dst[pos + i] = (byte) (aligned >>> (56 - (i << 3)));
        }
        pos += tailBytes;
      }
      return pos - dstOff;
    }
    long acc = 0L;
    int bits = 0;
    for (int i = 0; i < count; i++) {
      long v = src[i] & mask;
      int free = Long.SIZE - bits;
      if (width < free) {
        acc = (acc << width) | v;
        bits += width;
      } else {
        int rem = width - free;
        long word = bits == 0 ? (v >>> rem) : ((acc << free) | (v >>> rem));
        LONG_BE.set(dst, pos, word);
        pos += Long.BYTES;
        acc = v;
        bits = rem;
      }
    }
    if (bits > 0) {
      int tailBytes = (bits + 7) >>> 3;
      long aligned = acc << (Long.SIZE - bits);
      for (int i = 0; i < tailBytes; i++) {
        dst[pos + i] = (byte) (aligned >>> (56 - (i << 3)));
      }
      pos += tailBytes;
    }
    return pos - dstOff;
  }

  /** Grows a byte buffer to hold at least {@code required} bytes. */
  static byte[] grow(byte[] buf, int required) {
    int newCap = Math.max(required, buf.length << 1);
    byte[] grown = new byte[newCap];
    System.arraycopy(buf, 0, grown, 0, buf.length);
    return grown;
  }
}
