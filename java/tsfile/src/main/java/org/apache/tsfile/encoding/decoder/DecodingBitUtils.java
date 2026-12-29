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

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;

/** Word-granular bit unpacking helpers mirrored from the encoder's pack routines. */
final class DecodingBitUtils {

  private static final VarHandle INT_BE =
      MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.BIG_ENDIAN);
  private static final VarHandle LONG_BE =
      MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.BIG_ENDIAN);

  private DecodingBitUtils() {}

  static void unpack8Ints(byte[] src, int srcOff, int[] dst, int dstOff, int width) {
    if (width == Integer.SIZE) {
      for (int i = 0; i < 8; i++) {
        dst[dstOff + i] = (int) INT_BE.get(src, srcOff + (i << 2));
      }
      return;
    }
    if (width == Byte.SIZE) {
      long w = (long) LONG_BE.get(src, srcOff);
      dst[dstOff] = (int) (w >>> 56);
      dst[dstOff + 1] = (int) ((w >>> 48) & 0xFFL);
      dst[dstOff + 2] = (int) ((w >>> 40) & 0xFFL);
      dst[dstOff + 3] = (int) ((w >>> 32) & 0xFFL);
      dst[dstOff + 4] = (int) ((w >>> 24) & 0xFFL);
      dst[dstOff + 5] = (int) ((w >>> 16) & 0xFFL);
      dst[dstOff + 6] = (int) ((w >>> 8) & 0xFFL);
      dst[dstOff + 7] = (int) (w & 0xFFL);
      return;
    }
    if (width < Byte.SIZE) {
      long acc = 0L;
      for (int i = 0; i < width; i++) {
        acc = (acc << 8) | (src[srcOff + i] & 0xFFL);
      }
      int mask = (1 << width) - 1;
      for (int i = 0; i < 8; i++) {
        dst[dstOff + i] = (int) ((acc >>> ((7 - i) * width)) & mask);
      }
      return;
    }
    int mask = (1 << width) - 1;
    long acc = 0L;
    int bits = 0;
    int pos = srcOff;
    int end = srcOff + width;
    for (int i = 0; i < 8; i++) {
      if (bits < width) {
        if (pos + Integer.BYTES <= end) {
          acc = (acc << 32) | Integer.toUnsignedLong((int) INT_BE.get(src, pos));
          pos += Integer.BYTES;
          bits += 32;
        } else {
          while (bits < width) {
            acc = (acc << 8) | (src[pos++] & 0xFFL);
            bits += 8;
          }
        }
      }
      bits -= width;
      dst[dstOff + i] = (int) (acc >>> bits) & mask;
    }
  }

  static void unpack8Longs(byte[] src, int srcOff, long[] dst, int dstOff, int width) {
    if (width == Long.SIZE) {
      for (int i = 0; i < 8; i++) {
        dst[dstOff + i] = (long) LONG_BE.get(src, srcOff + (i << 3));
      }
      return;
    }
    if (width == Byte.SIZE) {
      long w = (long) LONG_BE.get(src, srcOff);
      dst[dstOff] = w >>> 56;
      dst[dstOff + 1] = (w >>> 48) & 0xFFL;
      dst[dstOff + 2] = (w >>> 40) & 0xFFL;
      dst[dstOff + 3] = (w >>> 32) & 0xFFL;
      dst[dstOff + 4] = (w >>> 24) & 0xFFL;
      dst[dstOff + 5] = (w >>> 16) & 0xFFL;
      dst[dstOff + 6] = (w >>> 8) & 0xFFL;
      dst[dstOff + 7] = w & 0xFFL;
      return;
    }
    if (width < Byte.SIZE) {
      long acc = 0L;
      for (int i = 0; i < width; i++) {
        acc = (acc << 8) | (src[srcOff + i] & 0xFFL);
      }
      long mask = (1L << width) - 1L;
      for (int i = 0; i < 8; i++) {
        dst[dstOff + i] = (acc >>> ((7 - i) * width)) & mask;
      }
      return;
    }
    if (width <= Integer.SIZE) {
      long mask = (1L << width) - 1L;
      long acc = 0L;
      int bits = 0;
      int pos = srcOff;
      int end = srcOff + width;
      for (int i = 0; i < 8; i++) {
        if (bits < width) {
          if (pos + Integer.BYTES <= end) {
            acc = (acc << 32) | Integer.toUnsignedLong((int) INT_BE.get(src, pos));
            pos += Integer.BYTES;
            bits += 32;
          } else {
            while (bits < width) {
              acc = (acc << 8) | (src[pos++] & 0xFFL);
              bits += 8;
            }
          }
        }
        bits -= width;
        dst[dstOff + i] = (acc >>> bits) & mask;
      }
      return;
    }
    long mask = (1L << width) - 1L;
    int bitPos = 0;
    int end = srcOff + width;
    for (int i = 0; i < 8; i++) {
      int byteIdx = srcOff + (bitPos >>> 3);
      int bitOff = bitPos & 7;
      long val;
      if (byteIdx + Long.BYTES <= end) {
        long w = (long) LONG_BE.get(src, byteIdx);
        if (bitOff + width <= Long.SIZE) {
          val = (w << bitOff) >>> (Long.SIZE - width);
        } else {
          int loBits = bitOff + width - Long.SIZE;
          long hi = (w << bitOff) >>> (Long.SIZE - width);
          long lo = (src[byteIdx + Long.BYTES] & 0xFFL) >>> (Byte.SIZE - loBits);
          val = hi | lo;
        }
      } else {
        long acc = 0L;
        int needBits = bitOff + width;
        int bytesNeeded = (needBits + 7) >>> 3;
        for (int b = 0; b < bytesNeeded; b++) {
          acc = (acc << 8) | (src[byteIdx + b] & 0xFFL);
        }
        val = (acc >>> ((bytesNeeded << 3) - needBits)) & mask;
      }
      dst[dstOff + i] = val;
      bitPos += width;
    }
  }

  static void decodeDeltaInts(
      byte[] src, int srcOff, int count, int width, int minDelta, int firstValue, int[] dst) {
    dst[0] = firstValue;
    if (count == 0) {
      return;
    }
    if (width == 0) {
      int acc = firstValue;
      for (int i = 1; i <= count; i++) {
        acc += minDelta;
        dst[i] = acc;
      }
      return;
    }
    if (width == Integer.SIZE) {
      int acc = firstValue;
      for (int i = 0; i < count; i++) {
        acc += ((int) INT_BE.get(src, srcOff + (i << 2))) + minDelta;
        dst[i + 1] = acc;
      }
      return;
    }
    int mask = (1 << width) - 1;
    int end = srcOff + ((count * width + 7) >>> 3);
    long acc = 0L;
    int bits = 0;
    int pos = srcOff;
    int prefix = firstValue;
    for (int i = 0; i < count; i++) {
      if (bits < width) {
        if (pos + Integer.BYTES <= end) {
          acc = (acc << 32) | Integer.toUnsignedLong((int) INT_BE.get(src, pos));
          pos += Integer.BYTES;
          bits += 32;
        } else {
          while (bits < width) {
            acc = (acc << 8) | (src[pos++] & 0xFFL);
            bits += 8;
          }
        }
      }
      bits -= width;
      prefix += (((int) (acc >>> bits)) & mask) + minDelta;
      dst[i + 1] = prefix;
    }
  }

  static void decodeDeltaLongs(
      byte[] src, int srcOff, int count, int width, long minDelta, long firstValue, long[] dst) {
    dst[0] = firstValue;
    if (count == 0) {
      return;
    }
    if (width == 0) {
      long acc = firstValue;
      for (int i = 1; i <= count; i++) {
        acc += minDelta;
        dst[i] = acc;
      }
      return;
    }
    if (width == Long.SIZE) {
      long acc = firstValue;
      for (int i = 0; i < count; i++) {
        acc += ((long) LONG_BE.get(src, srcOff + (i << 3))) + minDelta;
        dst[i + 1] = acc;
      }
      return;
    }
    if (width <= Integer.SIZE) {
      long mask = (1L << width) - 1L;
      int end = srcOff + ((count * width + 7) >>> 3);
      long acc = 0L;
      int bits = 0;
      int pos = srcOff;
      long prefix = firstValue;
      for (int i = 0; i < count; i++) {
        if (bits < width) {
          if (pos + Integer.BYTES <= end) {
            acc = (acc << 32) | Integer.toUnsignedLong((int) INT_BE.get(src, pos));
            pos += Integer.BYTES;
            bits += 32;
          } else {
            while (bits < width) {
              acc = (acc << 8) | (src[pos++] & 0xFFL);
              bits += 8;
            }
          }
        }
        bits -= width;
        prefix += ((acc >>> bits) & mask) + minDelta;
        dst[i + 1] = prefix;
      }
      return;
    }
    long mask = (1L << width) - 1L;
    int bitPos = 0;
    int end = srcOff + ((count * width + 7) >>> 3);
    long prefix = firstValue;
    for (int i = 0; i < count; i++) {
      int byteIdx = srcOff + (bitPos >>> 3);
      int bitOff = bitPos & 7;
      long delta;
      if (byteIdx + Long.BYTES <= end) {
        long w = (long) LONG_BE.get(src, byteIdx);
        if (bitOff + width <= Long.SIZE) {
          delta = (w << bitOff) >>> (Long.SIZE - width);
        } else {
          int loBits = bitOff + width - Long.SIZE;
          long hi = (w << bitOff) >>> (Long.SIZE - width);
          long lo = (src[byteIdx + Long.BYTES] & 0xFFL) >>> (Byte.SIZE - loBits);
          delta = hi | lo;
        }
      } else {
        long tmp = 0L;
        int needBits = bitOff + width;
        int bytesNeeded = (needBits + 7) >>> 3;
        for (int b = 0; b < bytesNeeded; b++) {
          tmp = (tmp << 8) | (src[byteIdx + b] & 0xFFL);
        }
        delta = (tmp >>> ((bytesNeeded << 3) - needBits)) & mask;
      }
      prefix += delta + minDelta;
      dst[i + 1] = prefix;
      bitPos += width;
    }
  }
}
