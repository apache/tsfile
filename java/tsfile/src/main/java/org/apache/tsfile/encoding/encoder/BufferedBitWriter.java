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

/**
 * Shared 64-bit MSB-first bit accumulator with a 256-byte staging buffer, used by the Gorilla V1,
 * Gorilla V2 / Chimp, and RLBE encoders. Each encoder previously kept its own copy of the same
 * writeCleanBits/emitWord logic, so a fix to one copy (for example the full-width 64-bit shift)
 * could silently diverge from the others.
 *
 * <p>The staging buffer has 8 bytes of slack. Tail flushes can therefore write the final aligned
 * word without a bounds check, and the two flush modes below retain the exact byte layouts of the
 * encoders that use them.
 */
final class BufferedBitWriter {

  private static final int BLOCK_BUF_SIZE = 256;

  private final byte[] blockBuf = new byte[BLOCK_BUF_SIZE + Long.BYTES];
  private long bitBuffer;
  private int bitsUsed;
  private int blockPos;

  /** Whole buffered bytes plus the whole bytes of the pending partial word. */
  int pendingBytes() {
    return blockPos + (bitsUsed >>> 3);
  }

  /** Retained heap bytes of the staging buffer. */
  long retainedBytes() {
    return blockBuf.length;
  }

  /** Writes a 32-bit little-endian first value before any bit-level output. */
  void writeFirstIntLE(int value) {
    EncodingBitUtils.INT_LE.set(blockBuf, blockPos, value);
    blockPos += Integer.BYTES;
  }

  /** Writes a 64-bit little-endian first value before any bit-level output. */
  void writeFirstLongLE(long value) {
    EncodingBitUtils.LONG_LE.set(blockBuf, blockPos, value);
    blockPos += Long.BYTES;
  }

  /** Appends one bit. */
  void writeBit(boolean value, ByteArrayOutputStream out) {
    bitBuffer = (bitBuffer << 1) | (value ? 1L : 0L);
    if (++bitsUsed == Long.SIZE) {
      emitWord(bitBuffer, out);
      bitBuffer = 0L;
      bitsUsed = 0;
    }
  }

  /** Appends a 0 bit. */
  void skipBit(ByteArrayOutputStream out) {
    bitBuffer <<= 1;
    if (++bitsUsed == Long.SIZE) {
      emitWord(bitBuffer, out);
      bitBuffer = 0L;
      bitsUsed = 0;
    }
  }

  /**
   * Appends the lowest {@code bits} (1..64) of {@code value} MSB-first. Caller guarantees all bits
   * above {@code bits - 1} are zero.
   */
  void writeCleanBits(long value, int bits, ByteArrayOutputStream out) {
    if (bits == Long.SIZE && bitsUsed == 0) {
      // Do not rely on the Java shift modulo behavior for (bitBuffer << 64).
      emitWord(value, out);
      return;
    }
    int free = Long.SIZE - bitsUsed;
    if (bits < free) {
      bitBuffer = (bitBuffer << bits) | value;
      bitsUsed += bits;
      return;
    }
    int rem = bits - free;
    long word = (bitBuffer << free) | (value >>> rem);
    emitWord(word, out);
    bitBuffer = value & ((1L << rem) - 1L);
    bitsUsed = rem;
  }

  /** Appends the lowest {@code bits} of {@code value}, masking any dirty high bits. */
  void writeBits(long value, int bits, ByteArrayOutputStream out) {
    if (bits <= 0) {
      return;
    }
    long clean = bits == Long.SIZE ? value : (value & ((1L << bits) - 1L));
    writeCleanBits(clean, bits, out);
  }

  /**
   * Flushes complete words and the remaining partial word as whole bytes. Used by Gorilla V1 and
   * RLBE, whose decoders do not expect a trailing zero byte at an aligned boundary.
   */
  void clearBuffer(ByteArrayOutputStream out) {
    int extraBytes = (bitsUsed + 7) >>> 3;
    if (extraBytes > 0) {
      long aligned = bitBuffer << (Long.SIZE - bitsUsed);
      EncodingBitUtils.LONG_BE.set(blockBuf, blockPos, aligned);
      blockPos += extraBytes;
      bitBuffer = 0L;
      bitsUsed = 0;
    }
    if (blockPos > 0) {
      out.write(blockBuf, 0, blockPos);
      blockPos = 0;
    }
  }

  /**
   * Flushes staged bytes and remaining bits in one stream write, always preserving the extra
   * trailing zero byte on byte-aligned boundaries expected by Gorilla V2 / Chimp decoders.
   */
  void flushWithTrailingZeroByte(ByteArrayOutputStream out) {
    long aligned = bitsUsed == 0 ? 0L : (bitBuffer << (Long.SIZE - bitsUsed));
    EncodingBitUtils.LONG_BE.set(blockBuf, blockPos, aligned);
    int totalBytes = blockPos + (bitsUsed >>> 3) + 1;
    out.write(blockBuf, 0, totalBytes);
    bitBuffer = 0L;
    bitsUsed = 0;
    blockPos = 0;
  }

  void reset() {
    bitBuffer = 0L;
    bitsUsed = 0;
    blockPos = 0;
  }

  private void emitWord(long word, ByteArrayOutputStream out) {
    EncodingBitUtils.LONG_BE.set(blockBuf, blockPos, word);
    blockPos += Long.BYTES;
    if (blockPos >= BLOCK_BUF_SIZE) {
      out.write(blockBuf, 0, blockPos);
      blockPos = 0;
    }
  }
}
