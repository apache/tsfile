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
 * High-throughput 32-bit int RLBE encoder with 64-bit bit staging, Fibonacci LUT, and single-pass
 * segment emission.
 */
public class IntRLBE extends RLBE {

  private static final int BLOCK_BUF_SIZE = 256;
  private static final int FIB_LUT_MAX = 4096;

  private static final int[] FIB = new int[47];
  private static final long[] FIB_CODE_LUT = new long[FIB_LUT_MAX + 1];
  private static final byte[] FIB_BITS_LUT = new byte[FIB_LUT_MAX + 1];

  static {
    FIB[0] = 1;
    FIB[1] = 1;
    for (int i = 2; i < FIB.length; i++) {
      FIB[i] = FIB[i - 1] + FIB[i - 2];
    }
    for (int r = 1; r <= FIB_LUT_MAX; r++) {
      int fib = calcFibonacciStatic(r);
      int fibLen = Integer.SIZE - Integer.numberOfLeadingZeros(fib);
      long rev = Long.reverse(Integer.toUnsignedLong(fib)) >>> (Long.SIZE - fibLen);
      FIB_CODE_LUT[r] = (rev << 1) | 1L;
      FIB_BITS_LUT[r] = (byte) (fibLen + 1);
    }
  }

  private final int[] diffValue = new int[blockSize + 1];
  private int previousValue;

  private long bitBuffer;
  private int bitsUsed;
  private final byte[] blockBuf = new byte[BLOCK_BUF_SIZE + Long.BYTES];
  private int blockPos;

  public IntRLBE() {
    super();
    reset();
  }

  protected void reset() {
    writeIndex = -1;
    if (LengthCode == null || LengthCode.length != blockSize + 1) {
      LengthCode = new int[blockSize + 1];
    }
    bitBuffer = 0L;
    bitsUsed = 0;
    blockPos = 0;
    byteBuffer = 0;
    numberLeftInBuffer = 0;
  }

  private static int binaryLength(int val) {
    return val == 0 ? 1 : Integer.SIZE - Integer.numberOfLeadingZeros(val);
  }

  private static int calcFibonacciStatic(int val) {
    int i = 1;
    while (i + 1 < FIB.length && FIB[i] <= val) {
      i++;
    }
    int valfib = 0;
    while (val > 0) {
      while (FIB[i] > val && i >= 1) {
        i--;
      }
      valfib |= (1 << (i - 1));
      val -= FIB[i];
    }
    return valfib;
  }

  protected int calcFibonacci(int val) {
    return calcFibonacciStatic(val);
  }

  public void encodeValue(int value, ByteArrayOutputStream out) {
    int idx = ++writeIndex;
    if (idx == 0) {
      diffValue[0] = value;
      LengthCode[0] = binaryLength(value);
      previousValue = value;
      return;
    }
    int delta = value - previousValue;
    diffValue[idx] = delta;
    LengthCode[idx] = binaryLength(delta);
    previousValue = value;
    if (idx == blockSize - 1) {
      flushBlock(out);
    }
  }

  @Override
  public void encode(int value, ByteArrayOutputStream out) {
    encodeValue(value, out);
  }

  @Override
  public void flush(ByteArrayOutputStream out) {
    flushBlock(out);
  }

  protected void flushBlock(ByteArrayOutputStream out) {
    int lastIdx = writeIndex;
    if (lastIdx == -1) {
      return;
    }
    writeCleanBits(Integer.toUnsignedLong(lastIdx + 1), 32, out);

    int[] lengths = LengthCode;
    int[] diffs = diffValue;
    int i = 0;
    while (i <= lastIdx) {
      int len = lengths[i];
      int end = i + 1;
      while (end <= lastIdx && lengths[end] == len) {
        end++;
      }
      int runLen = end - i;
      long fibCode;
      int fibBits;
      if (runLen <= FIB_LUT_MAX) {
        fibCode = FIB_CODE_LUT[runLen];
        fibBits = FIB_BITS_LUT[runLen];
      } else {
        int fib = calcFibonacciStatic(runLen);
        int fibLen = Integer.SIZE - Integer.numberOfLeadingZeros(fib);
        fibCode = ((Long.reverse(Integer.toUnsignedLong(fib)) >>> (Long.SIZE - fibLen)) << 1) | 1L;
        fibBits = fibLen + 1;
      }
      writeCleanBits(((long) len << fibBits) | fibCode, 6 + fibBits, out);

      if (len == Integer.SIZE) {
        for (int j = i; j < end; j++) {
          writeCleanBits(diffs[j] & Integer.MAX_VALUE, Integer.SIZE, out);
        }
      } else {
        for (int j = i; j < end; j++) {
          writeCleanBits(diffs[j], len, out);
        }
      }
      i = end;
    }

    clearBuffer(out);
    reset();
  }

  @Override
  public int getOneItemMaxSize() {
    return 16;
  }

  @Override
  public long getMaxByteSize() {
    return 20L * blockSize;
  }

  protected void writeBit(boolean b, ByteArrayOutputStream out) {
    bitBuffer = (bitBuffer << 1) | (b ? 1L : 0L);
    if (++bitsUsed == Long.SIZE) {
      emitWord(bitBuffer, out);
      bitBuffer = 0L;
      bitsUsed = 0;
    }
  }

  protected void writeBits(long value, int bits, ByteArrayOutputStream out) {
    if (bits <= 0) {
      return;
    }
    long clean = bits == Long.SIZE ? value : (value & ((1L << bits) - 1L));
    writeCleanBits(clean, bits, out);
  }

  private void writeCleanBits(long value, int bits, ByteArrayOutputStream out) {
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

  private void emitWord(long word, ByteArrayOutputStream out) {
    EncodingBitUtils.LONG_BE.set(blockBuf, blockPos, word);
    blockPos += Long.BYTES;
    if (blockPos == BLOCK_BUF_SIZE) {
      out.write(blockBuf, 0, BLOCK_BUF_SIZE);
      blockPos = 0;
    }
  }

  protected void clearBuffer(ByteArrayOutputStream out) {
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
}
