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
 * High-throughput 64-bit long RLBE encoder with 64-bit bit staging, Fibonacci LUT, and single-pass
 * segment emission.
 */
public class LongRLBE extends RLBE {

  private static final int FIB_LUT_MAX = 4096;

  private static final long[] FIB = new long[47];
  private static final long[] FIB_CODE_LUT = new long[FIB_LUT_MAX + 1];
  private static final byte[] FIB_BITS_LUT = new byte[FIB_LUT_MAX + 1];

  static {
    FIB[0] = 1L;
    FIB[1] = 1L;
    for (int i = 2; i < FIB.length; i++) {
      FIB[i] = FIB[i - 1] + FIB[i - 2];
    }
    for (int r = 1; r <= FIB_LUT_MAX; r++) {
      long fib = calcFibonacciStatic(r);
      int fibLen = Long.SIZE - Long.numberOfLeadingZeros(fib);
      long rev = Long.reverse(fib) >>> (Long.SIZE - fibLen);
      FIB_CODE_LUT[r] = (rev << 1) | 1L;
      FIB_BITS_LUT[r] = (byte) (fibLen + 1);
    }
  }

  private final long[] diffValue = new long[blockSize + 1];
  private long previousValue;

  private final BufferedBitWriter bitWriter = new BufferedBitWriter();

  public LongRLBE() {
    super();
    reset();
  }

  @Override
  public long getRetainedByteSize() {
    return (long) diffValue.length * Long.BYTES + bitWriter.retainedBytes();
  }

  protected void reset() {
    writeIndex = -1;
    if (LengthCode == null || LengthCode.length != blockSize + 1) {
      LengthCode = new int[blockSize + 1];
    }
    bitWriter.reset();
    byteBuffer = 0;
    numberLeftInBuffer = 0;
  }

  private static int binaryLength(long val) {
    return val == 0L ? 1 : Long.SIZE - Long.numberOfLeadingZeros(val);
  }

  private static long calcFibonacciStatic(long val) {
    int i = 1;
    while (i + 1 < FIB.length && FIB[i] <= val) {
      i++;
    }
    long valfib = 0L;
    while (val > 0L) {
      while (FIB[i] > val && i >= 1) {
        i--;
      }
      valfib |= (1L << (i - 1));
      val -= FIB[i];
    }
    return valfib;
  }

  protected long calcFibonacci(long val) {
    return calcFibonacciStatic(val);
  }

  public void encodeValue(long value, ByteArrayOutputStream out) {
    int idx = ++writeIndex;
    if (idx == 0) {
      diffValue[0] = value;
      LengthCode[0] = binaryLength(value);
      previousValue = value;
      return;
    }
    long delta = value - previousValue;
    diffValue[idx] = delta;
    LengthCode[idx] = binaryLength(delta);
    previousValue = value;
    if (idx == blockSize - 1) {
      flushBlock(out);
    }
  }

  @Override
  public void encode(long value, ByteArrayOutputStream out) {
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
    long[] diffs = diffValue;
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
        long fib = calcFibonacciStatic(runLen);
        int fibLen = Long.SIZE - Long.numberOfLeadingZeros(fib);
        fibCode = ((Long.reverse(fib) >>> (Long.SIZE - fibLen)) << 1) | 1L;
        fibBits = fibLen + 1;
      }
      writeCleanBits(((long) len << fibBits) | fibCode, 7 + fibBits, out);

      if (len == Long.SIZE) {
        // Legacy wire format: a full-width difference has its sign bit masked off before being
        // written as an unsigned payload. This is historical encoder behavior required for
        // byte-for-byte compatibility; do not replace it with the raw value.
        for (int j = i; j < end; j++) {
          writeCleanBits(diffs[j] & Long.MAX_VALUE, Long.SIZE, out);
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
    return 32;
  }

  @Override
  public long getMaxByteSize() {
    return 40L * blockSize;
  }

  protected void writeBit(boolean b, ByteArrayOutputStream out) {
    bitWriter.writeBit(b, out);
  }

  protected void writeBits(long value, int bits, ByteArrayOutputStream out) {
    bitWriter.writeBits(value, bits, out);
  }

  private void writeCleanBits(long value, int bits, ByteArrayOutputStream out) {
    bitWriter.writeCleanBits(value, bits, out);
  }

  protected void clearBuffer(ByteArrayOutputStream out) {
    bitWriter.clearBuffer(out);
  }
}
