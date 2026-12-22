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

import org.apache.tsfile.file.metadata.enums.TSEncoding;

import java.io.ByteArrayOutputStream;

/** Base Gorilla V1 encoder backed by a 64-bit bit accumulator and a 1 KiB staging buffer. */
public abstract class GorillaEncoderV1 extends Encoder {

  private static final int BLOCK_BUF_SIZE = 256;

  protected boolean flag;
  protected int leadingZeroNum;
  protected int tailingZeroNum;

  private long bitBuffer;
  private int bitsUsed;
  // Extra 8-byte slack enables branchless word stores during tail flush.
  private final byte[] blockBuf = new byte[BLOCK_BUF_SIZE + Long.BYTES];
  private int blockPos;

  protected GorillaEncoderV1() {
    super(TSEncoding.GORILLA_V1);
    this.flag = false;
  }

  @Override
  public int getPendingByteCount() {
    return blockPos + (bitsUsed >>> 3);
  }

  protected final void writeFirstIntLE(int value) {
    EncodingBitUtils.INT_LE.set(blockBuf, blockPos, value);
    blockPos += Integer.BYTES;
  }

  protected final void writeFirstLongLE(long value) {
    EncodingBitUtils.LONG_LE.set(blockBuf, blockPos, value);
    blockPos += Long.BYTES;
  }

  protected final void writeBit(boolean b, ByteArrayOutputStream out) {
    bitBuffer = (bitBuffer << 1) | (b ? 1L : 0L);
    if (++bitsUsed == Long.SIZE) {
      emitWord(bitBuffer, out);
      bitBuffer = 0L;
      bitsUsed = 0;
    }
  }

  /**
   * Appends the lowest {@code bits} (1..64) of {@code value}, MSB-first. Caller guarantees all bits
   * above {@code bits - 1} are zero.
   */
  protected final void writeCleanBits(long value, int bits, ByteArrayOutputStream out) {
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

  protected void writeBits(long value, int bits, ByteArrayOutputStream out) {
    if (bits <= 0) {
      return;
    }
    long clean = bits == Long.SIZE ? value : (value & ((1L << bits) - 1L));
    writeCleanBits(clean, bits, out);
  }

  protected void writeBits(
      long value, int fromInclusive, int toInclusive, ByteArrayOutputStream out) {
    writeBits(value >>> toInclusive, fromInclusive - toInclusive + 1, out);
  }

  private void emitWord(long word, ByteArrayOutputStream out) {
    EncodingBitUtils.LONG_BE.set(blockBuf, blockPos, word);
    blockPos += Long.BYTES;
    if (blockPos >= BLOCK_BUF_SIZE) {
      out.write(blockBuf, 0, blockPos);
      blockPos = 0;
    }
  }

  protected void writeBit(int i, ByteArrayOutputStream out) {
    writeBit(i != 0, out);
  }

  protected void writeBit(long i, ByteArrayOutputStream out) {
    writeBit(i != 0, out);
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

  protected void reset() {
    this.flag = false;
    this.bitBuffer = 0L;
    this.bitsUsed = 0;
    this.blockPos = 0;
  }
}
