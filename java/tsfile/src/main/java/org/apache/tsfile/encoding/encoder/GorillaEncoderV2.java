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

/**
 * Base Gorilla V2 / Chimp bit-stream encoder backed by a 64-bit accumulator and 1 KiB block buffer.
 */
public abstract class GorillaEncoderV2 extends Encoder {

  private static final int BLOCK_BUF_SIZE = 256;

  protected boolean firstValueWasWritten = false;
  protected int storedLeadingZeros = Integer.MAX_VALUE;
  protected int storedTrailingZeros = 0;

  private long bitBuffer;
  private int bitsUsed;
  // Extra 8-byte slack allows single-instruction tail flush without bounds checks.
  private final byte[] blockBuf = new byte[BLOCK_BUF_SIZE + Long.BYTES];
  private int blockPos;

  protected GorillaEncoderV2() {
    super(TSEncoding.GORILLA);
  }

  @Override
  public final long getMaxByteSize() {
    return 0;
  }

  @Override
  public int getPendingByteCount() {
    return blockPos + (bitsUsed >>> 3);
  }

  protected void reset() {
    firstValueWasWritten = false;
    storedLeadingZeros = Integer.MAX_VALUE;
    storedTrailingZeros = 0;
    bitBuffer = 0L;
    bitsUsed = 0;
    blockPos = 0;
  }

  /** Appends a 0 bit. */
  protected final void skipBit(ByteArrayOutputStream out) {
    bitBuffer <<= 1;
    if (++bitsUsed == Long.SIZE) {
      emitWord(bitBuffer, out);
      bitBuffer = 0L;
      bitsUsed = 0;
    }
  }

  /** Appends a 1 bit. */
  protected final void writeBit(ByteArrayOutputStream out) {
    bitBuffer = (bitBuffer << 1) | 1L;
    if (++bitsUsed == Long.SIZE) {
      emitWord(bitBuffer, out);
      bitBuffer = 0L;
      bitsUsed = 0;
    }
  }

  /**
   * Appends the lowest {@code bits} (1..64) of {@code value}, MSB-first. Caller guarantees upper
   * bits above {@code bits - 1} are zero.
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

  /** Appends the lowest {@code bits} of {@code value}, masking any dirty high bits. */
  protected void writeBits(long value, int bits, ByteArrayOutputStream out) {
    if (bits <= 0) {
      return;
    }
    long clean = bits == Long.SIZE ? value : (value & ((1L << bits) - 1L));
    writeCleanBits(clean, bits, out);
  }

  private void emitWord(long word, ByteArrayOutputStream out) {
    EncodingBitUtils.LONG_BE.set(blockBuf, blockPos, word);
    blockPos += Long.BYTES;
    if (blockPos == BLOCK_BUF_SIZE) {
      out.write(blockBuf, 0, BLOCK_BUF_SIZE);
      blockPos = 0;
    }
  }

  /**
   * Flushes staged bytes and remaining bits in a single stream write, always preserving the extra
   * trailing zero byte on byte-aligned boundaries expected by Gorilla V2 / Chimp decoders.
   */
  protected void flushRemainingBits(ByteArrayOutputStream out) {
    long aligned = bitsUsed == 0 ? 0L : (bitBuffer << (Long.SIZE - bitsUsed));
    EncodingBitUtils.LONG_BE.set(blockBuf, blockPos, aligned);
    int totalBytes = blockPos + (bitsUsed >>> 3) + 1;
    out.write(blockBuf, 0, totalBytes);
    bitBuffer = 0L;
    bitsUsed = 0;
    blockPos = 0;
  }
}
