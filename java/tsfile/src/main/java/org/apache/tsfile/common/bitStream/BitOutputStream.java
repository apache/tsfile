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

package org.apache.tsfile.common.bitStream;

import java.io.IOException;
import java.io.OutputStream;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;

/**
 * High-throughput MSB-first bit output stream backed by a 64-bit accumulator, 256-byte block
 * buffer, and big-endian VarHandle word stores.
 */
public class BitOutputStream extends BitStream {

  private static final VarHandle LONG_BE =
      MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.BIG_ENDIAN);
  private static final int BLOCK_BUF_SIZE = 256;

  protected OutputStream out;
  private long bitBuffer;
  protected int bufferBitCount;
  protected int bitsWritten;

  private final byte[] blockBuf = new byte[BLOCK_BUF_SIZE + Long.BYTES];
  private int blockPos;

  public BitOutputStream(OutputStream out) {
    this.out = out;
  }

  /** Retained block buffer capacity for flush memory accounting. */
  public int retainedBytes() {
    return blockBuf.length;
  }

  public void reset(OutputStream out) {
    this.out = out;
    this.bitBuffer = 0L;
    this.bufferBitCount = 0;
    this.bitsWritten = 0;
    this.blockPos = 0;
  }

  private void emitWord(long word) throws IOException {
    LONG_BE.set(blockBuf, blockPos, word);
    blockPos += Long.BYTES;
    if (blockPos == BLOCK_BUF_SIZE) {
      out.write(blockBuf, 0, BLOCK_BUF_SIZE);
      blockPos = 0;
    }
  }

  /**
   * Writes the lowest {@code numBits} (1..64) of {@code value}, MSB-first. Caller guarantees upper
   * bits above {@code numBits - 1} are zero.
   */
  public final void writeCleanBits(long value, int numBits) throws IOException {
    bitsWritten += numBits;
    if (numBits == Long.SIZE && bufferBitCount == 0) {
      // Do not rely on the Java shift modulo behavior for (bitBuffer << 64).
      emitWord(value);
      return;
    }
    int free = Long.SIZE - bufferBitCount;
    if (numBits < free) {
      bitBuffer = (bitBuffer << numBits) | value;
      bufferBitCount += numBits;
      return;
    }
    int rem = numBits - free;
    long word = (bitBuffer << free) | (value >>> rem);
    emitWord(word);
    bitBuffer = value & ((1L << rem) - 1L);
    bufferBitCount = rem;
  }

  public void writeInt(int data, int numBits) throws IOException {
    if (numBits <= 0) {
      return;
    }
    long clean =
        numBits == Integer.SIZE
            ? Integer.toUnsignedLong(data)
            : (Integer.toUnsignedLong(data) & ((1L << numBits) - 1L));
    writeCleanBits(clean, numBits);
  }

  public void writeLong(long data, int numBits) throws IOException {
    if (numBits > 64 || numBits < 0) {
      throw new IllegalArgumentException("numBits must be between 0 and 64");
    }
    if (numBits == 0) {
      return;
    }
    long clean = numBits == Long.SIZE ? data : (data & ((1L << numBits) - 1L));
    writeCleanBits(clean, numBits);
  }

  public void writeBit(boolean bit) throws IOException {
    bitsWritten++;
    bitBuffer = (bitBuffer << 1) | (bit ? 1L : 0L);
    if (++bufferBitCount == Long.SIZE) {
      emitWord(bitBuffer);
      bitBuffer = 0L;
      bufferBitCount = 0;
    }
  }

  /**
   * Writes a ZigZag-encoded 32-bit varint using Camel's 8-bit group layout: {@code (7 data bits <<
   * 1) | continuationBit}, packed into a single 8..40 bit write.
   */
  public static int writeVarInt(int value, BitOutputStream out) throws IOException {
    int u = (value << 1) ^ (value >> 31);
    if ((u & ~0x7F) == 0) {
      out.writeCleanBits((long) u << 1, 8);
      return 8;
    }
    long packed = 0L;
    int bits = 0;
    while ((u & ~0x7F) != 0) {
      packed = (packed << 8) | (((u & 0x7FL) << 1) | 1L);
      u >>>= 7;
      bits += 8;
    }
    packed = (packed << 8) | ((u & 0x7FL) << 1);
    bits += 8;
    out.writeCleanBits(packed, bits);
    return bits;
  }

  /**
   * Writes a ZigZag-encoded 64-bit varint using Camel's 8-bit group layout, packing up to 8 groups
   * (64 bits) per {@link #writeCleanBits(long, int)} call.
   */
  public static int writeVarLong(long value, BitOutputStream out) throws IOException {
    long u = (value << 1) ^ (value >> 63);
    if ((u & ~0x7FL) == 0) {
      out.writeCleanBits(u << 1, 8);
      return 8;
    }
    if ((u & ~0x3FFFL) == 0) {
      long g0 = ((u & 0x7FL) << 1) | 1L;
      long g1 = (u >>> 7) << 1;
      out.writeCleanBits((g0 << 8) | g1, 16);
      return 16;
    }
    long packed = 0L;
    int groupBits = 0;
    int totalBits = 0;
    while ((u & ~0x7FL) != 0) {
      packed = (packed << 8) | (((u & 0x7FL) << 1) | 1L);
      u >>>= 7;
      groupBits += 8;
      if (groupBits == Long.SIZE) {
        out.writeCleanBits(packed, Long.SIZE);
        totalBits += Long.SIZE;
        packed = 0L;
        groupBits = 0;
      }
    }
    packed = (packed << 8) | ((u & 0x7FL) << 1);
    groupBits += 8;
    out.writeCleanBits(packed, groupBits);
    return totalBits + groupBits;
  }

  public void close() throws IOException {
    int extraBytes = (bufferBitCount + 7) >>> 3;
    if (extraBytes > 0) {
      long aligned = bitBuffer << (Long.SIZE - bufferBitCount);
      LONG_BE.set(blockBuf, blockPos, aligned);
      blockPos += extraBytes;
      bitBuffer = 0L;
      bufferBitCount = 0;
    }
    if (blockPos > 0) {
      out.write(blockBuf, 0, blockPos);
      blockPos = 0;
    }
    out.close();
  }

  public int getBitsWritten() {
    return bitsWritten;
  }

  /**
   * Returns the number of whole bytes that are staged in this stream and have not been written to
   * the underlying {@link OutputStream} yet.
   */
  public int getPendingByteCount() {
    return blockPos + (bufferBitCount >>> 3);
  }
}
