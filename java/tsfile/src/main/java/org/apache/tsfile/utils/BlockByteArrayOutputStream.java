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
package org.apache.tsfile.utils;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

/** Block-based byte sink for page-level value output. */
public final class BlockByteArrayOutputStream extends PublicBAOS {

  private static final int BLOCK_SIZE = 4096;

  private final List<byte[]> blocks = new ArrayList<>();

  public BlockByteArrayOutputStream() {
    super();
    addInheritedBufferAsFirstBlock();
  }

  /**
   * Reserves the requested capacity as the first block. The inherited buffer is reused instead of
   * being left as an unused second allocation, so the retained memory never exceeds the requested
   * capacity plus the blocks actually needed by the written data.
   */
  public BlockByteArrayOutputStream(int initialCapacity) {
    super(initialCapacity);
    addInheritedBufferAsFirstBlock();
  }

  private void addInheritedBufferAsFirstBlock() {
    if (getBuf().length > 0) {
      blocks.add(getBuf());
      currentBlock = getBuf();
    }
  }

  private byte[] currentBlock;
  private int blockIndex;
  private int blockPos;
  private int totalSize;

  private void allocateFirstBlock() {
    if (currentBlock == null) {
      if (blocks.isEmpty()) {
        currentBlock = new byte[BLOCK_SIZE];
        blocks.add(currentBlock);
      } else {
        currentBlock = blocks.get(0);
      }
    }
  }

  private void advanceBlock() {
    blockIndex++;
    if (blockIndex == blocks.size()) {
      currentBlock = new byte[BLOCK_SIZE];
      blocks.add(currentBlock);
    } else {
      currentBlock = blocks.get(blockIndex);
    }
    blockPos = 0;
  }

  @Override
  public void write(int b) {
    allocateFirstBlock();
    if (blockPos == currentBlock.length) {
      advanceBlock();
    }
    currentBlock[blockPos++] = (byte) b;
    totalSize++;
  }

  @Override
  public void write(byte[] b, int off, int len) {
    if (len == 0) {
      return;
    }
    byte[] block = currentBlock;
    if (block != null) {
      int remaining = block.length - blockPos;
      if (len <= remaining) {
        System.arraycopy(b, off, block, blockPos, len);
        blockPos += len;
        totalSize += len;
        return;
      }
      if (len <= BLOCK_SIZE) {
        // A small write crossing the block boundary can be finished with one advance and two
        // copies, avoiding the generic multi-block loop (Gorilla emits 8-byte words per flush).
        int first = remaining;
        System.arraycopy(b, off, block, blockPos, first);
        totalSize += first;
        advanceBlock();
        int rest = len - first;
        System.arraycopy(b, off + first, currentBlock, 0, rest);
        blockPos = rest;
        totalSize += rest;
        return;
      }
    }
    writeSlow(b, off, len);
  }

  private void writeSlow(byte[] b, int off, int len) {
    allocateFirstBlock();
    while (len > 0) {
      if (blockPos == currentBlock.length) {
        advanceBlock();
      }
      int copy = Math.min(len, currentBlock.length - blockPos);
      System.arraycopy(b, off, currentBlock, blockPos, copy);
      blockPos += copy;
      off += copy;
      len -= copy;
      totalSize += copy;
    }
  }

  /** Fast path for small Plain values whose varint header is one byte. */
  public boolean writePlainValue1(int header, byte[] bytes) {
    byte[] block = currentBlock;
    int total = 1 + bytes.length;
    if (block == null || blockPos + total > block.length) {
      return false;
    }
    int pos = blockPos;
    block[pos++] = (byte) header;
    System.arraycopy(bytes, 0, block, pos, bytes.length);
    blockPos += total;
    totalSize += total;
    return true;
  }

  /**
   * Writes a Plain value (varint header + bytes) directly into the block stream, splitting across
   * blocks only when the value does not fit in the current block.
   */
  public void writePlainValue(int unsignedLength, byte[] bytes) {
    allocateFirstBlock();
    int headerLen;
    if (unsignedLength <= 0x7F) {
      headerLen = 1;
    } else if (unsignedLength <= 0x3FFF) {
      headerLen = 2;
    } else if (unsignedLength <= 0x1FFFFF) {
      headerLen = 3;
    } else if (unsignedLength <= 0xFFFFFFF) {
      headerLen = 4;
    } else {
      headerLen = 5;
    }
    int total = headerLen + bytes.length;
    if (blockPos + total <= currentBlock.length) {
      int pos = blockPos;
      int v = unsignedLength;
      while ((v & ~0x7F) != 0) {
        currentBlock[pos++] = (byte) ((v & 0x7F) | 0x80);
        v >>>= 7;
      }
      currentBlock[pos++] = (byte) v;
      System.arraycopy(bytes, 0, currentBlock, pos, bytes.length);
      blockPos += total;
      totalSize += total;
      return;
    }
    int v = unsignedLength;
    while ((v & ~0x7F) != 0) {
      writeByteAcross((byte) ((v & 0x7F) | 0x80));
      v >>>= 7;
    }
    writeByteAcross((byte) v);
    int off = 0;
    int len = bytes.length;
    while (len > 0) {
      if (blockPos == currentBlock.length) {
        advanceBlock();
      }
      int copy = Math.min(len, currentBlock.length - blockPos);
      System.arraycopy(bytes, off, currentBlock, blockPos, copy);
      blockPos += copy;
      totalSize += copy;
      off += copy;
      len -= copy;
    }
  }

  private void writeByteAcross(byte value) {
    if (blockPos == currentBlock.length) {
      advanceBlock();
    }
    currentBlock[blockPos++] = value;
    totalSize++;
  }

  public void copyTo(ByteBuffer target) {
    int remaining = totalSize;
    for (byte[] block : blocks) {
      if (remaining <= 0) {
        return;
      }
      int n = Math.min(block.length, remaining);
      target.put(block, 0, n);
      remaining -= n;
    }
  }

  @Override
  public void writeTo(OutputStream out) throws IOException {
    int remaining = totalSize;
    for (byte[] block : blocks) {
      if (remaining <= 0) {
        return;
      }
      int n = Math.min(block.length, remaining);
      out.write(block, 0, n);
      remaining -= n;
    }
  }

  @Override
  public byte[] toByteArray() {
    byte[] result = new byte[totalSize];
    int pos = 0;
    int remaining = totalSize;
    for (byte[] block : blocks) {
      if (remaining <= 0) {
        break;
      }
      int n = Math.min(block.length, remaining);
      System.arraycopy(block, 0, result, pos, n);
      pos += n;
      remaining -= n;
    }
    return result;
  }

  @Override
  public void reset() {
    blockIndex = 0;
    blockPos = 0;
    totalSize = 0;
    currentBlock = blocks.isEmpty() ? null : blocks.get(0);
  }

  /** Retained backing array bytes, for the global flush memory estimate. */
  public long retainedBytes() {
    long retained = 0;
    for (byte[] block : blocks) {
      retained += block.length;
    }
    return retained;
  }

  @Override
  public int size() {
    return totalSize;
  }
}
