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

/**
 * TS_2DIFF encoder writing in place, for the time stream (int64) and for INT32/INT64 values.
 *
 * <p>A block holds a first value and up to {@code blockSize} deltas. While a block is open its raw
 * deltas are stored right behind the space for the block header; when the block closes (full, or at
 * {@link #finish()}), the minimum delta and the bit width are known, the header is written and the
 * deltas are packed forward over their own raw form. The packed form is never longer than the raw
 * deltas, and delta {@code i} is read before any of its bytes is overwritten.
 */
final class Ts2Diff {

  private final byte[] buf;
  private final int start;
  private final int limit;
  private final int blockSize;
  private final boolean int32;
  private final int headerLen;
  private final int rawLen;

  /** End of the closed blocks: where the next block's header goes. */
  private int write;

  private boolean open;
  private int pending;
  private long first;
  private long previous;
  private long minDelta;

  /**
   * @param int32 true for the 32-bit variant (INT32 values), false for 64 bits (time, INT64)
   */
  Ts2Diff(byte[] buf, int start, int limit, int blockSize, boolean int32) {
    this.buf = buf;
    this.start = start;
    this.limit = limit;
    this.blockSize = blockSize;
    this.int32 = int32;
    this.headerLen = int32 ? 16 : 24;
    this.rawLen = int32 ? 4 : 8;
    reset();
  }

  void reset() {
    write = start;
    open = false;
    pending = 0;
  }

  /** Bytes needed in the area if {@code next} more values were appended to the open block. */
  private int requiredEnd(int next) {
    if (!open) {
      return write + headerLen + (next - 1) * rawLen;
    }
    return write + headerLen + (pending + next) * rawLen;
  }

  /** True if one more value fits into the area (including the open block's headroom). */
  boolean fits() {
    return requiredEnd(1) <= limit;
  }

  void append(long value) {
    if (int32) {
      value = (int) value;
    }
    if (!open) {
      open = true;
      pending = 0;
      first = value;
      previous = value;
      minDelta = int32 ? Integer.MAX_VALUE : Long.MAX_VALUE;
      return;
    }
    long delta = int32 ? (long) ((int) value - (int) previous) : value - previous;
    int rawOff = write + headerLen + pending * rawLen;
    if (int32) {
      ByteWriter.putInt(buf, rawOff, (int) delta);
    } else {
      ByteWriter.putLong(buf, rawOff, delta);
    }
    if (delta < minDelta) {
      minDelta = delta;
    }
    previous = value;
    pending++;
    if (pending == blockSize) {
      closeBlock();
    }
  }

  private long rawDelta(int i) {
    int off = write + headerLen + i * rawLen;
    return int32 ? ByteWriter.getInt(buf, off) : ByteWriter.getLong(buf, off);
  }

  private long packed(long delta) {
    return int32 ? ((int) delta - (int) minDelta) & 0xFFFFFFFFL : delta - minDelta;
  }

  private void closeBlock() {
    int width = 0;
    for (int i = 0; i < pending; i++) {
      long v = packed(rawDelta(i));
      width =
          Math.max(
              width,
              int32
                  ? 32 - Integer.numberOfLeadingZeros((int) v)
                  : 64 - Long.numberOfLeadingZeros(v));
    }
    int dataStart = write + headerLen;
    long bitBase = (long) dataStart * 8;
    for (int i = 0; i < pending; i++) {
      long v = packed(rawDelta(i));
      ByteWriter.putBits(buf, bitBase + (long) i * width, v, width);
    }
    long usedBits = (long) pending * width;
    int dataLen = (int) ((usedBits + 7) / 8);
    if ((usedBits & 7) != 0) {
      int last = dataStart + dataLen - 1;
      int keep = (int) (usedBits & 7);
      buf[last] = (byte) (buf[last] & (0xFF << (8 - keep)));
    }
    int off = ByteWriter.putInt(buf, write, pending);
    off = ByteWriter.putInt(buf, off, width);
    if (int32) {
      off = ByteWriter.putInt(buf, off, (int) minDelta);
      ByteWriter.putInt(buf, off, (int) first);
    } else {
      off = ByteWriter.putLong(buf, off, minDelta);
      ByteWriter.putLong(buf, off, first);
    }
    write = dataStart + dataLen;
    open = false;
    pending = 0;
  }

  /** Closes the open block; returns the end of the stream. */
  int finish() {
    if (open) {
      closeBlock();
    }
    return write;
  }

  /** Current end of the used space, including the open block's raw deltas. */
  int used() {
    return open ? write + headerLen + pending * rawLen : write;
  }

  int start() {
    return start;
  }

  int limit() {
    return limit;
  }
}
