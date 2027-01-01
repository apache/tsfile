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
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/**
 * Branch-light MSB-first 64-bit sliding bit reader. Reads directly from a heap ByteBuffer's backing
 * array while keeping the caller-visible ByteBuffer position equal to the exact number of consumed
 * bytes.
 */
final class FastBitReader {

  private static final VarHandle LONG_BE =
      MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.BIG_ENDIAN);

  private byte[] array;
  private int baseOffset;
  private int viewOrigin;
  private int byteLimit;
  private int bytePos;
  private long bitBuf;
  private int bitsAvailable;
  private ByteBuffer source;
  private int lastSyncedPosition;

  void reset(ByteBuffer in) {
    this.source = in;
    this.lastSyncedPosition = in.position();
    this.bitBuf = 0L;
    this.bitsAvailable = 0;
    if (in.hasArray()) {
      this.array = in.array();
      this.viewOrigin = in.arrayOffset();
      this.baseOffset = in.arrayOffset() + in.position();
      this.byteLimit = in.arrayOffset() + in.limit();
      this.bytePos = this.baseOffset;
    } else {
      byte[] copy = new byte[in.remaining()];
      ByteBuffer dup = in.duplicate();
      dup.get(copy);
      this.array = copy;
      // The copy starts at source position in.position(), so array index 0 maps to that position.
      this.viewOrigin = -in.position();
      this.baseOffset = 0;
      this.byteLimit = copy.length;
      this.bytePos = 0;
    }
  }

  /**
   * Retargets the reader to a different view of the same backing segment while preserving unread
   * bits. Returns false when the view is not an equivalent continuation and a full reset is
   * required.
   */
  boolean tryRetarget(ByteBuffer in) {
    if (source == null || array == null) {
      return false;
    }
    int expectedIndex = source.position() + viewOrigin;
    if (in.hasArray()
        && in.array() == array
        && in.arrayOffset() + in.position() == expectedIndex
        && in.arrayOffset() + in.limit() == byteLimit) {
      source = in;
      viewOrigin = in.arrayOffset();
      lastSyncedPosition = in.position();
      return true;
    }
    // Other equivalent views (duplicate/slice, heap/direct/read-only, or a view over a copy) must
    // contain exactly the unread bytes. Compare once at the switch so buffered bits can be kept.
    if (expectedIndex < 0
        || expectedIndex > byteLimit
        || in.remaining() != byteLimit - expectedIndex) {
      return false;
    }
    int inPosition = in.position();
    for (int i = 0, n = in.remaining(); i < n; i++) {
      if (in.get(inPosition + i) != array[expectedIndex + i]) {
        return false;
      }
    }
    if (in.hasArray()) {
      int delta = in.arrayOffset() + inPosition - expectedIndex;
      array = in.array();
      baseOffset += delta;
      bytePos += delta;
      byteLimit = in.arrayOffset() + in.limit();
      viewOrigin = in.arrayOffset();
    } else {
      viewOrigin = expectedIndex - inPosition;
    }
    source = in;
    lastSyncedPosition = inPosition;
    return true;
  }

  private void refill(int needed) {
    // The 64-bit window cannot accept another full byte after one refill: loading
    // floor((64 - bitsAvailable) / 8) bytes leaves fewer than 8 free bits. A loop is unnecessary
    // and keeping this method small lets the JIT inline it into readBits.
    if (bitsAvailable < needed && bytePos < byteLimit) {
      int maxBytes = (Long.SIZE - bitsAvailable) >>> 3;
      int availBytes = byteLimit - bytePos;
      int takeBytes = Math.min(maxBytes, availBytes);
      if (takeBytes <= 0) {
        return;
      }
      long word;
      if (availBytes >= Long.BYTES) {
        long fullWord = (long) LONG_BE.get(array, bytePos);
        // A full 8-byte load is enough even when the current refill only consumes fewer bytes;
        // this avoids the per-byte loop for the common partial refill case.
        word = fullWord >>> ((Long.BYTES - takeBytes) << 3);
      } else {
        word = 0L;
        for (int i = 0; i < takeBytes; i++) {
          word = (word << 8) | (array[bytePos + i] & 0xFFL);
        }
      }
      bitBuf |= word << (Long.SIZE - bitsAvailable - (takeBytes << 3));
      bitsAvailable += takeBytes << 3;
      bytePos += takeBytes;
    }
  }

  long readBits(int n) {
    if (n == 0) {
      return 0L;
    }
    if (n < 0 || n > Long.SIZE) {
      throw new IllegalArgumentException("n must be in [0, 64]");
    }
    if (n <= bitsAvailable) {
      long value;
      if (n == Long.SIZE) {
        value = bitBuf;
        bitBuf = 0L;
      } else {
        value = bitBuf >>> (Long.SIZE - n);
        bitBuf <<= n;
      }
      bitsAvailable -= n;
      return value;
    }
    long value = 0L;
    int remaining = n;
    while (remaining > 0) {
      if (bitsAvailable == 0) {
        refill(remaining);
      }
      if (bitsAvailable == 0) {
        throw new BufferUnderflowException();
      }
      int take = Math.min(remaining, bitsAvailable);
      long part;
      if (take == Long.SIZE) {
        part = bitBuf;
        bitBuf = 0L;
      } else {
        part = bitBuf >>> (Long.SIZE - take);
        bitBuf <<= take;
      }
      value = (value << take) | part;
      bitsAvailable -= take;
      remaining -= take;
    }
    return value;
  }

  /** Returns the number of unread bits remaining in the backing buffer. */
  int remainingBits() {
    long bits = ((long) (byteLimit - bytePos) << 3) + bitsAvailable;
    return bits > Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) bits;
  }

  long peekBits(int n) {
    if (n == 0) {
      return 0L;
    }
    if (bitsAvailable < n) {
      refill(n);
    }
    if (bitsAvailable < n) {
      throw new BufferUnderflowException();
    }
    return n == Long.SIZE ? bitBuf : bitBuf >>> (Long.SIZE - n);
  }

  void consume(int n) {
    if (n == Long.SIZE) {
      bitBuf = 0L;
    } else {
      bitBuf <<= n;
    }
    bitsAvailable -= n;
  }

  int readBit() {
    return (int) readBits(1);
  }

  void sync(ByteBuffer in) {
    sync(in, false);
  }

  void syncEager(ByteBuffer in) {
    sync(in, true);
  }

  private void sync(ByteBuffer in, boolean eager) {
    if (in != source) {
      return;
    }
    // Bits already consumed can be derived from bytes loaded minus bits still buffered; this
    // avoids updating a counter on every readBits/consume for values that perform several reads.
    long consumedBits = ((long) (bytePos - baseOffset) << 3) - bitsAvailable;
    int consumedBytes = (int) ((consumedBits + 7L) >>> 3);
    // Every view is tracked by the source coordinate of array index 0, so duplicates and slices
    // (heap, direct or read-only) can be rebased without losing buffered bits.
    int pos = baseOffset + consumedBytes - viewOrigin;
    // Eager sync preserves the legacy position (one prefetched byte ahead). Prefetch the byte
    // before advancing so a subsequent equivalent view switch cannot lose an unread byte.
    if (eager && (consumedBits & 7L) == 0L && consumedBits > 0L && pos < in.limit()) {
      if (bitsAvailable < Byte.SIZE) {
        refill(Byte.SIZE);
      }
      if (bitsAvailable >= Byte.SIZE) {
        pos++;
      }
    }
    if (pos > in.limit()) {
      pos = in.limit();
    }
    lastSyncedPosition = pos;
    if (in.position() != pos) {
      in.position(pos);
    }
  }

  /** Discards padding bits up to the next byte boundary. */
  void alignToByte() {
    int rem = (int) ((((long) (bytePos - baseOffset) << 3) - bitsAvailable) & 7L);
    if (rem != 0) {
      readBits(Byte.SIZE - rem);
    }
  }
}
