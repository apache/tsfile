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
import org.apache.tsfile.file.metadata.statistics.Statistics;
import org.apache.tsfile.i18n.Messages;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.utils.BytesUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.IOException;

/** Delta-of-delta binary encoder with fused two-diff/bitwidth pass and single-write block flush. */
public abstract class DeltaBinaryEncoder extends Encoder {

  protected static final int BLOCK_DEFAULT_SIZE = 128;
  private static final Logger logger = LoggerFactory.getLogger(DeltaBinaryEncoder.class);

  protected ByteArrayOutputStream out;
  protected int blockSize;
  protected byte[] encodingBlockBuffer;
  protected int writeIndex = -1;
  protected int writeWidth = 0;
  protected final byte[] headerScratch = new byte[Long.BYTES];

  protected DeltaBinaryEncoder(int size) {
    super(TSEncoding.TS_2DIFF);
    this.blockSize = size;
  }

  protected abstract void writeHeader() throws IOException;

  protected abstract void writeValueToBytes(int i);

  protected abstract void calcTwoDiff(int i);

  protected abstract void reset();

  protected abstract int calculateBitWidthsForDeltaBlockBuffer();

  protected abstract long getPackedValue(int i);

  protected final void writeIntHeader(int value, ByteArrayOutputStream out) throws IOException {
    EncodingBitUtils.INT_BE.set(headerScratch, 0, value);
    out.write(headerScratch, 0, Integer.BYTES);
  }

  protected final void writeLongHeader(long value, ByteArrayOutputStream out) throws IOException {
    EncodingBitUtils.LONG_BE.set(headerScratch, 0, value);
    out.write(headerScratch, 0, Long.BYTES);
  }

  @Override
  public void flush(ByteArrayOutputStream out) {
    flushBlockBufferSafely(out);
  }

  protected final void flushBlockBufferSafely(ByteArrayOutputStream out) {
    try {
      flushBlockBuffer(out);
    } catch (IOException e) {
      logger.error(Messages.get("log.encoding.flush_data_failed"), e);
    }
  }

  protected void flushBlockBuffer(ByteArrayOutputStream out) throws IOException {
    if (writeIndex == -1) {
      return;
    }
    this.out = out;
    for (int i = 0; i < writeIndex; i++) {
      calcTwoDiff(i);
    }
    writeWidth = calculateBitWidthsForDeltaBlockBuffer();
    writeIntHeader(writeIndex, out);
    writeIntHeader(writeWidth, out);
    writeHeader();
    if (writeWidth > 0) {
      long[] tmp = new long[writeIndex];
      for (int i = 0; i < writeIndex; i++) {
        tmp[i] = getPackedValue(i);
      }
      int len = EncodingBitUtils.packLongs(tmp, writeIndex, writeWidth, encodingBlockBuffer, 0);
      out.write(encodingBlockBuffer, 0, len);
    }
    reset();
    writeIndex = -1;
  }

  /**
   * Preserves the low bits of the final partial byte, matching BytesUtils.intToBytes/longToBytes.
   */
  private static void restoreIntTail(
      byte[] dst, int dstOff, int count, int width, int oldTailByte) {
    int totalBits = count * width;
    if ((totalBits & 7) == 0) {
      return;
    }
    int rem = totalBits & 7;
    int tailIdx = dstOff + ((totalBits + 7) >>> 3) - 1;
    int keepMask = (1 << (8 - rem)) - 1;
    dst[tailIdx] = (byte) (((oldTailByte & keepMask) | (dst[tailIdx] & ~keepMask)) & 0xFF);
  }

  private static void restoreLongTail(
      byte[] dst, int dstOff, int count, int width, int oldTailByte) {
    int totalBits = count * width;
    if ((totalBits & 7) == 0) {
      return;
    }
    int rem = totalBits & 7;
    int tailIdx = dstOff + ((totalBits + 7) >>> 3) - 1;
    int keepMask = (1 << (8 - rem)) - 1;
    dst[tailIdx] = (byte) (((oldTailByte & keepMask) | (dst[tailIdx] & ~keepMask)) & 0xFF);
  }

  public static class IntDeltaEncoder extends DeltaBinaryEncoder {

    private static final int HEADER_BYTES = Integer.BYTES * 4;

    private final int[] deltaBlockBuffer;
    private int firstValue;
    private int previousValue;
    private int minDeltaBase;

    public IntDeltaEncoder() {
      this(BLOCK_DEFAULT_SIZE);
    }

    public IntDeltaEncoder(int size) {
      super(size);
      this.deltaBlockBuffer = new int[this.blockSize];
      this.encodingBlockBuffer = new byte[HEADER_BYTES + blockSize * Integer.BYTES + Long.BYTES];
      reset();
    }

    @Override
    public void encode(int value, ByteArrayOutputStream out) {
      encodeValue(value, out);
    }

    public void encodeValue(int value, ByteArrayOutputStream out) {
      int idx = writeIndex;
      if (idx == -1) {
        writeIndex = 0;
        firstValue = value;
        previousValue = value;
        return;
      }
      int delta = value - previousValue;
      previousValue = value;
      if (delta < minDeltaBase) {
        minDeltaBase = delta;
      }
      deltaBlockBuffer[idx++] = delta;
      writeIndex = idx;
      if (idx == blockSize) {
        flushBlockFast(out);
      }
    }

    public void encodeBatch(int[] values, int offset, int count, ByteArrayOutputStream out) {
      int idx = writeIndex;
      int prev = previousValue;
      int min = minDeltaBase;
      int first = firstValue;
      int end = offset + count;
      for (int i = offset; i < end; i++) {
        int value = values[i];
        if (idx == -1) {
          idx = 0;
          first = value;
          prev = value;
          continue;
        }
        int delta = value - prev;
        prev = value;
        if (delta < min) {
          min = delta;
        }
        deltaBlockBuffer[idx++] = delta;
        if (idx == blockSize) {
          writeIndex = idx;
          previousValue = prev;
          minDeltaBase = min;
          firstValue = first;
          flushBlockFast(out);
          idx = -1;
          prev = 0;
          min = Integer.MAX_VALUE;
          first = 0;
        }
      }
      writeIndex = idx;
      previousValue = prev;
      minDeltaBase = min;
      firstValue = first;
    }

    public void encodeBatch(
        int[] values,
        BitMap bitMap,
        int bitMapOffset,
        int batchSize,
        int arrayOffset,
        ByteArrayOutputStream out) {
      int idx = writeIndex;
      int prev = previousValue;
      int min = minDeltaBase;
      int first = firstValue;
      int end = arrayOffset + batchSize;
      for (int i = arrayOffset; i < end; i++) {
        if (bitMap != null && bitMap.isMarked(bitMapOffset + i - arrayOffset)) {
          continue;
        }
        int value = values[i];
        if (idx == -1) {
          idx = 0;
          first = value;
          prev = value;
          continue;
        }
        int delta = value - prev;
        prev = value;
        if (delta < min) {
          min = delta;
        }
        deltaBlockBuffer[idx++] = delta;
        if (idx == blockSize) {
          writeIndex = idx;
          previousValue = prev;
          minDeltaBase = min;
          firstValue = first;
          flushBlockFast(out);
          idx = -1;
          prev = 0;
          min = Integer.MAX_VALUE;
          first = 0;
        }
      }
      writeIndex = idx;
      previousValue = prev;
      minDeltaBase = min;
      firstValue = first;
    }

    public void encodeBatchWithStats(
        int[] values,
        BitMap bitMap,
        int bitMapOffset,
        int batchSize,
        int arrayOffset,
        long[] timestamps,
        Statistics<?> statistics,
        ByteArrayOutputStream out) {
      int idx = writeIndex;
      int prev = previousValue;
      int min = minDeltaBase;
      int first = firstValue;
      int end = arrayOffset + batchSize;
      byte[] source = bitMap.getByteArray();
      int sourcePos = bitMapOffset;
      for (int i = arrayOffset; i < end; i++) {
        boolean isNull = ((source[sourcePos >>> 3] >>> (sourcePos & 7)) & 1) != 0;
        sourcePos++;
        if (isNull) {
          continue;
        }
        int value = values[i];
        if (statistics != null) {
          statistics.update(timestamps[i], value);
        }
        if (idx == -1) {
          idx = 0;
          first = value;
          prev = value;
          continue;
        }
        int delta = value - prev;
        prev = value;
        if (delta < min) {
          min = delta;
        }
        deltaBlockBuffer[idx++] = delta;
        if (idx == blockSize) {
          writeIndex = idx;
          previousValue = prev;
          minDeltaBase = min;
          firstValue = first;
          flushBlockFast(out);
          idx = -1;
          prev = 0;
          min = Integer.MAX_VALUE;
          first = 0;
        }
      }
      writeIndex = idx;
      previousValue = prev;
      minDeltaBase = min;
      firstValue = first;
    }

    public void encodeBatchWithStats(
        int[] values,
        boolean[] isNullArray,
        int batchSize,
        int arrayOffset,
        long[] timestamps,
        Statistics<?> statistics,
        ByteArrayOutputStream out) {
      int idx = writeIndex;
      int prev = previousValue;
      int min = minDeltaBase;
      int first = firstValue;
      if (statistics != null) {
        statistics.updateBatch(timestamps, values, isNullArray, batchSize, arrayOffset);
      }
      int end = arrayOffset + batchSize;
      for (int i = arrayOffset; i < end; i++) {
        if (isNullArray[i]) {
          continue;
        }
        int value = values[i];
        if (idx == -1) {
          idx = 0;
          first = value;
          prev = value;
          continue;
        }
        int delta = value - prev;
        prev = value;
        if (delta < min) {
          min = delta;
        }
        deltaBlockBuffer[idx++] = delta;
        if (idx == blockSize) {
          writeIndex = idx;
          previousValue = prev;
          minDeltaBase = min;
          firstValue = first;
          flushBlockFast(out);
          idx = -1;
          prev = 0;
          min = Integer.MAX_VALUE;
          first = 0;
        }
      }
      writeIndex = idx;
      previousValue = prev;
      minDeltaBase = min;
      firstValue = first;
    }

    @Override
    public void flush(ByteArrayOutputStream out) {
      flushBlockFast(out);
    }

    private void flushBlockFast(ByteArrayOutputStream out) {
      if (getClass() != IntDeltaEncoder.class) {
        flushBlockBufferSafely(out);
        return;
      }
      int count = writeIndex;
      if (count == -1) {
        return;
      }
      int[] deltas = deltaBlockBuffer;
      int min = minDeltaBase;

      int or0 = 0;
      int or1 = 0;
      int or2 = 0;
      int or3 = 0;
      int i = 0;
      int limit = count & ~3;
      for (; i < limit; i += 4) {
        int d0 = deltas[i] - min;
        deltas[i] = d0;
        int d1 = deltas[i + 1] - min;
        deltas[i + 1] = d1;
        int d2 = deltas[i + 2] - min;
        deltas[i + 2] = d2;
        int d3 = deltas[i + 3] - min;
        deltas[i + 3] = d3;
        or0 |= d0;
        or1 |= d1;
        or2 |= d2;
        or3 |= d3;
      }
      int orAll = or0 | or1 | or2 | or3;
      for (; i < count; i++) {
        int d = deltas[i] - min;
        deltas[i] = d;
        orAll |= d;
      }
      int width = orAll == 0 ? 0 : Integer.SIZE - Integer.numberOfLeadingZeros(orAll);
      writeWidth = width;

      byte[] dst = encodingBlockBuffer;
      EncodingBitUtils.INT_BE.set(dst, 0, count);
      EncodingBitUtils.INT_BE.set(dst, 4, width);
      EncodingBitUtils.INT_BE.set(dst, 8, min);
      EncodingBitUtils.INT_BE.set(dst, 12, firstValue);

      int payloadLen = 0;
      if (width > 0 && count > 0) {
        int totalBits = count * width;
        int oldTail = 0;
        if ((totalBits & 7) != 0) {
          int tailIdx = HEADER_BYTES + ((totalBits + 7) >>> 3) - 1;
          oldTail = dst[tailIdx] & 0xFF;
        }
        payloadLen = EncodingBitUtils.packInts(deltas, count, width, dst, HEADER_BYTES);
        restoreIntTail(dst, HEADER_BYTES, count, width, oldTail);
      }
      out.write(dst, 0, HEADER_BYTES + payloadLen);

      reset();
      writeIndex = -1;
    }

    @Override
    protected void reset() {
      firstValue = 0;
      previousValue = 0;
      minDeltaBase = Integer.MAX_VALUE;
    }

    @Override
    protected int calculateBitWidthsForDeltaBlockBuffer() {
      int orAll = 0;
      for (int i = 0; i < writeIndex; i++) {
        orAll |= deltaBlockBuffer[i];
      }
      return orAll == 0 ? 0 : Integer.SIZE - Integer.numberOfLeadingZeros(orAll);
    }

    @Override
    protected void writeValueToBytes(int i) {
      BytesUtils.intToBytes(deltaBlockBuffer[i], encodingBlockBuffer, writeWidth * i, writeWidth);
    }

    @Override
    protected long getPackedValue(int i) {
      return deltaBlockBuffer[i] & 0xFFFFFFFFL;
    }

    @Override
    protected void calcTwoDiff(int i) {
      deltaBlockBuffer[i] -= minDeltaBase;
    }

    @Override
    protected void writeHeader() throws IOException {
      writeIntHeader(minDeltaBase, out);
      writeIntHeader(firstValue, out);
    }

    @Override
    public int getOneItemMaxSize() {
      return Integer.BYTES;
    }

    @Override
    public long getMaxByteSize() {
      return 24L + (long) writeIndex * Integer.BYTES;
    }
  }

  public static class LongDeltaEncoder extends DeltaBinaryEncoder {

    private static final int HEADER_BYTES = Integer.BYTES * 2 + Long.BYTES * 2;

    private final long[] deltaBlockBuffer;
    private long firstValue;
    private long previousValue;
    private long minDeltaBase;

    public LongDeltaEncoder() {
      this(BLOCK_DEFAULT_SIZE);
    }

    public LongDeltaEncoder(int size) {
      super(size);
      this.deltaBlockBuffer = new long[this.blockSize];
      this.encodingBlockBuffer = new byte[HEADER_BYTES + blockSize * Long.BYTES + Long.BYTES];
      reset();
    }

    @Override
    public void encode(long value, ByteArrayOutputStream out) {
      encodeValue(value, out);
    }

    public void encodeValue(long value, ByteArrayOutputStream out) {
      int idx = writeIndex;
      if (idx == -1) {
        writeIndex = 0;
        firstValue = value;
        previousValue = value;
        return;
      }
      long delta = value - previousValue;
      previousValue = value;
      if (delta < minDeltaBase) {
        minDeltaBase = delta;
      }
      deltaBlockBuffer[idx++] = delta;
      writeIndex = idx;
      if (idx == blockSize) {
        flushBlockFast(out);
      }
    }

    public void encodeBatch(long[] values, int offset, int count, ByteArrayOutputStream out) {
      int idx = writeIndex;
      long prev = previousValue;
      long min = minDeltaBase;
      long first = firstValue;
      int end = offset + count;
      for (int i = offset; i < end; i++) {
        long value = values[i];
        if (idx == -1) {
          idx = 0;
          first = value;
          prev = value;
          continue;
        }
        long delta = value - prev;
        prev = value;
        if (delta < min) {
          min = delta;
        }
        deltaBlockBuffer[idx++] = delta;
        if (idx == blockSize) {
          writeIndex = idx;
          previousValue = prev;
          minDeltaBase = min;
          firstValue = first;
          flushBlockFast(out);
          idx = -1;
          prev = 0L;
          min = Long.MAX_VALUE;
          first = 0L;
        }
      }
      writeIndex = idx;
      previousValue = prev;
      minDeltaBase = min;
      firstValue = first;
    }

    public void encodeBatch(
        long[] values,
        BitMap bitMap,
        int bitMapOffset,
        int batchSize,
        int arrayOffset,
        ByteArrayOutputStream out) {
      int idx = writeIndex;
      long prev = previousValue;
      long min = minDeltaBase;
      long first = firstValue;
      int end = arrayOffset + batchSize;
      for (int i = arrayOffset; i < end; i++) {
        if (bitMap != null && bitMap.isMarked(bitMapOffset + i - arrayOffset)) {
          continue;
        }
        long value = values[i];
        if (idx == -1) {
          idx = 0;
          first = value;
          prev = value;
          continue;
        }
        long delta = value - prev;
        prev = value;
        if (delta < min) {
          min = delta;
        }
        deltaBlockBuffer[idx++] = delta;
        if (idx == blockSize) {
          writeIndex = idx;
          previousValue = prev;
          minDeltaBase = min;
          firstValue = first;
          flushBlockFast(out);
          idx = -1;
          prev = 0L;
          min = Long.MAX_VALUE;
          first = 0L;
        }
      }
      writeIndex = idx;
      previousValue = prev;
      minDeltaBase = min;
      firstValue = first;
    }

    public void encodeBatchWithStats(
        long[] values,
        BitMap bitMap,
        int bitMapOffset,
        int batchSize,
        int arrayOffset,
        long[] timestamps,
        Statistics<?> statistics,
        ByteArrayOutputStream out) {
      int idx = writeIndex;
      long prev = previousValue;
      long min = minDeltaBase;
      long first = firstValue;
      int end = arrayOffset + batchSize;
      byte[] source = bitMap.getByteArray();
      int sourcePos = bitMapOffset;
      for (int i = arrayOffset; i < end; i++) {
        boolean isNull = ((source[sourcePos >>> 3] >>> (sourcePos & 7)) & 1) != 0;
        sourcePos++;
        if (isNull) {
          continue;
        }
        long value = values[i];
        if (statistics != null) {
          statistics.update(timestamps[i], value);
        }
        if (idx == -1) {
          idx = 0;
          first = value;
          prev = value;
          continue;
        }
        long delta = value - prev;
        prev = value;
        if (delta < min) {
          min = delta;
        }
        deltaBlockBuffer[idx++] = delta;
        if (idx == blockSize) {
          writeIndex = idx;
          previousValue = prev;
          minDeltaBase = min;
          firstValue = first;
          flushBlockFast(out);
          idx = -1;
          prev = 0L;
          min = Long.MAX_VALUE;
          first = 0L;
        }
      }
      writeIndex = idx;
      previousValue = prev;
      minDeltaBase = min;
      firstValue = first;
    }

    public void encodeBatchWithStats(
        long[] values,
        boolean[] isNullArray,
        int batchSize,
        int arrayOffset,
        long[] timestamps,
        Statistics<?> statistics,
        ByteArrayOutputStream out) {
      int idx = writeIndex;
      long prev = previousValue;
      long min = minDeltaBase;
      long first = firstValue;
      if (statistics != null) {
        statistics.updateBatch(timestamps, values, isNullArray, batchSize, arrayOffset);
      }
      int end = arrayOffset + batchSize;
      for (int i = arrayOffset; i < end; i++) {
        if (isNullArray[i]) {
          continue;
        }
        long value = values[i];
        if (idx == -1) {
          idx = 0;
          first = value;
          prev = value;
          continue;
        }
        long delta = value - prev;
        prev = value;
        if (delta < min) {
          min = delta;
        }
        deltaBlockBuffer[idx++] = delta;
        if (idx == blockSize) {
          writeIndex = idx;
          previousValue = prev;
          minDeltaBase = min;
          firstValue = first;
          flushBlockFast(out);
          idx = -1;
          prev = 0L;
          min = Long.MAX_VALUE;
          first = 0L;
        }
      }
      writeIndex = idx;
      previousValue = prev;
      minDeltaBase = min;
      firstValue = first;
    }

    @Override
    public void flush(ByteArrayOutputStream out) {
      flushBlockFast(out);
    }

    private void flushBlockFast(ByteArrayOutputStream out) {
      if (getClass() != LongDeltaEncoder.class) {
        flushBlockBufferSafely(out);
        return;
      }
      int count = writeIndex;
      if (count == -1) {
        return;
      }
      long[] deltas = deltaBlockBuffer;
      long min = minDeltaBase;

      long or0 = 0L;
      long or1 = 0L;
      long or2 = 0L;
      long or3 = 0L;
      int i = 0;
      int limit = count & ~3;
      for (; i < limit; i += 4) {
        long d0 = deltas[i] - min;
        deltas[i] = d0;
        long d1 = deltas[i + 1] - min;
        deltas[i + 1] = d1;
        long d2 = deltas[i + 2] - min;
        deltas[i + 2] = d2;
        long d3 = deltas[i + 3] - min;
        deltas[i + 3] = d3;
        or0 |= d0;
        or1 |= d1;
        or2 |= d2;
        or3 |= d3;
      }
      long orAll = or0 | or1 | or2 | or3;
      for (; i < count; i++) {
        long d = deltas[i] - min;
        deltas[i] = d;
        orAll |= d;
      }
      int width = orAll == 0L ? 0 : Long.SIZE - Long.numberOfLeadingZeros(orAll);
      writeWidth = width;

      byte[] dst = encodingBlockBuffer;
      EncodingBitUtils.INT_BE.set(dst, 0, count);
      EncodingBitUtils.INT_BE.set(dst, 4, width);
      EncodingBitUtils.LONG_BE.set(dst, 8, min);
      EncodingBitUtils.LONG_BE.set(dst, 16, firstValue);

      int payloadLen = 0;
      if (width > 0 && count > 0) {
        int totalBits = count * width;
        int oldTail = 0;
        if ((totalBits & 7) != 0) {
          int tailIdx = HEADER_BYTES + ((totalBits + 7) >>> 3) - 1;
          oldTail = dst[tailIdx] & 0xFF;
        }
        payloadLen = EncodingBitUtils.packLongs(deltas, count, width, dst, HEADER_BYTES);
        restoreLongTail(dst, HEADER_BYTES, count, width, oldTail);
      }
      out.write(dst, 0, HEADER_BYTES + payloadLen);

      reset();
      writeIndex = -1;
    }

    @Override
    protected void reset() {
      firstValue = 0L;
      previousValue = 0L;
      minDeltaBase = Long.MAX_VALUE;
    }

    @Override
    protected int calculateBitWidthsForDeltaBlockBuffer() {
      long orAll = 0L;
      for (int i = 0; i < writeIndex; i++) {
        orAll |= deltaBlockBuffer[i];
      }
      return orAll == 0L ? 0 : Long.SIZE - Long.numberOfLeadingZeros(orAll);
    }

    @Override
    protected void writeValueToBytes(int i) {
      BytesUtils.longToBytes(deltaBlockBuffer[i], encodingBlockBuffer, writeWidth * i, writeWidth);
    }

    @Override
    protected long getPackedValue(int i) {
      return deltaBlockBuffer[i];
    }

    @Override
    protected void calcTwoDiff(int i) {
      deltaBlockBuffer[i] -= minDeltaBase;
    }

    @Override
    protected void writeHeader() throws IOException {
      writeLongHeader(minDeltaBase, out);
      writeLongHeader(firstValue, out);
    }

    @Override
    public int getOneItemMaxSize() {
      return Long.BYTES;
    }

    @Override
    public long getMaxByteSize() {
      return 24L + (long) writeIndex * Long.BYTES;
    }
  }
}
