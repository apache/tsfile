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

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.file.metadata.statistics.Statistics;
import org.apache.tsfile.utils.BitMap;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.Arrays;

/**
 * High-throughput primitive long RLE/bit-packing encoder.
 *
 * <p>Values are appended to a primitive {@code long[]} instead of a boxed list. At flush time
 * {@link #computeBitWidth} performs one OR scan over the page: the bit length of the OR is the
 * maximum bit length of any value, which is exactly the single RLE bit width written to the page
 * header. The body is then written directly from the primitive buffer, without the old {@code
 * LongPacker}/generic RLE re-encoding pass. All-zero pages use width 1.
 */
public class LongRleEncoder extends RleEncoder<Long> {

  private static final int GROUP_SIZE = TSFileConfig.RLE_MIN_REPEATED_NUM;
  private static final int MAX_BIT_PACKED_GROUPS = TSFileConfig.RLE_MAX_BIT_PACKED_NUM;

  private long[] longValues = new long[256];
  private int longValueCount;

  private final long[] tailGroup = new long[GROUP_SIZE];
  private byte[] outBuf = new byte[1024];
  private final byte[] lengthHeader = new byte[5];

  public LongRleEncoder() {
    super();
  }

  /** Compatibility constructor for callers that pre-size the batch buffer. */
  public LongRleEncoder(int initialValueCount) {
    this();
    if (initialValueCount > longValues.length) {
      longValues = new long[initialValueCount];
    }
  }

  @Override
  public void encode(long value, ByteArrayOutputStream out) {
    if (longValueCount == longValues.length) {
      longValues = Arrays.copyOf(longValues, longValues.length << 1);
    }
    longValues[longValueCount++] = value;
  }

  public void encodeBatch(long[] values, int offset, int count, ByteArrayOutputStream out) {
    int n = longValueCount;
    long[] arr = longValues;
    int end = offset + count;
    for (int i = offset; i < end; i++) {
      if (n == arr.length) {
        arr = Arrays.copyOf(arr, arr.length << 1);
        longValues = arr;
      }
      arr[n++] = values[i];
    }
    longValueCount = n;
  }

  public void encodeBatch(
      long[] values,
      BitMap bitMap,
      int bitMapOffset,
      int batchSize,
      int arrayOffset,
      ByteArrayOutputStream out) {
    int n = longValueCount;
    long[] arr = longValues;
    int end = arrayOffset + batchSize;
    for (int i = arrayOffset; i < end; i++) {
      if (bitMap != null && bitMap.isMarked(bitMapOffset + i - arrayOffset)) {
        continue;
      }
      if (n == arr.length) {
        arr = Arrays.copyOf(arr, arr.length << 1);
        longValues = arr;
      }
      arr[n++] = values[i];
    }
    longValueCount = n;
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
    int n = longValueCount;
    long[] arr = longValues;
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
      if (n == arr.length) {
        arr = Arrays.copyOf(arr, arr.length << 1);
        longValues = arr;
      }
      arr[n++] = value;
    }
    longValueCount = n;
  }

  @Override
  public void flush(ByteArrayOutputStream out) throws IOException {
    int count = longValueCount;
    if (count == 0) {
      out.write(0);
      reset();
      return;
    }

    long[] src = longValues;
    // One OR scan replaces the old per-value width scan; the width is needed before the body can
    // be written and must remain identical to the generic RLE format.
    int width = computeBitWidth(src, count);
    this.bitWidth = width;

    int maxGroups = (count + 7) >>> 3;
    int maxBytes = 1 + maxGroups * (width + 2) + 16;
    byte[] dst = outBuf;
    if (dst.length < maxBytes) {
      dst = new byte[Math.max(maxBytes, dst.length << 1)];
      outBuf = dst;
    }

    int pos = 0;
    dst[pos++] = (byte) width;

    int runHeaderPos = -1;
    int groupCount = 0;
    int i = 0;

    while (i < count) {
      if (i + GROUP_SIZE <= count && all8Equal(src, i)) {
        if (runHeaderPos >= 0) {
          dst[runHeaderPos] = (byte) ((groupCount << 1) | 1);
          dst[runHeaderPos + 1] = GROUP_SIZE;
          runHeaderPos = -1;
          groupCount = 0;
        }
        long val = src[i];
        int runEnd = i + GROUP_SIZE;
        int maxEnd = Math.min(count, i + TSFileConfig.RLE_MAX_REPEATED_NUM);
        while (runEnd < maxEnd && src[runEnd] == val) {
          runEnd++;
        }
        int runLen = runEnd - i;
        pos = EncodingBitUtils.writeUnsignedVarInt(runLen << 1, dst, pos);
        pos = EncodingBitUtils.writeLongLittleEndianPadded(val, width, dst, pos);
        i = runEnd;
      } else {
        if (groupCount == MAX_BIT_PACKED_GROUPS) {
          dst[runHeaderPos] = (byte) ((groupCount << 1) | 1);
          dst[runHeaderPos + 1] = GROUP_SIZE;
          runHeaderPos = -1;
          groupCount = 0;
        }
        if (runHeaderPos < 0) {
          runHeaderPos = pos;
          pos += 2;
        }
        if (i + GROUP_SIZE <= count) {
          EncodingBitUtils.pack8Longs(src, i, dst, pos, width);
          pos += width;
          groupCount++;
          i += GROUP_SIZE;
        } else {
          int rem = count - i;
          System.arraycopy(src, i, tailGroup, 0, rem);
          Arrays.fill(tailGroup, rem, GROUP_SIZE, 0L);
          EncodingBitUtils.pack8Longs(tailGroup, 0, dst, pos, width);
          pos += width;
          groupCount++;
          dst[runHeaderPos] = (byte) ((groupCount << 1) | 1);
          dst[runHeaderPos + 1] = (byte) rem;
          runHeaderPos = -1;
          groupCount = 0;
          i = count;
        }
      }
    }

    if (runHeaderPos >= 0) {
      dst[runHeaderPos] = (byte) ((groupCount << 1) | 1);
      dst[runHeaderPos + 1] = GROUP_SIZE;
    }

    int headerLen = EncodingBitUtils.writeUnsignedVarInt(pos, lengthHeader, 0);
    out.write(lengthHeader, 0, headerLen);
    out.write(dst, 0, pos);
    reset();
  }

  /**
   * Computes the page RLE bit width in one pass over the primitive values. The bit length of the OR
   * of all values is the maximum bit length of any value, so one OR scan and one {@code
   * numberOfLeadingZeros} call replace the old per-value maximum calculation. All-zero pages use
   * width 1, matching the original encoding.
   */
  private static int computeBitWidth(long[] values, int count) {
    long orAll = 0L;
    for (int i = 0; i < count; i++) {
      orAll |= values[i];
    }
    return orAll == 0L ? 1 : Long.SIZE - Long.numberOfLeadingZeros(orAll);
  }

  private static boolean all8Equal(long[] v, int i) {
    long first = v[i];
    return v[i + 1] == first
        && v[i + 2] == first
        && v[i + 3] == first
        && v[i + 4] == first
        && v[i + 5] == first
        && v[i + 6] == first
        && v[i + 7] == first;
  }

  @Override
  protected void reset() {
    longValueCount = 0;
    bitWidth = 0;
  }

  @Override
  protected void writeRleRun() throws IOException {
    // Handled inline in flush().
  }

  @Override
  protected void clearBuffer() {}

  @Override
  protected void convertBuffer() {}

  @Override
  public int getOneItemMaxSize() {
    return 77;
  }

  @Override
  public long getMaxByteSize() {
    int groupNum = (longValueCount / 8 + 1) / 63 + 1;
    return 8L + groupNum * 5L + (long) longValueCount * 8L;
  }
}
