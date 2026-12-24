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
import org.apache.tsfile.utils.BitMap;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.Arrays;

/**
 * High-throughput primitive int RLE/bit-packing encoder.
 *
 * <p>This implementation keeps the exact byte format of the generic {@link RleEncoder} path but
 * removes the per-value boxing and list/packer work from that path:
 *
 * <ul>
 *   <li>Non-boolean page values are appended to a primitive {@code int[]} instead of a {@code
 *       List<Integer>}, so encoding a page does not allocate one {@link Integer} per value.
 *       Boolean-only pages go one step further and are packed at one bit per value in {@link
 *       #booleanBits}; the bits are materialized into {@code intValues} only if a non-boolean value
 *       is appended.
 *   <li>The RLE stream has one bit width for the whole page. At flush time {@link #computeBitWidth}
 *       scans the buffered {@code int[]} once, OR-ing all values. The bit length of that OR equals
 *       the maximum bit length of any value, so one scan and one {@code numberOfLeadingZeros} call
 *       produce the same width as the old per-value width scan. All-zero pages use width 1.
 *   <li>BOOLEAN pages contain only 0 and 1, so their width is always 1. The boolean encode
 *       overloads leave {@link #booleanOnly} true and flush skips both the full-page width scan and
 *       bit packing: the packed boolean bits are copied directly into the width-1 groups. Any
 *       general int encode clears the flag. {@link #reset()} restores it for the next page.
 *   <li>{@link #flush(ByteArrayOutputStream)} writes the length prefix and the RLE/bit-packed body
 *       directly from the primitive buffer. It no longer builds the old boxed list, creates an
 *       {@code IntPacker}, or re-encodes values through the generic RLE helper.
 * </ul>
 *
 * <p>Only the BOOLEAN case may skip the width scan; integer pages still perform it so their page
 * boundaries and bytes remain unchanged.
 */
public class IntRleEncoder extends RleEncoder<Integer> {

  private static final int GROUP_SIZE = TSFileConfig.RLE_MIN_REPEATED_NUM;
  private static final int MAX_BIT_PACKED_GROUPS = TSFileConfig.RLE_MAX_BIT_PACKED_NUM;
  private static final int MAX_RETAINED_VALUES = 1 << 16;
  private static final int MAX_RETAINED_OUT_BUF = 1 << 20;
  private static final int MAX_RETAINED_BOOLEAN_BYTES = 1 << 20;
  private static final byte[] BIT_REVERSE = new byte[256];

  static {
    for (int i = 0; i < 256; i++) {
      int x = i;
      x = ((x & 0x55) << 1) | ((x >>> 1) & 0x55);
      x = ((x & 0x33) << 2) | ((x >>> 2) & 0x33);
      BIT_REVERSE[i] = (byte) ((x << 4) | (x >>> 4));
    }
  }

  private int[] intValues = new int[256];
  private int intValueCount;

  /** 1-bit-per-value storage used until a non-boolean value is appended. */
  private byte[] booleanBits = new byte[32];

  private int booleanCount;

  private final int[] tailGroup = new int[GROUP_SIZE];
  private byte[] outBuf = new byte[512];
  private final byte[] lengthHeader = new byte[5];

  /**
   * True while every value appended since the last reset came through a boolean encode path.
   * Boolean pages only contain 0/1, so flush uses bit width 1 without scanning the page for its
   * maximum width. Any int encode path clears this flag; reset restores it for the next page.
   */
  private boolean booleanOnly = true;

  public IntRleEncoder() {
    super();
  }

  /** Compatibility constructor for callers that pre-size the batch buffer. */
  public IntRleEncoder(int initialValueCount) {
    this();
    if (initialValueCount > intValues.length) {
      intValues = new int[initialValueCount];
    }
  }

  @Override
  public void encode(int value, ByteArrayOutputStream out) {
    materializeBooleanValues();
    appendValue(value);
  }

  @Override
  public void encode(boolean value, ByteArrayOutputStream out) {
    if (booleanOnly) {
      appendBoolean(value);
    } else {
      appendIntValue(value ? 1 : 0);
    }
  }

  private void appendValue(int value) {
    if (intValueCount == intValues.length) {
      intValues = Arrays.copyOf(intValues, intValues.length << 1);
    }
    intValues[intValueCount++] = value;
  }

  private void appendIntValue(int value) {
    if (intValueCount == intValues.length) {
      intValues = Arrays.copyOf(intValues, intValues.length << 1);
    }
    intValues[intValueCount++] = value;
  }

  private void appendBoolean(boolean value) {
    if (booleanBits == null) {
      booleanBits = new byte[32];
    }
    int bitIndex = booleanCount;
    int byteIndex = bitIndex >>> 3;
    if (byteIndex == booleanBits.length) {
      booleanBits = Arrays.copyOf(booleanBits, booleanBits.length << 1);
    }
    int mask = 1 << (bitIndex & 7);
    if (value) {
      booleanBits[byteIndex] |= (byte) mask;
    } else {
      booleanBits[byteIndex] &= (byte) ~mask;
    }
    booleanCount++;
    intValueCount++;
  }

  private boolean booleanAt(int bitIndex) {
    return ((booleanBits[bitIndex >>> 3] >>> (bitIndex & 7)) & 1) != 0;
  }

  private int booleanGroupByte(int start, int count) {
    int available = count - start;
    int byteIndex = start >>> 3;
    int shift = start & 7;
    long window = booleanBits[byteIndex] & 0xFFL;
    if (byteIndex + 1 < booleanBits.length) {
      window |= (booleanBits[byteIndex + 1] & 0xFFL) << 8;
    }
    int sequence = (int) ((window >>> shift) & 0xFF);
    if (available < 8) {
      sequence &= (1 << available) - 1;
    }
    return BIT_REVERSE[sequence] & 0xFF;
  }

  private void materializeBooleanValues() {
    if (!booleanOnly) {
      return;
    }
    int count = booleanCount;
    if (count > 0) {
      if (intValues.length < count) {
        intValues = new int[Math.max(count, 256)];
      }
      for (int i = 0; i < count; i++) {
        intValues[i] = booleanAt(i) ? 1 : 0;
      }
    }
    booleanOnly = false;
    booleanBits = null;
    booleanCount = 0;
  }

  public void encodeBatch(boolean[] values, int offset, int count, ByteArrayOutputStream out) {
    if (booleanOnly) {
      for (int i = offset, end = offset + count; i < end; i++) {
        appendBoolean(values[i]);
      }
      return;
    }
    int n = intValueCount;
    int[] arr = intValues;
    int end = offset + count;
    for (int i = offset; i < end; i++) {
      if (n == arr.length) {
        arr = Arrays.copyOf(arr, arr.length << 1);
        intValues = arr;
      }
      arr[n++] = values[i] ? 1 : 0;
    }
    intValueCount = n;
  }

  public void encodeBatch(
      boolean[] values,
      BitMap bitMap,
      int bitMapOffset,
      int batchSize,
      int arrayOffset,
      ByteArrayOutputStream out) {
    if (booleanOnly) {
      if (bitMap == null) {
        for (int i = arrayOffset, end = arrayOffset + batchSize; i < end; i++) {
          appendBoolean(values[i]);
        }
      } else {
        byte[] source = bitMap.getByteArray();
        int sourcePos = bitMapOffset;
        for (int i = arrayOffset, end = arrayOffset + batchSize; i < end; i++) {
          boolean isNull = ((source[sourcePos >>> 3] >>> (sourcePos & 7)) & 1) != 0;
          sourcePos++;
          if (!isNull) {
            appendBoolean(values[i]);
          }
        }
      }
      return;
    }
    int n = intValueCount;
    int[] arr = intValues;
    int end = arrayOffset + batchSize;
    for (int i = arrayOffset; i < end; i++) {
      if (bitMap != null && bitMap.isMarked(bitMapOffset + i - arrayOffset)) {
        continue;
      }
      if (n == arr.length) {
        arr = Arrays.copyOf(arr, arr.length << 1);
        intValues = arr;
      }
      arr[n++] = values[i] ? 1 : 0;
    }
    intValueCount = n;
  }

  @Override
  public void encodeBatch(
      boolean[] values,
      boolean[] isNull,
      int batchSize,
      int arrayOffset,
      ByteArrayOutputStream out) {
    if (booleanOnly) {
      for (int i = arrayOffset, end = arrayOffset + batchSize; i < end; i++) {
        if (!isNull[i]) {
          appendBoolean(values[i]);
        }
      }
      return;
    }
    int n = intValueCount;
    int[] arr = intValues;
    int end = arrayOffset + batchSize;
    for (int i = arrayOffset; i < end; i++) {
      if (isNull[i]) {
        continue;
      }
      boolean value = values[i];
      if (n == arr.length) {
        arr = Arrays.copyOf(arr, arr.length << 1);
        intValues = arr;
      }
      arr[n++] = value ? 1 : 0;
    }
    intValueCount = n;
  }

  public void encodeBatch(int[] values, int offset, int count, ByteArrayOutputStream out) {
    materializeBooleanValues();
    int n = intValueCount;
    int[] arr = intValues;
    int end = offset + count;
    for (int i = offset; i < end; i++) {
      if (n == arr.length) {
        arr = Arrays.copyOf(arr, arr.length << 1);
        intValues = arr;
      }
      arr[n++] = values[i];
    }
    intValueCount = n;
  }

  @Override
  public void encodeBatch(
      int[] values,
      BitMap bitMap,
      int bitMapOffset,
      int batchSize,
      int arrayOffset,
      ByteArrayOutputStream out) {
    materializeBooleanValues();
    int n = intValueCount;
    int[] arr = intValues;
    int end = arrayOffset + batchSize;
    if (bitMap == null) {
      for (int i = arrayOffset; i < end; i++) {
        if (n == arr.length) {
          arr = Arrays.copyOf(arr, arr.length << 1);
          intValues = arr;
        }
        arr[n++] = values[i];
      }
      intValueCount = n;
      return;
    }
    byte[] source = bitMap.getByteArray();
    int sourcePos = bitMapOffset;
    for (int i = arrayOffset; i < end; i++) {
      boolean isNull = ((source[sourcePos >>> 3] >>> (sourcePos & 7)) & 1) != 0;
      sourcePos++;
      if (isNull) {
        continue;
      }
      if (n == arr.length) {
        arr = Arrays.copyOf(arr, arr.length << 1);
        intValues = arr;
      }
      arr[n++] = values[i];
    }
    intValueCount = n;
  }

  @Override
  public void flush(ByteArrayOutputStream out) throws IOException {
    if (booleanOnly) {
      flushBoolean(out);
      return;
    }
    int count = intValueCount;
    if (count == 0) {
      out.write(0);
      reset();
      return;
    }

    int[] src = intValues;
    // General int pages need the single-pass OR scan to preserve the exact bit width that the old
    // encoder stored in the page header.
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
        int val = src[i];
        int runEnd = i + GROUP_SIZE;
        int maxEnd = Math.min(count, i + TSFileConfig.RLE_MAX_REPEATED_NUM);
        while (runEnd < maxEnd && src[runEnd] == val) {
          runEnd++;
        }
        int runLen = runEnd - i;
        pos = EncodingBitUtils.writeUnsignedVarInt(runLen << 1, dst, pos);
        pos = EncodingBitUtils.writeIntLittleEndianPadded(val, width, dst, pos);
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
          EncodingBitUtils.pack8Ints(src, i, dst, pos, width);
          pos += width;
          groupCount++;
          i += GROUP_SIZE;
        } else {
          int rem = count - i;
          System.arraycopy(src, i, tailGroup, 0, rem);
          Arrays.fill(tailGroup, rem, GROUP_SIZE, 0);
          EncodingBitUtils.pack8Ints(tailGroup, 0, dst, pos, width);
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
   * Width-1 fast path for BOOLEAN pages. Values are already packed one bit per value, so eight
   * consecutive equal bits become an RLE group without a width scan or bit packing; otherwise the
   * pre-packed byte is emitted directly as one bit-packed group.
   */
  private void flushBoolean(ByteArrayOutputStream out) throws IOException {
    int count = intValueCount;
    if (count == 0) {
      out.write(0);
      reset();
      return;
    }
    this.bitWidth = 1;
    int maxGroups = (count + 7) >>> 3;
    int maxBytes = 1 + maxGroups * 3 + 16;
    byte[] dst = outBuf;
    if (dst.length < maxBytes) {
      dst = new byte[Math.max(maxBytes, dst.length << 1)];
      outBuf = dst;
    }

    int pos = 0;
    dst[pos++] = 1;
    int runHeaderPos = -1;
    int groupCount = 0;
    int i = 0;
    while (i < count) {
      if (i + GROUP_SIZE <= count && isBooleanRun(i, count)) {
        if (runHeaderPos >= 0) {
          dst[runHeaderPos] = (byte) ((groupCount << 1) | 1);
          dst[runHeaderPos + 1] = GROUP_SIZE;
          runHeaderPos = -1;
          groupCount = 0;
        }
        boolean value = booleanAt(i);
        int runEnd = i + GROUP_SIZE;
        int maxEnd = Math.min(count, i + TSFileConfig.RLE_MAX_REPEATED_NUM);
        while (runEnd < maxEnd && booleanAt(runEnd) == value) {
          runEnd++;
        }
        int runLen = runEnd - i;
        pos = EncodingBitUtils.writeUnsignedVarInt(runLen << 1, dst, pos);
        pos = EncodingBitUtils.writeIntLittleEndianPadded(value ? 1 : 0, 1, dst, pos);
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
          dst[pos++] = (byte) booleanGroupByte(i, count);
          groupCount++;
          i += GROUP_SIZE;
        } else {
          int rem = count - i;
          dst[pos++] = (byte) booleanGroupByte(i, count);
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

  private boolean isBooleanRun(int start, int count) {
    int group = booleanGroupByte(start, count);
    return group == 0 || group == 0xFF;
  }

  /**
   * Computes the page RLE bit width in one pass over the primitive values. The bit length of the OR
   * of all values is the maximum bit length of any value, so this is equivalent to the old
   * per-value {@code getIntMaxBitWidth} scan but performs one {@code numberOfLeadingZeros} at the
   * end. An all-zero page still uses width 1, matching the original encoding.
   */
  private static int computeBitWidth(int[] values, int count) {
    int orAll = 0;
    for (int i = 0; i < count; i++) {
      orAll |= values[i];
    }
    return orAll == 0 ? 1 : Integer.SIZE - Integer.numberOfLeadingZeros(orAll);
  }

  private static boolean all8Equal(int[] v, int i) {
    int first = v[i];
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
    intValueCount = 0;
    booleanCount = 0;
    bitWidth = 0;
    booleanOnly = true;
    if (booleanBits != null && booleanBits.length > MAX_RETAINED_BOOLEAN_BYTES) {
      booleanBits = new byte[32];
    }
    // A single huge page must not leave its oversized scratch arrays retained forever.
    if (intValues.length > MAX_RETAINED_VALUES) {
      intValues = new int[256];
    }
    if (outBuf.length > MAX_RETAINED_OUT_BUF) {
      outBuf = new byte[512];
    }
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
    return 45;
  }

  @Override
  public long getMaxByteSize() {
    int groupNum = (intValueCount / 8 + 1) / 63 + 1;
    return 8L + groupNum * 5L + (long) intValueCount * 4L;
  }

  @Override
  public long getRetainedByteSize() {
    long retained =
        (long) intValues.length + outBuf.length + tailGroup.length + lengthHeader.length;
    if (booleanBits != null) {
      retained += booleanBits.length;
    }
    return retained;
  }
}
