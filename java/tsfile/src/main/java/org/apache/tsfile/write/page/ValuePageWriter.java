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
package org.apache.tsfile.write.page;

import org.apache.tsfile.compress.ICompressor;
import org.apache.tsfile.encoding.encoder.DeltaBinaryEncoder;
import org.apache.tsfile.encoding.encoder.DoublePrecisionEncoderV2;
import org.apache.tsfile.encoding.encoder.Encoder;
import org.apache.tsfile.encoding.encoder.IntRleEncoder;
import org.apache.tsfile.encoding.encoder.LongRleEncoder;
import org.apache.tsfile.encoding.encoder.PlainEncoder;
import org.apache.tsfile.encoding.encoder.SinglePrecisionEncoderV2;
import org.apache.tsfile.encrypt.EncryptParameter;
import org.apache.tsfile.encrypt.EncryptUtils;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.statistics.Statistics;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.utils.BlockByteArrayOutputStream;
import org.apache.tsfile.utils.PublicBAOS;
import org.apache.tsfile.utils.ReadWriteForEncodingUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.Serializable;
import java.nio.ByteBuffer;
import java.util.Arrays;

/**
 * This writer is used to write value into a page. It consists of a value encoder and respective
 * OutputStream.
 */
public class ValuePageWriter {
  private static final Logger logger = LoggerFactory.getLogger(ValuePageWriter.class);

  private final ICompressor compressor;

  private final EncryptParameter encryptParam;
  private long chunkOrdinal = -1;

  // value
  private Encoder valueEncoder;
  private final BlockByteArrayOutputStream valueOut;

  /**
   * statistic of current page. It will be reset after calling {@code
   * writePageHeaderAndDataIntoBuff()}
   */
  private Statistics<? extends Serializable> statistics;

  private byte bitmap;

  private int size;

  private int lastPageDataSize;

  private final PublicBAOS bitmapOut;

  // Pack completed bitmap bytes into a long-lived scratch array so the page bitmap does not incur
  // one PublicBAOS.write call per eight values.
  private final byte[] bitmapBatch = new byte[1024];

  private static final byte[] BIT_REVERSE = new byte[256];

  static {
    for (int i = 0; i < 256; i++) {
      int x = i;
      x = ((x & 0x55) << 1) | ((x >>> 1) & 0x55);
      x = ((x & 0x33) << 2) | ((x >>> 2) & 0x33);
      BIT_REVERSE[i] = (byte) ((x << 4) | (x >>> 4));
    }
  }

  private int bitmapBatchSize;

  // Reused across the pages of a chunk so that encoding and compression do not allocate the page
  // body buffers for every page.
  private final PageBodyBuffer pageBodyBuffer = new PageBodyBuffer();

  private static final int MASK = 1 << 7;

  private static final byte[] NULL_BITMAP_BATCH = new byte[1024];

  private static final byte[] ALL_VALID_BITMAP_BATCH = new byte[1024];

  static {
    Arrays.fill(ALL_VALID_BITMAP_BATCH, (byte) 0xFF);
  }

  public ValuePageWriter(Encoder valueEncoder, ICompressor compressor, TSDataType dataType) {
    this.valueOut = new BlockByteArrayOutputStream();
    this.bitmap = 0;
    this.size = 0;
    this.bitmapOut = new PublicBAOS();
    this.valueEncoder = valueEncoder;
    this.statistics = Statistics.getStatsByType(dataType);
    this.compressor = compressor;
    this.encryptParam = EncryptUtils.getEncryptParameter();
  }

  public ValuePageWriter(
      Encoder valueEncoder,
      ICompressor compressor,
      TSDataType dataType,
      EncryptParameter encryptParam) {
    this.valueOut = new BlockByteArrayOutputStream();
    this.bitmap = 0;
    this.size = 0;
    this.bitmapOut = new PublicBAOS();
    this.valueEncoder = valueEncoder;
    this.statistics = Statistics.getStatsByType(dataType);
    this.compressor = compressor;
    this.encryptParam = encryptParam;
  }

  public ValuePageWriter(
      Encoder valueEncoder,
      ICompressor compressor,
      TSDataType dataType,
      int valueOutInitialCapacity) {
    this(
        valueEncoder,
        compressor,
        dataType,
        EncryptUtils.getEncryptParameter(),
        valueOutInitialCapacity);
  }

  public ValuePageWriter(
      Encoder valueEncoder,
      ICompressor compressor,
      TSDataType dataType,
      EncryptParameter encryptParam,
      int valueOutInitialCapacity) {
    this.valueOut = new BlockByteArrayOutputStream(valueOutInitialCapacity);
    this.bitmap = 0;
    this.size = 0;
    this.bitmapOut = new PublicBAOS();
    this.valueEncoder = valueEncoder;
    this.statistics = Statistics.getStatsByType(dataType);
    this.compressor = compressor;
    this.encryptParam = encryptParam;
  }

  /** write a time value pair into encoder */
  public void write(long time, boolean value, boolean isNull) {
    setBit(isNull);
    if (!isNull) {
      valueEncoder.encode(value, valueOut);
      statistics.update(time, value);
    }
  }

  /** write a time value pair into encoder */
  public void write(long time, short value, boolean isNull) {
    setBit(isNull);
    if (!isNull) {
      valueEncoder.encode(value, valueOut);
      statistics.update(time, value);
    }
  }

  /** write a time value pair into encoder */
  public void write(long time, int value, boolean isNull) {
    setBit(isNull);
    if (!isNull) {
      valueEncoder.encode(value, valueOut);
      statistics.update(time, value);
    }
  }

  /** write a time value pair into encoder */
  public void write(long time, long value, boolean isNull) {
    setBit(isNull);
    if (!isNull) {
      valueEncoder.encode(value, valueOut);
      statistics.update(time, value);
    }
  }

  /** write a time value pair into encoder */
  public void write(long time, float value, boolean isNull) {
    setBit(isNull);
    if (!isNull) {
      valueEncoder.encode(value, valueOut);
      statistics.update(time, value);
    }
  }

  /** write a time value pair into encoder */
  public void write(long time, double value, boolean isNull) {
    setBit(isNull);
    if (!isNull) {
      valueEncoder.encode(value, valueOut);
      statistics.update(time, value);
    }
  }

  /** write a time value pair into encoder */
  public void write(long time, Binary value, boolean isNull) {
    setBit(isNull);
    if (!isNull) {
      valueEncoder.encode(value, valueOut);
      statistics.update(time, value);
    }
  }

  /** Write consecutive null values without encoding values or updating statistics. */
  public void writeNull(int count) {
    if (count <= 0) {
      return;
    }

    int remaining = count;
    while (remaining > 0 && size % 8 != 0) {
      setBit(true);
      remaining--;
    }

    // At a byte boundary, eight nulls are a zero byte. Reuse a bounded buffer for large runs.
    int fullByteCount = remaining / 8;
    while (fullByteCount > 0) {
      int batchSize = Math.min(fullByteCount, NULL_BITMAP_BATCH.length);
      flushBitmapBatch();
      bitmapOut.write(NULL_BITMAP_BATCH, 0, batchSize);
      size += batchSize * 8;
      fullByteCount -= batchSize;
      remaining -= batchSize * 8;
    }

    while (remaining > 0) {
      setBit(true);
      remaining--;
    }
  }

  private void setBit(boolean isNull) {
    if (!isNull) {
      bitmap |= (MASK >>> (size % 8));
    }
    size++;
    if (size % 8 == 0) {
      writeBitmapByte(bitmap);
      bitmap = 0;
    }
  }

  /**
   * Appends the null bitmap for a whole boolean isNull batch. At a byte boundary this emits one
   * byte per eight values instead of calling setBit/writeBitmapByte once per value.
   */
  private void appendIsNullBitmap(boolean[] isNull, int arrayOffset, int batchSize) {
    int i = arrayOffset;
    final int end = arrayOffset + batchSize;
    boolean allValid = true;
    for (int j = i; j < end; j++) {
      if (isNull[j]) {
        allValid = false;
        break;
      }
    }
    if (allValid) {
      appendAllValidBitmap(i, end);
      return;
    }
    while (i < end && (size & 7) != 0) {
      setBit(isNull[i++]);
    }
    if (i < end) {
      int sizeLocal = size;
      int bitmapLocal = bitmap;
      byte[] batch = bitmapBatch;
      int batchPos = bitmapBatchSize;
      while (i + 8 <= end) {
        int bits =
            (!isNull[i] ? 0x80 : 0)
                | (!isNull[i + 1] ? 0x40 : 0)
                | (!isNull[i + 2] ? 0x20 : 0)
                | (!isNull[i + 3] ? 0x10 : 0)
                | (!isNull[i + 4] ? 0x08 : 0)
                | (!isNull[i + 5] ? 0x04 : 0)
                | (!isNull[i + 6] ? 0x02 : 0)
                | (!isNull[i + 7] ? 0x01 : 0);
        batch[batchPos++] = (byte) bits;
        sizeLocal += 8;
        i += 8;
        if (batchPos == batch.length) {
          bitmapOut.write(batch, 0, batch.length);
          batchPos = 0;
        }
      }
      size = sizeLocal;
      bitmap = (byte) bitmapLocal;
      bitmapBatchSize = batchPos;
    }
    while (i < end) {
      setBit(isNull[i++]);
    }
  }

  private void appendAllValidBitmap(int from, int end) {
    int i = from;
    while (i < end && (size & 7) != 0) {
      setBit(false);
      i++;
    }
    int fullBytes = (end - i) >>> 3;
    if (fullBytes > 0) {
      flushBitmapBatch();
      while (fullBytes > 0) {
        int n = Math.min(fullBytes, ALL_VALID_BITMAP_BATCH.length);
        bitmapOut.write(ALL_VALID_BITMAP_BATCH, 0, n);
        size += n << 3;
        i += n << 3;
        fullBytes -= n;
      }
    }
    while (i < end) {
      setBit(false);
      i++;
    }
  }

  private void appendBitmap(BitMap bitMap, int bitMapOffset, int batchSize, int arrayOffset) {
    byte[] source = bitMap.getByteArray();
    int sourcePos = bitMapOffset;
    int remaining = batchSize;
    int sizeLocal = size;
    int bitmapLocal = bitmap;
    byte[] batch = bitmapBatch;
    int batchPos = bitmapBatchSize;

    // Align the page bitmap to a byte boundary.
    while (remaining > 0 && (sizeLocal & 7) != 0) {
      int sourceByte = source[sourcePos >>> 3] & 0xFF;
      boolean isNull = ((sourceByte >>> (sourcePos & 7)) & 1) != 0;
      if (!isNull) {
        bitmapLocal |= (MASK >>> (sizeLocal & 7));
      }
      sizeLocal++;
      sourcePos++;
      remaining--;
      if ((sizeLocal & 7) == 0) {
        batch[batchPos++] = (byte) bitmapLocal;
        if (batchPos == batch.length) {
          bitmapOut.write(batch, 0, batch.length);
          batchPos = 0;
        }
        bitmapLocal = 0;
      }
    }

    // Bulk eight values at a time. This works for any source bit offset.
    while (remaining >= 8) {
      int sourceBytePos = sourcePos >>> 3;
      int shift = sourcePos & 7;
      int bits = source[sourceBytePos] & 0xFF;
      if (shift != 0) {
        bits = (bits >>> shift) | ((source[sourceBytePos + 1] & 0xFF) << (8 - shift));
      }
      batch[batchPos++] = (byte) (BIT_REVERSE[bits & 0xFF] ^ 0xFF);
      if (batchPos == batch.length) {
        bitmapOut.write(batch, 0, batch.length);
        batchPos = 0;
      }
      sourcePos += 8;
      sizeLocal += 8;
      remaining -= 8;
    }

    // Remaining values after the last full byte.
    while (remaining > 0) {
      int sourceByte = source[sourcePos >>> 3] & 0xFF;
      boolean isNull = ((sourceByte >>> (sourcePos & 7)) & 1) != 0;
      if (!isNull) {
        bitmapLocal |= (MASK >>> (sizeLocal & 7));
      }
      sizeLocal++;
      sourcePos++;
      remaining--;
      if ((sizeLocal & 7) == 0) {
        batch[batchPos++] = (byte) bitmapLocal;
        if (batchPos == batch.length) {
          bitmapOut.write(batch, 0, batch.length);
          batchPos = 0;
        }
        bitmapLocal = 0;
      }
    }

    size = sizeLocal;
    bitmap = (byte) bitmapLocal;
    bitmapBatchSize = batchPos;
  }

  private void writeBitmapByte(byte value) {
    bitmapBatch[bitmapBatchSize++] = value;
    if (bitmapBatchSize == bitmapBatch.length) {
      bitmapOut.write(bitmapBatch, 0, bitmapBatch.length);
      bitmapBatchSize = 0;
    }
  }

  private void flushBitmapBatch() {
    if (bitmapBatchSize > 0) {
      bitmapOut.write(bitmapBatch, 0, bitmapBatchSize);
      bitmapBatchSize = 0;
    }
  }

  /** write time series into encoder */
  public void write(
      long[] timestamps, boolean[] values, boolean[] isNull, int batchSize, int arrayOffset) {
    appendIsNullBitmap(isNull, arrayOffset, batchSize);
    if (valueEncoder instanceof IntRleEncoder) {
      ((IntRleEncoder) valueEncoder)
          .encodeBatchWithStats(
              values, isNull, batchSize, arrayOffset, timestamps, statistics, valueOut);
      return;
    }
    for (int i = arrayOffset; i < batchSize + arrayOffset; i++) {
      if (!isNull[i]) {
        valueEncoder.encode(values[i], valueOut);
        statistics.update(timestamps[i], values[i]);
      }
    }
  }

  /** write time series into encoder */
  public void write(
      long[] timestamps, int[] values, boolean[] isNull, int batchSize, int arrayOffset) {
    appendIsNullBitmap(isNull, arrayOffset, batchSize);
    if (valueEncoder instanceof DeltaBinaryEncoder.IntDeltaEncoder) {
      ((DeltaBinaryEncoder.IntDeltaEncoder) valueEncoder)
          .encodeBatchWithStats(
              values, isNull, batchSize, arrayOffset, timestamps, statistics, valueOut);
      return;
    }
    for (int i = arrayOffset; i < batchSize + arrayOffset; i++) {
      if (!isNull[i]) {
        valueEncoder.encode(values[i], valueOut);
        statistics.update(timestamps[i], values[i]);
      }
    }
  }

  /** write time series into encoder */
  public void write(
      long[] timestamps, long[] values, boolean[] isNull, int batchSize, int arrayOffset) {
    appendIsNullBitmap(isNull, arrayOffset, batchSize);
    if (valueEncoder instanceof DeltaBinaryEncoder.LongDeltaEncoder) {
      ((DeltaBinaryEncoder.LongDeltaEncoder) valueEncoder)
          .encodeBatchWithStats(
              values, isNull, batchSize, arrayOffset, timestamps, statistics, valueOut);
      return;
    }
    for (int i = arrayOffset; i < batchSize + arrayOffset; i++) {
      if (!isNull[i]) {
        valueEncoder.encode(values[i], valueOut);
        statistics.update(timestamps[i], values[i]);
      }
    }
  }

  /** write time series into encoder */
  public void write(
      long[] timestamps, float[] values, boolean[] isNull, int batchSize, int arrayOffset) {
    appendIsNullBitmap(isNull, arrayOffset, batchSize);
    if (valueEncoder instanceof SinglePrecisionEncoderV2) {
      ((SinglePrecisionEncoderV2) valueEncoder)
          .encodeBatchWithStats(
              values, isNull, batchSize, arrayOffset, timestamps, statistics, valueOut);
      return;
    }
    for (int i = arrayOffset; i < batchSize + arrayOffset; i++) {
      if (!isNull[i]) {
        valueEncoder.encode(values[i], valueOut);
        statistics.update(timestamps[i], values[i]);
      }
    }
  }

  /** write time series into encoder */
  public void write(
      long[] timestamps, double[] values, boolean[] isNull, int batchSize, int arrayOffset) {
    appendIsNullBitmap(isNull, arrayOffset, batchSize);
    if (valueEncoder instanceof DoublePrecisionEncoderV2) {
      ((DoublePrecisionEncoderV2) valueEncoder)
          .encodeBatchWithStats(
              values, isNull, batchSize, arrayOffset, timestamps, statistics, valueOut);
      return;
    }
    for (int i = arrayOffset; i < batchSize + arrayOffset; i++) {
      if (!isNull[i]) {
        valueEncoder.encode(values[i], valueOut);
        statistics.update(timestamps[i], values[i]);
      }
    }
  }

  /** write time series into encoder */
  public void write(
      long[] timestamps, Binary[] values, boolean[] isNull, int batchSize, int arrayOffset) {
    appendIsNullBitmap(isNull, arrayOffset, batchSize);
    if (statistics != null) {
      statistics.updateBatch(timestamps, values, isNull, batchSize, arrayOffset);
    }
    if (valueEncoder instanceof PlainEncoder) {
      ((PlainEncoder) valueEncoder).encodeBatch(values, isNull, batchSize, arrayOffset, valueOut);
      return;
    }
    for (int i = arrayOffset; i < batchSize + arrayOffset; i++) {
      if (!isNull[i]) {
        valueEncoder.encode(values[i], valueOut);
      }
    }
  }

  public void write(
      long[] timestamps,
      boolean[] values,
      BitMap bitMap,
      int bitMapOffset,
      int batchSize,
      int arrayOffset) {
    if (valueEncoder instanceof IntRleEncoder) {
      appendBitmap(bitMap, bitMapOffset, batchSize, arrayOffset);
      ((IntRleEncoder) valueEncoder)
          .encodeBatchWithStats(
              values,
              bitMap,
              bitMapOffset,
              batchSize,
              arrayOffset,
              timestamps,
              statistics,
              valueOut);
      return;
    }
    for (int i = arrayOffset; i < batchSize + arrayOffset; i++) {
      boolean isNull = bitMap.isMarked(bitMapOffset + i - arrayOffset);
      setBit(isNull);
      if (!isNull) {
        valueEncoder.encode(values[i], valueOut);
        statistics.update(timestamps[i], values[i]);
      }
    }
  }

  public void write(
      long[] timestamps,
      int[] values,
      BitMap bitMap,
      int bitMapOffset,
      int batchSize,
      int arrayOffset) {
    if (valueEncoder instanceof DeltaBinaryEncoder.IntDeltaEncoder) {
      appendBitmap(bitMap, bitMapOffset, batchSize, arrayOffset);
      ((DeltaBinaryEncoder.IntDeltaEncoder) valueEncoder)
          .encodeBatchWithStats(
              values,
              bitMap,
              bitMapOffset,
              batchSize,
              arrayOffset,
              timestamps,
              statistics,
              valueOut);
      return;
    }
    if (valueEncoder instanceof IntRleEncoder) {
      appendBitmap(bitMap, bitMapOffset, batchSize, arrayOffset);
      ((IntRleEncoder) valueEncoder)
          .encodeBatchWithStats(
              values,
              bitMap,
              bitMapOffset,
              batchSize,
              arrayOffset,
              timestamps,
              statistics,
              valueOut);
      return;
    }
    for (int i = arrayOffset; i < batchSize + arrayOffset; i++) {
      boolean isNull = bitMap.isMarked(bitMapOffset + i - arrayOffset);
      setBit(isNull);
      if (!isNull) {
        valueEncoder.encode(values[i], valueOut);
        statistics.update(timestamps[i], values[i]);
      }
    }
  }

  public void write(
      long[] timestamps,
      long[] values,
      BitMap bitMap,
      int bitMapOffset,
      int batchSize,
      int arrayOffset) {
    if (valueEncoder instanceof DeltaBinaryEncoder.LongDeltaEncoder) {
      appendBitmap(bitMap, bitMapOffset, batchSize, arrayOffset);
      ((DeltaBinaryEncoder.LongDeltaEncoder) valueEncoder)
          .encodeBatchWithStats(
              values,
              bitMap,
              bitMapOffset,
              batchSize,
              arrayOffset,
              timestamps,
              statistics,
              valueOut);
      return;
    }
    if (valueEncoder instanceof LongRleEncoder) {
      appendBitmap(bitMap, bitMapOffset, batchSize, arrayOffset);
      ((LongRleEncoder) valueEncoder)
          .encodeBatchWithStats(
              values,
              bitMap,
              bitMapOffset,
              batchSize,
              arrayOffset,
              timestamps,
              statistics,
              valueOut);
      return;
    }
    for (int i = arrayOffset; i < batchSize + arrayOffset; i++) {
      boolean isNull = bitMap.isMarked(bitMapOffset + i - arrayOffset);
      setBit(isNull);
      if (!isNull) {
        valueEncoder.encode(values[i], valueOut);
        statistics.update(timestamps[i], values[i]);
      }
    }
  }

  public void write(
      long[] timestamps,
      float[] values,
      BitMap bitMap,
      int bitMapOffset,
      int batchSize,
      int arrayOffset) {
    if (valueEncoder instanceof SinglePrecisionEncoderV2) {
      appendBitmap(bitMap, bitMapOffset, batchSize, arrayOffset);
      ((SinglePrecisionEncoderV2) valueEncoder)
          .encodeBatchWithStats(
              values,
              bitMap,
              bitMapOffset,
              batchSize,
              arrayOffset,
              timestamps,
              statistics,
              valueOut);
      return;
    }
    for (int i = arrayOffset; i < batchSize + arrayOffset; i++) {
      boolean isNull = bitMap.isMarked(bitMapOffset + i - arrayOffset);
      setBit(isNull);
      if (!isNull) {
        valueEncoder.encode(values[i], valueOut);
        statistics.update(timestamps[i], values[i]);
      }
    }
  }

  public void write(
      long[] timestamps,
      double[] values,
      BitMap bitMap,
      int bitMapOffset,
      int batchSize,
      int arrayOffset) {
    if (valueEncoder instanceof DoublePrecisionEncoderV2) {
      appendBitmap(bitMap, bitMapOffset, batchSize, arrayOffset);
      ((DoublePrecisionEncoderV2) valueEncoder)
          .encodeBatchWithStats(
              values,
              bitMap,
              bitMapOffset,
              batchSize,
              arrayOffset,
              timestamps,
              statistics,
              valueOut);
      return;
    }
    for (int i = arrayOffset; i < batchSize + arrayOffset; i++) {
      boolean isNull = bitMap.isMarked(bitMapOffset + i - arrayOffset);
      setBit(isNull);
      if (!isNull) {
        valueEncoder.encode(values[i], valueOut);
        statistics.update(timestamps[i], values[i]);
      }
    }
  }

  public void write(
      long[] timestamps,
      Binary[] values,
      BitMap bitMap,
      int bitMapOffset,
      int batchSize,
      int arrayOffset) {
    if (valueEncoder instanceof PlainEncoder) {
      appendBitmap(bitMap, bitMapOffset, batchSize, arrayOffset);
      ((PlainEncoder) valueEncoder)
          .encodeBatchWithStats(
              values,
              bitMap,
              bitMapOffset,
              batchSize,
              arrayOffset,
              timestamps,
              statistics,
              valueOut);
      return;
    }
    appendBitmap(bitMap, bitMapOffset, batchSize, arrayOffset);
    for (int i = arrayOffset; i < batchSize + arrayOffset; i++) {
      if (!bitMap.isMarked(bitMapOffset + i - arrayOffset)) {
        valueEncoder.encode(values[i], valueOut);
        statistics.update(timestamps[i], values[i]);
      }
    }
  }

  /** flush all data remained in encoders. */
  private void prepareEndWriteOnePage() throws IOException {
    valueEncoder.flush(valueOut);
    if (size % 8 != 0) {
      writeBitmapByte(bitmap);
    }
    flushBitmapBatch();
  }

  /**
   * getUncompressedBytes return data what it has been written in form of <code>
   * size of time list, time list, value list</code>
   *
   * @return a new readable ByteBuffer whose position is 0.
   */
  public ByteBuffer getUncompressedBytes() throws IOException {
    prepareEndWriteOnePage();
    ByteBuffer buffer = ByteBuffer.allocate(Integer.BYTES + bitmapOut.size() + valueOut.size());
    buffer.putInt(size);
    buffer.put(bitmapOut.getBuf(), 0, bitmapOut.size());
    valueOut.copyTo(buffer);
    buffer.flip();
    return buffer;
  }

  /** Retained heap bytes of this page writer's buffers, for the global flush threshold. */
  public long retainedBufferBytes() {
    long encoderBytes =
        valueEncoder == null
            ? 0
            : (long) valueEncoder.getPendingByteCount() + valueEncoder.getMaxByteSize();
    return (long) bitmapOut.getBuf().length
        + valueOut.retainedBytes()
        + pageBodyBuffer.retainedBytes()
        + encoderBytes;
  }

  public int getLastPageDataSize() {
    return lastPageDataSize;
  }

  /** Same as {@link #getUncompressedBytes()} but reuses the writer's scratch buffer. */
  private ByteBuffer getUncompressedBytesForWriting() throws IOException {
    prepareEndWriteOnePage();
    int bitmapSize = bitmapOut.size();
    int valueSize = valueOut.size();
    ByteBuffer buffer = pageBodyBuffer.uncompressed(Integer.BYTES + bitmapSize + valueSize);
    buffer.putInt(size);
    buffer.put(bitmapOut.getBuf(), 0, bitmapSize);
    valueOut.copyTo(buffer);
    buffer.flip();
    return buffer;
  }

  public int writeEmptyPageIntoBuff(PublicBAOS pageBuffer) {
    return ReadWriteForEncodingUtils.writeUnsignedVarInt(0, pageBuffer);
  }

  /** write the page header and data into the PageWriter's output stream. */
  public int writePageHeaderAndDataIntoBuff(PublicBAOS pageBuffer, boolean first)
      throws IOException {
    return writePageHeaderAndDataIntoBuff(pageBuffer, first, first ? 0 : -1);
  }

  /** write the page header and data into the PageWriter's output stream. */
  public int writePageHeaderAndDataIntoBuff(PublicBAOS pageBuffer, boolean first, int pageIndex)
      throws IOException {
    return writePageHeaderAndDataIntoBuff(pageBuffer, first, pageIndex, false);
  }

  public int writePageHeaderAndDataIntoBuff(
      PublicBAOS pageBuffer, boolean first, int pageIndex, boolean includeFirstPageStatistics)
      throws IOException {
    lastPageDataSize = 0;
    if (size == 0) {
      return 0;
    } else if (statistics.getCount() == 0) {
      // this page is full of null point data
      return writeEmptyPageIntoBuff(pageBuffer);
    }

    ByteBuffer pageData = getUncompressedBytesForWriting();
    int uncompressedSize = pageData.remaining();
    ByteBuffer pageBody =
        PageBodyEncoder.encode(
            pageData,
            uncompressedSize,
            compressor,
            encryptParam,
            pageIndex,
            chunkOrdinal,
            pageBodyBuffer);
    int pageBodySize = pageBody.remaining();
    lastPageDataSize = pageBodySize;

    // write the page header to IOWriter
    int sizeWithoutStatistic = 0;
    if (first) {
      sizeWithoutStatistic +=
          ReadWriteForEncodingUtils.writeUnsignedVarInt(uncompressedSize, pageBuffer);
      sizeWithoutStatistic +=
          ReadWriteForEncodingUtils.writeUnsignedVarInt(pageBodySize, pageBuffer);
      if (includeFirstPageStatistics) {
        statistics.serialize(pageBuffer);
      }
    } else {
      ReadWriteForEncodingUtils.writeUnsignedVarInt(uncompressedSize, pageBuffer);
      ReadWriteForEncodingUtils.writeUnsignedVarInt(pageBodySize, pageBuffer);
      statistics.serialize(pageBuffer);
    }
    // write page content to temp PBAOS
    if (logger.isTraceEnabled()) {
      logger.trace(
          "start to flush a page data into buffer, buffer position {} ", pageBuffer.size());
    }
    pageBuffer.write(pageBody.array(), pageBody.arrayOffset() + pageBody.position(), pageBodySize);
    if (logger.isTraceEnabled()) {
      logger.trace(
          "start to flush a page data into buffer, buffer position {} ", pageBuffer.size());
    }
    return sizeWithoutStatistic;
  }

  /**
   * calculate max possible memory size it occupies, including time outputStream and value
   * outputStream, because size outputStream is never used until flushing.
   *
   * @return allocated size in time, value and outputStream
   */
  public long estimateMaxMemSize() {
    return Integer.BYTES
        + bitmapOut.size()
        + bitmapBatchSize
        + 1
        + valueOut.size()
        + valueEncoder.getPendingByteCount()
        + valueEncoder.getMaxByteSize();
  }

  /** reset this page */
  public void reset(TSDataType dataType) {
    bitmapOut.reset();
    bitmapBatchSize = 0;
    size = 0;
    bitmap = 0;
    valueOut.reset();
    statistics = Statistics.getStatsByType(dataType);
  }

  public void setChunkOrdinal(long chunkOrdinal) {
    this.chunkOrdinal = chunkOrdinal;
  }

  public void setValueEncoder(Encoder encoder) {
    this.valueEncoder = encoder;
  }

  public void initStatistics(TSDataType dataType) {
    statistics = Statistics.getStatsByType(dataType);
  }

  public long getPointNumber() {
    return statistics.getCount();
  }

  public Statistics<? extends Serializable> getStatistics() {
    return statistics;
  }

  public int getSize() {
    return size;
  }
}
