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
import org.apache.tsfile.encoding.encoder.Encoder;
import org.apache.tsfile.encrypt.EncryptParameter;
import org.apache.tsfile.encrypt.EncryptUtils;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.statistics.Statistics;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.utils.PublicBAOS;
import org.apache.tsfile.utils.ReadWriteForEncodingUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.Serializable;
import java.nio.ByteBuffer;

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
  private final PublicBAOS valueOut;

  /**
   * statistic of current page. It will be reset after calling {@code
   * writePageHeaderAndDataIntoBuff()}
   */
  private Statistics<? extends Serializable> statistics;

  private byte bitmap;

  private int size;

  private int lastPageDataSize;

  private final PublicBAOS bitmapOut;

  // Reused across the pages of a chunk so that encoding and compression do not allocate the page
  // body buffers for every page.
  private final PageBodyBuffer pageBodyBuffer = new PageBodyBuffer();

  private static final int MASK = 1 << 7;

  private static final byte[] NULL_BITMAP_BATCH = new byte[1024];

  public ValuePageWriter(Encoder valueEncoder, ICompressor compressor, TSDataType dataType) {
    this(valueEncoder, compressor, dataType, EncryptUtils.getEncryptParameter());
  }

  public ValuePageWriter(
      Encoder valueEncoder,
      ICompressor compressor,
      TSDataType dataType,
      EncryptParameter encryptParam) {
    this(valueEncoder, compressor, dataType, encryptParam, new PublicBAOS());
  }

  /** Creates a page writer with an initial capacity in bytes for the encoded values buffer. */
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

  /** Creates a page writer with explicit encryption and an initial encoded values capacity. */
  public ValuePageWriter(
      Encoder valueEncoder,
      ICompressor compressor,
      TSDataType dataType,
      EncryptParameter encryptParam,
      int valueOutInitialCapacity) {
    this(valueEncoder, compressor, dataType, encryptParam, new PublicBAOS(valueOutInitialCapacity));
  }

  private ValuePageWriter(
      Encoder valueEncoder,
      ICompressor compressor,
      TSDataType dataType,
      EncryptParameter encryptParam,
      PublicBAOS valueOut) {
    this.valueOut = valueOut;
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
      bitmapOut.write(bitmap);
      bitmap = 0;
    }
  }

  /** write time series into encoder */
  public void write(
      long[] timestamps, boolean[] values, boolean[] isNull, int batchSize, int arrayOffset) {
    for (int i = arrayOffset; i < batchSize + arrayOffset; i++) {
      setBit(isNull[i]);
      if (!isNull[i]) {
        valueEncoder.encode(values[i], valueOut);
        statistics.update(timestamps[i], values[i]);
      }
    }
  }

  /** write time series into encoder */
  public void write(
      long[] timestamps, int[] values, boolean[] isNull, int batchSize, int arrayOffset) {
    for (int i = arrayOffset; i < batchSize + arrayOffset; i++) {
      setBit(isNull[i]);
      if (!isNull[i]) {
        valueEncoder.encode(values[i], valueOut);
        statistics.update(timestamps[i], values[i]);
      }
    }
  }

  /** write time series into encoder */
  public void write(
      long[] timestamps, long[] values, boolean[] isNull, int batchSize, int arrayOffset) {
    for (int i = arrayOffset; i < batchSize + arrayOffset; i++) {
      setBit(isNull[i]);
      if (!isNull[i]) {
        valueEncoder.encode(values[i], valueOut);
        statistics.update(timestamps[i], values[i]);
      }
    }
  }

  /** write time series into encoder */
  public void write(
      long[] timestamps, float[] values, boolean[] isNull, int batchSize, int arrayOffset) {
    for (int i = arrayOffset; i < batchSize + arrayOffset; i++) {
      setBit(isNull[i]);
      if (!isNull[i]) {
        valueEncoder.encode(values[i], valueOut);
        statistics.update(timestamps[i], values[i]);
      }
    }
  }

  /** write time series into encoder */
  public void write(
      long[] timestamps, double[] values, boolean[] isNull, int batchSize, int arrayOffset) {
    for (int i = arrayOffset; i < batchSize + arrayOffset; i++) {
      setBit(isNull[i]);
      if (!isNull[i]) {
        valueEncoder.encode(values[i], valueOut);
        statistics.update(timestamps[i], values[i]);
      }
    }
  }

  /** write time series into encoder */
  public void write(
      long[] timestamps, Binary[] values, boolean[] isNull, int batchSize, int arrayOffset) {
    for (int i = arrayOffset; i < batchSize + arrayOffset; i++) {
      setBit(isNull[i]);
      if (!isNull[i]) {
        valueEncoder.encode(values[i], valueOut);
        statistics.update(timestamps[i], values[i]);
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
    for (int i = arrayOffset; i < batchSize + arrayOffset; i++) {
      boolean isNull = bitMap.isMarked(bitMapOffset + i - arrayOffset);
      setBit(isNull);
      if (!isNull) {
        valueEncoder.encode(values[i], valueOut);
        statistics.update(timestamps[i], values[i]);
      }
    }
  }

  /** flush all data remained in encoders. */
  private void prepareEndWriteOnePage() throws IOException {
    valueEncoder.flush(valueOut);
    if (size % 8 != 0) {
      bitmapOut.write(bitmap);
    }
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
    buffer.put(valueOut.getBuf(), 0, valueOut.size());
    buffer.flip();
    return buffer;
  }

  /** Retained heap bytes of this page writer's buffers, for the global flush threshold. */
  public long retainedBufferBytes() {
    return (long) bitmapOut.getBuf().length
        + valueOut.getBuf().length
        + pageBodyBuffer.retainedBytes();
  }

  /** Same as {@link #getUncompressedBytes()} but reuses the writer's scratch buffer. */
  private ByteBuffer getUncompressedBytesForWriting() throws IOException {
    prepareEndWriteOnePage();
    int bitmapSize = bitmapOut.size();
    int valueSize = valueOut.size();
    ByteBuffer buffer = pageBodyBuffer.uncompressed(Integer.BYTES + bitmapSize + valueSize);
    buffer.putInt(size);
    buffer.put(bitmapOut.getBuf(), 0, bitmapSize);
    buffer.put(valueOut.getBuf(), 0, valueSize);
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

  /**
   * @param includeFirstPageStatistics when {@code first} is true, serialize the first page
   *     statistics after the page header. Multi-page chunks need them; writing them up front avoids
   *     copying the whole chunk buffer when the second page arrives.
   */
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
    logger.trace("start to flush a page data into buffer, buffer position {} ", pageBuffer.size());
    pageBuffer.write(pageBody.array(), pageBody.arrayOffset() + pageBody.position(), pageBodySize);
    logger.trace("start to flush a page data into buffer, buffer position {} ", pageBuffer.size());
    return sizeWithoutStatistic;
  }

  public int getLastPageDataSize() {
    return lastPageDataSize;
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
        + 1
        + valueOut.size()
        + valueEncoder.getPendingByteCount()
        + valueEncoder.getMaxByteSize();
  }

  /** reset this page */
  public void reset(TSDataType dataType) {
    bitmapOut.reset();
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
