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
import org.apache.tsfile.utils.PublicBAOS;
import org.apache.tsfile.utils.ReadWriteForEncodingUtils;
import org.apache.tsfile.write.schema.IMeasurementSchema;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.Serializable;
import java.nio.ByteBuffer;

/**
 * This writer is used to write time-value into a page. It consists of a time encoder, a value
 * encoder and respective OutputStream.
 */
public class PageWriter {

  private static final Logger logger = LoggerFactory.getLogger(PageWriter.class);

  private ICompressor compressor;

  private EncryptParameter encryptParam;
  private long chunkOrdinal = -1;

  // time
  private Encoder timeEncoder;
  private PublicBAOS timeOut;
  // value
  private Encoder valueEncoder;
  private PublicBAOS valueOut;

  // Reused across the pages of a chunk so that encoding and compression do not allocate the page
  // body buffers for every page.
  private final PageBodyBuffer pageBodyBuffer = new PageBodyBuffer();

  /**
   * statistic of current page. It will be reset after calling {@code
   * writePageHeaderAndDataIntoBuff()}
   */
  private Statistics<? extends Serializable> statistics;

  private int lastPageDataSize;

  public PageWriter() {
    this((Encoder) null, null);
  }

  public PageWriter(IMeasurementSchema measurementSchema) {
    this(measurementSchema.getTimeEncoder(), measurementSchema.getValueEncoder());
    this.statistics = Statistics.getStatsByType(measurementSchema.getType());
    this.compressor = ICompressor.getCompressor(measurementSchema.getCompressor());
    this.encryptParam = EncryptUtils.getEncryptParameter();
  }

  private PageWriter(Encoder timeEncoder, Encoder valueEncoder) {
    this.timeOut = new PublicBAOS();
    this.valueOut = new PublicBAOS();
    this.timeEncoder = timeEncoder;
    this.valueEncoder = valueEncoder;
    this.encryptParam = EncryptUtils.getEncryptParameter();
  }

  public PageWriter(EncryptParameter encryptParam) {
    this(null, null, encryptParam);
  }

  public PageWriter(IMeasurementSchema measurementSchema, EncryptParameter encryptParam) {
    this(measurementSchema.getTimeEncoder(), measurementSchema.getValueEncoder(), encryptParam);
    this.statistics = Statistics.getStatsByType(measurementSchema.getType());
    this.compressor = ICompressor.getCompressor(measurementSchema.getCompressor());
  }

  /**
   * Creates a page writer whose value encoder reserves space for the expected page value count.
   *
   * @param measurementSchema schema of this measurement
   * @param encryptParam encryption parameters
   * @param initialValueCount expected number of values in a page
   */
  public PageWriter(
      IMeasurementSchema measurementSchema, EncryptParameter encryptParam, int initialValueCount) {
    this(measurementSchema, encryptParam, initialValueCount, 0);
  }

  /**
   * Creates a page writer with encoder and encoded-value-buffer space reserved for a page.
   *
   * @param measurementSchema schema of this measurement
   * @param encryptParam encryption parameters
   * @param initialValueCount expected number of values in a page
   * @param valueOutInitialCapacity initial encoded values buffer capacity in bytes
   */
  public PageWriter(
      IMeasurementSchema measurementSchema,
      EncryptParameter encryptParam,
      int initialValueCount,
      int valueOutInitialCapacity) {
    this(
        measurementSchema.getTimeEncoder(),
        measurementSchema.getValueEncoder(initialValueCount),
        encryptParam,
        valueOutInitialCapacity);
    this.statistics = Statistics.getStatsByType(measurementSchema.getType());
    this.compressor = ICompressor.getCompressor(measurementSchema.getCompressor());
  }

  private PageWriter(Encoder timeEncoder, Encoder valueEncoder, EncryptParameter encryptParam) {
    this(timeEncoder, valueEncoder, encryptParam, 0);
  }

  private PageWriter(
      Encoder timeEncoder,
      Encoder valueEncoder,
      EncryptParameter encryptParam,
      int valueOutInitialCapacity) {
    this.timeOut = new PublicBAOS();
    this.valueOut =
        valueOutInitialCapacity > 0 ? new PublicBAOS(valueOutInitialCapacity) : new PublicBAOS();
    this.timeEncoder = timeEncoder;
    this.valueEncoder = valueEncoder;
    this.encryptParam = encryptParam;
  }

  /** write a time value pair into encoder */
  public void write(long time, boolean value) {
    timeEncoder.encode(time, timeOut);
    valueEncoder.encode(value, valueOut);
    statistics.update(time, value);
  }

  /** write a time value pair into encoder */
  public void write(long time, short value) {
    timeEncoder.encode(time, timeOut);
    valueEncoder.encode(value, valueOut);
    statistics.update(time, value);
  }

  /** write a time value pair into encoder */
  public void write(long time, int value) {
    timeEncoder.encode(time, timeOut);
    valueEncoder.encode(value, valueOut);
    statistics.update(time, value);
  }

  /** write a time value pair into encoder */
  public void write(long time, long value) {
    timeEncoder.encode(time, timeOut);
    valueEncoder.encode(value, valueOut);
    statistics.update(time, value);
  }

  /** write a time value pair into encoder */
  public void write(long time, float value) {
    timeEncoder.encode(time, timeOut);
    valueEncoder.encode(value, valueOut);
    statistics.update(time, value);
  }

  /** write a time value pair into encoder */
  public void write(long time, double value) {
    timeEncoder.encode(time, timeOut);
    valueEncoder.encode(value, valueOut);
    statistics.update(time, value);
  }

  /** write a time value pair into encoder */
  public void write(long time, Binary value) {
    timeEncoder.encode(time, timeOut);
    valueEncoder.encode(value, valueOut);
    statistics.update(time, value);
  }

  /** write time series into encoder */
  public void write(long[] timestamps, boolean[] values, int batchSize) {
    for (int i = 0; i < batchSize; i++) {
      timeEncoder.encode(timestamps[i], timeOut);
      valueEncoder.encode(values[i], valueOut);
    }
    statistics.update(timestamps, values, batchSize);
  }

  /** write time series into encoder */
  public void write(long[] timestamps, int[] values, int batchSize) {
    for (int i = 0; i < batchSize; i++) {
      timeEncoder.encode(timestamps[i], timeOut);
      valueEncoder.encode(values[i], valueOut);
    }
    statistics.update(timestamps, values, batchSize);
  }

  /** write time series into encoder */
  public void write(long[] timestamps, long[] values, int batchSize) {
    for (int i = 0; i < batchSize; i++) {
      timeEncoder.encode(timestamps[i], timeOut);
      valueEncoder.encode(values[i], valueOut);
    }
    statistics.update(timestamps, values, batchSize);
  }

  /** write time series into encoder */
  public void write(long[] timestamps, float[] values, int batchSize) {
    for (int i = 0; i < batchSize; i++) {
      timeEncoder.encode(timestamps[i], timeOut);
      valueEncoder.encode(values[i], valueOut);
    }
    statistics.update(timestamps, values, batchSize);
  }

  /** write time series into encoder */
  public void write(long[] timestamps, double[] values, int batchSize) {
    for (int i = 0; i < batchSize; i++) {
      timeEncoder.encode(timestamps[i], timeOut);
      valueEncoder.encode(values[i], valueOut);
    }
    statistics.update(timestamps, values, batchSize);
  }

  /** write time series into encoder */
  public void write(long[] timestamps, Binary[] values, int batchSize) {
    for (int i = 0; i < batchSize; i++) {
      timeEncoder.encode(timestamps[i], timeOut);
      valueEncoder.encode(values[i], valueOut);
    }
    statistics.update(timestamps, values, batchSize);
  }

  /** flush all data remained in encoders. */
  private void prepareEndWriteOnePage() throws IOException {
    timeEncoder.flush(timeOut);
    valueEncoder.flush(valueOut);
  }

  /**
   * getUncompressedBytes return data what it has been written in form of <code>
   * size of time list, time list, value list</code>
   *
   * @return a new readable ByteBuffer whose position is 0.
   */
  public ByteBuffer getUncompressedBytes() throws IOException {
    prepareEndWriteOnePage();
    ByteBuffer buffer = ByteBuffer.allocate(timeOut.size() + valueOut.size() + 4);
    ReadWriteForEncodingUtils.writeUnsignedVarInt(timeOut.size(), buffer);
    buffer.put(timeOut.getBuf(), 0, timeOut.size());
    buffer.put(valueOut.getBuf(), 0, valueOut.size());
    buffer.flip();
    return buffer;
  }

  /** Retained heap bytes of this page writer's buffers, for the global flush threshold. */
  public long retainedBufferBytes() {
    long encoderBytes = 0;
    if (timeEncoder != null) {
      encoderBytes += (long) timeEncoder.getPendingByteCount() + timeEncoder.getMaxByteSize();
    }
    if (valueEncoder != null) {
      encoderBytes += (long) valueEncoder.getPendingByteCount() + valueEncoder.getMaxByteSize();
    }
    return (long) timeOut.getBuf().length
        + valueOut.getBuf().length
        + pageBodyBuffer.retainedBytes()
        + encoderBytes;
  }

  /** Same as {@link #getUncompressedBytes()} but reuses the writer's scratch buffer. */
  private ByteBuffer getUncompressedBytesForWriting() throws IOException {
    prepareEndWriteOnePage();
    int timeSize = timeOut.size();
    int valueSize = valueOut.size();
    ByteBuffer buffer = pageBodyBuffer.uncompressed(timeSize + valueSize + 4);
    ReadWriteForEncodingUtils.writeUnsignedVarInt(timeSize, buffer);
    buffer.put(timeOut.getBuf(), 0, timeSize);
    buffer.put(valueOut.getBuf(), 0, valueSize);
    buffer.flip();
    return buffer;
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
    if (statistics.getCount() == 0) {
      return 0;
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

  public int getLastPageDataSize() {
    return lastPageDataSize;
  }

  /**
   * Logical page size used for page splitting, including the current time/value outputs and
   * encoder-buffered bytes. Retained scratch capacities are tracked separately by {@link
   * #retainedBufferBytes()} for the global flush threshold, so page boundaries stay unchanged.
   *
   * @return logical size in time, value and encoded outputs
   */
  public long estimateMaxMemSize() {
    return timeOut.size()
        + valueOut.size()
        + timeEncoder.getPendingByteCount()
        + valueEncoder.getPendingByteCount()
        + timeEncoder.getMaxByteSize()
        + valueEncoder.getMaxByteSize();
  }

  /** reset this page */
  public void reset(IMeasurementSchema measurementSchema) {
    timeOut.reset();
    valueOut.reset();
    statistics = Statistics.getStatsByType(measurementSchema.getType());
  }

  public void setChunkOrdinal(long chunkOrdinal) {
    this.chunkOrdinal = chunkOrdinal;
  }

  public void setTimeEncoder(Encoder encoder) {
    this.timeEncoder = encoder;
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
}
