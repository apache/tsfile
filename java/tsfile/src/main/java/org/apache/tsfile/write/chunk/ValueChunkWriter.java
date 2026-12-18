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
package org.apache.tsfile.write.chunk;

import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.common.constant.TsFileConstant;
import org.apache.tsfile.compress.ICompressor;
import org.apache.tsfile.encoding.encoder.Encoder;
import org.apache.tsfile.encrypt.EncryptParameter;
import org.apache.tsfile.encrypt.EncryptUtils;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.exception.write.PageException;
import org.apache.tsfile.file.header.ChunkHeader;
import org.apache.tsfile.file.header.PageHeader;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.file.metadata.statistics.Statistics;
import org.apache.tsfile.i18n.Messages;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.PublicBAOS;
import org.apache.tsfile.utils.ReadWriteForEncodingUtils;
import org.apache.tsfile.write.page.PageBodyEncoder;
import org.apache.tsfile.write.page.ValuePageWriter;
import org.apache.tsfile.write.writer.TsFileIOWriter;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.Serializable;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.WritableByteChannel;
import java.util.function.Function;

public class ValueChunkWriter {

  private static final Logger logger = LoggerFactory.getLogger(ValueChunkWriter.class);

  private final String measurementId;

  private final TSEncoding encodingType;

  private final TSDataType dataType;

  private final CompressionType compressionType;

  private final EncryptParameter encryptParam;
  private long chunkOrdinal = -1;

  /** all pages of this chunk. */
  private ChunkPageBuffer pageBuffer;

  /** Expected number of pages of the next chunk, used to size the chunk buffer once. */
  private int expectedPageCount;

  private static final int MAX_PAGE_HINT = 16;

  /** True when the first page statistics were written up front (multi-page chunk). */
  private boolean firstPageStatisticsWritten;

  private int firstPageStatisticsSize;

  private int numOfPages;

  private long pageDataSize;

  /** write data into current page */
  private ValuePageWriter pageWriter;

  /** page size threshold. */
  private final long pageSizeThreshold;

  private final int maxNumberOfPointsInPage;

  /** value count in current page. */
  private int valueCountInOnePageForNextCheck;

  // initial value for valueCountInOnePageForNextCheck
  private static final int MINIMUM_RECORD_COUNT_FOR_CHECK = 1500;

  /** statistic of this chunk. */
  private Statistics<? extends Serializable> statistics;

  /** first page info */
  private int sizeWithoutStatistic;

  private Statistics<?> firstPageStatistics;

  public ValueChunkWriter(
      String measurementId,
      CompressionType compressionType,
      TSDataType dataType,
      TSEncoding encodingType,
      Encoder valueEncoder) {
    this(
        measurementId,
        compressionType,
        dataType,
        encodingType,
        valueEncoder,
        EncryptUtils.getEncryptParameter(),
        0);
  }

  public ValueChunkWriter(
      String measurementId,
      CompressionType compressionType,
      TSDataType dataType,
      TSEncoding encodingType,
      Encoder valueEncoder,
      EncryptParameter encryptParam) {
    this(measurementId, compressionType, dataType, encodingType, valueEncoder, encryptParam, 0);
  }

  public ValueChunkWriter(
      String measurementId,
      CompressionType compressionType,
      TSDataType dataType,
      TSEncoding encodingType,
      Encoder valueEncoder,
      EncryptParameter encryptParam,
      int valueOutInitialCapacity) {
    this.measurementId = measurementId;
    this.encodingType = encodingType;
    this.dataType = dataType;
    this.compressionType = compressionType;
    this.encryptParam = encryptParam;
    this.chunkOrdinal = nextChunkOrdinal();
    this.pageBuffer = new ChunkPageBuffer();
    this.pageSizeThreshold = TSFileDescriptor.getInstance().getConfig().getPageSizeInByte();
    this.maxNumberOfPointsInPage =
        TSFileDescriptor.getInstance().getConfig().getMaxNumberOfPointsInPage();
    this.valueCountInOnePageForNextCheck = MINIMUM_RECORD_COUNT_FOR_CHECK;

    // init statistics for this chunk and page
    this.statistics = Statistics.getStatsByType(dataType);

    this.pageWriter =
        valueOutInitialCapacity > 0
            ? new ValuePageWriter(
                valueEncoder,
                ICompressor.getCompressor(compressionType),
                dataType,
                this.encryptParam,
                valueOutInitialCapacity)
            : new ValuePageWriter(
                valueEncoder,
                ICompressor.getCompressor(compressionType),
                dataType,
                this.encryptParam);
    this.pageWriter.setChunkOrdinal(chunkOrdinal);
  }

  private long nextChunkOrdinal() {
    return encryptParam != null && encryptParam.isTdePageAead()
        ? encryptParam.nextChunkOrdinal()
        : -1;
  }

  public void write(long time, long value, boolean isNull) {
    pageWriter.write(time, value, isNull);
  }

  public void write(long time, int value, boolean isNull) {
    pageWriter.write(time, value, isNull);
  }

  public void write(long time, boolean value, boolean isNull) {
    pageWriter.write(time, value, isNull);
  }

  public void write(long time, float value, boolean isNull) {
    pageWriter.write(time, value, isNull);
  }

  public void write(long time, double value, boolean isNull) {
    pageWriter.write(time, value, isNull);
  }

  public void write(long time, Binary value, boolean isNull) {
    pageWriter.write(time, value, isNull);
  }

  /** Appends nulls to the current page without type dispatch, encoding, or statistics updates. */
  public void writeNull(int count) {
    pageWriter.writeNull(count);
  }

  public void write(long[] timestamps, int[] values, boolean[] isNull, int batchSize, int pos) {
    pageWriter.write(timestamps, values, isNull, batchSize, pos);
  }

  public void write(long[] timestamps, long[] values, boolean[] isNull, int batchSize, int pos) {
    pageWriter.write(timestamps, values, isNull, batchSize, pos);
  }

  public void write(long[] timestamps, boolean[] values, boolean[] isNull, int batchSize, int pos) {
    pageWriter.write(timestamps, values, isNull, batchSize, pos);
  }

  public void write(long[] timestamps, float[] values, boolean[] isNull, int batchSize, int pos) {
    pageWriter.write(timestamps, values, isNull, batchSize, pos);
  }

  public void write(long[] timestamps, double[] values, boolean[] isNull, int batchSize, int pos) {
    pageWriter.write(timestamps, values, isNull, batchSize, pos);
  }

  public void write(long[] timestamps, Binary[] values, boolean[] isNull, int batchSize, int pos) {
    pageWriter.write(timestamps, values, isNull, batchSize, pos);
  }

  public void writeEmptyPageToPageBuffer() throws IOException {
    pageBuffer.beginPage();
    if (!firstPageStatisticsWritten && numOfPages == 1 && firstPageStatistics != null) {
      // if the first page is not an empty page
      insertFirstPageStatistics();
      firstPageStatistics = null;
    }
    pageWriter.writeEmptyPageIntoBuff(pageBuffer);
    pageBuffer.endPage();
    numOfPages++;
  }

  /** Inserts the first page statistics between the first page header and its data. */
  private void insertFirstPageStatistics() throws IOException {
    byte[] firstPage = pageBuffer.getFirstPage();
    PublicBAOS statisticsBuffer = new PublicBAOS();
    firstPageStatistics.serialize(statisticsBuffer);
    byte[] statisticsBytes = statisticsBuffer.toByteArray();
    byte[] newPage = new byte[firstPage.length + statisticsBytes.length];
    System.arraycopy(firstPage, 0, newPage, 0, sizeWithoutStatistic);
    System.arraycopy(statisticsBytes, 0, newPage, sizeWithoutStatistic, statisticsBytes.length);
    System.arraycopy(
        firstPage,
        sizeWithoutStatistic,
        newPage,
        sizeWithoutStatistic + statisticsBytes.length,
        firstPage.length - sizeWithoutStatistic);
    pageBuffer.replaceFirstPage(newPage);
  }

  public void writePageToPageBuffer() {
    try {
      pageBuffer.beginPage();
      if (numOfPages == 0) {
        boolean includeFirstPageStatistics = expectedPageCount > 1;
        if (pageWriter.getStatistics().getCount() != 0) {
          // record the firstPageStatistics if it is not empty page
          this.firstPageStatistics = pageWriter.getStatistics();
          this.firstPageStatisticsSize =
              includeFirstPageStatistics ? firstPageStatistics.getSerializedSize() : 0;
        }
        this.sizeWithoutStatistic =
            pageWriter.writePageHeaderAndDataIntoBuff(
                pageBuffer, true, numOfPages, includeFirstPageStatistics);
        this.firstPageStatisticsWritten = includeFirstPageStatistics && firstPageStatisticsSize > 0;
        if (firstPageStatisticsWritten) {
          this.firstPageStatistics = null;
        }
      } else if (numOfPages == 1) { // put the firstPageStatistics into pageBuffer
        if (!firstPageStatisticsWritten && firstPageStatistics != null) {
          // Fallback when the chunk turned out to have a second page but no page count was known.
          insertFirstPageStatistics();
        }
        pageWriter.writePageHeaderAndDataIntoBuff(pageBuffer, false, numOfPages);
        firstPageStatistics = null;
      } else {
        pageWriter.writePageHeaderAndDataIntoBuff(pageBuffer, false, numOfPages);
      }
      pageDataSize += pageWriter.getLastPageDataSize();

      pageBuffer.endPage();
      // update statistics of this chunk
      numOfPages++;
      this.statistics.mergeStatistics(pageWriter.getStatistics());
    } catch (IOException e) {
      logger.error(Messages.get("log.write.chunk_writer_page_error"), e);
    } finally {
      // clear start time stamp for next initializing
      pageWriter.reset(dataType);
    }
  }

  public void writePageHeaderAndDataIntoBuff(ByteBuffer data, PageHeader header)
      throws PageException {
    if (chunkOrdinal >= 0) {
      throw new org.apache.tsfile.exception.encrypt.EncryptException(
          Messages.get("error.write.aead_raw_page_copy_unsupported"));
    }
    writePageHeaderAndDataIntoBuffInternal(data, header);
  }

  /**
   * Writes a compressed but unencrypted page body using the target chunk encryption context. The
   * page body is encrypted by this writer according to the target encryption mode. This entry point
   * only accepts non-empty pages; an empty plaintext page is rejected before the writer state is
   * modified.
   */
  public void writePlaintextPageHeaderAndDataIntoBuff(
      ByteBuffer compressedPlaintextPageData, PageHeader plaintextPageHeader) throws PageException {
    if (plaintextPageHeader.getUncompressedSize() <= 0) {
      throw new PageException(Messages.get("error.write.plaintext_empty_page_unsupported"));
    }
    ByteBuffer pageData =
        PageBodyEncoder.encryptPageBody(
            compressedPlaintextPageData,
            plaintextPageHeader.getUncompressedSize(),
            encryptParam,
            numOfPages,
            chunkOrdinal);
    PageHeader pageHeader = plaintextPageHeader;
    if (pageData != compressedPlaintextPageData) {
      pageHeader =
          new PageHeader(
              plaintextPageHeader.getUncompressedSize(),
              pageData.remaining(),
              plaintextPageHeader.getStatistics());
      pageHeader.setModified(plaintextPageHeader.isModified());
    }
    writePageHeaderAndDataIntoBuffInternal(pageData, pageHeader);
  }

  /** Page serialization hook for subclasses that need to track the written page layout. */
  protected void writePageHeaderAndDataIntoBuffInternal(ByteBuffer data, PageHeader header)
      throws PageException {
    pageBuffer.beginPage();
    // write the page header to pageBuffer
    try {
      logger.debug(Messages.get("log.write.page_header_flush_start"), pageBuffer.size());
      // serialize pageHeader  see writePageToPageBuffer method
      if (numOfPages == 0) { // record the firstPageStatistics

        this.sizeWithoutStatistic +=
            ReadWriteForEncodingUtils.writeUnsignedVarInt(header.getUncompressedSize(), pageBuffer);

        if (header.getStatistics() == null) {
          this.firstPageStatistics = null;
        } else {
          this.firstPageStatistics = header.getStatistics();
          this.sizeWithoutStatistic +=
              ReadWriteForEncodingUtils.writeUnsignedVarInt(header.getCompressedSize(), pageBuffer);
        }
      } else if (numOfPages == 1) { // put the firstPageStatistics into pageBuffer
        if (firstPageStatistics != null) {
          insertFirstPageStatistics();
        }
        ReadWriteForEncodingUtils.writeUnsignedVarInt(header.getUncompressedSize(), pageBuffer);
        if (header.getUncompressedSize() != 0) {
          ReadWriteForEncodingUtils.writeUnsignedVarInt(header.getCompressedSize(), pageBuffer);
          header.getStatistics().serialize(pageBuffer);
        }

        firstPageStatistics = null;
      } else {
        ReadWriteForEncodingUtils.writeUnsignedVarInt(header.getUncompressedSize(), pageBuffer);
        if (header.getUncompressedSize() != 0) {
          ReadWriteForEncodingUtils.writeUnsignedVarInt(header.getCompressedSize(), pageBuffer);
          header.getStatistics().serialize(pageBuffer);
        }
      }
      logger.debug(
          Messages.get("log.write.page_header_flush_done_time"), header, pageBuffer.size());

      if (header.getStatistics() != null) {
        statistics.mergeStatistics(header.getStatistics());
      }
    } catch (IOException e) {
      throw new PageException(Messages.get("error.write.page_write_header_io_exception"), e);
    }
    numOfPages++;
    // write page content to temp PBAOS
    pageDataSize += data.remaining();
    try (WritableByteChannel channel = Channels.newChannel(pageBuffer)) {
      channel.write(data);
    } catch (IOException e) {
      throw new PageException(e);
    }
    pageBuffer.endPage();
  }

  public void writeToFileWriter(TsFileIOWriter tsfileWriter) throws IOException {
    writeToFileWriter(tsfileWriter, null);
  }

  public void writeToFileWriter(
      TsFileIOWriter tsfileWriter, Function<String, String> measurementNameRemapper)
      throws IOException {
    sealCurrentPage();
    compactPreWrittenFirstPageStatistics();
    writeAllPagesOfChunkToTsFile(tsfileWriter, measurementNameRemapper);

    // reinit this chunk writer so that a recycled writer behaves like a fresh one: reset the page
    // size check heuristic (and SDT last point), otherwise the first page of the next chunk could
    // be sized differently.
    pageBuffer.reset();
    pageDataSize = 0;
    firstPageStatisticsWritten = false;
    firstPageStatisticsSize = 0;
    this.valueCountInOnePageForNextCheck = MINIMUM_RECORD_COUNT_FOR_CHECK;
    numOfPages = 0;
    sizeWithoutStatistic = 0;
    firstPageStatistics = null;
    this.statistics = Statistics.getStatsByType(dataType);
    this.chunkOrdinal = nextChunkOrdinal();
    if (pageWriter != null) {
      pageWriter.setChunkOrdinal(chunkOrdinal);
    }
  }

  public long estimateMaxSeriesMemSize() {
    return pageBuffer.size()
        + pageWriter.estimateMaxMemSize()
        + PageHeader.estimateMaxPageHeaderSizeWithoutStatistics()
        + pageWriter.getStatistics().getSerializedSize();
  }

  public long getCurrentChunkSize() {
    /**
     * It may happen if subsequent write operations are all out of order, then count of statistics
     * in this chunk will be 0 and this chunk will not be flushed.
     */
    if (pageBuffer.size() == 0) {
      return 0;
    }

    // Empty chunk, it may happen if pageBuffer stores empty bits and only chunk header will be
    // flushed.
    if (statistics.getCount() == 0) {
      return ChunkHeader.getSerializedSize(
          measurementId, 0, chunkOrdinal >= 0 ? encryptParam.getChunkAuthenticationSize() : 0);
    }

    // return the serialized size of the chunk header + all pages
    return ChunkHeader.getSerializedSize(
            measurementId,
            pageBuffer.size(),
            chunkOrdinal >= 0 ? encryptParam.getChunkAuthenticationSize() : 0)
        + (long) pageBuffer.size();
  }

  public boolean checkPageSizeAndMayOpenANewPage() {
    if (pageWriter.getPointNumber() == maxNumberOfPointsInPage) {
      logger.debug(Messages.get("log.write.chunk_writer_write_page"), measurementId);
      return true;
    } else if (pageWriter.getPointNumber()
        >= valueCountInOnePageForNextCheck) { // need to check memory size
      // not checking the memory used for every value
      long currentPageSize = pageWriter.estimateMaxMemSize();
      if (currentPageSize > pageSizeThreshold) { // memory size exceeds threshold
        // we will write the current page
        logger.debug(
            Messages.get("log.write.page_enough_size_value"),
            measurementId,
            pageSizeThreshold,
            currentPageSize,
            pageWriter.getPointNumber());
        valueCountInOnePageForNextCheck = MINIMUM_RECORD_COUNT_FOR_CHECK;
        return true;
      } else {
        // reset the valueCountInOnePageForNextCheck for the next page
        valueCountInOnePageForNextCheck =
            (int) (((float) pageSizeThreshold / currentPageSize) * pageWriter.getPointNumber());
      }
    }
    return false;
  }

  public void sealCurrentPage() {
    // if the page contains no points, we still need to serialize it
    if (pageWriter != null && pageWriter.getSize() != 0) {
      writePageToPageBuffer();
    }
  }

  public void clearPageWriter() {
    pageWriter = null;
  }

  public void setExpectedPageCount(int expectedPageCount) {
    this.expectedPageCount = Math.max(0, Math.min(expectedPageCount, MAX_PAGE_HINT));
  }

  /**
   * Removes the first page statistics that were written up front when the chunk ends up with a
   * single page. Shifts the page data in place, so no new array is allocated.
   */
  private void compactPreWrittenFirstPageStatistics() {
    if (!firstPageStatisticsWritten || numOfPages != 1) {
      return;
    }
    byte[] firstPage = pageBuffer.getFirstPage();
    int dataStart = sizeWithoutStatistic + firstPageStatisticsSize;
    int tail = firstPage.length - dataStart;
    byte[] compacted = new byte[sizeWithoutStatistic + tail];
    System.arraycopy(firstPage, 0, compacted, 0, sizeWithoutStatistic);
    System.arraycopy(firstPage, dataStart, compacted, sizeWithoutStatistic, tail);
    pageBuffer.replaceFirstPage(compacted);
    firstPageStatisticsWritten = false;
  }

  public long getRetainedMemSize() {
    return pageBuffer.retainedBytes() + pageWriter.retainedBufferBytes();
  }

  public int getNumOfPages() {
    return numOfPages;
  }

  public long getChunkOrdinal() {
    return chunkOrdinal;
  }

  public TSDataType getDataType() {
    return dataType;
  }

  public void writeAllPagesOfChunkToTsFile(TsFileIOWriter writer) throws IOException {
    writeAllPagesOfChunkToTsFile(writer, null);
  }

  /**
   * write the page to specified IOWriter.
   *
   * @param writer the specified IOWriter
   * @throws IOException exception in IO
   */
  public void writeAllPagesOfChunkToTsFile(
      TsFileIOWriter writer, Function<String, String> measurementNameRemapper) throws IOException {
    String finalMeasurementId =
        measurementNameRemapper == null
            ? measurementId
            : measurementNameRemapper.apply(measurementId);
    if (statistics.getCount() == 0) {
      if (pageBuffer.size() == 0) {
        return;
      }
      // In order to ensure that different chunkgroups in a tsfile have the same chunks or if all
      // data of this timeseries has been deleted, it is possible to have an empty valueChunk in a
      // chunkGroup during compaction. To save the disk space, we only serialize chunkHeader for the
      // empty valueChunk, whose dataSize is 0.
      writer.startFlushChunk(
          finalMeasurementId,
          compressionType,
          dataType,
          encodingType,
          statistics,
          0,
          0,
          TsFileConstant.VALUE_COLUMN_MASK,
          chunkOrdinal,
          encryptParam);
      writer.endCurrentChunk();
      return;
    }

    // start to write this column chunk
    writer.startFlushChunk(
        finalMeasurementId,
        compressionType,
        dataType,
        encodingType,
        statistics,
        pageBuffer.size(),
        numOfPages,
        TsFileConstant.VALUE_COLUMN_MASK,
        chunkOrdinal,
        encryptParam);

    long dataOffset = writer.getPos();

    // write all pages of this column
    writer.writeBytesToStream(pageBuffer, pageDataSize);

    int dataSize = (int) (writer.getPos() - dataOffset);
    if (dataSize != pageBuffer.size()) {
      throw new IOException(
          Messages.format("error.write.chunk_bytes_inconsistent", dataSize, pageBuffer.size()));
    }

    writer.endCurrentChunk();
  }

  public String getMeasurementId() {
    return measurementId;
  }

  public TSEncoding getEncodingType() {
    return encodingType;
  }

  public CompressionType getCompressionType() {
    return compressionType;
  }

  /**
   * @deprecated test-only snapshot of the page bytes; the returned buffer is not live. Use {@link
   *     #getByteBuffer()} when possible.
   */
  @Deprecated
  public PublicBAOS getPageBuffer() {
    PublicBAOS copy = new PublicBAOS();
    byte[] bytes = pageBuffer.toByteArray();
    copy.write(bytes, 0, bytes.length);
    return copy;
  }

  public boolean checkIsUnsealedPageOverThreshold(long size) {
    return pageWriter.estimateMaxMemSize() >= size;
  }

  public ValuePageWriter getPageWriter() {
    return pageWriter;
  }

  public ByteBuffer getByteBuffer() {
    return ByteBuffer.wrap(pageBuffer.toByteArray());
  }

  public Statistics getStatistics() {
    Statistics copy = Statistics.getStatsByType(statistics.getType());
    copy.mergeStatistics(statistics);
    return copy;
  }
}
