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
import org.apache.tsfile.file.metadata.statistics.TimeStatistics;
import org.apache.tsfile.i18n.Messages;
import org.apache.tsfile.utils.PublicBAOS;
import org.apache.tsfile.utils.ReadWriteForEncodingUtils;
import org.apache.tsfile.write.page.PageBodyEncoder;
import org.apache.tsfile.write.page.TimePageWriter;
import org.apache.tsfile.write.writer.TsFileIOWriter;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.WritableByteChannel;

public class TimeChunkWriter {

  private static final Logger logger = LoggerFactory.getLogger(TimeChunkWriter.class);

  private String measurementId;

  private TSEncoding encodingType;

  private CompressionType compressionType;

  private EncryptParameter encryptParam;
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
  private TimePageWriter pageWriter;

  /** page size threshold. */
  private long pageSizeThreshold;

  private int maxNumberOfPointsInPage;

  /** value count in current page. */
  private int valueCountInOnePageForNextCheck;

  // initial value for valueCountInOnePageForNextCheck
  private static final int MINIMUM_RECORD_COUNT_FOR_CHECK = 1500;

  /** statistic of this chunk. */
  private TimeStatistics statistics;

  /** first page info */
  private int sizeWithoutStatistic;

  private Statistics<?> firstPageStatistics;

  protected TimeChunkWriter() {}

  public TimeChunkWriter(
      String measurementId,
      CompressionType compressionType,
      TSEncoding encodingType,
      Encoder timeEncoder) {
    this.measurementId = measurementId;
    this.encodingType = encodingType;
    this.compressionType = compressionType;
    this.encryptParam = EncryptUtils.getEncryptParameter();
    this.chunkOrdinal = nextChunkOrdinal();
    this.pageBuffer = new ChunkPageBuffer();

    this.pageSizeThreshold = TSFileDescriptor.getInstance().getConfig().getPageSizeInByte();
    this.maxNumberOfPointsInPage =
        TSFileDescriptor.getInstance().getConfig().getMaxNumberOfPointsInPage();
    // initial check of memory usage. So that we have enough data to make an initial prediction
    this.valueCountInOnePageForNextCheck = MINIMUM_RECORD_COUNT_FOR_CHECK;

    // init statistics for this chunk and page
    this.statistics = new TimeStatistics();

    this.pageWriter =
        new TimePageWriter(
            timeEncoder, ICompressor.getCompressor(compressionType), this.encryptParam);
    this.pageWriter.setChunkOrdinal(chunkOrdinal);
  }

  public TimeChunkWriter(
      String measurementId,
      CompressionType compressionType,
      TSEncoding encodingType,
      Encoder timeEncoder,
      EncryptParameter encryptParam) {
    this.measurementId = measurementId;
    this.encodingType = encodingType;
    this.compressionType = compressionType;
    this.encryptParam = encryptParam;
    this.chunkOrdinal = nextChunkOrdinal();
    this.pageBuffer = new ChunkPageBuffer();

    this.pageSizeThreshold = TSFileDescriptor.getInstance().getConfig().getPageSizeInByte();
    this.maxNumberOfPointsInPage =
        TSFileDescriptor.getInstance().getConfig().getMaxNumberOfPointsInPage();
    // initial check of memory usage. So that we have enough data to make an initial prediction
    this.valueCountInOnePageForNextCheck = MINIMUM_RECORD_COUNT_FOR_CHECK;

    // init statistics for this chunk and page
    this.statistics = new TimeStatistics();

    this.pageWriter =
        new TimePageWriter(timeEncoder, ICompressor.getCompressor(compressionType), encryptParam);
    this.pageWriter.setChunkOrdinal(chunkOrdinal);
  }

  public void write(long time) {
    pageWriter.write(time);
  }

  private long nextChunkOrdinal() {
    return encryptParam != null && encryptParam.isTdePageAead()
        ? encryptParam.nextChunkOrdinal()
        : -1;
  }

  public void write(long[] timestamps, int batchSize, int arrayOffset) {
    pageWriter.write(timestamps, batchSize, arrayOffset);
  }

  /**
   * check occupied memory size, if it exceeds the PageSize threshold, construct a page and put it
   * to pageBuffer
   */
  public boolean checkPageSizeAndMayOpenANewPage() {
    if (pageWriter.getPointNumber() >= maxNumberOfPointsInPage) {
      logger.debug(Messages.get("log.write.chunk_writer_write_page"), measurementId);
      return true;
    } else if (pageWriter.getPointNumber()
        >= valueCountInOnePageForNextCheck) { // need to check memory size
      // not checking the memory used for every value
      long currentPageSize = pageWriter.estimateMaxMemSize();
      if (currentPageSize > pageSizeThreshold) { // memory size exceeds threshold
        // we will write the current page
        logger.debug(
            Messages.get("log.write.page_enough_size"),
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

  public long getRemainingPointNumberForCurrentPage() {
    return maxNumberOfPointsInPage - pageWriter.getPointNumber();
  }

  public void writePageToPageBuffer() {
    try {
      pageBuffer.beginPage();
      if (numOfPages == 0) { // record the firstPageStatistics
        boolean includeFirstPageStatistics = expectedPageCount > 1;
        this.firstPageStatistics = pageWriter.getStatistics();
        this.firstPageStatisticsSize =
            includeFirstPageStatistics ? firstPageStatistics.getSerializedSize() : 0;
        this.sizeWithoutStatistic =
            pageWriter.writePageHeaderAndDataIntoBuff(
                pageBuffer, true, numOfPages, includeFirstPageStatistics);
        this.firstPageStatisticsWritten = includeFirstPageStatistics && firstPageStatisticsSize > 0;
        if (firstPageStatisticsWritten) {
          this.firstPageStatistics = null;
        }
      } else if (numOfPages == 1) { // put the firstPageStatistics into pageBuffer
        if (!firstPageStatisticsWritten) {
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
      pageWriter.reset();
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
   * page body is encrypted by this writer according to the target encryption mode.
   */
  public void writePlaintextPageHeaderAndDataIntoBuff(
      ByteBuffer compressedPlaintextPageData, PageHeader plaintextPageHeader) throws PageException {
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
        this.firstPageStatistics = header.getStatistics();
        this.sizeWithoutStatistic +=
            ReadWriteForEncodingUtils.writeUnsignedVarInt(header.getUncompressedSize(), pageBuffer);
        this.sizeWithoutStatistic +=
            ReadWriteForEncodingUtils.writeUnsignedVarInt(header.getCompressedSize(), pageBuffer);
      } else if (numOfPages == 1) { // put the firstPageStatistics into pageBuffer
        insertFirstPageStatistics();
        ReadWriteForEncodingUtils.writeUnsignedVarInt(header.getUncompressedSize(), pageBuffer);
        ReadWriteForEncodingUtils.writeUnsignedVarInt(header.getCompressedSize(), pageBuffer);
        header.getStatistics().serialize(pageBuffer);
        firstPageStatistics = null;
      } else {
        ReadWriteForEncodingUtils.writeUnsignedVarInt(header.getUncompressedSize(), pageBuffer);
        ReadWriteForEncodingUtils.writeUnsignedVarInt(header.getCompressedSize(), pageBuffer);
        header.getStatistics().serialize(pageBuffer);
      }
      logger.debug(
          Messages.get("log.write.page_header_flush_done_time"), header, pageBuffer.size());

      statistics.mergeStatistics(header.getStatistics());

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
    sealCurrentPage();
    compactPreWrittenFirstPageStatistics();
    writeAllPagesOfChunkToTsFile(tsfileWriter);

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
    this.statistics = new TimeStatistics();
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
    if (pageBuffer.size() == 0) {
      return 0;
    }
    // return the serialized size of the chunk header + all pages
    return ChunkHeader.getSerializedSize(
            measurementId,
            pageBuffer.size(),
            chunkOrdinal >= 0 ? encryptParam.getChunkAuthenticationSize() : 0)
        + (long) pageBuffer.size();
  }

  public void sealCurrentPage() {
    if (pageWriter != null && pageWriter.getPointNumber() > 0) {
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

  public long getRetainedMemSize() {
    return pageBuffer.retainedBytes() + pageWriter.retainedBufferBytes();
  }

  public int getNumOfPages() {
    return numOfPages;
  }

  public TSDataType getDataType() {
    return TSDataType.VECTOR;
  }

  public long getPointNum() {
    return statistics.getCount() + pageWriter.getPointNumber();
  }

  /**
   * write the page to specified IOWriter.
   *
   * @param writer the specified IOWriter
   * @throws IOException exception in IO
   */
  public void writeAllPagesOfChunkToTsFile(TsFileIOWriter writer) throws IOException {
    if (statistics.getCount() == 0) {
      return;
    }

    // start to write this column chunk
    writer.startFlushChunk(
        measurementId,
        compressionType,
        TSDataType.VECTOR,
        encodingType,
        statistics,
        pageBuffer.size(),
        numOfPages,
        TsFileConstant.TIME_COLUMN_MASK,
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

  public TimePageWriter getPageWriter() {
    return pageWriter;
  }

  public boolean checkIsUnsealedPageOverThreshold(long size, long pointNum) {
    return pageWriter.getPointNumber() >= pointNum || pageWriter.estimateMaxMemSize() >= size;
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
