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
import org.apache.tsfile.compress.ICompressor;
import org.apache.tsfile.encoding.encoder.SDTEncoder;
import org.apache.tsfile.encrypt.EncryptParameter;
import org.apache.tsfile.encrypt.EncryptUtils;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.exception.write.PageException;
import org.apache.tsfile.file.header.ChunkHeader;
import org.apache.tsfile.file.header.PageHeader;
import org.apache.tsfile.file.metadata.statistics.Statistics;
import org.apache.tsfile.i18n.Messages;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.PublicBAOS;
import org.apache.tsfile.utils.ReadWriteForEncodingUtils;
import org.apache.tsfile.write.page.PageBodyEncoder;
import org.apache.tsfile.write.page.PageWriter;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.writer.TsFileIOWriter;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.Serializable;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.WritableByteChannel;
import java.util.function.Function;

public class ChunkWriterImpl implements IChunkWriter {

  private static final Logger logger = LoggerFactory.getLogger(ChunkWriterImpl.class);

  private final IMeasurementSchema measurementSchema;

  private final ICompressor compressor;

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
  private PageWriter pageWriter;

  /** page size threshold. */
  private final long pageSizeThreshold;

  private final int maxNumberOfPointsInPage;

  /** value count in current page. */
  private int valueCountInOnePageForNextCheck;

  // initial value for valueCountInOnePageForNextCheck
  private static final int MINIMUM_RECORD_COUNT_FOR_CHECK = 1500;

  /** statistic of this chunk. */
  private Statistics statistics;

  /** SDT parameters */
  private boolean isSdtEncoding;

  // When the ChunkWriter WILL write the last data point in the chunk, set it to true to tell SDT
  // saves the point.
  private boolean isLastPoint;
  // do not re-execute SDT compression when merging chunks
  private boolean isMerging;
  private SDTEncoder sdtEncoder;

  private static final String LOSS = "loss";
  private static final String SDT = "sdt";
  private static final String SDT_COMP_DEV = "compdev";
  private static final String SDT_COMP_MIN_TIME = "compmintime";
  private static final String SDT_COMP_MAX_TIME = "compmaxtime";

  /** first page info */
  private int sizeWithoutStatistic;

  private Statistics<?> firstPageStatistics;

  /**
   * @param schema schema of this measurement
   */
  public ChunkWriterImpl(IMeasurementSchema schema) {
    this(schema, EncryptUtils.getEncryptParameter(), 0);
  }

  public ChunkWriterImpl(IMeasurementSchema schema, EncryptParameter encryptParam) {
    this(schema, encryptParam, 0);
  }

  /**
   * Creates a chunk writer whose value encoder reserves space for the expected page value count.
   *
   * @param schema schema of this measurement
   * @param encryptParam encryption parameters
   * @param initialValueCount expected number of values in a page
   */
  public ChunkWriterImpl(
      IMeasurementSchema schema, EncryptParameter encryptParam, int initialValueCount) {
    this(schema, encryptParam, initialValueCount, 0);
  }

  /**
   * Creates a chunk writer with initial value encoder and output-buffer capacities.
   *
   * @param schema schema of this measurement
   * @param encryptParam encryption parameters
   * @param initialValueCount expected number of values in a page
   * @param valueOutInitialCapacity initial encoded values buffer capacity in bytes
   */
  public ChunkWriterImpl(
      IMeasurementSchema schema,
      EncryptParameter encryptParam,
      int initialValueCount,
      int valueOutInitialCapacity) {
    this.measurementSchema = schema;
    this.compressor = ICompressor.getCompressor(schema.getCompressor());
    this.encryptParam = encryptParam;
    this.chunkOrdinal = nextChunkOrdinal();
    this.pageBuffer = new ChunkPageBuffer();

    this.pageSizeThreshold = TSFileDescriptor.getInstance().getConfig().getPageSizeInByte();
    this.maxNumberOfPointsInPage =
        TSFileDescriptor.getInstance().getConfig().getMaxNumberOfPointsInPage();
    // initial check of memory usage. So that we have enough data to make an initial prediction
    this.valueCountInOnePageForNextCheck = MINIMUM_RECORD_COUNT_FOR_CHECK;

    // init statistics for this chunk and page
    this.statistics = Statistics.getStatsByType(measurementSchema.getType());

    this.pageWriter =
        new PageWriter(
            measurementSchema, this.encryptParam, initialValueCount, valueOutInitialCapacity);
    this.pageWriter.setChunkOrdinal(chunkOrdinal);

    // check if the measurement schema uses SDT
    checkSdtEncoding();
  }

  public ChunkWriterImpl(IMeasurementSchema schema, boolean isMerging) {
    this(schema);
    this.isMerging = isMerging;
  }

  public ChunkWriterImpl(
      IMeasurementSchema schema, boolean isMerging, EncryptParameter encryptParam) {
    this(schema, encryptParam);
    this.isMerging = isMerging;
  }

  private long nextChunkOrdinal() {
    return encryptParam != null && encryptParam.isTdePageAead()
        ? encryptParam.nextChunkOrdinal()
        : -1;
  }

  private void checkSdtEncoding() {
    if (measurementSchema.getProps() != null && !isMerging) {
      if (measurementSchema.getProps().getOrDefault(LOSS, "").equals(SDT)) {
        isSdtEncoding = true;
        sdtEncoder = new SDTEncoder();
      }

      if (isSdtEncoding && measurementSchema.getProps().containsKey(SDT_COMP_DEV)) {
        sdtEncoder.setCompDeviation(
            Double.parseDouble(measurementSchema.getProps().get(SDT_COMP_DEV)));
      }

      if (isSdtEncoding && measurementSchema.getProps().containsKey(SDT_COMP_MIN_TIME)) {
        sdtEncoder.setCompMinTime(
            Long.parseLong(measurementSchema.getProps().get(SDT_COMP_MIN_TIME)));
      }

      if (isSdtEncoding && measurementSchema.getProps().containsKey(SDT_COMP_MAX_TIME)) {
        sdtEncoder.setCompMaxTime(
            Long.parseLong(measurementSchema.getProps().get(SDT_COMP_MAX_TIME)));
      }
    }
  }

  public void write(long time, long value) {
    // store last point for sdtEncoding, it still needs to go through encoding process
    // in case it exceeds compdev and needs to store second last point
    if (!isSdtEncoding || sdtEncoder.encodeLong(time, value)) {
      pageWriter.write(
          isSdtEncoding ? sdtEncoder.getTime() : time,
          isSdtEncoding ? sdtEncoder.getLongValue() : value);
    }
    if (isSdtEncoding && isLastPoint) {
      pageWriter.write(time, value);
    }
    checkPageSizeAndMayOpenANewPage();
  }

  public void write(long time, int value) {
    if (!isSdtEncoding || sdtEncoder.encodeInt(time, value)) {
      pageWriter.write(
          isSdtEncoding ? sdtEncoder.getTime() : time,
          isSdtEncoding ? sdtEncoder.getIntValue() : value);
    }
    if (isSdtEncoding && isLastPoint) {
      pageWriter.write(time, value);
    }
    checkPageSizeAndMayOpenANewPage();
  }

  public void write(long time, boolean value) {
    pageWriter.write(time, value);
    checkPageSizeAndMayOpenANewPage();
  }

  public void write(long time, float value) {
    if (!isSdtEncoding || sdtEncoder.encodeFloat(time, value)) {
      pageWriter.write(
          isSdtEncoding ? sdtEncoder.getTime() : time,
          isSdtEncoding ? sdtEncoder.getFloatValue() : value);
    }
    // store last point for sdt encoding
    if (isSdtEncoding && isLastPoint) {
      pageWriter.write(time, value);
    }
    checkPageSizeAndMayOpenANewPage();
  }

  public void write(long time, double value) {
    if (!isSdtEncoding || sdtEncoder.encodeDouble(time, value)) {
      pageWriter.write(
          isSdtEncoding ? sdtEncoder.getTime() : time,
          isSdtEncoding ? sdtEncoder.getDoubleValue() : value);
    }
    if (isSdtEncoding && isLastPoint) {
      pageWriter.write(time, value);
    }
    checkPageSizeAndMayOpenANewPage();
  }

  public void write(long time, Binary value) {
    pageWriter.write(time, value);
    checkPageSizeAndMayOpenANewPage();
  }

  public void write(long[] timestamps, int[] values, int batchSize) {
    if (isSdtEncoding) {
      batchSize = sdtEncoder.encode(timestamps, values, batchSize);
    }
    pageWriter.write(timestamps, values, batchSize);
    checkPageSizeAndMayOpenANewPage();
  }

  public void write(long[] timestamps, long[] values, int batchSize) {
    if (isSdtEncoding) {
      batchSize = sdtEncoder.encode(timestamps, values, batchSize);
    }
    pageWriter.write(timestamps, values, batchSize);
    checkPageSizeAndMayOpenANewPage();
  }

  public void write(long[] timestamps, boolean[] values, int batchSize) {
    pageWriter.write(timestamps, values, batchSize);
    checkPageSizeAndMayOpenANewPage();
  }

  public void write(long[] timestamps, float[] values, int batchSize) {
    if (isSdtEncoding) {
      batchSize = sdtEncoder.encode(timestamps, values, batchSize);
    }
    pageWriter.write(timestamps, values, batchSize);
    checkPageSizeAndMayOpenANewPage();
  }

  public void write(long[] timestamps, double[] values, int batchSize) {
    if (isSdtEncoding) {
      batchSize = sdtEncoder.encode(timestamps, values, batchSize);
    }
    pageWriter.write(timestamps, values, batchSize);
    checkPageSizeAndMayOpenANewPage();
  }

  public void write(long[] timestamps, Binary[] values, int batchSize) {
    pageWriter.write(timestamps, values, batchSize);
    checkPageSizeAndMayOpenANewPage();
  }

  /**
   * check occupied memory size, if it exceeds the PageSize threshold, construct a page and put it
   * to pageBuffer
   */
  private void checkPageSizeAndMayOpenANewPage() {
    if (pageWriter.getPointNumber() == maxNumberOfPointsInPage) {
      logger.debug(Messages.get("log.write.chunk_writer_write_page"), measurementSchema);
      writePageToPageBuffer();
    } else if (pageWriter.getPointNumber()
        >= valueCountInOnePageForNextCheck) { // need to check memory size
      // not checking the memory used for every value
      long currentPageSize = pageWriter.estimateMaxMemSize();
      if (currentPageSize > pageSizeThreshold) { // memory size exceeds threshold
        // we will write the current page
        logger.debug(
            Messages.get("log.write.page_enough_size"),
            measurementSchema.getMeasurementName(),
            pageSizeThreshold,
            currentPageSize,
            pageWriter.getPointNumber());
        writePageToPageBuffer();
        valueCountInOnePageForNextCheck = MINIMUM_RECORD_COUNT_FOR_CHECK;
      } else {
        // reset the valueCountInOnePageForNextCheck for the next page
        valueCountInOnePageForNextCheck =
            (int) (((float) pageSizeThreshold / currentPageSize) * pageWriter.getPointNumber());
      }
    }
  }

  private void writePageToPageBuffer() {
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
      pageWriter.reset(measurementSchema);
    }
  }

  @Override
  public void writeToFileWriter(TsFileIOWriter tsfileWriter) throws IOException {
    writeToFileWriter(tsfileWriter, null);
  }

  @Override
  public void writeToFileWriter(
      TsFileIOWriter tsfileWriter, Function<String, String> measurementNameRemapper)
      throws IOException {
    sealCurrentPage();
    compactPreWrittenFirstPageStatistics();
    writeAllPagesOfChunkToTsFile(tsfileWriter, statistics, measurementNameRemapper);

    // reinit this chunk writer so that a recycled writer behaves like a fresh one: reset the page
    // size check heuristic (and SDT last point), otherwise the first page of the next chunk could
    // be sized differently.
    pageBuffer.reset();
    pageDataSize = 0;
    firstPageStatisticsWritten = false;
    firstPageStatisticsSize = 0;
    this.valueCountInOnePageForNextCheck = MINIMUM_RECORD_COUNT_FOR_CHECK;
    this.isLastPoint = false;
    numOfPages = 0;
    sizeWithoutStatistic = 0;
    firstPageStatistics = null;
    this.statistics = Statistics.getStatsByType(measurementSchema.getType());
    this.chunkOrdinal = nextChunkOrdinal();
    if (pageWriter != null) {
      pageWriter.setChunkOrdinal(chunkOrdinal);
    }
  }

  @Override
  public long estimateMaxSeriesMemSize() {
    return pageBuffer.size()
        + pageWriter.estimateMaxMemSize()
        + PageHeader.estimateMaxPageHeaderSizeWithoutStatistics()
        + pageWriter.getStatistics().getSerializedSize();
  }

  @Override
  public long getSerializedChunkSize() {
    if (pageBuffer.size() == 0) {
      return 0;
    }
    // return the serialized size of the chunk header + all pages
    return ChunkHeader.getSerializedSize(
            measurementSchema.getMeasurementName(),
            pageBuffer.size(),
            chunkOrdinal >= 0 ? encryptParam.getChunkAuthenticationSize() : 0)
        + (long) pageBuffer.size();
  }

  @Override
  public void sealCurrentPage() {
    if (pageWriter != null && pageWriter.getPointNumber() > 0) {
      writePageToPageBuffer();
    }
  }

  @Override
  public void clearPageWriter() {
    pageWriter = null;
  }

  @Override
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

  @Override
  public boolean checkIsUnsealedPageOverThreshold(
      long size, long pointNum, boolean returnTrueIfPageEmpty) {
    if (returnTrueIfPageEmpty && pageWriter.getPointNumber() == 0) {
      // return true if there is no unsealed page
      return true;
    }
    return pageWriter.getPointNumber() >= pointNum || pageWriter.estimateMaxMemSize() >= size;
  }

  @Override
  public boolean checkIsChunkSizeOverThreshold(
      long size, long pointNum, boolean returnTrueIfChunkEmpty) {
    if (returnTrueIfChunkEmpty && statistics.getCount() + pageWriter.getPointNumber() == 0) {
      // return true if there is no unsealed chunk
      return true;
    }
    return estimateMaxSeriesMemSize() >= size
        || statistics.getCount() + pageWriter.getPointNumber() >= pointNum;
  }

  @Override
  public boolean isEmpty() {
    return statistics.getCount() + pageWriter.getPointNumber() == 0;
  }

  public TSDataType getDataType() {
    return measurementSchema.getType();
  }

  /**
   * write the page header and data into the PageWriter's output stream. @NOTE: for upgrading
   * 0.11/v2 to 0.12/v3 TsFile
   */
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
          Messages.get("log.write.page_header_flush_done"),
          header,
          measurementSchema.getMeasurementName(),
          pageBuffer.size());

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

  /**
   * write the page to specified IOWriter.
   *
   * @param writer the specified IOWriter
   * @param statistics the chunk statistics
   * @param measurementNameRemapper
   * @throws IOException exception in IO
   */
  private void writeAllPagesOfChunkToTsFile(
      TsFileIOWriter writer,
      Statistics<? extends Serializable> statistics,
      Function<String, String> measurementNameRemapper)
      throws IOException {
    if (statistics.getCount() == 0) {
      return;
    }

    // start to write this column chunk
    writer.startFlushChunk(
        measurementNameRemapper == null
            ? measurementSchema.getMeasurementName()
            : measurementNameRemapper.apply(measurementSchema.getMeasurementName()),
        compressor.getType(),
        measurementSchema.getType(),
        measurementSchema.getEncodingType(),
        statistics,
        pageBuffer.size(),
        numOfPages,
        0,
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

  public void setIsMerging(boolean isMerging) {
    this.isMerging = isMerging;
  }

  public boolean isMerging() {
    return isMerging;
  }

  public void setLastPoint(boolean isLastPoint) {
    this.isLastPoint = isLastPoint;
  }

  /** Only used for tests. */
  public PageWriter getPageWriter() {
    return pageWriter;
  }

  public int getNumOfPages() {
    return numOfPages;
  }

  public long getChunkOrdinal() {
    return chunkOrdinal;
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
