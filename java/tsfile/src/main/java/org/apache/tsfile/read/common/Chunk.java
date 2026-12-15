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

package org.apache.tsfile.read.common;

import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.common.constant.TsFileConstant;
import org.apache.tsfile.encrypt.EncryptParameter;
import org.apache.tsfile.encrypt.EncryptUtils;
import org.apache.tsfile.encrypt.IDecryptor;
import org.apache.tsfile.encrypt.PageCryptoContext;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.exception.write.PageException;
import org.apache.tsfile.file.MetaMarker;
import org.apache.tsfile.file.header.ChunkHeader;
import org.apache.tsfile.file.header.PageHeader;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.file.metadata.statistics.Statistics;
import org.apache.tsfile.i18n.Messages;
import org.apache.tsfile.read.TimeValuePair;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.read.reader.IPageReader;
import org.apache.tsfile.read.reader.IPointReader;
import org.apache.tsfile.read.reader.chunk.ChunkReader;
import org.apache.tsfile.read.reader.chunk.TableChunkReader;
import org.apache.tsfile.utils.PublicBAOS;
import org.apache.tsfile.utils.RamUsageEstimator;
import org.apache.tsfile.utils.ReadWriteForEncodingUtils;
import org.apache.tsfile.write.chunk.ChunkWriterImpl;
import org.apache.tsfile.write.chunk.TimeChunkWriter;
import org.apache.tsfile.write.chunk.ValueChunkWriter;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

import static org.apache.tsfile.utils.RamUsageEstimator.sizeOfByteArray;

/**
 * A materialized chunk owning a page-AEAD reference that survives file reader closure. Close it
 * after use, or transfer it to a chunk reader that releases the reference when closed.
 */
public class Chunk implements AutoCloseable {

  private static final long INSTANCE_SIZE =
      RamUsageEstimator.shallowSizeOfInstance(Chunk.class)
          + ChunkHeader.INSTANCE_SIZE
          + RamUsageEstimator.shallowSizeOfInstance(ByteBuffer.class);

  private final ChunkHeader chunkHeader;
  private ByteBuffer chunkData;
  private Statistics chunkStatistic;

  private EncryptParameter encryptParam;

  /** A list of deleted intervals. */
  private List<TimeRange> deleteIntervalList;

  public Chunk(
      ChunkHeader header,
      ByteBuffer buffer,
      List<TimeRange> deleteIntervalList,
      Statistics chunkStatistic) {
    this.chunkHeader = header;
    this.chunkData = buffer;
    this.deleteIntervalList = deleteIntervalList;
    this.chunkStatistic = chunkStatistic;
    this.encryptParam = EncryptUtils.getEncryptParameter();
  }

  public Chunk(
      ChunkHeader header,
      ByteBuffer buffer,
      List<TimeRange> deleteIntervalList,
      Statistics chunkStatistic,
      EncryptParameter encryptParam) {
    this.chunkHeader = header;
    this.chunkData = buffer;
    this.deleteIntervalList = deleteIntervalList;
    this.chunkStatistic = chunkStatistic;
    this.encryptParam = retainPageAeadParameter(encryptParam);
  }

  public Chunk(ChunkHeader header, ByteBuffer buffer) {
    this.chunkHeader = header;
    this.chunkData = buffer;
    this.encryptParam = EncryptUtils.getEncryptParameter();
  }

  public Chunk(ChunkHeader header, ByteBuffer buffer, EncryptParameter encryptParam) {
    this.chunkHeader = header;
    this.chunkData = buffer;
    this.encryptParam = retainPageAeadParameter(encryptParam);
  }

  private static EncryptParameter retainPageAeadParameter(EncryptParameter parameter) {
    return parameter != null && parameter.isTdePageAead() ? parameter.retain() : parameter;
  }

  @Override
  public void close() {
    if (encryptParam != null && encryptParam.isTdePageAead()) {
      encryptParam.close();
    }
  }

  public EncryptParameter getEncryptParam() {
    return encryptParam;
  }

  public ChunkHeader getHeader() {
    return chunkHeader;
  }

  public ByteBuffer getData() {
    return chunkData;
  }

  public List<TimeRange> getDeleteIntervalList() {
    return deleteIntervalList;
  }

  public void setDeleteIntervalList(List<TimeRange> list) {
    this.deleteIntervalList = list;
  }

  public void mergeChunkByAppendPage(Chunk chunk) throws IOException {
    if ((encryptParam != null && encryptParam.isTdePageAead())
        || (chunk.encryptParam != null && chunk.encryptParam.isTdePageAead())) {
      throw new IOException(Messages.get("error.chunk.merge_page_aead_unsupported"));
    }
    int dataSize = 0;
    // from where the page data of the merged chunk starts, if -1, it means the merged chunk has
    // more than one page
    int offset1 = -1;
    // if the merged chunk has only one page, after merge with current chunk ,it will have more than
    // page
    // so we should add page statistics for it
    if (((byte) (chunk.chunkHeader.getChunkType() & 0x3F))
        == MetaMarker.ONLY_ONE_PAGE_CHUNK_HEADER) {
      // read the uncompressedSize and compressedSize of this page
      ReadWriteForEncodingUtils.readUnsignedVarInt(chunk.chunkData);
      ReadWriteForEncodingUtils.readUnsignedVarInt(chunk.chunkData);
      // record the position from which we can reuse
      offset1 = chunk.chunkData.position();
      chunk.chunkData.flip();
      // the actual size should add another page statistics size
      dataSize += (chunk.chunkData.array().length + chunk.chunkStatistic.getSerializedSize());
    } else {
      // if the merge chunk already has more than one page, we can reuse all the part of its data
      // the dataSize is equal to the before
      dataSize += chunk.chunkData.array().length;
    }
    // from where the page data of the current chunk starts, if -1, it means the current chunk has
    // more than one page
    int offset2 = -1;
    // if the current chunk has only one page, after merge with the merged chunk ,it will have more
    // than page
    // so we should add page statistics for it
    if (((byte) (chunkHeader.getChunkType() & 0x3F)) == MetaMarker.ONLY_ONE_PAGE_CHUNK_HEADER) {
      // change the chunk type
      chunkHeader.setChunkType(MetaMarker.CHUNK_HEADER);
      // read the uncompressedSize and compressedSize of this page
      ReadWriteForEncodingUtils.readUnsignedVarInt(chunkData);
      ReadWriteForEncodingUtils.readUnsignedVarInt(chunkData);
      // record the position from which we can reuse
      offset2 = chunkData.position();
      chunkData.flip();
      // the actual size should add another page statistics size
      dataSize += (chunkData.array().length + chunkStatistic.getSerializedSize());
    } else {
      // if the current chunk already has more than one page, we can reuse all the part of its data
      // the dataSize is equal to the before
      dataSize += chunkData.array().length;
    }
    chunkHeader.setDataSize(dataSize);
    ByteBuffer newChunkData = ByteBuffer.allocate(dataSize);
    // the current chunk has more than one page, we can use its data part directly without any
    // changes
    if (offset2 == -1) {
      newChunkData.put(chunkData.array());
    } else { // the current chunk has only one page, we need to add one page statistics for it
      byte[] b = chunkData.array();
      // put the uncompressedSize and compressedSize of this page
      newChunkData.put(b, 0, offset2);
      // add page statistics
      PublicBAOS a = new PublicBAOS();
      chunkStatistic.serialize(a);
      newChunkData.put(a.getBuf(), 0, a.size());
      // put the remaining page data
      newChunkData.put(b, offset2, b.length - offset2);
    }
    // the merged chunk has more than one page, we can use its data part directly without any
    // changes
    if (offset1 == -1) {
      newChunkData.put(chunk.chunkData.array());
    } else {
      // put the uncompressedSize and compressedSize of this page
      byte[] b = chunk.chunkData.array();
      newChunkData.put(b, 0, offset1);
      // add page statistics
      PublicBAOS a = new PublicBAOS();
      chunk.chunkStatistic.serialize(a);
      newChunkData.put(a.getBuf(), 0, a.size());
      // put the remaining page data
      newChunkData.put(b, offset1, b.length - offset1);
    }
    chunkData = newChunkData;
  }

  public Statistics getChunkStatistic() {
    return chunkStatistic;
  }

  /**
   * it's only used for query cache, and assuming that we use HeapByteBuffer, if we use Pooled
   * DirectByteBuffer in the future, we need to change the calculation logic here. chunkStatistic
   * and deleteIntervalList are all null in cache
   */
  public long getRetainedSizeInBytes() {
    int authenticationSize = chunkHeader.getChunkAuthenticationSize();
    return INSTANCE_SIZE
        + sizeOfByteArray(chunkData.capacity())
        + (authenticationSize == 0 ? 0 : sizeOfByteArray(authenticationSize));
  }

  /**
   * Rewrites an aligned value chunk. The receiver and {@code timeChunk} must both be encrypted or
   * both be unencrypted; mixed encryption states are not supported.
   */
  public Chunk rewrite(TSDataType newType, Chunk timeChunk) throws IOException {
    return rewrite(newType, timeChunk, true);
  }

  /**
   * Rewrites an aligned value chunk. The receiver and {@code timeChunk} must both be encrypted or
   * both be unencrypted; mixed encryption states are not supported. When {@code
   * encryptRewrittenChunk} is false, the returned chunk contains unencrypted compressed pages
   * suitable for compaction handoff. The source page count is preserved. The receiver chunk is
   * consumed and closed when a new chunk is returned. The {@code timeChunk} argument is read-only
   * and remains owned by the caller; it must stay alive while the returned value chunk is used. The
   * receiver remains owned by the caller only when this method returns it unchanged.
   */
  public Chunk rewrite(TSDataType newType, Chunk timeChunk, boolean encryptRewrittenChunk)
      throws IOException {
    if (newType == null || newType == chunkHeader.getDataType()) {
      if (encryptRewrittenChunk) {
        return this;
      }
      return decryptToPlaintext();
    }
    if (isEncrypted(encryptParam) != isEncrypted(timeChunk.getEncryptParam())) {
      throw new IllegalArgumentException(
          Messages.get("error.read.aligned_rewrite_mixed_encryption"));
    }
    try {
      EncryptParameter outputEncryptParameter = getRewrittenEncryptParameter(encryptRewrittenChunk);
      if (encryptRewrittenChunk && encryptParam != null && encryptParam.isTdePageAead()) {
        encryptParam.resumeAfterChunkOrdinal(chunkHeader.getChunkOrdinal());
        encryptParam.resumeAfterChunkOrdinal(timeChunk.getHeader().getChunkOrdinal());
      }
      TSEncoding encoding = TSFileDescriptor.getInstance().getConfig().getValueEncoder(newType);
      IMeasurementSchema schema =
          new MeasurementSchema(
              chunkHeader.getMeasurementID(), newType, encoding, chunkHeader.getCompressionType());

      ValueChunkWriter chunkWriter =
          new ValueChunkWriter(
              chunkHeader.getMeasurementID(),
              chunkHeader.getCompressionType(),
              newType,
              encoding,
              schema.getValueEncoder(),
              outputEncryptParameter);
      try (Chunk readTimeChunk =
              new Chunk(
                  timeChunk.getHeader(),
                  timeChunk.getData().duplicate(),
                  null,
                  timeChunk.getChunkStatistic(),
                  timeChunk.getEncryptParam());
          Chunk readValueChunk =
              new Chunk(chunkHeader, chunkData, deleteIntervalList, chunkStatistic, encryptParam)) {
        List<Chunk> valueChunks = new ArrayList<>();
        valueChunks.add(readValueChunk);
        TableChunkReader chunkReader = new TableChunkReader(readTimeChunk, valueChunks, null);
        List<IPageReader> pages = chunkReader.loadPageReaderList();
        for (IPageReader page : pages) {
          IPointReader pointReader = page.getAllSatisfiedPageData().getBatchDataIterator();
          // Aligned value chunks may contain empty pages; preserve one output page per source page.
          boolean hasPoint = false;
          while (pointReader.hasNextTimeValuePair()) {
            hasPoint = true;
            TimeValuePair point = pointReader.nextTimeValuePair();
            Object convertedValue = null;
            if (point.getValue().getVector()[0] != null) {
              convertedValue =
                  newType.castFromSingleValue(
                      chunkHeader.getDataType(), point.getValue().getVector()[0].getValue());
            }
            long timestamp = point.getTimestamp();
            Type.fromTsDataType(newType)
                .write(chunkWriter, timestamp, convertedValue, convertedValue == null);
          }
          if (hasPoint) {
            chunkWriter.sealCurrentPage();
          } else {
            chunkWriter.writeEmptyPageToPageBuffer();
          }
        }
      }
      ByteBuffer newChunkData = chunkWriter.getByteBuffer();
      ChunkHeader newChunkHeader =
          new ChunkHeader(
              chunkHeader.getChunkType(),
              chunkHeader.getMeasurementID(),
              newChunkData.capacity(),
              newType,
              chunkHeader.getCompressionType(),
              encoding,
              chunkWriter.getChunkOrdinal());
      chunkData.flip();
      return new Chunk(
          newChunkHeader,
          newChunkData,
          deleteIntervalList,
          chunkWriter.getStatistics(),
          outputEncryptParameter);
    } finally {
      close();
    }
  }

  public Chunk rewrite(TSDataType newType) throws IOException {
    return rewrite(newType, true);
  }

  /**
   * Rewrites a non-aligned chunk. When {@code encryptRewrittenChunk} is false, the returned chunk
   * contains unencrypted compressed pages suitable for compaction handoff. The source chunk is
   * consumed and closed when a new chunk is returned. The source remains owned by the caller only
   * when this method returns the source unchanged.
   */
  public Chunk rewrite(TSDataType newType, boolean encryptRewrittenChunk) throws IOException {
    if (newType == null || newType == chunkHeader.getDataType()) {
      if (encryptRewrittenChunk) {
        return this;
      }
      return decryptToPlaintext();
    }
    try {
      EncryptParameter outputEncryptParameter = getRewrittenEncryptParameter(encryptRewrittenChunk);
      if (encryptRewrittenChunk && encryptParam != null && encryptParam.isTdePageAead()) {
        encryptParam.resumeAfterChunkOrdinal(chunkHeader.getChunkOrdinal());
      }
      TSEncoding encoding = TSFileDescriptor.getInstance().getConfig().getValueEncoder(newType);
      IMeasurementSchema schema =
          new MeasurementSchema(
              chunkHeader.getMeasurementID(), newType, encoding, chunkHeader.getCompressionType());
      ChunkWriterImpl chunkWriter = new ChunkWriterImpl(schema, outputEncryptParameter);
      try (Chunk readChunk =
          new Chunk(chunkHeader, chunkData, deleteIntervalList, chunkStatistic, encryptParam)) {
        ChunkReader chunkReader = new ChunkReader(readChunk);
        List<IPageReader> pages = chunkReader.loadPageReaderList();
        for (IPageReader page : pages) {
          BatchData batchData = page.getAllSatisfiedPageData();
          IPointReader pointReader = batchData.getBatchDataIterator();
          while (pointReader.hasNextTimeValuePair()) {
            TimeValuePair point = pointReader.nextTimeValuePair();
            Object convertedValue =
                newType.castFromSingleValue(chunkHeader.getDataType(), point.getValue().getValue());
            long timestamp = point.getTimestamp();
            if (convertedValue == null) {
              throw new IOException(
                  Messages.format("error.read.chunk_non_aligned_null", timestamp));
            }
            Type.fromTsDataType(newType).write(chunkWriter, timestamp, convertedValue);
          }
          chunkWriter.sealCurrentPage();
        }
      }
      ByteBuffer newChunkData = chunkWriter.getByteBuffer();
      // Non-aligned chunks are independent, so derive the marker from the actual output pages.
      byte newChunkType =
          chunkWriter.getNumOfPages() > 1
              ? MetaMarker.CHUNK_HEADER
              : MetaMarker.ONLY_ONE_PAGE_CHUNK_HEADER;
      newChunkType |=
          chunkHeader.getChunkType()
              & (TsFileConstant.TIME_COLUMN_MASK | TsFileConstant.VALUE_COLUMN_MASK);
      ChunkHeader newChunkHeader =
          new ChunkHeader(
              newChunkType,
              chunkHeader.getMeasurementID(),
              newChunkData.capacity(),
              newType,
              chunkHeader.getCompressionType(),
              encoding,
              chunkWriter.getChunkOrdinal());
      chunkData.flip();
      return new Chunk(
          newChunkHeader,
          newChunkData,
          deleteIntervalList,
          chunkWriter.getStatistics(),
          outputEncryptParameter);
    } finally {
      close();
    }
  }

  /**
   * Returns this chunk when it is already plaintext. For a page-AEAD encrypted chunk, decrypts
   * every page into a new plaintext chunk and closes this source chunk. The source page count and
   * layout are preserved.
   */
  public Chunk decryptToPlaintext() throws IOException {
    if (encryptParam == null || !encryptParam.isTdePageAead()) {
      return this;
    }
    try {
      return decryptChunkToPlaintext();
    } finally {
      close();
    }
  }

  private Chunk decryptChunkToPlaintext() throws IOException {
    boolean isTimeChunk =
        (chunkHeader.getChunkType() & TsFileConstant.TIME_COLUMN_MASK)
            == TsFileConstant.TIME_COLUMN_MASK;
    boolean isValueChunk =
        (chunkHeader.getChunkType() & TsFileConstant.VALUE_COLUMN_MASK)
            == TsFileConstant.VALUE_COLUMN_MASK;
    TSDataType writerDataType =
        isTimeChunk
            ? TSFileDescriptor.getInstance().getConfig().getTimeSeriesDataType()
            : chunkHeader.getDataType();
    IMeasurementSchema schema =
        new MeasurementSchema(
            chunkHeader.getMeasurementID(),
            writerDataType,
            chunkHeader.getEncodingType(),
            chunkHeader.getCompressionType());
    EncryptParameter plaintextEncryptParameter = getRewrittenEncryptParameter(false);
    ChunkWriterImpl chunkWriter =
        isTimeChunk || isValueChunk ? null : new ChunkWriterImpl(schema, plaintextEncryptParameter);
    ValueChunkWriter valueChunkWriter =
        isValueChunk
            ? new ValueChunkWriter(
                chunkHeader.getMeasurementID(),
                chunkHeader.getCompressionType(),
                writerDataType,
                chunkHeader.getEncodingType(),
                schema.getValueEncoder(),
                plaintextEncryptParameter)
            : null;
    TimeChunkWriter timeChunkWriter =
        isTimeChunk
            ? new TimeChunkWriter(
                chunkHeader.getMeasurementID(),
                chunkHeader.getCompressionType(),
                chunkHeader.getEncodingType(),
                schema.getTimeEncoder(),
                plaintextEncryptParameter)
            : null;
    ByteBuffer source = chunkData.duplicate();
    source.position(0);
    int pageIndex = 0;
    while (source.hasRemaining()) {
      PageHeader pageHeader =
          ((chunkHeader.getChunkType() & 0x3F) == MetaMarker.ONLY_ONE_PAGE_CHUNK_HEADER)
              ? PageHeader.deserializeFrom(source, chunkStatistic)
              : PageHeader.deserializeFrom(source, chunkHeader.getDataType());
      int pageBodySize = pageHeader.getCompressedSize();
      if (pageHeader.getUncompressedSize() != 0) {
        byte[] plaintextPageBody = decryptPageBody(source, pageHeader, pageBodySize, pageIndex);
        PageHeader plaintextPageHeader =
            new PageHeader(
                pageHeader.getUncompressedSize(),
                plaintextPageBody.length,
                pageHeader.getStatistics());
        plaintextPageHeader.setModified(pageHeader.isModified());
        try {
          if (isTimeChunk) {
            timeChunkWriter.writePageHeaderAndDataIntoBuff(
                ByteBuffer.wrap(plaintextPageBody), plaintextPageHeader);
          } else if (isValueChunk) {
            valueChunkWriter.writePageHeaderAndDataIntoBuff(
                ByteBuffer.wrap(plaintextPageBody), plaintextPageHeader);
          } else {
            chunkWriter.writePageHeaderAndDataIntoBuff(
                ByteBuffer.wrap(plaintextPageBody), plaintextPageHeader);
          }
        } catch (PageException e) {
          throw new IOException(e);
        }
      } else {
        source.position(source.position() + pageBodySize);
        // Only aligned value chunks can contain empty pages. Time chunks and non-aligned chunks
        // cannot, so no output page is emitted for those cases.
        if (isValueChunk) {
          valueChunkWriter.writeEmptyPageToPageBuffer();
        }
      }
      pageIndex++;
    }
    ByteBuffer newChunkData =
        isTimeChunk
            ? timeChunkWriter.getByteBuffer()
            : isValueChunk ? valueChunkWriter.getByteBuffer() : chunkWriter.getByteBuffer();
    int numOfPages =
        isTimeChunk
            ? timeChunkWriter.getNumOfPages()
            : isValueChunk ? valueChunkWriter.getNumOfPages() : chunkWriter.getNumOfPages();
    byte newChunkType =
        numOfPages > 1 ? MetaMarker.CHUNK_HEADER : MetaMarker.ONLY_ONE_PAGE_CHUNK_HEADER;
    newChunkType |=
        chunkHeader.getChunkType()
            & (TsFileConstant.TIME_COLUMN_MASK | TsFileConstant.VALUE_COLUMN_MASK);
    ChunkHeader newChunkHeader =
        new ChunkHeader(
            newChunkType,
            chunkHeader.getMeasurementID(),
            newChunkData.capacity(),
            chunkHeader.getDataType(),
            chunkHeader.getCompressionType(),
            chunkHeader.getEncodingType(),
            -1L);
    return new Chunk(
        newChunkHeader,
        newChunkData,
        deleteIntervalList,
        isTimeChunk
            ? timeChunkWriter.getStatistics()
            : isValueChunk ? valueChunkWriter.getStatistics() : chunkWriter.getStatistics(),
        plaintextEncryptParameter);
  }

  private static boolean isEncrypted(EncryptParameter parameter) {
    if (parameter == null) {
      return false;
    }
    if (parameter.isTdePageAead()) {
      return true;
    }
    String type = parameter.getType();
    return type != null
        && !"UNENCRYPTED".equals(type)
        && !"org.apache.tsfile.encrypt.UNENCRYPTED".equals(type);
  }

  private EncryptParameter getRewrittenEncryptParameter(boolean encryptRewrittenChunk) {
    return encryptRewrittenChunk
        ? encryptParam
        : new EncryptParameter("org.apache.tsfile.encrypt.UNENCRYPTED", null);
  }

  private byte[] decryptPageBody(
      ByteBuffer source, PageHeader pageHeader, int pageBodySize, int pageIndex)
      throws IOException {
    IDecryptor decryptor = IDecryptor.getDecryptor(encryptParam);
    PageCryptoContext pageCryptoContext =
        PageCryptoContext.forDecryption(
            encryptParam,
            pageHeader.getUncompressedSize(),
            source.slice().limit(pageBodySize),
            pageIndex,
            chunkHeader.getChunkOrdinal());
    byte[] plaintext;
    if (source.hasArray()) {
      plaintext =
          decryptor.decryptPage(
              source.array(),
              source.arrayOffset() + source.position(),
              pageBodySize,
              pageCryptoContext);
    } else {
      byte[] encryptedPageBody = new byte[pageBodySize];
      ByteBuffer encryptedPage = source.slice();
      encryptedPage.limit(pageBodySize);
      encryptedPage.get(encryptedPageBody);
      plaintext = decryptor.decryptPage(encryptedPageBody, 0, pageBodySize, pageCryptoContext);
    }
    source.position(source.position() + pageBodySize);
    return plaintext;
  }

  public boolean isSinglePageChunk() {
    return (getHeader().getChunkType() & 0x3F) == MetaMarker.ONLY_ONE_PAGE_CHUNK_HEADER;
  }
}
