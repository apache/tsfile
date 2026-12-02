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
package org.apache.tsfile.write.writer;

import org.apache.tsfile.encoding.encoder.Encoder;
import org.apache.tsfile.encoding.encoder.PlainEncoder;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.MetaMarker;
import org.apache.tsfile.file.header.PageHeader;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.file.metadata.statistics.Statistics;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.PublicBAOS;
import org.apache.tsfile.utils.RamUsageEstimator;
import org.apache.tsfile.utils.ReadWriteForEncodingUtils;
import org.apache.tsfile.utils.ReadWriteIOUtils;
import org.apache.tsfile.write.chunk.ChunkWriterImpl;
import org.apache.tsfile.write.chunk.IChunkWriter;
import org.apache.tsfile.write.chunk.TimeChunkWriter;
import org.apache.tsfile.write.chunk.ValueChunkWriter;
import org.apache.tsfile.write.schema.MeasurementSchema;

import org.junit.Test;

import java.io.IOException;
import java.nio.ByteBuffer;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class ValueChunkWriterTest {

  private static class LegacyChunkWriter implements IChunkWriter {
    @Override
    public void writeToFileWriter(TsFileIOWriter tsFileWriter) {}

    @Override
    public void writeToFileWriter(
        TsFileIOWriter tsFileWriter,
        java.util.function.Function<String, String> measurementNameRemapper) {}

    @Override
    public long estimateMaxSeriesMemSize() {
      return 123L;
    }

    @Override
    public long getSerializedChunkSize() {
      return 0;
    }

    @Override
    public void sealCurrentPage() {}

    @Override
    public void clearPageWriter() {}

    @Override
    public boolean checkIsChunkSizeOverThreshold(
        long size, long pointNum, boolean returnTrueIfChunkEmpty) {
      return false;
    }

    @Override
    public boolean isEmpty() {
      return false;
    }

    @Override
    public boolean checkIsUnsealedPageOverThreshold(
        long size, long pointNum, boolean returnTrueIfPageEmpty) {
      return false;
    }
  }

  @Test
  public void testRetainedSizeDefaultSupportsLegacyImplementations() {
    assertEquals(123L, new LegacyChunkWriter().getRetainedSizeInBytes());
  }

  @Test
  public void testRetainedSizeAfterClearingPageWriter() {
    ValueChunkWriter valueChunkWriter =
        new ValueChunkWriter(
            "s1",
            CompressionType.UNCOMPRESSED,
            TSDataType.FLOAT,
            TSEncoding.PLAIN,
            new PlainEncoder(TSDataType.FLOAT, 0));
    valueChunkWriter.clearPageWriter();
    assertTrue(valueChunkWriter.getRetainedSizeInBytes() > 0);

    TimeChunkWriter timeChunkWriter =
        new TimeChunkWriter(
            "s1",
            CompressionType.UNCOMPRESSED,
            TSEncoding.PLAIN,
            new PlainEncoder(TSDataType.INT64, 0));
    timeChunkWriter.clearPageWriter();
    assertTrue(timeChunkWriter.getRetainedSizeInBytes() > 0);

    ChunkWriterImpl chunkWriterImpl =
        new ChunkWriterImpl(new MeasurementSchema("s1", TSDataType.INT32));
    chunkWriterImpl.clearPageWriter();
    assertTrue(chunkWriterImpl.getRetainedSizeInBytes() > 0);
  }

  @Test
  public void testRetainedSizeIncludesStatisticsAndCapacityAfterFlush() throws IOException {
    ValueChunkWriter chunkWriter =
        new ValueChunkWriter(
            "s1",
            CompressionType.UNCOMPRESSED,
            TSDataType.TEXT,
            TSEncoding.PLAIN,
            new PlainEncoder(TSDataType.TEXT, 0));
    byte[] payload = new byte[64 * 1024];
    chunkWriter.write(1, new Binary(payload), false);
    Statistics<?> firstPageStatistics = chunkWriter.getPageWriter().getStatistics();
    chunkWriter.sealCurrentPage();

    long sealedEstimate = chunkWriter.getRetainedSizeInBytes();
    int pageBufferCapacity = chunkWriter.getPageBuffer().getBuf().length;
    assertSame(firstPageStatistics.getFirstValue(), chunkWriter.getStatistics().getFirstValue());
    assertSame(firstPageStatistics.getLastValue(), chunkWriter.getStatistics().getLastValue());
    assertTrue(sealedEstimate >= pageBufferCapacity + payload.length);
    long estimateWithoutFirstPageStatistics =
        RamUsageEstimator.shallowSizeOf(chunkWriter)
            + RamUsageEstimator.shallowSizeOf(chunkWriter.getPageBuffer())
            + RamUsageEstimator.sizeOf(chunkWriter.getPageBuffer().getBuf())
            + chunkWriter.getPageWriter().estimateRetainedMemSize()
            + PageHeader.estimateMaxPageHeaderSizeWithoutStatistics()
            + chunkWriter.getStatistics().getRetainedSizeInBytes();
    assertEquals(
        estimateWithoutFirstPageStatistics + RamUsageEstimator.shallowSizeOf(firstPageStatistics),
        sealedEstimate);

    TsFileIOWriter fileWriter = new TsFileIOWriter(new TestTsFileOutput(), true);
    chunkWriter.writeToFileWriter(fileWriter);

    assertEquals(0, chunkWriter.getPageBuffer().size());
    assertTrue(chunkWriter.estimateMaxSeriesMemSize() < sealedEstimate);
    assertTrue(chunkWriter.estimateMaxSeriesMemSize() < pageBufferCapacity);
    assertTrue(chunkWriter.getRetainedSizeInBytes() >= pageBufferCapacity);
  }

  @Test
  public void testWrite1() {
    Encoder valueEncoder = new PlainEncoder(TSDataType.FLOAT, 0);
    ValueChunkWriter chunkWriter =
        new ValueChunkWriter(
            "s1", CompressionType.UNCOMPRESSED, TSDataType.FLOAT, TSEncoding.PLAIN, valueEncoder);
    for (int time = 1; time <= 20; time++) {
      chunkWriter.write(time, (float) time, time % 4 == 0);
    }
    chunkWriter.sealCurrentPage();
    // page without statistics size: 69 + chunk header size: 8
    assertEquals(77L, chunkWriter.getCurrentChunkSize());

    try {
      TestTsFileOutput testTsFileOutput = new TestTsFileOutput();
      TsFileIOWriter writer = new TsFileIOWriter(testTsFileOutput, true);
      chunkWriter.writeAllPagesOfChunkToTsFile(writer);
      PublicBAOS publicBAOS = testTsFileOutput.publicBAOS;
      ByteBuffer buffer = ByteBuffer.wrap(publicBAOS.getBuf(), 0, publicBAOS.size());
      assertEquals(MetaMarker.ONLY_ONE_PAGE_VALUE_CHUNK_HEADER, ReadWriteIOUtils.readByte(buffer));
      assertEquals("s1", ReadWriteIOUtils.readVarIntString(buffer));
      assertEquals(69, ReadWriteForEncodingUtils.readUnsignedVarInt(buffer));
      assertEquals(TSDataType.FLOAT.serialize(), ReadWriteIOUtils.readByte(buffer));
      assertEquals(CompressionType.UNCOMPRESSED.serialize(), ReadWriteIOUtils.readByte(buffer));
      assertEquals(TSEncoding.PLAIN.serialize(), ReadWriteIOUtils.readByte(buffer));
      assertEquals(69, buffer.remaining());
    } catch (IOException e) {
      e.printStackTrace();
      fail();
    }
  }

  @Test
  public void testWrite2() {
    Encoder valueEncoder = new PlainEncoder(TSDataType.FLOAT, 0);
    ValueChunkWriter chunkWriter =
        new ValueChunkWriter(
            "s1", CompressionType.UNCOMPRESSED, TSDataType.FLOAT, TSEncoding.PLAIN, valueEncoder);
    for (int time = 1; time <= 20; time++) {
      chunkWriter.write(time, (float) time, time % 4 == 0);
    }
    chunkWriter.sealCurrentPage();
    for (int time = 20; time <= 40; time++) {
      chunkWriter.write(time, (float) time, time % 4 == 0);
    }
    chunkWriter.sealCurrentPage();
    // two pages with statistics size: (69 + 41) * 2 + chunk header size: 9
    assertEquals(229L, chunkWriter.getCurrentChunkSize());

    TestTsFileOutput testTsFileOutput = new TestTsFileOutput();
    TsFileIOWriter writer = new TsFileIOWriter(testTsFileOutput, true);
    try {
      chunkWriter.writeAllPagesOfChunkToTsFile(writer);
      PublicBAOS publicBAOS = testTsFileOutput.publicBAOS;
      ByteBuffer buffer = ByteBuffer.wrap(publicBAOS.getBuf(), 0, publicBAOS.size());
      assertEquals(MetaMarker.VALUE_CHUNK_HEADER, ReadWriteIOUtils.readByte(buffer));
      assertEquals("s1", ReadWriteIOUtils.readVarIntString(buffer));
      assertEquals(220, ReadWriteForEncodingUtils.readUnsignedVarInt(buffer));
      assertEquals(TSDataType.FLOAT.serialize(), ReadWriteIOUtils.readByte(buffer));
      assertEquals(CompressionType.UNCOMPRESSED.serialize(), ReadWriteIOUtils.readByte(buffer));
      assertEquals(TSEncoding.PLAIN.serialize(), ReadWriteIOUtils.readByte(buffer));
      assertEquals(220, buffer.remaining());
    } catch (IOException e) {
      e.printStackTrace();
      fail();
    }
  }
}
