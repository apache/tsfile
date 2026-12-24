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
import org.apache.tsfile.file.header.ChunkHeader;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.file.metadata.statistics.Statistics;
import org.apache.tsfile.read.common.Chunk;
import org.apache.tsfile.utils.PublicBAOS;
import org.apache.tsfile.utils.ReadWriteForEncodingUtils;
import org.apache.tsfile.utils.ReadWriteIOUtils;
import org.apache.tsfile.write.chunk.ValueChunkWriter;

import org.junit.Test;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class ValueChunkWriterTest {

  // An explicit page-data byte count excludes page framing and chunk-group headers.
  @Test
  public void testWriterCountsSerializedPageDataBytes() throws IOException {
    TestTsFileOutput output = new TestTsFileOutput();
    try (TsFileIOWriter writer = new TsFileIOWriter(output, true)) {
      writer.startChunkGroup(IDeviceID.Factory.DEFAULT_FACTORY.create("root.sg.d1"));
      PublicBAOS pageBuffer = new PublicBAOS();
      pageBuffer.write(new byte[] {1, 2, 3, 4}, 0, 4);

      writer.writeBytesToStream(pageBuffer, 3);

      assertEquals(3, writer.getWrittenPageDataSize());
      assertTrue(writer.getPos() > pageBuffer.size());
    }
  }

  // A chunk copied through writeChunk is excluded from the flush page-data counter.
  @Test
  public void testWriterDoesNotCountCopiedChunks() throws IOException {
    PublicBAOS pageBuffer = new PublicBAOS();
    ReadWriteForEncodingUtils.writeUnsignedVarInt(4, pageBuffer);
    ReadWriteForEncodingUtils.writeUnsignedVarInt(3, pageBuffer);
    pageBuffer.write(new byte[] {1, 2, 3}, 0, 3);
    Statistics<?> statistics = Statistics.getStatsByType(TSDataType.FLOAT);
    statistics.update(1, 42.0f);
    ChunkHeader chunkHeader =
        new ChunkHeader(
            "s1",
            pageBuffer.size(),
            TSDataType.FLOAT,
            CompressionType.UNCOMPRESSED,
            TSEncoding.PLAIN,
            1);
    Chunk chunk =
        new Chunk(chunkHeader, ByteBuffer.wrap(pageBuffer.toByteArray()), null, statistics);
    TestTsFileOutput output = new TestTsFileOutput();

    try (TsFileIOWriter writer = new TsFileIOWriter(output, true)) {
      writer.startChunkGroup(IDeviceID.Factory.DEFAULT_FACTORY.create("root.sg.d1"));
      writer.writeChunk(chunk);

      assertEquals(0, writer.getWrittenPageDataSize());
    }
  }

  // Resetting after a failed write truncates its bytes and removes them from the page-data count.
  @Test
  public void testWriterResetRestoresPageDataCount() throws IOException {
    TestTsFileOutput output = new TestTsFileOutput();
    try (TsFileIOWriter writer = new TsFileIOWriter(output, true)) {
      writer.mark();
      PublicBAOS pageBuffer = new PublicBAOS();
      pageBuffer.write(new byte[] {1, 2, 3, 4}, 0, 4);
      writer.writeBytesToStream(pageBuffer, 3);

      writer.reset();

      assertEquals(0, writer.getWrittenPageDataSize());
    }
  }

  // A single-page value chunk contributes its compressed page body but not its page header.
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
      ByteBuffer serializedPages =
          ByteBuffer.wrap(
              chunkWriter.getPageBuffer().getBuf(), 0, chunkWriter.getPageBuffer().size());
      ReadWriteForEncodingUtils.readUnsignedVarInt(serializedPages);
      ReadWriteForEncodingUtils.readUnsignedVarInt(serializedPages);
      assertEquals(serializedPages.remaining(), writer.getWrittenPageDataSize());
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

  @Test
  public void testDirectWriteAllPagesCompactsSinglePageStatistics() throws IOException {
    assertArrayEquals(writeChunk(false), writeChunk(true));
  }

  private static byte[] writeChunk(boolean hinted) throws IOException {
    Encoder valueEncoder = new PlainEncoder(TSDataType.FLOAT, 0);
    ValueChunkWriter chunkWriter =
        new ValueChunkWriter(
            "s1", CompressionType.UNCOMPRESSED, TSDataType.FLOAT, TSEncoding.PLAIN, valueEncoder);
    if (hinted) {
      chunkWriter.setExpectedPageCount(2);
    }
    for (int time = 1; time <= 20; time++) {
      chunkWriter.write(time, (float) time, time % 4 == 0);
    }
    chunkWriter.sealCurrentPage();

    TestTsFileOutput output = new TestTsFileOutput();
    TsFileIOWriter writer = new TsFileIOWriter(output, true);
    chunkWriter.writeAllPagesOfChunkToTsFile(writer);
    return Arrays.copyOf(output.publicBAOS.getBuf(), output.publicBAOS.size());
  }
}
