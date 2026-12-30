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

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.constant.TestConstant;
import org.apache.tsfile.encoding.decoder.PlainDecoder;
import org.apache.tsfile.encoding.encoder.PlainEncoder;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.header.ChunkHeader;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.read.common.BatchData;
import org.apache.tsfile.read.common.Chunk;
import org.apache.tsfile.read.reader.chunk.ChunkReader;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.PublicBAOS;
import org.apache.tsfile.utils.ReadWriteForEncodingUtils;
import org.apache.tsfile.write.chunk.ChunkWriterImpl;
import org.apache.tsfile.write.page.PageWriter;
import org.apache.tsfile.write.schema.MeasurementSchema;

import org.junit.Test;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;

public class PageWriterTest {

  @Test
  public void testZstdLevelChangeBetweenPages() throws IOException {
    TSFileConfig config = TSFileDescriptor.getInstance().getConfig();
    int originalLevel = config.getZstdCompressionLevel();
    try {
      config.setZstdCompressionLevel(22);
      MeasurementSchema schema =
          new MeasurementSchema("s", TSDataType.INT32, TSEncoding.PLAIN, CompressionType.ZSTD);
      PageWriter writer = new PageWriter(schema);
      PublicBAOS pages = new PublicBAOS();
      int rowsPerPage = 1024;
      for (int page = 0; page < 2; page++) {
        if (page == 1) {
          config.setZstdCompressionLevel(3);
        }
        for (int i = 0; i < rowsPerPage; i++) {
          writer.write((long) page * rowsPerPage + i, i);
        }
        writer.writePageHeaderAndDataIntoBuff(pages, false, page);
        writer.reset(schema);
      }

      ChunkHeader header =
          new ChunkHeader(
              "s", pages.size(), TSDataType.INT32, CompressionType.ZSTD, TSEncoding.PLAIN, 2);
      try (ChunkReader reader =
          new ChunkReader(new Chunk(header, ByteBuffer.wrap(pages.toByteArray())))) {
        int count = 0;
        while (reader.hasNextSatisfiedPage()) {
          BatchData batch = reader.nextPageData();
          while (batch.hasCurrent()) {
            assertEquals(count, batch.currentTime());
            assertEquals(count % rowsPerPage, batch.getInt());
            count++;
            batch.next();
          }
        }
        assertEquals(2 * rowsPerPage, count);
      }
    } finally {
      config.setZstdCompressionLevel(originalLevel);
    }
  }

  // A non-aligned chunk writer passes its configured value-buffer capacity to the page writer.
  @Test
  public void testChunkWriterPreallocatesEncodedValueBuffer() throws Exception {
    int initialCapacity = 4096;
    ChunkWriterImpl chunkWriter =
        new ChunkWriterImpl(
            new MeasurementSchema("s0", TSDataType.INT32, TSEncoding.RLE),
            null,
            32,
            initialCapacity);
    Field valueOutField = PageWriter.class.getDeclaredField("valueOut");
    valueOutField.setAccessible(true);
    PublicBAOS valueOut = (PublicBAOS) valueOutField.get(chunkWriter.getPageWriter());

    assertEquals(initialCapacity, valueOut.getBuf().length);
  }

  @Test
  public void testWriteInt() {
    PageWriter writer = new PageWriter();
    writer.setTimeEncoder(new PlainEncoder(TSDataType.INT64, 0));
    writer.setValueEncoder(new PlainEncoder(TSDataType.INT32, 0));
    writer.initStatistics(TSDataType.INT32);
    int value = 1;
    int timeCount = 0;
    try {
      writer.write(timeCount++, value);
      assertEquals(9, writer.estimateMaxMemSize());
      ByteBuffer buffer1 = writer.getUncompressedBytes();
      ByteBuffer buffer = ByteBuffer.wrap(buffer1.array());
      writer.reset(new MeasurementSchema("s0", TSDataType.INT32, TSEncoding.RLE));
      assertEquals(0, writer.estimateMaxMemSize());
      int timeSize = ReadWriteForEncodingUtils.readUnsignedVarInt(buffer);
      byte[] timeBytes = new byte[timeSize];
      buffer.get(timeBytes);
      ByteBuffer buffer2 = ByteBuffer.wrap(timeBytes);
      PlainDecoder decoder = new PlainDecoder();
      for (int i = 0; i < timeCount; i++) {
        assertEquals(i, decoder.readLong(buffer2));
      }
      decoder.reset();
      assertEquals(value, decoder.readInt(buffer));
    } catch (IOException e) {
      fail();
    }
  }

  @Test
  public void testWriteLong() {
    PageWriter writer = new PageWriter();
    writer.setTimeEncoder(new PlainEncoder(TSDataType.INT64, 0));
    writer.setValueEncoder(new PlainEncoder(TSDataType.INT64, 0));
    writer.initStatistics(TSDataType.INT64);
    long value = 123142120391L;
    int timeCount = 0;
    try {
      writer.write(timeCount++, value);
      assertEquals(16, writer.estimateMaxMemSize());
      ByteBuffer buffer1 = writer.getUncompressedBytes();
      ByteBuffer buffer = ByteBuffer.wrap(buffer1.array());
      writer.reset(new MeasurementSchema("s0", TSDataType.INT64, TSEncoding.RLE));
      assertEquals(0, writer.estimateMaxMemSize());
      int timeSize = ReadWriteForEncodingUtils.readUnsignedVarInt(buffer);
      byte[] timeBytes = new byte[timeSize];
      buffer.get(timeBytes);
      ByteBuffer buffer2 = ByteBuffer.wrap(timeBytes);
      PlainDecoder decoder = new PlainDecoder();
      for (int i = 0; i < timeCount; i++) {
        assertEquals(i, decoder.readLong(buffer2));
      }
      assertEquals(value, decoder.readLong(buffer));

    } catch (IOException e) {
      fail();
    }
  }

  @Test
  public void testWriteFloat() {
    PageWriter writer = new PageWriter();
    writer.setTimeEncoder(new PlainEncoder(TSDataType.INT64, 0));
    writer.setValueEncoder(new PlainEncoder(TSDataType.FLOAT, 0));
    writer.initStatistics(TSDataType.FLOAT);
    float value = 2.2f;
    int timeCount = 0;
    try {
      writer.write(timeCount++, value);
      assertEquals(12, writer.estimateMaxMemSize());
      ByteBuffer buffer1 = writer.getUncompressedBytes();
      ByteBuffer buffer = ByteBuffer.wrap(buffer1.array());
      writer.reset(new MeasurementSchema("s0", TSDataType.INT64, TSEncoding.RLE));
      assertEquals(0, writer.estimateMaxMemSize());
      int timeSize = ReadWriteForEncodingUtils.readUnsignedVarInt(buffer);
      byte[] timeBytes = new byte[timeSize];
      buffer.get(timeBytes);
      ByteBuffer buffer2 = ByteBuffer.wrap(timeBytes);
      PlainDecoder decoder = new PlainDecoder();
      for (int i = 0; i < timeCount; i++) {
        assertEquals(i, decoder.readLong(buffer2));
      }
      assertEquals(value, decoder.readFloat(buffer), TestConstant.float_min_delta);

    } catch (IOException e) {
      fail();
    }
  }

  @Test
  public void testWriteBoolean() {
    PageWriter writer = new PageWriter();
    writer.setTimeEncoder(new PlainEncoder(TSDataType.INT64, 0));
    writer.setValueEncoder(new PlainEncoder(TSDataType.BOOLEAN, 0));
    writer.initStatistics(TSDataType.BOOLEAN);
    boolean value = false;
    int timeCount = 0;
    try {
      writer.write(timeCount++, value);
      assertEquals(9, writer.estimateMaxMemSize());
      ByteBuffer buffer1 = writer.getUncompressedBytes();
      ByteBuffer buffer = ByteBuffer.wrap(buffer1.array());
      writer.reset(new MeasurementSchema("s0", TSDataType.INT64, TSEncoding.RLE));
      assertEquals(0, writer.estimateMaxMemSize());
      int timeSize = ReadWriteForEncodingUtils.readUnsignedVarInt(buffer);
      byte[] timeBytes = new byte[timeSize];
      buffer.get(timeBytes);
      ByteBuffer buffer2 = ByteBuffer.wrap(timeBytes);
      PlainDecoder decoder = new PlainDecoder();
      for (int i = 0; i < timeCount; i++) {
        assertEquals(i, decoder.readLong(buffer2));
      }
      assertEquals(value, decoder.readBoolean(buffer));
    } catch (IOException e) {
      fail();
    }
  }

  @Test
  public void testWriteBinary() {
    PageWriter writer = new PageWriter();
    writer.setTimeEncoder(new PlainEncoder(TSDataType.INT64, 0));
    writer.setValueEncoder(new PlainEncoder(TSDataType.TEXT, 0));
    writer.initStatistics(TSDataType.TEXT);
    String value = "I have a dream";
    int timeCount = 0;
    try {
      writer.write(timeCount++, new Binary(value, TSFileConfig.STRING_CHARSET));
      assertEquals(23, writer.estimateMaxMemSize());
      ByteBuffer buffer1 = writer.getUncompressedBytes();
      ByteBuffer buffer = ByteBuffer.wrap(buffer1.array());
      writer.reset(new MeasurementSchema("s0", TSDataType.INT64, TSEncoding.RLE));
      assertEquals(0, writer.estimateMaxMemSize());
      int timeSize = ReadWriteForEncodingUtils.readUnsignedVarInt(buffer);
      byte[] timeBytes = new byte[timeSize];
      buffer.get(timeBytes);
      ByteBuffer buffer2 = ByteBuffer.wrap(timeBytes);
      PlainDecoder decoder = new PlainDecoder();
      for (int i = 0; i < timeCount; i++) {
        assertEquals(i, decoder.readLong(buffer2));
      }
      assertEquals(value, decoder.readBinary(buffer).getStringValue(TSFileConfig.STRING_CHARSET));

    } catch (IOException e) {
      fail();
    }
  }

  @Test
  public void testWriteDouble() {
    PageWriter writer = new PageWriter();
    writer.setTimeEncoder(new PlainEncoder(TSDataType.INT64, 0));
    writer.setValueEncoder(new PlainEncoder(TSDataType.DOUBLE, 0));
    writer.initStatistics(TSDataType.DOUBLE);
    double value = 1d;
    int timeCount = 0;
    try {
      writer.write(timeCount++, value);
      assertEquals(16, writer.estimateMaxMemSize());
      ByteBuffer buffer1 = writer.getUncompressedBytes();
      ByteBuffer buffer = ByteBuffer.wrap(buffer1.array());
      writer.reset(new MeasurementSchema("s0", TSDataType.INT64, TSEncoding.RLE));
      assertEquals(0, writer.estimateMaxMemSize());
      int timeSize = ReadWriteForEncodingUtils.readUnsignedVarInt(buffer);
      byte[] timeBytes = new byte[timeSize];
      buffer.get(timeBytes);
      ByteBuffer buffer2 = ByteBuffer.wrap(timeBytes);
      PlainDecoder decoder = new PlainDecoder();
      for (int i = 0; i < timeCount; i++) {
        assertEquals(i, decoder.readLong(buffer2));
      }
      assertEquals(value, decoder.readDouble(buffer), 0);

    } catch (IOException e) {
      fail();
    }
  }
}
