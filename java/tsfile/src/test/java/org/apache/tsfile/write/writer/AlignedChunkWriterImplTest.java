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
import org.apache.tsfile.encoding.decoder.Decoder;
import org.apache.tsfile.encoding.encoder.Encoder;
import org.apache.tsfile.encoding.encoder.PlainEncoder;
import org.apache.tsfile.encrypt.EncryptUtils;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.exception.write.PageException;
import org.apache.tsfile.file.MetaMarker;
import org.apache.tsfile.file.header.PageHeader;
import org.apache.tsfile.file.metadata.ChunkMetadata;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.file.metadata.statistics.IntegerStatistics;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.common.block.TsBlockBuilder;
import org.apache.tsfile.read.common.block.column.TimeColumn;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.PublicBAOS;
import org.apache.tsfile.utils.ReadWriteForEncodingUtils;
import org.apache.tsfile.utils.ReadWriteIOUtils;
import org.apache.tsfile.write.chunk.AlignedChunkWriterImpl;
import org.apache.tsfile.write.chunk.ValueChunkWriter;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.apache.tsfile.write.writer.tsmiterator.TSMIterator;

import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class AlignedChunkWriterImplTest {

  @Test
  public void timeHeaderMatchesTheActualEncoderInBothRewriteConstructors() throws IOException {
    TSFileConfig config = TSFileDescriptor.getInstance().getConfig();
    String original = config.getTimeEncoder();
    try {
      for (TSEncoding actual : new TSEncoding[] {TSEncoding.TS_2DIFF, TSEncoding.PLAIN}) {
        config.setTimeEncoder(actual.name());
        TSEncoding other = actual == TSEncoding.PLAIN ? TSEncoding.TS_2DIFF : TSEncoding.PLAIN;
        MeasurementSchema schema =
            new MeasurementSchema("", TSDataType.INT64, other, CompressionType.UNCOMPRESSED);
        for (boolean explicitEncryption : new boolean[] {false, true}) {
          AlignedChunkWriterImpl chunks =
              explicitEncryption
                  ? new AlignedChunkWriterImpl(
                      schema, Collections.emptyList(), EncryptUtils.getEncryptParameter())
                  : new AlignedChunkWriterImpl(schema, Collections.emptyList());
          for (int i = 0; i < 1000; i++) {
            chunks.write(1_700_000_000_000L + i * 17L);
          }
          chunks.sealCurrentPage();
          TestTsFileOutput output = new TestTsFileOutput();
          TsFileIOWriter writer = new TsFileIOWriter(output, true);
          chunks.writeToFileWriter(writer);
          ByteBuffer data =
              ByteBuffer.wrap(output.publicBAOS.getBuf(), 0, output.publicBAOS.size());
          assertEquals(MetaMarker.ONLY_ONE_PAGE_TIME_CHUNK_HEADER, data.get());
          assertEquals("", ReadWriteIOUtils.readVarIntString(data));
          ReadWriteForEncodingUtils.readUnsignedVarInt(data);
          assertEquals(TSDataType.VECTOR.serialize(), data.get());
          assertEquals(CompressionType.UNCOMPRESSED.serialize(), data.get());
          TSEncoding header = TSEncoding.deserialize(data.get());
          assertEquals(actual, header);
          int uncompressed = ReadWriteForEncodingUtils.readUnsignedVarInt(data);
          assertEquals(uncompressed, ReadWriteForEncodingUtils.readUnsignedVarInt(data));
          assertEquals(uncompressed, data.remaining());
          Decoder decoder = Decoder.getDecoderByType(header, TSDataType.INT64);
          for (int i = 0; i < 1000; i++) {
            assertTrue(decoder.hasNext(data));
            assertEquals(1_700_000_000_000L + i * 17L, decoder.readLong(data));
          }
          assertFalse(decoder.hasNext(data));
        }
      }
    } finally {
      config.setTimeEncoder(original);
    }
  }

  // A configured value-buffer capacity must reach the aligned column encoder before its first
  // write.
  @Test
  public void testValuePageBufferInitialCapacity() {
    int initialCapacity = 4096;
    Encoder encoder =
        new PlainEncoder(TSDataType.FLOAT, 0) {
          @Override
          public void encode(float value, ByteArrayOutputStream out) {
            assertEquals(initialCapacity, ((PublicBAOS) out).getBuf().length);
            super.encode(value, out);
          }
        };
    MeasurementSchema schema =
        new MeasurementSchema(
            "s1", TSDataType.FLOAT, TSEncoding.PLAIN, CompressionType.UNCOMPRESSED) {
          @Override
          public Encoder getValueEncoder() {
            return encoder;
          }
        };
    AlignedChunkWriterImpl chunkWriter =
        new AlignedChunkWriterImpl(Arrays.asList(schema), null, initialCapacity);

    chunkWriter.write(1L, 42.0f, false, 0);
  }

  // A sparse aligned column uses its own output-buffer capacity instead of reserving the dense
  // column's full page buffer.
  @Test
  public void testPerColumnValuePageBufferInitialCapacities() {
    int[] observedCapacities = new int[] {-1, -1};
    MeasurementSchema first =
        new MeasurementSchema("s1", TSDataType.INT32) {
          @Override
          public Encoder getValueEncoder(int initialValueCount) {
            return new PlainEncoder(TSDataType.INT32, initialValueCount) {
              @Override
              public void encode(int value, ByteArrayOutputStream out) {
                observedCapacities[0] = ((PublicBAOS) out).getBuf().length;
                super.encode(value, out);
              }
            };
          }
        };
    MeasurementSchema second =
        new MeasurementSchema("s2", TSDataType.INT32) {
          @Override
          public Encoder getValueEncoder(int initialValueCount) {
            return new PlainEncoder(TSDataType.INT32, initialValueCount) {
              @Override
              public void encode(int value, ByteArrayOutputStream out) {
                observedCapacities[1] = ((PublicBAOS) out).getBuf().length;
                super.encode(value, out);
              }
            };
          }
        };
    AlignedChunkWriterImpl chunkWriter =
        new AlignedChunkWriterImpl(
            Arrays.asList(first, second), null, new int[] {256, 0}, new int[] {2, 0});

    chunkWriter.write(1L, 42, false, 0);
    chunkWriter.write(1L, 43, false, 1);

    assertEquals(256, observedCapacities[0]);
    assertEquals(32, observedCapacities[1]);
  }

  // Each aligned value column receives its own expected page cardinality.
  @Test
  public void testPerColumnEncoderInitialValueCounts() {
    int[] receivedCounts = new int[] {-1, -1};
    MeasurementSchema first =
        new MeasurementSchema("s1", TSDataType.INT32) {
          @Override
          public Encoder getValueEncoder(int initialValueCount) {
            receivedCounts[0] = initialValueCount;
            return super.getValueEncoder(initialValueCount);
          }
        };
    MeasurementSchema second =
        new MeasurementSchema("s2", TSDataType.INT64) {
          @Override
          public Encoder getValueEncoder(int initialValueCount) {
            receivedCounts[1] = initialValueCount;
            return super.getValueEncoder(initialValueCount);
          }
        };

    new AlignedChunkWriterImpl(Arrays.asList(first, second), null, 0, new int[] {2, 5});

    assertEquals(2, receivedCounts[0]);
    assertEquals(5, receivedCounts[1]);
  }

  // The per-column count array must have one entry for each schema.
  @Test(expected = IllegalArgumentException.class)
  public void testPerColumnEncoderInitialValueCountSizeMustMatchSchemaCount() {
    new AlignedChunkWriterImpl(
        Arrays.asList(new MeasurementSchema("s1", TSDataType.INT32)), null, 0, new int[0]);
  }

  // Values written at times 30, 20, then 10 keep 30/10 as first/last despite descending timestamps.
  @Test
  public void testFirstAndLastValuesIgnoreTimestampAcrossPages() {
    MeasurementSchema schema = new MeasurementSchema("s1", TSDataType.INT32);
    AlignedChunkWriterImpl chunkWriter = new AlignedChunkWriterImpl(Arrays.asList(schema), true);
    ValueChunkWriter valueChunkWriter = chunkWriter.getValueChunkWriterByIndex(0);

    valueChunkWriter.write(30L, 30, false);
    valueChunkWriter.write(20L, 20, false);
    valueChunkWriter.writePageToPageBuffer();
    valueChunkWriter.write(10L, 10, false);
    valueChunkWriter.writePageToPageBuffer();

    assertEquals(30, valueChunkWriter.getStatistics().getFirstValue());
    assertEquals(10, valueChunkWriter.getStatistics().getLastValue());
    assertEquals(10, valueChunkWriter.getStatistics().getStartTime());
    assertEquals(30, valueChunkWriter.getStatistics().getEndTime());
  }

  // Without write-order statistics, pages at times 20 then 10 still select first/last by time.
  @Test
  public void testFirstAndLastValuesUseTimestampByDefault() {
    MeasurementSchema schema = new MeasurementSchema("s1", TSDataType.INT32);
    AlignedChunkWriterImpl chunkWriter = new AlignedChunkWriterImpl(Arrays.asList(schema));
    ValueChunkWriter valueChunkWriter = chunkWriter.getValueChunkWriterByIndex(0);

    valueChunkWriter.write(20L, 20, false);
    valueChunkWriter.writePageToPageBuffer();
    valueChunkWriter.write(10L, 10, false);
    valueChunkWriter.writePageToPageBuffer();

    assertEquals(10, valueChunkWriter.getStatistics().getFirstValue());
    assertEquals(20, valueChunkWriter.getStatistics().getLastValue());
    assertEquals(10, valueChunkWriter.getStatistics().getStartTime());
    assertEquals(20, valueChunkWriter.getStatistics().getEndTime());
  }

  // Value statistics omit null rows, so their write-order endpoints are the first and last
  // non-null values, including when null-only pages occur at either edge.
  @Test
  public void testWriteOrderStatisticsSkipNullRowsAtPageBoundaries() {
    MeasurementSchema schema = new MeasurementSchema("s1", TSDataType.STRING);
    AlignedChunkWriterImpl chunkWriter = new AlignedChunkWriterImpl(Arrays.asList(schema), true);
    ValueChunkWriter valueChunkWriter = chunkWriter.getValueChunkWriterByIndex(0);

    chunkWriter.write(10L, (Binary) null, true);
    chunkWriter.write(10L);
    chunkWriter.write(20L, (Binary) null, true);
    chunkWriter.write(20L);
    chunkWriter.sealCurrentPage();

    Binary first = new Binary(new byte[] {'b'});
    chunkWriter.write(30L, first, false);
    chunkWriter.write(30L);
    chunkWriter.sealCurrentPage();

    Binary last = new Binary(new byte[] {'c'});
    chunkWriter.write(40L, last, false);
    chunkWriter.write(40L);
    chunkWriter.write(50L, (Binary) null, true);
    chunkWriter.write(50L);
    chunkWriter.sealCurrentPage();

    assertEquals(2, valueChunkWriter.getStatistics().getCount());
    assertEquals(first, valueChunkWriter.getStatistics().getFirstValue());
    assertEquals(last, valueChunkWriter.getStatistics().getLastValue());
  }

  // Raw pages with an earlier timestamp range must retain the first copied page's first value and
  // the last copied page's last value when write-order statistics are enabled.
  @Test
  public void testRawPageCopyPreservesWriteOrderFirstAndLast() throws PageException {
    MeasurementSchema schema = new MeasurementSchema("s1", TSDataType.INT32);
    AlignedChunkWriterImpl chunkWriter = new AlignedChunkWriterImpl(Arrays.asList(schema), true);

    IntegerStatistics firstPageStatistics = new IntegerStatistics();
    firstPageStatistics.update(20, 20);
    firstPageStatistics.update(10, 10);
    IntegerStatistics lastPageStatistics = new IntegerStatistics();
    lastPageStatistics.update(1, 1);
    lastPageStatistics.update(3, 3);

    chunkWriter.writePageHeaderAndDataIntoValueBuff(
        ByteBuffer.wrap(new byte[] {1}), new PageHeader(1, 1, firstPageStatistics), 0);
    chunkWriter.writePageHeaderAndDataIntoValueBuff(
        ByteBuffer.wrap(new byte[] {2}), new PageHeader(1, 1, lastPageStatistics), 0);

    IntegerStatistics chunkStatistics =
        (IntegerStatistics) chunkWriter.getValueChunkWriterByIndex(0).getStatistics();
    assertEquals(Integer.valueOf(20), chunkStatistics.getFirstValue());
    assertEquals(Integer.valueOf(3), chunkStatistics.getLastValue());
    assertEquals(1, chunkStatistics.getStartTime());
    assertEquals(20, chunkStatistics.getEndTime());
  }

  // Series statistics take first/last from chunks in append order, even when chunk time ranges are
  // not ordered.
  @Test
  public void testTimeseriesMetadataPreservesWriteOrderFirstAndLast() throws IOException {
    IntegerStatistics firstChunkStatistics = new IntegerStatistics();
    firstChunkStatistics.update(20, 20);
    firstChunkStatistics.update(10, 10);
    IntegerStatistics secondChunkStatistics = new IntegerStatistics();
    secondChunkStatistics.update(1, 1);
    secondChunkStatistics.update(3, 3);

    ChunkMetadata firstChunk =
        new ChunkMetadata(
            "s1",
            TSDataType.INT32,
            TSEncoding.PLAIN,
            CompressionType.UNCOMPRESSED,
            0,
            firstChunkStatistics);
    ChunkMetadata secondChunk =
        new ChunkMetadata(
            "s1",
            TSDataType.INT32,
            TSEncoding.PLAIN,
            CompressionType.UNCOMPRESSED,
            1,
            secondChunkStatistics);

    IntegerStatistics seriesStatistics =
        (IntegerStatistics)
            TSMIterator.constructOneTimeseriesMetadata("s1", Arrays.asList(firstChunk, secondChunk))
                .getStatistics();
    assertEquals(Integer.valueOf(20), seriesStatistics.getFirstValue());
    assertEquals(Integer.valueOf(3), seriesStatistics.getLastValue());
  }

  @Test
  public void testBatchWrite() {
    AlignedChunkWriterImpl chunkWriter =
        new AlignedChunkWriterImpl(new VectorMeasurementSchemaStub());
    TsBlockBuilder builder =
        new TsBlockBuilder(Arrays.asList(TSDataType.FLOAT, TSDataType.INT32, TSDataType.DOUBLE));
    for (int time = 1; time <= 20; time++) {
      builder.getTimeColumnBuilder().writeLong(time);
      builder.getValueColumnBuilders()[0].writeFloat(time);
      builder.getValueColumnBuilders()[1].writeInt(time);
      builder.getValueColumnBuilders()[2].writeDouble(time);
      builder.declarePosition();
    }
    TsBlock tsBlock = builder.build();

    chunkWriter.write(
        (TimeColumn) tsBlock.getTimeColumn(),
        tsBlock.getValueColumns(),
        tsBlock.getPositionCount());
    chunkWriter.sealCurrentPage();

    assertEquals(485, chunkWriter.getSerializedChunkSize());
  }

  @Test
  public void testWrite1() {
    VectorMeasurementSchemaStub measurementSchema = new VectorMeasurementSchemaStub();
    AlignedChunkWriterImpl chunkWriter = new AlignedChunkWriterImpl(measurementSchema);

    for (int time = 1; time <= 20; time++) {
      chunkWriter.write(time, (float) time, false);
      chunkWriter.write(time, time, false);
      chunkWriter.write(time, (double) time, false);
      chunkWriter.write(time);
    }

    chunkWriter.sealCurrentPage();
    // time chunk: 7(ChunkHeader Size) + 4(PageHeader Size: uncompressedSize + compressedSize) +
    // 160(dataSize);
    // value chunk 1: 8(ChunkHeader Size) + 2(PageHeader Size: uncompressedSize + compressedSize) +
    // 4(bitmap length) + 3(bitmap data) + 80(data size);
    // value chunk 2: 8 + 2 + 4 + 3 + 20;
    // value chunk 3: 9 + 4 + 4 + 3 + 20 * 8;
    assertEquals(485, chunkWriter.getSerializedChunkSize());

    try {
      TestTsFileOutput testTsFileOutput = new TestTsFileOutput();
      TsFileIOWriter writer = new TsFileIOWriter(testTsFileOutput, true);
      chunkWriter.writeToFileWriter(writer);
      PublicBAOS publicBAOS = testTsFileOutput.publicBAOS;
      ByteBuffer buffer = ByteBuffer.wrap(publicBAOS.getBuf(), 0, publicBAOS.size());
      // time chunk
      assertEquals(MetaMarker.ONLY_ONE_PAGE_TIME_CHUNK_HEADER, ReadWriteIOUtils.readByte(buffer));
      assertEquals("", ReadWriteIOUtils.readVarIntString(buffer));
      assertEquals(164, ReadWriteForEncodingUtils.readUnsignedVarInt(buffer));
      assertEquals(TSDataType.VECTOR.serialize(), ReadWriteIOUtils.readByte(buffer));
      assertEquals(CompressionType.UNCOMPRESSED.serialize(), ReadWriteIOUtils.readByte(buffer));
      assertEquals(TSEncoding.PLAIN.serialize(), ReadWriteIOUtils.readByte(buffer));
      buffer.position(buffer.position() + 164);

      // value chunk 1
      assertEquals(MetaMarker.ONLY_ONE_PAGE_VALUE_CHUNK_HEADER, ReadWriteIOUtils.readByte(buffer));
      assertEquals("s1", ReadWriteIOUtils.readVarIntString(buffer));
      assertEquals(89, ReadWriteForEncodingUtils.readUnsignedVarInt(buffer));
      assertEquals(TSDataType.FLOAT.serialize(), ReadWriteIOUtils.readByte(buffer));
      assertEquals(CompressionType.UNCOMPRESSED.serialize(), ReadWriteIOUtils.readByte(buffer));
      assertEquals(TSEncoding.PLAIN.serialize(), ReadWriteIOUtils.readByte(buffer));
      buffer.position(buffer.position() + 89);

      // value chunk 2
      assertEquals(MetaMarker.ONLY_ONE_PAGE_VALUE_CHUNK_HEADER, ReadWriteIOUtils.readByte(buffer));
      assertEquals("s2", ReadWriteIOUtils.readVarIntString(buffer));
      assertEquals(29, ReadWriteForEncodingUtils.readUnsignedVarInt(buffer));
      assertEquals(TSDataType.INT32.serialize(), ReadWriteIOUtils.readByte(buffer));
      assertEquals(CompressionType.UNCOMPRESSED.serialize(), ReadWriteIOUtils.readByte(buffer));
      assertEquals(TSEncoding.PLAIN.serialize(), ReadWriteIOUtils.readByte(buffer));
      buffer.position(buffer.position() + 29);

      // value chunk 2
      assertEquals(MetaMarker.ONLY_ONE_PAGE_VALUE_CHUNK_HEADER, ReadWriteIOUtils.readByte(buffer));
      assertEquals("s3", ReadWriteIOUtils.readVarIntString(buffer));
      assertEquals(171, ReadWriteForEncodingUtils.readUnsignedVarInt(buffer));
      assertEquals(TSDataType.DOUBLE.serialize(), ReadWriteIOUtils.readByte(buffer));
      assertEquals(CompressionType.UNCOMPRESSED.serialize(), ReadWriteIOUtils.readByte(buffer));
      assertEquals(TSEncoding.PLAIN.serialize(), ReadWriteIOUtils.readByte(buffer));
      assertEquals(171, buffer.remaining());
    } catch (IOException e) {
      e.printStackTrace();
      fail();
    }
  }

  // Two-page aligned chunks include the extended time statistics in the chunk and page sizes.
  @Test
  public void testWrite2() {
    VectorMeasurementSchemaStub measurementSchema = new VectorMeasurementSchemaStub();
    AlignedChunkWriterImpl chunkWriter = new AlignedChunkWriterImpl(measurementSchema);

    for (int time = 1; time <= 20; time++) {
      chunkWriter.write(time, (float) time, false);
      chunkWriter.write(time, time, false);
      chunkWriter.write(time, (double) time, false);
      chunkWriter.write(time);
    }
    chunkWriter.sealCurrentPage();
    for (int time = 21; time <= 40; time++) {
      chunkWriter.write(time, (float) time, false);
      chunkWriter.write(time, time, false);
      chunkWriter.write(time, (double) time, false);
      chunkWriter.write(time);
    }
    chunkWriter.sealCurrentPage();

    // time chunk: 7 + (4 + 38 + 160) * 2
    // value chunk 1: 9 + (2 + 41 + 4 + 3 + 80) * 2
    // value chunk 2: 9 + (2 + 41 + 4 + 3 + 20) * 2
    // value chunk 3: 9 + (4 + 57 + 4 + 3 + 160) * 2
    assertEquals(1294, chunkWriter.getSerializedChunkSize());

    try {
      TestTsFileOutput testTsFileOutput = new TestTsFileOutput();
      TsFileIOWriter writer = new TsFileIOWriter(testTsFileOutput, true);
      chunkWriter.writeToFileWriter(writer);
      PublicBAOS publicBAOS = testTsFileOutput.publicBAOS;
      ByteBuffer buffer = ByteBuffer.wrap(publicBAOS.getBuf(), 0, publicBAOS.size());
      // time chunk
      assertEquals(MetaMarker.TIME_CHUNK_HEADER, ReadWriteIOUtils.readByte(buffer));
      assertEquals("", ReadWriteIOUtils.readVarIntString(buffer));
      assertEquals(404, ReadWriteForEncodingUtils.readUnsignedVarInt(buffer));
      assertEquals(TSDataType.VECTOR.serialize(), ReadWriteIOUtils.readByte(buffer));
      assertEquals(CompressionType.UNCOMPRESSED.serialize(), ReadWriteIOUtils.readByte(buffer));
      assertEquals(TSEncoding.PLAIN.serialize(), ReadWriteIOUtils.readByte(buffer));
      buffer.position(buffer.position() + 404);

      // value chunk 1
      assertEquals(MetaMarker.VALUE_CHUNK_HEADER, ReadWriteIOUtils.readByte(buffer));
      assertEquals("s1", ReadWriteIOUtils.readVarIntString(buffer));
      assertEquals(260, ReadWriteForEncodingUtils.readUnsignedVarInt(buffer));
      assertEquals(TSDataType.FLOAT.serialize(), ReadWriteIOUtils.readByte(buffer));
      assertEquals(CompressionType.UNCOMPRESSED.serialize(), ReadWriteIOUtils.readByte(buffer));
      assertEquals(TSEncoding.PLAIN.serialize(), ReadWriteIOUtils.readByte(buffer));
      buffer.position(buffer.position() + 260);

      // value chunk 2
      assertEquals(MetaMarker.VALUE_CHUNK_HEADER, ReadWriteIOUtils.readByte(buffer));
      assertEquals("s2", ReadWriteIOUtils.readVarIntString(buffer));
      assertEquals(140, ReadWriteForEncodingUtils.readUnsignedVarInt(buffer));
      assertEquals(TSDataType.INT32.serialize(), ReadWriteIOUtils.readByte(buffer));
      assertEquals(CompressionType.UNCOMPRESSED.serialize(), ReadWriteIOUtils.readByte(buffer));
      assertEquals(TSEncoding.PLAIN.serialize(), ReadWriteIOUtils.readByte(buffer));
      buffer.position(buffer.position() + 140);

      // value chunk 2
      assertEquals(MetaMarker.VALUE_CHUNK_HEADER, ReadWriteIOUtils.readByte(buffer));
      assertEquals("s3", ReadWriteIOUtils.readVarIntString(buffer));
      assertEquals(456, ReadWriteForEncodingUtils.readUnsignedVarInt(buffer));
      assertEquals(TSDataType.DOUBLE.serialize(), ReadWriteIOUtils.readByte(buffer));
      assertEquals(CompressionType.UNCOMPRESSED.serialize(), ReadWriteIOUtils.readByte(buffer));
      assertEquals(TSEncoding.PLAIN.serialize(), ReadWriteIOUtils.readByte(buffer));
      assertEquals(456, buffer.remaining());

    } catch (IOException e) {
      e.printStackTrace();
      fail();
    }
  }
}
