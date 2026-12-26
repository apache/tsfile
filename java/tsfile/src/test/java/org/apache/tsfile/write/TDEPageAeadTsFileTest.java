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
package org.apache.tsfile.write;

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.constant.TestConstant;
import org.apache.tsfile.encoding.encoder.PlainEncoder;
import org.apache.tsfile.encrypt.EncryptParameter;
import org.apache.tsfile.encrypt.EncryptionProviderRegistry;
import org.apache.tsfile.encrypt.IDecryptor;
import org.apache.tsfile.encrypt.IEncrypt;
import org.apache.tsfile.encrypt.IEncryptor;
import org.apache.tsfile.encrypt.TestAeadEncryptionProvider;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.exception.encrypt.EncryptException;
import org.apache.tsfile.exception.write.PageException;
import org.apache.tsfile.file.MetaMarker;
import org.apache.tsfile.file.header.ChunkHeader;
import org.apache.tsfile.file.header.PageHeader;
import org.apache.tsfile.file.metadata.ChunkMetadata;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.EncryptionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.read.TimeValuePair;
import org.apache.tsfile.read.TsFileReader;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.common.BatchData;
import org.apache.tsfile.read.common.Chunk;
import org.apache.tsfile.read.common.Path;
import org.apache.tsfile.read.common.RowRecord;
import org.apache.tsfile.read.expression.QueryExpression;
import org.apache.tsfile.read.query.dataset.QueryDataSet;
import org.apache.tsfile.read.reader.BufferedTsFileInput;
import org.apache.tsfile.read.reader.IPageReader;
import org.apache.tsfile.read.reader.IPointReader;
import org.apache.tsfile.read.reader.TsFileLastReader;
import org.apache.tsfile.read.reader.chunk.AlignedChunkReader;
import org.apache.tsfile.read.reader.chunk.ChunkReader;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.apache.tsfile.write.chunk.AlignedChunkWriterImpl;
import org.apache.tsfile.write.chunk.ChunkWriterImpl;
import org.apache.tsfile.write.chunk.TimeChunkWriter;
import org.apache.tsfile.write.chunk.ValueChunkWriter;
import org.apache.tsfile.write.page.PageBodyEncoder;
import org.apache.tsfile.write.record.TSRecord;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.record.datapoint.LongDataPoint;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.apache.tsfile.write.schema.VectorMeasurementSchema;
import org.apache.tsfile.write.writer.ForceAppendTsFileWriter;
import org.apache.tsfile.write.writer.LocalTsFileOutput;
import org.apache.tsfile.write.writer.RestorableTsFileIOWriter;
import org.apache.tsfile.write.writer.TsFileIOWriter;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

public class TDEPageAeadTsFileTest {

  private final File file =
      new File(TestConstant.BASE_OUTPUT_PATH + File.separator + "tde-page-aead.tsfile");

  @BeforeClass
  public static void setUpEncryptionProvider() {
    EncryptionProviderRegistry.registerProvider(TestAeadEncryptionProvider.INSTANCE);
  }

  @AfterClass
  public static void tearDownEncryptionProvider() {
    EncryptionProviderRegistry.unregisterProvider(TestAeadEncryptionProvider.PROVIDER_ID);
  }

  @Before
  public void setUp() {
    if (!file.getParentFile().exists()) {
      assertTrue(file.getParentFile().mkdirs());
    }
  }

  @After
  public void tearDown() {
    if (file.exists()) {
      assertTrue(file.delete());
    }
  }

  @Test
  public void testRawPageCopyIsRejectedBeforeChangingBuffers() throws Exception {
    try (EncryptParameter parameter =
        TestAeadEncryptionProvider.createParameter(
            new byte[16], new byte[EncryptParameter.FILE_CRYPTO_ID_LENGTH])) {
      MeasurementSchema schema = new MeasurementSchema("s1", TSDataType.INT64, TSEncoding.PLAIN);
      ChunkWriterImpl scalar = new ChunkWriterImpl(schema, parameter);
      TimeChunkWriter time =
          new TimeChunkWriter(
              "",
              CompressionType.UNCOMPRESSED,
              TSEncoding.PLAIN,
              new PlainEncoder(TSDataType.INT64, 0),
              parameter);
      ValueChunkWriter value =
          new ValueChunkWriter(
              "s1",
              CompressionType.UNCOMPRESSED,
              TSDataType.INT64,
              TSEncoding.PLAIN,
              new PlainEncoder(TSDataType.INT64, 0),
              parameter);
      AlignedChunkWriterImpl aligned = new AlignedChunkWriterImpl(Arrays.asList(schema), parameter);
      ByteBuffer data = ByteBuffer.wrap(new byte[] {1, 2, 3});
      PageHeader header = new PageHeader(3, 3, null);
      assertThrows(
          EncryptException.class, () -> scalar.writePageHeaderAndDataIntoBuff(data, header));
      assertThrows(EncryptException.class, () -> time.writePageHeaderAndDataIntoBuff(data, header));
      assertThrows(
          EncryptException.class, () -> value.writePageHeaderAndDataIntoBuff(data, header));
      assertThrows(
          EncryptException.class, () -> aligned.writePageHeaderAndDataIntoTimeBuff(data, header));
      assertThrows(
          EncryptException.class,
          () -> aligned.writePageHeaderAndDataIntoValueBuff(data, header, 0));
      assertEquals(0, data.position());
    }
  }

  @Test
  public void testWritePlaintextPageToTdeTarget() throws Exception {
    MeasurementSchema schema = new MeasurementSchema("s1", TSDataType.INT64, TSEncoding.PLAIN);
    Pair<PageHeader, ByteBuffer> sourcePage = createCompressedPlaintextPage(schema);

    try (EncryptParameter parameter =
            TestAeadEncryptionProvider.createParameter(
                new byte[16], new byte[EncryptParameter.FILE_CRYPTO_ID_LENGTH]);
        TsFileIOWriter writer = new TsFileIOWriter(file, parameter)) {
      writer.startChunkGroup(
          org.apache.tsfile.file.metadata.IDeviceID.Factory.DEFAULT_FACTORY.create("d1"));
      ChunkWriterImpl targetWriter = new ChunkWriterImpl(schema, parameter);
      targetWriter.writePlaintextPageHeaderAndDataIntoBuff(sourcePage.right, sourcePage.left);
      targetWriter.writeToFileWriter(writer);
      writer.endChunkGroup();
      writer.endFile();
    }

    try (TsFileSequenceReader reader = new TsFileSequenceReader(file.getPath())) {
      assertTrue(reader.hasFileEncryptionHeader());
      assertTrue(reader.getTsFileProperties().isEmpty());
    }
    try (TsFileReader reader = new TsFileReader(new TsFileSequenceReader(file.getPath()))) {
      QueryDataSet data =
          reader.query(QueryExpression.create(Arrays.asList(new Path("d1", "s1", true)), null));
      assertEquals(42L, data.next().getFields().get(0).getLongV());
      assertFalse(data.hasNext());
    }
  }

  // Written by the pre-retirement TsFileIOWriter at 9bfc319a with the test LegacyEncryptor
  // below. Keep the serialized input independent of the current writer.
  private static final String LEGACY_FILE =
      "VHNGaWxlBAABBGQxBQRzMRkCBwAhF8UuD/6D+hV5beP+zJBvD3zmNg//g9hhAgAEczECCAEAAAAA"
          + "AAAAAQAAAAAAAAABAAAAAAAAAAsAAAAAAAAACwAAAAAAAAALAAAAAAAAAAtAJgAAAAAAAAAAAAAA"
          + "AAAMAQRzMQAAAAAAAAAuAAAAAAAAAHUDAQRkMQEBBGQxAAAAAAAAAHUAAAAAAAAAigEAAAAAAAAA"
          + "AC0fBAAAAAAAAAAAAAAAAAABAAEAAAgAAAAAAAAAAAAAAoACBQYYZW5jcnlwdExldmVsAjIUZW5j"
          + "cnlwdEtleXYtMTE4LDgzLDEwNCwtOTgsLTMyLC05NSw3MSwtMTksOSwtMTAyLC00OCwtMTQsLTk0"
          + "LC01Miw1OCw3MxZlbmNyeXB0VHlwZXpvcmcuYXBhY2hlLnRzZmlsZS53cml0ZS5UREVQYWdlQWVh"
          + "ZFRzRmlsZVRlc3QkTGVnYWN5RW5jcnlwdG9yAAAA51RzRmlsZQ==";
  private static final String LEGACY_ALIGNED_FILE =
      "VHNGaWxlBAABBGQxhQRkMRQGBwQYEvU2Dv+hp5WHbGP9w5D/DnzmN0UEczEZAgcEHReFNg//glhq"
          + "h2zBgjyR/4585jYP/4PYQAKABGQxBggBAAAAAAAAAAEAAAAAAAAAAQAAAAAAAAAMQARzMQIIAQAA"
          + "AAAAAAABAAAAAAAAAAEAAAAAAAAAKgAAAAAAAAAqAAAAAAAAACoAAAAAAAAAKkBFAAAAAAAAAAAA"
          + "AAAAACgBAAAAAAAAAABKAAAAAAAAALADAQRkMQEBBGQxAAAAAAAAALAAAAAAAAAAwwEAAAAAAAAA"
          + "AEkfRAAAAAAAAAAAAAAEAAABQAEAAAgAAAAAAAQEAAAAAoACBQYYZW5jcnlwdExldmVsAjIUZW5j"
          + "cnlwdEtleXYtMTE4LDgzLDEwNCwtOTgsLTMyLC05NSw3MSwtMTksOSwtMTAyLC00OCwtMTQsLTk0"
          + "LC01Miw1OCw3MxZlbmNyeXB0VHlwZXpvcmcuYXBhY2hlLnRzZmlsZS53cml0ZS5UREVQYWdlQWVh"
          + "ZFRzRmlsZVRlc3QkTGVnYWN5RW5jcnlwdG9yAAAA51RzRmlsZQ==";

  private static EncryptParameter legacyParameter() {
    return new EncryptParameter(
        LegacyEncryptor.class.getName(), "legacy-key-123456".getBytes(StandardCharsets.UTF_8));
  }

  @Test
  public void testLegacyWriteAndAppendRejectedBeforeModifyingFile() throws Exception {
    byte[] original = Base64.getDecoder().decode(LEGACY_FILE);
    Files.write(file.toPath(), original);
    try (EncryptParameter legacy = legacyParameter()) {
      assertThrows(EncryptException.class, () -> new TsFileIOWriter(file, legacy));
      assertThrows(EncryptException.class, () -> new TsFileWriter(file, legacy));
      assertThrows(EncryptException.class, () -> new RestorableTsFileIOWriter(file, legacy));
      assertThrows(EncryptException.class, () -> new ForceAppendTsFileWriter(file, legacy));
      assertThrows(EncryptException.class, () -> new ForceAppendTsFileWriter(file));
      assertThrows(
          EncryptException.class,
          () -> RestorableTsFileIOWriter.getWriterForAppendingDataOnCompletedTsFile(file));
    }
    assertArrayEquals(original, Files.readAllBytes(file.toPath()));
  }

  @Test
  public void testLegacyTargetRejectedForFileAndPageWrites() throws Exception {
    try (EncryptParameter legacy = legacyParameter();
        TsFileIOWriter writer = new TsFileIOWriter(file)) {
      assertThrows(EncryptException.class, () -> writer.setEncryptParam(legacy));
      assertThrows(
          EncryptException.class, () -> writer.setEncryptParam("2", legacy.getType(), "1,2"));
      ByteBuffer body = ByteBuffer.wrap(new byte[] {1, 2, 3});
      assertThrows(
          EncryptException.class, () -> PageBodyEncoder.encryptPageBody(body, 3, legacy, 0, -1));
      assertEquals(0, body.position());
      assertTrue(EncryptParameter.isUnencrypted(writer.getEncryptParameter()));
    }
  }

  @Test
  public void testNewFilesOmitLegacyProperties() throws Exception {
    try (TsFileIOWriter writer = new TsFileIOWriter(file)) {
      for (String key : Arrays.asList("encryptLevel", "encryptKey", "encryptType")) {
        writer.addTsFileProperty(key, new byte[] {1});
      }
      writer.addTsFileProperty("owner", new byte[] {42});
      writer.endFile();
    }
    try (TsFileSequenceReader reader = new TsFileSequenceReader(file.getPath())) {
      assertFalse(reader.hasFileEncryptionHeader());
      assertTrue(EncryptParameter.isUnencrypted(reader.getEncryptParam()));
      assertEquals(1, reader.getTsFileProperties().size());
      assertArrayEquals(new byte[] {42}, reader.getTsFileProperties().get("owner"));
    }
  }

  @Test
  public void testLazyReaderResolvesLegacyFooterWithCachedChunkMetadata() throws Exception {
    Files.write(file.toPath(), Base64.getDecoder().decode(LEGACY_FILE));
    ChunkMetadata metadata;
    try (TsFileSequenceReader reader = new TsFileSequenceReader(file.getPath())) {
      metadata = reader.getChunkMetadataList(new Path("d1", "s1", true)).get(0);
    }

    try (EncryptParameter first = legacyParameter();
        TsFileSequenceReader reader = new TsFileSequenceReader(file.getPath(), first, false)) {
      assertEquals(0, reader.getTsFileMetadataSize());
      try (Chunk chunk = reader.readMemChunk(metadata);
          ChunkReader pages = new ChunkReader(chunk)) {
        assertEquals(11L, pages.nextPageData().currentValue());
        assertTrue(reader.getTsFileMetadataSize() > 0);
      }
    }

    try (TsFileSequenceReader reader = new TsFileSequenceReader(file.getPath(), false)) {
      assertThrows(EncryptException.class, () -> reader.readMemChunk(metadata));
      assertThrows(
          EncryptException.class, () -> reader.readMemChunk(metadata.getOffsetOfChunkHeader()));
    }
  }

  @Test
  public void testMergeRequiresPlaintextBeforeChangingEitherChunk() throws Exception {
    Files.write(file.toPath(), Base64.getDecoder().decode(LEGACY_FILE));
    try (EncryptParameter first = legacyParameter();
        TsFileSequenceReader reader = new TsFileSequenceReader(file.getPath(), first)) {
      ChunkMetadata metadata = reader.getChunkMetadataList(new Path("d1", "s1", true)).get(0);
      try (Chunk plain = reader.readMemChunk(metadata).decryptToPlaintext();
          Chunk legacy = reader.readMemChunk(metadata)) {
        ByteBuffer plainData = plain.getData().duplicate();
        ByteBuffer legacyData = legacy.getData().duplicate();
        byte plainType = plain.getHeader().getChunkType();
        byte legacyType = legacy.getHeader().getChunkType();

        assertThrows(IOException.class, () -> plain.mergeChunkByAppendPage(legacy));
        assertThrows(IOException.class, () -> legacy.mergeChunkByAppendPage(plain));
        assertEquals(plainData, plain.getData());
        assertEquals(legacyData, legacy.getData());
        assertEquals(plainType, plain.getHeader().getChunkType());
        assertEquals(legacyType, legacy.getHeader().getChunkType());

        try (Chunk decrypted = legacy.decryptToPlaintext()) {
          plain.mergeChunkByAppendPage(decrypted);
          plain.getData().flip();
          try (ChunkReader pages = new ChunkReader(plain)) {
            assertEquals(11L, pages.nextPageData().currentValue());
            assertEquals(11L, pages.nextPageData().currentValue());
            assertFalse(pages.hasNextSatisfiedPage());
          }
        }
      }
    }
  }

  @Test
  public void testLegacyCiphertextCannotBeCopiedIntoPlaintextFile() throws Exception {
    Files.write(file.toPath(), Base64.getDecoder().decode(LEGACY_FILE));
    File target = File.createTempFile("plaintext", ".tsfile", file.getParentFile());
    try (EncryptParameter first = legacyParameter();
        TsFileSequenceReader reader = new TsFileSequenceReader(file.getPath(), first);
        Chunk source =
            reader.readMemChunk(reader.getChunkMetadataList(new Path("d1", "s1", true)).get(0));
        TsFileIOWriter writer = new TsFileIOWriter(target)) {
      assertThrows(IOException.class, () -> writer.writeChunk(source));
      assertThrows(EncryptException.class, () -> source.rewrite(TSDataType.DOUBLE));
    } finally {
      Files.deleteIfExists(target.toPath());
    }
  }

  @Test
  public void testLegacyAlignedFileRequiresExplicitKey() throws Exception {
    Files.write(file.toPath(), Base64.getDecoder().decode(LEGACY_ALIGNED_FILE));
    try (TsFileSequenceReader reader = new TsFileSequenceReader(file.getPath())) {
      assertThrows(EncryptException.class, () -> reader.getEncryptParam());
    }
    try (EncryptParameter first = legacyParameter();
        TsFileReader reader = new TsFileReader(new TsFileSequenceReader(file.getPath(), first))) {
      QueryDataSet data =
          reader.query(QueryExpression.create(Arrays.asList(new Path("d1", "s1", true)), null));
      assertEquals(42L, data.next().getFields().get(0).getLongV());
      assertFalse(data.hasNext());
    }
  }

  @Test
  public void testWriteMultiPageAlignedPlaintextPagesToTdeTarget() throws Exception {
    TSFileConfig config = TSFileDescriptor.getInstance().getConfig();
    int previousMaxPointsInPage = config.getMaxNumberOfPointsInPage();
    config.setMaxNumberOfPointsInPage(1);
    try {
      VectorMeasurementSchema schema =
          new VectorMeasurementSchema(
              "d1", new String[] {"s1"}, new TSDataType[] {TSDataType.INT64});
      AlignedChunkWriterImpl sourceWriter = new AlignedChunkWriterImpl(schema);
      sourceWriter.write(1L, 10L, false);
      sourceWriter.write(1L);
      sourceWriter.write(2L, 20L, false);
      sourceWriter.write(2L);
      sourceWriter.write(3L, 30L, false);
      sourceWriter.write(3L);
      sourceWriter.sealCurrentPage();

      TimeChunkWriter timeWriter = sourceWriter.getTimeChunkWriter();
      ValueChunkWriter valueWriter = sourceWriter.getValueChunkWriterByIndex(0);
      assertEquals(3, timeWriter.getNumOfPages());
      assertEquals(3, valueWriter.getNumOfPages());
      List<Pair<PageHeader, ByteBuffer>> timePages =
          readPages(
              new Chunk(
                  new ChunkHeader(
                      schema.getMeasurementName(),
                      timeWriter.getByteBuffer().capacity(),
                      TSDataType.VECTOR,
                      schema.getTimeCompressor(),
                      schema.getTimeTSEncoding(),
                      timeWriter.getNumOfPages()),
                  timeWriter.getByteBuffer(),
                  null,
                  timeWriter.getStatistics()));
      List<Pair<PageHeader, ByteBuffer>> valuePages =
          readPages(
              new Chunk(
                  new ChunkHeader(
                      valueWriter.getMeasurementId(),
                      valueWriter.getByteBuffer().capacity(),
                      valueWriter.getDataType(),
                      valueWriter.getCompressionType(),
                      valueWriter.getEncodingType(),
                      valueWriter.getNumOfPages()),
                  valueWriter.getByteBuffer(),
                  null,
                  valueWriter.getStatistics()));
      assertEquals(3, timePages.size());
      assertEquals(3, valuePages.size());

      try (EncryptParameter parameter =
              TestAeadEncryptionProvider.createParameter(
                  new byte[16], new byte[EncryptParameter.FILE_CRYPTO_ID_LENGTH]);
          TsFileIOWriter writer = new TsFileIOWriter(file, parameter)) {
        writer.startChunkGroup(
            org.apache.tsfile.file.metadata.IDeviceID.Factory.DEFAULT_FACTORY.create("d1"));
        AlignedChunkWriterImpl targetWriter = new AlignedChunkWriterImpl(schema, parameter);
        for (int i = 0; i < timePages.size(); i++) {
          targetWriter.writePlaintextPageHeaderAndDataIntoTimeBuff(
              timePages.get(i).right, timePages.get(i).left);
          targetWriter.writePlaintextPageHeaderAndDataIntoValueBuff(
              valuePages.get(i).right, valuePages.get(i).left, 0);
        }
        targetWriter.writeToFileWriter(writer);
        writer.endChunkGroup();
        writer.endFile();
      }

      try (TsFileReader reader = new TsFileReader(new TsFileSequenceReader(file.getPath()))) {
        QueryDataSet data =
            reader.query(QueryExpression.create(Arrays.asList(new Path("d1", "s1", true)), null));
        for (long expected = 10L; expected <= 30L; expected += 10L) {
          assertEquals(expected, data.next().getFields().get(0).getLongV());
        }
        assertFalse(data.hasNext());
      }
      try (TsFileSequenceReader reader = new TsFileSequenceReader(file.getPath())) {
        Map<String, List<ChunkMetadata>> metadata =
            reader.readChunkMetadataInDevice(
                org.apache.tsfile.file.metadata.IDeviceID.Factory.DEFAULT_FACTORY.create("d1"));
        try (Chunk time = reader.readMemChunk(metadata.get(schema.getMeasurementName()).get(0));
            Chunk value = reader.readMemChunk(metadata.get("s1").get(0))) {
          List<Pair<PageHeader, ByteBuffer>> storedTimePages = readPages(time);
          List<Pair<PageHeader, ByteBuffer>> storedValuePages = readPages(value);
          assertEquals(3, storedTimePages.size());
          assertEquals(3, storedValuePages.size());
          for (int i = 0; i < 3; i++) {
            assertEquals(1L, storedTimePages.get(i).left.getStatistics().getCount());
            assertEquals(1L, storedValuePages.get(i).left.getStatistics().getCount());
            assertTrue(storedTimePages.get(i).right.remaining() > 0);
            assertTrue(storedValuePages.get(i).right.remaining() > 0);
          }
        }
      }
    } finally {
      config.setMaxNumberOfPointsInPage(previousMaxPointsInPage);
    }
  }

  @Test
  public void testWriteAlignedEmptyPlaintextPageToTdeTargetRejected() throws Exception {
    TSFileConfig config = TSFileDescriptor.getInstance().getConfig();
    int previousMaxPointsInPage = config.getMaxNumberOfPointsInPage();
    config.setMaxNumberOfPointsInPage(1);
    try {
      VectorMeasurementSchema schema =
          new VectorMeasurementSchema(
              "d1", new String[] {"s1"}, new TSDataType[] {TSDataType.INT64});
      AlignedChunkWriterImpl sourceWriter = new AlignedChunkWriterImpl(schema);
      sourceWriter.write(1L, 10L, false);
      sourceWriter.write(1L);
      sourceWriter.write(2L, 0L, true);
      sourceWriter.write(2L);
      sourceWriter.write(3L, 30L, false);
      sourceWriter.write(3L);
      sourceWriter.sealCurrentPage();

      TimeChunkWriter timeWriter = sourceWriter.getTimeChunkWriter();
      ValueChunkWriter valueWriter = sourceWriter.getValueChunkWriterByIndex(0);
      assertEquals(3, timeWriter.getNumOfPages());
      assertEquals(3, valueWriter.getNumOfPages());
      List<Pair<PageHeader, ByteBuffer>> timePages =
          readPages(
              new Chunk(
                  new ChunkHeader(
                      schema.getMeasurementName(),
                      timeWriter.getByteBuffer().capacity(),
                      TSDataType.VECTOR,
                      schema.getTimeCompressor(),
                      schema.getTimeTSEncoding(),
                      timeWriter.getNumOfPages()),
                  timeWriter.getByteBuffer(),
                  null,
                  timeWriter.getStatistics()));
      List<Pair<PageHeader, ByteBuffer>> valuePages =
          readPages(
              new Chunk(
                  new ChunkHeader(
                      valueWriter.getMeasurementId(),
                      valueWriter.getByteBuffer().capacity(),
                      valueWriter.getDataType(),
                      valueWriter.getCompressionType(),
                      valueWriter.getEncodingType(),
                      valueWriter.getNumOfPages()),
                  valueWriter.getByteBuffer(),
                  null,
                  valueWriter.getStatistics()));
      assertEquals(3, timePages.size());
      assertEquals(3, valuePages.size());
      assertTrue(valuePages.get(0).left.getUncompressedSize() > 0);
      assertEquals(0, valuePages.get(1).left.getUncompressedSize());
      assertEquals(0, valuePages.get(1).right.remaining());
      assertTrue(valuePages.get(2).left.getUncompressedSize() > 0);

      try (EncryptParameter parameter =
              TestAeadEncryptionProvider.createParameter(
                  new byte[16], new byte[EncryptParameter.FILE_CRYPTO_ID_LENGTH]);
          TsFileIOWriter writer = new TsFileIOWriter(file, parameter)) {
        writer.startChunkGroup(
            org.apache.tsfile.file.metadata.IDeviceID.Factory.DEFAULT_FACTORY.create("d1"));
        AlignedChunkWriterImpl targetWriter = new AlignedChunkWriterImpl(schema, parameter);
        ValueChunkWriter targetValueWriter = targetWriter.getValueChunkWriterByIndex(0);
        targetWriter.writePlaintextPageHeaderAndDataIntoTimeBuff(
            timePages.get(0).right, timePages.get(0).left);
        targetWriter.writePlaintextPageHeaderAndDataIntoValueBuff(
            valuePages.get(0).right, valuePages.get(0).left, 0);
        int pagesBeforeRejection = targetValueWriter.getNumOfPages();
        int statisticsCountBeforeRejection = targetValueWriter.getStatistics().getCount();
        byte[] bufferedPagesBeforeRejection = targetValueWriter.getPageBuffer().toByteArray();
        assertThrows(
            PageException.class,
            () ->
                targetWriter.writePlaintextPageHeaderAndDataIntoValueBuff(
                    valuePages.get(1).right, valuePages.get(1).left, 0));
        assertEquals(pagesBeforeRejection, targetValueWriter.getNumOfPages());
        assertEquals(statisticsCountBeforeRejection, targetValueWriter.getStatistics().getCount());
        assertArrayEquals(
            bufferedPagesBeforeRejection, targetValueWriter.getPageBuffer().toByteArray());
        // The rejected empty page must not advance the target page indices. Skip its time page and
        // copy the final source page as the next accepted target page.
        targetWriter.writePlaintextPageHeaderAndDataIntoTimeBuff(
            timePages.get(2).right, timePages.get(2).left);
        targetWriter.writePlaintextPageHeaderAndDataIntoValueBuff(
            valuePages.get(2).right, valuePages.get(2).left, 0);
        targetWriter.writeToFileWriter(writer);
        writer.endChunkGroup();
        writer.endFile();
      }

      try (TsFileSequenceReader reader = new TsFileSequenceReader(file.getPath())) {
        Map<String, List<ChunkMetadata>> metadata =
            reader.readChunkMetadataInDevice(
                org.apache.tsfile.file.metadata.IDeviceID.Factory.DEFAULT_FACTORY.create("d1"));
        try (Chunk time = reader.readMemChunk(metadata.get(schema.getMeasurementName()).get(0));
            Chunk value = reader.readMemChunk(metadata.get("s1").get(0))) {
          List<Pair<PageHeader, ByteBuffer>> storedValuePages = readPages(value);
          assertEquals(2, storedValuePages.size());
          assertTrue(storedValuePages.get(0).left.getUncompressedSize() > 0);
          assertTrue(storedValuePages.get(1).left.getUncompressedSize() > 0);
          assertEquals(1L, storedValuePages.get(0).left.getStatistics().getCount());
          assertEquals(1L, storedValuePages.get(1).left.getStatistics().getCount());
          try (Chunk plaintextTime = time.decryptToPlaintext();
              Chunk plaintextValue = value.decryptToPlaintext()) {
            assertEquals(2, plaintextTime.getHeader().getNumOfPages());
            assertEquals(2, plaintextValue.getHeader().getNumOfPages());
            AlignedChunkReader alignedReader =
                new AlignedChunkReader(plaintextTime, Arrays.asList(plaintextValue));
            BatchData firstPage = alignedReader.nextPageData();
            assertTrue(firstPage.hasCurrent());
            assertEquals(10L, ((TsPrimitiveType[]) firstPage.currentValue())[0].getLong());
            assertTrue(alignedReader.hasNextSatisfiedPage());
            BatchData lastPage = alignedReader.nextPageData();
            assertTrue(lastPage.hasCurrent());
            assertEquals(30L, ((TsPrimitiveType[]) lastPage.currentValue())[0].getLong());
            assertFalse(alignedReader.hasNextSatisfiedPage());
          }
        }
      }
    } finally {
      config.setMaxNumberOfPointsInPage(previousMaxPointsInPage);
    }
  }

  @Test
  public void testLegacyEncryptedChunkDecryptsToPlaintext() throws Exception {
    Files.write(file.toPath(), Base64.getDecoder().decode(LEGACY_FILE));
    try (EncryptParameter first = legacyParameter()) {
      try (TsFileSequenceReader reader = new TsFileSequenceReader(file.getPath(), first);
          Chunk source =
              reader.readMemChunk(reader.getChunkMetadataList(new Path("d1", "s1", true)).get(0));
          Chunk plaintext = source.decryptToPlaintext()) {
        assertEquals(
            "org.apache.tsfile.encrypt.UNENCRYPTED", plaintext.getEncryptParam().getType());
        assertEquals(-1L, plaintext.getHeader().getChunkOrdinal());
        assertEquals(11L, new ChunkReader(plaintext).nextPageData().currentValue());
      }
    }
  }

  @Test
  public void testMultiPageDecryptToPlaintextPreservesEmptyMiddlePage() throws Exception {
    TSFileConfig config = TSFileDescriptor.getInstance().getConfig();
    int previousMaxPointsInPage = config.getMaxNumberOfPointsInPage();
    config.setMaxNumberOfPointsInPage(1);
    try (EncryptParameter parameter =
        TestAeadEncryptionProvider.createParameter(
            new byte[16], new byte[EncryptParameter.FILE_CRYPTO_ID_LENGTH])) {
      List<IMeasurementSchema> schemas =
          Arrays.asList(new MeasurementSchema("s1", TSDataType.INT64, TSEncoding.PLAIN));
      try (TsFileWriter writer = new TsFileWriter(file, parameter)) {
        writer.registerAlignedTimeseries(new Path("d1"), schemas);
        writer.writeRecord(new TSRecord("d1", 1).addTuple(new LongDataPoint("s1", 10L)));
        writer.writeRecord(new TSRecord("d1", 2));
        writer.writeRecord(new TSRecord("d1", 3).addTuple(new LongDataPoint("s1", 30L)));
      }

      try (TsFileSequenceReader reader = new TsFileSequenceReader(file.getPath())) {
        Map<String, List<ChunkMetadata>> metadata =
            reader.readChunkMetadataInDevice(
                org.apache.tsfile.file.metadata.IDeviceID.Factory.DEFAULT_FACTORY.create("d1"));
        try (Chunk time = reader.readMemChunk(metadata.get("").get(0));
            Chunk value = reader.readMemChunk(metadata.get("s1").get(0));
            Chunk plaintextTime = time.decryptToPlaintext();
            Chunk plaintextValue = value.decryptToPlaintext()) {
          assertEquals(3, plaintextTime.getHeader().getNumOfPages());
          assertEquals(3, plaintextValue.getHeader().getNumOfPages());
          assertEquals(3, readPages(plaintextTime).size());
          List<Pair<PageHeader, ByteBuffer>> plaintextValuePages = readPages(plaintextValue);
          assertEquals(3, plaintextValuePages.size());
          assertTrue(plaintextValuePages.get(0).left.getUncompressedSize() > 0);
          assertEquals(0, plaintextValuePages.get(1).left.getUncompressedSize());
          assertTrue(plaintextValuePages.get(2).left.getUncompressedSize() > 0);
          AlignedChunkReader alignedReader =
              new AlignedChunkReader(plaintextTime, Arrays.asList(plaintextValue));
          BatchData firstPage = alignedReader.nextPageData();
          assertTrue(firstPage.hasCurrent());
          assertEquals(10L, ((TsPrimitiveType[]) firstPage.currentValue())[0].getLong());
          assertTrue(alignedReader.hasNextSatisfiedPage());
          BatchData lastPage = alignedReader.nextPageData();
          assertTrue(lastPage.hasCurrent());
          assertEquals(30L, ((TsPrimitiveType[]) lastPage.currentValue())[0].getLong());
          assertFalse(alignedReader.hasNextSatisfiedPage());
        }
      }
    } finally {
      config.setMaxNumberOfPointsInPage(previousMaxPointsInPage);
    }
  }

  @Test
  public void testDecryptToPlaintextReadsSubRangeBuffer() throws Exception {
    try (EncryptParameter parameter =
            TestAeadEncryptionProvider.createParameter(
                new byte[16], new byte[EncryptParameter.FILE_CRYPTO_ID_LENGTH]);
        TsFileWriter writer = new TsFileWriter(file, parameter)) {
      writer.registerTimeseries(
          new Path("d1"), new MeasurementSchema("s1", TSDataType.INT64, TSEncoding.PLAIN));
      writer.writeRecord(new TSRecord("d1", 1).addTuple(new LongDataPoint("s1", 11L)));
    }
    try (TsFileSequenceReader reader = new TsFileSequenceReader(file.getPath());
        Chunk source =
            reader.readMemChunk(reader.getChunkMetadataList(new Path("d1", "s1", true)).get(0))) {
      ByteBuffer sourceData = source.getData().duplicate();
      int offset = 5;
      int length = sourceData.remaining();
      byte[] shifted = new byte[offset + length];
      sourceData.get(shifted, offset, length);
      ByteBuffer subRange = ByteBuffer.wrap(shifted, offset, length);
      assertTrue(subRange.position() > 0);
      try (Chunk offsetChunk =
              new Chunk(
                  source.getHeader(),
                  subRange,
                  null,
                  source.getChunkStatistic(),
                  source.getEncryptParam());
          Chunk plaintext = offsetChunk.decryptToPlaintext()) {
        assertEquals(11L, new ChunkReader(plaintext).nextPageData().currentValue());
      }
    }
  }

  @Test
  public void testDecryptToPlaintextRejectsTruncatedPageBody() throws Exception {
    try (EncryptParameter parameter =
            TestAeadEncryptionProvider.createParameter(
                new byte[16], new byte[EncryptParameter.FILE_CRYPTO_ID_LENGTH]);
        TsFileWriter writer = new TsFileWriter(file, parameter)) {
      writer.registerTimeseries(
          new Path("d1"), new MeasurementSchema("s1", TSDataType.INT64, TSEncoding.PLAIN));
      writer.writeRecord(new TSRecord("d1", 1).addTuple(new LongDataPoint("s1", 11L)));
    }
    try (TsFileSequenceReader reader = new TsFileSequenceReader(file.getPath())) {
      ChunkMetadata metadata = reader.getChunkMetadataList(new Path("d1", "s1", true)).get(0);
      try (Chunk source = reader.readMemChunk(metadata)) {
        ByteBuffer data = source.getData();
        data.limit(data.limit() - 1);
        assertThrows(IOException.class, () -> source.decryptToPlaintext());
      }
    }
  }

  @Test
  public void testLegacyDecryptToPlaintextRejectsTruncatedPageBody() throws Exception {
    Files.write(file.toPath(), Base64.getDecoder().decode(LEGACY_FILE));
    try (EncryptParameter first = legacyParameter()) {
      try (TsFileSequenceReader reader = new TsFileSequenceReader(file.getPath(), first);
          Chunk source =
              reader.readMemChunk(reader.getChunkMetadataList(new Path("d1", "s1", true)).get(0))) {
        ByteBuffer data = source.getData();
        data.limit(data.limit() - 1);
        assertThrows(IOException.class, () -> source.decryptToPlaintext());
      }
    }
  }

  @Test
  public void testIoWriterConstructorDoesNotDestroyCallerParameter() throws Exception {
    try (EncryptParameter parameter =
        TestAeadEncryptionProvider.createParameter(
            new byte[16], new byte[EncryptParameter.FILE_CRYPTO_ID_LENGTH])) {
      try (TsFileWriter writer = new TsFileWriter(new TsFileIOWriter(file), parameter)) {
        writer.registerTimeseries(new Path("d1"), new MeasurementSchema("s1", TSDataType.INT64));
        writer.writeRecord(new TSRecord("d1", 1).addTuple(new LongDataPoint("s1", 11)));
      }
      assertFalse(parameter.isDestroyed());
    }
  }

  @Test
  public void testNewFileCannotReuseAeadParameterOrItsCopy() throws Exception {
    File second = new File(file.getParentFile(), "tde-reused-context.tsfile");
    try (EncryptParameter parameter =
        TestAeadEncryptionProvider.createParameter(
            new byte[16], new byte[EncryptParameter.FILE_CRYPTO_ID_LENGTH])) {
      try (TsFileWriter writer = new TsFileWriter(file, parameter)) {
        writer.registerTimeseries(new Path("d1"), new MeasurementSchema("s1", TSDataType.INT64));
        writer.writeRecord(new TSRecord("d1", 1).addTuple(new LongDataPoint("s1", 11)));
      }
      long originalSize = file.length();
      assertThrows(EncryptException.class, () -> new TsFileWriter(file, parameter));
      assertEquals(originalSize, file.length());
      try (EncryptParameter copy = parameter.copy()) {
        assertThrows(EncryptException.class, () -> new TsFileWriter(second, copy));
      }
      assertFalse(second.exists());
      assertFalse(parameter.isDestroyed());
    }
  }

  @Test
  public void testTruncatedEncryptionHeaderReportsIOExceptionWithoutModifyingFile()
      throws Exception {
    try (EncryptParameter parameter =
            TestAeadEncryptionProvider.createParameter(
                new byte[16], new byte[EncryptParameter.FILE_CRYPTO_ID_LENGTH]);
        TsFileIOWriter writer = new TsFileIOWriter(file, parameter)) {
      writer.getIOWriterOut().flush();
    }
    try (RandomAccessFile output = new RandomAccessFile(file, "rw")) {
      output.setLength(output.length() - 5);
    }
    long truncatedSize = file.length();
    IOException failure =
        assertThrows(IOException.class, () -> new TsFileSequenceReader(file.getPath(), false));
    assertTrue(EncryptException.isEncryptionFailure(failure));
    assertThrows(
        IOException.class, () -> new org.apache.tsfile.write.writer.RestorableTsFileIOWriter(file));
    assertEquals(truncatedSize, file.length());
  }

  @Test
  public void testUnknownFirstMarkerIsRejectedWithoutMovingLazyReader() throws Exception {
    try (TsFileIOWriter writer = new TsFileIOWriter(file)) {
      writer.endFile();
    }
    try (RandomAccessFile output = new RandomAccessFile(file, "rw")) {
      output.seek(TSFileConfig.MAGIC_STRING.getBytes(TSFileConfig.STRING_CHARSET).length + 1);
      output.writeByte(0x7F);
    }
    assertThrows(IOException.class, () -> new TsFileSequenceReader(file.getPath(), false));
    BufferedTsFileInput input = new BufferedTsFileInput(file.toPath());
    try (TsFileSequenceReader reader = new TsFileSequenceReader(input, 0, 0)) {
      input.position(3);
      assertThrows(IOException.class, reader::hasFileEncryptionHeader);
      assertEquals(3, input.position());
    }
  }

  @Test
  public void testEncryptionHeaderDoesNotForceOutput() throws Exception {
    LocalTsFileOutput output = spy(new LocalTsFileOutput(new FileOutputStream(file)));
    try (EncryptParameter parameter =
            TestAeadEncryptionProvider.createParameter(
                new byte[16], new byte[EncryptParameter.FILE_CRYPTO_ID_LENGTH]);
        TsFileIOWriter writer = new TsFileIOWriter(output, parameter)) {
      long dataStartOffset = output.getPosition();
      assertTrue(dataStartOffset > TSFileConfig.MAGIC_STRING.length() + Byte.BYTES);
      writer.writeEncryptionHeaderIfNecessary();
      assertEquals(dataStartOffset, output.getPosition());
      verify(output, never()).force();
      verify(output).flush();

      writer.getIOWriterOut().force();
      verify(output).force();
    }
  }

  @Test
  public void testAlignedMultiPageReadWrite() throws Exception {
    TSFileConfig config = TSFileDescriptor.getInstance().getConfig();
    int previousMaxPointsInPage = config.getMaxNumberOfPointsInPage();
    config.setMaxNumberOfPointsInPage(1);
    byte[] fileCryptoId = new byte[EncryptParameter.FILE_CRYPTO_ID_LENGTH];
    fileCryptoId[0] = 1;
    EncryptParameter encryptParameter =
        TestAeadEncryptionProvider.createParameter(new byte[16], fileCryptoId);

    try {
      List<IMeasurementSchema> schemas =
          Arrays.asList(
              new MeasurementSchema("s1", TSDataType.INT64, TSEncoding.RLE),
              new MeasurementSchema("s2", TSDataType.INT64, TSEncoding.RLE));
      try (TsFileWriter writer = new TsFileWriter(file, encryptParameter)) {
        writer.registerAlignedTimeseries(new Path("d1"), schemas);
        for (int i = 1; i <= 3; i++) {
          writer.writeRecord(
              new TSRecord("d1", i)
                  .addTuple(new LongDataPoint("s1", i * 10L))
                  .addTuple(new LongDataPoint("s2", i * 100L)));
        }
      }

      try (TsFileReader reader = new TsFileReader(new TsFileSequenceReader(file.getPath()))) {
        QueryDataSet dataSet =
            reader.query(
                QueryExpression.create(
                    Arrays.asList(new Path("d1", "s1", true), new Path("d1", "s2", true)), null));
        for (int i = 1; i <= 3; i++) {
          RowRecord record = dataSet.next();
          assertEquals(i, record.getTimestamp());
          assertEquals(i * 10L, record.getFields().get(0).getLongV());
          assertEquals(i * 100L, record.getFields().get(1).getLongV());
        }
        assertFalse(dataSet.hasNext());
      }
    } finally {
      encryptParameter.close();
      config.setMaxNumberOfPointsInPage(previousMaxPointsInPage);
    }
  }

  @Test
  public void testBufferedInputConstructorLoadsEncryptionHeader() throws Exception {
    byte[] fileCryptoId = new byte[EncryptParameter.FILE_CRYPTO_ID_LENGTH];
    fileCryptoId[0] = 1;
    EncryptParameter encryptParameter =
        TestAeadEncryptionProvider.createParameter(new byte[16], fileCryptoId);

    try {
      try (TsFileWriter writer = new TsFileWriter(file, encryptParameter)) {
        writer.registerTimeseries(
            new Path("d1"), new MeasurementSchema("s1", TSDataType.INT64, TSEncoding.RLE));
        writer.writeRecord(new TSRecord("d1", 1).addTuple(new LongDataPoint("s1", 1L)));
      }

      try (TsFileSequenceReader reader =
          new TsFileSequenceReader(new BufferedTsFileInput(file.toPath()), false, false, null)) {
        reader.position(reader.getDataStartOffset());
        assertEquals(MetaMarker.CHUNK_GROUP_HEADER, reader.readMarker());
      }
    } finally {
      encryptParameter.close();
    }
  }

  @Test
  public void testMetadataOffsetConstructorLoadsEncryptionHeader() throws Exception {
    try (EncryptParameter parameter =
        TestAeadEncryptionProvider.createParameter(
            new byte[16], new byte[EncryptParameter.FILE_CRYPTO_ID_LENGTH])) {
      try (TsFileWriter writer = new TsFileWriter(file, parameter)) {
        writer.registerTimeseries(
            new Path("d1"), new MeasurementSchema("s1", TSDataType.INT64, TSEncoding.RLE));
        writer.writeRecord(new TSRecord("d1", 1).addTuple(new LongDataPoint("s1", 11L)));
      }
      try (TsFileSequenceReader original = new TsFileSequenceReader(file.getPath())) {
        ChunkMetadata metadata = original.getChunkMetadataList(new Path("d1", "s1", true)).get(0);
        try (TsFileSequenceReader reader =
            new TsFileSequenceReader(
                new BufferedTsFileInput(file.toPath()),
                original.getFileMetadataPos(),
                original.getTsFileMetadataSize())) {
          assertTrue(reader.hasFileEncryptionHeader());
          original.position(metadata.getOffsetOfChunkHeader());
          reader.position(metadata.getOffsetOfChunkHeader());
          assertEquals(
              original.readChunkHeader(original.readMarker()).getChunkOrdinal(),
              reader.readChunkHeader(reader.readMarker()).getChunkOrdinal());
        }
      }
    }
  }

  @Test
  public void testMaterializedChunkSurvivesReaderClose() throws Exception {
    try (EncryptParameter parameter =
        TestAeadEncryptionProvider.createParameter(
            new byte[16], new byte[EncryptParameter.FILE_CRYPTO_ID_LENGTH])) {
      try (TsFileWriter writer = new TsFileWriter(file, parameter)) {
        writer.registerTimeseries(
            new Path("d1"), new MeasurementSchema("s1", TSDataType.INT64, TSEncoding.PLAIN));
        writer.writeRecord(new TSRecord("d1", 1).addTuple(new LongDataPoint("s1", 11L)));
      }
      Chunk chunk;
      try (TsFileSequenceReader reader = new TsFileSequenceReader(file.getPath())) {
        chunk = reader.readMemChunk(reader.getChunkMetadataList(new Path("d1", "s1", true)).get(0));
      }
      try (Chunk ownedChunk = chunk) {
        BatchData data = new ChunkReader(ownedChunk).nextPageData();
        IPointReader points = data.getBatchDataIterator();
        assertTrue(points.hasNextTimeValuePair());
        assertEquals(11L, points.nextTimeValuePair().getValue().getLong());
      }
      assertTrue(chunk.getEncryptParam().isDestroyed());
      chunk.getData().rewind();
      assertThrows(EncryptException.class, () -> new ChunkReader(chunk).nextPageData());
    }
  }

  @Test
  public void testAlignedBlobLastPointDecryptsPage() throws Exception {
    TSFileConfig config = TSFileDescriptor.getInstance().getConfig();
    int previousMaxPointsInPage = config.getMaxNumberOfPointsInPage();
    config.setMaxNumberOfPointsInPage(1);
    try (EncryptParameter parameter =
        TestAeadEncryptionProvider.createParameter(
            new byte[16], new byte[EncryptParameter.FILE_CRYPTO_ID_LENGTH])) {
      List<IMeasurementSchema> schemas =
          Arrays.asList(new MeasurementSchema("s1", TSDataType.BLOB, TSEncoding.PLAIN));
      try (TsFileWriter writer = new TsFileWriter(file, parameter)) {
        writer.registerAlignedTimeseries(new Path("d1"), schemas);
        Tablet tablet = new Tablet("d1", schemas, 2);
        for (int i = 0; i < 2; i++) {
          tablet.addTimestamp(i, i + 1);
          tablet.addValue(i, 0, ("value-" + i).getBytes(StandardCharsets.UTF_8));
        }
        writer.writeTree(tablet);
      }
      try (TsFileLastReader reader = new TsFileLastReader(file.getPath(), true, false)) {
        Pair<?, List<Pair<String, TimeValuePair>>> last = reader.next();
        assertEquals("s1", last.right.get(1).left);
        assertEquals(2L, last.right.get(1).right.getTimestamp());
        assertEquals(
            new Binary("value-1", StandardCharsets.UTF_8),
            last.right.get(1).right.getValue().getBinary());
      }
    } finally {
      config.setMaxNumberOfPointsInPage(previousMaxPointsInPage);
    }
  }

  @Test
  public void testUnencryptedWriterRejectsChunkWithOrdinal() throws Exception {
    try (TsFileIOWriter writer = new TsFileIOWriter(file)) {
      ChunkHeader header =
          new ChunkHeader(
              "s1", 0, TSDataType.INT64, CompressionType.UNCOMPRESSED, TSEncoding.PLAIN, 1, 0, 0);
      Chunk chunk = new Chunk(header, ByteBuffer.allocate(0));
      assertThrows(IOException.class, () -> writer.writeChunk(chunk));
      assertThrows(IOException.class, () -> writer.writeChunk(chunk, null));
    }
  }

  @Test
  public void testLegacyReadPageOverloadsRejectPageAeadBeforeReading() throws Exception {
    EncryptParameter encryptParameter =
        TestAeadEncryptionProvider.createParameter(
            new byte[16], new byte[EncryptParameter.FILE_CRYPTO_ID_LENGTH]);
    try {
      try (TsFileWriter writer = new TsFileWriter(file, encryptParameter)) {
        writer.registerTimeseries(
            new Path("d1"),
            new MeasurementSchema(
                "s1", TSDataType.INT64, TSEncoding.PLAIN, CompressionType.UNCOMPRESSED));
        writer.writeRecord(new TSRecord("d1", 1).addTuple(new LongDataPoint("s1", 11L)));
      }

      try (TsFileSequenceReader reader = new TsFileSequenceReader(file.getPath())) {
        ChunkMetadata metadata = reader.getChunkMetadataList(new Path("d1", "s1", true)).get(0);
        reader.position(metadata.getOffsetOfChunkHeader());
        ChunkHeader chunkHeader = reader.readChunkHeader(reader.readMarker());
        PageHeader pageHeader = reader.readPageHeader(chunkHeader.getDataType(), false);
        long pageBodyOffset = reader.position();

        IOException noPageIndex =
            assertThrows(
                IOException.class,
                () -> reader.readPage(pageHeader, chunkHeader.getCompressionType()));
        assertTrue(noPageIndex.getMessage().contains("chunkOrdinal"));
        assertEquals(pageBodyOffset, reader.position());

        IOException noChunkOrdinal =
            assertThrows(
                IOException.class,
                () -> reader.readPage(pageHeader, chunkHeader.getCompressionType(), 0));
        assertTrue(noChunkOrdinal.getMessage().contains("chunkOrdinal"));
        assertEquals(pageBodyOffset, reader.position());

        assertTrue(
            reader
                    .readPage(
                        pageHeader,
                        chunkHeader.getCompressionType(),
                        0,
                        chunkHeader.getChunkOrdinal())
                    .remaining()
                > 0);
      }
    } finally {
      encryptParameter.close();
    }
  }

  @Test
  public void testChunkWriterReuseAllocatesDistinctOrdinals() throws Exception {
    EncryptParameter encryptParameter =
        TestAeadEncryptionProvider.createParameter(
            new byte[16], new byte[EncryptParameter.FILE_CRYPTO_ID_LENGTH]);
    try {
      try (TsFileWriter writer = new TsFileWriter(file, encryptParameter)) {
        writer.registerTimeseries(
            new Path("d1"), new MeasurementSchema("s1", TSDataType.INT64, TSEncoding.RLE));
        writer.writeRecord(new TSRecord("d1", 1).addTuple(new LongDataPoint("s1", 11L)));
        writer.flush();
        writer.writeRecord(new TSRecord("d1", 2).addTuple(new LongDataPoint("s1", 22L)));
      }

      try (TsFileSequenceReader sequenceReader = new TsFileSequenceReader(file.getPath());
          TsFileReader reader = new TsFileReader(sequenceReader)) {
        List<ChunkMetadata> chunks =
            sequenceReader.getChunkMetadataList(new Path("d1", "s1", true));
        assertEquals(2, chunks.size());
        long firstOrdinal =
            sequenceReader.readMemChunk(chunks.get(0)).getHeader().getChunkOrdinal();
        long secondOrdinal =
            sequenceReader.readMemChunk(chunks.get(1)).getHeader().getChunkOrdinal();
        assertTrue(firstOrdinal >= 0);
        assertNotEquals(firstOrdinal, secondOrdinal);

        QueryDataSet dataSet =
            reader.query(QueryExpression.create(Arrays.asList(new Path("d1", "s1", true)), null));
        assertEquals(11L, dataSet.next().getFields().get(0).getLongV());
        assertEquals(22L, dataSet.next().getFields().get(0).getLongV());
        assertFalse(dataSet.hasNext());
      }
    } finally {
      encryptParameter.close();
    }
  }

  @Test
  public void testFlushAfterClearingPageWriter() throws Exception {
    try (EncryptParameter parameter =
            TestAeadEncryptionProvider.createParameter(
                new byte[16], new byte[EncryptParameter.FILE_CRYPTO_ID_LENGTH]);
        TsFileIOWriter writer = new TsFileIOWriter(file, parameter)) {
      writer.startChunkGroup(
          org.apache.tsfile.file.metadata.IDeviceID.Factory.DEFAULT_FACTORY.create("d1"));
      ChunkWriterImpl chunkWriter =
          new ChunkWriterImpl(
              new MeasurementSchema("s1", TSDataType.INT64, TSEncoding.RLE), parameter);
      chunkWriter.write(1L, 42L);
      chunkWriter.sealCurrentPage();
      chunkWriter.clearPageWriter();
      chunkWriter.writeToFileWriter(writer);
      writer.endChunkGroup();
      writer.endFile();
    }
    try (TsFileReader reader = new TsFileReader(new TsFileSequenceReader(file.getPath()))) {
      QueryDataSet data =
          reader.query(QueryExpression.create(Arrays.asList(new Path("d1", "s1", true)), null));
      assertEquals(42L, data.next().getFields().get(0).getLongV());
      assertFalse(data.hasNext());
    }
  }

  @Test
  public void testAlignedFlushAfterClearingPageWriters() throws Exception {
    try (EncryptParameter parameter =
            TestAeadEncryptionProvider.createParameter(
                new byte[16], new byte[EncryptParameter.FILE_CRYPTO_ID_LENGTH]);
        TsFileIOWriter writer = new TsFileIOWriter(file, parameter)) {
      writer.startChunkGroup(
          org.apache.tsfile.file.metadata.IDeviceID.Factory.DEFAULT_FACTORY.create("d1"));
      TimeChunkWriter time =
          new TimeChunkWriter(
              "",
              CompressionType.UNCOMPRESSED,
              TSEncoding.PLAIN,
              new PlainEncoder(TSDataType.INT64, 0),
              parameter);
      ValueChunkWriter value =
          new ValueChunkWriter(
              "s1",
              CompressionType.UNCOMPRESSED,
              TSDataType.INT64,
              TSEncoding.PLAIN,
              new PlainEncoder(TSDataType.INT64, 0),
              parameter);
      time.write(1L);
      value.write(1L, 42L, false);
      time.sealCurrentPage();
      value.sealCurrentPage();
      time.clearPageWriter();
      value.clearPageWriter();
      time.writeToFileWriter(writer);
      value.writeToFileWriter(writer);
      writer.endChunkGroup();
      writer.endFile();
    }
    try (TsFileReader reader = new TsFileReader(new TsFileSequenceReader(file.getPath()))) {
      QueryDataSet data =
          reader.query(QueryExpression.create(Arrays.asList(new Path("d1", "s1", true)), null));
      assertEquals(42L, data.next().getFields().get(0).getLongV());
      assertFalse(data.hasNext());
    }
  }

  @Test
  public void testEncryptedChunkRewriteUsesNewOrdinal() throws Exception {
    EncryptParameter encryptParameter =
        TestAeadEncryptionProvider.createParameter(
            new byte[16], new byte[EncryptParameter.FILE_CRYPTO_ID_LENGTH]);
    try {
      try (TsFileWriter writer = new TsFileWriter(file, encryptParameter)) {
        writer.registerTimeseries(
            new Path("d1"), new MeasurementSchema("s1", TSDataType.INT64, TSEncoding.PLAIN));
        writer.writeRecord(new TSRecord("d1", 1).addTuple(new LongDataPoint("s1", 11L)));
      }

      try (TsFileSequenceReader reader = new TsFileSequenceReader(file.getPath())) {
        Chunk source =
            reader.readMemChunk(reader.getChunkMetadataList(new Path("d1", "s1", true)).get(0));
        long sourceChunkOrdinal = source.getHeader().getChunkOrdinal();
        try (Chunk rewritten = source.rewrite(TSDataType.DOUBLE)) {
          assertNotEquals(sourceChunkOrdinal, rewritten.getHeader().getChunkOrdinal());
          for (IPageReader page : new ChunkReader(rewritten).loadPageReaderList()) {
            BatchData data = page.getAllSatisfiedPageData(true);
            IPointReader points = data.getBatchDataIterator();
            assertTrue(points.hasNextTimeValuePair());
            TimeValuePair point = points.nextTimeValuePair();
            assertEquals(1L, point.getTimestamp());
            assertEquals(11.0, point.getValue().getDouble(), 0.0);
            assertFalse(points.hasNextTimeValuePair());
          }
        }
      }
    } finally {
      encryptParameter.close();
    }
  }

  @Test
  public void testSwappingEqualSizedPagesBetweenChunksFailsAuthentication() throws Exception {
    EncryptParameter encryptParameter =
        TestAeadEncryptionProvider.createParameter(
            new byte[16], new byte[EncryptParameter.FILE_CRYPTO_ID_LENGTH]);
    try {
      try (TsFileWriter writer = new TsFileWriter(file, encryptParameter)) {
        writer.registerTimeseries(
            new Path("d1"),
            new MeasurementSchema(
                "s1", TSDataType.INT64, TSEncoding.PLAIN, CompressionType.UNCOMPRESSED));
        writer.writeRecord(new TSRecord("d1", 1).addTuple(new LongDataPoint("s1", 11L)));
        writer.flush();
        writer.writeRecord(new TSRecord("d1", 2).addTuple(new LongDataPoint("s1", 22L)));
      }

      long[] pageBodyOffsets = new long[2];
      int[] pageBodySizes = new int[2];
      try (TsFileSequenceReader reader = new TsFileSequenceReader(file.getPath())) {
        List<ChunkMetadata> chunks = reader.getChunkMetadataList(new Path("d1", "s1", true));
        assertEquals(2, chunks.size());
        for (int i = 0; i < chunks.size(); i++) {
          Chunk chunk = reader.readMemChunk(chunks.get(i));
          ByteBuffer chunkData = chunk.getData();
          PageHeader pageHeader = PageHeader.deserializeFrom(chunkData, chunk.getChunkStatistic());
          pageBodyOffsets[i] =
              chunks.get(i).getOffsetOfChunkHeader()
                  + chunk.getHeader().getSerializedSize()
                  + chunkData.position();
          pageBodySizes[i] = pageHeader.getCompressedSize();
        }
      }
      assertEquals(pageBodySizes[0], pageBodySizes[1]);
      try (RandomAccessFile data = new RandomAccessFile(file, "rw")) {
        byte[] firstPage = new byte[pageBodySizes[0]];
        byte[] secondPage = new byte[pageBodySizes[1]];
        data.seek(pageBodyOffsets[0]);
        data.readFully(firstPage);
        data.seek(pageBodyOffsets[1]);
        data.readFully(secondPage);
        data.seek(pageBodyOffsets[0]);
        data.write(secondPage);
        data.seek(pageBodyOffsets[1]);
        data.write(firstPage);
      }

      try (TsFileReader reader = new TsFileReader(new TsFileSequenceReader(file.getPath()))) {
        assertThrows(
            Exception.class,
            () ->
                reader
                    .query(QueryExpression.create(Arrays.asList(new Path("d1", "s1", true)), null))
                    .next());
      }
    } finally {
      encryptParameter.close();
    }
  }

  @Test
  public void testRejectUnsafeEncryptedChunkReuse() throws Exception {
    File targetFile = new File(file.getPath() + ".target");
    byte[] sourceFileCryptoId = new byte[EncryptParameter.FILE_CRYPTO_ID_LENGTH];
    byte[] targetFileCryptoId = new byte[EncryptParameter.FILE_CRYPTO_ID_LENGTH];
    sourceFileCryptoId[0] = 1;
    targetFileCryptoId[0] = 2;
    EncryptParameter sourceParameter =
        TestAeadEncryptionProvider.createParameter(new byte[16], sourceFileCryptoId);
    EncryptParameter targetParameter =
        TestAeadEncryptionProvider.createParameter(new byte[16], targetFileCryptoId);

    try (TsFileIOWriter writer = new TsFileIOWriter(targetFile, targetParameter)) {
      ChunkHeader header =
          new ChunkHeader(
              "s1", 0, TSDataType.INT64, CompressionType.UNCOMPRESSED, TSEncoding.PLAIN, 1);
      Chunk sourceChunk = new Chunk(header, ByteBuffer.allocate(0), sourceParameter);

      assertThrows(IOException.class, () -> writer.writeChunk(sourceChunk));
      Chunk sameContextChunk = new Chunk(header, ByteBuffer.allocate(0), targetParameter);
      assertThrows(IOException.class, () -> writer.writeChunk(sameContextChunk));
      assertThrows(IOException.class, () -> sourceChunk.mergeChunkByAppendPage(sourceChunk));
    } finally {
      sourceParameter.close();
      targetParameter.close();
      if (targetFile.exists()) {
        assertTrue(targetFile.delete());
      }
    }
  }

  @Test
  public void testFileEncryptionContextCannotChangeAfterHeader() throws Exception {
    EncryptParameter first =
        TestAeadEncryptionProvider.createParameter(
            new byte[16], new byte[EncryptParameter.FILE_CRYPTO_ID_LENGTH]);
    byte[] secondFileId = new byte[EncryptParameter.FILE_CRYPTO_ID_LENGTH];
    secondFileId[0] = 1;
    EncryptParameter second =
        TestAeadEncryptionProvider.createParameter(new byte[16], secondFileId);
    try (TsFileIOWriter writer = new TsFileIOWriter(file, first);
        EncryptParameter firstCopy = first.copy()) {
      EncryptParameter owned = writer.getEncryptParameter();
      writer.setEncryptParam(owned);
      assertThrows(EncryptException.class, () -> writer.setEncryptParam(second));
      assertThrows(EncryptException.class, () -> writer.setEncryptParam(firstCopy));
      assertThrows(
          EncryptException.class,
          () -> writer.setEncryptParam("0", "org.apache.tsfile.encrypt.UNENCRYPTED", null));
      assertTrue(writer.getEncryptParameter() == owned);
      assertFalse(first.isDestroyed());
    } finally {
      first.close();
      second.close();
    }
  }

  @Test
  public void testChunkFromDifferentFileContextIsRejectedBeforeWriting() throws Exception {
    EncryptParameter target =
        TestAeadEncryptionProvider.createParameter(
            new byte[16], new byte[EncryptParameter.FILE_CRYPTO_ID_LENGTH]);
    byte[] sourceFileId = new byte[EncryptParameter.FILE_CRYPTO_ID_LENGTH];
    sourceFileId[0] = 1;
    EncryptParameter source =
        TestAeadEncryptionProvider.createParameter(new byte[16], sourceFileId);
    try (TsFileIOWriter writer = new TsFileIOWriter(file, target)) {
      ChunkWriterImpl chunk =
          new ChunkWriterImpl(new MeasurementSchema("s1", TSDataType.INT64), source);
      chunk.write(1, 11L);
      long position = writer.getPos();
      assertThrows(IOException.class, () -> chunk.writeToFileWriter(writer));
      assertEquals(position, writer.getPos());

      TimeChunkWriter timeChunk =
          new TimeChunkWriter(
              "",
              CompressionType.UNCOMPRESSED,
              TSEncoding.PLAIN,
              new PlainEncoder(TSDataType.INT64, 0),
              source);
      timeChunk.write(1);
      timeChunk.sealCurrentPage();
      assertThrows(IOException.class, () -> timeChunk.writeAllPagesOfChunkToTsFile(writer));
      assertEquals(position, writer.getPos());

      ValueChunkWriter valueChunk =
          new ValueChunkWriter(
              "s1",
              CompressionType.UNCOMPRESSED,
              TSDataType.INT64,
              TSEncoding.PLAIN,
              new PlainEncoder(TSDataType.INT64, 0),
              source);
      valueChunk.write(1, 11L, false);
      valueChunk.sealCurrentPage();
      assertThrows(IOException.class, () -> valueChunk.writeAllPagesOfChunkToTsFile(writer, null));
      assertEquals(position, writer.getPos());

      assertThrows(
          IOException.class,
          () ->
              writer.startFlushChunk(
                  "s1",
                  CompressionType.UNCOMPRESSED,
                  TSDataType.INT64,
                  TSEncoding.PLAIN,
                  null,
                  0,
                  0,
                  0,
                  0,
                  null));
      assertEquals(position, writer.getPos());
    } finally {
      source.close();
      target.close();
    }
  }

  private static Pair<PageHeader, ByteBuffer> readSinglePage(Chunk chunk) throws IOException {
    ByteBuffer pageData = chunk.getData().duplicate();
    PageHeader pageHeader = PageHeader.deserializeFrom(pageData, chunk.getChunkStatistic());
    return new Pair<>(pageHeader, ChunkReader.readCompressedPageData(pageHeader, pageData));
  }

  private static List<Pair<PageHeader, ByteBuffer>> readPages(Chunk chunk) throws IOException {
    ByteBuffer pageData = chunk.getData().duplicate();
    List<Pair<PageHeader, ByteBuffer>> pages = new ArrayList<>();
    while (pageData.hasRemaining()) {
      PageHeader pageHeader = PageHeader.deserializeFrom(pageData, chunk.getHeader().getDataType());
      pages.add(new Pair<>(pageHeader, ChunkReader.readCompressedPageData(pageHeader, pageData)));
    }
    return pages;
  }

  private static Pair<PageHeader, ByteBuffer> createCompressedPlaintextPage(
      MeasurementSchema schema) throws IOException {
    ChunkWriterImpl sourceWriter = new ChunkWriterImpl(schema);
    sourceWriter.write(1L, 42L);
    sourceWriter.sealCurrentPage();
    ByteBuffer sourceChunkData = sourceWriter.getByteBuffer();
    ChunkHeader sourceHeader =
        new ChunkHeader(
            schema.getMeasurementName(),
            sourceChunkData.capacity(),
            schema.getType(),
            schema.getCompressor(),
            schema.getEncodingType(),
            sourceWriter.getNumOfPages());
    Chunk sourceChunk =
        new Chunk(sourceHeader, sourceChunkData, null, sourceWriter.getStatistics());
    ByteBuffer sourcePageData = sourceChunk.getData().duplicate();
    PageHeader sourcePageHeader =
        PageHeader.deserializeFrom(sourcePageData, sourceChunk.getChunkStatistic());
    return new Pair<>(
        sourcePageHeader, ChunkReader.readCompressedPageData(sourcePageHeader, sourcePageData));
  }

  public static class LegacyEncryptor implements IEncrypt {
    private final LegacyCryptor cryptor;

    public LegacyEncryptor(byte[] key) {
      this.cryptor = new LegacyCryptor(key);
    }

    @Override
    public IEncryptor getEncryptor() {
      return cryptor;
    }

    @Override
    public IDecryptor getDecryptor() {
      return cryptor;
    }
  }

  private static class LegacyCryptor implements IEncryptor, IDecryptor {
    private final byte[] key;

    private LegacyCryptor(byte[] key) {
      this.key = key.clone();
    }

    @Override
    public byte[] encrypt(byte[] data) {
      return crypt(data, 0, data.length);
    }

    @Override
    public byte[] encrypt(byte[] data, int offset, int size) {
      return crypt(data, offset, size);
    }

    @Override
    public byte[] decrypt(byte[] data) {
      return crypt(data, 0, data.length);
    }

    @Override
    public byte[] decrypt(byte[] data, int offset, int size) {
      return crypt(data, offset, size);
    }

    @Override
    public EncryptionType getEncryptionType() {
      return EncryptionType.AES128;
    }

    private byte[] crypt(byte[] data, int offset, int size) {
      byte[] result = Arrays.copyOfRange(data, offset, offset + size);
      for (int i = 0; i < result.length; i++) {
        result[i] ^= key[i % key.length];
      }
      return result;
    }
  }
}
