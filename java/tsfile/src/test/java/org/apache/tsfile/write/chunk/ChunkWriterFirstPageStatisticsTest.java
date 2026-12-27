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

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.apache.tsfile.write.writer.TsFileIOWriter;

import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.nio.ByteBuffer;
import java.nio.file.Files;

public class ChunkWriterFirstPageStatisticsTest {

  private static final MeasurementSchema SCHEMA =
      new MeasurementSchema("s", TSDataType.INT32, TSEncoding.PLAIN, CompressionType.UNCOMPRESSED);

  @Test
  public void testSinglePageOutputIsIndependentOfExpectedPageCount() {
    ChunkWriterImpl expected = new ChunkWriterImpl(SCHEMA);
    ChunkWriterImpl hinted = new ChunkWriterImpl(SCHEMA);
    hinted.setExpectedPageCount(2);
    for (int i = 0; i < 10; i++) {
      expected.write(i, i);
      hinted.write(i, i);
    }
    expected.sealCurrentPage();
    hinted.sealCurrentPage();

    Assert.assertEquals(1, expected.getNumOfPages());
    Assert.assertEquals(1, hinted.getNumOfPages());
    Assert.assertArrayEquals(toBytes(expected.getByteBuffer()), toBytes(hinted.getByteBuffer()));
    Assert.assertEquals(expected.getSerializedChunkSize(), hinted.getSerializedChunkSize());
  }

  @Test
  public void testMultiPageOutputIsIndependentOfExpectedPageCount() {
    ChunkWriterImpl expected = new ChunkWriterImpl(SCHEMA);
    ChunkWriterImpl hinted = new ChunkWriterImpl(SCHEMA);
    hinted.setExpectedPageCount(2);
    for (int i = 0; i < 40_000; i++) {
      expected.write(i, i);
      hinted.write(i, i);
    }
    expected.sealCurrentPage();
    hinted.sealCurrentPage();

    Assert.assertTrue(expected.getNumOfPages() > 1);
    Assert.assertEquals(expected.getNumOfPages(), hinted.getNumOfPages());
    Assert.assertArrayEquals(toBytes(expected.getByteBuffer()), toBytes(hinted.getByteBuffer()));
    Assert.assertEquals(expected.getSerializedChunkSize(), hinted.getSerializedChunkSize());
  }

  @Test
  public void testSinglePageFileOutputIsIndependentOfExpectedPageCount() throws Exception {
    Assert.assertArrayEquals(writeChunkToFile(false), writeChunkToFile(true));
  }

  private static byte[] writeChunkToFile(boolean hinted) throws Exception {
    ChunkWriterImpl writer = new ChunkWriterImpl(SCHEMA);
    if (hinted) {
      writer.setExpectedPageCount(2);
    }
    for (int i = 0; i < 10; i++) {
      writer.write(i, i);
    }
    writer.sealCurrentPage();

    File file = File.createTempFile("chunk-first-page-", ".tsfile");
    try {
      try (TsFileIOWriter fileWriter = new TsFileIOWriter(file)) {
        fileWriter.startChunkGroup(IDeviceID.Factory.DEFAULT_FACTORY.create("root.sg.d1"));
        writer.writeToFileWriter(fileWriter);
        fileWriter.endChunkGroup();
      }
      return Files.readAllBytes(file.toPath());
    } finally {
      file.delete();
    }
  }

  private static byte[] toBytes(ByteBuffer buffer) {
    ByteBuffer duplicate = buffer.duplicate();
    byte[] bytes = new byte[duplicate.remaining()];
    duplicate.get(bytes);
    return bytes;
  }
}
