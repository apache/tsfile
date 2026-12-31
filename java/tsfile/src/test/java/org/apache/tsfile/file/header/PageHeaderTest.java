/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.tsfile.file.header;

import org.apache.tsfile.constant.TestConstant;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.statistics.BinaryStatistics;
import org.apache.tsfile.file.metadata.statistics.Statistics;
import org.apache.tsfile.file.metadata.statistics.StringStatistics;
import org.apache.tsfile.file.metadata.utils.TestHelper;
import org.apache.tsfile.file.metadata.utils.Utils;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.ReadWriteForEncodingUtils;

import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.Serializable;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.util.Arrays;

public class PageHeaderTest {
  public static final int UNCOMPRESSED_SIZE = 123456;
  public static final int COMPRESSED_SIZE = 100000;
  public static final int NUM_OF_VALUES = 10000;
  public static final long MAX_TIMESTAMO = 523372036854775806L;
  public static final long MIN_TIMESTAMO = 423372036854775806L;
  public static final TSDataType DATA_TYPE = TSDataType.INT64;
  private final String PATH = TestConstant.BASE_OUTPUT_PATH.concat("outputPageHeader.tsfile");

  @Before
  public void setUp() {}

  @After
  public void tearDown() {
    File file = new File(PATH);
    if (file.exists()) {
      Assert.assertTrue(file.delete());
    }
  }

  @Test
  public void testWriteIntoFile() {
    PageHeader header = TestHelper.createTestPageHeader();
    serialized(header);
    PageHeader readHeader = deSerialized();
    Utils.isPageHeaderEqual(header, readHeader);
    serialized(readHeader);
  }

  // An empty page serializes only its zero uncompressed-size marker.
  @Test
  public void testEmptyPageSerializedSize() {
    PageHeader header = PageHeader.deserializeFrom(ByteBuffer.wrap(new byte[] {0}), DATA_TYPE);

    Assert.assertEquals(ReadWriteForEncodingUtils.varIntSize(0), header.getSerializedSize());
    Assert.assertEquals(header.getSerializedSize(), header.getSerializedPageSize());
  }

  @Test
  public void testDeserializeBinaryStatisticsFromInputStream() throws IOException {
    BinaryStatistics textStats = new BinaryStatistics();
    textStats.update(1L, new Binary(new byte[] {65, 66}));
    textStats.update(2L, new Binary(new byte[] {65, 66, 67, 68}));
    assertTruncatedBinaryPageHeaderRejected(textStats, TSDataType.TEXT, 4);

    StringStatistics stringStats = new StringStatistics();
    stringStats.update(1L, new Binary(new byte[] {65, 65, 65}));
    stringStats.update(2L, new Binary(new byte[] {65, 65}));
    stringStats.update(3L, new Binary(new byte[] {65, 66, 67, 68}));
    assertTruncatedBinaryPageHeaderRejected(stringStats, TSDataType.STRING, 4);

    BinaryStatistics emptyTextStats = new BinaryStatistics();
    emptyTextStats.update(1L, Binary.EMPTY_VALUE);
    assertCompleteBinaryPageHeaderRoundTrip(emptyTextStats, TSDataType.TEXT);

    StringStatistics emptyStringStats = new StringStatistics();
    emptyStringStats.update(1L, Binary.EMPTY_VALUE);
    assertCompleteBinaryPageHeaderRoundTrip(emptyStringStats, TSDataType.STRING);
  }

  private void assertTruncatedBinaryPageHeaderRejected(
      Statistics<? extends Serializable> stats, TSDataType dataType, int finalValueLength)
      throws IOException {
    byte[] encoded = assertCompleteBinaryPageHeaderRoundTrip(stats, dataType);
    for (int missing = 1; missing <= finalValueLength; missing++) {
      byte[] truncated = Arrays.copyOf(encoded, encoded.length - missing);
      Assert.assertThrows(
          EOFException.class,
          () -> PageHeader.deserializeFrom(new ByteArrayInputStream(truncated), dataType, true));
      Assert.assertThrows(
          BufferUnderflowException.class,
          () -> PageHeader.deserializeFrom(ByteBuffer.wrap(truncated), dataType));
    }
  }

  private byte[] assertCompleteBinaryPageHeaderRoundTrip(
      Statistics<? extends Serializable> stats, TSDataType dataType) throws IOException {
    PageHeader header = new PageHeader(10, 10, stats);
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    header.serializeTo(out);
    byte[] encoded = out.toByteArray();

    InputStream oneByteAtATime =
        new ByteArrayInputStream(encoded) {
          @Override
          public synchronized int read(byte[] b, int off, int len) {
            return super.read(b, off, Math.min(len, 1));
          }
        };
    PageHeader fromStream = PageHeader.deserializeFrom(oneByteAtATime, dataType, true);
    PageHeader fromBuffer = PageHeader.deserializeFrom(ByteBuffer.wrap(encoded), dataType);
    assertBinaryPageHeaderEqual(header, fromStream);
    assertBinaryPageHeaderEqual(header, fromBuffer);
    return encoded;
  }

  private void assertBinaryPageHeaderEqual(PageHeader expected, PageHeader actual) {
    Assert.assertEquals(expected.getUncompressedSize(), actual.getUncompressedSize());
    Assert.assertEquals(expected.getCompressedSize(), actual.getCompressedSize());
    Assert.assertEquals(expected.getNumOfValues(), actual.getNumOfValues());
    Assert.assertEquals(expected.getStartTime(), actual.getStartTime());
    Assert.assertEquals(expected.getEndTime(), actual.getEndTime());
    Assert.assertEquals(expected.getStatistics(), actual.getStatistics());
  }

  private PageHeader deSerialized() {
    FileInputStream fis = null;
    PageHeader header = null;
    try {
      fis = new FileInputStream(new File(PATH));
      header = PageHeader.deserializeFrom(fis, DATA_TYPE, true);
      return header;
    } catch (IOException e) {
      e.printStackTrace();
    } finally {
      if (fis != null) {
        try {
          fis.close();
        } catch (IOException e) {
          e.printStackTrace();
        }
      }
    }
    return header;
  }

  private void serialized(PageHeader header) {
    File file = new File(PATH);
    if (file.exists()) {
      Assert.assertTrue(file.delete());
    }
    FileOutputStream fos = null;
    try {
      fos = new FileOutputStream(file);
      header.serializeTo(fos);
    } catch (IOException e) {
      e.printStackTrace();
    } finally {
      if (fos != null) {
        try {
          fos.close();
        } catch (IOException e) {
          e.printStackTrace();
        }
      }
    }
  }
}
