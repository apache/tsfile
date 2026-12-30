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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.tsfile.file.metadata.statistics;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.header.PageHeader;
import org.apache.tsfile.utils.ReadWriteForEncodingUtils;
import org.apache.tsfile.utils.ReadWriteIOUtils;

import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

public class TimeStatisticsTest {

  // Unsorted timestamps round-trip through both readers with a single marker followed by count.
  @Test
  public void testFirstLastValuesRoundTrip() throws IOException {
    TimeStatistics statistics = new TimeStatistics();
    statistics.update(20);
    statistics.update(10);
    statistics.update(30);

    assertEquals(Long.valueOf(10), statistics.getMinValue());
    assertEquals(Long.valueOf(30), statistics.getMaxValue());
    assertEquals(Long.valueOf(20), statistics.getFirstValue());
    assertEquals(Long.valueOf(30), statistics.getLastValue());

    ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
    assertEquals(statistics.getSerializedSize(), statistics.serialize(outputStream));
    byte[] serialized = outputStream.toByteArray();
    ByteBuffer prefix = ByteBuffer.wrap(serialized);
    assertEquals(-1, ReadWriteForEncodingUtils.readUnsignedVarInt(prefix));
    assertEquals(3, ReadWriteForEncodingUtils.readUnsignedVarInt(prefix));

    TimeStatistics streamResult =
        (TimeStatistics)
            Statistics.deserialize(new ByteArrayInputStream(serialized), TSDataType.VECTOR);
    assertEquals(statistics, streamResult);
    assertEquals(statistics.hashCode(), streamResult.hashCode());
    assertEquals(Long.valueOf(20), streamResult.getFirstValue());
    assertEquals(Long.valueOf(30), streamResult.getLastValue());

    ByteBuffer buffer = ByteBuffer.wrap(serialized);
    TimeStatistics bufferResult =
        (TimeStatistics) Statistics.deserialize(buffer, TSDataType.VECTOR);
    assertEquals(statistics, bufferResult);
    assertEquals(statistics.hashCode(), bufferResult.hashCode());
    assertEquals(Long.valueOf(20), bufferResult.getFirstValue());
    assertEquals(Long.valueOf(30), bufferResult.getLastValue());
    assertFalse(buffer.hasRemaining());
  }

  // Legacy page sizes must exclude explicit time endpoints added by the current TimeStatistics.
  @Test
  public void testLegacyPageSizeExcludesExplicitTimeEndpoints() throws IOException {
    ByteArrayOutputStream page = new ByteArrayOutputStream();
    ReadWriteForEncodingUtils.writeUnsignedVarInt(8, page);
    ReadWriteForEncodingUtils.writeUnsignedVarInt(8, page);
    ReadWriteForEncodingUtils.writeUnsignedVarInt(1, page);
    ReadWriteIOUtils.write(10L, page);
    ReadWriteIOUtils.write(10L, page);
    ReadWriteIOUtils.write(10L, page);
    byte[] bytes = page.toByteArray();
    PageHeader streamHeader =
        PageHeader.deserializeFrom(new ByteArrayInputStream(bytes), TSDataType.VECTOR, true);
    PageHeader bufferHeader = PageHeader.deserializeFrom(ByteBuffer.wrap(bytes), TSDataType.VECTOR);
    assertEquals(bytes.length - streamHeader.getCompressedSize(), streamHeader.getSerializedSize());
    assertEquals(bytes.length, streamHeader.getSerializedPageSize());
    assertEquals(bytes.length - bufferHeader.getCompressedSize(), bufferHeader.getSerializedSize());
    assertEquals(bytes.length, bufferHeader.getSerializedPageSize());
  }

  // A single-page header omits the chunk statistic even when it came from a legacy layout.
  @Test
  public void testSinglePageHeaderSizeExcludesChunkStatistics() throws IOException {
    ByteArrayOutputStream legacyStatisticsBytes = new ByteArrayOutputStream();
    ReadWriteForEncodingUtils.writeUnsignedVarInt(1, legacyStatisticsBytes);
    ReadWriteIOUtils.write(10L, legacyStatisticsBytes);
    ReadWriteIOUtils.write(10L, legacyStatisticsBytes);
    TimeStatistics legacyStatistics =
        (TimeStatistics)
            Statistics.deserialize(
                new ByteArrayInputStream(legacyStatisticsBytes.toByteArray()), TSDataType.VECTOR);

    ByteArrayOutputStream pageHeaderBytes = new ByteArrayOutputStream();
    ReadWriteForEncodingUtils.writeUnsignedVarInt(8, pageHeaderBytes);
    ReadWriteForEncodingUtils.writeUnsignedVarInt(8, pageHeaderBytes);
    byte[] bytes = pageHeaderBytes.toByteArray();
    PageHeader pageHeader = PageHeader.deserializeFrom(ByteBuffer.wrap(bytes), legacyStatistics);

    assertEquals(bytes.length, pageHeader.getSerializedSize());
  }

  // Legacy statistics contain only count and time bounds, which serve as first and last values.
  @Test
  public void testLegacyLayoutUsesTimeBoundsForFirstAndLast() throws IOException {
    ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
    ReadWriteForEncodingUtils.writeUnsignedVarInt(2, outputStream);
    ReadWriteIOUtils.write(10L, outputStream);
    ReadWriteIOUtils.write(20L, outputStream);

    TimeStatistics streamResult =
        (TimeStatistics)
            Statistics.deserialize(
                new ByteArrayInputStream(outputStream.toByteArray()), TSDataType.VECTOR);
    assertEquals(2, streamResult.getCount());
    assertEquals(Long.valueOf(10), streamResult.getFirstValue());
    assertEquals(Long.valueOf(20), streamResult.getLastValue());

    ByteBuffer buffer = ByteBuffer.wrap(outputStream.toByteArray());
    TimeStatistics bufferResult =
        (TimeStatistics) Statistics.deserialize(buffer, TSDataType.VECTOR);
    assertEquals(Long.valueOf(10), bufferResult.getFirstValue());
    assertEquals(Long.valueOf(20), bufferResult.getLastValue());
    assertFalse(buffer.hasRemaining());
  }

  // Merging out-of-order timestamp ranges preserves the first page's first timestamp and the
  // appended page's last timestamp while keeping chronological time bounds.
  @Test
  public void testWriteOrderMerge() {
    TimeStatistics accumulated = new TimeStatistics();
    accumulated.update(20);
    accumulated.update(10);

    TimeStatistics appended = new TimeStatistics();
    appended.update(1);
    appended.update(3);
    accumulated.mergeStatistics(appended);

    assertEquals(Long.valueOf(1), accumulated.getMinValue());
    assertEquals(Long.valueOf(20), accumulated.getMaxValue());
    assertEquals(Long.valueOf(20), accumulated.getFirstValue());
    assertEquals(Long.valueOf(3), accumulated.getLastValue());
  }

  // Sequences with the same count and time bounds compare equal for reader validation even if
  // their write-order endpoints differ. Full equality distinguishes those endpoints.
  @Test
  public void testEqualityIncludesWriteOrderEndpoints() {
    TimeStatistics firstSequence = new TimeStatistics();
    firstSequence.update(10);
    firstSequence.update(20);
    firstSequence.update(30);

    TimeStatistics secondSequence = new TimeStatistics();
    secondSequence.update(20);
    secondSequence.update(30);
    secondSequence.update(10);

    assertEquals(firstSequence.getCount(), secondSequence.getCount());
    assertEquals(firstSequence.getStartTime(), secondSequence.getStartTime());
    assertEquals(firstSequence.getEndTime(), secondSequence.getEndTime());
    assertNotEquals(firstSequence, secondSequence);
    assertTrue(firstSequence.equalsIgnoringFirstLastValue(secondSequence));
  }
}
