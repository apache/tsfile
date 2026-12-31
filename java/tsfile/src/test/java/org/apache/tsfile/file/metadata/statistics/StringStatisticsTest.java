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
package org.apache.tsfile.file.metadata.statistics;

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.header.PageHeader;
import org.apache.tsfile.read.filter.factory.ValueFilterApi;
import org.apache.tsfile.utils.Binary;

import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;

public class StringStatisticsTest {

  @Test
  public void testUpdate() {
    Statistics<Binary> binaryStats = new BinaryStatistics();
    binaryStats.updateStats(new Binary("aaa", TSFileConfig.STRING_CHARSET));
    assertFalse(binaryStats.isEmpty());
    binaryStats.updateStats(new Binary("bbb", TSFileConfig.STRING_CHARSET));
    assertFalse(binaryStats.isEmpty());
    assertEquals("aaa", binaryStats.getFirstValue().getStringValue(TSFileConfig.STRING_CHARSET));
    assertEquals("bbb", binaryStats.getLastValue().getStringValue(TSFileConfig.STRING_CHARSET));
  }

  // Null updates initialize first/last values and sort before strings without replacing a larger
  // max.
  @Test
  public void testNullValueSortsBeforeStrings() throws IOException {
    StringStatistics statistics = new StringStatistics();

    statistics.update(1, null);
    assertFalse(statistics.isEmpty());
    assertNull(statistics.getMinValue());
    assertNull(statistics.getMaxValue());
    assertNull(statistics.getFirstValue());
    assertNull(statistics.getLastValue());
    assertEquals(16, statistics.getStatsSize());
    statistics.getRetainedSizeInBytes();

    Binary stringValue = new Binary("", TSFileConfig.STRING_CHARSET);
    statistics.update(2, stringValue);
    assertNull(statistics.getMinValue());
    assertEquals(stringValue, statistics.getMaxValue());
    assertNull(statistics.getFirstValue());
    assertEquals(stringValue, statistics.getLastValue());

    statistics.update(3, null);
    assertNull(statistics.getMinValue());
    assertEquals(stringValue, statistics.getMaxValue());
    assertNull(statistics.getFirstValue());
    assertNull(statistics.getLastValue());

    ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
    statistics.serialize(outputStream);
    Statistics<?> restoredStatistics =
        Statistics.deserialize(
            new ByteArrayInputStream(outputStream.toByteArray()), TSDataType.STRING);
    assertEquals(statistics, restoredStatistics);
  }

  // A real string equal to the upper bound must survive pruning when the lower bound is null.
  @Test
  public void testNullMinimumDoesNotPruneMatchingString() {
    StringStatistics statistics = new StringStatistics();
    Binary value = new Binary("a", TSFileConfig.STRING_CHARSET);
    statistics.update(1, null);
    statistics.update(2, value);
    assertFalse(
        ValueFilterApi.eq(0, value, TSDataType.STRING).canSkip(new PageHeader(1, 1, statistics)));
  }

  // A Binary with null backing bytes uses the null marker and remains equal after deserialization.
  @Test
  public void testNullBinaryValueEqualityAfterRoundTrip() throws IOException {
    StringStatistics statistics = new StringStatistics();
    statistics.update(1, new Binary((byte[]) null));

    ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
    statistics.serialize(outputStream);
    Statistics<?> restoredStatistics =
        Statistics.deserialize(
            new ByteArrayInputStream(outputStream.toByteArray()), TSDataType.STRING);

    assertEquals(statistics, restoredStatistics);
    assertEquals(statistics.hashCode(), restoredStatistics.hashCode());
  }

  @Test
  public void testTextStatisticsAcceptNullBinaryAfterRoundTrip() throws IOException {
    BinaryStatistics statistics = new BinaryStatistics();
    statistics.update(1, new Binary((byte[]) null));

    assertEquals(8, statistics.getStatsSize());
    statistics.getRetainedSizeInBytes();

    ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
    statistics.serialize(outputStream);
    Statistics<?> restoredStatistics =
        Statistics.deserialize(
            new ByteArrayInputStream(outputStream.toByteArray()), TSDataType.TEXT);
    assertEquals(statistics, restoredStatistics);
    assertEquals(statistics.hashCode(), restoredStatistics.hashCode());
  }

  @Test
  public void testMerge() {
    Statistics<Binary> stringStats1 = new BinaryStatistics();
    stringStats1.setStartTime(0);
    stringStats1.setEndTime(2);
    Statistics<Binary> stringStats2 = new BinaryStatistics();
    stringStats2.setStartTime(3);
    stringStats2.setEndTime(5);

    stringStats1.updateStats(new Binary("aaa", TSFileConfig.STRING_CHARSET));
    stringStats1.updateStats(new Binary("ccc", TSFileConfig.STRING_CHARSET));

    stringStats2.updateStats(new Binary("ddd", TSFileConfig.STRING_CHARSET));

    Statistics<Binary> stringStats3 = new BinaryStatistics();
    stringStats3.mergeStatistics(stringStats1);
    assertFalse(stringStats3.isEmpty());
    assertEquals("aaa", stringStats3.getFirstValue().getStringValue(TSFileConfig.STRING_CHARSET));
    assertEquals("ccc", stringStats3.getLastValue().getStringValue(TSFileConfig.STRING_CHARSET));

    stringStats3.mergeStatistics(stringStats2);
    assertEquals("aaa", stringStats3.getFirstValue().getStringValue(TSFileConfig.STRING_CHARSET));
    assertEquals("ddd", stringStats3.getLastValue().getStringValue(TSFileConfig.STRING_CHARSET));

    Statistics<Binary> stringStats4 = new BinaryStatistics();
    stringStats4.setStartTime(0);
    stringStats4.setEndTime(5);
    Statistics<Binary> stringStats5 = new BinaryStatistics();
    stringStats5.setStartTime(1);
    stringStats5.setEndTime(4);

    stringStats4.updateStats(new Binary("eee", TSFileConfig.STRING_CHARSET));
    stringStats4.updateStats(new Binary("fff", TSFileConfig.STRING_CHARSET));

    stringStats5.updateStats(new Binary("ggg", TSFileConfig.STRING_CHARSET));

    stringStats3.mergeStatistics(stringStats4);
    assertEquals("eee", stringStats3.getFirstValue().getStringValue(TSFileConfig.STRING_CHARSET));
    assertEquals("fff", stringStats3.getLastValue().getStringValue(TSFileConfig.STRING_CHARSET));

    stringStats3.mergeStatistics(stringStats5);
    assertEquals("eee", stringStats3.getFirstValue().getStringValue(TSFileConfig.STRING_CHARSET));
    assertEquals("fff", stringStats3.getLastValue().getStringValue(TSFileConfig.STRING_CHARSET));
  }
}
