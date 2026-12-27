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
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;

import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.lang.reflect.Array;
import java.util.Random;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;

/** Verifies the field-hoisted batch statistics loops produce the same state as scalar updates. */
public class StatisticsBatchParityTest {

  private static final long[] TIMESTAMPS = {
    100L, 101L, 105L, 102L, 110L, 90L, 120L, 121L, 122L, 123L, 124L, 125L
  };

  @Test
  public void testBooleanBatchParity() throws IOException {
    boolean[] values = {
      true, false, true, false, false, true, true, true, false, false, true, false
    };
    compareAll(TSDataType.BOOLEAN, values);
  }

  @Test
  public void testIntBatchParity() throws IOException {
    int[] values = {5, -3, 0, 7, 7, -100, 1000, 0, 5, -3, 9, 9};
    compareAll(TSDataType.INT32, values);
  }

  @Test
  public void testLongBatchParity() throws IOException {
    long[] values = {5L, -3L, 0L, 7L, 7L, -100L, 1000L, 0L, 5L, -3L, 9L, 9L};
    compareAll(TSDataType.INT64, values);
  }

  @Test
  public void testFloatBatchParity() throws IOException {
    float[] values = {5.5f, -3.25f, 0f, 7f, 7f, -100.5f, 1000f, 0f, 5.5f, -3.25f, 9f, 9f};
    compareAll(TSDataType.FLOAT, values);
  }

  @Test
  public void testDoubleBatchParity() throws IOException {
    double[] values = {5.5, -3.25, 0, 7, 7, -100.5, 1000, 0, 5.5, -3.25, 9, 9};
    compareAll(TSDataType.DOUBLE, values);
  }

  @Test
  public void testStringBatchParity() throws IOException {
    compareAll(TSDataType.STRING, binaryValues());
  }

  @Test
  public void testBinaryBatchParity() throws IOException {
    compareAll(TSDataType.TEXT, binaryValues());
  }

  private static Binary[] binaryValues() {
    String[] strings = {"b", "a", "", "zz", "zz", "c", "m", "a", "b", "zzzz", "0", "a"};
    Binary[] values = new Binary[strings.length];
    for (int i = 0; i < strings.length; i++) {
      values[i] = new Binary(strings[i], TSFileConfig.STRING_CHARSET);
    }
    return values;
  }

  private static void compareAll(TSDataType type, Object values) throws IOException {
    compare(type, values, nullBitmap(Array.getLength(values)), true);
    compare(type, values, nullBitmap(Array.getLength(values)), false);
    compare(type, values, null, true);
    compare(type, values, null, false);
    // Different null pattern, including leading positions.
    BitMap leadingNulls = new BitMap(Array.getLength(values));
    leadingNulls.mark(0);
    leadingNulls.mark(1);
    leadingNulls.mark(Array.getLength(values) - 1);
    compare(type, values, leadingNulls, true);
  }

  private static void compare(TSDataType type, Object values, BitMap bitMap, boolean useBitmap)
      throws IOException {
    Statistics<?> expected = Statistics.getStatsByType(type);
    Statistics<?> actual = Statistics.getStatsByType(type);
    int length = Array.getLength(values);
    for (int i = 0; i < length; i++) {
      boolean isNull = bitMap != null && bitMap.isMarked(i);
      if (!isNull) {
        updateScalar(expected, TIMESTAMPS[i], Array.get(values, i));
      }
    }
    if (useBitmap) {
      updateBitmap(actual, type, values, bitMap);
    } else {
      boolean[] isNull = new boolean[length];
      if (bitMap != null) {
        for (int i = 0; i < length; i++) {
          isNull[i] = bitMap.isMarked(i);
        }
      }
      updateIsNull(actual, type, values, isNull);
    }
    assertArrayEquals(serialize(expected), serialize(actual));
    assertEquals(expected.getStartTime(), actual.getStartTime());
    assertEquals(expected.getEndTime(), actual.getEndTime());
    assertEquals(expected.getCount(), actual.getCount());
  }

  @SuppressWarnings({"rawtypes", "unchecked"})
  private static void updateScalar(Statistics<?> stats, long time, Object value) {
    if (value instanceof Boolean) {
      ((Statistics) stats).update(time, (boolean) (Boolean) value);
    } else if (value instanceof Integer) {
      ((Statistics) stats).update(time, (int) (Integer) value);
    } else if (value instanceof Long) {
      ((Statistics) stats).update(time, (long) (Long) value);
    } else if (value instanceof Float) {
      ((Statistics) stats).update(time, (float) (Float) value);
    } else if (value instanceof Double) {
      ((Statistics) stats).update(time, (double) (Double) value);
    } else {
      ((Statistics) stats).update(time, (Binary) value);
    }
  }

  @SuppressWarnings({"rawtypes", "unchecked"})
  private static void updateIsNull(
      Statistics<?> stats, TSDataType type, Object values, boolean[] isNull) {
    int length = Array.getLength(values);
    Statistics raw = stats;
    switch (type) {
      case BOOLEAN -> raw.updateBatch(TIMESTAMPS, (boolean[]) values, isNull, length, 0);
      case INT32 -> raw.updateBatch(TIMESTAMPS, (int[]) values, isNull, length, 0);
      case INT64 -> raw.updateBatch(TIMESTAMPS, (long[]) values, isNull, length, 0);
      case FLOAT -> raw.updateBatch(TIMESTAMPS, (float[]) values, isNull, length, 0);
      case DOUBLE -> raw.updateBatch(TIMESTAMPS, (double[]) values, isNull, length, 0);
      default -> raw.updateBatch(TIMESTAMPS, (Binary[]) values, isNull, length, 0);
    }
  }

  @SuppressWarnings({"rawtypes", "unchecked"})
  private static void updateBitmap(
      Statistics<?> stats, TSDataType type, Object values, BitMap bitMap) {
    int length = Array.getLength(values);
    Statistics raw = stats;
    switch (type) {
      case BOOLEAN -> raw.updateBatch(TIMESTAMPS, (boolean[]) values, bitMap, 0, length, 0);
      case INT32 -> raw.updateBatch(TIMESTAMPS, (int[]) values, bitMap, 0, length, 0);
      case INT64 -> raw.updateBatch(TIMESTAMPS, (long[]) values, bitMap, 0, length, 0);
      case FLOAT -> raw.updateBatch(TIMESTAMPS, (float[]) values, bitMap, 0, length, 0);
      case DOUBLE -> raw.updateBatch(TIMESTAMPS, (double[]) values, bitMap, 0, length, 0);
      default -> raw.updateBatch(TIMESTAMPS, (Binary[]) values, bitMap, 0, length, 0);
    }
  }

  private static BitMap nullBitmap(int length) {
    BitMap bitMap = new BitMap(length);
    Random random = new Random(0xBA7C4L);
    for (int i = 0; i < length; i++) {
      if (random.nextBoolean() || i == 3 || i == 7) {
        bitMap.mark(i);
      }
    }
    return bitMap;
  }

  private static byte[] serialize(Statistics<?> stats) throws IOException {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    stats.serialize(out);
    return out.toByteArray();
  }
}
