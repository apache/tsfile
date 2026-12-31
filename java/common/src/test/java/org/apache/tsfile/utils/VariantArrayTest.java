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

package org.apache.tsfile.utils;

import org.apache.tsfile.enums.TSDataType;

import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.function.IntPredicate;
import java.util.stream.IntStream;

import static org.apache.tsfile.enums.TSDataType.BLOB;
import static org.apache.tsfile.enums.TSDataType.DATE;
import static org.apache.tsfile.enums.TSDataType.DOUBLE;
import static org.apache.tsfile.enums.TSDataType.INT32;
import static org.apache.tsfile.enums.TSDataType.OBJECT;
import static org.apache.tsfile.enums.TSDataType.STRING;
import static org.apache.tsfile.enums.TSDataType.TEXT;
import static org.apache.tsfile.enums.TSDataType.TIMESTAMP;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class VariantArrayTest {
  private static final byte NULL = -1;
  private static final byte END = -2;

  @Test
  public void testCopyToTypedRange() {
    VariantArray a = new VariantArray(7);
    a.setInt(0, 1);
    a.setDouble(1, 1.5);
    a.setInt(2, 2, DATE);
    a.setInt(3, 3);
    a.setInt(4, 4);
    a.setInt(5, 5);
    int[] dest = {-1, 0, 0, 0, 0, -1};
    a.copyTo(2, dest, 1, 4);
    assertArrayEquals(new int[] {-1, 2, 3, 4, 5, -1}, dest);

    a.swap(3, 4);
    a.copyTo(2, dest, 1, 4);
    assertArrayEquals(new int[] {-1, 2, 4, 3, 5, -1}, dest);
    a.clear(3);
    a.setInt(3, 8);
    a.copyTo(2, dest, 1, 4);
    assertArrayEquals(new int[] {-1, 2, 8, 3, 5, -1}, dest);
  }

  @Test
  public void testCopyToPhysicalGroups() {
    VariantArray a = new VariantArray(12);
    Binary x = new Binary("x", StandardCharsets.UTF_8);
    Binary y = new Binary("y", StandardCharsets.UTF_8);
    a.setBoolean(0, true);
    a.setBoolean(1, false);
    a.setInt(2, 2);
    a.setInt(3, 3, DATE);
    a.setLong(4, 4L);
    a.setLong(5, 5L, TIMESTAMP);
    a.setFloat(6, 6.5f);
    a.setFloat(7, 7.5f);
    a.setDouble(8, 8.5);
    a.setDouble(9, 9.5);
    a.setBinary(10, x, STRING);
    a.setBinary(11, y, TEXT);
    Object[] targets = {
      new boolean[2], new int[2], new long[2], new float[2], new double[2], new Binary[2]
    };
    for (int i = 0; i < targets.length; i++) {
      a.copyTo(2 * i, targets[i], 0, 2);
    }
    assertArrayEquals(new boolean[] {true, false}, (boolean[]) targets[0]);
    assertArrayEquals(new int[] {2, 3}, (int[]) targets[1]);
    assertArrayEquals(new long[] {4L, 5L}, (long[]) targets[2]);
    assertArrayEquals(new float[] {6.5f, 7.5f}, (float[]) targets[3], 0);
    assertArrayEquals(new double[] {8.5, 9.5}, (double[]) targets[4], 0);
    assertSame(x, ((Binary[]) targets[5])[0]);
    assertThrows(ArrayStoreException.class, () -> a.copyTo(10, new Object[2], 0, 2));
    for (int i = 0; i < targets.length; i++) {
      a.swap(2 * i, 2 * i + 1);
      a.copyTo(2 * i, targets[i], 0, 2);
    }
    assertArrayEquals(new boolean[] {false, true}, (boolean[]) targets[0]);
    assertArrayEquals(new int[] {3, 2}, (int[]) targets[1]);
    assertArrayEquals(new long[] {5L, 4L}, (long[]) targets[2]);
    assertArrayEquals(new float[] {7.5f, 6.5f}, (float[]) targets[3], 0);
    assertArrayEquals(new double[] {9.5, 8.5}, (double[]) targets[4], 0);
    assertSame(y, ((Binary[]) targets[5])[0]);
    assertSame(x, ((Binary[]) targets[5])[1]);
  }

  @Test
  public void testCopyToChecksBoundsAndDestinationBeforeWriting() {
    VariantArray a = new VariantArray(3);
    a.setInt(0, 1);
    a.setInt(2, 3);
    int[] dest = {9, 8, 7};
    a.copyTo(3, dest, 3, 0);
    assertThrows(IndexOutOfBoundsException.class, () -> a.copyTo(1, dest, 0, 3));
    assertThrows(IndexOutOfBoundsException.class, () -> a.copyTo(0, dest, 2, 2));
    assertThrows(ArrayStoreException.class, () -> a.copyTo(0, new long[1], 0, 1));
    assertArrayEquals(new int[] {9, 8, 7}, dest);
  }

  @Test
  public void testCopyToStopsAtInvalidRow() {
    VariantArray a = new VariantArray(3);
    a.setInt(0, 1);
    a.setInt(2, 3);
    int[] dest = {9, 8, 7, 6};
    assertThrows(IllegalArgumentException.class, () -> a.copyTo(0, dest, 1, 3));
    assertArrayEquals(new int[] {9, 1, 7, 6}, dest);

    a.setBoolean(1, true);
    a.swap(0, 2);
    assertThrows(IllegalArgumentException.class, () -> a.copyTo(0, dest, 1, 3));
    assertArrayEquals(new int[] {9, 3, 7, 6}, dest);
  }

  @Test
  public void testLenientGetters() {
    VariantArray a = new VariantArray(8);
    a.setBoolean(0, true);
    a.setInt(1, 7);
    a.setInt(2, 20260715, DATE);
    a.setLong(3, 9L);
    a.setLong(4, 1000L, TIMESTAMP);
    a.setFloat(5, 1.5F);
    a.setDouble(6, 2.5);
    Binary text = new Binary("s", StandardCharsets.UTF_8);
    a.setBinary(7, text, STRING);

    assertEquals(7, a.getAsInt(1));
    assertEquals(9, a.getAsInt(3));
    assertEquals(1, a.getAsInt(5));
    assertEquals(2, a.getAsInt(6));

    assertEquals(7L, a.getAsLong(1));
    assertEquals(20260715L, a.getAsLong(2));
    assertEquals(9L, a.getAsLong(3));
    assertEquals(1000L, a.getAsLong(4));
    assertEquals(1L, a.getAsLong(5));
    assertEquals(2L, a.getAsLong(6));

    assertEquals(7.0F, a.getAsFloat(1), 0);
    assertEquals(9.0F, a.getAsFloat(3), 0);
    assertEquals(1.5F, a.getAsFloat(5), 0);
    assertEquals(2.5F, a.getAsFloat(6), 0);

    assertEquals(7.0D, a.getAsDouble(1), 0);
    assertEquals(20260715.0D, a.getAsDouble(2), 0);
    assertEquals(9.0D, a.getAsDouble(3), 0);
    assertEquals(1000.0D, a.getAsDouble(4), 0);
    assertEquals(1.5D, a.getAsDouble(5), 0);
    assertEquals(2.5D, a.getAsDouble(6), 0);

    assertEquals(new Binary("true", StandardCharsets.UTF_8), a.getAsBinary(0));
    assertEquals(new Binary("7", StandardCharsets.UTF_8), a.getAsBinary(1));
    assertEquals(
        new Binary(TSDataType.getDateStringValue(20260715), StandardCharsets.UTF_8),
        a.getAsBinary(2));
    assertEquals(new Binary("9", StandardCharsets.UTF_8), a.getAsBinary(3));
    assertEquals(new Binary("1000", StandardCharsets.UTF_8), a.getAsBinary(4));
    assertEquals(new Binary("1.5", StandardCharsets.UTF_8), a.getAsBinary(5));
    assertEquals(new Binary("2.5", StandardCharsets.UTF_8), a.getAsBinary(6));
    assertSame(text, a.getAsBinary(7));

    assertThrows(IllegalArgumentException.class, () -> a.getAsInt(0));
    assertThrows(IllegalArgumentException.class, () -> a.getAsInt(7));
    assertThrows(IllegalArgumentException.class, () -> a.getAsDouble(7));
    a.clear(1);
    assertThrows(IllegalArgumentException.class, () -> a.getAsInt(1));
    assertThrows(IllegalArgumentException.class, () -> a.getAsBinary(1));
  }

  @Test
  public void testBinaryAccounting() {
    Binary small = new Binary(new byte[1]);
    Binary large = new Binary(new byte[257]);
    VariantArray a = new VariantArray(8);
    a.setBinary(0, small, STRING);
    a.setBinary(1, large, BLOB);
    a.setBinary(2, small, TEXT);
    a.enableRandomAccessUpdates();
    long initial = a.ramBytesUsed();
    a.setBinary(0, large, OBJECT);
    assertEquals(initial + large.ramBytesUsed() - small.ramBytesUsed(), a.ramBytesUsed());
    a.clear(1);
    assertSame(small, a.getBinary(2));
    assertEquals(initial - small.ramBytesUsed(), a.ramBytesUsed());
    a.swap(0, 2);
    a.clear(0);
    a.clear(2);
    assertEquals(initial - 2 * small.ramBytesUsed() - large.ramBytesUsed(), a.ramBytesUsed());
  }

  @Test
  public void testBinaryAccountingAfterCopies() {
    VariantArray a = new VariantArray(8);
    Binary x = new Binary(new byte[3]);
    Binary y = new Binary(new byte[100]);
    a.setBinary(0, x, TEXT);
    a.setBinary(1, y, STRING);
    a.setInt(2, 7);
    a.appendFrom(a, 0, 3);
    a.appendFrom(a, 1);
    a.setLong(6, 9);
    long expected = 2 * (x.ramBytesUsed() + y.ramBytesUsed());
    assertBinaryDelta(a.copyOf(12), expected);
    assertBinaryDelta(a.copyOfRange(1, 4), x.ramBytesUsed() + y.ramBytesUsed());
    assertBinaryDelta(
        a.copyPositions(new int[] {1, 0, 1}), x.ramBytesUsed() + 2 * y.ramBytesUsed());
    IntPredicate mask = i -> i == 1;
    ByteBuffer data = ByteBuffer.allocate(a.serializedSize(0, 7, mask));
    a.serialize(0, 7, mask, data);
    data.flip();
    assertBinaryDelta(VariantArray.deserialize(data, 7, mask), expected - y.ramBytesUsed());
    assertBinaryDelta(a, expected);
  }

  // These small arrays retain their buffers and release only the binary payloads.
  private static void assertBinaryDelta(VariantArray a, long bytes) {
    long before = a.ramBytesUsed();
    a.reset();
    assertEquals(bytes, before - a.ramBytesUsed());
  }

  @Test
  public void testBinarySelectionAndConstantTimeAccounting() {
    int[] calls = {0};
    Binary x =
        new Binary(new byte[19]) {
          @Override
          public long ramBytesUsed() {
            calls[0]++;
            return super.ramBytesUsed();
          }
        };
    Binary y = new Binary(new byte[73]);
    VariantArray a = new VariantArray(2);
    a.setBinary(0, x, TEXT);
    a.setBinary(1, y, BLOB);
    a.swap(0, 1);
    int before = calls[0];
    long bytes = a.ramBytesUsed();
    assertEquals(bytes, a.ramBytesUsed());
    VariantArray copy = a.copyOf(2);
    copy.appendFrom(a, 0, 2);
    copy.ramBytesUsed();
    assertEquals(before, calls[0]);
    VariantArray selected = a.copyPositions(new int[] {-1, 1, 0, 1}, 1, 3);
    assertEquals(TEXT, selected.getValueType(0));
    assertEquals(BLOB, selected.getValueType(1));
    assertSame(y, selected.getBinary(1));
    assertSame(x, selected.getBinary(2));
    assertBinaryDelta(selected, 2 * x.ramBytesUsed() + y.ramBytesUsed());
    assertBinaryDelta(copy, 2 * (x.ramBytesUsed() + y.ramBytesUsed()));
  }

  @Test
  public void testPositionEqualsAndHashRow() {
    VariantArray a = new VariantArray(18);
    a.setBoolean(0, false);
    a.setBoolean(1, true);
    a.setInt(2, Integer.MIN_VALUE);
    a.setInt(3, Integer.MAX_VALUE);
    a.setLong(4, Long.MIN_VALUE);
    a.setLong(5, Long.MAX_VALUE);
    a.setFloat(6, -0.0f);
    a.setFloat(7, 0.0f);
    a.setDouble(8, Double.POSITIVE_INFINITY);
    a.setDouble(9, Double.NaN);
    a.setBinary(10, new Binary(new byte[] {127}), TEXT);
    a.setBinary(11, new Binary(new byte[] {-1}), TEXT);
    a.setLong(12, Long.MAX_VALUE, TIMESTAMP);
    a.setInt(13, Integer.MAX_VALUE, DATE);
    a.setBinary(14, new Binary(new byte[] {-1}), STRING);
    a.setDouble(15, Double.longBitsToDouble(0x7ff8000000000001L));
    a.setBinary(16, new Binary(new byte[] {-1}), STRING);
    a.setValue(17, null);
    assertTrue(a.positionEquals(9, a, 15));
    assertEquals(a.hashRow(9), a.hashRow(15));
    assertTrue(a.positionEquals(14, a, 16));
    assertEquals(a.hashRow(14), a.hashRow(16));
    assertFalse(a.positionEquals(17, a, 0));
    assertFalse(a.positionEquals(0, a, 17));
    VariantArray b = a.copyOf(18);
    b.swap(0, 17);
    for (int i = 0; i < 18; i++) {
      int j = i == 0 ? 17 : i == 17 ? 0 : i;
      assertTrue(a.positionEquals(i, b, j));
      assertEquals(a.hashRow(i), b.hashRow(j));
    }
    for (int i = 0; i < 15; i++) {
      for (int k = 0; k < 15; k++) {
        assertEquals(i == k, a.positionEquals(i, a, k));
      }
    }
  }

  @Test
  public void testPositionEqualsRequiresMatchingTypes() {
    VariantArray a = new VariantArray(6);
    a.setInt(0, 1);
    a.setLong(1, 1L);
    a.setFloat(2, 1f);
    a.setDouble(3, 1d);
    for (int i = 1; i < 4; i++) {
      assertFalse(a.positionEquals(0, a, i));
    }
    a.setDouble(4, -0.0d);
    a.setDouble(5, 0.0d);
    assertFalse(a.positionEquals(4, a, 5));
  }

  @Test
  public void testSwapWithTrailingVacancies() {
    VariantArray a = new VariantArray(4);
    a.setInt(0, 42);
    a.swap(2, 3);
    assertEquals(1, a.getRowCount());
    a.swap(0, 3);
    assertTrue(a.isVacant(0));
    assertEquals(42, a.getInt(3));
    assertEquals(4, a.getRowCount());
  }

  @Test
  public void testSetValuePreservesLogicalTypes() throws Exception {
    VariantArray a = new VariantArray(6);
    a.setValue(0, TsPrimitiveType.getByType(TIMESTAMP, 123L), TIMESTAMP);
    assertEquals(TIMESTAMP, a.getValueType(0));
    assertEquals(123L, a.getLong(0));

    TSDataType[] types = {TEXT, STRING, BLOB, OBJECT};
    for (int i = 0; i < types.length; i++) {
      Binary value = new Binary(new byte[] {(byte) i});
      a.setValue(i + 1, TsPrimitiveType.getByType(types[i], value), types[i]);
      assertEquals(types[i], a.getValueType(i + 1));
      assertEquals(value, a.getBinary(i + 1));
    }
    a.setValue(5, TsPrimitiveType.getByType(DATE, 20261010));
    assertEquals(DATE, a.getValueType(5));
    checkRoundTrip(a, 0, 6, i -> false);

    assertThrows(
        IllegalArgumentException.class,
        () -> a.setValue(0, TsPrimitiveType.getByType(INT32, 7), TIMESTAMP));
    assertEquals(TIMESTAMP, a.getValueType(0));
    assertEquals(123L, a.getLong(0));
    a.setValue(0, null, TIMESTAMP);
    assertNull(a.getValueType(0));
    a.setValue(1, null);
    assertNull(a.getValueType(1));
  }

  @Test
  public void testTabletMaskAndLogicalTypes() throws Exception {
    VariantArray a = new VariantArray(16);
    a.setBoolean(0, false);
    a.setInt(1, 20261010);
    a.setInt(2, 20261010, DATE);
    a.setLong(3, 42);
    a.setLong(4, 42, TIMESTAMP);
    a.setFloat(5, -0.0f);
    a.setDouble(6, 3.5);
    a.setBinary(7, new Binary(new byte[0]), TEXT);
    a.setBinary(8, new Binary(new byte[] {42}), STRING);
    a.setBinary(9, new Binary(new byte[] {42}), BLOB);
    a.setBinary(10, new Binary(new byte[] {42}), OBJECT);
    a.setInt(11, 100);
    BitMap mask = new BitMap(16);
    mask.mark(11);
    mask.mark(12);
    checkRoundTrip(a, 0, 13, mask::isMarked);
    assertEquals(100, a.getInt(11));
    assertEquals(DATE, a.getValueType(2));
    assertEquals(TIMESTAMP, a.getValueType(4));
    assertEquals(OBJECT, a.getValueType(10));
  }

  @Test
  public void testRangeSerializationMatchesGatheredBlock() throws Exception {
    VariantArray source = new VariantArray(4096);
    for (int i = 0; i < source.capacity(); i++) {
      source.setInt(i, i);
    }
    source.setBinary(10, new Binary(new byte[] {4, 5}), STRING);
    source.setDouble(3000, -1.25);
    source.setBoolean(3001, true);
    source.setLong(3002, 123L, TIMESTAMP);
    source.setFloat(3003, 4.5f);
    source.swap(3004, 3005);
    source.clear(12);
    IntPredicate mask = row -> row == 12 || row % 17 == 0;
    for (List<int[]> ranges :
        List.of(
            List.<int[]>of(),
            List.of(new int[] {10, 14}),
            List.of(new int[] {12, 13}, new int[] {13, 13}),
            List.of(new int[] {2500, 4096}, new int[] {9, 2400}, new int[] {9, 12}))) {
      int[] rows = ranges.stream().flatMapToInt(r -> IntStream.range(r[0], r[1])).toArray();
      VariantArray gathered = source.copyPositions(rows);
      IntPredicate gatheredMask = i -> mask.test(rows[i]);
      ByteBuffer expected =
          ByteBuffer.allocate(gathered.serializedSize(0, rows.length, gatheredMask));
      gathered.serialize(0, rows.length, gatheredMask, expected);

      ByteArrayOutputStream actual = new ByteArrayOutputStream();
      source.serialize(ranges, mask, new DataOutputStream(actual));
      assertEquals(actual.size(), source.serializedSize(ranges, mask));
      assertArrayEquals(expected.array(), actual.toByteArray());
    }
  }

  @Test
  public void testColumnSliceAndNulls() throws Exception {
    VariantArray a = new VariantArray(8);
    a.setDouble(0, 1);
    a.setInt(2, 0);
    a.setInt(3, 2);
    boolean[] nulls = {false, true, false, false, true};
    IntPredicate mask = i -> nulls[1 + i];
    checkRoundTrip(a, 1, 4, mask);
    assertEquals(14, a.serializedSize(1, 4, mask));
    checkRoundTrip(a, 0, 8, i -> true);
    checkRoundTrip(a, 8, 0, i -> false);
    assertEquals(9, a.serializedSize(0, 8, i -> true));
  }

  private static void checkRoundTrip(VariantArray a, int start, int length, IntPredicate mask)
      throws Exception {
    int size = a.serializedSize(start, length, mask);
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    a.serialize(start, length, mask, new DataOutputStream(bytes));
    DataInputStream input = new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()));
    VariantArray decoded = VariantArray.deserialize(input, length, mask);
    assertEquals(0, input.available());
    assertEquals(length, decoded.getRowCount());
    for (int i = 0; i < length; i++) {
      if (mask.test(i)) {
        assertNull(decoded.getValueType(i));
      } else {
        assertTrue(a.positionEquals(start + i, decoded, i));
      }
    }
    for (ByteBuffer buffer :
        new ByteBuffer[] {ByteBuffer.allocate(size + 2), ByteBuffer.allocateDirect(size + 2)}) {
      buffer.order(ByteOrder.LITTLE_ENDIAN);
      buffer.position(1);
      a.serialize(start, length, mask, buffer);
      assertEquals(size + 1, buffer.position());
      assertEquals(ByteOrder.LITTLE_ENDIAN, buffer.order());
      byte[] actual = new byte[size];
      buffer.position(1);
      buffer.get(actual);
      assertArrayEquals(bytes.toByteArray(), actual);
      buffer.position(1);
      VariantArray b = VariantArray.deserialize(buffer, length, mask);
      assertEquals(size + 1, buffer.position());
      assertEquals(ByteOrder.LITTLE_ENDIAN, buffer.order());
      assertEquals(length, b.getRowCount());
      for (int i = 0; i < length; i++) {
        assertEquals(mask.test(i) ? null : a.getValueType(start + i), b.getValueType(i));
        assertEquals(mask.test(i) ? null : a.getObject(start + i), b.getObject(i));
      }
    }
  }

  @Test
  public void testCopyAndOverlap() {
    VariantArray a = new VariantArray(0);
    a.ensureCapacity(5);
    a.setInt(0, 3);
    a.setBoolean(2, true);
    a.setLong(3, 42, TIMESTAMP);
    VariantArray b = a.copyPositions(new int[] {3, 1, 2, 2, 0});
    a.copyFrom(a, 0, 1, 4);
    assertEquals(3, a.getInt(1));
    assertNull(a.getObject(2));
    assertTrue(a.getBoolean(3));
    assertEquals(TIMESTAMP, a.getValueType(4));
    assertEquals(42, a.getLong(4));
    a.copyFrom(a, 1, 0, 4);
    a.swap(0, 1);
    assertNull(a.getObject(0));
    assertEquals(3, a.getInt(1));
    assertEquals(3, a.copyOfRange(1, 2).getInt(0));
    a.reset();
    assertEquals(TIMESTAMP, b.getValueType(0));
    b.clear(2);
    assertTrue(b.getBoolean(3));
    assertNull(b.copyOf(8).getObject(7));
    assertEquals(2, b.copyOf(2).capacity());
    assertNull(a.getObject(1));
  }

  @Test
  public void testDenseSlotsAndTypeChecks() throws Exception {
    VariantArray a = new VariantArray(5);
    a.setInt(0, 10);
    a.setInt(1, 11);
    a.setInt(2, 12, DATE);
    a.setInt(0, 22);
    assertEquals(22, a.getInt(0));
    long unindexed = a.ramBytesUsed();
    a.setInt(0, 20261011, DATE);
    assertEquals(DATE, a.getValueType(0));
    assertEquals(unindexed, a.ramBytesUsed());
    a.clear(1);
    assertTrue(a.ramBytesUsed() > unindexed);
    assertEquals(DATE, a.getValueType(2));
    assertEquals(12, a.getInt(2));
    a.setInt(3, 33);
    checkRoundTrip(a, 0, 4, i -> i == 1);
    a.setBinary(4, new Binary(new byte[100]), BLOB);
    long before = a.ramBytesUsed();
    a.reset();
    assertEquals(0, a.getRowCount());
    assertTrue(a.ramBytesUsed() < before);
    a.setBoolean(0, false);
    assertFalse(a.getBoolean(0));
  }

  @Test
  public void testAppendAndCopyPositions() throws Exception {
    VariantArray a = new VariantArray(12);
    Binary binary = new Binary(new byte[] {1, 2});
    a.setBoolean(0, true);
    a.setInt(1, 42);
    a.setInt(2, 20261010, DATE);
    a.setLong(3, 123, TIMESTAMP);
    a.setFloat(4, 1.5f);
    a.setDouble(5, 2.5);
    a.setBinary(6, binary, STRING);
    a.setValue(7, null);
    a.swap(1, 2);
    VariantArray b = a.copyOf(10);
    assertEquals(8, b.getRowCount());
    b.appendFrom(a, 0, 8);
    b.appendFrom(b, 0, 16);
    b.appendFrom(a, 1, 6);
    assertEquals(38, b.getRowCount());
    for (int i = 0; i < 38; i++) {
      int from = i < 32 ? i % 8 : i - 31;
      assertEquals(a.getValueType(from), b.getValueType(i));
      assertEquals(a.getObject(from), b.getObject(i));
    }
    assertSame(binary, b.getBinary(14));
    b.setInt(2, 999);
    assertEquals(42, a.getInt(2));
    assertEquals(42, b.getInt(10));
    checkRoundTrip(b, 0, 38, i -> i % 8 == 7);
    VariantArray c = b.copyPositions(new int[] {-1, 6, 1, 6, 7, -1}, 1, 4);
    assertSame(binary, c.getBinary(0));
    assertEquals(DATE, c.getValueType(1));
    assertSame(binary, c.getBinary(2));
    assertNull(c.getObject(3));
    assertEquals(4, c.getRowCount());
    a.copyFrom(b, 1, 0, 2);
    assertEquals(DATE, a.getValueType(0));
    assertEquals(999, a.getInt(1));
  }

  @Test
  public void testTopKReplacements() throws Exception {
    int k = 128;
    VariantArray input = new VariantArray(9);
    input.setInt(0, 1);
    input.setInt(1, 20261010, DATE);
    input.setBoolean(2, true);
    input.setDouble(3, 0.25);
    input.setFloat(4, 2.5f);
    input.setLong(5, 42, TIMESTAMP);
    input.setBinary(6, new Binary(new byte[] {6}), STRING);
    input.setBinary(7, new Binary(new byte[] {7}), BLOB);
    input.setValue(8, null);

    for (boolean eager : new boolean[] {false, true}) {
      VariantArray top = new VariantArray(k);
      if (eager) {
        top.enableRandomAccessUpdates();
      }
      int[] source = new int[k];
      for (int i = 0; i < k; i++) {
        top.appendFrom(input, 0);
      }
      Random random = new Random(42);
      for (int i = 0; i < 20000; i++) {
        int row = random.nextInt(k);
        int from = random.nextInt(9);
        top.copyFrom(input, from, row, 1);
        source[row] = from;
        if (i % 64 == 0) {
          int other = random.nextInt(k);
          top.swap(row, other);
          source[row] = source[other];
          source[other] = from;
        }
        if (i % 256 == 0 || i == 19999) {
          for (int j = 0; j < k; j++) {
            assertEquals(input.getValueType(source[j]), top.getValueType(j));
            assertEquals(input.getObject(source[j]), top.getObject(j));
          }
        }
      }
      assertEquals(k, top.getRowCount());
      assertEquals(k, top.capacity());
      checkRoundTrip(top, 0, k, i -> source[i] == 8);
    }
  }

  @Test
  public void testOwnersAfterAppendSwapAndReset() throws Exception {
    VariantArray a = new VariantArray(3);
    a.setInt(0, 10);
    a.setInt(1, 20);
    a.setInt(2, 30);
    a.enableRandomAccessUpdates();
    a.enableRandomAccessUpdates();
    a.appendFrom(a, 0, 3);
    a.appendFrom(a, 1, 2);
    a.appendFrom(a, 2, 1);
    a.swap(0, 8);
    a.setDouble(1, 1.5);
    assertEquals(30, a.getInt(0));
    a.clear(2);
    assertEquals(30, a.getInt(7));
    a.clear(3);
    assertEquals(20, a.getInt(6));
    a.setBinary(4, new Binary(new byte[1024]), BLOB);
    long retained = a.ramBytesUsed();
    a.setLong(4, 777);
    assertTrue(a.ramBytesUsed() < retained);
    assertEquals(30, a.getInt(5));
    checkRoundTrip(a, 0, 9, i -> i == 2 || i == 3);
    a.reset();
    a.appendFrom(a, 0, 3);
    a.setLong(1, 12);
    a.setLong(2, 13);
    a.setBoolean(1, false);
    assertEquals(13, a.getLong(2));
    checkRoundTrip(a, 0, 3, i -> i == 0);
  }

  @Test
  public void testSingleRowAppend() throws Exception {
    VariantArray a = new VariantArray(4);
    a.setInt(0, 1, DATE);
    a.setLong(2, 123, TIMESTAMP);
    VariantArray dst = new VariantArray(0);
    dst.appendFrom(a, 2);
    dst.appendFrom(a, 1);
    dst.appendFrom(a, 0);
    dst.appendFrom(dst, 0);
    assertEquals(4, dst.getRowCount());
    assertEquals(TIMESTAMP, dst.getValueType(0));
    assertNull(dst.getObject(1));
    assertEquals(DATE, dst.getValueType(2));
    assertEquals(123, dst.getLong(3));
    assertThrows(IndexOutOfBoundsException.class, () -> dst.appendFrom(a, 4));
    assertEquals(4, dst.getRowCount());
    checkRoundTrip(dst, 0, 4, i -> i == 1);
  }

  @Test
  public void testClearAtAppendPositionReservesNullRow() {
    VariantArray a = new VariantArray(3);
    a.setInt(0, 7);
    a.clear(a.getRowCount());
    assertEquals(2, a.getRowCount());

    a.appendFrom(a, 0);
    assertNull(a.getValueType(1));
    assertEquals(7, a.getInt(2));

    a.clear(2);
    assertNull(a.getValueType(2));
    assertEquals(3, a.getRowCount());
  }

  @Test
  public void testAppendIncludingUnusedRows() {
    VariantArray a = new VariantArray(9);
    a.setInt(0, 1);
    a.setInt(1, 2);
    a.appendFrom(a, 1, 3);
    assertEquals(2, a.getInt(2));
    assertNull(a.getObject(3));
    assertNull(a.getObject(4));
    a.appendFrom(a, 0, 0);
    assertEquals(5, a.getRowCount());
    a.reset();
    a.appendFrom(a, 0, 3);
    assertEquals(3, a.getRowCount());
    assertNull(a.getObject(2));
  }

  @Test
  public void testRandomRangeAppends() throws Exception {
    Random random = new Random(123);
    VariantArray src = new VariantArray(64);
    for (int i = 0; i < 64; i++) {
      switch (random.nextInt(4)) {
        case 0 -> src.setInt(i, i);
        case 1 -> src.setLong(i, i, TIMESTAMP);
        case 2 -> src.setDouble(i, i);
        default -> src.setValue(i, null);
      }
    }
    for (int i = 0; i < 64; i++) {
      src.swap(i, random.nextInt(64));
    }
    VariantArray dst = new VariantArray(0);
    for (int i = 0; i < 100; i++) {
      int from = random.nextInt(64);
      int length = random.nextInt(65 - from);
      int start = dst.getRowCount();
      dst.appendFrom(src, from, length);
      assertEquals(start + length, dst.getRowCount());
      for (int j = 0; j < length; j++) {
        assertEquals(src.getValueType(from + j), dst.getValueType(start + j));
        assertEquals(src.getObject(from + j), dst.getObject(start + j));
      }
    }
    checkRoundTrip(dst, 0, dst.getRowCount(), i -> dst.getValueType(i) == null);
  }

  @Test
  public void testGroupValuesFollowRowOrder() throws Exception {
    VariantArray a = new VariantArray(8);
    a.setInt(0, 100);
    a.setDouble(1, 2.5);
    a.setInt(2, 200, DATE);
    a.swap(0, 2);
    ByteBuffer data = ByteBuffer.allocate(a.serializedSize(0, 3, i -> false));
    a.serialize(0, 3, i -> false, data);
    ByteBuffer expected = ByteBuffer.allocate(22);
    expected.put(DATE.getType()).put(DOUBLE.getType()).put(INT32.getType());
    expected.put(INT32.getType()).putInt(200).putInt(100);
    expected.put(DOUBLE.getType()).putDouble(2.5).put(END);
    assertArrayEquals(expected.array(), data.array());
    checkRoundTrip(a, 0, 3, i -> false);
    assertEquals(200, a.getInt(0));
    assertEquals(100, a.getInt(2));
  }

  @Test
  public void testGroupHeadersAndBlockBoundary() {
    ByteBuffer data = ByteBuffer.allocate(32);
    data.put(DATE.getType()).put(DOUBLE.getType()).put(NULL);
    data.put(DOUBLE.getType()).putDouble(2.5);
    data.put(INT32.getType()).putInt(42).put(END);
    data.put(END).flip(); // Empty block.
    VariantArray a = VariantArray.deserialize(data, 3);
    assertEquals(DATE, a.getValueType(0));
    assertEquals(42, a.getInt(0));
    assertEquals(2.5, a.getDouble(1), 0);
    assertNull(a.getValueType(2));
    assertEquals(0, VariantArray.deserialize(data, 0).getRowCount());
    assertFalse(data.hasRemaining());
  }

  @Test
  public void testRejectInvalidTypeCodesAndGroups() {
    byte int32Code = INT32.getType();
    // Unsupported row type codes, missing, unknown, aliased, unexpected or duplicate groups,
    // a value for an all-null column and an invalid boolean.
    for (byte[] bytes :
        new byte[][] {
          {END, END},
          {TSDataType.VECTOR.getType(), END},
          {TSDataType.UNKNOWN.getType(), END},
          {TSDataType.VARIANT.getType(), END},
          {int32Code, END},
          {int32Code, 99},
          {int32Code, DATE.getType()},
          {int32Code, DOUBLE.getType()},
          {int32Code, int32Code, 0, 0, 0, 7, int32Code},
          {NULL, int32Code},
          {0, 0, 2, END}
        }) {
      ByteBuffer data = ByteBuffer.wrap(bytes);
      assertThrows(IllegalArgumentException.class, () -> VariantArray.deserialize(data, 1));
      assertEquals(0, data.position());
      DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes));
      assertThrows(IllegalArgumentException.class, () -> VariantArray.deserialize(in, 1));
    }
  }

  @Test
  public void testRecheckOrderAfterSwap() throws Exception {
    VariantArray a = new VariantArray(4);
    a.setInt(0, 10);
    a.setDouble(1, 1.5);
    a.setInt(2, 12, DATE);
    a.setInt(3, 13);
    a.swap(0, 1);
    checkRoundTrip(a, 0, 4, i -> false);
    a.swap(2, 3);
    checkRoundTrip(a, 0, 3, i -> false);
    checkRoundTrip(a, 0, 4, i -> false);
    a.swap(2, 3);
    checkRoundTrip(a, 0, 4, i -> false);
    a.swap(1, 2);
    checkRoundTrip(a, 0, 4, i -> false);
  }

  @Test
  public void testFillGapAndMoveTail() throws Exception {
    VariantArray a = new VariantArray(4);
    a.setInt(2, 12);
    a.setInt(1, 11);
    a.setInt(0, 10);
    checkRoundTrip(a, 0, 3, i -> false);
    a.reset();
    for (int i = 0; i < 4; i++) {
      a.setInt(i, i);
    }
    a.clear(0);
    checkRoundTrip(a, 0, 4, i -> i == 0);
    a.setDouble(2, 12.5);
    checkRoundTrip(a, 0, 4, i -> i == 0);
  }

  @Test
  public void testPermutedSliceAcrossTypeCodeAndBitmapBoundaries() throws Exception {
    VariantArray a = new VariantArray(520);
    for (int i = 0; i < 520; i++) {
      if (i % 3 == 0) {
        a.setLong(i, i, TIMESTAMP);
      } else {
        a.setInt(i, i);
      }
    }
    a.swap(3, 131);
    a.swap(66, 67);
    for (int length : new int[] {63, 64, 65, 255, 256, 257, 515}) {
      checkRoundTrip(a, 3, length, i -> i % 11 == 1);
    }
  }

  @Test
  public void testTruncatedPayload() {
    VariantArray a = new VariantArray(8);
    a.setBoolean(0, true);
    a.setInt(1, 42);
    a.setLong(2, 43);
    a.setFloat(3, 1.5f);
    a.setDouble(4, 2.5);
    a.setBinary(5, new Binary(new byte[] {1, 2, 3, 4}), BLOB);
    a.setBinary(6, new Binary(new byte[] {5}), STRING);
    IntPredicate mask = i -> i == 7;
    ByteBuffer data = ByteBuffer.allocate(a.serializedSize(0, 8, mask));
    a.serialize(0, 8, mask, data);
    data.flip();
    for (int limit = data.capacity() - 1; limit >= 0; limit--) {
      data.limit(limit);
      assertThrows(IllegalArgumentException.class, () -> VariantArray.deserialize(data, 8, mask));
      assertEquals(0, data.position());
    }
  }

  @Test
  public void testCapacityLimit() {
    VariantArray a = new VariantArray(1);
    a.setInt(0, 7);
    for (int capacity : new int[] {-1, Integer.MAX_VALUE - 7}) {
      assertThrows(IllegalArgumentException.class, () -> new VariantArray(capacity));
      assertThrows(IllegalArgumentException.class, () -> a.ensureCapacity(capacity));
      assertThrows(IllegalArgumentException.class, () -> a.copyOf(capacity));
    }
    assertEquals(1, a.capacity());
    assertEquals(7, a.getInt(0));
  }

  @Test
  public void testRejectedInputs() {
    VariantArray a = new VariantArray(2);
    a.setInt(0, 7);
    for (TSDataType type :
        new TSDataType[] {DOUBLE, TSDataType.VECTOR, TSDataType.UNKNOWN, TSDataType.VARIANT}) {
      assertThrows(IllegalArgumentException.class, () -> a.setInt(0, 5, type));
    }
    assertThrows(IllegalArgumentException.class, () -> a.getLong(0));
    assertThrows(IndexOutOfBoundsException.class, () -> a.copyFrom(a, 0, 1, 2));
    assertThrows(IllegalArgumentException.class, () -> a.serializedSize(0, 2, i -> false));
    assertEquals(7, a.getInt(0));
    ByteBuffer input =
        ByteBuffer.wrap(new byte[] {STRING.getType(), TEXT.getType(), 127, -1, -1, -1, END});
    assertThrows(
        IllegalArgumentException.class, () -> VariantArray.deserialize(input, 1, i -> false));
    assertEquals(0, input.position());
  }

  @Test
  public void testSlicePositionsAndEquality() {
    VariantArray a = new VariantArray(7);
    a.setInt(1, 7);
    a.setInt(2, 7, DATE);
    a.setBinary(4, new Binary(new byte[] {9}), TEXT);
    int[] positions = {-1, 3, 0, 1, 1, 2, -1};
    VariantArray copy = a.copyPositions(1, positions, 1, 5);
    for (int i = 0; i < 5; i++) {
      assertTrue(a.positionEquals(1 + positions[i + 1], copy, i));
    }
    assertFalse(copy.positionEquals(1, copy, 2));
    assertThrows(IndexOutOfBoundsException.class, () -> a.copyPositions(1, positions, 0, 1));
    assertThrows(
        IndexOutOfBoundsException.class,
        () -> a.copyPositions(1, new int[] {Integer.MAX_VALUE}, 0, 1));
    VariantArray binary = a.copyPositions(new int[] {4, 4});
    assertEquals(TEXT, binary.copyPositions(1, new int[] {0}, 0, 1).getValueType(0));
  }

  @Test
  public void testExactCopiesAndReset() {
    VariantArray a = new VariantArray(4096);
    for (int i = 0; i < 4096; i++) {
      a.setDouble(i, i);
    }
    VariantArray copy = a.copyOfRange(1, 514);
    assertEquals(a.copyOf(513).ramBytesUsed(), copy.ramBytesUsed());
    assertEquals(a.copyPositions(new int[513]).ramBytesUsed(), copy.ramBytesUsed());
    assertEquals(513.0, copy.getDouble(512), 0);
    copy.appendFrom(a, 1);
    assertEquals(1.0, copy.getDouble(513), 0);
    a.reset();
    long retained = a.ramBytesUsed();
    a.setInt(1, 7);
    a.reset();
    assertTrue(a.ramBytesUsed() < retained);
    a.setDouble(0, 42);
    assertEquals(42.0, a.getDouble(0), 0);
  }

  @Test
  public void testCanonicalNullAndStreamValidation() throws Exception {
    byte[] data = {NULL, 0, 0, 0, END};
    VariantArray a = VariantArray.deserialize(ByteBuffer.wrap(data), 2);
    assertNull(a.getValueType(0));
    assertFalse(a.getBoolean(1));
    DataInputStream input = new DataInputStream(new ByteArrayInputStream(data));
    VariantArray copy = VariantArray.deserialize(input, 2);
    assertNull(copy.getValueType(0));
    assertFalse(copy.getBoolean(1));
    ByteBuffer out = ByteBuffer.allocate(data.length);
    a.serialize(0, 2, i -> i == 0, out);
    assertArrayEquals(data, out.array());
    assertThrows(
        IllegalArgumentException.class,
        () -> VariantArray.deserialize(ByteBuffer.wrap(data), 2, i -> false));
    assertThrows(
        IllegalArgumentException.class,
        () -> VariantArray.deserialize(ByteBuffer.wrap(data), 2, i -> true));
    byte[] truncated = {TEXT.getType(), TEXT.getType(), 127, -1, -1, -1};
    assertThrows(
        EOFException.class,
        () ->
            VariantArray.deserialize(
                new DataInputStream(new ByteArrayInputStream(truncated)), 1, i -> false));
  }

  @Test
  public void testBulkStreamGroupsWithAndWithoutNulls() throws Exception {
    int rows = 5 * 8201;
    VariantArray a = new VariantArray(rows);
    for (int i = 0; i < rows; i += 5) {
      a.setInt(i, i);
      a.setLong(i + 1, -(long) i);
      a.setFloat(i + 2, Float.intBitsToFloat(0x7fc00001));
      a.setDouble(i + 3, Double.longBitsToDouble(0x7ff8000000000001L));
      a.setBoolean(i + 4, (i & 1) == 0);
    }
    checkRoundTrip(a, 0, rows, i -> false);
    checkRoundTrip(a, 0, rows, i -> i % 257 == 0);
  }

  @Test
  public void testFixedWidthStreamUsesBulkIO() throws Exception {
    VariantArray a = new VariantArray(4097);
    for (int i = 0; i < a.capacity(); i++) {
      a.setLong(i, i);
    }
    class CountingOutput extends ByteArrayOutputStream {
      int calls;

      @Override
      public void write(int value) {
        calls++;
        super.write(value);
      }

      @Override
      public void write(byte[] bytes, int off, int len) {
        calls++;
        super.write(bytes, off, len);
      }
    }
    CountingOutput out = new CountingOutput();
    a.serialize(0, a.capacity(), i -> false, new DataOutputStream(out));
    assertTrue(out.calls < 16);
    class CountingInput extends ByteArrayInputStream {
      int calls;

      CountingInput(byte[] data) {
        super(data);
      }

      @Override
      public int read() {
        calls++;
        return super.read();
      }

      @Override
      public int read(byte[] bytes, int off, int len) {
        calls++;
        return super.read(bytes, off, len);
      }
    }
    CountingInput in = new CountingInput(out.toByteArray());
    VariantArray decoded = VariantArray.deserialize(new DataInputStream(in), a.capacity());
    assertTrue(in.calls < 16);
    assertEquals(4096, decoded.getLong(4096));
  }

  @Test
  public void testDistinctGroupErrors() {
    byte code = INT32.getType();
    Set<String> messages = new HashSet<>();
    for (byte[] bytes :
        new byte[][] {
          {code, END},
          {code, 99},
          {code, DOUBLE.getType()},
          {code, code, 0, 0, 0, 1, code},
          {code, code, 0}
        }) {
      IllegalArgumentException error =
          assertThrows(
              IllegalArgumentException.class,
              () -> VariantArray.deserialize(ByteBuffer.wrap(bytes), 1));
      assertTrue(messages.add(error.getMessage()));
    }
  }

  @Test
  public void testMaskedGroupsAndRawBits() throws Exception {
    VariantArray a = new VariantArray(9);
    a.setInt(0, 123);
    a.setDouble(1, Double.longBitsToDouble(0x7ff8000000000001L));
    a.setFloat(2, Float.intBitsToFloat(0x7fc00001));
    a.setBinary(3, new Binary(new byte[] {1, 2}), BLOB);
    a.setBoolean(4, true);
    a.setInt(5, 5, DATE);
    a.setLong(6, 6, TIMESTAMP);
    a.setInt(7, 7);
    a.swap(0, 7);
    checkRoundTrip(a, 1, 7, i -> i == 6);
    checkRoundTrip(a, 0, 9, i -> i == 8);
  }

  @Test
  public void testNullTypeDoesNotReplaceRow() {
    VariantArray a = new VariantArray(1);
    a.setLong(0, 7);
    assertThrows(IllegalArgumentException.class, () -> a.setInt(0, 1, null));
    assertThrows(
        IllegalArgumentException.class, () -> a.setBinary(0, new Binary(new byte[0]), null));
    assertEquals(7, a.getLong(0));
  }

  @Test
  public void testOwnersAcrossGroupGrowth() throws Exception {
    VariantArray a = new VariantArray(0);
    a.enableRandomAccessUpdates();
    VariantArray block = new VariantArray(3);
    block.setInt(0, 1);
    block.setDouble(1, 2);
    block.setBinary(2, new Binary(new byte[] {3}), TEXT);
    for (int i = 0; i < 90; i++) {
      a.appendFrom(block, 0, 3);
    }
    for (int i = 0; i < 270; i++) {
      a.setLong(i, i);
      assertEquals(i, a.getLong(i));
    }
    for (int i = 0; i < 270; i += 2) {
      a.clear(i);
    }
    for (int i = 1; i < 270; i += 2) {
      assertEquals(i, a.getLong(i));
    }
    checkRoundTrip(a, 0, 270, i -> i % 2 == 0);
  }

  @Test
  public void testLazyOwnerGrowthAfterLargeBatch() {
    int n = 65536;
    VariantArray block = new VariantArray(n);
    for (int i = 0; i < n; i++) {
      block.setInt(i, i);
    }
    for (int mode = 0; mode < 3; mode++) {
      VariantArray a = block.copyOf(n);
      a.reset();
      a.enableRandomAccessUpdates();
      long before = a.ramBytesUsed();
      if (mode == 0) {
        a.setInt(0, 1);
      } else if (mode == 1) {
        a.appendFrom(block, 1);
      } else {
        a.appendFrom(block, 1, 2);
      }
      assertTrue(a.ramBytesUsed() - before < n);
      assertEquals(1, a.getInt(0));
      a.appendFrom(block, 3, 1024);
      a.clear(0);
      assertEquals(1026, a.getInt(a.getRowCount() - 1));
    }
  }

  @Test
  public void testTruncatedStreamHeader() throws Exception {
    byte[] block = new byte[18002]; // 9000 BOOLEAN type codes, group header, 9000 values, end.
    block[block.length - 1] = END;
    for (int bytes : new int[] {0, 1, 8999, 9000, 9001, 18000, 18001}) {
      DataInputStream in = new DataInputStream(new ByteArrayInputStream(block, 0, bytes));
      assertThrows(EOFException.class, () -> VariantArray.deserialize(in, 9000, i -> false));
    }
    DataInputStream empty = new DataInputStream(new ByteArrayInputStream(new byte[0]));
    assertThrows(
        EOFException.class,
        () -> VariantArray.deserialize(empty, Integer.MAX_VALUE - 8, i -> false));
    assertThrows(
        IllegalArgumentException.class, () -> VariantArray.deserialize(empty, -1, i -> false));
    VariantArray a = new VariantArray(9000);
    a.setInt(8999, 42);
    checkRoundTrip(a, 0, 9000, i -> i != 8999);
  }

  @Test
  public void testFailedAppendDoesNotPublishSlots() throws Exception {
    boolean[] fail = {false};
    Binary payload =
        new Binary(new byte[] {7}) {
          @Override
          public long ramBytesUsed() {
            if (fail[0]) {
              throw new IllegalStateException();
            }
            return super.ramBytesUsed();
          }
        };
    VariantArray source = new VariantArray(4);
    source.setInt(0, 42);
    source.setBinary(1, payload, STRING);
    source.setBinary(2, new Binary(new byte[] {3}), TEXT);
    source.swap(0, 2);
    for (boolean indexed : new boolean[] {true, false}) {
      VariantArray a = new VariantArray(8);
      if (indexed) {
        a.enableRandomAccessUpdates();
      }
      a.setInt(0, 5);
      fail[0] = true;
      assertThrows(IllegalStateException.class, () -> a.appendFrom(source, 1));
      assertNull(a.getValueType(1));
      assertEquals(1, a.getRowCount());
      assertThrows(IllegalStateException.class, () -> a.appendFrom(source, 0, 2));
      assertEquals(1, a.getRowCount());
      assertEquals(5, a.getInt(0));
      long failedBytes = a.ramBytesUsed();
      assertThrows(IllegalStateException.class, () -> a.appendFrom(source, 0, 2));
      assertEquals(failedBytes, a.ramBytesUsed());
      assertNull(a.getValueType(1));
      assertNull(a.getValueType(2));
      fail[0] = false;
      a.appendFrom(source, 0, 2);
      assertSame(payload, a.getBinary(2));
      a.clear(0);
      assertEquals(3, a.getBinary(1).getValues()[0]);
      ByteBuffer out = ByteBuffer.allocate(a.serializedSize(0, 3, i -> i == 0));
      a.serialize(0, 3, i -> i == 0, out);
      out.flip();
      VariantArray decoded = VariantArray.deserialize(out, 3, i -> i == 0);
      assertTrue(a.positionEquals(2, decoded, 2));
      a.reset();
      a.setDouble(1, 7);
      assertEquals(7, a.getDouble(1), 0);
    }
  }

  @Test
  public void testAppendPermutedSharedGroup() throws Exception {
    VariantArray block = new VariantArray(3);
    block.setInt(0, 7);
    block.setInt(1, 20261010, DATE);
    block.setInt(2, 9);
    block.swap(0, 2);
    VariantArray a = new VariantArray(1);
    a.enableRandomAccessUpdates();
    a.setInt(0, 11);
    a.appendFrom(block, 0, 3);
    a.appendFrom(a, 0, 4);
    checkRoundTrip(a, 0, 8, i -> false);
    for (int i = 0; i < 4; i++) {
      assertTrue(a.positionEquals(i, a, i + 4));
    }
    a.clear(0);
    assertEquals(9, a.getInt(5));
    assertEquals(DATE, a.getValueType(6));
    assertEquals(20261010, a.getInt(6));
    assertEquals(7, a.getInt(7));
  }
}
