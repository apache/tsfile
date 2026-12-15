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

import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Random;
import java.util.function.IntPredicate;

import static org.apache.tsfile.enums.TSDataType.BLOB;
import static org.apache.tsfile.enums.TSDataType.DATE;
import static org.apache.tsfile.enums.TSDataType.DOUBLE;
import static org.apache.tsfile.enums.TSDataType.OBJECT;
import static org.apache.tsfile.enums.TSDataType.STRING;
import static org.apache.tsfile.enums.TSDataType.TEXT;
import static org.apache.tsfile.enums.TSDataType.TIMESTAMP;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class VariantArrayTest {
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
  public void testColumnSliceAndNulls() throws Exception {
    VariantArray a = new VariantArray(8);
    a.setDouble(0, 1);
    a.setInt(2, 0);
    a.setInt(3, 2);
    boolean[] nulls = {false, true, false, false, true};
    IntPredicate mask = i -> nulls[1 + i];
    checkRoundTrip(a, 1, 4, mask);
    assertEquals(28, a.serializedSize(1, 4, mask));
    checkRoundTrip(a, 0, 8, i -> true);
    checkRoundTrip(a, 8, 0, i -> false);
    assertEquals(40, a.serializedSize(0, 8, i -> true));
  }

  private static void checkRoundTrip(VariantArray a, int start, int length, IntPredicate mask)
      throws Exception {
    int size = a.serializedSize(start, length, mask);
    ByteBuffer buffer = ByteBuffer.allocate(size + 2).order(ByteOrder.LITTLE_ENDIAN);
    buffer.position(1);
    a.serialize(start, length, mask, buffer);
    assertEquals(size + 1, buffer.position());
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    a.serialize(start, length, mask, new DataOutputStream(bytes));
    byte[] actual = new byte[size];
    buffer.position(1);
    buffer.get(actual);
    assertArrayEquals(bytes.toByteArray(), actual);
    buffer.position(1);
    VariantArray b = VariantArray.deserialize(buffer, length, mask);
    assertEquals(size + 1, buffer.position());
    assertEquals(ByteOrder.LITTLE_ENDIAN, buffer.order());
    for (int i = 0; i < length; i++) {
      assertEquals(mask.test(i) ? null : a.getValueType(start + i), b.getValueType(i));
      assertEquals(mask.test(i) ? null : a.getObject(start + i), b.getObject(i));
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
  public void testReleaseAndReset() {
    VariantArray a = new VariantArray(2);
    a.setBinary(0, new Binary(new byte[100]), BLOB);
    a.setBinary(1, new Binary(new byte[100]), BLOB);
    a.setInt(0, 0);
    long before = a.ramBytesUsed();
    for (int i = 0; i < 1000; i++) {
      a.setBinary(0, new Binary(new byte[100]), STRING);
      a.setInt(0, i);
    }
    assertEquals(before, a.ramBytesUsed());
    a.reset();
    assertTrue(a.ramBytesUsed() < before);
    a.setBoolean(0, false);
    assertFalse(a.getBoolean(0));
  }

  @Test
  public void testRandomOverwrite() throws Exception {
    Random random = new Random(123);
    VariantArray a = new VariantArray(64);
    Object[] expected = new Object[64];
    for (int i = 0; i < 10000; i++) {
      int row = random.nextInt(64);
      switch (random.nextInt(4)) {
        case 0 -> {
          a.clear(row);
          expected[row] = null;
        }
        case 1 -> {
          a.setInt(row, i);
          expected[row] = i;
        }
        case 2 -> {
          a.setLong(row, i);
          expected[row] = (long) i;
        }
        default -> {
          a.setDouble(row, i);
          expected[row] = (double) i;
        }
      }
      assertEquals(expected[row], a.getObject(row));
    }
    for (int i = 0; i < 64; i++) assertEquals(expected[i], a.getObject(i));
    checkRoundTrip(a, 0, 64, i -> expected[i] == null);
  }

  @Test
  public void testPhysicalArrayOrder() throws Exception {
    VariantArray a = new VariantArray(8);
    a.setInt(0, 100);
    a.setDouble(1, 2.5);
    a.setInt(2, 200, DATE);
    a.swap(0, 2);
    ByteBuffer data = ByteBuffer.allocate(31);
    a.serialize(0, 3, i -> false, data);
    ByteBuffer expected = ByteBuffer.allocate(31);
    expected
        .put(DATE.getType())
        .put(DOUBLE.getType())
        .put(org.apache.tsfile.enums.TSDataType.INT32.getType());
    expected.putInt(1).putInt(0).putInt(0);
    expected.putInt(100).putInt(200).putDouble(2.5);
    assertArrayEquals(expected.array(), data.array());
    checkRoundTrip(a, 0, 3, i -> false);
    data.flip();
    data.putInt(3, 0);
    assertThrows(
        IllegalArgumentException.class, () -> VariantArray.deserialize(data, 3, i -> false));
  }

  @Test
  public void testRejectedInputs() {
    VariantArray a = new VariantArray(2);
    a.setInt(0, 7);
    assertThrows(IllegalArgumentException.class, () -> a.setInt(0, 5, DOUBLE));
    assertThrows(IllegalArgumentException.class, () -> a.getLong(0));
    assertThrows(IndexOutOfBoundsException.class, () -> a.copyFrom(a, 0, 1, 2));
    assertThrows(IllegalArgumentException.class, () -> a.serializedSize(0, 2, i -> false));
    assertEquals(7, a.getInt(0));
    ByteBuffer input = ByteBuffer.wrap(new byte[] {STRING.getType(), 0, 0, 0, 0, 127, -1, -1, -1});
    assertThrows(
        IllegalArgumentException.class, () -> VariantArray.deserialize(input, 1, i -> false));
    assertEquals(0, input.position());
  }
}
