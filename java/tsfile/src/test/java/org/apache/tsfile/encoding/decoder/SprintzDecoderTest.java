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

package org.apache.tsfile.encoding.decoder;

import org.apache.tsfile.encoding.encoder.DoubleSprintzEncoder;
import org.apache.tsfile.encoding.encoder.Encoder;
import org.apache.tsfile.encoding.encoder.FloatSprintzEncoder;
import org.apache.tsfile.encoding.encoder.IntSprintzEncoder;
import org.apache.tsfile.encoding.encoder.LongSprintzEncoder;

import org.junit.BeforeClass;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class SprintzDecoderTest {
  private static final double DELTA = 0;
  private static final int FLOAT_MAX_POINT_VALUE = 10000;
  private static final long DOUBLE_MAX_POINT_VALUE = 1000000000000000L;

  private static final List<Float> floatList = new ArrayList<>();
  private static final List<Double> doubleList = new ArrayList<>();
  private static final List<Integer> intList = new ArrayList<>();
  private static final List<Long> longList = new ArrayList<>();

  private static final List<Integer> iterations = new ArrayList<>();

  @BeforeClass
  public static void setUp() {
    int hybridCount = 11;
    int hybridNum = 50;
    int hybridStart = 2000;
    for (int i = 0; i < hybridNum; i++) {
      for (int j = 0; j < hybridCount; j++) {
        floatList.add((float) hybridStart / FLOAT_MAX_POINT_VALUE);
        doubleList.add((double) hybridStart / DOUBLE_MAX_POINT_VALUE);
        intList.add(hybridStart);
        longList.add((long) hybridStart);
      }
      for (int j = 0; j < hybridCount; j++) {
        floatList.add((float) hybridStart / FLOAT_MAX_POINT_VALUE);
        doubleList.add((double) hybridStart / DOUBLE_MAX_POINT_VALUE);
        intList.add(hybridStart);
        longList.add((long) hybridStart);
        hybridStart += 3;
      }
      hybridCount += 2;
    }

    iterations.add(1);
    iterations.add(3);
    iterations.add(8);
    iterations.add(16);
    iterations.add(1000);
    iterations.add(10000);
  }

  @Test
  public void testTruncatedIntPackedBlockThrows() {
    byte[] bytes = new byte[34];
    bytes[0] = 32;
    ByteBuffer buffer = ByteBuffer.wrap(bytes, 0, 2);
    assertThrows(BufferUnderflowException.class, () -> new IntSprintzDecoder().readInt(buffer));
  }

  @Test
  public void testTruncatedLongPackedBlockThrows() {
    byte[] bytes = new byte[34];
    bytes[0] = 32;
    ByteBuffer buffer = ByteBuffer.wrap(bytes, 0, 2);
    assertThrows(BufferUnderflowException.class, () -> new LongSprintzDecoder().readLong(buffer));
  }

  @Test
  public void testTruncatedFloatPackedBlockThrows() {
    byte[] bytes = new byte[37];
    bytes[0] = 32;
    ByteBuffer buffer = ByteBuffer.wrap(bytes, 0, 5);
    assertThrows(BufferUnderflowException.class, () -> new FloatSprintzDecoder().readFloat(buffer));
  }

  @Test
  public void testTruncatedDoublePackedBlockThrows() {
    byte[] bytes = new byte[41];
    bytes[0] = 32;
    ByteBuffer buffer = ByteBuffer.wrap(bytes, 0, 9);
    assertThrows(
        BufferUnderflowException.class, () -> new DoubleSprintzDecoder().readDouble(buffer));
  }

  @Test
  public void fullBlockDoesNotLoseItsNinthValue() throws IOException {
    for (int n : new int[] {9, 18, 90}) {
      ByteArrayOutputStream a = new ByteArrayOutputStream();
      ByteArrayOutputStream b = new ByteArrayOutputStream();
      ByteArrayOutputStream c = new ByteArrayOutputStream();
      ByteArrayOutputStream d = new ByteArrayOutputStream();
      Encoder ints = new IntSprintzEncoder();
      Encoder longs = new LongSprintzEncoder();
      Encoder floats = new FloatSprintzEncoder();
      Encoder doubles = new DoubleSprintzEncoder();
      for (int i = 0; i < n; ++i) {
        ints.encode(i, a);
        longs.encode((long) i, b);
        floats.encode(i * 0.25f, c);
        doubles.encode(i * 0.25, d);
      }
      ints.flush(a);
      longs.flush(b);
      floats.flush(c);
      doubles.flush(d);
      if (n == 9) {
        assertTrue(a.size() < 5);
      }
      ByteBuffer intData = ByteBuffer.wrap(a.toByteArray());
      ByteBuffer longData = ByteBuffer.wrap(b.toByteArray());
      ByteBuffer floatData = ByteBuffer.wrap(c.toByteArray());
      ByteBuffer doubleData = ByteBuffer.wrap(d.toByteArray());
      Decoder intDecoder = new IntSprintzDecoder();
      Decoder longDecoder = new LongSprintzDecoder();
      Decoder floatDecoder = new FloatSprintzDecoder();
      Decoder doubleDecoder = new DoubleSprintzDecoder();
      for (int i = 0; i < n; ++i) {
        assertTrue(intDecoder.hasNext(intData));
        assertEquals(i, intDecoder.readInt(intData));
        assertTrue(longDecoder.hasNext(longData));
        assertEquals(i, longDecoder.readLong(longData));
        assertTrue(floatDecoder.hasNext(floatData));
        assertEquals(i * 0.25f, floatDecoder.readFloat(floatData), DELTA);
        assertTrue(doubleDecoder.hasNext(doubleData));
        assertEquals(i * 0.25, doubleDecoder.readDouble(doubleData), DELTA);
      }
      assertFalse(intDecoder.hasNext(intData));
      assertFalse(longDecoder.hasNext(longData));
      assertFalse(floatDecoder.hasNext(floatData));
      assertFalse(doubleDecoder.hasNext(doubleData));
    }
  }

  @Test
  public void testIntSingleValue() throws IOException {
    Encoder encoder = new IntSprintzEncoder();
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    encoder.encode(777, baos);
    encoder.flush(baos);

    ByteBuffer buffer = ByteBuffer.wrap(baos.toByteArray());

    Decoder decoder = new IntSprintzDecoder();
    if (decoder.hasNext(buffer)) {
      assertEquals(777, decoder.readInt(buffer));
    }
    if (decoder.hasNext(buffer)) {
      fail();
    }
  }

  @Test
  public void testLongSingleValue() throws IOException {
    Encoder encoder = new LongSprintzEncoder();
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    encoder.encode((long) Integer.MAX_VALUE + 10, baos);
    encoder.flush(baos);

    ByteBuffer buffer = ByteBuffer.wrap(baos.toByteArray());

    Decoder decoder = new LongSprintzDecoder();
    if (decoder.hasNext(buffer)) {
      assertEquals((long) Integer.MAX_VALUE + 10, decoder.readLong(buffer));
    }
    if (decoder.hasNext(buffer)) {
      fail();
    }
  }

  @Test
  public void testIntZeroNumber() throws IOException {
    Encoder encoder = new IntSprintzEncoder();
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    int value = 0;
    encoder.encode(value, baos);
    encoder.encode(value, baos);
    encoder.encode(value, baos);
    encoder.flush(baos);
    encoder.encode(value, baos);
    encoder.encode(value, baos);
    encoder.encode(value, baos);
    encoder.flush(baos);
    ByteBuffer buffer = ByteBuffer.wrap(baos.toByteArray());
    for (int i = 0; i < 2; i++) {
      Decoder decoder = new IntSprintzDecoder();
      if (decoder.hasNext(buffer)) {
        assertEquals(value, decoder.readInt(buffer), DELTA);
      }
      if (decoder.hasNext(buffer)) {
        assertEquals(value, decoder.readInt(buffer), DELTA);
      }
      if (decoder.hasNext(buffer)) {
        assertEquals(value, decoder.readInt(buffer), DELTA);
      }
    }
  }

  @Test
  public void testLongZeroNumber() throws IOException {
    Encoder encoder = new LongSprintzEncoder();
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    long value = 0;
    encoder.encode(value, baos);
    encoder.encode(value, baos);
    encoder.encode(value, baos);
    encoder.flush(baos);
    encoder.encode(value, baos);
    encoder.encode(value, baos);
    encoder.encode(value, baos);
    encoder.flush(baos);
    ByteBuffer buffer = ByteBuffer.wrap(baos.toByteArray());
    for (int i = 0; i < 2; i++) {
      Decoder decoder = new LongSprintzDecoder();
      if (decoder.hasNext(buffer)) {
        assertEquals(value, decoder.readLong(buffer), DELTA);
      }
      if (decoder.hasNext(buffer)) {
        assertEquals(value, decoder.readLong(buffer), DELTA);
      }
      if (decoder.hasNext(buffer)) {
        assertEquals(value, decoder.readLong(buffer), DELTA);
      }
    }
  }

  @Test
  public void testInteger() throws IOException {
    for (Integer num : iterations) {
      Encoder encoder = new IntSprintzEncoder();
      ByteArrayOutputStream baos = new ByteArrayOutputStream();
      int value = 7;
      for (int i = 0; i < num; i++) {
        encoder.encode(value + 2 * i, baos);
      }
      encoder.flush(baos);

      ByteBuffer buffer = ByteBuffer.wrap(baos.toByteArray());

      Decoder decoder = new IntSprintzDecoder();
      for (int i = 0; i < num; i++) {
        if (decoder.hasNext(buffer)) {
          assertEquals(value + 2 * i, decoder.readInt(buffer));
          continue;
        }
        fail();
      }
      if (decoder.hasNext(buffer)) {
        fail();
      }
    }
  }

  @Test
  public void testLong() throws IOException {
    for (Integer num : iterations) {
      Encoder encoder = new LongSprintzEncoder();
      ByteArrayOutputStream baos = new ByteArrayOutputStream();
      long value = 7;
      for (int i = 0; i < num; i++) {
        encoder.encode(value + 2 * i, baos);
      }
      encoder.flush(baos);

      ByteBuffer buffer = ByteBuffer.wrap(baos.toByteArray());

      Decoder decoder = new LongSprintzDecoder();
      for (int i = 0; i < num; i++) {
        if (decoder.hasNext(buffer)) {
          assertEquals(value + 2 * i, decoder.readLong(buffer));
          continue;
        }
        fail();
      }
      if (decoder.hasNext(buffer)) {
        fail();
      }
    }
  }

  @Test
  public void testIntegerRepeat() throws Exception {
    for (int i = 1; i <= 10; i++) {
      testInteger(i);
    }
  }

  private void testInteger(int repeatCount) throws Exception {
    Encoder encoder = new IntSprintzEncoder();
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    for (int i = 0; i < repeatCount; i++) {
      for (int value : SprintzDecoderTest.intList) {
        encoder.encode(value, baos);
      }
      encoder.flush(baos);
    }

    ByteBuffer buffer = ByteBuffer.wrap(baos.toByteArray());

    for (int i = 0; i < repeatCount; i++) {
      Decoder decoder = new IntSprintzDecoder();
      for (int expected : SprintzDecoderTest.intList) {
        if (decoder.hasNext(buffer)) {
          int actual = decoder.readInt(buffer);
          assertEquals(expected, actual);
          continue;
        }
        fail();
      }
    }

    encoder = new IntSprintzEncoder();
    baos = new ByteArrayOutputStream();
    for (int i = 0; i < repeatCount; i++) {
      for (int value : SprintzDecoderTest.intList) {
        encoder.encode(-value, baos);
      }
      encoder.flush(baos);
    }

    buffer = ByteBuffer.wrap(baos.toByteArray());

    for (int i = 0; i < repeatCount; i++) {
      Decoder decoder = new IntSprintzDecoder();
      for (int expected : SprintzDecoderTest.intList) {
        if (decoder.hasNext(buffer)) {
          int actual = decoder.readInt(buffer);
          assertEquals(expected, -actual);
          continue;
        }
        fail();
      }
    }
  }

  @Test
  public void testLongRepeat() throws Exception {
    for (int i = 1; i <= 10; i++) {
      testLong(i);
    }
  }

  private void testLong(int repeatCount) throws Exception {
    Encoder encoder = new LongSprintzEncoder();
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    for (int i = 0; i < repeatCount; i++) {
      for (long value : SprintzDecoderTest.longList) {
        encoder.encode(value, baos);
      }
      encoder.flush(baos);
    }

    ByteBuffer buffer = ByteBuffer.wrap(baos.toByteArray());

    for (int i = 0; i < repeatCount; i++) {
      Decoder decoder = new LongSprintzDecoder();
      for (long expected : SprintzDecoderTest.longList) {
        if (decoder.hasNext(buffer)) {
          long actual = decoder.readLong(buffer);
          assertEquals(expected, actual);
          continue;
        }
        fail();
      }
    }

    encoder = new LongSprintzEncoder();
    baos = new ByteArrayOutputStream();
    for (int i = 0; i < repeatCount; i++) {
      for (long value : SprintzDecoderTest.longList) {
        encoder.encode(-value, baos);
      }
      encoder.flush(baos);
    }

    buffer = ByteBuffer.wrap(baos.toByteArray());

    for (int i = 0; i < repeatCount; i++) {
      Decoder decoder = new LongSprintzDecoder();
      for (long expected : SprintzDecoderTest.longList) {
        if (decoder.hasNext(buffer)) {
          long actual = decoder.readLong(buffer);
          assertEquals(expected, -actual);
          continue;
        }
        fail();
      }
    }
  }

  @Test
  public void testFloatSingleValue() throws IOException {
    Encoder encoder = new FloatSprintzEncoder();
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    encoder.encode(Float.MAX_VALUE, baos);
    encoder.flush(baos);

    ByteBuffer buffer = ByteBuffer.wrap(baos.toByteArray());

    Decoder decoder = new FloatSprintzDecoder();
    if (decoder.hasNext(buffer)) {
      assertEquals(Float.MAX_VALUE, decoder.readFloat(buffer), DELTA);
    }
    if (decoder.hasNext(buffer)) {
      fail();
    }
  }

  @Test
  public void testDoubleSingleValue() throws IOException {
    Encoder encoder = new DoubleSprintzEncoder();
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    encoder.encode(Double.MAX_VALUE, baos);
    encoder.flush(baos);

    ByteBuffer buffer = ByteBuffer.wrap(baos.toByteArray());

    Decoder decoder = new DoubleSprintzDecoder();
    if (decoder.hasNext(buffer)) {
      assertEquals(Double.MAX_VALUE, decoder.readDouble(buffer), DELTA);
    }
    if (decoder.hasNext(buffer)) {
      fail();
    }
  }

  @Test
  public void testSprintzBlockAnchorsRemainBigEndian() throws IOException {
    float floatValue = Float.intBitsToFloat(0x7fc12345);
    ByteArrayOutputStream floatOutput = new ByteArrayOutputStream();
    FloatSprintzEncoder floatEncoder = new FloatSprintzEncoder();
    for (int index = 0; index < 9; index++) {
      floatEncoder.encode(floatValue, floatOutput);
    }
    floatEncoder.flush(floatOutput);
    assertArrayEquals(
        ByteBuffer.allocate(Float.BYTES).putFloat(floatValue).array(),
        Arrays.copyOfRange(floatOutput.toByteArray(), 1, 1 + Float.BYTES));

    double doubleValue = Double.longBitsToDouble(0x7ff8123456789abcL);
    ByteArrayOutputStream doubleOutput = new ByteArrayOutputStream();
    DoubleSprintzEncoder doubleEncoder = new DoubleSprintzEncoder();
    for (int index = 0; index < 9; index++) {
      doubleEncoder.encode(doubleValue, doubleOutput);
    }
    doubleEncoder.flush(doubleOutput);
    assertArrayEquals(
        ByteBuffer.allocate(Double.BYTES).putDouble(doubleValue).array(),
        Arrays.copyOfRange(doubleOutput.toByteArray(), 1, 1 + Double.BYTES));

    long longValue = 0x0123456789abcdefL;
    ByteArrayOutputStream longOutput = new ByteArrayOutputStream();
    LongSprintzEncoder longEncoder = new LongSprintzEncoder();
    for (int index = 0; index < 9; index++) {
      longEncoder.encode(longValue, longOutput);
    }
    longEncoder.flush(longOutput);
    assertArrayEquals(
        ByteBuffer.allocate(Long.BYTES).putLong(longValue).array(),
        Arrays.copyOfRange(longOutput.toByteArray(), 1, 1 + Long.BYTES));
  }

  @Test
  public void testFloatZeroNumber() throws IOException {
    Encoder encoder = new FloatSprintzEncoder();
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    float value = 0f;
    encoder.encode(value, baos);
    encoder.encode(value, baos);
    encoder.encode(value, baos);
    encoder.flush(baos);
    encoder.encode(value, baos);
    encoder.encode(value, baos);
    encoder.encode(value, baos);
    encoder.flush(baos);
    ByteBuffer buffer = ByteBuffer.wrap(baos.toByteArray());
    for (int i = 0; i < 2; i++) {
      Decoder decoder = new FloatSprintzDecoder();
      if (decoder.hasNext(buffer)) {
        assertEquals(value, decoder.readFloat(buffer), DELTA);
      }
      if (decoder.hasNext(buffer)) {
        assertEquals(value, decoder.readFloat(buffer), DELTA);
      }
      if (decoder.hasNext(buffer)) {
        assertEquals(value, decoder.readFloat(buffer), DELTA);
      }
    }
  }

  @Test
  public void testDoubleZeroNumber() throws IOException {
    Encoder encoder = new DoubleSprintzEncoder();
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    double value = 0f;
    encoder.encode(value, baos);
    encoder.encode(value, baos);
    encoder.encode(value, baos);
    encoder.flush(baos);
    encoder.encode(value, baos);
    encoder.encode(value, baos);
    encoder.encode(value, baos);
    encoder.flush(baos);
    ByteBuffer buffer = ByteBuffer.wrap(baos.toByteArray());
    for (int i = 0; i < 2; i++) {
      Decoder decoder = new DoubleSprintzDecoder();
      if (decoder.hasNext(buffer)) {
        assertEquals(value, decoder.readDouble(buffer), DELTA);
      }
      if (decoder.hasNext(buffer)) {
        assertEquals(value, decoder.readDouble(buffer), DELTA);
      }
      if (decoder.hasNext(buffer)) {
        assertEquals(value, decoder.readDouble(buffer), DELTA);
      }
    }
  }

  @Test
  public void testFloat() throws IOException {
    for (Integer num : iterations) {
      Encoder encoder = new FloatSprintzEncoder();
      ByteArrayOutputStream baos = new ByteArrayOutputStream();
      float value = 7.101f;
      for (int i = 0; i < num; i++) {
        encoder.encode(value + 2 * i, baos);
      }
      encoder.flush(baos);

      ByteBuffer buffer = ByteBuffer.wrap(baos.toByteArray());

      Decoder decoder = new FloatSprintzDecoder();
      for (int i = 0; i < num; i++) {
        if (decoder.hasNext(buffer)) {
          assertEquals(value + 2 * i, decoder.readFloat(buffer), DELTA);
          continue;
        }
        fail();
      }
      if (decoder.hasNext(buffer)) {
        fail();
      }
    }
  }

  @Test
  public void testDouble() throws IOException {
    for (Integer num : iterations) {
      Encoder encoder = new DoubleSprintzEncoder();
      ByteArrayOutputStream baos = new ByteArrayOutputStream();
      double value = 7.101f;
      for (int i = 0; i < num; i++) {
        encoder.encode(value + 2 * i, baos);
      }
      encoder.flush(baos);

      ByteBuffer buffer = ByteBuffer.wrap(baos.toByteArray());

      Decoder decoder = new DoubleSprintzDecoder();
      for (int i = 0; i < num; i++) {
        if (decoder.hasNext(buffer)) {
          assertEquals(value + 2 * i, decoder.readDouble(buffer), DELTA);
          continue;
        }
        fail();
      }
      if (decoder.hasNext(buffer)) {
        fail();
      }
    }
  }

  @Test
  public void testFloatRepeat() throws Exception {
    for (int i = 1; i <= 10; i++) {
      testFloat(i);
    }
  }

  private void testFloat(int repeatCount) throws Exception {
    Encoder encoder = new FloatSprintzEncoder();
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    for (int i = 0; i < repeatCount; i++) {
      for (float value : SprintzDecoderTest.floatList) {
        encoder.encode(value, baos);
      }
      encoder.flush(baos);
    }

    ByteBuffer buffer = ByteBuffer.wrap(baos.toByteArray());

    for (int i = 0; i < repeatCount; i++) {
      Decoder decoder = new FloatSprintzDecoder();
      for (float expected : SprintzDecoderTest.floatList) {
        if (decoder.hasNext(buffer)) {
          float actual = decoder.readFloat(buffer);
          assertEquals(expected, actual, DELTA);
          continue;
        }
        fail();
      }
    }

    encoder = new FloatSprintzEncoder();
    baos = new ByteArrayOutputStream();
    for (int i = 0; i < repeatCount; i++) {
      for (float value : SprintzDecoderTest.floatList) {
        encoder.encode(-value, baos);
      }
      encoder.flush(baos);
    }

    buffer = ByteBuffer.wrap(baos.toByteArray());

    for (int i = 0; i < repeatCount; i++) {
      Decoder decoder = new FloatSprintzDecoder();
      for (float expected : SprintzDecoderTest.floatList) {
        if (decoder.hasNext(buffer)) {
          float actual = decoder.readFloat(buffer);
          assertEquals(expected, -actual, DELTA);
          continue;
        }
        fail();
      }
    }
  }

  @Test
  public void testDoubleRepeat() throws Exception {
    for (int i = 1; i <= 10; i++) {
      testDouble(i);
    }
  }

  private void testDouble(int repeatCount) throws Exception {
    Encoder encoder = new DoubleSprintzEncoder();
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    for (int i = 0; i < repeatCount; i++) {
      for (double value : SprintzDecoderTest.doubleList) {
        encoder.encode(value, baos);
      }
      encoder.flush(baos);
    }

    ByteBuffer buffer = ByteBuffer.wrap(baos.toByteArray());

    for (int i = 0; i < repeatCount; i++) {
      Decoder decoder = new DoubleSprintzDecoder();
      for (double expected : SprintzDecoderTest.doubleList) {
        if (decoder.hasNext(buffer)) {
          double actual = decoder.readDouble(buffer);
          assertEquals(expected, actual, DELTA);
          continue;
        }
        fail();
      }
    }

    encoder = new DoubleSprintzEncoder();
    baos = new ByteArrayOutputStream();
    for (int i = 0; i < repeatCount; i++) {
      for (double value : SprintzDecoderTest.doubleList) {
        encoder.encode(-value, baos);
      }
      encoder.flush(baos);
    }

    buffer = ByteBuffer.wrap(baos.toByteArray());

    for (int i = 0; i < repeatCount; i++) {
      Decoder decoder = new DoubleSprintzDecoder();
      for (double expected : SprintzDecoderTest.doubleList) {
        if (decoder.hasNext(buffer)) {
          double actual = decoder.readDouble(buffer);
          assertEquals(expected, -actual, DELTA);
          continue;
        }
        fail();
      }
    }
  }

  @Test
  public void testFloatMinimumResidualInPackedBlock() throws IOException {
    float[] values = {
      -1, 1, -Float.MAX_VALUE, Float.MAX_VALUE, -Float.MIN_VALUE, Float.MIN_VALUE, -0.0f, 0.0f, 0.0f
    };
    assertFloatPackedBlock(values, Integer.SIZE, -1);
  }

  @Test
  public void testFloatMaxSignedCodeInPackedBlock() throws IOException {
    // The first prediction is zero. The bit pattern of 2.0 maps to Integer.MAX_VALUE.
    float[] values = {0, 2, 2, 2, 2, 2, 2, 2, 2};
    assertFloatPackedBlock(values, Integer.SIZE - 1, Integer.MAX_VALUE);
  }

  private void assertFloatPackedBlock(float[] values, int bitWidth, int firstCode)
      throws IOException {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    Encoder encoder = new FloatSprintzEncoder();
    for (float value : values) {
      encoder.encode(value, out);
    }
    encoder.flush(out);

    ByteBuffer block = ByteBuffer.wrap(out.toByteArray());
    assertEquals(bitWidth, block.get(0));
    // The first code occupies the high bitWidth bits after the header and base value.
    assertEquals(firstCode, block.getInt(1 + Float.BYTES) >>> (Integer.SIZE - bitWidth));
    Decoder decoder = new FloatSprintzDecoder();
    for (float expected : values) {
      assertEquals(Float.floatToIntBits(expected), Float.floatToIntBits(decoder.readFloat(block)));
    }
  }

  @Test
  public void testDoubleMinimumResidualInPackedBlock() throws IOException {
    double[] values = {
      -1,
      1,
      -Double.MAX_VALUE,
      Double.MAX_VALUE,
      -Double.MIN_VALUE,
      Double.MIN_VALUE,
      -0.0,
      0.0,
      0.0
    };
    assertDoublePackedBlock(values, Long.SIZE, -1);
  }

  @Test
  public void testDoubleMaxSignedCodeInPackedBlock() throws IOException {
    // The first prediction is zero. The bit pattern of 2.0 maps to Long.MAX_VALUE.
    double[] values = {0, 2, 2, 2, 2, 2, 2, 2, 2};
    assertDoublePackedBlock(values, Long.SIZE - 1, Long.MAX_VALUE);
  }

  private void assertDoublePackedBlock(double[] values, int bitWidth, long firstCode)
      throws IOException {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    Encoder encoder = new DoubleSprintzEncoder();
    for (double value : values) {
      encoder.encode(value, out);
    }
    encoder.flush(out);

    ByteBuffer block = ByteBuffer.wrap(out.toByteArray());
    assertEquals(bitWidth, block.get(0));
    // The first code occupies the high bitWidth bits after the header and base value.
    assertEquals(firstCode, block.getLong(1 + Double.BYTES) >>> (Long.SIZE - bitWidth));
    Decoder decoder = new DoubleSprintzDecoder();
    for (double expected : values) {
      assertEquals(
          Double.doubleToLongBits(expected), Double.doubleToLongBits(decoder.readDouble(block)));
    }
  }

  @Test
  public void testIntIntMinResidual() throws IOException {
    // With the FIRE predictor reset at the start of a block, the first
    // prediction equals the previous value, so 0 -> Integer.MIN_VALUE is a
    // residual of exactly Integer.MIN_VALUE: the one residual the classic
    // ZigZag mapping cannot represent, encoded as the 0xFFFFFFFF sentinel.
    Encoder encoder = new IntSprintzEncoder();
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    List<Integer> values = new ArrayList<>();
    values.add(0);
    values.add(Integer.MIN_VALUE);
    for (int i = 1; i <= 7; i++) {
      values.add(i);
    }
    // A trailing value keeps the final block short so hasNext() drains it.
    values.add(42);
    for (int value : values) {
      encoder.encode(value, baos);
    }
    encoder.flush(baos);

    ByteBuffer buffer = ByteBuffer.wrap(baos.toByteArray());
    Decoder decoder = new IntSprintzDecoder();
    for (int i = 0; i < values.size(); i++) {
      if (decoder.hasNext(buffer)) {
        assertEquals(values.get(i).intValue(), decoder.readInt(buffer));
      } else {
        fail("missing value at index " + i);
      }
    }
    if (decoder.hasNext(buffer)) {
      fail("extra values remain");
    }
  }

  @Test
  public void testLongIntMinResidual() throws IOException {
    // Integer.MIN_VALUE analog: the 0xFFFFFFFFFFFFFFFF sentinel must decode
    // back to Long.MIN_VALUE.
    Encoder encoder = new LongSprintzEncoder();
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    List<Long> values = new ArrayList<>();
    values.add(0L);
    values.add(Long.MIN_VALUE);
    for (long i = 1; i <= 7; i++) {
      values.add(i);
    }
    values.add(42L);
    for (long value : values) {
      encoder.encode(value, baos);
    }
    encoder.flush(baos);

    ByteBuffer buffer = ByteBuffer.wrap(baos.toByteArray());
    Decoder decoder = new LongSprintzDecoder();
    for (int i = 0; i < values.size(); i++) {
      if (decoder.hasNext(buffer)) {
        assertEquals(values.get(i).longValue(), decoder.readLong(buffer));
      } else {
        fail("missing value at index " + i);
      }
    }
    if (decoder.hasNext(buffer)) {
      fail("extra values remain");
    }
  }

  @Test
  public void testIntWideRangeRoundTrip() throws IOException {
    Encoder encoder = new IntSprintzEncoder();
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    List<Integer> values = new ArrayList<>();
    for (int r = 0; r < 1000; r++) {
      int v = (int) ((long) r * 2654435761L);
      values.add(v);
      encoder.encode(v, baos);
    }
    encoder.flush(baos);

    ByteBuffer buffer = ByteBuffer.wrap(baos.toByteArray());
    Decoder decoder = new IntSprintzDecoder();
    for (int i = 0; i < values.size(); i++) {
      if (decoder.hasNext(buffer)) {
        assertEquals(values.get(i).intValue(), decoder.readInt(buffer));
      } else {
        fail("missing value at index " + i);
      }
    }
    if (decoder.hasNext(buffer)) {
      fail("extra values remain");
    }
  }

  @Test
  public void testLongWideRangeRoundTrip() throws IOException {
    Encoder encoder = new LongSprintzEncoder();
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    List<Long> values = new ArrayList<>();
    for (int r = 0; r < 1000; r++) {
      long v = (long) r * 0x9E3779B97F4A7C15L;
      values.add(v);
      encoder.encode(v, baos);
    }
    encoder.flush(baos);

    ByteBuffer buffer = ByteBuffer.wrap(baos.toByteArray());
    Decoder decoder = new LongSprintzDecoder();
    for (int i = 0; i < values.size(); i++) {
      if (decoder.hasNext(buffer)) {
        assertEquals(values.get(i).longValue(), decoder.readLong(buffer));
      } else {
        fail("missing value at index " + i);
      }
    }
    if (decoder.hasNext(buffer)) {
      fail("extra values remain");
    }
  }
}
