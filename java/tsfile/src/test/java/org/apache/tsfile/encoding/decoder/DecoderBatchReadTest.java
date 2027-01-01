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

import org.apache.tsfile.encoding.encoder.CamelEncoder;
import org.apache.tsfile.encoding.encoder.DeltaBinaryEncoder;
import org.apache.tsfile.encoding.encoder.DoublePrecisionChimpEncoder;
import org.apache.tsfile.encoding.encoder.DoublePrecisionEncoderV2;
import org.apache.tsfile.encoding.encoder.IntChimpEncoder;
import org.apache.tsfile.encoding.encoder.IntRleEncoder;
import org.apache.tsfile.encoding.encoder.LongChimpEncoder;
import org.apache.tsfile.encoding.encoder.LongRleEncoder;
import org.apache.tsfile.encoding.encoder.SinglePrecisionChimpEncoder;
import org.apache.tsfile.encoding.encoder.SinglePrecisionEncoderV2;
import org.apache.tsfile.exception.encoding.TsFileDecodingException;

import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Random;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;

/**
 * Verifies that the batch decoder entry points consume exactly the same stream as the per-value
 * methods, including when a batch spans several encoded groups/packs, and that they advance the
 * source buffer by the same number of bytes.
 */
public class DecoderBatchReadTest {

  private static final int COUNT = 5000;
  private static final long SEED = 0x5DEECE66DL;

  @Test
  public void intRleBatchMatchesPerValue() throws IOException {
    int[] values = new int[COUNT];
    int[] expected = new int[COUNT];
    for (int i = 0; i < COUNT; i++) {
      expected[i] = (i / 997 / 3) % 2 == 0 ? i * 3 : -i * 7;
      values[i] = expected[i];
    }
    IntRleEncoder encoder = new IntRleEncoder();
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    for (int value : values) {
      encoder.encode(value, out);
    }
    encoder.flush(out);
    byte[] bytes = out.toByteArray();

    ByteBuffer scalarBuffer = ByteBuffer.wrap(bytes);
    IntRleDecoder scalar = new IntRleDecoder();
    int[] scalarValues = new int[COUNT];
    int mid = COUNT / 2;
    int midPosition = 0;
    for (int i = 0; i < COUNT; i++) {
      scalarValues[i] = scalar.readInt(scalarBuffer);
      if (i == mid - 1) {
        midPosition = scalarBuffer.position();
      }
    }
    assertArrayEquals(expected, scalarValues);

    ByteBuffer batchBuffer = ByteBuffer.wrap(bytes);
    IntRleDecoder batch = new IntRleDecoder();
    int[] batchValues = new int[COUNT];
    assertEquals(mid, batch.readInts(batchBuffer, batchValues, 0, mid));
    assertArrayEquals(Arrays.copyOf(expected, mid), Arrays.copyOf(batchValues, mid));
    assertEquals(midPosition, batchBuffer.position());
    assertEquals(COUNT - mid, batch.readInts(batchBuffer, batchValues, mid, COUNT - mid));
    assertArrayEquals(scalarValues, batchValues);
    assertArrayEquals(expected, batchValues);
    assertEquals(scalarBuffer.position(), batchBuffer.position());
  }

  @Test
  public void intRleBooleanBatchMatchesPerValue() throws IOException {
    boolean[] expected = new boolean[COUNT];
    IntRleEncoder encoder = new IntRleEncoder();
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    for (int i = 0; i < COUNT; i++) {
      expected[i] = (i / 1000) % 2 == 0;
      encoder.encode(expected[i], out);
    }
    encoder.flush(out);
    byte[] bytes = out.toByteArray();

    ByteBuffer scalarBuffer = ByteBuffer.wrap(bytes);
    IntRleDecoder scalar = new IntRleDecoder();
    boolean[] scalarValues = new boolean[COUNT];
    int mid = COUNT / 2;
    int midPosition = 0;
    for (int i = 0; i < COUNT; i++) {
      scalarValues[i] = scalar.readBoolean(scalarBuffer);
      if (i == mid - 1) {
        midPosition = scalarBuffer.position();
      }
    }
    assertArrayEquals(expected, scalarValues);

    ByteBuffer batchBuffer = ByteBuffer.wrap(bytes);
    IntRleDecoder batch = new IntRleDecoder();
    boolean[] batchValues = new boolean[COUNT];
    assertEquals(mid, batch.readBooleans(batchBuffer, batchValues, 0, mid));
    assertArrayEquals(Arrays.copyOf(expected, mid), Arrays.copyOf(batchValues, mid));
    assertEquals(midPosition, batchBuffer.position());
    assertEquals(COUNT - mid, batch.readBooleans(batchBuffer, batchValues, mid, COUNT - mid));
    assertArrayEquals(scalarValues, batchValues);
    assertArrayEquals(expected, batchValues);
    assertEquals(scalarBuffer.position(), batchBuffer.position());
  }

  @Test
  public void longRleBatchMatchesPerValue() throws IOException {
    long[] expected = new long[COUNT];
    LongRleEncoder encoder = new LongRleEncoder();
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    for (int i = 0; i < COUNT; i++) {
      expected[i] = (i % 1000 < 500) ? i * 1_000_003L : -i * 7L;
      encoder.encode(expected[i], out);
    }
    encoder.flush(out);
    byte[] bytes = out.toByteArray();

    ByteBuffer scalarBuffer = ByteBuffer.wrap(bytes);
    LongRleDecoder scalar = new LongRleDecoder();
    long[] scalarValues = new long[COUNT];
    int mid = COUNT / 2;
    int midPosition = 0;
    for (int i = 0; i < COUNT; i++) {
      scalarValues[i] = scalar.readLong(scalarBuffer);
      if (i == mid - 1) {
        midPosition = scalarBuffer.position();
      }
    }
    assertArrayEquals(expected, scalarValues);

    ByteBuffer batchBuffer = ByteBuffer.wrap(bytes);
    LongRleDecoder batch = new LongRleDecoder();
    long[] batchValues = new long[COUNT];
    assertEquals(mid, batch.readLongs(batchBuffer, batchValues, 0, mid));
    assertArrayEquals(Arrays.copyOf(expected, mid), Arrays.copyOf(batchValues, mid));
    assertEquals(midPosition, batchBuffer.position());
    assertEquals(COUNT - mid, batch.readLongs(batchBuffer, batchValues, mid, COUNT - mid));
    assertArrayEquals(scalarValues, batchValues);
    assertArrayEquals(expected, batchValues);
    assertEquals(scalarBuffer.position(), batchBuffer.position());
  }

  @Test
  public void deltaIntBatchMatchesPerValue() throws IOException {
    int[] expected = new int[COUNT];
    Random random = new Random(SEED);
    for (int i = 0; i < COUNT; i++) {
      expected[i] = i * 17 + (i % 13 == 0 ? random.nextInt(1000) : 0);
    }
    DeltaBinaryEncoder.IntDeltaEncoder encoder = new DeltaBinaryEncoder.IntDeltaEncoder();
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    for (int value : expected) {
      encoder.encode(value, out);
    }
    encoder.flush(out);
    byte[] bytes = out.toByteArray();

    ByteBuffer scalarBuffer = ByteBuffer.wrap(bytes);
    DeltaBinaryDecoder.IntDeltaDecoder scalar = new DeltaBinaryDecoder.IntDeltaDecoder();
    int[] scalarValues = new int[COUNT];
    int mid = COUNT / 2;
    int midPosition = 0;
    for (int i = 0; i < COUNT; i++) {
      scalarValues[i] = scalar.readInt(scalarBuffer);
      if (i == mid - 1) {
        midPosition = scalarBuffer.position();
      }
    }
    assertArrayEquals(expected, scalarValues);

    ByteBuffer batchBuffer = ByteBuffer.wrap(bytes);
    DeltaBinaryDecoder.IntDeltaDecoder batch = new DeltaBinaryDecoder.IntDeltaDecoder();
    int[] batchValues = new int[COUNT];
    assertEquals(mid, batch.readInts(batchBuffer, batchValues, 0, mid));
    assertArrayEquals(Arrays.copyOf(expected, mid), Arrays.copyOf(batchValues, mid));
    assertEquals(midPosition, batchBuffer.position());
    assertEquals(COUNT - mid, batch.readInts(batchBuffer, batchValues, mid, COUNT - mid));
    assertArrayEquals(scalarValues, batchValues);
    assertArrayEquals(expected, batchValues);
    assertEquals(scalarBuffer.position(), batchBuffer.position());
  }

  @Test
  public void deltaLongBatchMatchesPerValue() throws IOException {
    long[] expected = new long[COUNT];
    Random random = new Random(SEED + 1);
    for (int i = 0; i < COUNT; i++) {
      expected[i] = i * 1_000_003L + (i % 11 == 0 ? random.nextLong() : 0);
    }
    DeltaBinaryEncoder.LongDeltaEncoder encoder = new DeltaBinaryEncoder.LongDeltaEncoder();
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    for (long value : expected) {
      encoder.encode(value, out);
    }
    encoder.flush(out);
    byte[] bytes = out.toByteArray();

    ByteBuffer scalarBuffer = ByteBuffer.wrap(bytes);
    DeltaBinaryDecoder.LongDeltaDecoder scalar = new DeltaBinaryDecoder.LongDeltaDecoder();
    long[] scalarValues = new long[COUNT];
    int mid = COUNT / 2;
    int midPosition = 0;
    for (int i = 0; i < COUNT; i++) {
      scalarValues[i] = scalar.readLong(scalarBuffer);
      if (i == mid - 1) {
        midPosition = scalarBuffer.position();
      }
    }
    assertArrayEquals(expected, scalarValues);

    ByteBuffer batchBuffer = ByteBuffer.wrap(bytes);
    DeltaBinaryDecoder.LongDeltaDecoder batch = new DeltaBinaryDecoder.LongDeltaDecoder();
    long[] batchValues = new long[COUNT];
    assertEquals(mid, batch.readLongs(batchBuffer, batchValues, 0, mid));
    assertArrayEquals(Arrays.copyOf(expected, mid), Arrays.copyOf(batchValues, mid));
    assertEquals(midPosition, batchBuffer.position());
    assertEquals(COUNT - mid, batch.readLongs(batchBuffer, batchValues, mid, COUNT - mid));
    assertArrayEquals(scalarValues, batchValues);
    assertArrayEquals(expected, batchValues);
    assertEquals(scalarBuffer.position(), batchBuffer.position());
  }

  @Test
  public void deltaLongBatchCoversWidthsUpTo32() throws IOException {
    for (int width = 1; width <= Integer.SIZE; width++) {
      long mask = (1L << width) - 1L;
      long[] expected = new long[320];
      long value = 0L;
      for (int i = 0; i < expected.length; i++) {
        expected[i] = value;
        value += (i & 1) == 0 ? 0L : mask;
      }
      DeltaBinaryEncoder.LongDeltaEncoder encoder = new DeltaBinaryEncoder.LongDeltaEncoder();
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      for (long v : expected) {
        encoder.encode(v, out);
      }
      encoder.flush(out);
      byte[] bytes = out.toByteArray();

      ByteBuffer scalarBuffer = ByteBuffer.wrap(bytes);
      DeltaBinaryDecoder.LongDeltaDecoder scalar = new DeltaBinaryDecoder.LongDeltaDecoder();
      long[] scalarValues = new long[expected.length];
      for (int i = 0; i < expected.length; i++) {
        scalarValues[i] = scalar.readLong(scalarBuffer);
      }
      assertArrayEquals("width=" + width, expected, scalarValues);

      ByteBuffer batchBuffer = ByteBuffer.wrap(bytes);
      DeltaBinaryDecoder.LongDeltaDecoder batch = new DeltaBinaryDecoder.LongDeltaDecoder();
      long[] batchValues = new long[expected.length];
      assertEquals(
          expected.length, batch.readLongs(batchBuffer, batchValues, 0, batchValues.length));
      assertArrayEquals("width=" + width, expected, batchValues);
      assertEquals("width=" + width, scalarBuffer.position(), batchBuffer.position());
    }
  }

  @Test
  public void deltaLongBatchRespectsReset() throws IOException {
    long[] first = {1L, 2L, 3L};
    long[] second = {7L, 8L, 9L};
    DeltaBinaryEncoder.LongDeltaEncoder firstEncoder = new DeltaBinaryEncoder.LongDeltaEncoder();
    ByteArrayOutputStream firstOut = new ByteArrayOutputStream();
    for (long value : first) {
      firstEncoder.encode(value, firstOut);
    }
    firstEncoder.flush(firstOut);
    DeltaBinaryEncoder.LongDeltaEncoder secondEncoder = new DeltaBinaryEncoder.LongDeltaEncoder();
    ByteArrayOutputStream secondOut = new ByteArrayOutputStream();
    for (long value : second) {
      secondEncoder.encode(value, secondOut);
    }
    secondEncoder.flush(secondOut);

    DeltaBinaryDecoder.LongDeltaDecoder decoder = new DeltaBinaryDecoder.LongDeltaDecoder();
    ByteBuffer firstBuffer = ByteBuffer.wrap(firstOut.toByteArray());
    long[] one = new long[1];
    assertEquals(1, decoder.readLongs(firstBuffer, one, 0, 1));
    assertEquals(1L, one[0]);
    decoder.reset();
    ByteBuffer secondBuffer = ByteBuffer.wrap(secondOut.toByteArray());
    long[] actual = new long[second.length];
    assertEquals(second.length, decoder.readLongs(secondBuffer, actual, 0, second.length));
    assertArrayEquals(second, actual);
  }

  @Test
  public void intChimpBatchMatchesPerValue() throws IOException {
    int[] expected = new int[COUNT];
    Random random = new Random(SEED + 4);
    for (int i = 0; i < COUNT; i++) {
      expected[i] = (i % 997 == 0) ? random.nextInt() : i * 3 - i * 7;
    }
    IntChimpEncoder encoder = new IntChimpEncoder();
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    for (int value : expected) {
      encoder.encode(value, out);
    }
    encoder.flush(out);
    byte[] bytes = out.toByteArray();

    ByteBuffer scalarBuffer = ByteBuffer.wrap(bytes);
    IntChimpDecoder scalar = new IntChimpDecoder();
    int[] scalarValues = new int[COUNT];
    int mid = COUNT / 2;
    int midPosition = 0;
    for (int i = 0; i < COUNT; i++) {
      scalarValues[i] = scalar.readInt(scalarBuffer);
      if (i == mid - 1) {
        midPosition = scalarBuffer.position();
      }
    }
    assertArrayEquals(expected, scalarValues);

    ByteBuffer batchBuffer = ByteBuffer.wrap(bytes);
    IntChimpDecoder batch = new IntChimpDecoder();
    int[] batchValues = new int[COUNT];
    assertEquals(mid, batch.readInts(batchBuffer, batchValues, 0, mid));
    assertArrayEquals(Arrays.copyOf(expected, mid), Arrays.copyOf(batchValues, mid));
    assertEquals(midPosition, batchBuffer.position());
    assertEquals(COUNT - mid, batch.readInts(batchBuffer, batchValues, mid, COUNT - mid));
    assertArrayEquals(scalarValues, batchValues);
    assertArrayEquals(expected, batchValues);
    assertEquals(scalarBuffer.position(), batchBuffer.position());
  }

  @Test
  public void longChimpBatchMatchesPerValue() throws IOException {
    long[] expected = new long[COUNT];
    Random random = new Random(SEED + 5);
    for (int i = 0; i < COUNT; i++) {
      expected[i] = (i % 991 == 0) ? random.nextLong() : i * 1_000_003L - i * 7L;
    }
    LongChimpEncoder encoder = new LongChimpEncoder();
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    for (long value : expected) {
      encoder.encode(value, out);
    }
    encoder.flush(out);
    byte[] bytes = out.toByteArray();

    ByteBuffer scalarBuffer = ByteBuffer.wrap(bytes);
    LongChimpDecoder scalar = new LongChimpDecoder();
    long[] scalarValues = new long[COUNT];
    int mid = COUNT / 2;
    int midPosition = 0;
    for (int i = 0; i < COUNT; i++) {
      scalarValues[i] = scalar.readLong(scalarBuffer);
      if (i == mid - 1) {
        midPosition = scalarBuffer.position();
      }
    }
    assertArrayEquals(expected, scalarValues);

    ByteBuffer batchBuffer = ByteBuffer.wrap(bytes);
    LongChimpDecoder batch = new LongChimpDecoder();
    long[] batchValues = new long[COUNT];
    assertEquals(mid, batch.readLongs(batchBuffer, batchValues, 0, mid));
    assertArrayEquals(Arrays.copyOf(expected, mid), Arrays.copyOf(batchValues, mid));
    assertEquals(midPosition, batchBuffer.position());
    assertEquals(COUNT - mid, batch.readLongs(batchBuffer, batchValues, mid, COUNT - mid));
    assertArrayEquals(scalarValues, batchValues);
    assertArrayEquals(expected, batchValues);
    assertEquals(scalarBuffer.position(), batchBuffer.position());
  }

  @Test
  public void floatChimpBatchMatchesPerValue() throws IOException {
    float[] expected = new float[COUNT];
    Random random = new Random(SEED + 6);
    for (int i = 0; i < COUNT; i++) {
      expected[i] = (i % 89 == 0) ? random.nextFloat() : i / 7.0f;
    }
    SinglePrecisionChimpEncoder encoder = new SinglePrecisionChimpEncoder();
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    for (float value : expected) {
      encoder.encode(value, out);
    }
    encoder.flush(out);
    byte[] bytes = out.toByteArray();

    ByteBuffer scalarBuffer = ByteBuffer.wrap(bytes);
    SinglePrecisionChimpDecoder scalar = new SinglePrecisionChimpDecoder();
    float[] scalarValues = new float[COUNT];
    int mid = COUNT / 2;
    int midPosition = 0;
    for (int i = 0; i < COUNT; i++) {
      scalarValues[i] = scalar.readFloat(scalarBuffer);
      if (i == mid - 1) {
        midPosition = scalarBuffer.position();
      }
    }
    assertArrayEquals(expected, scalarValues, 0.0f);

    ByteBuffer batchBuffer = ByteBuffer.wrap(bytes);
    SinglePrecisionChimpDecoder batch = new SinglePrecisionChimpDecoder();
    float[] batchValues = new float[COUNT];
    assertEquals(mid, batch.readFloats(batchBuffer, batchValues, 0, mid));
    assertArrayEquals(Arrays.copyOf(expected, mid), Arrays.copyOf(batchValues, mid), 0.0f);
    assertEquals(midPosition, batchBuffer.position());
    assertEquals(COUNT - mid, batch.readFloats(batchBuffer, batchValues, mid, COUNT - mid));
    assertArrayEquals(scalarValues, batchValues, 0.0f);
    assertArrayEquals(expected, batchValues, 0.0f);
    assertEquals(scalarBuffer.position(), batchBuffer.position());
  }

  @Test
  public void doubleChimpBatchMatchesPerValue() throws IOException {
    double[] expected = new double[COUNT];
    Random random = new Random(SEED + 7);
    for (int i = 0; i < COUNT; i++) {
      expected[i] = (i % 97 == 0) ? random.nextDouble() : i / 7.0;
    }
    DoublePrecisionChimpEncoder encoder = new DoublePrecisionChimpEncoder();
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    for (double value : expected) {
      encoder.encode(value, out);
    }
    encoder.flush(out);
    byte[] bytes = out.toByteArray();

    ByteBuffer scalarBuffer = ByteBuffer.wrap(bytes);
    DoublePrecisionChimpDecoder scalar = new DoublePrecisionChimpDecoder();
    double[] scalarValues = new double[COUNT];
    int mid = COUNT / 2;
    int midPosition = 0;
    for (int i = 0; i < COUNT; i++) {
      scalarValues[i] = scalar.readDouble(scalarBuffer);
      if (i == mid - 1) {
        midPosition = scalarBuffer.position();
      }
    }
    assertArrayEquals(expected, scalarValues, 0.0);

    ByteBuffer batchBuffer = ByteBuffer.wrap(bytes);
    DoublePrecisionChimpDecoder batch = new DoublePrecisionChimpDecoder();
    double[] batchValues = new double[COUNT];
    assertEquals(mid, batch.readDoubles(batchBuffer, batchValues, 0, mid));
    assertArrayEquals(Arrays.copyOf(expected, mid), Arrays.copyOf(batchValues, mid), 0.0);
    assertEquals(midPosition, batchBuffer.position());
    assertEquals(COUNT - mid, batch.readDoubles(batchBuffer, batchValues, mid, COUNT - mid));
    assertArrayEquals(scalarValues, batchValues, 0.0);
    assertArrayEquals(expected, batchValues, 0.0);
    assertEquals(scalarBuffer.position(), batchBuffer.position());
  }

  @Test
  public void camelDoubleBatchMatchesPerValue() throws IOException {
    double[] expected = new double[COUNT];
    Random random = new Random(SEED + 8);
    for (int i = 0; i < COUNT; i++) {
      expected[i] = (i % 97 == 0) ? random.nextDouble() : i / 7.0;
    }
    CamelEncoder encoder = new CamelEncoder();
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    for (int i = 0; i < COUNT; i++) {
      encoder.encode(expected[i], out);
      if ((i + 1) % 1000 == 0) {
        encoder.flush(out);
      }
    }
    encoder.flush(out);
    byte[] bytes = out.toByteArray();

    ByteBuffer scalarBuffer = ByteBuffer.wrap(bytes);
    CamelDecoder scalar = new CamelDecoder();
    double[] scalarValues = new double[COUNT];
    int mid = COUNT / 2;
    int midPosition = 0;
    for (int i = 0; i < COUNT; i++) {
      scalarValues[i] = scalar.readDouble(scalarBuffer);
      if (i == mid - 1) {
        midPosition = scalarBuffer.position();
      }
    }
    assertArrayEquals(expected, scalarValues, 0.0);

    ByteBuffer batchBuffer = ByteBuffer.wrap(bytes);
    CamelDecoder batch = new CamelDecoder();
    double[] batchValues = new double[COUNT];
    assertEquals(mid, batch.readDoubles(batchBuffer, batchValues, 0, mid));
    assertArrayEquals(Arrays.copyOf(expected, mid), Arrays.copyOf(batchValues, mid), 0.0);
    assertEquals(midPosition, batchBuffer.position());
    assertEquals(COUNT - mid, batch.readDoubles(batchBuffer, batchValues, mid, COUNT - mid));
    assertArrayEquals(scalarValues, batchValues, 0.0);
    assertArrayEquals(expected, batchValues, 0.0);
    assertEquals(scalarBuffer.position(), batchBuffer.position());
  }

  @Test
  public void intChimpBatchContinuesAfterEndingMarkerValue() throws IOException {
    int[] expected = {1, Integer.MIN_VALUE, 2};
    IntChimpEncoder encoder = new IntChimpEncoder();
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    for (int value : expected) {
      encoder.encode(value, out);
    }
    encoder.flush(out);
    byte[] bytes = out.toByteArray();

    ByteBuffer buffer = ByteBuffer.wrap(bytes);
    IntChimpDecoder decoder = new IntChimpDecoder();
    int[] values = new int[expected.length];
    assertEquals(2, decoder.readInts(buffer, values, 0, 2));
    assertEquals(1, decoder.readInts(buffer, values, 2, 1));
    assertArrayEquals(expected, values);
  }

  @Test
  public void longChimpBatchContinuesAfterEndingMarkerValue() throws IOException {
    long[] expected = {1L, Long.MIN_VALUE, 2L};
    LongChimpEncoder encoder = new LongChimpEncoder();
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    for (long value : expected) {
      encoder.encode(value, out);
    }
    encoder.flush(out);
    byte[] bytes = out.toByteArray();

    ByteBuffer buffer = ByteBuffer.wrap(bytes);
    LongChimpDecoder decoder = new LongChimpDecoder();
    long[] values = new long[expected.length];
    assertEquals(2, decoder.readLongs(buffer, values, 0, 2));
    assertEquals(1, decoder.readLongs(buffer, values, 2, 1));
    assertArrayEquals(expected, values);
  }

  @Test
  public void floatChimpBatchContinuesAfterEndingMarkerValue() throws IOException {
    float[] expected = {1.0f, Float.NaN, 2.0f};
    SinglePrecisionChimpEncoder encoder = new SinglePrecisionChimpEncoder();
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    for (float value : expected) {
      encoder.encode(value, out);
    }
    encoder.flush(out);
    byte[] bytes = out.toByteArray();

    ByteBuffer buffer = ByteBuffer.wrap(bytes);
    SinglePrecisionChimpDecoder decoder = new SinglePrecisionChimpDecoder();
    float[] values = new float[expected.length];
    assertEquals(2, decoder.readFloats(buffer, values, 0, 2));
    assertEquals(1, decoder.readFloats(buffer, values, 2, 1));
    assertRawBits(expected, values);
  }

  @Test
  public void doubleChimpBatchContinuesAfterEndingMarkerValue() throws IOException {
    double[] expected = {1.0, Double.NaN, 2.0};
    DoublePrecisionChimpEncoder encoder = new DoublePrecisionChimpEncoder();
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    for (double value : expected) {
      encoder.encode(value, out);
    }
    encoder.flush(out);
    byte[] bytes = out.toByteArray();

    ByteBuffer buffer = ByteBuffer.wrap(bytes);
    DoublePrecisionChimpDecoder decoder = new DoublePrecisionChimpDecoder();
    double[] values = new double[expected.length];
    assertEquals(2, decoder.readDoubles(buffer, values, 0, 2));
    assertEquals(1, decoder.readDoubles(buffer, values, 2, 1));
    assertRawBits(expected, values);
  }

  @Test
  public void gorillaDoubleBatchMatchesPerValue() throws IOException {
    double[] expected = new double[COUNT];
    Random random = new Random(SEED + 2);
    for (int i = 0; i < COUNT; i++) {
      expected[i] = (i % 97 == 0) ? random.nextDouble() : i / 7.0;
    }
    DoublePrecisionEncoderV2 encoder = new DoublePrecisionEncoderV2();
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    for (double value : expected) {
      encoder.encode(value, out);
    }
    encoder.flush(out);
    byte[] bytes = out.toByteArray();

    ByteBuffer scalarBuffer = ByteBuffer.wrap(bytes);
    DoublePrecisionDecoderV2 scalar = new DoublePrecisionDecoderV2();
    double[] scalarValues = new double[COUNT];
    int mid = COUNT / 2;
    int midPosition = 0;
    for (int i = 0; i < COUNT; i++) {
      scalarValues[i] = scalar.readDouble(scalarBuffer);
      if (i == mid - 1) {
        midPosition = scalarBuffer.position();
      }
    }
    assertArrayEquals(expected, scalarValues, 0.0);

    ByteBuffer batchBuffer = ByteBuffer.wrap(bytes);
    DoublePrecisionDecoderV2 batch = new DoublePrecisionDecoderV2();
    double[] batchValues = new double[COUNT];
    assertEquals(mid, batch.readDoubles(batchBuffer, batchValues, 0, mid));
    assertArrayEquals(Arrays.copyOf(expected, mid), Arrays.copyOf(batchValues, mid), 0.0);
    assertEquals(midPosition, batchBuffer.position());
    assertEquals(COUNT - mid, batch.readDoubles(batchBuffer, batchValues, mid, COUNT - mid));
    assertArrayEquals(scalarValues, batchValues, 0.0);
    assertArrayEquals(expected, batchValues, 0.0);
    assertEquals(scalarBuffer.position(), batchBuffer.position());
  }

  @Test
  public void gorillaFloatBatchMatchesPerValue() throws IOException {
    float[] expected = new float[COUNT];
    Random random = new Random(SEED + 3);
    for (int i = 0; i < COUNT; i++) {
      expected[i] = (i % 89 == 0) ? random.nextFloat() : i / 7.0f;
    }
    SinglePrecisionEncoderV2 encoder = new SinglePrecisionEncoderV2();
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    for (float value : expected) {
      encoder.encode(value, out);
    }
    encoder.flush(out);
    byte[] bytes = out.toByteArray();

    ByteBuffer scalarBuffer = ByteBuffer.wrap(bytes);
    SinglePrecisionDecoderV2 scalar = new SinglePrecisionDecoderV2();
    float[] scalarValues = new float[COUNT];
    int mid = COUNT / 2;
    int midPosition = 0;
    for (int i = 0; i < COUNT; i++) {
      scalarValues[i] = scalar.readFloat(scalarBuffer);
      if (i == mid - 1) {
        midPosition = scalarBuffer.position();
      }
    }
    assertArrayEquals(expected, scalarValues, 0.0f);

    ByteBuffer batchBuffer = ByteBuffer.wrap(bytes);
    SinglePrecisionDecoderV2 batch = new SinglePrecisionDecoderV2();
    float[] batchValues = new float[COUNT];
    assertEquals(mid, batch.readFloats(batchBuffer, batchValues, 0, mid));
    assertArrayEquals(Arrays.copyOf(expected, mid), Arrays.copyOf(batchValues, mid), 0.0f);
    assertEquals(midPosition, batchBuffer.position());
    assertEquals(COUNT - mid, batch.readFloats(batchBuffer, batchValues, mid, COUNT - mid));
    assertArrayEquals(scalarValues, batchValues, 0.0f);
    assertArrayEquals(expected, batchValues, 0.0f);
    assertEquals(scalarBuffer.position(), batchBuffer.position());
  }

  @Test
  public void gorillaDoubleBatchHandlesFullWidthXor() throws IOException {
    double[] expected = {0.0, -1.0000000000000002};
    DoublePrecisionEncoderV2 encoder = new DoublePrecisionEncoderV2();
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    for (double value : expected) {
      encoder.encode(value, out);
    }
    encoder.flush(out);
    ByteBuffer buffer = ByteBuffer.wrap(out.toByteArray());
    DoublePrecisionDecoderV2 decoder = new DoublePrecisionDecoderV2();
    double[] values = new double[expected.length];
    assertEquals(expected.length, decoder.readDoubles(buffer, values, 0, expected.length));
    assertArrayEquals(expected, values, 0.0);
  }

  @Test
  public void gorillaFloatBatchHandlesFullWidthXor() throws IOException {
    float[] expected = {0.0f, Float.intBitsToFloat(0x80000001)};
    SinglePrecisionEncoderV2 encoder = new SinglePrecisionEncoderV2();
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    for (float value : expected) {
      encoder.encode(value, out);
    }
    encoder.flush(out);
    ByteBuffer buffer = ByteBuffer.wrap(out.toByteArray());
    SinglePrecisionDecoderV2 decoder = new SinglePrecisionDecoderV2();
    float[] values = new float[expected.length];
    assertEquals(expected.length, decoder.readFloats(buffer, values, 0, expected.length));
    assertArrayEquals(expected, values, 0.0f);
  }

  @Test
  public void intRleBatchCoversAllBitWidths() throws IOException {
    for (int width = 1; width <= 32; width++) {
      int mask = width == 32 ? -1 : (1 << width) - 1;
      int[] expected = new int[4096];
      for (int i = 0; i < expected.length; i++) {
        expected[i] = (i % 2 == 0) ? 0 : mask;
      }
      IntRleEncoder encoder = new IntRleEncoder();
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      for (int value : expected) {
        encoder.encode(value, out);
      }
      encoder.flush(out);
      byte[] bytes = out.toByteArray();

      ByteBuffer scalarBuffer = ByteBuffer.wrap(bytes);
      IntRleDecoder scalar = new IntRleDecoder();
      int[] scalarValues = new int[expected.length];
      for (int i = 0; i < expected.length; i++) {
        scalarValues[i] = scalar.readInt(scalarBuffer);
      }

      ByteBuffer batchBuffer = ByteBuffer.wrap(bytes);
      IntRleDecoder batch = new IntRleDecoder();
      int[] batchValues = new int[expected.length];
      assertEquals(expected.length, batch.readInts(batchBuffer, batchValues, 0, expected.length));
      assertArrayEquals("width=" + width, expected, batchValues);
      assertArrayEquals("width=" + width, scalarValues, batchValues);
      assertEquals("width=" + width, scalarBuffer.position(), batchBuffer.position());
    }
  }

  @Test
  public void longRleBatchCoversAllBitWidths() throws IOException {
    for (int width = 1; width <= 64; width++) {
      long mask = width == 64 ? -1L : (1L << width) - 1;
      long[] expected = new long[4096];
      for (int i = 0; i < expected.length; i++) {
        expected[i] = (i % 2 == 0) ? 0L : mask;
      }
      LongRleEncoder encoder = new LongRleEncoder();
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      for (long value : expected) {
        encoder.encode(value, out);
      }
      encoder.flush(out);
      byte[] bytes = out.toByteArray();

      ByteBuffer scalarBuffer = ByteBuffer.wrap(bytes);
      LongRleDecoder scalar = new LongRleDecoder();
      long[] scalarValues = new long[expected.length];
      for (int i = 0; i < expected.length; i++) {
        scalarValues[i] = scalar.readLong(scalarBuffer);
      }

      ByteBuffer batchBuffer = ByteBuffer.wrap(bytes);
      LongRleDecoder batch = new LongRleDecoder();
      long[] batchValues = new long[expected.length];
      assertEquals(expected.length, batch.readLongs(batchBuffer, batchValues, 0, expected.length));
      assertArrayEquals("width=" + width, expected, batchValues);
      assertArrayEquals("width=" + width, scalarValues, batchValues);
      assertEquals("width=" + width, scalarBuffer.position(), batchBuffer.position());
    }
  }

  @Test
  public void intRleBatchStopsAtEndOfStream() throws IOException {
    int[] expected = {1, 0, 1};
    IntRleEncoder encoder = new IntRleEncoder();
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    for (int value : expected) {
      encoder.encode(value, out);
    }
    encoder.flush(out);
    byte[] bytes = out.toByteArray();

    ByteBuffer buffer = ByteBuffer.wrap(bytes);
    IntRleDecoder decoder = new IntRleDecoder();
    int[] values = new int[4];
    assertEquals(expected.length, decoder.readInts(buffer, values, 0, values.length));
    assertArrayEquals(expected, Arrays.copyOf(values, expected.length));
    assertEquals(bytes.length, buffer.position());
    // Once the stream is exhausted a short batch must stop rather than spin at EOF.
    assertEquals(0, decoder.readInts(buffer, values, 0, values.length));
  }

  @Test
  public void intRleBooleanBatchStopsAtEndOfStream() throws IOException {
    boolean[] expected = {true, false, true};
    IntRleEncoder encoder = new IntRleEncoder();
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    for (boolean value : expected) {
      encoder.encode(value, out);
    }
    encoder.flush(out);
    byte[] bytes = out.toByteArray();

    ByteBuffer buffer = ByteBuffer.wrap(bytes);
    IntRleDecoder decoder = new IntRleDecoder();
    boolean[] values = new boolean[4];
    assertEquals(expected.length, decoder.readBooleans(buffer, values, 0, values.length));
    assertArrayEquals(expected, Arrays.copyOf(values, expected.length));
    assertEquals(bytes.length, buffer.position());
    assertEquals(0, decoder.readBooleans(buffer, values, 0, values.length));
  }

  @Test
  public void longRleBatchStopsAtEndOfStream() throws IOException {
    long[] expected = {1L, 0L, 1L};
    LongRleEncoder encoder = new LongRleEncoder();
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    for (long value : expected) {
      encoder.encode(value, out);
    }
    encoder.flush(out);
    byte[] bytes = out.toByteArray();

    ByteBuffer buffer = ByteBuffer.wrap(bytes);
    LongRleDecoder decoder = new LongRleDecoder();
    long[] values = new long[4];
    assertEquals(expected.length, decoder.readLongs(buffer, values, 0, values.length));
    assertArrayEquals(expected, Arrays.copyOf(values, expected.length));
    assertEquals(bytes.length, buffer.position());
    assertEquals(0, decoder.readLongs(buffer, values, 0, values.length));
  }

  @Test
  public void intRleBatchRejectsZeroProgressRun() {
    // length=3, bitWidth=1, then a zero-count RLE run header plus its value byte. Decoding must
    // reject the malformed run instead of spinning on it.
    byte[] bytes = {3, 1, 0, 0};
    ByteBuffer buffer = ByteBuffer.wrap(bytes);
    IntRleDecoder decoder = new IntRleDecoder();
    try {
      decoder.readInts(buffer, new int[1], 0, 1);
      fail("Expected TsFileDecodingException");
    } catch (TsFileDecodingException expected) {
      // expected
    }
  }

  @Test
  public void gorillaDoubleBatchPreservesEmbeddedNaN() throws IOException {
    double[] expected = {1.0, Double.NaN, 2.0};
    DoublePrecisionEncoderV2 encoder = new DoublePrecisionEncoderV2();
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    for (double value : expected) {
      encoder.encode(value, out);
    }
    encoder.flush(out);
    byte[] bytes = out.toByteArray();

    ByteBuffer scalarBuffer = ByteBuffer.wrap(bytes);
    DoublePrecisionDecoderV2 scalar = new DoublePrecisionDecoderV2();
    double[] scalarValues = new double[expected.length];
    for (int i = 0; i < expected.length; i++) {
      scalarValues[i] = scalar.readDouble(scalarBuffer);
    }
    assertRawBits(expected, scalarValues);

    ByteBuffer batchBuffer = ByteBuffer.wrap(bytes);
    DoublePrecisionDecoderV2 batch = new DoublePrecisionDecoderV2();
    double[] batchValues = new double[expected.length];
    assertEquals(expected.length, batch.readDoubles(batchBuffer, batchValues, 0, expected.length));
    assertRawBits(expected, batchValues);
    assertEquals(15, scalarBuffer.position());
    assertEquals(scalarBuffer.position(), batchBuffer.position());
  }

  @Test
  public void gorillaFloatBatchPreservesEmbeddedNaN() throws IOException {
    float[] expected = {1.0f, Float.NaN, 2.0f};
    SinglePrecisionEncoderV2 encoder = new SinglePrecisionEncoderV2();
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    for (float value : expected) {
      encoder.encode(value, out);
    }
    encoder.flush(out);
    byte[] bytes = out.toByteArray();

    ByteBuffer scalarBuffer = ByteBuffer.wrap(bytes);
    SinglePrecisionDecoderV2 scalar = new SinglePrecisionDecoderV2();
    float[] scalarValues = new float[expected.length];
    for (int i = 0; i < expected.length; i++) {
      scalarValues[i] = scalar.readFloat(scalarBuffer);
    }
    assertRawBits(expected, scalarValues);

    ByteBuffer batchBuffer = ByteBuffer.wrap(bytes);
    SinglePrecisionDecoderV2 batch = new SinglePrecisionDecoderV2();
    float[] batchValues = new float[expected.length];
    assertEquals(expected.length, batch.readFloats(batchBuffer, batchValues, 0, expected.length));
    assertRawBits(expected, batchValues);
    assertEquals(scalarBuffer.position(), batchBuffer.position());
  }

  private static void assertRawBits(double[] expected, double[] actual) {
    for (int i = 0; i < expected.length; i++) {
      assertEquals(Double.doubleToRawLongBits(expected[i]), Double.doubleToRawLongBits(actual[i]));
    }
  }

  private static void assertRawBits(float[] expected, float[] actual) {
    for (int i = 0; i < expected.length; i++) {
      assertEquals(Float.floatToRawIntBits(expected[i]), Float.floatToRawIntBits(actual[i]));
    }
  }

  @Test
  public void plainDecoderDefaultBatchLoopsMatchPerValue() {
    int[] values = {1, -2, 3, 4, 5};
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    for (int value : values) {
      // Plain int values are zigzag-encoded varints: 0->0, -1->1, 1->2, ...
      out.write(value >= 0 ? value << 1 : ((-value) << 1) - 1);
    }
    byte[] bytes = out.toByteArray();
    ByteBuffer scalarBuffer = ByteBuffer.wrap(bytes);
    PlainDecoder scalar = new PlainDecoder();
    int[] scalarValues = new int[values.length];
    for (int i = 0; i < values.length; i++) {
      scalarValues[i] = scalar.readInt(scalarBuffer);
    }
    ByteBuffer batchBuffer = ByteBuffer.wrap(bytes);
    PlainDecoder batch = new PlainDecoder();
    int[] batchValues = new int[values.length];
    assertEquals(values.length, batch.readInts(batchBuffer, batchValues, 0, values.length));
    assertArrayEquals(values, scalarValues);
    assertArrayEquals(values, batchValues);
    assertEquals(scalarBuffer.position(), batchBuffer.position());
  }
}
