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

import org.apache.tsfile.encoding.encoder.DeltaBinaryEncoder;
import org.apache.tsfile.encoding.encoder.DoublePrecisionEncoderV2;
import org.apache.tsfile.encoding.encoder.IntRleEncoder;
import org.apache.tsfile.encoding.encoder.LongRleEncoder;
import org.apache.tsfile.encoding.encoder.SinglePrecisionEncoderV2;

import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Random;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;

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
    for (int i = 0; i < COUNT; i++) {
      scalarValues[i] = scalar.readInt(scalarBuffer);
    }

    ByteBuffer batchBuffer = ByteBuffer.wrap(bytes);
    IntRleDecoder batch = new IntRleDecoder();
    int[] batchValues = new int[COUNT];
    assertEquals(COUNT, batch.readInts(batchBuffer, batchValues, 0, COUNT));
    assertArrayEquals(scalarValues, batchValues);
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
    for (int i = 0; i < COUNT; i++) {
      scalarValues[i] = scalar.readBoolean(scalarBuffer);
    }

    ByteBuffer batchBuffer = ByteBuffer.wrap(bytes);
    IntRleDecoder batch = new IntRleDecoder();
    boolean[] batchValues = new boolean[COUNT];
    assertEquals(COUNT, batch.readBooleans(batchBuffer, batchValues, 0, COUNT));
    assertArrayEquals(scalarValues, batchValues);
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
    for (int i = 0; i < COUNT; i++) {
      scalarValues[i] = scalar.readLong(scalarBuffer);
    }

    ByteBuffer batchBuffer = ByteBuffer.wrap(bytes);
    LongRleDecoder batch = new LongRleDecoder();
    long[] batchValues = new long[COUNT];
    assertEquals(COUNT, batch.readLongs(batchBuffer, batchValues, 0, COUNT));
    assertArrayEquals(scalarValues, batchValues);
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
    for (int i = 0; i < COUNT; i++) {
      scalarValues[i] = scalar.readInt(scalarBuffer);
    }

    ByteBuffer batchBuffer = ByteBuffer.wrap(bytes);
    DeltaBinaryDecoder.IntDeltaDecoder batch = new DeltaBinaryDecoder.IntDeltaDecoder();
    int[] batchValues = new int[COUNT];
    assertEquals(COUNT, batch.readInts(batchBuffer, batchValues, 0, COUNT));
    assertArrayEquals(scalarValues, batchValues);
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
    for (int i = 0; i < COUNT; i++) {
      scalarValues[i] = scalar.readLong(scalarBuffer);
    }

    ByteBuffer batchBuffer = ByteBuffer.wrap(bytes);
    DeltaBinaryDecoder.LongDeltaDecoder batch = new DeltaBinaryDecoder.LongDeltaDecoder();
    long[] batchValues = new long[COUNT];
    assertEquals(COUNT, batch.readLongs(batchBuffer, batchValues, 0, COUNT));
    assertArrayEquals(scalarValues, batchValues);
    assertEquals(scalarBuffer.position(), batchBuffer.position());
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
    for (int i = 0; i < COUNT; i++) {
      scalarValues[i] = scalar.readDouble(scalarBuffer);
    }

    ByteBuffer batchBuffer = ByteBuffer.wrap(bytes);
    DoublePrecisionDecoderV2 batch = new DoublePrecisionDecoderV2();
    double[] batchValues = new double[COUNT];
    assertEquals(COUNT, batch.readDoubles(batchBuffer, batchValues, 0, COUNT));
    assertArrayEquals(scalarValues, batchValues, 0.0);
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
    for (int i = 0; i < COUNT; i++) {
      scalarValues[i] = scalar.readFloat(scalarBuffer);
    }

    ByteBuffer batchBuffer = ByteBuffer.wrap(bytes);
    SinglePrecisionDecoderV2 batch = new SinglePrecisionDecoderV2();
    float[] batchValues = new float[COUNT];
    assertEquals(COUNT, batch.readFloats(batchBuffer, batchValues, 0, COUNT));
    assertArrayEquals(scalarValues, batchValues, 0.0f);
    assertEquals(scalarBuffer.position(), batchBuffer.position());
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
      assertArrayEquals("width=" + width, scalarValues, batchValues);
      assertEquals("width=" + width, scalarBuffer.position(), batchBuffer.position());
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
