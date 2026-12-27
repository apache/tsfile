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
package org.apache.tsfile.write.writer;

import org.apache.tsfile.compress.ICompressor;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.write.page.ValuePageWriter;
import org.apache.tsfile.write.schema.MeasurementSchema;

import org.junit.Test;

import java.io.IOException;
import java.nio.ByteBuffer;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;

public class ValuePageWriterBatchTest {

  @Test
  public void testIntBitmapBatchMatchesScalarForBothBitmapRepresentations() throws IOException {
    for (BitMap nulls : newBitMaps(16)) {
      MeasurementSchema schema =
          new MeasurementSchema(
              "s", TSDataType.INT32, TSEncoding.TS_2DIFF, CompressionType.UNCOMPRESSED);
      ValuePageWriter batch = newWriter(schema);
      ValuePageWriter scalar = newWriter(schema);
      int count = nulls.getSize();
      long[] times = new long[count];
      int[] values = new int[count];
      for (int i = 0; i < count; i++) {
        times[i] = i;
        values[i] = i * 7;
        if (i % 4 == 0) {
          nulls.mark(i);
        }
      }

      batch.write(times, values, nulls, 0, count, 0);
      for (int i = 0; i < count; i++) {
        scalar.write(times[i], values[i], nulls.isMarked(i));
      }

      assertArrayEquals(
          toBytes(batch.getUncompressedBytes()), toBytes(scalar.getUncompressedBytes()));
      assertEquals(batch.getStatistics(), scalar.getStatistics());
    }
  }

  @Test
  public void testBinaryBitmapBatchMatchesScalarForBothBitmapRepresentations() throws IOException {
    for (BitMap nulls : newBitMaps(16)) {
      MeasurementSchema schema =
          new MeasurementSchema(
              "s", TSDataType.TEXT, TSEncoding.PLAIN, CompressionType.UNCOMPRESSED);
      ValuePageWriter batch = newWriter(schema);
      ValuePageWriter scalar = newWriter(schema);
      int count = nulls.getSize();
      long[] times = new long[count];
      Binary[] values = new Binary[count];
      for (int i = 0; i < count; i++) {
        times[i] = i;
        values[i] = new Binary(new byte[] {(byte) i, (byte) (i + 1)});
        if (i % 4 == 0) {
          nulls.mark(i);
        }
      }

      batch.write(times, values, nulls, 0, count, 0);
      for (int i = 0; i < count; i++) {
        scalar.write(times[i], values[i], nulls.isMarked(i));
      }

      assertArrayEquals(
          toBytes(batch.getUncompressedBytes()), toBytes(scalar.getUncompressedBytes()));
      assertEquals(batch.getStatistics(), scalar.getStatistics());
    }
  }

  @Test
  public void testBooleanBitmapBatchMatchesScalarForBothBitmapRepresentations() throws IOException {
    for (BitMap nulls : newBitMaps(16)) {
      MeasurementSchema schema =
          new MeasurementSchema(
              "s", TSDataType.BOOLEAN, TSEncoding.RLE, CompressionType.UNCOMPRESSED);
      ValuePageWriter batch = newWriter(schema);
      ValuePageWriter scalar = newWriter(schema);
      int count = nulls.getSize();
      long[] times = new long[count];
      boolean[] values = new boolean[count];
      for (int i = 0; i < count; i++) {
        times[i] = i;
        values[i] = (i & 1) == 0;
        if (i % 4 == 0) {
          nulls.mark(i);
        }
      }

      batch.write(times, values, nulls, 0, count, 0);
      for (int i = 0; i < count; i++) {
        scalar.write(times[i], values[i], nulls.isMarked(i));
      }

      assertArrayEquals(
          toBytes(batch.getUncompressedBytes()), toBytes(scalar.getUncompressedBytes()));
      assertEquals(batch.getStatistics(), scalar.getStatistics());
    }
  }

  @Test
  public void testLongBitmapBatchMatchesScalarForBothBitmapRepresentations() throws IOException {
    for (BitMap nulls : newBitMaps(16)) {
      MeasurementSchema schema =
          new MeasurementSchema(
              "s", TSDataType.INT64, TSEncoding.TS_2DIFF, CompressionType.UNCOMPRESSED);
      ValuePageWriter batch = newWriter(schema);
      ValuePageWriter scalar = newWriter(schema);
      int count = nulls.getSize();
      long[] times = new long[count];
      long[] values = new long[count];
      for (int i = 0; i < count; i++) {
        times[i] = i;
        values[i] = i * 1000000007L;
        if (i % 4 == 0) {
          nulls.mark(i);
        }
      }

      batch.write(times, values, nulls, 0, count, 0);
      for (int i = 0; i < count; i++) {
        scalar.write(times[i], values[i], nulls.isMarked(i));
      }

      assertArrayEquals(
          toBytes(batch.getUncompressedBytes()), toBytes(scalar.getUncompressedBytes()));
      assertEquals(batch.getStatistics(), scalar.getStatistics());
    }
  }

  @Test
  public void testFloatBitmapBatchMatchesScalarForBothBitmapRepresentations() throws IOException {
    for (BitMap nulls : newBitMaps(16)) {
      MeasurementSchema schema =
          new MeasurementSchema(
              "s", TSDataType.FLOAT, TSEncoding.GORILLA, CompressionType.UNCOMPRESSED);
      ValuePageWriter batch = newWriter(schema);
      ValuePageWriter scalar = newWriter(schema);
      int count = nulls.getSize();
      long[] times = new long[count];
      float[] values = new float[count];
      for (int i = 0; i < count; i++) {
        times[i] = i;
        values[i] = i * 1.25F;
        if (i % 4 == 0) {
          nulls.mark(i);
        }
      }

      batch.write(times, values, nulls, 0, count, 0);
      for (int i = 0; i < count; i++) {
        scalar.write(times[i], values[i], nulls.isMarked(i));
      }

      assertArrayEquals(
          toBytes(batch.getUncompressedBytes()), toBytes(scalar.getUncompressedBytes()));
      assertEquals(batch.getStatistics(), scalar.getStatistics());
    }
  }

  @Test
  public void testDoubleBitmapBatchMatchesScalarForBothBitmapRepresentations() throws IOException {
    for (BitMap nulls : newBitMaps(16)) {
      MeasurementSchema schema =
          new MeasurementSchema(
              "s", TSDataType.DOUBLE, TSEncoding.GORILLA, CompressionType.UNCOMPRESSED);
      ValuePageWriter batch = newWriter(schema);
      ValuePageWriter scalar = newWriter(schema);
      int count = nulls.getSize();
      long[] times = new long[count];
      double[] values = new double[count];
      for (int i = 0; i < count; i++) {
        times[i] = i;
        values[i] = i * 1.25D;
        if (i % 4 == 0) {
          nulls.mark(i);
        }
      }

      batch.write(times, values, nulls, 0, count, 0);
      for (int i = 0; i < count; i++) {
        scalar.write(times[i], values[i], nulls.isMarked(i));
      }

      assertArrayEquals(
          toBytes(batch.getUncompressedBytes()), toBytes(scalar.getUncompressedBytes()));
      assertEquals(batch.getStatistics(), scalar.getStatistics());
    }
  }

  private static BitMap[] newBitMaps(int size) {
    return new BitMap[] {new BitMap(size), BitMap.createBitMapDynamically(size)};
  }

  private static ValuePageWriter newWriter(MeasurementSchema schema) {
    return new ValuePageWriter(
        schema.getValueEncoder(),
        ICompressor.getCompressor(CompressionType.UNCOMPRESSED),
        schema.getType());
  }

  private static byte[] toBytes(ByteBuffer buffer) {
    ByteBuffer duplicate = buffer.duplicate();
    byte[] bytes = new byte[duplicate.remaining()];
    duplicate.get(bytes);
    return bytes;
  }
}
