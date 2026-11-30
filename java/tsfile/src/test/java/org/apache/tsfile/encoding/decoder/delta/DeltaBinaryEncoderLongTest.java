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
package org.apache.tsfile.encoding.decoder.delta;

import org.apache.tsfile.encoding.decoder.DeltaBinaryDecoder;
import org.apache.tsfile.encoding.encoder.DeltaBinaryEncoder;

import org.junit.Before;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.text.DateFormat;
import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Random;
import java.util.stream.Stream;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class DeltaBinaryEncoderLongTest {

  private static int ROW_NUM = 10000;
  private final long BASIC_FACTOR = 1l << 32;
  ByteArrayOutputStream out;
  private DeltaBinaryEncoder writer;
  private DeltaBinaryDecoder reader;
  private Random ran = new Random();
  private ByteBuffer buffer;

  @Before
  public void test() {
    writer = new DeltaBinaryEncoder.LongDeltaEncoder();
    reader = new DeltaBinaryDecoder.LongDeltaDecoder();
  }

  @Test
  public void testBasic() throws IOException {
    reader.reset();
    long[] data = new long[ROW_NUM];
    for (int i = 0; i < ROW_NUM; i++) {
      data[i] = i * i * BASIC_FACTOR;
    }
    shouldReadAndWrite(data, ROW_NUM);
  }

  @Test
  public void testBoundInt() throws IOException {
    reader.reset();
    long[] data = new long[ROW_NUM];
    for (int i = 2; i < 21; i++) {
      boundInt(i, data);
    }
  }

  private void boundInt(int power, long[] data) throws IOException {
    reader.reset();
    for (int i = 0; i < ROW_NUM; i++) {
      data[i] = ran.nextInt((int) Math.pow(2, power)) * BASIC_FACTOR;
    }
    shouldReadAndWrite(data, ROW_NUM);
  }

  @Test
  public void testRandom() throws IOException {
    reader.reset();
    long[] data = new long[ROW_NUM];
    for (int i = 0; i < ROW_NUM; i++) {
      data[i] = ran.nextLong();
    }
    shouldReadAndWrite(data, ROW_NUM);
  }

  @Test
  public void testMaxMin() throws IOException {
    reader.reset();
    long[] data = new long[ROW_NUM];
    for (int i = 0; i < ROW_NUM; i++) {
      data[i] = (i & 1) == 0 ? Long.MAX_VALUE : Long.MIN_VALUE;
    }
    shouldReadAndWrite(data, ROW_NUM);
  }

  @Test
  public void testBitPackedDataBytesMatchFormat() {
    writer = new DeltaBinaryEncoder.LongDeltaEncoder();
    out = new ByteArrayOutputStream();
    writer.encode(10L, out);
    writer.encode(13L, out);
    writer.encode(15L, out);
    writer.flush(out);

    assertArrayEquals(
        new byte[] {
          0, 0, 0, 2, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 10, (byte) 0x80
        },
        out.toByteArray());
  }

  @Test
  public void testHeaderBytesMatchFormat() {
    writer = new DeltaBinaryEncoder.LongDeltaEncoder();
    out = new ByteArrayOutputStream();
    writer.encode(10L, out);
    writer.encode(13L, out);
    writer.flush(out);

    assertArrayEquals(
        new byte[] {0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0, 10},
        out.toByteArray());
  }

  @Test
  public void testFlushThenReusePreservesDeltaState() throws IOException {
    out = new ByteArrayOutputStream();
    long[] firstBatch = {Long.MIN_VALUE, 0, Long.MAX_VALUE};
    long[] secondBatch = {15, -10, 5};
    writeData(firstBatch, firstBatch.length);
    writeData(secondBatch, secondBatch.length);

    long[] expected = {Long.MIN_VALUE, 0, Long.MAX_VALUE, 15, -10, 5};
    buffer = ByteBuffer.wrap(out.toByteArray());
    int index = 0;
    while (reader.hasNext(buffer)) {
      assertEquals(expected[index++], reader.readLong(buffer));
    }
    assertEquals(expected.length, index);
  }

  @Test
  public void testLegacySubclassHooksRemainSupported() {
    LegacyHookLongDeltaEncoder legacyWriter = new LegacyHookLongDeltaEncoder();
    out = new ByteArrayOutputStream();
    legacyWriter.encode(10L, out);
    legacyWriter.encode(13L, out);
    legacyWriter.flush(out);

    assertEquals(1, legacyWriter.getDeltaTransformCalls());
    assertEquals(1, legacyWriter.getWidthCalculationCalls());
    assertArrayEquals(
        new byte[] {0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0, 10},
        out.toByteArray());
  }

  @Test
  public void testRegularEncoding() throws IOException {
    reader.reset();
    List<String> dates = getBetweenDate("1970-01-08", "1978-01-08");

    DateFormat dateFormat = new SimpleDateFormat("yyyy-MM-dd");

    ROW_NUM = dates.size();

    long[] data = new long[ROW_NUM];
    for (int i = 0; i < dates.size(); i++) {
      try {
        Date date = dateFormat.parse(dates.get(i));
        data[i] = date.getTime();
      } catch (ParseException e) {
        e.printStackTrace();
      }
    }

    shouldReadAndWrite(data, ROW_NUM);
  }

  @Test
  public void testRegularWithMissingPoints() throws IOException {
    reader.reset();
    List<String> dates = getBetweenDate("1970-01-08", "1978-01-08");

    DateFormat dateFormat = new SimpleDateFormat("yyyy-MM-dd");

    int kong = 0;
    for (int i = 0; i < dates.size(); i++) {
      if (i % 500 == 0) {
        kong++;
      }
    }

    ROW_NUM = dates.size() - kong;

    long[] data = new long[ROW_NUM];
    int j = 0;
    for (int i = 0; i < dates.size(); i++) {
      if (i % 500 == 0) {
        continue;
      }

      try {
        Date date = dateFormat.parse(dates.get(i));
        data[j++] = date.getTime();
      } catch (ParseException e) {
        e.printStackTrace();
      }
    }

    shouldReadAndWrite(data, ROW_NUM);
  }

  @Test
  public void testResizesOversizedBufferAfterSmallPack()
      throws IOException, ReflectiveOperationException {
    writer = new DeltaBinaryEncoder.LongDeltaEncoder(4096);
    InspectableLongDeltaDecoder inspectableReader = new InspectableLongDeltaDecoder();
    reader = inspectableReader;
    long[] data = new long[4100];
    for (int i = 0; i < data.length; i++) {
      data[i] = (i & 1) == 0 ? 0 : 1L << 40;
    }

    shouldReadAndWrite(data, data.length);

    assertTrue(inspectableReader.getDeltaBufferCapacity() <= 1024);
    assertTrue(getDataBufferCapacity(inspectableReader) <= 128);
  }

  private List<String> getBetweenDate(String start, String end) {
    List<String> list = new ArrayList<>();
    LocalDate startDate = LocalDate.parse(start);
    LocalDate endDate = LocalDate.parse(end);

    long distance = ChronoUnit.DAYS.between(startDate, endDate);
    if (distance < 1) {
      return list;
    }
    Stream.iterate(
            startDate,
            d -> {
              return d.plusDays(1);
            })
        .limit(distance + 1)
        .forEach(
            f -> {
              list.add(f.toString());
            });
    return list;
  }

  private void writeData(long[] data, int length) {
    for (int i = 0; i < length; i++) {
      writer.encode(data[i], out);
    }
    writer.flush(out);
  }

  private void shouldReadAndWrite(long[] data, int length) throws IOException {
    out = new ByteArrayOutputStream();
    writeData(data, length);
    byte[] page = out.toByteArray();
    buffer = ByteBuffer.wrap(page);
    int i = 0;
    while (reader.hasNext(buffer)) {
      assertEquals(data[i++], reader.readLong(buffer));
    }
    assertEquals(length, i);
  }

  private static class InspectableLongDeltaDecoder extends DeltaBinaryDecoder.LongDeltaDecoder {
    int getDeltaBufferCapacity() {
      return deltaBuf.length;
    }
  }

  private static class LegacyHookLongDeltaEncoder extends DeltaBinaryEncoder.LongDeltaEncoder {
    private int deltaTransformCalls;
    private int widthCalculationCalls;

    @Override
    protected void calcTwoDiff(int i) {
      deltaTransformCalls++;
      super.calcTwoDiff(i);
    }

    @Override
    protected int calculateBitWidthsForDeltaBlockBuffer() {
      widthCalculationCalls++;
      return super.calculateBitWidthsForDeltaBlockBuffer();
    }

    int getDeltaTransformCalls() {
      return deltaTransformCalls;
    }

    int getWidthCalculationCalls() {
      return widthCalculationCalls;
    }
  }

  private int getDataBufferCapacity(DeltaBinaryDecoder decoder)
      throws ReflectiveOperationException {
    for (Field dataField : DeltaBinaryDecoder.LongDeltaDecoder.class.getDeclaredFields()) {
      if (dataField.getType() == long[].class) {
        dataField.setAccessible(true);
        return ((long[]) dataField.get(decoder)).length;
      }
    }
    throw new AssertionError();
  }
}
