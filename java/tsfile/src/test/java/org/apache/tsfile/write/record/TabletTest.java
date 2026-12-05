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

package org.apache.tsfile.write.record;

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.read.common.type.service.TypeService;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.utils.BytesUtils;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.utils.PublicBAOS;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;

import org.junit.Assert;
import org.junit.Test;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.BufferOverflowException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verifyNoInteractions;

public class TabletTest {

  private static final TypeService<SampleValueGenerator> SAMPLE_VALUE_SERVICE =
      type ->
          switch (type.getTypeEnum()) {
            case BOOLEAN -> (row, col, variableBinaryLength) -> (row + col) % 2 == 0;
            case INT32 -> (row, col, variableBinaryLength) -> row + col * 100;
            case INT64, TIMESTAMP ->
                (row, col, variableBinaryLength) -> (long) (valueOffset(row, col) * 1_000_000L);
            case FLOAT -> (row, col, variableBinaryLength) -> (row + col) * 1.5f;
            case DOUBLE -> (row, col, variableBinaryLength) -> (row + col) * 2.5;
            case TEXT, STRING ->
                (row, col, variableBinaryLength) ->
                    stringOfLength(binaryPayloadLength(variableBinaryLength, row, col));
            case BLOB ->
                (row, col, variableBinaryLength) ->
                    binaryOfLength(binaryPayloadLength(variableBinaryLength, row, col));
            case DATE ->
                (row, col, variableBinaryLength) ->
                    LocalDate.of(2000 + (row % 20), (col % 12) + 1, (row % 28) + 1);
            case OBJECT, ROW, UNKNOWN, VECTOR ->
                (row, col, variableBinaryLength) -> {
                  throw new IllegalArgumentException(
                      "Unsupported type in test: " + type.getTypeEnum());
                };
          };

  private static final TypeService<TabletValueWriter> WRITE_TABLET_VALUE_SERVICE =
      type ->
          switch (type.getTypeEnum()) {
            case INT32 -> (tablet, row, col, value) -> tablet.addValue(row, col, value);
            case INT64, TIMESTAMP ->
                (tablet, row, col, value) -> tablet.addValue(row, col, (long) value);
            case FLOAT -> (tablet, row, col, value) -> tablet.addValue(row, col, value * 1.0f);
            case DOUBLE -> (tablet, row, col, value) -> tablet.addValue(row, col, value * 1.0);
            case BOOLEAN -> (tablet, row, col, value) -> tablet.addValue(row, col, value % 2 == 0);
            case BLOB, STRING, TEXT ->
                (tablet, row, col, value) -> tablet.addValue(row, col, String.valueOf(value));
            case OBJECT ->
                (tablet, row, col, value) ->
                    tablet.addValue(row, col, value % 2 == 0, value, new byte[] {(byte) row});
            case DATE ->
                (tablet, row, col, value) -> tablet.addValue(row, col, LocalDate.of(value, 1, 1));
            case ROW, UNKNOWN, VECTOR ->
                (tablet, row, col, value) -> {
                  throw new IllegalArgumentException(
                      "Unsupported type in test: " + type.getTypeEnum());
                };
          };

  private static final TypeService<TabletValueChecker> CHECK_TABLET_VALUE_SERVICE =
      type ->
          switch (type.getTypeEnum()) {
            case INT32 -> (tablet, row, col) -> assertEquals(row, tablet.getValue(row, col));
            case INT64, TIMESTAMP ->
                (tablet, row, col) -> assertEquals((long) row, tablet.getValue(row, col));
            case FLOAT ->
                (tablet, row, col) ->
                    assertEquals(row * 1.0f, (float) tablet.getValue(row, col), 0.0001f);
            case DOUBLE ->
                (tablet, row, col) ->
                    assertEquals(row * 1.0, (double) tablet.getValue(row, col), 0.0001);
            case BOOLEAN ->
                (tablet, row, col) -> assertEquals(row % 2 == 0, tablet.getValue(row, col));
            case BLOB, STRING, TEXT ->
                (tablet, row, col) ->
                    assertEquals(
                        new Binary(String.valueOf(row).getBytes(StandardCharsets.UTF_8)),
                        tablet.getValue(row, col));
            case OBJECT ->
                (tablet, row, col) -> {
                  byte[] content = new byte[] {(byte) row};
                  byte[] expected = new byte[content.length + 9];
                  expected[0] = (byte) (row % 2);
                  System.arraycopy(BytesUtils.longToBytes(row), 0, expected, 1, 8);
                  System.arraycopy(content, 0, expected, 9, content.length);
                  assertEquals(new Binary(expected), tablet.getValue(row, col));
                };
            case DATE ->
                (tablet, row, col) ->
                    assertEquals(LocalDate.of(row, 1, 1), tablet.getValue(row, col));
            case ROW, UNKNOWN, VECTOR ->
                (tablet, row, col) -> {
                  throw new IllegalArgumentException(
                      "Unsupported type in test: " + type.getTypeEnum());
                };
          };

  static {
    SAMPLE_VALUE_SERVICE.check();
    WRITE_TABLET_VALUE_SERVICE.check();
    CHECK_TABLET_VALUE_SERVICE.check();
  }

  @Test
  public void testAddValue() {
    Tablet tablet =
        new Tablet(
            "root.testsg.d1",
            Arrays.asList(
                new MeasurementSchema("s1", TSDataType.BOOLEAN),
                new MeasurementSchema("s2", TSDataType.BOOLEAN)));
    tablet.addTimestamp(0, 0);
    tablet.addValue("s1", 0, true);
    tablet.addValue("s2", 0, true);
    tablet.addTimestamp(1, 1);
    tablet.addValue(1, 0, false);
    tablet.addValue(1, 1, true);
    tablet.addTimestamp(2, 2);
    tablet.addValue(2, 0, true);

    Assert.assertEquals(tablet.getRowSize(), 3);
    Assert.assertTrue((Boolean) tablet.getValue(0, 0));
    Assert.assertTrue((Boolean) tablet.getValue(0, 1));
    Assert.assertFalse((Boolean) tablet.getValue(1, 0));
    Assert.assertTrue((Boolean) tablet.getValue(1, 1));
    Assert.assertTrue((Boolean) tablet.getValue(2, 0));
    Assert.assertFalse(tablet.getBitMaps()[0].isMarked(0));
    Assert.assertFalse(tablet.getBitMaps()[0].isMarked(1));
    Assert.assertFalse(tablet.getBitMaps()[0].isMarked(2));
    Assert.assertFalse(tablet.getBitMaps()[1].isMarked(0));
    Assert.assertFalse(tablet.getBitMaps()[1].isMarked(1));
    Assert.assertTrue(tablet.getBitMaps()[1].isMarked(2));

    tablet.addTimestamp(9, 9);
    Assert.assertEquals(10, tablet.getRowSize());

    tablet.reset();
    Assert.assertEquals(0, tablet.getRowSize());
    Assert.assertTrue(tablet.getBitMaps()[0].isAllMarked());
    Assert.assertTrue(tablet.getBitMaps()[0].isAllMarked());
    Assert.assertTrue(tablet.getBitMaps()[0].isAllMarked());
  }

  @Test
  public void testEditDeserializedTabletPreservesOtherRows() throws IOException {
    Tablet tablet =
        new Tablet("root.sg.d1", List.of(new MeasurementSchema("s", TSDataType.INT32)), 3);
    tablet.addTimestamp(0, 10);
    tablet.addValue(0, 0, 70);
    tablet.addTimestamp(1, 20);
    tablet.addValue(1, 0, 80);
    tablet.addTimestamp(2, 30);

    Tablet copy = Tablet.deserialize(tablet.serialize());
    copy.addValue(0, 0, 71);
    Tablet reread = Tablet.deserialize(copy.serialize());
    assertEquals(71, reread.getValue(0, 0));
    assertEquals(80, reread.getValue(1, 0));
    assertNull(reread.getValue(2, 0));

    copy.reset();
    copy.addTimestamp(0, 40);
    assertNull(copy.getValue(0, 0));
  }

  @Test
  public void testTypedNullOverwritesDeserializedValues() throws IOException {
    Tablet source =
        new Tablet(
            "root.sg.d1",
            List.of(
                new MeasurementSchema("text", TSDataType.TEXT),
                new MeasurementSchema("blob", TSDataType.BLOB),
                new MeasurementSchema("path", TSDataType.OBJECT),
                new MeasurementSchema("pathBytes", TSDataType.OBJECT),
                new MeasurementSchema("date", TSDataType.DATE)),
            2);
    for (int row = 0; row < 2; row++) {
      source.addTimestamp(row, row);
      source.addValue(row, 0, "text");
      source.addValue(row, 1, new byte[] {1});
      source.addObjectPathValue(row, 2, "file");
      source.addObjectPathValue(row, 3, new byte[] {2});
      source.addValue(row, 4, LocalDate.of(2024, 1, 1));
    }

    Tablet copy = Tablet.deserialize(source.serialize());
    copy.addValue(0, "text", (String) null);
    copy.addValue(0, "blob", (byte[]) null);
    copy.addObjectPathValue(0, "path", (String) null);
    copy.addObjectPathValue(0, "pathBytes", (byte[]) null);
    copy.addValue(0, "date", (LocalDate) null);

    for (int col = 0; col < 4; col++) {
      assertEquals(Binary.EMPTY_VALUE, ((Binary[]) copy.getValues()[col])[0]);
    }
    assertEquals(LocalDate.of(1000, 1, 1), ((LocalDate[]) copy.getValues()[4])[0]);
    Tablet reread = Tablet.deserialize(copy.serialize());
    for (int col = 0; col < source.getSchemas().size(); col++) {
      assertTrue(reread.isNull(0, col));
      assertEquals(source.getValue(1, col), reread.getValue(1, col));
    }
  }

  @Test
  public void testEditDeserializedTabletWithOmittedColumnBitMap() throws IOException {
    Tablet tablet =
        new Tablet("root.sg.d1", List.of(new MeasurementSchema("s", TSDataType.INT32)), 2);
    tablet.addTimestamp(0, 10);
    tablet.addValue(0, 0, 70);
    tablet.addTimestamp(1, 20);
    tablet.addValue(1, 0, 80);

    Tablet copy = Tablet.deserialize(tablet.serialize());
    copy.addValue("s", 0, null);
    assertNull(copy.getValue(0, 0));
    assertEquals(80, copy.getValue(1, 0));
  }

  @Test
  public void testEditDeserializedTabletWithoutBitMaps() throws IOException {
    Tablet tablet =
        new Tablet(
            "root.sg.d1",
            List.of(new MeasurementSchema("s", TSDataType.INT32)),
            new long[] {10, 20},
            new Object[] {new int[] {70, 80}},
            null,
            2);

    Tablet copy = Tablet.deserialize(tablet.serialize());
    copy.addTimestamp(0, 11);
    assertEquals(70, copy.getValue(0, 0));
    assertEquals(80, copy.getValue(1, 0));
    copy.addValue("s", 0, null);
    assertNull(copy.getValue(0, 0));
    assertEquals(80, copy.getValue(1, 0));
  }

  @Test
  public void testEditTabletWithSuppliedColumns() {
    List<IMeasurementSchema> schemas =
        List.of(
            new MeasurementSchema("a", TSDataType.INT32),
            new MeasurementSchema("b", TSDataType.INT32));
    for (boolean tableModel : new boolean[] {false, true}) {
      long[] timestamps = {10, 20};
      Object[] values = {new int[] {1, 2}, new int[] {3, 4}};
      BitMap[] bitMaps = {null, new BitMap(2)};
      bitMaps[1].mark(0);
      Tablet tablet =
          tableModel
              ? new Tablet(
                  "t",
                  schemas,
                  List.of(ColumnCategory.FIELD, ColumnCategory.FIELD),
                  timestamps,
                  values,
                  bitMaps,
                  2)
              : new Tablet("root.sg.d1", schemas, timestamps, values, bitMaps, 2);

      tablet.addTimestamp(0, 11);
      assertEquals(2, tablet.getValue(1, 0));
      tablet.addValue("a", 1, null);
      assertEquals(1, tablet.getValue(0, 0));
      assertNull(tablet.getValue(1, 0));
      assertNull(tablet.getValue(0, 1));
      assertEquals(4, tablet.getValue(1, 1));
    }
  }

  @Test
  public void testTimestampOnlyRowsAfterAppendingToDeserializedTablet() throws IOException {
    List<IMeasurementSchema> schemas =
        List.of(
            new MeasurementSchema("a", TSDataType.INT32),
            new MeasurementSchema("b", TSDataType.INT32));
    Tablet source = new Tablet("root.sg.d1", schemas, 1);
    source.addTimestamp(0, 10);
    source.addValue(0, 0, 1);
    Tablet target = Tablet.deserialize(source.serialize());

    assertTrue(target.append(source, 4));
    target.addTimestamp(2, 30);
    assertEquals(1, target.getValue(0, 0));
    assertEquals(1, target.getValue(1, 0));
    assertNull(target.getValue(1, 1));
    assertNull(target.getValue(2, 0));
    assertNull(target.getValue(2, 1));

    assertTrue(target.append(source, 16));
    target.addTimestamp(8, 90);
    assertEquals(1, target.getValue(3, 0));
    assertNull(target.getValue(3, 1));
    assertNull(target.getValue(8, 0));
    assertNull(target.getValue(8, 1));
  }

  @Test
  public void testAppendWithOversizedBackingArrays() throws IOException {
    List<IMeasurementSchema> schemas = List.of(new MeasurementSchema("s", TSDataType.INT32));
    Tablet target =
        new Tablet(
            "root.sg.d1",
            schemas,
            new long[] {10, 20, 0, 0, 0, 0, 0, 0},
            new Object[] {new int[] {70, 80, 0, 733, 0, 0, 0, 0}},
            null,
            2);
    target.addValue("s", 0, 71);
    Tablet source =
        new Tablet("root.sg.d1", schemas, new long[] {30}, new Object[] {new int[] {90}}, null, 1);

    assertTrue(target.append(source, 8));
    target.addTimestamp(3, 40);

    Tablet reread = Tablet.deserialize(target.serialize());
    assertEquals(71, reread.getValue(0, 0));
    assertEquals(80, reread.getValue(1, 0));
    assertEquals(90, reread.getValue(2, 0));
    assertEquals(40, reread.getTimestamp(3));
    assertNull(reread.getValue(3, 0));
  }

  @Test
  public void testEditDeserializedTabletWithTrimmedBitMap() throws IOException {
    Tablet source =
        new Tablet("root.sg.d1", List.of(new MeasurementSchema("s", TSDataType.INT32)), 64);
    source.addTimestamp(0, 10);
    source.addValue("s", 0, 70);
    source.addTimestamp(63, 630);
    source.addValue("s", 63, 99);

    Tablet target = Tablet.deserialize(source.serialize());
    target.setRowSize(2);
    target.getBitMaps()[0] = target.getBitMaps()[0].getRegion(0, 2);
    target.addValue("s", 0, 71);
    assertEquals(71, target.getValue(0, 0));
    assertNull(target.getValue(1, 0));

    target.addTimestamp(63, 640);
    Tablet reread = Tablet.deserialize(target.serialize());
    assertNull(reread.getValue(2, 0));
    assertNull(reread.getValue(63, 0));
  }

  @Test
  public void testReuseAfterInspectingBitMapsDoesNotRescanOtherColumns() {
    Tablet tablet =
        new Tablet(
            "root.sg.d1",
            List.of(
                new MeasurementSchema("a", TSDataType.INT32),
                new MeasurementSchema("b", TSDataType.INT32)),
            4);
    tablet.addTimestamp(0, 10);
    tablet.addValue(0, 1, 7);
    BitMap[] bitMaps = tablet.getBitMaps();
    BitMap otherColumn = spy(bitMaps[1].getRegion(0, 1));
    bitMaps[1] = otherColumn;
    tablet.addTimestamp(1, 20);
    assertEquals(7, tablet.getValue(0, 1));
    assertNull(tablet.getValue(1, 1));

    clearInvocations(otherColumn);
    tablet.addValue(2, 0, 30);
    tablet.addTimestamp(2, 30);
    verifyNoInteractions(otherColumn);

    tablet.getBitMaps();
    tablet.reset();
    clearInvocations(otherColumn);
    tablet.addTimestamp(0, 40);
    tablet.addValue(0, 0, 40);
    tablet.addValue(1, 0, 50);
    tablet.addTimestamp(1, 50);
    verifyNoInteractions(otherColumn);
  }

  @Test
  public void testAppendPreservesCompactedBitMapsUntilReservedRowsAreUsed() throws IOException {
    List<IMeasurementSchema> schemas =
        List.of(
            new MeasurementSchema("a", TSDataType.BOOLEAN),
            new MeasurementSchema("b", TSDataType.BOOLEAN));
    Tablet target = new Tablet("root.sg.d1", schemas, 1);
    target.addTimestamp(0, 10);
    target.addValue(0, 0, true);
    target.addValue(0, 1, true);
    target.setBitMaps(null);
    Tablet source =
        new Tablet(
            "root.sg.d1",
            schemas,
            new long[] {20},
            new Object[] {new boolean[] {false}, new boolean[] {true}},
            null,
            1);

    assertTrue(target.append(source, 4096));
    assertNull(target.getBitMaps());
    target.addValue(3, 1, false);
    target.addTimestamp(4, 50);

    Tablet reread = Tablet.deserialize(target.serialize());
    assertEquals(true, reread.getValue(0, 0));
    assertEquals(false, reread.getValue(1, 0));
    assertEquals(true, reread.getValue(1, 1));
    assertNull(reread.getValue(2, 0));
    assertNull(reread.getValue(2, 1));
    assertNull(reread.getValue(3, 0));
    assertEquals(false, reread.getValue(3, 1));
    assertNull(reread.getValue(4, 0));
    assertNull(reread.getValue(4, 1));
  }

  @Test
  public void testAppendNullIntoPartiallyCompactedTablet() throws IOException {
    List<IMeasurementSchema> schemas =
        List.of(
            new MeasurementSchema("a", TSDataType.INT32),
            new MeasurementSchema("b", TSDataType.INT32),
            new MeasurementSchema("c", TSDataType.INT32));
    Tablet target = new Tablet("root.sg.d1", schemas, 8);
    target.addTimestamp(0, 10);
    target.addValue(0, 0, 11);
    target.addValue(0, 1, 12);
    target.addValue(4, 2, 43);
    target.setBitMaps(new BitMap[] {null, null, target.getBitMaps()[2]});

    Tablet source = new Tablet("root.sg.d1", schemas, 1);
    source.addTimestamp(0, 20);
    source.addValue(0, 1, 22);
    source.getBitMaps()[1] = null;

    assertTrue(target.append(source));
    target.addValue("b", 0, null);
    target.addTimestamp(4, 50);

    Tablet reread = Tablet.deserialize(target.serialize());
    assertEquals(11, reread.getValue(0, 0));
    assertNull(reread.getValue(0, 1));
    assertNull(reread.getValue(1, 0));
    assertEquals(22, reread.getValue(1, 1));
    assertNull(reread.getValue(4, 0));
    assertNull(reread.getValue(4, 1));
    assertEquals(43, reread.getValue(4, 2));
  }

  @Test
  public void testResetDeserializedTabletBeforeFirstEdit() throws IOException {
    Tablet tablet =
        new Tablet("root.sg.d1", List.of(new MeasurementSchema("s", TSDataType.INT32)), 2);
    tablet.addTimestamp(0, 10);
    tablet.addTimestamp(1, 20);
    tablet.addValue(1, 0, 80);

    Tablet copy = Tablet.deserialize(tablet.serialize());
    copy.reset();
    copy.getTimestamps()[0] = 30;
    ((int[]) copy.getValues()[0])[0] = 90;
    copy.setRowSize(1);
    assertEquals(90, copy.getValue(0, 0));

    copy.reset();
    copy.addTimestamp(0, 40);
    assertNull(copy.getValue(0, 0));
  }

  @Test
  public void testSerializationAndDeSerialization() {
    final String deviceId = "root.sg";
    final List<IMeasurementSchema> measurementSchemas = new ArrayList<>();
    measurementSchemas.add(new MeasurementSchema("s0", TSDataType.INT32, TSEncoding.PLAIN));
    measurementSchemas.add(new MeasurementSchema("s1", TSDataType.INT64, TSEncoding.PLAIN));

    final int rowSize = 100;
    final long[] timestamps = new long[rowSize];
    final Object[] values = new Object[2];
    values[0] = new int[rowSize];
    values[1] = new long[rowSize];

    for (int i = 0; i < rowSize; i++) {
      timestamps[i] = i;
      ((int[]) values[0])[i] = 1;
      ((long[]) values[1])[i] = 1;
    }

    final Tablet tablet =
        new Tablet(
            deviceId,
            measurementSchemas,
            timestamps,
            values,
            new BitMap[] {new BitMap(1024), new BitMap(1024)},
            rowSize);
    try {
      final ByteBuffer byteBuffer = tablet.serialize();
      final Tablet newTablet = Tablet.deserialize(byteBuffer);
      assertEquals(tablet, newTablet);
      for (int i = 0; i < rowSize; i++) {
        for (int j = 0; j < tablet.getSchemas().size(); j++) {
          assertEquals(tablet.getValue(i, j), newTablet.getValue(i, j));
        }
      }
    } catch (final Exception e) {
      e.printStackTrace();
      fail();
    }
  }

  @Test
  public void testSerializationAndDeSerializationWithMoreData() {
    final String deviceId = "root.sg";
    final List<IMeasurementSchema> measurementSchemas = new ArrayList<>();
    measurementSchemas.add(new MeasurementSchema("s0", TSDataType.INT32, TSEncoding.PLAIN));
    measurementSchemas.add(new MeasurementSchema("s1", TSDataType.INT64, TSEncoding.PLAIN));
    measurementSchemas.add(new MeasurementSchema("s2", TSDataType.FLOAT, TSEncoding.PLAIN));
    measurementSchemas.add(new MeasurementSchema("s3", TSDataType.DOUBLE, TSEncoding.PLAIN));
    measurementSchemas.add(new MeasurementSchema("s4", TSDataType.BOOLEAN, TSEncoding.PLAIN));
    measurementSchemas.add(new MeasurementSchema("s5", TSDataType.TEXT, TSEncoding.PLAIN));
    measurementSchemas.add(new MeasurementSchema("s6", TSDataType.STRING, TSEncoding.PLAIN));
    measurementSchemas.add(new MeasurementSchema("s7", TSDataType.BLOB, TSEncoding.PLAIN));
    measurementSchemas.add(new MeasurementSchema("s8", TSDataType.TIMESTAMP, TSEncoding.PLAIN));
    measurementSchemas.add(new MeasurementSchema("s9", TSDataType.DATE, TSEncoding.PLAIN));
    measurementSchemas.add(new MeasurementSchema("s10", TSDataType.OBJECT, TSEncoding.PLAIN));

    final int rowSize = 1000;
    final Tablet tablet = new Tablet(deviceId, measurementSchemas);
    tablet.setRowSize(rowSize);
    tablet.initBitMaps();
    for (int i = 0; i < rowSize - 1; i++) {
      tablet.addTimestamp(i, i);
      tablet.addValue(measurementSchemas.get(0).getMeasurementName(), i, i);
      tablet.addValue(measurementSchemas.get(1).getMeasurementName(), i, (long) i);
      tablet.addValue(measurementSchemas.get(2).getMeasurementName(), i, (float) i);
      tablet.addValue(measurementSchemas.get(3).getMeasurementName(), i, (double) i);
      tablet.addValue(measurementSchemas.get(4).getMeasurementName(), i, (i % 2) == 0);
      tablet.addValue(measurementSchemas.get(5).getMeasurementName(), i, String.valueOf(i));
      tablet.addValue(measurementSchemas.get(6).getMeasurementName(), i, String.valueOf(i));
      tablet.addValue(
          measurementSchemas.get(7).getMeasurementName(),
          i,
          new Binary(String.valueOf(i), TSFileConfig.STRING_CHARSET));
      tablet.addValue(measurementSchemas.get(8).getMeasurementName(), i, (long) i);
      tablet.addValue(
          measurementSchemas.get(9).getMeasurementName(),
          i,
          LocalDate.of(2000 + i, i / 100 + 1, i / 100 + 1));
      tablet.addValue(i, 10, i % 2 == 0, (long) i, new byte[] {(byte) i, (byte) (i + 1)});

      tablet.getBitMaps()[i % measurementSchemas.size()].mark(i);
    }

    // Test add null
    tablet.addTimestamp(rowSize - 1, rowSize - 1);
    tablet.addValue(measurementSchemas.get(0).getMeasurementName(), rowSize - 1, null);
    tablet.addValue(measurementSchemas.get(1).getMeasurementName(), rowSize - 1, null);
    tablet.addValue(measurementSchemas.get(2).getMeasurementName(), rowSize - 1, null);
    tablet.addValue(measurementSchemas.get(3).getMeasurementName(), rowSize - 1, null);
    tablet.addValue(measurementSchemas.get(4).getMeasurementName(), rowSize - 1, null);
    tablet.addValue(measurementSchemas.get(5).getMeasurementName(), rowSize - 1, null);
    tablet.addValue(measurementSchemas.get(6).getMeasurementName(), rowSize - 1, null);
    tablet.addValue(measurementSchemas.get(7).getMeasurementName(), rowSize - 1, null);
    tablet.addValue(measurementSchemas.get(8).getMeasurementName(), rowSize - 1, null);
    tablet.addValue(measurementSchemas.get(9).getMeasurementName(), rowSize - 1, null);
    tablet.addValue(measurementSchemas.get(10).getMeasurementName(), rowSize - 1, null);

    try {
      final ByteBuffer byteBuffer = tablet.serialize();
      assertEquals(tablet.serializedSize(), byteBuffer.remaining());
      final Tablet newTablet = Tablet.deserialize(byteBuffer);
      assertEquals(tablet, newTablet);
      for (int i = 0; i < rowSize; i++) {
        for (int j = 0; j < tablet.getSchemas().size(); j++) {
          assertEquals(tablet.getValue(i, j), newTablet.getValue(i, j));
        }
      }
    } catch (final Exception e) {
      e.printStackTrace();
      fail();
    }
  }

  @Test
  public void testSerializationAndDeSerializationNull() {
    final String deviceId = "root.sg";
    final List<IMeasurementSchema> measurementSchemas = new ArrayList<>();
    measurementSchemas.add(new MeasurementSchema("s0", TSDataType.INT32, TSEncoding.PLAIN));
    measurementSchemas.add(new MeasurementSchema("s1", TSDataType.INT64, TSEncoding.PLAIN));
    measurementSchemas.add(new MeasurementSchema("s2", TSDataType.FLOAT, TSEncoding.PLAIN));
    measurementSchemas.add(new MeasurementSchema("s3", TSDataType.DOUBLE, TSEncoding.PLAIN));
    measurementSchemas.add(new MeasurementSchema("s4", TSDataType.BOOLEAN, TSEncoding.PLAIN));
    measurementSchemas.add(new MeasurementSchema("s5", TSDataType.TEXT, TSEncoding.PLAIN));
    measurementSchemas.add(new MeasurementSchema("s6", TSDataType.STRING, TSEncoding.PLAIN));
    measurementSchemas.add(new MeasurementSchema("s7", TSDataType.BLOB, TSEncoding.PLAIN));
    measurementSchemas.add(new MeasurementSchema("s8", TSDataType.TIMESTAMP, TSEncoding.PLAIN));
    measurementSchemas.add(new MeasurementSchema("s9", TSDataType.DATE, TSEncoding.PLAIN));

    final int rowSize = 1000;
    final Tablet tablet = new Tablet(deviceId, measurementSchemas);
    tablet.setRowSize(rowSize);
    tablet.initBitMaps();
    for (int i = 0; i < rowSize; i++) {
      tablet.addTimestamp(i, i);
      tablet.addValue(measurementSchemas.get(0).getMeasurementName(), i, null);
      tablet.addValue(measurementSchemas.get(1).getMeasurementName(), i, null);
      tablet.addValue(measurementSchemas.get(2).getMeasurementName(), i, null);
      tablet.addValue(measurementSchemas.get(3).getMeasurementName(), i, null);
      tablet.addValue(measurementSchemas.get(4).getMeasurementName(), i, null);
      tablet.addValue(measurementSchemas.get(5).getMeasurementName(), i, null);
      tablet.addValue(measurementSchemas.get(6).getMeasurementName(), i, null);
      tablet.addValue(measurementSchemas.get(7).getMeasurementName(), i, null);
      tablet.addValue(measurementSchemas.get(8).getMeasurementName(), i, null);
      tablet.addValue(measurementSchemas.get(9).getMeasurementName(), i, null);
    }

    try {
      final ByteBuffer byteBuffer = tablet.serialize();
      final Tablet newTablet = Tablet.deserialize(byteBuffer);
      assertEquals(tablet, newTablet);
      for (int i = 0; i < rowSize; i++) {
        for (int j = 0; j < tablet.getSchemas().size(); j++) {
          assertNull(tablet.getValue(i, j));
          assertNull(newTablet.getValue(i, j));
        }
      }
    } catch (final Exception e) {
      e.printStackTrace();
      fail();
    }
  }

  @Test
  public void testWriteWrongType() {
    final String deviceId = "root.sg";
    final List<IMeasurementSchema> measurementSchemas = new ArrayList<>();
    measurementSchemas.add(new MeasurementSchema("s0", TSDataType.INT32, TSEncoding.PLAIN));
    measurementSchemas.add(new MeasurementSchema("s1", TSDataType.INT64, TSEncoding.PLAIN));
    measurementSchemas.add(new MeasurementSchema("s2", TSDataType.FLOAT, TSEncoding.PLAIN));
    measurementSchemas.add(new MeasurementSchema("s3", TSDataType.DOUBLE, TSEncoding.PLAIN));
    measurementSchemas.add(new MeasurementSchema("s4", TSDataType.BOOLEAN, TSEncoding.PLAIN));
    measurementSchemas.add(new MeasurementSchema("s5", TSDataType.TEXT, TSEncoding.PLAIN));
    measurementSchemas.add(new MeasurementSchema("s6", TSDataType.STRING, TSEncoding.PLAIN));
    measurementSchemas.add(new MeasurementSchema("s7", TSDataType.BLOB, TSEncoding.PLAIN));
    measurementSchemas.add(new MeasurementSchema("s8", TSDataType.TIMESTAMP, TSEncoding.PLAIN));
    measurementSchemas.add(new MeasurementSchema("s9", TSDataType.DATE, TSEncoding.PLAIN));

    Tablet tablet = new Tablet(deviceId, measurementSchemas);
    addValueWithException(tablet, "s0", 0, 1L);
    addValueWithException(tablet, "s1", 0, 1);
    addValueWithException(tablet, "s2", 0, 0.1d);
    addValueWithException(tablet, "s3", 0, 0.1f);
    addValueWithException(tablet, "s3", 0, "1");
    addValueWithException(tablet, "s5", 0, 1L);
    addValueWithException(tablet, "s6", 0, 1L);
    addValueWithException(tablet, "s7", 0, 1L);
    addValueWithException(tablet, "s8", 0, "str");
    addValueWithException(tablet, "s9", 0, 1L);
  }

  private void addValueWithException(Tablet tablet, String column, int rowIndex, Object value) {
    try {
      tablet.addValue(column, rowIndex, value);
    } catch (IllegalArgumentException e) {
      return;
    }
    Assert.fail();
  }

  @Test
  public void testWriteWrongType2() {
    final String deviceId = "root.sg";
    final List<IMeasurementSchema> measurementSchemas = new ArrayList<>();
    measurementSchemas.add(new MeasurementSchema("s0", TSDataType.INT32));
    measurementSchemas.add(new MeasurementSchema("s1", TSDataType.INT64));
    measurementSchemas.add(new MeasurementSchema("s2", TSDataType.FLOAT));
    measurementSchemas.add(new MeasurementSchema("s3", TSDataType.DOUBLE));
    measurementSchemas.add(new MeasurementSchema("s4", TSDataType.BOOLEAN));
    measurementSchemas.add(new MeasurementSchema("s5", TSDataType.TEXT));
    measurementSchemas.add(new MeasurementSchema("s6", TSDataType.STRING));
    measurementSchemas.add(new MeasurementSchema("s7", TSDataType.BLOB));
    measurementSchemas.add(new MeasurementSchema("s8", TSDataType.TIMESTAMP));
    measurementSchemas.add(new MeasurementSchema("s9", TSDataType.DATE));
    measurementSchemas.add(new MeasurementSchema("s10", TSDataType.OBJECT));

    Tablet tablet = new Tablet(deviceId, measurementSchemas);
    addValueWithException2(tablet, 0, 0, 1L);
    addValueWithException2(tablet, 1, 0, "1");
    addValueWithException2(tablet, 2, 0, 0.1d);
    addValueWithException2(tablet, 3, 0, 0.1f);
    addValueWithException2(tablet, 4, 0, "1");
    addValueWithException2(tablet, 5, 0, 1L);
    addValueWithException2(tablet, 6, 0, 1L);
    addValueWithException2(tablet, 7, 0, 1L);
    addValueWithException2(tablet, 8, 0, "str");
    addValueWithException2(tablet, 9, 0, 1L);
    addValueWithException2(tablet, 10, 0, "str");
    Assert.assertThrows(
        IllegalArgumentException.class, () -> tablet.addObjectPathValue(0, 5, (String) null));
  }

  private void addValueWithException2(Tablet tablet, int columnIndex, int rowIndex, Object value) {
    try {
      if (value instanceof Integer) {
        tablet.addValue(rowIndex, columnIndex, (int) value);
      } else if (value instanceof Double) {
        tablet.addValue(rowIndex, columnIndex, (double) value);
      } else if (value instanceof Long) {
        tablet.addValue(rowIndex, columnIndex, (long) value);
      } else if (value instanceof Float) {
        tablet.addValue(rowIndex, columnIndex, (float) value);
      } else if (value instanceof String) {
        tablet.addValue(rowIndex, columnIndex, (String) value);
      } else {
        throw new IllegalArgumentException("Unsupported type: " + value.getClass());
      }
    } catch (IllegalArgumentException e) {
      return;
    }
    Assert.fail();
  }

  @Test
  public void testSerializeDateColumnWithNullValue() throws IOException {
    final List<IMeasurementSchema> measurementSchemas = new ArrayList<>();
    measurementSchemas.add(new MeasurementSchema("s1", TSDataType.DATE, TSEncoding.PLAIN));
    measurementSchemas.add(new MeasurementSchema("s2", TSDataType.DATE, TSEncoding.PLAIN));
    Tablet tablet = new Tablet("root.testsg.d1", measurementSchemas);
    tablet.addTimestamp(0, 0);
    tablet.addValue(0, 0, LocalDate.now());
    tablet.addTimestamp(1, 1);
    tablet.addValue(1, 1, LocalDate.now());
    ByteBuffer serialized = tablet.serialize();
    Tablet deserializeTablet = Tablet.deserialize(serialized);
    Assert.assertEquals(tablet.getValue(0, 0), deserializeTablet.getValue(0, 0));
    Assert.assertTrue(deserializeTablet.isNull(0, 1));
    Assert.assertEquals(tablet.getValue(1, 1), deserializeTablet.getValue(1, 1));
    Assert.assertTrue(deserializeTablet.isNull(1, 0));
  }

  private static final Set<TSDataType> NON_SERIALIZABLE_DATA_TYPES =
      EnumSet.of(TSDataType.VECTOR, TSDataType.UNKNOWN);

  private static final List<TSDataType> SERIALIZABLE_DATA_TYPES =
      Arrays.stream(TSDataType.values())
          .filter(dataType -> !NON_SERIALIZABLE_DATA_TYPES.contains(dataType))
          .collect(Collectors.toList());

  private static final int[] ROW_COUNTS_FOR_SIZE_TEST = {0, 1, 7, 50};

  @Test
  public void testSerializedSizeMatchesActualSize() throws IOException {
    // tree model: single column per type
    for (final TSDataType type : SERIALIZABLE_DATA_TYPES) {
      for (final int rowCount : ROW_COUNTS_FOR_SIZE_TEST) {
        assertSerializedSizeMatches(
            createAndFillTreeTablet(
                "root.sg.d1",
                columnNamesForType(type),
                Arrays.asList(type),
                rowCount,
                0,
                false,
                false),
            "tree single column " + type + " rows=" + rowCount);
      }
    }

    // table model: single column per type
    for (final TSDataType type : SERIALIZABLE_DATA_TYPES) {
      for (final int rowCount : ROW_COUNTS_FOR_SIZE_TEST) {
        assertSerializedSizeMatches(
            createAndFillTableTablet(
                "table1",
                columnNamesForType(type),
                Arrays.asList(type),
                ColumnCategory.nCopy(ColumnCategory.FIELD, 1),
                rowCount,
                0,
                false,
                false),
            "table single column " + type + " rows=" + rowCount);
      }
    }

    // all types combined
    final List<TSDataType> treeTypes = SERIALIZABLE_DATA_TYPES;
    final List<TSDataType> tableTypes = new ArrayList<>();
    tableTypes.add(TSDataType.STRING);
    tableTypes.addAll(treeTypes);
    for (final int rowCount : new int[] {1, 25, 100}) {
      assertSerializedSizeMatches(
          createAndFillTreeTablet(
              "root.sg.d1", buildColumnNames(treeTypes), treeTypes, rowCount, 100, false, false),
          "tree all types combined rows=" + rowCount);
      assertSerializedSizeMatches(
          createAndFillTableTablet(
              "table1",
              buildColumnNames(tableTypes),
              tableTypes,
              buildTableColumnCategories(tableTypes.size()),
              rowCount,
              100,
              false,
              false),
          "table all types combined rows=" + rowCount);
    }

    // variable-length binary columns
    final List<TSDataType> binaryTypes =
        Arrays.asList(TSDataType.TEXT, TSDataType.STRING, TSDataType.BLOB, TSDataType.OBJECT);
    assertSerializedSizeMatches(
        createAndFillTreeTablet(
            "root.sg.d1", buildColumnNames(binaryTypes), binaryTypes, 30, 0, false, true),
        "tree variable binary lengths");
    assertSerializedSizeMatches(
        createAndFillTableTablet(
            "table1",
            buildColumnNames(binaryTypes),
            binaryTypes,
            ColumnCategory.nCopy(ColumnCategory.FIELD, binaryTypes.size()),
            30,
            0,
            false,
            true),
        "table variable binary lengths");

    // sparse null values
    assertSerializedSizeMatches(
        createAndFillTreeTablet(
            "root.sg.d1", buildColumnNames(treeTypes), treeTypes, 40, 0, true, false),
        "tree with null values");
    assertSerializedSizeMatches(
        createAndFillTableTablet(
            "table1",
            buildColumnNames(tableTypes),
            tableTypes,
            buildTableColumnCategories(tableTypes.size()),
            40,
            0,
            true,
            false),
        "table with null values");

    // table model with TAG columns
    final List<String> tagColumnNames = new ArrayList<>();
    final List<TSDataType> tagDataTypes = new ArrayList<>();
    final List<ColumnCategory> tagCategories = new ArrayList<>();
    tagColumnNames.add("region");
    tagDataTypes.add(TSDataType.STRING);
    tagCategories.add(ColumnCategory.TAG);
    for (int i = 0; i < SERIALIZABLE_DATA_TYPES.size(); i++) {
      tagColumnNames.add("m" + i);
      tagDataTypes.add(SERIALIZABLE_DATA_TYPES.get(i));
      tagCategories.add(ColumnCategory.FIELD);
    }
    assertSerializedSizeMatches(
        createAndFillTableTablet(
            "metrics_table", tagColumnNames, tagDataTypes, tagCategories, 20, 0, false, true),
        "table model with TAG columns");

    // mixed fixed-length and variable-length columns
    final List<TSDataType> mixedTypes =
        Arrays.asList(
            TSDataType.INT32,
            TSDataType.TEXT,
            TSDataType.STRING,
            TSDataType.BLOB,
            TSDataType.DOUBLE);
    assertSerializedSizeMatches(
        createAndFillTreeTablet(
            "root.sg.d1", buildColumnNames(mixedTypes), mixedTypes, 15, 5, false, true),
        "tree mixed column payload lengths");
    assertSerializedSizeMatches(
        createAndFillTableTablet(
            "table1",
            buildColumnNames(mixedTypes),
            mixedTypes,
            ColumnCategory.nCopy(ColumnCategory.FIELD, mixedTypes.size()),
            15,
            5,
            false,
            true),
        "table mixed column payload lengths");

    // OBJECT column via dedicated write API
    final List<IMeasurementSchema> objectSchemas =
        Arrays.asList(new MeasurementSchema("obj", TSDataType.OBJECT, TSEncoding.PLAIN));
    final Tablet objectTablet = new Tablet("root.sg.d1", objectSchemas, 5);
    for (int i = 0; i < 5; i++) {
      objectTablet.addTimestamp(i, i);
      objectTablet.addValue(i, 0, i % 2 == 0, i * 10L, new byte[] {(byte) i, (byte) (i + 1)});
    }
    assertSerializedSizeMatches(objectTablet, "tree OBJECT column");
    final Tablet deserializedObject = Tablet.deserialize(objectTablet.serialize());
    assertEquals(objectTablet, deserializedObject);
    for (int i = 0; i < 5; i++) {
      assertEquals(objectTablet.getValue(i, 0), deserializedObject.getValue(i, 0));
    }

    final Map<String, String> propsWithNonAscii = new HashMap<>();
    propsWithNonAscii.put("编码", "字典");
    final Tablet nonAsciiTreeTablet =
        new Tablet(
            "root.测试.设备1",
            Arrays.asList(
                new MeasurementSchema(
                    "温度",
                    TSDataType.TEXT,
                    TSEncoding.PLAIN,
                    CompressionType.UNCOMPRESSED,
                    propsWithNonAscii)),
            3);
    for (int i = 0; i < 3; i++) {
      nonAsciiTreeTablet.addTimestamp(i, i);
      nonAsciiTreeTablet.addValue("温度", i, "值" + i);
    }
    assertSerializedSizeMatches(nonAsciiTreeTablet, "tree non-ASCII names and schema props");

    final Tablet nonAsciiTableTablet =
        createAndFillTableTablet(
            "表一",
            Arrays.asList("标签", "数值"),
            Arrays.asList(TSDataType.STRING, TSDataType.DOUBLE),
            Arrays.asList(ColumnCategory.TAG, ColumnCategory.FIELD),
            3,
            0,
            false,
            true);
    assertSerializedSizeMatches(nonAsciiTableTablet, "table non-ASCII names");
  }

  private static List<ColumnCategory> buildTableColumnCategories(int columnCount) {
    final List<ColumnCategory> categories = new ArrayList<>(columnCount);
    categories.add(ColumnCategory.TAG);
    for (int i = 1; i < columnCount; i++) {
      categories.add(ColumnCategory.FIELD);
    }
    return categories;
  }

  private static List<String> buildColumnNames(List<TSDataType> dataTypes) {
    final List<String> names = new ArrayList<>(dataTypes.size());
    for (int i = 0; i < dataTypes.size(); i++) {
      if (i == 0 && dataTypes.size() > 1) {
        names.add("tag");
      } else {
        names.add("m_" + dataTypes.get(i).name() + "_" + i);
      }
    }
    return names;
  }

  private static List<String> columnNamesForType(TSDataType type) {
    return Arrays.asList("m_" + type.name() + "_0");
  }

  private Tablet createAndFillTreeTablet(
      String deviceId,
      List<String> columnNames,
      List<TSDataType> dataTypes,
      int rowCount,
      int valueOffset,
      boolean withNulls,
      boolean variableBinaryLength)
      throws IOException {
    validateTabletSchema(columnNames, dataTypes, null);
    final List<IMeasurementSchema> schemas = new ArrayList<>(dataTypes.size());
    for (int i = 0; i < dataTypes.size(); i++) {
      schemas.add(new MeasurementSchema(columnNames.get(i), dataTypes.get(i), TSEncoding.PLAIN));
    }
    final Tablet tablet = new Tablet(deviceId, schemas, Math.max(1024, rowCount + 1));
    fillTabletRows(tablet, rowCount, valueOffset, withNulls, variableBinaryLength);
    return tablet;
  }

  private Tablet createAndFillTableTablet(
      String tableName,
      List<String> columnNames,
      List<TSDataType> dataTypes,
      List<ColumnCategory> columnCategories,
      int rowCount,
      int valueOffset,
      boolean withNulls,
      boolean variableBinaryLength)
      throws IOException {
    validateTabletSchema(columnNames, dataTypes, columnCategories);
    final Tablet tablet =
        new Tablet(
            tableName, columnNames, dataTypes, columnCategories, Math.max(1024, rowCount + 1));
    fillTabletRows(tablet, rowCount, valueOffset, withNulls, variableBinaryLength);
    return tablet;
  }

  private static void validateTabletSchema(
      List<String> columnNames, List<TSDataType> dataTypes, List<ColumnCategory> columnCategories) {
    if (columnNames.size() != dataTypes.size()) {
      throw new IllegalArgumentException(
          "columnNames size "
              + columnNames.size()
              + " must match dataTypes size "
              + dataTypes.size());
    }
    if (columnCategories != null && columnCategories.size() != dataTypes.size()) {
      throw new IllegalArgumentException(
          "columnCategories size "
              + columnCategories.size()
              + " must match dataTypes size "
              + dataTypes.size());
    }
  }

  private void fillTabletRows(
      Tablet tablet,
      int rowCount,
      int valueOffset,
      boolean withNulls,
      boolean variableBinaryLength) {
    if (rowCount > 0) {
      fillTabletForSerializedSizeTest(
          tablet, valueOffset, rowCount, withNulls, variableBinaryLength);
    }
  }

  private void fillTabletForSerializedSizeTest(
      Tablet tablet,
      int valueOffset,
      int rowCount,
      boolean withNulls,
      boolean variableBinaryLength) {
    for (int row = 0; row < rowCount; row++) {
      tablet.addTimestamp(row, valueOffset + row);
      for (int col = 0; col < tablet.getSchemas().size(); col++) {
        final TSDataType type = tablet.getSchemas().get(col).getType();
        if (isNullCell(withNulls, row, col)) {
          tablet.addValue(tablet.getSchemas().get(col).getMeasurementName(), row, null);
        } else if (type == TSDataType.OBJECT) {
          tablet.addValue(
              row,
              col,
              (row + col) % 2 == 0,
              valueOffset + row * 1000L + col,
              payloadBytes(binaryPayloadLength(variableBinaryLength, row, col)));
        } else {
          tablet.addValue(
              tablet.getSchemas().get(col).getMeasurementName(),
              row,
              sampleValue(type, row, col, variableBinaryLength));
        }
      }
    }
  }

  private static boolean isNullCell(boolean withNulls, int row, int col) {
    return withNulls && (row + col) % 3 == 0;
  }

  private static int binaryPayloadLength(boolean variableBinaryLength, int row, int col) {
    if (variableBinaryLength) {
      return (col + 1) * 17 + row * 3 + 1;
    }
    return 8 + row % 11;
  }

  private Object sampleValue(TSDataType type, int row, int col, boolean variableBinaryLength) {
    return SAMPLE_VALUE_SERVICE
        .call(Type.fromTsDataType(type))
        .generate(row, col, variableBinaryLength);
  }

  private static int valueOffset(int row, int col) {
    return row + col + 1;
  }

  private static String stringOfLength(int length) {
    final char[] chars = new char[length];
    Arrays.fill(chars, 'x');
    return new String(chars);
  }

  private static Binary binaryOfLength(int length) {
    final byte[] bytes = new byte[length];
    Arrays.fill(bytes, (byte) 'b');
    return new Binary(bytes);
  }

  private static byte[] payloadBytes(int length) {
    final byte[] bytes = new byte[length];
    Arrays.fill(bytes, (byte) 'p');
    return bytes;
  }

  private void assertSerializedSizeMatches(Tablet tablet, String scenario) throws IOException {
    final int expectedSize = tablet.serializedSize();
    final ByteBuffer buffer = tablet.serialize();
    assertEquals(scenario + ": serialize() buffer size", expectedSize, buffer.remaining());
    try (PublicBAOS baos = new PublicBAOS();
        DataOutputStream outputStream = new DataOutputStream(baos)) {
      tablet.serialize(outputStream);
      assertEquals(scenario + ": serialize(stream) size", expectedSize, baos.size());
      Assert.assertArrayEquals(
          scenario + ": buffer and stream wire format",
          Arrays.copyOf(baos.getBuf(), baos.size()),
          buffer.array());
    }
    buffer.rewind();
    assertEquals(scenario + ": deserialize roundtrip", tablet, Tablet.deserialize(buffer));
  }

  @Test
  public void testSerializeToExistingByteBuffer() throws IOException {
    final List<TSDataType> types =
        Arrays.asList(
            TSDataType.BOOLEAN,
            TSDataType.INT32,
            TSDataType.INT64,
            TSDataType.FLOAT,
            TSDataType.DOUBLE,
            TSDataType.TEXT,
            TSDataType.STRING,
            TSDataType.BLOB,
            TSDataType.DATE,
            TSDataType.TIMESTAMP,
            TSDataType.OBJECT);
    final Tablet tablet =
        createAndFillTreeTablet("root.设备.d1", buildColumnNames(types), types, 9, 0, true, true);
    final byte[] expected = tablet.serialize().array();
    final int size = expected.length;
    final ByteBuffer sliced = ByteBuffer.allocate(size + 13);
    sliced.position(7);
    for (ByteBuffer buffer :
        new ByteBuffer[] {
          ByteBuffer.allocate(size + 6), ByteBuffer.allocateDirect(size + 6), sliced.slice()
        }) {
      while (buffer.hasRemaining()) {
        buffer.put((byte) 0x5a);
      }
      buffer.position(2);
      buffer.limit(2 + size);
      buffer.order(ByteOrder.LITTLE_ENDIAN);
      tablet.serialize(buffer);
      assertEquals(2 + size, buffer.position());
      assertEquals(2 + size, buffer.limit());
      assertEquals(ByteOrder.LITTLE_ENDIAN, buffer.order());
      buffer.position(2);
      final byte[] actual = new byte[size];
      buffer.get(actual);
      Assert.assertArrayEquals(expected, actual);
      assertEquals(tablet, Tablet.deserialize(ByteBuffer.wrap(actual)));
      buffer.clear();
      assertEquals((byte) 0x5a, buffer.get(0));
      assertEquals((byte) 0x5a, buffer.get(1));
      for (int i = 2 + size; i < buffer.capacity(); i++) {
        assertEquals((byte) 0x5a, buffer.get(i));
      }
    }
    final ByteBuffer tooSmall = ByteBuffer.allocate(size - 1).order(ByteOrder.LITTLE_ENDIAN);
    Assert.assertThrows(BufferOverflowException.class, () -> tablet.serialize(tooSmall));
    assertEquals(ByteOrder.LITTLE_ENDIAN, tooSmall.order());
  }

  @Test
  public void testSerializationCanonicalizesNaNs() throws IOException {
    final Tablet tablet =
        new Tablet(
            "root.sg.d1",
            Arrays.asList(
                new MeasurementSchema("f", TSDataType.FLOAT),
                new MeasurementSchema("d", TSDataType.DOUBLE)),
            5);
    final float[] floats = {
      Float.intBitsToFloat(0x7fa12345),
      Float.intBitsToFloat(0xffc12345),
      -0.0f,
      Float.POSITIVE_INFINITY,
      Float.MIN_VALUE
    };
    final double[] doubles = {
      Double.longBitsToDouble(0x7ff123456789abcdL),
      Double.longBitsToDouble(0xfff123456789abcdL),
      -0.0,
      Double.NEGATIVE_INFINITY,
      Double.MIN_VALUE
    };
    for (int i = 0; i < floats.length; i++) {
      tablet.addTimestamp(i, i);
      tablet.addValue("f", i, floats[i]);
      tablet.addValue("d", i, doubles[i]);
    }
    assertSerializedSizeMatches(tablet, "floating-point wire format");
  }

  @Test
  public void testAppendInconsistent() {
    Tablet t1 =
        new Tablet(
            "table1",
            Arrays.asList("tag1", "s1"),
            Arrays.asList(TSDataType.STRING, TSDataType.INT32),
            Arrays.asList(ColumnCategory.TAG, ColumnCategory.FIELD));

    Tablet tWrongTable =
        new Tablet(
            "table2",
            Arrays.asList("tag1", "s1"),
            Arrays.asList(TSDataType.STRING, TSDataType.INT32),
            Arrays.asList(ColumnCategory.TAG, ColumnCategory.FIELD));
    assertFalse(t1.append(tWrongTable));

    Tablet tWrongColName =
        new Tablet(
            "table1",
            Arrays.asList("tag2", "s1"),
            Arrays.asList(TSDataType.STRING, TSDataType.INT32),
            Arrays.asList(ColumnCategory.TAG, ColumnCategory.FIELD));
    assertFalse(t1.append(tWrongColName));

    Tablet tWrongColType =
        new Tablet(
            "table1",
            Arrays.asList("tag1", "s1"),
            Arrays.asList(TSDataType.STRING, TSDataType.INT64),
            Arrays.asList(ColumnCategory.TAG, ColumnCategory.FIELD));
    assertFalse(t1.append(tWrongColType));

    Tablet tWrongColCategory =
        new Tablet(
            "table1",
            Arrays.asList("tag1", "s1"),
            Arrays.asList(TSDataType.STRING, TSDataType.INT32),
            Arrays.asList(ColumnCategory.TAG, ColumnCategory.TAG));
    assertFalse(t1.append(tWrongColCategory));
  }

  private void fillTablet(Tablet t, int valueOffset, int length) {
    for (int i = 0; i < length; i++) {
      t.addTimestamp(i, i + valueOffset);
      for (int j = 0; j < t.getSchemas().size(); j++) {
        WRITE_TABLET_VALUE_SERVICE
            .call(Type.fromTsDataType(t.getSchemas().get(j).getType()))
            .write(t, i, j, i + valueOffset);
      }
    }
  }

  private final List<String> colNamesForAppendTest =
      Arrays.asList(
          "tag1",
          TSDataType.INT32.name(),
          TSDataType.INT64.name(),
          TSDataType.FLOAT.name(),
          TSDataType.DOUBLE.name(),
          TSDataType.BOOLEAN.name(),
          TSDataType.TEXT.name(),
          TSDataType.STRING.name(),
          TSDataType.BLOB.name(),
          TSDataType.TIMESTAMP.name(),
          TSDataType.DATE.name());
  private final List<TSDataType> dataTypesForAppendTest =
      Arrays.asList(
          TSDataType.STRING,
          TSDataType.INT32,
          TSDataType.INT64,
          TSDataType.FLOAT,
          TSDataType.DOUBLE,
          TSDataType.BOOLEAN,
          TSDataType.TEXT,
          TSDataType.STRING,
          TSDataType.BLOB,
          TSDataType.TIMESTAMP,
          TSDataType.DATE);
  private final List<ColumnCategory> categoriesForAppendTest =
      Arrays.asList(
          ColumnCategory.TAG,
          ColumnCategory.FIELD,
          ColumnCategory.FIELD,
          ColumnCategory.FIELD,
          ColumnCategory.FIELD,
          ColumnCategory.FIELD,
          ColumnCategory.FIELD,
          ColumnCategory.FIELD,
          ColumnCategory.FIELD,
          ColumnCategory.FIELD,
          ColumnCategory.FIELD);

  @Test
  public void testAppendNoNull() {
    Tablet t1 =
        new Tablet(
            "table1", colNamesForAppendTest, dataTypesForAppendTest, categoriesForAppendTest);

    int t1Size = 100;
    fillTablet(t1, 0, t1Size);

    int t2Size = 100;
    Tablet t2 =
        new Tablet(
            "table1", colNamesForAppendTest, dataTypesForAppendTest, categoriesForAppendTest);
    fillTablet(t2, t1Size, t2Size);

    assertTrue(t1.append(t2));
    checkAppendedTablet(t1, t1Size + t2Size, null);
  }

  @Test
  public void testPreferredCapacity() {
    Tablet t1 =
        new Tablet(
            "table1", colNamesForAppendTest, dataTypesForAppendTest, categoriesForAppendTest);

    int t1Size = 100;
    fillTablet(t1, 0, t1Size);

    int t2Size = 100;
    Tablet t2 =
        new Tablet(
            "table1", colNamesForAppendTest, dataTypesForAppendTest, categoriesForAppendTest);
    fillTablet(t2, t1Size, t2Size);

    assertTrue(t1.append(t2, 10000));
    checkAppendedTablet(t1, t1Size + t2Size, null);
    assertEquals(10000, t1.getMaxRowNumber());
  }

  @Test
  public void testAppendNullPoints() {
    Set<Pair<Integer, Integer>> nullPositions = new HashSet<>();
    int nullPointNum = 10;
    Random random = new Random();

    Tablet t1 =
        new Tablet(
            "table1", colNamesForAppendTest, dataTypesForAppendTest, categoriesForAppendTest);

    int t1Size = 100;
    fillTablet(t1, 0, t1Size);
    for (int i = 0; i < nullPointNum; i++) {
      int rowIndex = random.nextInt(t1Size);
      int columnIndex = random.nextInt(colNamesForAppendTest.size());
      nullPositions.add(new Pair<>(rowIndex, columnIndex));
      t1.getBitMaps()[columnIndex].mark(rowIndex);
    }

    int t2Size = 100;
    Tablet t2 =
        new Tablet(
            "table1", colNamesForAppendTest, dataTypesForAppendTest, categoriesForAppendTest);
    fillTablet(t2, t1Size, t2Size);
    for (int i = 0; i < nullPointNum; i++) {
      int rowIndex = random.nextInt(t1Size);
      int columnIndex = random.nextInt(colNamesForAppendTest.size());
      nullPositions.add(new Pair<>(rowIndex + t1Size, columnIndex));
      t2.getBitMaps()[columnIndex].mark(rowIndex);
    }

    assertTrue(t1.append(t2));
    checkAppendedTablet(t1, t1Size + t2Size, nullPositions);
  }

  @Test
  public void testAppendNullBitMapColumn() {
    int nullBitMapNum = 5;
    Random random = new Random();

    Tablet t1 =
        new Tablet(
            "table1", colNamesForAppendTest, dataTypesForAppendTest, categoriesForAppendTest);

    int t1Size = 100;
    fillTablet(t1, 0, t1Size);
    for (int i = 0; i < nullBitMapNum; i++) {
      int columnIndex = random.nextInt(colNamesForAppendTest.size());
      t1.getBitMaps()[columnIndex] = null;
    }

    int t2Size = 100;
    Tablet t2 =
        new Tablet(
            "table1", colNamesForAppendTest, dataTypesForAppendTest, categoriesForAppendTest);
    fillTablet(t2, t1Size, t2Size);
    for (int i = 0; i < nullBitMapNum; i++) {
      int columnIndex = random.nextInt(colNamesForAppendTest.size());
      t2.getBitMaps()[columnIndex] = null;
    }

    assertTrue(t1.append(t2));
    assertEquals(t1Size + t2Size, t1.getRowSize());

    checkAppendedTablet(t1, t1Size + t2Size, null);
  }

  @Test
  public void testAppendThisNullBitMap() {

    Tablet t1 =
        new Tablet(
            "table1", colNamesForAppendTest, dataTypesForAppendTest, categoriesForAppendTest);

    int t1Size = 100;
    fillTablet(t1, 0, t1Size);
    t1.setBitMaps(null);

    int t2Size = 100;
    Tablet t2 =
        new Tablet(
            "table1", colNamesForAppendTest, dataTypesForAppendTest, categoriesForAppendTest);
    fillTablet(t2, t1Size, t2Size);

    assertTrue(t1.append(t2));
    checkAppendedTablet(t1, t1Size + t2Size, null);
  }

  @Test
  public void testMultipleAppend() {
    List<Tablet> tablets = new ArrayList<>();
    int tabletNum = 10;
    int singleTabletSize = 100;
    for (int i = 0; i < tabletNum; i++) {
      Tablet tablet =
          new Tablet(
              "table1", colNamesForAppendTest, dataTypesForAppendTest, categoriesForAppendTest);
      fillTablet(tablet, i * singleTabletSize, singleTabletSize);
      tablets.add(tablet);
    }
    for (int i = 1; i < tabletNum; i++) {
      assertTrue(tablets.get(0).append(tablets.get(i)));
    }
    checkAppendedTablet(tablets.get(0), singleTabletSize * tabletNum, null);
  }

  private void checkAppendedTablet(
      Tablet result, int totalSize, Set<Pair<Integer, Integer>> nullPositions) {
    assertEquals(totalSize, result.getRowSize());

    for (int i = 0; i < totalSize; i++) {
      assertEquals(i, result.getTimestamp(i));
      for (int j = 0; j < result.getSchemas().size(); j++) {
        if (nullPositions != null && nullPositions.contains(new Pair<>(i, j))) {
          assertTrue(result.isNull(i, j));
          continue;
        }

        assertFalse(result.isNull(i, j));
        CHECK_TABLET_VALUE_SERVICE
            .call(Type.fromTsDataType(result.getSchemas().get(j).getType()))
            .check(result, i, j);
      }
    }
  }

  @FunctionalInterface
  private interface SampleValueGenerator {

    Object generate(int row, int col, boolean variableBinaryLength);
  }

  @FunctionalInterface
  private interface TabletValueWriter {

    void write(Tablet tablet, int row, int col, int value);
  }

  @FunctionalInterface
  private interface TabletValueChecker {

    void check(Tablet tablet, int row, int col);
  }
}
