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
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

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

  private static Tablet newSingleIntTablet(int capacity) {
    return new Tablet(
        "t", List.of("v"), List.of(TSDataType.INT32), List.of(ColumnCategory.FIELD), capacity);
  }

  private static Tablet newTwoIntTablet(int capacity) {
    return new Tablet(
        "t",
        List.of("c0", "c1"),
        List.of(TSDataType.INT32, TSDataType.INT32),
        List.of(ColumnCategory.FIELD, ColumnCategory.FIELD),
        capacity);
  }

  private static Tablet newIntPairTablet(int capacity, int startTimestamp) {
    Tablet tablet = newSingleIntTablet(capacity);
    tablet.addTimestamp(0, startTimestamp);
    tablet.addValue(0, 0, 0);
    tablet.addTimestamp(1, startTimestamp + 1);
    tablet.addValue(1, 0, 42);
    return tablet;
  }

  @Test
  public void testAddRowsAfterAppendIntoEmptyTablet() throws IOException {
    Tablet tablet = newSingleIntTablet(4);
    assertTrue(tablet.append(newIntPairTablet(2, 0), 4));
    assertEquals(42, tablet.getValue(1, 0));

    tablet.addTimestamp(2, 2);
    tablet.addValue(2, 0, 7);
    tablet.addTimestamp(3, 3);

    Object[] expected = new Object[] {0, 42, 7, null};
    for (Tablet checked : new Tablet[] {tablet, Tablet.deserialize(tablet.serialize())}) {
      assertEquals(4, checked.getRowSize());
      for (int row = 0; row < expected.length; row++) {
        assertEquals(expected[row] == null, checked.isNull(row, 0));
        assertEquals(expected[row], checked.getValue(row, 0));
      }
    }

    // Consecutive appends into an initially empty tablet without capacity growth on the second
    // append must advance the preserved row boundary before subsequent API writes.
    Tablet twoAppends = newSingleIntTablet(6);
    assertTrue(twoAppends.append(newIntPairTablet(2, 0), 6));
    assertTrue(twoAppends.append(newIntPairTablet(2, 2), 6));
    twoAppends.addTimestamp(4, 4);
    twoAppends.addValue(4, 0, 99);
    twoAppends.addTimestamp(5, 5);
    assertEquals(0, twoAppends.getValue(0, 0));
    assertEquals(42, twoAppends.getValue(1, 0));
    assertEquals(0, twoAppends.getValue(2, 0));
    assertEquals(42, twoAppends.getValue(3, 0));
    assertEquals(99, twoAppends.getValue(4, 0));
    assertTrue(twoAppends.isNull(5, 0));

    // Value written before timestamp on a multi-column tablet must preserve earlier nulls/values
    // and leave unwritten columns null on the new row.
    Tablet multi = newTwoIntTablet(4);
    Tablet src = newTwoIntTablet(2);
    src.addTimestamp(0, 0);
    src.addValue(0, 0, 10);
    src.addTimestamp(1, 1);
    src.addValue(1, 1, 20);
    assertTrue(multi.append(src, 4));

    multi.addValue(2, 0, 30);
    multi.addTimestamp(2, 2);

    assertEquals(10, multi.getValue(0, 0));
    assertTrue(multi.isNull(0, 1));
    assertTrue(multi.isNull(1, 0));
    assertEquals(20, multi.getValue(1, 1));
    assertEquals(30, multi.getValue(2, 0));
    assertTrue(multi.isNull(2, 1));
  }

  @Test
  public void testAddRowsAfterAppendWithCapacityGrowth() throws IOException {
    for (int capacity : new int[] {9, 2}) {
      Tablet tablet = newIntPairTablet(capacity, 0);
      assertTrue(tablet.append(newIntPairTablet(2, 2), 9));
      for (int i = 4; i < 9; i++) {
        tablet.addTimestamp(i, i);
        if (i < 7) {
          tablet.addValue(i, 0, i);
        }
      }

      Object[] expected = new Object[] {0, 42, 0, 42, 4, 5, 6, null, null};
      for (Tablet checked : new Tablet[] {tablet, Tablet.deserialize(tablet.serialize())}) {
        assertEquals(expected.length, checked.getRowSize());
        for (int row = 0; row < expected.length; row++) {
          assertEquals(expected[row] == null, checked.isNull(row, 0));
          assertEquals(expected[row], checked.getValue(row, 0));
        }
      }
    }

    // Chained appends growing across multiple byte boundaries, including an empty source tablet.
    Tablet chained = newIntPairTablet(2, 0);
    assertTrue(chained.append(newIntPairTablet(2, 2)));
    assertTrue(chained.append(newSingleIntTablet(0), 17));
    chained.addTimestamp(16, 16);
    assertEquals(0, chained.getValue(0, 0));
    assertEquals(42, chained.getValue(3, 0));
    for (int row = 4; row < 17; row++) {
      assertTrue(chained.isNull(row, 0));
      assertNull(chained.getValue(row, 0));
    }
  }

  @Test
  public void testAddRowsAfterAppendWithNullOrPartialBitMaps() throws IOException {
    // Both tablets have null bitMaps: append stays sparse, subsequent API write preserves earlier
    // rows and marks new unset rows null.
    Tablet emptyDest = newSingleIntTablet(4);
    Tablet noBitMapSrc = newIntPairTablet(2, 0);
    noBitMapSrc.setBitMaps(null);
    assertTrue(emptyDest.append(noBitMapSrc, 4));
    assertNull(emptyDest.getBitMaps());

    emptyDest.addTimestamp(2, 2);
    emptyDest.addValue(2, 0, 7);
    emptyDest.addTimestamp(3, 3);
    assertEquals(0, emptyDest.getValue(0, 0));
    assertEquals(42, emptyDest.getValue(1, 0));
    assertEquals(7, emptyDest.getValue(2, 0));
    assertTrue(emptyDest.isNull(3, 0));

    // Replacing bitMaps on an API-built tablet without append (null or shorter than capacity)
    // must keep existing rows intact, extend short bitMaps, and mark new unset rows null.
    Tablet cleared = newIntPairTablet(4, 0);
    cleared.setBitMaps(null);
    cleared.addTimestamp(2, 2);
    cleared.addValue(2, 0, 7);
    cleared.addTimestamp(3, 3);
    assertEquals(0, cleared.getValue(0, 0));
    assertEquals(42, cleared.getValue(1, 0));
    assertEquals(7, cleared.getValue(2, 0));
    assertTrue(cleared.isNull(3, 0));

    Tablet shortened = newIntPairTablet(9, 0);
    shortened.setBitMaps(new BitMap[] {new BitMap(2)});
    shortened.addTimestamp(2, 2);
    shortened.addValue(2, 0, 9);
    shortened.addTimestamp(8, 8);
    assertEquals(0, shortened.getValue(0, 0));
    assertEquals(42, shortened.getValue(1, 0));
    assertEquals(9, shortened.getValue(2, 0));
    assertTrue(shortened.isNull(8, 0));

    // Active destination whose bitMaps were cleared to null + source without bitMaps stays sparse.
    Tablet compactedDest = newIntPairTablet(2, 0);
    compactedDest.setBitMaps(null);
    assertTrue(compactedDest.append(noBitMapSrc, 9));
    assertNull(compactedDest.getBitMaps());
    compactedDest.addTimestamp(8, 8);
    assertEquals(0, compactedDest.getValue(0, 0));
    assertEquals(42, compactedDest.getValue(3, 0));
    assertTrue(compactedDest.isNull(8, 0));

    // Active destination + source without bitMaps growing across a byte boundary.
    Tablet grownFromNoBitMapSrc = newIntPairTablet(2, 0);
    assertTrue(grownFromNoBitMapSrc.append(noBitMapSrc, 9));
    grownFromNoBitMapSrc.addTimestamp(8, 8);
    assertEquals(0, grownFromNoBitMapSrc.getValue(0, 0));
    assertEquals(42, grownFromNoBitMapSrc.getValue(3, 0));
    assertTrue(grownFromNoBitMapSrc.isNull(8, 0));

    // Active destination growing across a byte boundary with non-null source bitMaps array whose
    // column bitmap is null (as produced by Tablet.deserialize for a column without nulls).
    Tablet deserializedSrc = Tablet.deserialize(newIntPairTablet(2, 2).serialize());
    assertNotNull(deserializedSrc.getBitMaps());
    assertNull(deserializedSrc.getBitMaps()[0]);
    Tablet grownFromNullColSrc = newIntPairTablet(2, 0);
    assertTrue(grownFromNullColSrc.append(deserializedSrc, 9));
    grownFromNullColSrc.addTimestamp(8, 8);
    assertEquals(0, grownFromNullColSrc.getValue(0, 0));
    assertEquals(42, grownFromNullColSrc.getValue(3, 0));
    assertTrue(grownFromNullColSrc.isNull(8, 0));

    // Without capacity growth: both columns null in bitMaps[1], dest null & src non-null in
    // bitMaps[1], and dest null in bitMaps[1] with src.bitMaps == null.
    Tablet bothNullCol = newTwoIntTablet(9);
    bothNullCol.addTimestamp(0, 0);
    bothNullCol.addValue(0, 0, 1);
    bothNullCol.addValue(0, 1, 10);
    bothNullCol.getBitMaps()[1] = null;
    Tablet nullColSrc = newTwoIntTablet(2);
    nullColSrc.addTimestamp(0, 1);
    nullColSrc.addValue(0, 1, 20);
    nullColSrc.getBitMaps()[1] = null;
    assertTrue(bothNullCol.append(nullColSrc, 9));
    assertNull(bothNullCol.getBitMaps()[1]);
    bothNullCol.addTimestamp(2, 2);
    bothNullCol.addValue(2, 1, 30);
    bothNullCol.addTimestamp(8, 8);
    assertEquals(1, bothNullCol.getValue(0, 0));
    assertEquals(10, bothNullCol.getValue(0, 1));
    assertTrue(bothNullCol.isNull(1, 0));
    assertEquals(20, bothNullCol.getValue(1, 1));
    assertTrue(bothNullCol.isNull(2, 0));
    assertEquals(30, bothNullCol.getValue(2, 1));
    assertTrue(bothNullCol.isNull(8, 0));
    assertTrue(bothNullCol.isNull(8, 1));

    Tablet destNullColSrcPresent = newTwoIntTablet(9);
    destNullColSrcPresent.addTimestamp(0, 0);
    destNullColSrcPresent.addValue(0, 0, 1);
    destNullColSrcPresent.addValue(0, 1, 10);
    destNullColSrcPresent.getBitMaps()[1] = null;
    Tablet presentBitMapSrc = newTwoIntTablet(2);
    presentBitMapSrc.addTimestamp(0, 1);
    presentBitMapSrc.addValue(0, 0, 2);
    presentBitMapSrc.addValue(0, 1, 20);
    assertTrue(destNullColSrcPresent.append(presentBitMapSrc, 9));
    destNullColSrcPresent.addTimestamp(2, 2);
    destNullColSrcPresent.addValue(2, 0, 3);
    assertEquals(10, destNullColSrcPresent.getValue(0, 1));
    assertEquals(20, destNullColSrcPresent.getValue(1, 1));
    assertEquals(3, destNullColSrcPresent.getValue(2, 0));
    assertTrue(destNullColSrcPresent.isNull(2, 1));

    Tablet destNullColThatNull = newTwoIntTablet(9);
    destNullColThatNull.addTimestamp(0, 0);
    destNullColThatNull.addValue(0, 0, 1);
    destNullColThatNull.addValue(0, 1, 10);
    destNullColThatNull.getBitMaps()[1] = null;
    presentBitMapSrc.setBitMaps(null);
    assertTrue(destNullColThatNull.append(presentBitMapSrc, 9));
    assertNull(destNullColThatNull.getBitMaps()[1]);
    destNullColThatNull.addTimestamp(2, 2);
    destNullColThatNull.addValue(2, 1, 30);
    destNullColThatNull.addTimestamp(8, 8);
    assertEquals(10, destNullColThatNull.getValue(0, 1));
    assertEquals(20, destNullColThatNull.getValue(1, 1));
    assertEquals(30, destNullColThatNull.getValue(2, 1));
    assertTrue(destNullColThatNull.isNull(2, 0));
    assertTrue(destNullColThatNull.isNull(8, 1));
  }

  @Test
  public void testSetBitMapsPreservesValuesWrittenBeforeTimestamp() throws IOException {
    Tablet single = newIntPairTablet(5, 0);
    assertTrue(single.append(newIntPairTablet(2, 2), 5));
    single.addValue(4, 0, 77);
    single.setBitMaps(new BitMap[] {single.getBitMaps()[0].clone()});
    single.addTimestamp(4, 4);
    assertFalse(single.isNull(4, 0));
    assertEquals(77, single.getValue(4, 0));

    // Full-sized clones for both columns keep values written before their timestamps intact.
    Tablet bothFull = newTwoIntTablet(5);
    bothFull.addTimestamp(0, 0);
    bothFull.addValue(0, 0, 1);
    bothFull.addValue(0, 1, 10);
    bothFull.addValue(4, 0, 30);
    bothFull.addValue(4, 1, 77);
    bothFull.setBitMaps(
        new BitMap[] {bothFull.getBitMaps()[0].clone(), bothFull.getBitMaps()[1].clone()});
    bothFull.addTimestamp(4, 4);
    for (Tablet checked : new Tablet[] {bothFull, Tablet.deserialize(bothFull.serialize())}) {
      assertEquals(1, checked.getValue(0, 0));
      assertEquals(10, checked.getValue(0, 1));
      assertTrue(checked.isNull(1, 0));
      assertTrue(checked.isNull(1, 1));
      assertEquals(30, checked.getValue(4, 0));
      assertEquals(77, checked.getValue(4, 1));
    }

    // One full-sized column paired with a null column keeps the full-sized column's pending value
    // while initializing the missing column from rowSize onward.
    Tablet oneNull = newTwoIntTablet(5);
    oneNull.addTimestamp(0, 0);
    oneNull.addValue(0, 0, 1);
    oneNull.addValue(0, 1, 10);
    oneNull.addValue(4, 0, 30);
    oneNull.addValue(4, 1, 77);
    oneNull.setBitMaps(new BitMap[] {oneNull.getBitMaps()[0].clone(), null});
    oneNull.addTimestamp(4, 4);
    assertEquals(1, oneNull.getValue(0, 0));
    assertEquals(10, oneNull.getValue(0, 1));
    assertEquals(30, oneNull.getValue(4, 0));
    assertTrue(oneNull.isNull(4, 1));

    // One full-sized column paired with a short column keeps supplied bits on both columns and
    // marks only the newly extended range on the short column null.
    Tablet oneShort = newTwoIntTablet(5);
    oneShort.addTimestamp(0, 0);
    oneShort.addValue(0, 0, 1);
    oneShort.addValue(0, 1, 10);
    oneShort.addTimestamp(1, 1);
    oneShort.addValue(1, 0, 2);
    oneShort.addValue(1, 1, 20);
    oneShort.addValue(4, 0, 30);
    oneShort.setBitMaps(new BitMap[] {oneShort.getBitMaps()[0].clone(), new BitMap(2)});
    oneShort.addTimestamp(4, 4);
    assertEquals(30, oneShort.getValue(4, 0));
    assertEquals(10, oneShort.getValue(0, 1));
    assertEquals(20, oneShort.getValue(1, 1));
    assertTrue(oneShort.isNull(2, 1));
    assertTrue(oneShort.isNull(4, 1));

    // A short bitMaps array allocates missing trailing columns without clearing the supplied one.
    Tablet shortArray = newTwoIntTablet(5);
    shortArray.addTimestamp(0, 0);
    shortArray.addValue(0, 0, 1);
    shortArray.addValue(0, 1, 10);
    shortArray.addValue(4, 0, 30);
    shortArray.setBitMaps(new BitMap[] {shortArray.getBitMaps()[0].clone()});
    shortArray.addTimestamp(4, 4);
    assertEquals(2, shortArray.getBitMaps().length);
    assertEquals(10, shortArray.getValue(0, 1));
    assertEquals(30, shortArray.getValue(4, 0));
    assertTrue(shortArray.isNull(4, 1));

    // A short bitMaps array followed directly by append keeps appended nulls on missing columns
    // and serializes cleanly both before and after addTimestamp.
    Tablet shortArrayAppend = newTwoIntTablet(5);
    shortArrayAppend.addTimestamp(0, 0);
    shortArrayAppend.addValue(0, 0, 1);
    shortArrayAppend.addValue(0, 1, 10);
    shortArrayAppend.setBitMaps(new BitMap[] {shortArrayAppend.getBitMaps()[0].clone()});
    Tablet srcWithCol1Null = newTwoIntTablet(2);
    srcWithCol1Null.addTimestamp(0, 1);
    srcWithCol1Null.addValue(0, 0, 2);
    assertTrue(shortArrayAppend.append(srcWithCol1Null, 5));
    assertEquals(2, shortArrayAppend.getBitMaps().length);
    Tablet serializedBeforeAddTs = Tablet.deserialize(shortArrayAppend.serialize());
    assertEquals(10, serializedBeforeAddTs.getValue(0, 1));
    assertEquals(2, serializedBeforeAddTs.getValue(1, 0));
    assertTrue(serializedBeforeAddTs.isNull(1, 1));
    shortArrayAppend.addTimestamp(4, 4);
    assertEquals(10, shortArrayAppend.getValue(0, 1));
    assertEquals(2, shortArrayAppend.getValue(1, 0));
    assertTrue(shortArrayAppend.isNull(1, 1));
    assertTrue(shortArrayAppend.isNull(4, 0));
    assertTrue(shortArrayAppend.isNull(4, 1));

    // Same short bitMaps array when the appended source has null bitMaps array.
    Tablet shortArrayAppendNullSrc = newTwoIntTablet(5);
    shortArrayAppendNullSrc.addTimestamp(0, 0);
    shortArrayAppendNullSrc.addValue(0, 0, 1);
    shortArrayAppendNullSrc.addValue(0, 1, 10);
    shortArrayAppendNullSrc.setBitMaps(
        new BitMap[] {shortArrayAppendNullSrc.getBitMaps()[0].clone()});
    Tablet srcNoBitMaps = newTwoIntTablet(2);
    srcNoBitMaps.addTimestamp(0, 1);
    srcNoBitMaps.addValue(0, 0, 2);
    srcNoBitMaps.addValue(0, 1, 20);
    srcNoBitMaps.setBitMaps(null);
    assertTrue(shortArrayAppendNullSrc.append(srcNoBitMaps, 5));
    assertEquals(2, shortArrayAppendNullSrc.getBitMaps().length);
    Tablet serializedNullSrc = Tablet.deserialize(shortArrayAppendNullSrc.serialize());
    assertEquals(20, serializedNullSrc.getValue(1, 1));
    shortArrayAppendNullSrc.addTimestamp(4, 4);
    assertEquals(20, shortArrayAppendNullSrc.getValue(1, 1));
    assertTrue(shortArrayAppendNullSrc.isNull(4, 0));
    assertTrue(shortArrayAppendNullSrc.isNull(4, 1));

    // Short bitmap with rowSize < oldSize < targetSize preserves supplied bits (including a value
    // written before its timestamp) and marks only [oldSize, targetSize) null.
    Tablet shortBetweenRowAndCapacity = newTwoIntTablet(5);
    shortBetweenRowAndCapacity.addTimestamp(0, 0);
    shortBetweenRowAndCapacity.addValue(0, 0, 1);
    shortBetweenRowAndCapacity.addValue(0, 1, 10);
    shortBetweenRowAndCapacity.addTimestamp(1, 1);
    shortBetweenRowAndCapacity.addValue(1, 0, 2);
    shortBetweenRowAndCapacity.addValue(1, 1, 20);
    shortBetweenRowAndCapacity.addValue(3, 1, 77);
    BitMap shortCol1 = new BitMap(4);
    shortCol1.markAll();
    shortCol1.unmark(0);
    shortCol1.unmark(1);
    shortCol1.unmark(3);
    shortBetweenRowAndCapacity.setBitMaps(
        new BitMap[] {shortBetweenRowAndCapacity.getBitMaps()[0].clone(), shortCol1});
    shortBetweenRowAndCapacity.addTimestamp(3, 3);
    shortBetweenRowAndCapacity.addTimestamp(4, 4);
    assertEquals(10, shortBetweenRowAndCapacity.getValue(0, 1));
    assertEquals(20, shortBetweenRowAndCapacity.getValue(1, 1));
    assertTrue(shortBetweenRowAndCapacity.isNull(2, 1));
    assertEquals(77, shortBetweenRowAndCapacity.getValue(3, 1));
    assertTrue(shortBetweenRowAndCapacity.isNull(4, 1));

    // Replacing partial bitMaps with full-sized clones before the next API write preserves both.
    Tablet replacedTwice = newTwoIntTablet(5);
    replacedTwice.addTimestamp(0, 0);
    replacedTwice.addValue(0, 0, 1);
    replacedTwice.addValue(0, 1, 10);
    replacedTwice.addValue(4, 0, 30);
    replacedTwice.addValue(4, 1, 77);
    BitMap col0Copy = replacedTwice.getBitMaps()[0].clone();
    BitMap col1Copy = replacedTwice.getBitMaps()[1].clone();
    replacedTwice.setBitMaps(new BitMap[] {null, col1Copy});
    replacedTwice.setBitMaps(new BitMap[] {col0Copy, col1Copy});
    replacedTwice.addTimestamp(4, 4);
    assertEquals(30, replacedTwice.getValue(4, 0));
    assertEquals(77, replacedTwice.getValue(4, 1));

    // Cloning bitMaps immediately after a capacity-growing append still marks trailing slots null.
    Tablet clonedAfterGrow = newIntPairTablet(2, 0);
    assertTrue(clonedAfterGrow.append(newIntPairTablet(2, 2), 9));
    clonedAfterGrow.setBitMaps(new BitMap[] {clonedAfterGrow.getBitMaps()[0].clone()});
    clonedAfterGrow.addTimestamp(8, 8);
    assertEquals(0, clonedAfterGrow.getValue(0, 0));
    assertEquals(42, clonedAfterGrow.getValue(3, 0));
    assertTrue(clonedAfterGrow.isNull(8, 0));

    // Replacing with a short bitmap wider than rowSize immediately after a capacity-growing append
    // still marks all slots from rowSize onward null.
    Tablet shortAfterGrow = newIntPairTablet(2, 0);
    assertTrue(shortAfterGrow.append(newIntPairTablet(2, 2), 9));
    shortAfterGrow.setBitMaps(new BitMap[] {new BitMap(6)});
    shortAfterGrow.addTimestamp(8, 8);
    assertEquals(0, shortAfterGrow.getValue(0, 0));
    assertEquals(42, shortAfterGrow.getValue(3, 0));
    for (int row = 4; row < 9; row++) {
      assertTrue(shortAfterGrow.isNull(row, 0));
    }

    // A capacity-growing append after a partial setBitMaps clears preservation so grown slots are
    // still marked null on the next API write.
    Tablet growAfterPartial = newTwoIntTablet(5);
    growAfterPartial.addTimestamp(0, 0);
    growAfterPartial.addValue(0, 0, 1);
    growAfterPartial.addValue(0, 1, 10);
    growAfterPartial.setBitMaps(new BitMap[] {growAfterPartial.getBitMaps()[0].clone(), null});
    Tablet srcTwoCol = newTwoIntTablet(2);
    srcTwoCol.addTimestamp(0, 1);
    srcTwoCol.addValue(0, 0, 2);
    srcTwoCol.addValue(0, 1, 20);
    srcTwoCol.getBitMaps()[1] = null;
    assertTrue(growAfterPartial.append(srcTwoCol, 9));
    growAfterPartial.addTimestamp(8, 8);
    assertEquals(1, growAfterPartial.getValue(0, 0));
    assertEquals(10, growAfterPartial.getValue(0, 1));
    assertEquals(2, growAfterPartial.getValue(1, 0));
    assertEquals(20, growAfterPartial.getValue(1, 1));
    assertTrue(growAfterPartial.isNull(8, 0));
    assertTrue(growAfterPartial.isNull(8, 1));
  }

  @Test
  public void testResetAfterAppendPreservesBitMapSemantics() {
    // Reset after append on a tablet that has not entered API write mode keeps legacy reset
    // semantics, while a later API write still marks row 0 null when unset.
    Tablet dest = newSingleIntTablet(4);
    assertTrue(dest.append(newIntPairTablet(2, 0), 4));
    dest.reset();
    assertEquals(0, dest.getRowSize());
    assertTrue(dest.getBitMaps()[0].isAllUnmarked());

    dest.addTimestamp(0, 10);
    assertTrue(dest.isNull(0, 0));
    assertNull(dest.getValue(0, 0));

    // Reset after capacity-growing append on an API-built tablet marks all slots including grown
    // bytes null.
    Tablet grown = newIntPairTablet(2, 0);
    assertTrue(grown.append(newIntPairTablet(2, 2), 9));
    grown.reset();
    assertEquals(0, grown.getRowSize());
    assertTrue(grown.getBitMaps()[0].isAllMarked());

    grown.addTimestamp(8, 80);
    assertTrue(grown.isNull(8, 0));
    assertNull(grown.getValue(8, 0));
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
