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

import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.StringArrayDeviceID;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.apache.tsfile.utils.VariantArray;
import org.apache.tsfile.write.schema.MeasurementSchema;

import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class VariantTabletTest {
  private static Tablet tablet(int size) {
    return new Tablet(
        "t",
        List.of("device", "v", "other", "n"),
        List.of(TSDataType.STRING, TSDataType.VARIANT, TSDataType.VARIANT, TSDataType.INT32),
        List.of(
            ColumnCategory.TAG, ColumnCategory.FIELD, ColumnCategory.FIELD, ColumnCategory.FIELD),
        size);
  }

  private static Tablet singleVariantTablet() {
    return new Tablet(
        "t", List.of("v"), List.of(TSDataType.VARIANT), List.of(ColumnCategory.FIELD), 2);
  }

  private static VariantArray variantColumn(Tablet tablet) {
    return (VariantArray) tablet.getValues()[1];
  }

  private static TsPrimitiveType variant(Tablet tablet, int row, int column) {
    return (TsPrimitiveType) tablet.getValue(row, column);
  }

  private static Tablet roundTrip(Tablet tablet) throws IOException {
    ByteBuffer encoded = tablet.serialize();
    assertEquals(tablet.serializedSize(), encoded.remaining());
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    tablet.serialize(new DataOutputStream(out));
    assertEquals(ByteBuffer.wrap(out.toByteArray()), encoded);
    Tablet result = Tablet.deserialize(encoded);
    assertFalse(encoded.hasRemaining());
    assertEquals(tablet, result);
    return result;
  }

  @Test
  public void mixedValues() throws IOException {
    Tablet t = tablet(16);
    TSDataType[] types = {
      TSDataType.INT32,
      TSDataType.INT64,
      TSDataType.FLOAT,
      TSDataType.DOUBLE,
      TSDataType.BOOLEAN,
      TSDataType.STRING,
      TSDataType.BLOB,
      TSDataType.DATE,
      TSDataType.TIMESTAMP,
      TSDataType.TEXT,
      TSDataType.OBJECT
    };
    for (int i = 0; i < types.length; i++) {
      t.addTimestamp(i, 1);
      t.addValue(i, "device", "d" + i);
      t.addValue(i, "n", i);
    }
    t.addValue(0, "v", 1);
    t.addValue(1, 1, 2L);
    t.addValue(2, 1, 3f);
    t.addValue(3, "v", 4d);
    t.addValue(4, "v", true);
    t.addValue(5, "v", "hello");
    t.addValue(6, "v", new byte[] {6});
    LocalDate day = LocalDate.of(2026, 1, 1);
    t.addValue(7, "v", day);
    t.addValue("v", 8, TSDataType.TIMESTAMP, 2L);
    t.addValue("v", 9, TSDataType.TEXT, "hello");
    t.addObjectPathValue(10, "v", "abc");
    t.addValue("other", 4, 42);
    Tablet copy = roundTrip(t);
    assertTrue(copy.getValues()[1] instanceof VariantArray);
    for (int i = 0; i < types.length; i++) {
      assertEquals(types[i], variantColumn(copy).getValueType(i));
      assertEquals(t.getValue(i, 1), copy.getValue(i, 1));
      assertEquals(i != 4, copy.isNull(i, 2));
    }
    assertEquals(20260101, variant(copy, 7, 1).getInt());
    assertEquals(42, variant(copy, 4, 2).getValue());
    assertEquals(new Binary(new byte[] {6}), variant(copy, 6, 1).getValue());
    t.addValue(1, "v", true);
    Tablet updated = roundTrip(t);
    assertEquals(1, variant(updated, 0, 1).getValue());
    assertEquals(true, variant(updated, 1, 1).getValue());
  }

  @Test
  public void overwriteAndReset() throws IOException {
    Tablet t = tablet(10);
    roundTrip(t);
    t.addTimestamp(9, 9);
    assertNull(variantColumn(t).getValueType(0));
    roundTrip(t);
    long before = t.ramBytesUsed();
    t.addValue(9, "v", new byte[4096]);
    assertTrue(t.ramBytesUsed() >= before + 4096);
    t.addValue(9, 1, 1);
    t.addValue("v", 9, null);
    assertTrue(t.isNull(9, 1));
    assertNull(variantColumn(t).getValueType(9));
    t.addValue(2, 1, 5);
    t.getBitMaps()[1].mark(2);
    roundTrip(t);
    t.reset();
    t.addTimestamp(0, 1);
    assertNull(t.getValue(0, 1));
    assertEquals(0, variantColumn(t).getRowCount());
    roundTrip(t);
  }

  @Test
  public void appendWithGaps() throws IOException {
    Tablet a = tablet(2), b = tablet(4);
    a.addTimestamp(0, 1);
    a.addValue(0, 1, 9);
    b.addTimestamp(3, 5);
    b.addValue("v", 1, TSDataType.TIMESTAMP, 9L);
    assertTrue(a.append(b, 12));
    b.reset();
    a.addTimestamp(5, 6);
    a.addValue(5, 1, false);
    assertEquals(12, a.getMaxRowNumber());
    assertTrue(a.isNull(5, 2));
    assertEquals(TSDataType.TIMESTAMP, variantColumn(a).getValueType(2));
    assertNull(a.getValue(4, 1));
    assertEquals(false, variant(a, 5, 1).getValue());
    roundTrip(a);
  }

  @Test
  public void rejectsInvalidTypes() {
    Tablet t = tablet(1);
    t.addTimestamp(0, 1);
    assertThrows(IllegalArgumentException.class, () -> t.addValue("v", 0, TSDataType.VARIANT, 1));
    assertThrows(IllegalArgumentException.class, () -> t.addValue("v", 0, TSDataType.INT32, 1.0));
    assertThrows(IllegalArgumentException.class, () -> t.addValue("n", 0, TSDataType.DOUBLE, 1));
    assertTrue(t.isNull(0, 1));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new Tablet(
                "t", List.of("v"), List.of(TSDataType.VARIANT), List.of(ColumnCategory.TAG)));
  }

  @Test
  public void sameValueDifferentTypes() throws IOException {
    Tablet t = tablet(3);
    t.addTimestamp(0, 1);
    t.addValue("v", 0, 1L);
    Tablet original = roundTrip(t);
    t.addValue("v", 0, TSDataType.TIMESTAMP, 1L);
    assertFalse(t.equals(original));
    assertEquals(TSDataType.INT64, variantColumn(original).getValueType(0));
    assertEquals(TSDataType.TIMESTAMP, variantColumn(t).getValueType(0));
    t.addValue("v", 0, TSDataType.TIMESTAMP, null);
    assertNull(variantColumn(t).getValueType(0));
    roundTrip(t);
  }

  @Test
  public void appendToEmptyTablet() throws IOException {
    Tablet t = tablet(4);
    Tablet src = tablet(2);
    src.addTimestamp(0, 1);
    src.addValue("v", 0, new TsPrimitiveType.TsInt(1));
    src.addValue(0, "n", 99);
    src.addTimestamp(1, 2);
    src.addValue(1, "v", 1.5);
    assertTrue(t.append(src));
    assertEquals(1, variant(t, 0, 1).getValue());
    assertTrue(t.isNull(1, 2));
    assertEquals(99, t.getValue(0, 3));
    assertTrue(t.isNull(1, 3));
    Tablet copy = roundTrip(t);
    assertEquals(TSDataType.INT32, variant(copy, 0, 1).getDataType());
    assertEquals(TSDataType.DOUBLE, variant(copy, 1, 1).getDataType());
  }

  @Test
  public void appendWrappedAndNativeValues() throws IOException {
    Tablet first = tablet(1);
    first.addTimestamp(0, 1);
    first.addValue("v", 0, new TsPrimitiveType.TsLong(42L, TSDataType.TIMESTAMP));
    Tablet next = tablet(1);
    next.addTimestamp(0, 2);
    next.addValue(0, "v", 42L);
    assertTrue(first.append(next));
    Tablet copy = roundTrip(first);
    assertEquals(TSDataType.TIMESTAMP, variant(copy, 0, 1).getDataType());
    assertEquals(TSDataType.INT64, variant(copy, 1, 1).getDataType());
    first.addValue("v", 1, copy.getValue(0, 1));
    assertEquals(TSDataType.TIMESTAMP, variant(first, 1, 1).getDataType());
    assertEquals(42L, variant(first, 1, 1).getLong());
  }

  @Test
  public void explicitValues() throws IOException {
    Tablet t = tablet(12);
    for (int i = 0; i < 12; i++) {
      t.addTimestamp(i, i);
      t.addValue(i, "device", "d" + i);
    }
    t.addValue(0, "v", TSDataType.BOOLEAN, true);
    t.addValue(1, 1, TSDataType.INT64, 100);
    t.addValue(2, "v", TSDataType.FLOAT, 100);
    t.addValue(3, 1, TSDataType.DOUBLE, 100);
    t.addValue(4, "v", TSDataType.DOUBLE, 4L);
    t.addValue(5, 1, TSDataType.DOUBLE, 1.5f);
    t.addValue(6, "v", TSDataType.TIMESTAMP, 1000L);
    t.addValue(7, 1, TSDataType.TEXT, "hello");
    t.addValue(8, "v", TSDataType.STRING, new byte[] {65});
    t.addValue(9, 1, TSDataType.DATE, LocalDate.of(2026, 1, 1));
    t.addValue("v", 10, TSDataType.BLOB, new Binary(new byte[] {1}));
    t.addValue("v", 11, new Binary(new byte[] {66}));
    Tablet copy = roundTrip(t);
    assertEquals(true, variant(copy, 0, 1).getValue());
    assertEquals(100L, variant(copy, 1, 1).getValue());
    assertEquals(100f, variant(copy, 2, 1).getValue());
    assertEquals(100d, variant(copy, 3, 1).getValue());
    assertEquals(4d, variant(copy, 4, 1).getValue());
    assertEquals(1.5d, variant(copy, 5, 1).getValue());
    assertEquals(TSDataType.TIMESTAMP, variantColumn(copy).getValueType(6));
    assertEquals(1000L, variant(copy, 6, 1).getValue());
    assertEquals(TSDataType.TEXT, variantColumn(copy).getValueType(7));
    assertEquals(TSDataType.STRING, variantColumn(copy).getValueType(8));
    assertEquals(20260101, variant(copy, 9, 1).getInt());
    assertEquals(new Binary(new byte[] {1}), variant(copy, 10, 1).getValue());
    assertEquals(TSDataType.TEXT, variantColumn(copy).getValueType(11));
    assertNull(copy.getValue(0, 2));
    t.addValue(0, 1, TSDataType.TEXT, (String) null);
    assertNull(roundTrip(t).getValue(0, 1));
  }

  @Test
  public void explicitOrdinaryColumns() throws IOException {
    Tablet t =
        new Tablet(
            "t",
            List.of("s1", "s2"),
            List.of(TSDataType.DOUBLE, TSDataType.TEXT),
            List.of(ColumnCategory.FIELD, ColumnCategory.FIELD),
            2);
    t.addTimestamp(0, 1);
    t.addTimestamp(1, 2);
    t.addValue("s1", 0, TSDataType.DOUBLE, 100);
    t.addValue(1, "s1", TSDataType.DOUBLE, 1.5);
    t.addValue(0, 1, TSDataType.TEXT, new byte[] {65});
    t.addValue(1, "s2", TSDataType.TEXT, "hello");
    assertThrows(IllegalArgumentException.class, () -> t.addValue("s1", 0, TSDataType.INT32, 100));
    assertEquals(100d, t.getValue(0, 0));
    assertEquals(1.5d, t.getValue(1, 0));
    assertEquals(new Binary(new byte[] {65}), t.getValue(0, 1));
    t.addValue("s1", 0, TSDataType.DOUBLE, null);
    assertTrue(roundTrip(t).isNull(0, 0));
  }

  @Test
  public void invalidWritesPreserveCell() {
    Tablet t = tablet(1);
    t.addTimestamp(0, 1);
    t.addValue(0, "v", TSDataType.INT32, 42);
    for (TSDataType type :
        new TSDataType[] {
          null, TSDataType.VARIANT, TSDataType.UNKNOWN, TSDataType.VECTOR, TSDataType.OBJECT
        }) {
      assertThrows(IllegalArgumentException.class, () -> t.addValue("v", 0, type, null));
      assertThrows(IllegalArgumentException.class, () -> t.addValue(0, 1, type, 1));
    }
    assertThrows(IllegalArgumentException.class, () -> t.addValue(0, 1, TSDataType.TIMESTAMP, 1));
    assertThrows(IllegalArgumentException.class, () -> t.addValue(0, 1, TSDataType.FLOAT, 1L));
    assertThrows(IllegalArgumentException.class, () -> t.addValue(0, 1, TSDataType.BLOB, "abc"));
    assertThrows(
        IllegalArgumentException.class,
        () -> t.addValue("v", 0, TSDataType.OBJECT, new byte[] {1}));
    assertThrows(IllegalArgumentException.class, () -> t.addValue("v", 0, new Object()));
    assertEquals(42, variant(t, 0, 1).getValue());
  }

  @Test
  public void rejectsTreeModel() {
    assertThrows(
        IllegalArgumentException.class,
        () -> new Tablet("root.d1", List.of(new MeasurementSchema("v", TSDataType.VARIANT))));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new Tablet(
                new StringArrayDeviceID("root.d1"), List.of("v"), List.of(TSDataType.VARIANT)));
    Tablet tree = new Tablet("root.d1", List.of(new MeasurementSchema("v", TSDataType.INT32)));
    tree.setValues(null);
    assertThrows(
        IllegalArgumentException.class,
        () -> tree.setSchemas(List.of(new MeasurementSchema("v", TSDataType.VARIANT))));
    assertEquals(TSDataType.INT32, tree.getSchemas().get(0).getType());
  }

  @Test
  public void schemaReplacementPreservesColumnStorage() throws IOException {
    Tablet t = singleVariantTablet();
    t.addTimestamp(0, 1);
    t.addValue(0, "v", 42);
    assertThrows(
        IllegalArgumentException.class,
        () -> t.setSchemas(List.of(new MeasurementSchema("n", TSDataType.INT32))));
    assertEquals(TSDataType.VARIANT, t.getSchemas().get(0).getType());
    t.addValue(0, "v", 43);
    assertEquals(43, variant(roundTrip(t), 0, 0).getInt());

    t.setSchemas(List.of(new MeasurementSchema("renamed", TSDataType.VARIANT)));
    t.addValue(0, "renamed", 12L);
    assertEquals(12L, variant(roundTrip(t), 0, 0).getLong());
  }

  @Test
  public void rejectMismatchedStorageBeforeEncoding() {
    Tablet t = tablet(1);
    t.addTimestamp(0, 1);
    Object[] columns = t.getValues();
    Object ordinary = columns[3];
    columns[3] = columns[1];
    assertThrows(IllegalArgumentException.class, t::serializedSize);
    ByteBuffer buffer = ByteBuffer.allocate(1024);
    assertThrows(IllegalArgumentException.class, () -> t.serialize(buffer));
    assertEquals(0, buffer.position());
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    assertThrows(IllegalArgumentException.class, () -> t.serialize(new DataOutputStream(out)));
    assertEquals(0, out.size());

    columns[3] = ordinary;
    columns[1] = ordinary;
    assertThrows(IllegalArgumentException.class, t::serializedSize);
  }

  @Test
  public void missingBitmapMeansNoNullsWithinRowSize() {
    Tablet dense = singleVariantTablet();
    dense.addTimestamp(0, 1);
    dense.addValue(0, 0, 42);
    dense.setBitMaps(null);

    Tablet other = singleVariantTablet();
    other.addTimestamp(0, 1);
    assertFalse(other.equals(dense));
    assertFalse(dense.equals(other));

    other.addValue(0, 0, 42);
    assertEquals(dense, other);
    assertEquals(other, dense);
    other.getBitMaps()[0].mark(0);
    assertFalse(other.equals(dense));
    assertFalse(dense.equals(other));

    dense.addTimestamp(1, 2);
    assertEquals(42, variant(dense, 0, 0).getInt());
    assertTrue(dense.isNull(1, 0));
  }

  @Test
  public void objectChunks() throws IOException {
    Tablet t = tablet(1);
    for (int i = 0; i < 2; i++) {
      t.reset();
      t.addTimestamp(0, 4L);
      t.addValue(0, "device", "plant4");
      t.addValue(0, 1, i == 1, 2L * i, new byte[] {1, 2});
      Tablet copy = roundTrip(t);
      assertEquals(TSDataType.OBJECT, variantColumn(copy).getValueType(0));
      ByteBuffer data = ByteBuffer.wrap(variant(copy, 0, 1).getBinary().getValues());
      assertEquals(i, data.get());
      assertEquals(2L * i, data.getLong());
      assertEquals(1, data.get());
      assertEquals(2, data.get());
    }
  }

  @Test
  public void preallocatedRowsStartNull() throws IOException {
    for (boolean explicitMaps : new boolean[] {false, true}) {
      Tablet t = tablet(2);
      t.setRowSize(2);
      if (explicitMaps) {
        t.initBitMaps();
      }
      for (int i = 0; i < 2; i++) {
        t.addTimestamp(i, i);
        t.addValue(i, "device", "d" + i);
      }
      t.addValue(0, "n", 7);
      t.addValue(0, "v", 42);
      assertTrue(t.isNull(1, 3));
      assertTrue(t.isNull(1, 1));
      Tablet copy = roundTrip(t);
      assertNull(copy.getValue(1, 3));
      assertNull(copy.getValue(1, 1));
      t.addValue(1, "v", true);
      Tablet updated = roundTrip(t);
      assertEquals(42, variant(updated, 0, 1).getValue());
      assertEquals(true, variant(updated, 1, 1).getValue());
      assertEquals(7, updated.getValue(0, 3));
      assertTrue(updated.isNull(1, 3));
    }
  }

  @Test
  public void readNullableColumnWithAndWithoutMask() throws IOException {
    VariantArray column = new VariantArray(3);
    column.setInt(0, 42);
    column.setLong(2, 1000L, TSDataType.TIMESTAMP);
    BitMap mask = new BitMap(3);
    mask.mark(1);
    ByteBuffer buffer = ByteBuffer.allocate(64);
    buffer.put((byte) 1);
    column.serialize(0, 3, mask::isMarked, buffer);
    buffer.flip();
    TSDataType[] types = {TSDataType.VARIANT};
    List<ColumnCategory> categories = List.of(ColumnCategory.FIELD);
    Object[] values = Tablet.readvaluesFromBuffer(buffer, types, categories, 1, 3);
    VariantArray decoded = (VariantArray) values[0];
    assertEquals(42, decoded.getInt(0));
    assertNull(decoded.getValueType(1));
    assertEquals(TSDataType.TIMESTAMP, decoded.getValueType(2));
    assertEquals(1000L, decoded.getLong(2));
    assertFalse(buffer.hasRemaining());

    // Replace the column with one whose null is on row 1, while the tablet bitmap marks row 0.
    Tablet t = new Tablet("t", List.of("v"), List.of(TSDataType.VARIANT), categories, 3);
    t.addTimestamp(2, 2);
    t.addValue(1, 0, 42);
    t.addValue(2, 0, TSDataType.TIMESTAMP, 1000L);
    ByteBuffer encoded = t.serialize();
    assertEquals(t, Tablet.deserialize(encoded.duplicate()));
    encoded.position(encoded.limit() - buffer.limit());
    encoded.put(buffer.rewind());
    encoded.flip();
    assertThrows(IllegalArgumentException.class, () -> Tablet.deserialize(encoded));
  }

  @Test
  public void rejectMismatchedColumnCounts() {
    List<String> names = List.of("device", "v");
    List<TSDataType> types = List.of(TSDataType.STRING, TSDataType.VARIANT);
    List<ColumnCategory> categories = List.of(ColumnCategory.TAG, ColumnCategory.FIELD);
    assertThrows(
        IllegalArgumentException.class,
        () -> new Tablet("t", names, types, List.of(ColumnCategory.TAG)));
    assertThrows(
        IllegalArgumentException.class,
        () -> new Tablet("t", names, List.of(TSDataType.STRING), categories));
    assertThrows(
        IllegalArgumentException.class,
        () -> new Tablet("t", List.of("device"), types, categories));
    Tablet t = new Tablet("t", names, types, categories);
    assertThrows(
        IllegalArgumentException.class, () -> t.setColumnCategories(List.of(ColumnCategory.TAG)));
    assertThrows(
        IllegalArgumentException.class,
        () -> t.setColumnCategories(List.of(ColumnCategory.TAG, ColumnCategory.ATTRIBUTE)));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            t.setSchemas(
                List.of(
                    new MeasurementSchema("device", TSDataType.VARIANT),
                    new MeasurementSchema("v", TSDataType.VARIANT))));
    assertEquals(TSDataType.STRING, t.getSchemas().get(0).getType());
    assertEquals(categories, t.getColumnTypes());
  }

  @Test
  public void overwriteAfterDeserializationPreservesOtherRows() throws IOException {
    Tablet t = singleVariantTablet();
    t.addTimestamp(0, 1);
    t.addValue(0, 0, 42);
    t.addTimestamp(1, 2);
    Tablet copy = roundTrip(t);
    copy.addValue(1, 0, true);
    Tablet updated = roundTrip(copy);
    assertEquals(42, variant(updated, 0, 0).getInt());
    assertTrue(variant(updated, 1, 0).getBoolean());
  }

  @Test
  public void writeAfterAppendToEmptyTabletPreservesRows() throws IOException {
    Tablet source = tablet(2);
    source.addTimestamp(0, 1);
    source.addTimestamp(1, 2);
    source.addValue(0, "v", 42);
    source.addValue(0, "n", 7);
    source.addValue(1, "n", 8);
    Tablet target = tablet(4);
    assertTrue(target.append(roundTrip(source)));
    target.addTimestamp(2, 3);
    target.addValue(2, "v", true);
    Tablet copy = roundTrip(target);
    assertEquals(42, variant(copy, 0, 1).getInt());
    assertNull(copy.getValue(1, 1));
    assertEquals(7, copy.getValue(0, 3));
    assertEquals(8, copy.getValue(1, 3));
    assertNull(copy.getValue(2, 3));
  }

  @Test
  public void appendDenseColumnWithoutGrowthPreservesUnusedCapacity() throws IOException {
    Tablet target = tablet(100);
    target.addTimestamp(0, 1);
    target.addValue(0, "v", 42);
    Tablet tail = tablet(1);
    tail.addTimestamp(0, 2);
    tail.addValue(0, "v", 7);
    assertTrue(target.append(roundTrip(tail)));
    target.addTimestamp(80, 3);
    Tablet copy = roundTrip(target);
    assertEquals(42, variant(copy, 0, 1).getInt());
    assertEquals(7, variant(copy, 1, 1).getInt());
    assertNull(copy.getValue(80, 1));
  }

  @Test
  public void appendWithSpareCapacityMarksUnwrittenRowsNull() throws IOException {
    Tablet t = tablet(2);
    Tablet tail = tablet(2);
    for (Tablet part : List.of(t, tail)) {
      part.addTimestamp(0, 1);
      part.addValue(0, "v", 42);
      part.addValue(0, "n", 7);
    }
    assertTrue(t.append(tail, 100));
    t.addTimestamp(80, 3);
    for (int row = 2; row <= 80; row++) {
      assertTrue(t.isNull(row, 1));
      assertTrue(t.isNull(row, 3));
    }
    Tablet copy = roundTrip(t);
    assertEquals(42, variant(copy, 1, 1).getInt());
    assertEquals(7, copy.getValue(1, 3));
  }

  @Test
  public void resetAfterDeserializationClearsEveryVariantColumn() throws IOException {
    Tablet t = tablet(2);
    for (int i = 0; i < 2; i++) {
      t.addTimestamp(i, i);
      t.addValue(i, "device", "d" + i);
      t.addValue(i, "v", i);
      t.addValue(i, "other", "v" + i);
    }
    Tablet copy = roundTrip(t);
    copy.reset();
    assertEquals(0, copy.getRowSize());
    assertEquals(0, variantColumn(copy).getRowCount());
    assertEquals(0, ((VariantArray) copy.getValues()[2]).getRowCount());
    copy.addTimestamp(0, 3);
    copy.addValue(0, "v", 42);
    assertNull(copy.getValue(0, 2));
    assertEquals(42, variant(roundTrip(copy), 0, 1).getInt());
  }
}
