/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.tsfile.read.common;

import org.apache.tsfile.block.TsBlockBuilderStatus;
import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.block.column.ColumnBuilder;
import org.apache.tsfile.block.column.ColumnBuilderStatus;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.common.block.TsBlockBuilder;
import org.apache.tsfile.read.common.block.column.BinaryColumn;
import org.apache.tsfile.read.common.block.column.BinaryColumnBuilder;
import org.apache.tsfile.read.common.block.column.BooleanColumn;
import org.apache.tsfile.read.common.block.column.BooleanColumnBuilder;
import org.apache.tsfile.read.common.block.column.DictionaryColumn;
import org.apache.tsfile.read.common.block.column.DoubleColumn;
import org.apache.tsfile.read.common.block.column.DoubleColumnBuilder;
import org.apache.tsfile.read.common.block.column.FloatColumn;
import org.apache.tsfile.read.common.block.column.FloatColumnBuilder;
import org.apache.tsfile.read.common.block.column.IntColumn;
import org.apache.tsfile.read.common.block.column.IntColumnBuilder;
import org.apache.tsfile.read.common.block.column.LongColumn;
import org.apache.tsfile.read.common.block.column.LongColumnBuilder;
import org.apache.tsfile.read.common.block.column.NullColumn;
import org.apache.tsfile.read.common.block.column.RunLengthEncodedColumn;
import org.apache.tsfile.read.common.block.column.TimeColumn;
import org.apache.tsfile.read.common.block.column.TimeColumnBuilder;
import org.apache.tsfile.read.common.block.column.VariantColumn;
import org.apache.tsfile.read.common.block.column.VariantColumnBuilder;
import org.apache.tsfile.read.common.block.column.VariantColumnEncoder;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BytesUtils;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.apache.tsfile.utils.VariantArray;

import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Optional;

public class ColumnTest {

  @Test
  public void testNestedVariantRegions() {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 6);
    builder.writeInt(10).writeInt(20).writeInt(30).appendNull().writeInt(40).writeInt(50);
    Column source = builder.build();
    Column region = source.getRegion(1, 4).subColumn(1);
    Column copy = region.getRegionCopy(0, 3);
    Assert.assertEquals(3, region.getPositionCount());
    Assert.assertEquals(30, region.getInt(0));
    Assert.assertTrue(region.isNull(1));
    Assert.assertEquals(40, region.getInt(2));
    VariantColumnBuilder expectedBuilder = new VariantColumnBuilder(null, 3);
    expectedBuilder.writeInt(30).appendNull().writeInt(40);
    Assert.assertEquals(expectedBuilder.build().getSizeInBytes(), copy.getSizeInBytes());
    Assert.assertTrue(region.getSizeInBytes() > 0);
    Assert.assertTrue(region.arePositionsEqual(0, source, 2));
    Assert.assertTrue(source.arePositionsEqual(4, region, 2));
    int[] positions = {99, 2, 0, 1, 2};
    Column selected = region.getPositions(positions, 1, 4);
    Column selectedCopy = region.copyPositions(positions, 1, 4);
    Assert.assertEquals(40, selected.getInt(0));
    Assert.assertEquals(30, selectedCopy.getInt(1));
    Assert.assertTrue(selected.isNull(2));
    Assert.assertEquals(40, selectedCopy.getInt(3));
    Assert.assertArrayEquals(new int[] {99, 2, 0, 1, 2}, positions);
    region.reverse();
    Assert.assertEquals(20, source.getInt(1));
    Assert.assertEquals(40, source.getInt(2));
    Assert.assertEquals(30, source.getInt(4));
    Assert.assertEquals(50, source.getInt(5));
    Assert.assertEquals(30, copy.getInt(0));
    region.setPositionCount(2);
    Assert.assertEquals(6, source.getPositionCount());
    Assert.assertEquals(0, region.getRegion(2, 0).getPositionCount());
    Assert.assertThrows(IllegalArgumentException.class, () -> region.getInt(2));
    Assert.assertThrows(
        IllegalArgumentException.class, () -> region.getPositions(new int[] {2}, 0, 1));
    Assert.assertThrows(IndexOutOfBoundsException.class, () -> region.getRegionCopy(1, 2));
  }

  @Test
  public void testVariantColumnNullPositions() {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 1);
    builder.writeInt(10);
    Column first = builder.build();
    Assert.assertFalse(first.mayHaveNull());
    builder.appendNull();
    builder.writeLong(20L);
    builder.writeBoolean(true);
    builder.appendNull();
    Column column = builder.build();
    Assert.assertTrue(column.mayHaveNull());
    Assert.assertEquals(1, first.getPositionCount());
    Column region = column.getRegion(1, 3);
    Assert.assertTrue(region.isNull(0));
    Assert.assertFalse(region.isNull(1));
    Assert.assertFalse(region.isNull(2));
    Column copy = region.getRegionCopy(0, 3);
    int[] positions = {2, 1, 0, 0};
    Column selected = region.getPositions(positions, 1, 3);
    Column selectedCopy = region.copyPositions(positions, 1, 3);
    Assert.assertArrayEquals(new boolean[] {false, true, true}, selected.isNull());
    Assert.assertArrayEquals(selected.isNull(), selectedCopy.isNull());
    Assert.assertEquals(20L, selectedCopy.getLong(0));
    region.reverse();
    Assert.assertFalse(region.isNull(0));
    Assert.assertFalse(region.isNull(1));
    Assert.assertTrue(region.isNull(2));
    Assert.assertTrue(region.getBoolean(0));
    Assert.assertArrayEquals(new boolean[] {true, false, false}, copy.isNull());
    Assert.assertTrue(column.isNull(3));
    Assert.assertTrue(column.isNull(4));
  }

  @Test
  public void testVariantColumnDerivesNullMaskOnlyWhenNeeded() throws IOException {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 2);
    builder.writeInt(1);
    builder.writeLong(2L);
    VariantColumnEncoder encoder = new VariantColumnEncoder();
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    encoder.writeColumn(new DataOutputStream(bytes), builder.build());
    Column restored =
        encoder.readColumn(ByteBuffer.wrap(bytes.toByteArray()), TSDataType.VARIANT, 2);
    Assert.assertFalse(restored.mayHaveNull());
    Assert.assertArrayEquals(new boolean[] {false, false}, restored.isNull());
    Assert.assertEquals(1, restored.getInt(0));
    Assert.assertEquals(2L, restored.getLong(1));
  }

  @Test
  public void testVariantColumnExplicitNullRoundTrip() throws IOException {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 2);
    builder.writeInt(11);
    builder.writeInt(22);
    Column column = builder.build();
    Column original = column.getRegionCopy(0, 2);
    column.setNull(0, 1);
    Assert.assertFalse(column.arePositionsEqual(0, original, 0));
    Column copy = column.getRegionCopy(0, 2);
    Assert.assertTrue(column.arePositionsEqual(0, copy, 0));
    VariantColumnBuilder target = new VariantColumnBuilder(null, 1);
    for (int i = 0; i < copy.getPositionCount(); i++) {
      if (copy.isNull(i)) {
        target.appendNull();
      } else {
        target.write(copy, i);
      }
    }
    VariantColumnEncoder encoder = new VariantColumnEncoder();
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    encoder.writeColumn(new DataOutputStream(bytes), target.build());
    Column restored =
        encoder.readColumn(ByteBuffer.wrap(bytes.toByteArray()), TSDataType.VARIANT, 2);
    Assert.assertTrue(restored.isNull(0));
    Assert.assertEquals(22, restored.getInt(1));
    Assert.assertFalse(original.isNull(0));
  }

  @Test
  public void testVariantColumnSubtypeAccessors() {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 11);
    builder.writeBoolean(TSDataType.BOOLEAN, true);
    builder.writeInt(TSDataType.INT32, 7);
    builder.writeInt(TSDataType.DATE, 20260715);
    builder.writeLong(TSDataType.INT64, 9L);
    builder.writeLong(TSDataType.TIMESTAMP, 1000L);
    builder.writeFloat(TSDataType.FLOAT, 1.5F);
    builder.writeDouble(TSDataType.DOUBLE, 2.5D);
    builder.writeBinary(TSDataType.TEXT, new Binary("t", StandardCharsets.UTF_8));
    builder.writeBinary(TSDataType.STRING, new Binary("s", StandardCharsets.UTF_8));
    builder.writeBinary(TSDataType.BLOB, new Binary(new byte[] {1, 2}));
    builder.appendNull();
    VariantColumn column = (VariantColumn) builder.build();
    Assert.assertEquals(TSDataType.BOOLEAN, column.getType(0));
    Assert.assertEquals(TSDataType.INT32, column.getType(1));
    Assert.assertEquals(TSDataType.DATE, column.getType(2));
    Assert.assertEquals(TSDataType.INT64, column.getType(3));
    Assert.assertEquals(TSDataType.TIMESTAMP, column.getType(4));
    Assert.assertEquals(TSDataType.FLOAT, column.getType(5));
    Assert.assertEquals(TSDataType.DOUBLE, column.getType(6));
    Assert.assertEquals(TSDataType.TEXT, column.getType(7));
    Assert.assertEquals(TSDataType.STRING, column.getType(8));
    Assert.assertEquals(TSDataType.BLOB, column.getType(9));
    Assert.assertNull(column.getType(10));
    Assert.assertEquals(20260715, column.getInt(2));
    Assert.assertEquals(9L, column.getLong(3));
    Assert.assertEquals(1000L, column.getLong(4));
    Assert.assertEquals(1.5F, column.getFloat(5), 0);
    Assert.assertEquals(2.5D, column.getDouble(6), 0);
    Assert.assertEquals(new Binary("s", StandardCharsets.UTF_8), column.getBinary(8));
    Assert.assertEquals(new Binary(new byte[] {1, 2}), column.getBinary(9));
    // Numeric conversions across logical types.
    Assert.assertEquals(1, column.getInt(5));
    Assert.assertEquals(9, column.getInt(3));
    Assert.assertEquals(20260715L, column.getLong(2));
    Assert.assertEquals(1000L, column.getLong(4));
    Assert.assertEquals(7.0F, column.getFloat(1), 0);
    Assert.assertEquals(9.0D, column.getDouble(3), 0);
    Assert.assertEquals(20260715.0D, column.getDouble(2), 0);
    // Text form conversions match TsPrimitiveType#getBinary.
    Assert.assertEquals(new Binary("true", StandardCharsets.UTF_8), column.getBinary(0));
    Assert.assertEquals(new Binary("7", StandardCharsets.UTF_8), column.getBinary(1));
    Assert.assertEquals(
        new Binary(TSDataType.getDateStringValue(20260715), StandardCharsets.UTF_8),
        column.getBinary(2));
    Assert.assertEquals(new Binary("9", StandardCharsets.UTF_8), column.getBinary(3));
    Assert.assertEquals(new Binary("1.5", StandardCharsets.UTF_8), column.getBinary(5));
    Assert.assertThrows(IllegalArgumentException.class, () -> column.getInt(0));
    Assert.assertThrows(IllegalArgumentException.class, () -> column.getInt(7));
    Assert.assertThrows(IllegalArgumentException.class, () -> column.getInt(10));
    Assert.assertThrows(IllegalArgumentException.class, () -> column.getBinary(10));
    Assert.assertTrue(column.isNull(10));
  }

  @Test
  public void testVariantColumnCrossTypeEquality() {
    VariantColumnBuilder leftBuilder = new VariantColumnBuilder(null, 4);
    leftBuilder.writeInt(TSDataType.INT32, 1);
    leftBuilder.writeBinary(TSDataType.TEXT, new Binary("123", StandardCharsets.UTF_8));
    leftBuilder.writeInt(TSDataType.INT32, 1);
    leftBuilder.writeBinary(TSDataType.STRING, new Binary("1", StandardCharsets.UTF_8));
    Column left = leftBuilder.build();

    VariantColumnBuilder rightBuilder = new VariantColumnBuilder(null, 4);
    rightBuilder.writeDouble(TSDataType.DOUBLE, 1.0D);
    rightBuilder.writeInt(TSDataType.INT32, 123);
    rightBuilder.writeInt(TSDataType.INT32, 1);
    rightBuilder.writeBinary(TSDataType.TEXT, new Binary("1", StandardCharsets.UTF_8));
    Column right = rightBuilder.build();

    for (int i = 0; i < 4; i++) {
      boolean equal = i == 2;
      Assert.assertEquals(equal, left.arePositionsEqual(i, right, i));
      Assert.assertEquals(equal, right.arePositionsEqual(i, left, i));
    }

    Column dictionary = DictionaryColumn.create(4, left, new int[] {0, 1, 2, 3});
    Assert.assertFalse(dictionary.arePositionsEqual(1, right, 1));
    Assert.assertTrue(dictionary.arePositionsEqual(2, right, 2));
  }

  @Test
  public void testVariantColumnBuilderNullAndAccounting() {
    TsBlockBuilderStatus blockBuilderStatus = new TsBlockBuilderStatus(1 << 20);
    ColumnBuilderStatus status = blockBuilderStatus.createColumnBuilderStatus();
    VariantColumnBuilder builder = new VariantColumnBuilder(status, 4);
    Binary binary = new Binary(new byte[1024]);
    builder.writeBinary(TSDataType.TEXT, binary);
    int binaryBytes =
        VariantColumn.SHALLOW_SIZE_IN_BYTES_PER_POSITION + (int) binary.ramBytesUsed();
    Assert.assertEquals(binaryBytes, blockBuilderStatus.getSizeInBytes());
    builder.appendNull();
    Assert.assertEquals(
        binaryBytes + VariantColumn.SHALLOW_SIZE_IN_BYTES_PER_POSITION,
        blockBuilderStatus.getSizeInBytes());

    VariantColumnBuilder nullBuilder = new VariantColumnBuilder(null, 2);
    nullBuilder.writeTsPrimitiveType(new TsPrimitiveType.TsInt(3));
    nullBuilder.writeTsPrimitiveType(null);
    Assert.assertThrows(
        NullPointerException.class,
        () -> nullBuilder.writeTsPrimitiveType(new TsPrimitiveType.TsBinary((Binary) null)));
    Column column = nullBuilder.build();
    Assert.assertEquals(2, column.getPositionCount());
    Assert.assertEquals(3, column.getInt(0));
    Assert.assertTrue(column.isNull(1));
  }

  @Test
  public void testVariantColumnBuilderAllNullBuildsRle() {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 3);
    builder.appendNull().appendNull().appendNull();
    Column column = builder.build();
    Assert.assertTrue(column instanceof RunLengthEncodedColumn);
    Assert.assertEquals(3, column.getPositionCount());
    Assert.assertArrayEquals(new boolean[] {true, true, true}, column.isNull());
    Assert.assertThrows(IllegalArgumentException.class, () -> new VariantColumn(null, 1));
  }

  @Test
  public void testVariantColumnSizeTracksWrites() {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 3);
    Binary binary = new Binary(new byte[1024]);
    builder.writeInt(TSDataType.INT32, 1);
    builder.writeBinary(TSDataType.TEXT, binary);
    builder.appendNull();
    VariantColumn column = (VariantColumn) builder.build();
    long initial = column.getSizeInBytes();

    column.setValue(1, new TsPrimitiveType.TsInt(5));
    long afterReplace = column.getSizeInBytes();
    Assert.assertEquals(initial - binary.ramBytesUsed() + Integer.BYTES, afterReplace);

    column.setNull(1, 2);
    Assert.assertEquals(initial - binary.ramBytesUsed(), column.getSizeInBytes());

    VariantColumnBuilder sourceBuilder = new VariantColumnBuilder(null, 1);
    Binary text = new Binary("text", StandardCharsets.UTF_8);
    sourceBuilder.writeBinary(TSDataType.STRING, text);
    column.setValue(1, sourceBuilder.build(), 0);
    Assert.assertEquals(
        initial - binary.ramBytesUsed() + text.ramBytesUsed(), column.getSizeInBytes());

    VariantColumnBuilder shrinkBuilder = new VariantColumnBuilder(null, 2);
    Binary small = new Binary(new byte[256]);
    shrinkBuilder.writeInt(TSDataType.INT32, 1);
    shrinkBuilder.writeBinary(TSDataType.TEXT, small);
    VariantColumn shrink = (VariantColumn) shrinkBuilder.build();
    long full = shrink.getSizeInBytes();
    shrink.setPositionCount(1);
    Assert.assertEquals(
        full - VariantColumn.SHALLOW_SIZE_IN_BYTES_PER_POSITION - small.ramBytesUsed(),
        shrink.getSizeInBytes());
    shrink.setPositionCount(2);
    Assert.assertEquals(full, shrink.getSizeInBytes());
  }

  @Test
  public void testVariantColumnRegionSizeTracksLocalWrites() {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 3);
    builder.writeBinary(TSDataType.TEXT, new Binary(new byte[1024]));
    builder.writeBinary(TSDataType.TEXT, new Binary(new byte[128]));
    builder.writeInt(1);
    VariantColumn column = (VariantColumn) builder.build();
    VariantColumn region = (VariantColumn) column.getRegion(1, 2);

    region.setValue(0, new TsPrimitiveType.TsBinary(new Binary(new byte[2048])));
    Assert.assertEquals(
        region.getRegionCopy(0, region.getPositionCount()).getSizeInBytes(),
        region.getSizeInBytes());
    region.setNull(0, 1);
    Assert.assertEquals(
        region.getRegionCopy(0, region.getPositionCount()).getSizeInBytes(),
        region.getSizeInBytes());
  }

  @Test
  public void testVariantArrayOverwriteReleasesSlots() {
    VariantArray array = new VariantArray(4);
    Binary first = new Binary(new byte[4096]);
    array.setBinary(0, first, TSDataType.TEXT);
    long withBinary = array.ramBytesUsed();
    Binary second = new Binary(new byte[16]);
    array.setValue(0, new TsPrimitiveType.TsBinary(second, TSDataType.TEXT));
    long withSmaller = array.ramBytesUsed();
    Assert.assertEquals(withBinary - withSmaller, first.ramBytesUsed() - second.ramBytesUsed());

    array.setValue(0, new TsPrimitiveType.TsInt(5));
    long withoutBinary = array.ramBytesUsed();
    Assert.assertTrue(withoutBinary < withBinary - first.ramBytesUsed() + 1024);
    Assert.assertEquals(TSDataType.INT32, array.getValueType(0));

    array.clear(0);
    Assert.assertNull(array.getValueType(0));

    for (int i = 0; i < 100; i++) {
      array.setValue(0, new TsPrimitiveType.TsBinary(new Binary(new byte[1024]), TSDataType.BLOB));
      array.clear(0);
    }
    Assert.assertTrue(array.ramBytesUsed() - withoutBinary < 4096);

    VariantArray small = new VariantArray(2);
    small.setInt(0, 1);
    long before = small.ramBytesUsed();
    small.setValue(0, new TsPrimitiveType.TsInt(20260715, TSDataType.DATE));
    Assert.assertEquals(before, small.ramBytesUsed());
    Assert.assertEquals(TSDataType.DATE, small.getValueType(0));
  }

  @Test
  public void testVariantArrayCopiesAreIndependent() {
    VariantArray source = new VariantArray(4);
    source.setInt(0, 1);
    VariantArray copy = source.copyPositions(new int[] {0}, 0, 1);
    copy.ensureCapacity(2);
    copy.setInt(1, 5);
    source.setInt(1, 6);
    Assert.assertEquals(5, copy.getInt(1));
    Assert.assertEquals(6, source.getInt(1));
    Assert.assertEquals(2, copy.getRowCount());
    Assert.assertEquals(2, source.getRowCount());

    VariantArray copy2 = source.copyPositions(new int[] {0}, 0, 1);
    copy2.setValue(0, new TsPrimitiveType.TsInt(99));
    Assert.assertEquals(1, source.getInt(0));
    Assert.assertEquals(99, copy2.getInt(0));
  }

  @Test
  public void testVariantColumnEncoderRegionRoundTrip() throws IOException {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 5);
    builder.writeInt(TSDataType.INT32, 1);
    builder.appendNull();
    builder.writeBinary(TSDataType.STRING, new Binary("a", StandardCharsets.UTF_8));
    builder.writeLong(TSDataType.TIMESTAMP, 1000L);
    builder.writeInt(TSDataType.DATE, 20260715);
    Column region = builder.build().getRegion(1, 3);
    VariantColumnEncoder encoder = new VariantColumnEncoder();
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    encoder.writeColumn(new DataOutputStream(bytes), region);
    Column restored =
        encoder.readColumn(ByteBuffer.wrap(bytes.toByteArray()), TSDataType.VARIANT, 3);
    Assert.assertTrue(restored.isNull(0));
    Assert.assertEquals(TSDataType.STRING, ((VariantColumn) restored).getType(1));
    Assert.assertEquals(new Binary("a", StandardCharsets.UTF_8), restored.getBinary(1));
    Assert.assertEquals(TSDataType.TIMESTAMP, ((VariantColumn) restored).getType(2));
    Assert.assertEquals(1000L, restored.getLong(2));
  }

  @Test
  public void testVariantTypeArraySerde() throws IOException {
    Type type = Type.fromTsDataType(TSDataType.VARIANT);
    Object values = type.createArray(3);
    type.addValue(0, new TsPrimitiveType.TsInt(7), values);
    type.addValue(1, null, values);
    type.addValue(
        2,
        new TsPrimitiveType.TsBinary(new Binary("x", StandardCharsets.UTF_8), TSDataType.STRING),
        values);

    int size = type.serializedSize(values, 3);
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    type.serializeArray(values, 3, new DataOutputStream(bytes));
    Assert.assertEquals(size, bytes.size());
    Object restoredStream =
        type.deserializeArray(
            new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())), 3);
    Assert.assertTrue(type.arrayEquals(values, restoredStream, 3));

    ByteBuffer buffer = ByteBuffer.allocate(size);
    type.serializeArray(values, 3, buffer);
    buffer.flip();
    Object restoredBuffer = type.deserializeArray(buffer, 3);
    Assert.assertTrue(type.arrayEquals(values, restoredBuffer, 3));
    TsPrimitiveType first = (TsPrimitiveType) type.getValue(restoredBuffer, 0);
    Assert.assertEquals(TSDataType.INT32, first.getDataType());
    Assert.assertEquals(7, first.getInt());
    Assert.assertNull(type.getValue(restoredBuffer, 1));
    TsPrimitiveType third = (TsPrimitiveType) type.getValue(restoredBuffer, 2);
    Assert.assertEquals(TSDataType.STRING, third.getDataType());
    Assert.assertEquals(new Binary("x", StandardCharsets.UTF_8), third.getBinary());
  }

  @Test
  public void testUpdateVariantColumn() {
    TsBlockBuilder builder = new TsBlockBuilder(Arrays.asList(TSDataType.VARIANT));
    VariantColumnBuilder valueBuilder = (VariantColumnBuilder) builder.getColumnBuilder(0);
    builder.getTimeColumnBuilder().writeLong(0L);
    valueBuilder.writeInt(TSDataType.INT32, 1);
    builder.declarePosition();
    builder.getTimeColumnBuilder().writeLong(1L);
    valueBuilder.writeBinary(TSDataType.TEXT, new Binary("a", StandardCharsets.UTF_8));
    builder.declarePosition();
    builder.getTimeColumnBuilder().writeLong(2L);
    valueBuilder.appendNull();
    builder.declarePosition();
    TsBlock block = builder.build();

    TsBlockBuilder nullSource = new TsBlockBuilder(Arrays.asList(TSDataType.VARIANT));
    nullSource.getTimeColumnBuilder().writeLong(10L);
    nullSource.getColumnBuilder(0).appendNull();
    nullSource.declarePosition();
    block.updateWithoutTimeColumn(0, nullSource.build(), 0);
    Assert.assertTrue(block.getColumn(0).isNull(0));

    TsBlockBuilder stringSource = new TsBlockBuilder(Arrays.asList(TSDataType.VARIANT));
    stringSource.getTimeColumnBuilder().writeLong(10L);
    ((VariantColumnBuilder) stringSource.getColumnBuilder(0))
        .writeBinary(TSDataType.STRING, new Binary("b", StandardCharsets.UTF_8));
    stringSource.declarePosition();
    block.updateWithoutTimeColumn(0, stringSource.build(), 0);
    VariantColumn blockColumn = (VariantColumn) block.getColumn(0);
    Assert.assertFalse(blockColumn.isNull(0));
    Assert.assertEquals(TSDataType.STRING, blockColumn.getType(0));
    Assert.assertEquals(new Binary("b", StandardCharsets.UTF_8), blockColumn.getBinary(0));
    Assert.assertTrue(blockColumn.isNull(2));
    Assert.assertEquals(TSDataType.TEXT, blockColumn.getType(1));
  }

  @Test
  public void testUpdateVariantColumnToNullWithoutNullMask() {
    TsBlockBuilder builder = new TsBlockBuilder(Arrays.asList(TSDataType.VARIANT));
    VariantColumnBuilder valueBuilder = (VariantColumnBuilder) builder.getColumnBuilder(0);
    builder.getTimeColumnBuilder().writeLong(0L);
    valueBuilder.writeInt(TSDataType.INT32, 1);
    builder.declarePosition();
    builder.getTimeColumnBuilder().writeLong(1L);
    valueBuilder.writeLong(TSDataType.INT64, 2L);
    builder.declarePosition();
    TsBlock block = builder.build();
    Assert.assertFalse(block.getColumn(0).mayHaveNull());

    TsBlockBuilder nullSource = new TsBlockBuilder(Arrays.asList(TSDataType.VARIANT));
    nullSource.getTimeColumnBuilder().writeLong(10L);
    nullSource.getColumnBuilder(0).appendNull();
    nullSource.declarePosition();
    block.updateWithoutTimeColumn(0, nullSource.build(), 0);

    Column column = block.getColumn(0);
    Assert.assertTrue(column.mayHaveNull());
    Assert.assertTrue(column.isNull(0));
    Assert.assertFalse(column.isNull(1));
    Assert.assertEquals(2L, column.getLong(1));
  }

  @Test
  public void testVariantArrayRejectedWriteKeepsRowCount() {
    VariantArray array = new VariantArray(4);
    TsPrimitiveType vector =
        new TsPrimitiveType.TsVector(new TsPrimitiveType[] {new TsPrimitiveType.TsInt(1)});
    Assert.assertThrows(IllegalArgumentException.class, () -> array.setValue(0, vector));
    Assert.assertEquals(0, array.getRowCount());
    array.setInt(0, 7);
    Assert.assertEquals(1, array.getRowCount());
    Assert.assertEquals(7, array.getInt(0));
    Assert.assertThrows(
        NullPointerException.class, () -> array.setBinary(1, null, TSDataType.TEXT));
    Assert.assertEquals(1, array.getRowCount());
  }

  @Test
  public void testDictionaryTsPrimitiveType() {
    Column dictionary = new LongColumn(3, Optional.empty(), new long[] {10L, 20L, 30L});
    // The logical input excludes 10 and repeats 30 beyond the dictionary's position count.
    Column column = DictionaryColumn.create(4, dictionary, new int[] {2, 1, 2, 2});
    long[] expected = {30L, 20L, 30L, 30L};
    for (int i = 0; i < expected.length; i++) {
      Assert.assertEquals(TSDataType.INT64, column.getTsPrimitiveType(i).getDataType());
      Assert.assertEquals(expected[i], column.getTsPrimitiveType(i).getLong());
    }
  }

  @Test
  public void testDictionaryTsPrimitiveTypeWithOffsets() {
    Column dictionary =
        new LongColumn(4, Optional.empty(), new long[] {-1L, 10L, 20L, 30L}).getRegion(1, 3);
    Column column = DictionaryColumn.create(4, dictionary, new int[] {0, 2, 1, 2}).getRegion(1, 3);
    // Both the dictionary values and the logical IDs have nonzero offsets.
    long[] expected = {30L, 20L, 30L};
    for (int i = 0; i < expected.length; i++) {
      Assert.assertEquals(expected[i], column.getTsPrimitiveType(i).getLong());
    }
  }

  @Test
  public void testConvertTo() {
    Column source =
        new IntColumn(
                4, Optional.of(new boolean[] {false, true, false, false}), new int[] {0, 1, 2, 3})
            .getRegion(1, 3);

    Column converted = source.convertTo(TSDataType.DOUBLE);
    Assert.assertEquals(TSDataType.DOUBLE, converted.getDataType());
    Assert.assertEquals(3, converted.getPositionCount());
    Assert.assertTrue(converted.isNull(0));
    Assert.assertEquals(2.0D, converted.getDouble(1), 0);
    Assert.assertEquals(3.0D, converted.getDouble(2), 0);

    Assert.assertSame(source, source.convertTo(TSDataType.INT32));
    Assert.assertThrows(ClassCastException.class, () -> source.convertTo(TSDataType.BOOLEAN));
    Assert.assertThrows(NullPointerException.class, () -> source.convertTo(null));
  }

  @Test
  public void testConvertToText() {
    Column dateColumn =
        new IntColumn(
            3,
            Optional.of(new boolean[] {false, true, false}),
            new int[] {20260714, 20260715, 20260716},
            TSDataType.DATE);

    Column converted = dateColumn.convertTo(TSDataType.TEXT);
    Assert.assertEquals(TSDataType.TEXT, converted.getDataType());
    Assert.assertEquals(new Binary("2026-07-14", StandardCharsets.UTF_8), converted.getBinary(0));
    Assert.assertTrue(converted.isNull(1));
    Assert.assertEquals(new Binary("2026-07-16", StandardCharsets.UTF_8), converted.getBinary(2));
  }

  @Test
  public void testConvertEncodedColumns() {
    Column dictionary =
        DictionaryColumn.create(
            3, new IntColumn(3, Optional.empty(), new int[] {1, 2, 3}), new int[] {2, 0, 2});
    Column convertedDictionary = dictionary.convertTo(TSDataType.DOUBLE);
    Assert.assertTrue(convertedDictionary instanceof DictionaryColumn);
    Assert.assertEquals(3.0D, convertedDictionary.getDouble(0), 0);
    Assert.assertEquals(1.0D, convertedDictionary.getDouble(1), 0);
    Assert.assertEquals(3.0D, convertedDictionary.getDouble(2), 0);

    Column runLengthEncoded =
        new RunLengthEncodedColumn(new FloatColumn(1, Optional.empty(), new float[] {1.25F}), 4);
    Column convertedRle = runLengthEncoded.convertTo(TSDataType.DOUBLE);
    Assert.assertTrue(convertedRle instanceof RunLengthEncodedColumn);
    Assert.assertEquals(4, convertedRle.getPositionCount());
    Assert.assertEquals(1.25D, convertedRle.getDouble(3), 0);

    Column nullColumn = new NullColumn(3).convertTo(TSDataType.DOUBLE);
    Assert.assertEquals(TSDataType.DOUBLE, nullColumn.getDataType());
    Assert.assertEquals(3, nullColumn.getPositionCount());
    Assert.assertTrue(nullColumn.isNull(0));
    Assert.assertTrue(nullColumn.isNull(2));
  }

  @Test
  public void testConvertToRejectsIncompatibleEmptyColumns() {
    Column emptyDictionary =
        DictionaryColumn.create(
                2, new IntColumn(2, Optional.empty(), new int[] {1, 2}), new int[] {0, 1})
            .getRegion(0, 0);
    Column emptyRle =
        new RunLengthEncodedColumn(
            new IntColumn(1, Optional.of(new boolean[] {true}), new int[1]), 0);

    Assert.assertThrows(
        ClassCastException.class,
        () -> new IntColumn(0, Optional.empty(), new int[0]).convertTo(TSDataType.BOOLEAN));
    Assert.assertThrows(
        ClassCastException.class,
        () ->
            new IntColumn(2, Optional.of(new boolean[] {true, true}), new int[2])
                .convertTo(TSDataType.BOOLEAN));
    Assert.assertThrows(
        ClassCastException.class, () -> emptyDictionary.convertTo(TSDataType.BOOLEAN));
    Assert.assertThrows(ClassCastException.class, () -> emptyRle.convertTo(TSDataType.BOOLEAN));
  }

  @Test
  public void testConvertToDoesNotReadBoxedValues() {
    Column booleanColumn =
        new BooleanColumn(1, Optional.empty(), new boolean[] {true}) {
          @Override
          public Object getObject(int position) {
            throw new AssertionError("convertTo must use primitive accessors");
          }
        };
    Column intColumn =
        new IntColumn(1, Optional.empty(), new int[] {1}) {
          @Override
          public Object getObject(int position) {
            throw new AssertionError("convertTo must use primitive accessors");
          }
        };
    Column longColumn =
        new LongColumn(1, Optional.empty(), new long[] {2L}) {
          @Override
          public Object getObject(int position) {
            throw new AssertionError("convertTo must use primitive accessors");
          }
        };
    Column floatColumn =
        new FloatColumn(1, Optional.empty(), new float[] {3.0F}) {
          @Override
          public Object getObject(int position) {
            throw new AssertionError("convertTo must use primitive accessors");
          }
        };
    Column doubleColumn =
        new DoubleColumn(1, Optional.empty(), new double[] {4.0D}) {
          @Override
          public Object getObject(int position) {
            throw new AssertionError("convertTo must use primitive accessors");
          }
        };
    Column binaryColumn =
        new BinaryColumn(
            1, Optional.empty(), new Binary[] {new Binary("5", StandardCharsets.UTF_8)}) {
          @Override
          public Object getObject(int position) {
            throw new AssertionError("convertTo must use primitive accessors");
          }
        };
    Column timeColumn =
        new TimeColumn(1, new long[] {6L}) {
          @Override
          public Object getObject(int position) {
            throw new AssertionError("convertTo must use primitive accessors");
          }
        };

    Assert.assertEquals(
        new Binary("true", StandardCharsets.UTF_8),
        booleanColumn.convertTo(TSDataType.TEXT).getBinary(0));
    Assert.assertEquals(1.0D, intColumn.convertTo(TSDataType.DOUBLE).getDouble(0), 0);
    Assert.assertEquals(2.0D, longColumn.convertTo(TSDataType.DOUBLE).getDouble(0), 0);
    Assert.assertEquals(3.0D, floatColumn.convertTo(TSDataType.DOUBLE).getDouble(0), 0);
    Assert.assertEquals(
        new Binary("4.0", StandardCharsets.UTF_8),
        doubleColumn.convertTo(TSDataType.TEXT).getBinary(0));
    Assert.assertEquals(
        new Binary("5", StandardCharsets.UTF_8),
        binaryColumn.convertTo(TSDataType.BLOB).getBinary(0));
    Assert.assertEquals(6.0D, timeColumn.convertTo(TSDataType.DOUBLE).getDouble(0), 0);
  }

  @Test
  public void testWriteTo() throws IOException {
    Binary binary = new Binary("test", StandardCharsets.UTF_8);
    Column intDictionary =
        DictionaryColumn.create(
            2, new IntColumn(3, Optional.empty(), new int[] {7, 8, 9}), new int[] {2, 0});
    Column binaryRle =
        new RunLengthEncodedColumn(new BinaryColumn(1, Optional.empty(), new Binary[] {binary}), 3);

    Object[][] testCases = {
      {new BooleanColumn(2, Optional.empty(), new boolean[] {false, true}).getRegion(1, 1), 0},
      {new IntColumn(2, Optional.empty(), new int[] {0, 42}).getRegion(1, 1), 0},
      {new LongColumn(2, Optional.empty(), new long[] {0L, 42L}).getRegion(1, 1), 0},
      {new FloatColumn(2, Optional.empty(), new float[] {0.0F, 1.25F}).getRegion(1, 1), 0},
      {new DoubleColumn(2, Optional.empty(), new double[] {0.0D, 2.5D}).getRegion(1, 1), 0},
      {
        new BinaryColumn(2, Optional.empty(), new Binary[] {Binary.EMPTY_VALUE, binary})
            .getRegion(1, 1),
        0
      },
      {new TimeColumn(2, new long[] {0L, 42L}).getRegion(1, 1), 0},
      {intDictionary, 0},
      {binaryRle, 2}
    };

    for (Object[] testCase : testCases) {
      Column column = (Column) testCase[0];
      int index = (int) testCase[1];
      ByteArrayOutputStream expectedOutput = new ByteArrayOutputStream();
      Type.fromTsDataType(column.getDataType())
          .serializeValue(column.getObject(index), new DataOutputStream(expectedOutput));
      byte[] expected = expectedOutput.toByteArray();

      ByteBuffer buffer = ByteBuffer.allocate(expected.length);
      column.writeTo(index, buffer);
      Assert.assertEquals(expected.length, buffer.position());
      Assert.assertArrayEquals(expected, Arrays.copyOf(buffer.array(), buffer.position()));

      ByteArrayOutputStream actualOutput = new ByteArrayOutputStream();
      column.writeTo(index, new DataOutputStream(actualOutput));
      Assert.assertArrayEquals(expected, actualOutput.toByteArray());
    }

    Column nullColumn = new NullColumn(1);
    ByteBuffer emptyBuffer = ByteBuffer.allocate(0);
    nullColumn.writeTo(0, emptyBuffer);
    ByteArrayOutputStream emptyOutput = new ByteArrayOutputStream();
    nullColumn.writeTo(0, new DataOutputStream(emptyOutput));
    Assert.assertEquals(0, emptyBuffer.position());
    Assert.assertEquals(0, emptyOutput.size());
  }

  @Test
  public void testArePositionsEqual() {
    IntColumnBuilder builder = new IntColumnBuilder(null, 5);
    builder.writeInt(1);
    builder.writeInt(1);
    builder.writeInt(2);
    builder.appendNull();
    builder.appendNull();
    Column column = builder.build();

    Assert.assertTrue(column.arePositionsEqual(0, 1));
    Assert.assertFalse(column.arePositionsEqual(0, 2));
    Assert.assertFalse(column.arePositionsEqual(0, 3));
    Assert.assertTrue(column.arePositionsEqual(3, 4));

    IntColumnBuilder thatBuilder = new IntColumnBuilder(null, 3);
    thatBuilder.writeInt(1);
    thatBuilder.writeInt(2);
    thatBuilder.appendNull();
    Column that = thatBuilder.build();
    Assert.assertTrue(column.arePositionsEqual(0, that, 0));
    Assert.assertFalse(column.arePositionsEqual(0, that, 1));
    Assert.assertFalse(column.arePositionsEqual(0, that, 2));
    Assert.assertTrue(column.arePositionsEqual(3, that, 2));

    Column dictionaryColumn = column.getPositions(new int[] {0, 2, 1}, 0, 3);
    Assert.assertTrue(dictionaryColumn.arePositionsEqual(0, 2));
    Assert.assertFalse(dictionaryColumn.arePositionsEqual(0, 1));
    Assert.assertTrue(dictionaryColumn.arePositionsEqual(0, that, 0));
    Assert.assertTrue(that.arePositionsEqual(0, dictionaryColumn, 2));

    Column runLengthEncodedColumn = new RunLengthEncodedColumn(column.getRegion(0, 1), 3);
    Assert.assertTrue(runLengthEncodedColumn.arePositionsEqual(0, 2));
    Assert.assertTrue(runLengthEncodedColumn.arePositionsEqual(0, that, 0));
    Assert.assertTrue(that.arePositionsEqual(0, runLengthEncodedColumn, 2));

    Column nanColumn = new DoubleColumn(1, Optional.empty(), new double[] {Double.NaN});
    Column nanRunLengthEncodedColumn = new RunLengthEncodedColumn(nanColumn, 2);
    Assert.assertFalse(nanRunLengthEncodedColumn.arePositionsEqual(0, 1));

    Column nullColumn = new NullColumn(2);
    Assert.assertTrue(nullColumn.arePositionsEqual(0, 1));
    Assert.assertTrue(nullColumn.arePositionsEqual(0, that, 2));
    Assert.assertFalse(nullColumn.arePositionsEqual(0, that, 0));
  }

  @Test
  public void timeColumnPrimitiveAccessorsTest() {
    long[] values = {10L, 20L, 30L, 40L};
    TimeColumn timeColumn = (TimeColumn) new TimeColumn(values.length, values).getRegion(1, 2);

    Assert.assertEquals(TSDataType.INT64, timeColumn.getDataType());
    Assert.assertEquals(20, timeColumn.getInt(0));
    Assert.assertEquals(20L, timeColumn.getLong(0));
    Assert.assertEquals(20.0D, timeColumn.getDouble(0), 0);
    Assert.assertEquals(20L, timeColumn.getObject(0));
    Assert.assertEquals(new Binary("20", StandardCharsets.UTF_8), timeColumn.getBinary(0));
    Assert.assertTrue(timeColumn.getTsPrimitiveType(0) instanceof TsPrimitiveType.TsLong);
    Assert.assertEquals(20L, timeColumn.getTsPrimitiveType(0).getLong());

    Assert.assertArrayEquals(values, timeColumn.getLongs());
    Assert.assertArrayEquals(new double[] {10.0D, 20.0D, 30.0D, 40.0D}, timeColumn.getDoubles(), 0);
    Assert.assertArrayEquals(
        new Binary[] {
          new Binary("10", StandardCharsets.UTF_8),
          new Binary("20", StandardCharsets.UTF_8),
          new Binary("30", StandardCharsets.UTF_8),
          new Binary("40", StandardCharsets.UTF_8)
        },
        timeColumn.getBinaries());
    Assert.assertFalse(timeColumn.mayHaveNull());
    Assert.assertFalse(timeColumn.isNull(0));
  }

  @Test
  public void timeColumnSetPositionCountTest() {
    TimeColumn timeColumn = new TimeColumn(4);
    Assert.assertEquals(0, timeColumn.getPositionCount());
    timeColumn.setPositionCount(2);
    Assert.assertEquals(2, timeColumn.getPositionCount());
  }

  @Test
  public void timeColumnSubColumnTest() {
    TimeColumnBuilder columnBuilder = new TimeColumnBuilder(null, 10);
    for (int i = 0; i < 10; i++) {
      columnBuilder.writeLong(i);
    }
    TimeColumn timeColumn1 = (TimeColumn) columnBuilder.build();
    timeColumn1 = (TimeColumn) timeColumn1.subColumn(5);
    Assert.assertEquals(5, timeColumn1.getPositionCount());
    Assert.assertEquals(5, timeColumn1.getLong(0));
    Assert.assertEquals(9, timeColumn1.getLong(4));

    TimeColumn timeColumn2 = (TimeColumn) timeColumn1.subColumn(3);
    Assert.assertEquals(2, timeColumn2.getPositionCount());
    Assert.assertEquals(8, timeColumn2.getLong(0));
    Assert.assertEquals(9, timeColumn2.getLong(1));

    Assert.assertSame(timeColumn1.getLongs(), timeColumn2.getLongs());
  }

  @Test
  public void timeColumnSubColumnCopyTest() {
    TimeColumnBuilder columnBuilder = new TimeColumnBuilder(null, 10);
    for (int i = 0; i < 10; i++) {
      columnBuilder.writeLong(i);
    }
    TimeColumn timeColumn1 = (TimeColumn) columnBuilder.build();
    timeColumn1 = (TimeColumn) timeColumn1.subColumnCopy(5);
    Assert.assertEquals(5, timeColumn1.getPositionCount());
    Assert.assertEquals(5, timeColumn1.getLong(0));
    Assert.assertEquals(9, timeColumn1.getLong(4));

    TimeColumn timeColumn2 = (TimeColumn) timeColumn1.subColumnCopy(3);
    Assert.assertEquals(2, timeColumn2.getPositionCount());
    Assert.assertEquals(8, timeColumn2.getLong(0));
    Assert.assertEquals(9, timeColumn2.getLong(1));

    Assert.assertNotSame(timeColumn1.getLongs(), timeColumn2.getLongs());
  }

  @Test
  public void timeColumnFilterPositionsTest() {
    ColumnBuilder columnBuilder = new TimeColumnBuilder(null, 10);
    for (int i = 0; i < 10; i++) {
      columnBuilder.writeLong(i);
    }
    Column originalColumn = columnBuilder.build();

    int[] selectedPositions = new int[] {1, 3, 5};
    Column columnByGetPositions = originalColumn.getPositions(selectedPositions, 1, 2);
    Assert.assertTrue(columnByGetPositions instanceof DictionaryColumn);
    Assert.assertEquals(2, columnByGetPositions.getPositionCount());
    Assert.assertEquals(3, columnByGetPositions.getLong(0));
    Assert.assertEquals(5, columnByGetPositions.getLong(1));

    Column columnByCopyPositions = originalColumn.copyPositions(selectedPositions, 1, 2);
    Assert.assertEquals(2, columnByCopyPositions.getPositionCount());
    Assert.assertEquals(3, columnByCopyPositions.getLong(0));
    Assert.assertEquals(5, columnByCopyPositions.getLong(1));
  }

  @Test
  public void binaryColumnSubColumnTest() {
    BinaryColumnBuilder columnBuilder = new BinaryColumnBuilder(null, 10);
    for (int i = 0; i < 10; i++) {
      columnBuilder.writeBinary(BytesUtils.valueOf(String.valueOf(i)));
    }
    BinaryColumn binaryColumn1 = (BinaryColumn) columnBuilder.build();
    binaryColumn1 = (BinaryColumn) binaryColumn1.subColumn(5);
    Assert.assertEquals(5, binaryColumn1.getPositionCount());
    Assert.assertEquals("5", binaryColumn1.getBinary(0).toString());
    Assert.assertEquals("9", binaryColumn1.getBinary(4).toString());

    BinaryColumn binaryColumn2 = (BinaryColumn) binaryColumn1.subColumn(3);
    Assert.assertEquals(2, binaryColumn2.getPositionCount());
    Assert.assertEquals("8", binaryColumn2.getBinary(0).toString());
    Assert.assertEquals("9", binaryColumn2.getBinary(1).toString());

    Assert.assertSame(binaryColumn1.getBinaries(), binaryColumn2.getBinaries());
  }

  @Test
  public void binaryColumnSubColumnCopyTest() {
    BinaryColumnBuilder columnBuilder = new BinaryColumnBuilder(null, 10);
    for (int i = 0; i < 10; i++) {
      columnBuilder.writeBinary(BytesUtils.valueOf(String.valueOf(i)));
    }
    BinaryColumn binaryColumn1 = (BinaryColumn) columnBuilder.build();
    binaryColumn1 = (BinaryColumn) binaryColumn1.subColumnCopy(5);
    Assert.assertEquals(5, binaryColumn1.getPositionCount());
    Assert.assertEquals("5", binaryColumn1.getBinary(0).toString());
    Assert.assertEquals("9", binaryColumn1.getBinary(4).toString());

    BinaryColumn binaryColumn2 = (BinaryColumn) binaryColumn1.subColumnCopy(3);
    Assert.assertEquals(2, binaryColumn2.getPositionCount());
    Assert.assertEquals("8", binaryColumn2.getBinary(0).toString());
    Assert.assertEquals("9", binaryColumn2.getBinary(1).toString());

    Assert.assertNotSame(binaryColumn1.getBinaries(), binaryColumn2.getBinaries());
  }

  @Test
  public void binaryColumnFilterPositionsTest() {
    ColumnBuilder columnBuilder = new BinaryColumnBuilder(null, 10);
    for (int i = 0; i < 10; i++) {
      columnBuilder.writeBinary(BytesUtils.valueOf(String.valueOf(i)));
    }
    Column originalColumn = columnBuilder.build();

    int[] selectedPositions = new int[] {1, 3, 5};
    Column columnByGetPositions = originalColumn.getPositions(selectedPositions, 1, 2);
    Assert.assertTrue(columnByGetPositions instanceof DictionaryColumn);
    Assert.assertEquals(2, columnByGetPositions.getPositionCount());
    Assert.assertEquals("3", columnByGetPositions.getBinary(0).toString());
    Assert.assertEquals("5", columnByGetPositions.getBinary(1).toString());

    Column columnByCopyPositions = originalColumn.copyPositions(selectedPositions, 1, 2);
    Assert.assertEquals(2, columnByCopyPositions.getPositionCount());
    Assert.assertEquals("3", columnByCopyPositions.getBinary(0).toString());
    Assert.assertEquals("5", columnByCopyPositions.getBinary(1).toString());
  }

  @Test
  public void binaryColumnSizeIgnoresUnusedCapacityTest() {
    Binary value = new Binary(new byte[1024]);
    // the builder allocates 8 slots for the two positions
    BinaryColumnBuilder columnBuilder = new BinaryColumnBuilder(null, 8);
    columnBuilder.appendNull();
    columnBuilder.writeBinary(value);
    Column overAllocatedColumn = columnBuilder.build();
    Assert.assertEquals(8, overAllocatedColumn.getBinaries().length);

    Column compactColumn =
        new BinaryColumn(2, Optional.of(new boolean[] {true, false}), new Binary[] {null, value});
    Assert.assertEquals(compactColumn.getSizeInBytes(), overAllocatedColumn.getSizeInBytes());
    Assert.assertTrue(overAllocatedColumn.getSizeInBytes() >= 1024);
    Assert.assertEquals(
        compactColumn.getRegion(1, 1).getSizeInBytes(),
        overAllocatedColumn.getRegion(1, 1).getSizeInBytes());
  }

  @Test
  public void binaryColumnSizeOfRegionTest() {
    Binary largeValue = new Binary(new byte[4096]);
    Binary smallValue = new Binary(new byte[16]);
    Binary[] values = new Binary[8];
    Arrays.fill(values, smallValue);
    values[2] = largeValue;
    Column column = new BinaryColumn(8, Optional.empty(), values);
    long smallBytes = smallValue.ramBytesUsed();
    long largeBytes = largeValue.ramBytesUsed();
    long threeRows = new BinaryColumn(3, Optional.empty(), new Binary[3]).getSizeInBytes();

    // A directly constructed range measures its own values during the retained-size scan.
    Column direct = new BinaryColumn(2, 3, null, values);
    Assert.assertEquals(threeRows + largeBytes + 2 * smallBytes, direct.getSizeInBytes());
    Assert.assertEquals(column.getRegionCopy(2, 3).getSizeInBytes(), direct.getSizeInBytes());
    long retainedArrays = new BinaryColumn(2, 3, null, new Binary[8]).getRetainedSizeInBytes();
    Assert.assertEquals(
        retainedArrays + largeBytes + 7 * smallBytes, direct.getRetainedSizeInBytes());

    // A shared view of the same positions takes three eighths of its parent's value bytes.
    Column region = column.getRegion(2, 3);
    long estimate = threeRows + (largeBytes + 7 * smallBytes) * 3 / 8;
    Assert.assertSame(values, region.getBinaries());
    Assert.assertEquals(column.getRetainedSizeInBytes(), region.getRetainedSizeInBytes());
    Assert.assertEquals(estimate, region.getSizeInBytes());
    Assert.assertEquals(estimate, column.getRegion(1, 4).subColumn(1).getSizeInBytes());
    Assert.assertEquals(estimate, column.subColumn(5).getSizeInBytes());

    long oneRow = new BinaryColumn(1, Optional.empty(), new Binary[1]).getSizeInBytes();
    Assert.assertEquals(
        oneRow + (largeBytes + 2 * smallBytes) / 3, direct.subColumn(2).getSizeInBytes());
    long zeroRows = new BinaryColumn(0).getSizeInBytes();
    Assert.assertEquals(zeroRows, direct.subColumn(3).getSizeInBytes());
    Assert.assertEquals(zeroRows, column.getRegion(0, 0).getSizeInBytes());
    Assert.assertEquals(zeroRows, column.subColumn(8).getSizeInBytes());

    Assert.assertThrows(IllegalArgumentException.class, () -> column.subColumn(-1));
    Assert.assertThrows(IllegalArgumentException.class, () -> direct.subColumn(-1));
    Assert.assertThrows(IllegalArgumentException.class, () -> column.subColumn(9));
  }

  @Test
  public void binaryColumnSizeReadsEachValueOnceTest() {
    Binary value = Mockito.mock(Binary.class);
    // The sum fits in a long, but multiplying it by the region length would overflow.
    long bytes = Long.MAX_VALUE / 10;
    Mockito.when(value.ramBytesUsed()).thenReturn(bytes);
    Binary[] values = new Binary[8];
    Arrays.fill(values, value);
    Column column = new BinaryColumn(8, Optional.empty(), values);
    long threeRows = new BinaryColumn(3, Optional.empty(), new Binary[3]).getSizeInBytes();

    Assert.assertEquals(column.getRetainedSizeInBytes(), column.getSizeInBytes());
    Assert.assertEquals(threeRows + 3 * bytes, column.getRegion(2, 3).getSizeInBytes());
    Assert.assertEquals(threeRows + 3 * bytes, column.subColumn(5).getSizeInBytes());
    Mockito.verify(value, Mockito.times(values.length)).ramBytesUsed();
  }

  @Test
  public void binaryColumnSizeAfterSetPositionCountTest() {
    Binary large = new Binary(new byte[4096]);
    Binary small = new Binary(new byte[16]);
    long compactLargeSize =
        new BinaryColumn(1, Optional.empty(), new Binary[] {large}).getSizeInBytes();
    long compactSmallSize =
        new BinaryColumn(1, Optional.empty(), new Binary[] {small}).getSizeInBytes();
    long compactNullSize =
        new BinaryColumn(1, Optional.empty(), new Binary[] {null}).getSizeInBytes();
    long emptySize = new BinaryColumn(0).getSizeInBytes();

    // Shrinking unequal values measures [arrayOffset, arrayOffset + count) and is idempotent.
    Column unequal = new BinaryColumn(2, Optional.empty(), new Binary[] {large, small});
    unequal.setPositionCount(1);
    Assert.assertEquals(compactLargeSize, unequal.getSizeInBytes());
    unequal.setPositionCount(1);
    Assert.assertEquals(compactLargeSize, unequal.getSizeInBytes());

    // Shrinking {null, large} to 1 measures only the null slot.
    Column leadingNull = new BinaryColumn(2, Optional.empty(), new Binary[] {null, large});
    leadingNull.setPositionCount(1);
    Assert.assertEquals(compactNullSize, leadingNull.getSizeInBytes());
    leadingNull.setPositionCount(1);
    Assert.assertEquals(compactNullSize, leadingNull.getSizeInBytes());

    // Overwriting slot 0 in place and shrinking in one step measures the new value.
    Column overwriteAndShrink = new BinaryColumn(2, Optional.empty(), new Binary[] {small, small});
    overwriteAndShrink.getBinaries()[0] = large;
    overwriteAndShrink.setPositionCount(1);
    Assert.assertEquals(compactLargeSize, overwriteAndShrink.getSizeInBytes());

    // Shrinking to 0 resets measured state so the next incremental refill works accurately.
    overwriteAndShrink.setPositionCount(0);
    Assert.assertEquals(emptySize, overwriteAndShrink.getSizeInBytes());
    overwriteAndShrink.getBinaries()[0] = small;
    overwriteAndShrink.setPositionCount(1);
    Assert.assertEquals(compactSmallSize, overwriteAndShrink.getSizeInBytes());

    // Expanding an estimated shared view remeasures its logical range.
    Column full = new BinaryColumn(3, Optional.empty(), new Binary[] {large, small, large});
    Column view = full.getRegion(1, 1);
    view.setPositionCount(2);
    Assert.assertEquals(
        new BinaryColumn(2, Optional.empty(), new Binary[] {small, large}).getSizeInBytes(),
        view.getSizeInBytes());

    // Bounds checks: count < 0 and count > capacity - arrayOffset.
    Assert.assertThrows(IndexOutOfBoundsException.class, () -> unequal.setPositionCount(-1));
    Assert.assertThrows(IndexOutOfBoundsException.class, () -> unequal.setPositionCount(3));
    Assert.assertThrows(IndexOutOfBoundsException.class, () -> view.setPositionCount(3));
    Column shorterNullMask = new BinaryColumn(1, 1, new boolean[2], new Binary[4]);
    Assert.assertThrows(IndexOutOfBoundsException.class, () -> shorterNullMask.setPositionCount(2));
  }

  @Test
  public void binaryColumnSizeIgnoresNullFlaggedValuesTest() {
    Binary large = new Binary(new byte[4096]);
    Binary small = new Binary(new byte[16]);
    long twoRowsNoValues =
        new BinaryColumn(2, Optional.empty(), new Binary[] {null, null}).getSizeInBytes();
    long twoRowsWithSmall =
        new BinaryColumn(2, Optional.empty(), new Binary[] {null, small}).getSizeInBytes();

    // Constructor excludes valueIsNull[i] == true from getSizeInBytes but keeps it in retainedSize.
    Column constructed =
        new BinaryColumn(2, Optional.of(new boolean[] {true, false}), new Binary[] {large, small});
    Assert.assertEquals(twoRowsWithSmall, constructed.getSizeInBytes());
    Assert.assertEquals(
        new BinaryColumn(2, Optional.empty(), new Binary[] {large, small}).getRetainedSizeInBytes(),
        constructed.getRetainedSizeInBytes());

    // Directly constructed range with arrayOffset > 0 skips null-flagged entries in one pass.
    Binary mockedNullValue = Mockito.mock(Binary.class);
    Mockito.when(mockedNullValue.ramBytesUsed()).thenReturn(2048L);
    Binary mockedLiveValue = Mockito.mock(Binary.class);
    Mockito.when(mockedLiveValue.ramBytesUsed()).thenReturn(64L);
    Column offsetConstructed =
        new BinaryColumn(
            1,
            2,
            new boolean[] {false, true, false, false},
            new Binary[] {small, mockedNullValue, mockedLiveValue, large});
    Assert.assertEquals(twoRowsNoValues + 64L, offsetConstructed.getSizeInBytes());
    long retainedBase =
        new BinaryColumn(1, 2, new boolean[4], new Binary[4]).getRetainedSizeInBytes();
    Assert.assertEquals(
        retainedBase + small.ramBytesUsed() + 2048L + 64L + large.ramBytesUsed(),
        offsetConstructed.getRetainedSizeInBytes());
    Mockito.verify(mockedNullValue, Mockito.times(1)).ramBytesUsed();
    Mockito.verify(mockedLiveValue, Mockito.times(1)).ramBytesUsed();

    // setNull() on already-published positions updates measuredValueSizeInBytes idempotently.
    Column published = new BinaryColumn(2, Optional.empty(), new Binary[] {large, small});
    published.setNull(0, 1);
    Assert.assertEquals(twoRowsWithSmall, published.getSizeInBytes());
    published.setNull(0, 1);
    Assert.assertEquals(twoRowsWithSmall, published.getSizeInBytes());
    published.setNull(0, 2);
    Assert.assertEquals(twoRowsNoValues, published.getSizeInBytes());

    // setNull() on an estimated shared view remeasures its logical range.
    Column view =
        new BinaryColumn(3, Optional.empty(), new Binary[] {small, large, small}).getRegion(1, 2);
    view.setNull(1, 2);
    Assert.assertEquals(twoRowsWithSmall, view.getSizeInBytes());

    // setNull() on unpublished positions leaves current size intact and is respected on publish.
    Column reusable = new BinaryColumn(2);
    reusable.getBinaries()[0] = large;
    reusable.setPositionCount(1);
    long oneRowWithLarge = reusable.getSizeInBytes();
    reusable.getBinaries()[1] = large;
    reusable.setNull(1, 2);
    Assert.assertEquals(oneRowWithLarge, reusable.getSizeInBytes());
    reusable.setPositionCount(2);
    Assert.assertEquals(twoRowsNoValues + large.ramBytesUsed(), reusable.getSizeInBytes());

    // Invalid setNull() ranges throw without corrupting measured size.
    Column intact = new BinaryColumn(2, Optional.empty(), new Binary[] {large, small});
    long intactSize = intact.getSizeInBytes();
    Assert.assertThrows(IllegalArgumentException.class, () -> intact.setNull(2, 1));
    Assert.assertThrows(ArrayIndexOutOfBoundsException.class, () -> intact.setNull(-1, 1));
    Assert.assertThrows(ArrayIndexOutOfBoundsException.class, () -> intact.setNull(0, 3));
    Assert.assertEquals(intactSize, intact.getSizeInBytes());
  }

  @Test
  public void binaryColumnSizeAfterInPlaceWritesTest() {
    Binary small = new Binary(new byte[16]);
    Binary large = new Binary(new byte[4096]);
    Column column = new BinaryColumn(2);
    long emptySize = column.getSizeInBytes();
    column.getBinaries()[0] = small;
    column.setPositionCount(1);
    Assert.assertEquals(
        new BinaryColumn(1, Optional.empty(), new Binary[] {small}).getSizeInBytes(),
        column.getSizeInBytes());
    column.getBinaries()[1] = large;
    column.setPositionCount(2);
    long fullSize =
        new BinaryColumn(2, Optional.empty(), new Binary[] {small, large}).getSizeInBytes();
    Assert.assertEquals(fullSize, column.getSizeInBytes());

    column.setPositionCount(1);
    Assert.assertEquals(
        new BinaryColumn(1, Optional.empty(), new Binary[] {small}).getSizeInBytes(),
        column.getSizeInBytes());
    column.setPositionCount(2);
    Assert.assertEquals(fullSize, column.getSizeInBytes());
    column.getBinaries()[0] = large;
    column.setPositionCount(2);
    Assert.assertEquals(
        fullSize - small.ramBytesUsed() + large.ramBytesUsed(), column.getSizeInBytes());
    column.reset();
    Assert.assertEquals(emptySize, column.getSizeInBytes());
  }

  @Test
  public void booleanColumnSubColumnTest() {
    BooleanColumnBuilder columnBuilder = new BooleanColumnBuilder(null, 10);
    // 0: true, 1: false
    for (int i = 0; i < 10; i++) {
      columnBuilder.writeBoolean(i % 2 == 0);
    }
    BooleanColumn booleanColumn1 = (BooleanColumn) columnBuilder.build();
    booleanColumn1 = (BooleanColumn) booleanColumn1.subColumn(5);
    Assert.assertEquals(5, booleanColumn1.getPositionCount());
    Assert.assertFalse(booleanColumn1.getBoolean(0));
    Assert.assertFalse(booleanColumn1.getBoolean(4));

    BooleanColumn booleanColumn2 = (BooleanColumn) booleanColumn1.subColumn(3);
    Assert.assertEquals(2, booleanColumn2.getPositionCount());
    Assert.assertTrue(booleanColumn2.getBoolean(0));
    Assert.assertFalse(booleanColumn2.getBoolean(1));

    Assert.assertSame(booleanColumn1.getBooleans(), booleanColumn2.getBooleans());
  }

  @Test
  public void booleanColumnSubColumnCopyTest() {
    BooleanColumnBuilder columnBuilder = new BooleanColumnBuilder(null, 10);
    // 0: true, 1: false
    for (int i = 0; i < 10; i++) {
      columnBuilder.writeBoolean(i % 2 == 0);
    }
    BooleanColumn booleanColumn1 = (BooleanColumn) columnBuilder.build();
    booleanColumn1 = (BooleanColumn) booleanColumn1.subColumnCopy(5);
    Assert.assertEquals(5, booleanColumn1.getPositionCount());
    Assert.assertFalse(booleanColumn1.getBoolean(0));
    Assert.assertFalse(booleanColumn1.getBoolean(4));

    BooleanColumn booleanColumn2 = (BooleanColumn) booleanColumn1.subColumnCopy(3);
    Assert.assertEquals(2, booleanColumn2.getPositionCount());
    Assert.assertTrue(booleanColumn2.getBoolean(0));
    Assert.assertFalse(booleanColumn2.getBoolean(1));

    Assert.assertNotSame(booleanColumn1.getBooleans(), booleanColumn2.getBooleans());
  }

  @Test
  public void booleanColumnFilterPositionsTest() {
    ColumnBuilder columnBuilder = new BooleanColumnBuilder(null, 10);
    for (int i = 0; i < 10; i++) {
      columnBuilder.writeBoolean(i % 2 == 0);
    }
    Column originalColumn = columnBuilder.build();

    int[] selectedPositions = new int[] {1, 3, 6};
    Column columnByGetPositions = originalColumn.getPositions(selectedPositions, 1, 2);
    Assert.assertTrue(columnByGetPositions instanceof DictionaryColumn);
    Assert.assertEquals(2, columnByGetPositions.getPositionCount());
    Assert.assertFalse(columnByGetPositions.getBoolean(0));
    Assert.assertEquals(
        new Binary("false", StandardCharsets.UTF_8), columnByGetPositions.getBinary(0));
    Assert.assertTrue(columnByGetPositions.getBoolean(1));
    Assert.assertEquals(
        new Binary("true", StandardCharsets.UTF_8), columnByGetPositions.getBinary(1));

    Column columnByCopyPositions = originalColumn.copyPositions(selectedPositions, 1, 2);
    Assert.assertEquals(2, columnByCopyPositions.getPositionCount());
    Assert.assertFalse(columnByCopyPositions.getBoolean(0));
    Assert.assertTrue(columnByCopyPositions.getBoolean(1));
  }

  @Test
  public void doubleColumnSubColumnTest() {
    DoubleColumnBuilder columnBuilder = new DoubleColumnBuilder(null, 10);
    for (int i = 0; i < 10; i++) {
      columnBuilder.writeDouble(i);
    }
    DoubleColumn doubleColumn1 = (DoubleColumn) columnBuilder.build();
    doubleColumn1 = (DoubleColumn) doubleColumn1.subColumn(5);
    Assert.assertEquals(5, doubleColumn1.getPositionCount());
    Assert.assertEquals(5.0, doubleColumn1.getDouble(0), 0.001);
    Assert.assertEquals(new Binary("5.0", StandardCharsets.UTF_8), doubleColumn1.getBinary(0));
    Assert.assertEquals(9.0, doubleColumn1.getDouble(4), 0.001);
    Assert.assertEquals(new Binary("9.0", StandardCharsets.UTF_8), doubleColumn1.getBinary(4));

    DoubleColumn doubleColumn2 = (DoubleColumn) doubleColumn1.subColumn(3);
    Assert.assertEquals(2, doubleColumn2.getPositionCount());
    Assert.assertEquals(8.0, doubleColumn2.getDouble(0), 0.001);
    Assert.assertEquals(9.0, doubleColumn2.getDouble(1), 0.001);

    Assert.assertSame(doubleColumn1.getDoubles(), doubleColumn2.getDoubles());
  }

  @Test
  public void doubleColumnSubColumnCopyTest() {
    DoubleColumnBuilder columnBuilder = new DoubleColumnBuilder(null, 10);
    for (int i = 0; i < 10; i++) {
      columnBuilder.writeDouble(i);
    }
    DoubleColumn doubleColumn1 = (DoubleColumn) columnBuilder.build();
    doubleColumn1 = (DoubleColumn) doubleColumn1.subColumnCopy(5);
    Assert.assertEquals(5, doubleColumn1.getPositionCount());
    Assert.assertEquals(5.0, doubleColumn1.getDouble(0), 0.001);
    Assert.assertEquals(9.0, doubleColumn1.getDouble(4), 0.001);

    DoubleColumn doubleColumn2 = (DoubleColumn) doubleColumn1.subColumnCopy(3);
    Assert.assertEquals(2, doubleColumn2.getPositionCount());
    Assert.assertEquals(8.0, doubleColumn2.getDouble(0), 0.001);
    Assert.assertEquals(9.0, doubleColumn2.getDouble(1), 0.001);

    Assert.assertNotSame(doubleColumn1.getDoubles(), doubleColumn2.getDoubles());
  }

  @Test
  public void doubleColumnFilterPositionsTest() {
    ColumnBuilder columnBuilder = new DoubleColumnBuilder(null, 10);
    for (int i = 0; i < 10; i++) {
      columnBuilder.writeDouble(i);
    }
    Column originalColumn = columnBuilder.build();

    int[] selectedPositions = new int[] {1, 3, 5};
    Column columnByGetPositions = originalColumn.getPositions(selectedPositions, 1, 2);
    Assert.assertTrue(columnByGetPositions instanceof DictionaryColumn);
    Assert.assertEquals(2, columnByGetPositions.getPositionCount());
    Assert.assertEquals(3, columnByGetPositions.getDouble(0), 0.01);
    Assert.assertEquals(5, columnByGetPositions.getDouble(1), 0.01);

    Column columnByCopyPositions = originalColumn.copyPositions(selectedPositions, 1, 2);
    Assert.assertEquals(2, columnByCopyPositions.getPositionCount());
    Assert.assertEquals(3, columnByCopyPositions.getDouble(0), 0.01);
    Assert.assertEquals(5, columnByCopyPositions.getDouble(1), 0.01);
  }

  @Test
  public void floatColumnSubColumnTest() {
    FloatColumnBuilder columnBuilder = new FloatColumnBuilder(null, 10);
    for (int i = 0; i < 10; i++) {
      columnBuilder.writeFloat(i);
    }
    FloatColumn floatColumn1 = (FloatColumn) columnBuilder.build();
    floatColumn1 = (FloatColumn) floatColumn1.subColumn(5);
    Assert.assertEquals(5, floatColumn1.getPositionCount());
    Assert.assertEquals(5.0, floatColumn1.getFloat(0), 0.001);
    Assert.assertEquals(new Binary("5.0", StandardCharsets.UTF_8), floatColumn1.getBinary(0));
    Assert.assertEquals(9.0, floatColumn1.getFloat(4), 0.001);
    Assert.assertEquals(new Binary("9.0", StandardCharsets.UTF_8), floatColumn1.getBinary(4));

    FloatColumn floatColumn2 = (FloatColumn) floatColumn1.subColumn(3);
    Assert.assertEquals(2, floatColumn2.getPositionCount());
    Assert.assertEquals(8.0, floatColumn2.getFloat(0), 0.001);
    Assert.assertEquals(9.0, floatColumn2.getFloat(1), 0.001);

    Assert.assertSame(floatColumn1.getFloats(), floatColumn2.getFloats());
  }

  @Test
  public void floatColumnSubColumnCopyTest() {
    FloatColumnBuilder columnBuilder = new FloatColumnBuilder(null, 10);
    for (int i = 0; i < 10; i++) {
      columnBuilder.writeFloat(i);
    }
    FloatColumn floatColumn1 = (FloatColumn) columnBuilder.build();
    floatColumn1 = (FloatColumn) floatColumn1.subColumnCopy(5);
    Assert.assertEquals(5, floatColumn1.getPositionCount());
    Assert.assertEquals(5.0, floatColumn1.getFloat(0), 0.001);
    Assert.assertEquals(9.0, floatColumn1.getFloat(4), 0.001);

    FloatColumn floatColumn2 = (FloatColumn) floatColumn1.subColumnCopy(3);
    Assert.assertEquals(2, floatColumn2.getPositionCount());
    Assert.assertEquals(8.0, floatColumn2.getFloat(0), 0.001);
    Assert.assertEquals(9.0, floatColumn2.getFloat(1), 0.001);

    Assert.assertNotSame(floatColumn1.getFloats(), floatColumn2.getFloats());
  }

  @Test
  public void floatColumnFilterPositionsTest() {
    ColumnBuilder columnBuilder = new FloatColumnBuilder(null, 10);
    for (int i = 0; i < 10; i++) {
      columnBuilder.writeFloat(i);
    }
    Column originalColumn = columnBuilder.build();

    int[] selectedPositions = new int[] {1, 3, 5};
    Column columnByGetPositions = originalColumn.getPositions(selectedPositions, 1, 2);
    Assert.assertTrue(columnByGetPositions instanceof DictionaryColumn);
    Assert.assertEquals(2, columnByGetPositions.getPositionCount());
    Assert.assertEquals(3, columnByGetPositions.getFloat(0), 0.01);
    Assert.assertEquals(5, columnByGetPositions.getFloat(1), 0.01);

    Column columnByCopyPositions = originalColumn.copyPositions(selectedPositions, 1, 2);
    Assert.assertNotSame(originalColumn.getFloats(), columnByCopyPositions.getFloats());
    Assert.assertEquals(2, columnByCopyPositions.getPositionCount());
    Assert.assertEquals(3, columnByCopyPositions.getFloat(0), 0.01);
    Assert.assertEquals(5, columnByCopyPositions.getFloat(1), 0.01);
  }

  @Test
  public void intColumnSubColumnTest() {
    IntColumnBuilder columnBuilder = new IntColumnBuilder(null, 10);
    for (int i = 0; i < 10; i++) {
      columnBuilder.writeInt(i);
    }
    IntColumn intColumn1 = (IntColumn) columnBuilder.build();
    intColumn1 = (IntColumn) intColumn1.subColumn(5);
    Assert.assertEquals(5, intColumn1.getPositionCount());
    Assert.assertEquals(5, intColumn1.getInt(0));
    Assert.assertEquals(9, intColumn1.getInt(4));

    IntColumn intColumn2 = (IntColumn) intColumn1.subColumn(3);
    Assert.assertEquals(2, intColumn2.getPositionCount());
    Assert.assertEquals(8, intColumn2.getInt(0));
    Assert.assertEquals(9, intColumn2.getInt(1));

    Assert.assertSame(intColumn1.getInts(), intColumn2.getInts());
  }

  @Test
  public void intColumnSubColumnCopyTest() {
    IntColumnBuilder columnBuilder = new IntColumnBuilder(null, 10);
    for (int i = 0; i < 10; i++) {
      columnBuilder.writeInt(i);
    }
    IntColumn intColumn1 = (IntColumn) columnBuilder.build();
    intColumn1 = (IntColumn) intColumn1.subColumnCopy(5);
    Assert.assertEquals(5, intColumn1.getPositionCount());
    Assert.assertEquals(5, intColumn1.getInt(0));
    Assert.assertEquals(9, intColumn1.getInt(4));

    IntColumn intColumn2 = (IntColumn) intColumn1.subColumnCopy(3);
    Assert.assertEquals(2, intColumn2.getPositionCount());
    Assert.assertEquals(8, intColumn2.getInt(0));
    Assert.assertEquals(9, intColumn2.getInt(1));

    Assert.assertNotSame(intColumn1.getInts(), intColumn2.getInts());
  }

  @Test
  public void intColumnFilterPositionsTest() {
    ColumnBuilder columnBuilder = new IntColumnBuilder(null, 10);
    for (int i = 0; i < 10; i++) {
      columnBuilder.writeInt(i);
    }
    Column originalColumn = columnBuilder.build();

    int[] selectedPositions = new int[] {1, 3, 5};
    Column columnByGetPositions = originalColumn.getPositions(selectedPositions, 1, 2);
    Assert.assertTrue(columnByGetPositions instanceof DictionaryColumn);
    Assert.assertEquals(2, columnByGetPositions.getPositionCount());
    Assert.assertEquals(3, columnByGetPositions.getInt(0));
    Assert.assertEquals(5, columnByGetPositions.getInt(1));

    Column columnByCopyPositions = originalColumn.copyPositions(selectedPositions, 1, 2);
    Assert.assertEquals(2, columnByCopyPositions.getPositionCount());
    Assert.assertEquals(3, columnByCopyPositions.getInt(0));
    Assert.assertEquals(5, columnByCopyPositions.getInt(1));
    Assert.assertEquals(
        new Binary("3", StandardCharsets.UTF_8), columnByCopyPositions.getBinary(0));
    Assert.assertEquals(
        new Binary("5", StandardCharsets.UTF_8), columnByCopyPositions.getBinary(1));
  }

  @Test
  public void longColumnSubColumnTest() {
    LongColumnBuilder columnBuilder = new LongColumnBuilder(null, 10);
    for (int i = 0; i < 10; i++) {
      columnBuilder.writeLong(i);
    }
    LongColumn longColumn1 = (LongColumn) columnBuilder.build();
    longColumn1 = (LongColumn) longColumn1.subColumn(5);
    Assert.assertEquals(5, longColumn1.getPositionCount());
    Assert.assertEquals(5, longColumn1.getLong(0));
    Assert.assertEquals(9, longColumn1.getLong(4));
    Assert.assertEquals(new Binary("5", StandardCharsets.UTF_8), longColumn1.getBinary(0));
    Assert.assertEquals(new Binary("9", StandardCharsets.UTF_8), longColumn1.getBinary(4));

    LongColumn longColumn2 = (LongColumn) longColumn1.subColumn(3);
    Assert.assertEquals(2, longColumn2.getPositionCount());
    Assert.assertEquals(8, longColumn2.getLong(0));
    Assert.assertEquals(9, longColumn2.getLong(1));
    Assert.assertEquals(new Binary("8", StandardCharsets.UTF_8), longColumn2.getBinary(0));
    Assert.assertEquals(new Binary("9", StandardCharsets.UTF_8), longColumn2.getBinary(1));

    Assert.assertSame(longColumn1.getLongs(), longColumn2.getLongs());
  }

  @Test
  public void longColumnSubColumnCopyTest() {
    LongColumnBuilder columnBuilder = new LongColumnBuilder(null, 10);
    for (int i = 0; i < 10; i++) {
      columnBuilder.writeLong(i);
    }
    LongColumn longColumn1 = (LongColumn) columnBuilder.build();
    longColumn1 = (LongColumn) longColumn1.subColumnCopy(5);
    Assert.assertEquals(5, longColumn1.getPositionCount());
    Assert.assertEquals(5, longColumn1.getLong(0));
    Assert.assertEquals(9, longColumn1.getLong(4));

    LongColumn longColumn2 = (LongColumn) longColumn1.subColumnCopy(3);
    Assert.assertEquals(2, longColumn2.getPositionCount());
    Assert.assertEquals(8, longColumn2.getLong(0));
    Assert.assertEquals(9, longColumn2.getLong(1));

    Assert.assertNotSame(longColumn1.getLongs(), longColumn2.getLongs());
  }

  @Test
  public void longColumnFilterPositionsTest() {
    ColumnBuilder columnBuilder = new LongColumnBuilder(null, 10);
    for (int i = 0; i < 10; i++) {
      columnBuilder.writeLong(i);
    }
    Column originalColumn = columnBuilder.build();

    int[] selectedPositions = new int[] {1, 3, 5};
    Column columnByGetPositions = originalColumn.getPositions(selectedPositions, 1, 2);
    Assert.assertTrue(columnByGetPositions instanceof DictionaryColumn);
    Assert.assertEquals(2, columnByGetPositions.getPositionCount());
    Assert.assertEquals(3, columnByGetPositions.getLong(0));
    Assert.assertEquals(5, columnByGetPositions.getLong(1));

    Column columnByCopyPositions = originalColumn.copyPositions(selectedPositions, 1, 2);
    Assert.assertEquals(2, columnByCopyPositions.getPositionCount());
    Assert.assertEquals(3, columnByCopyPositions.getLong(0));
    Assert.assertEquals(5, columnByCopyPositions.getLong(1));
  }

  @Test
  public void nullColumnTest() {
    NullColumn nullColumn = new NullColumn(10);
    Column subRegion = nullColumn.getRegion(7, 2);
    Column subColumn = subRegion.subColumn(1);

    Assert.assertEquals(2, subRegion.getPositionCount());
    Assert.assertEquals(1, subColumn.getPositionCount());
  }

  @Test
  public void nullColumnFilterPositionsTest() {
    Column originalColumn = new NullColumn(10);

    int[] selectedPositions = new int[] {1, 3, 5};
    Column columnByGetPositions = originalColumn.getPositions(selectedPositions, 1, 2);
    Assert.assertTrue(columnByGetPositions instanceof NullColumn);
    Assert.assertEquals(2, columnByGetPositions.getPositionCount());

    Column columnByCopyPositions = originalColumn.copyPositions(selectedPositions, 1, 2);
    Assert.assertEquals(2, columnByCopyPositions.getPositionCount());
  }

  @Test
  public void runLengthEncodedColumnSubColumnTest() {
    LongColumnBuilder longColumnBuilder = new LongColumnBuilder(null, 1);
    longColumnBuilder.writeLong(1);
    RunLengthEncodedColumn column = new RunLengthEncodedColumn(longColumnBuilder.build(), 10);
    column = (RunLengthEncodedColumn) column.subColumn(5);
    Assert.assertEquals(5, column.getPositionCount());
    Assert.assertEquals(1, column.getLong(0));
    Assert.assertEquals(1, column.getLong(4));

    column = (RunLengthEncodedColumn) column.subColumn(3);
    Assert.assertEquals(2, column.getPositionCount());
    Assert.assertEquals(1, column.getLong(0));
    Assert.assertEquals(1, column.getLong(1));
  }

  @Test
  public void runLengthEncodedColumnSubColumnCopyTest() {
    LongColumnBuilder longColumnBuilder = new LongColumnBuilder(null, 1);
    longColumnBuilder.writeLong(1);
    RunLengthEncodedColumn column = new RunLengthEncodedColumn(longColumnBuilder.build(), 10);
    column = (RunLengthEncodedColumn) column.subColumnCopy(5);
    Assert.assertEquals(5, column.getPositionCount());
    Assert.assertEquals(1, column.getLong(0));
    Assert.assertEquals(1, column.getLong(4));

    column = (RunLengthEncodedColumn) column.subColumnCopy(3);
    Assert.assertEquals(2, column.getPositionCount());
    Assert.assertEquals(1, column.getLong(0));
    Assert.assertEquals(1, column.getLong(1));
  }

  @Test
  public void runLengthEncodedColumnFilterPositionsTest() {
    Column originalColumn =
        new RunLengthEncodedColumn(new LongColumn(1, Optional.empty(), new long[] {1L}), 10);

    int[] selectedPositions = new int[] {1, 3, 5};
    Column columnByGetPositions = originalColumn.getPositions(selectedPositions, 1, 2);
    Assert.assertTrue(columnByGetPositions instanceof RunLengthEncodedColumn);
    Assert.assertEquals(2, columnByGetPositions.getPositionCount());
    Assert.assertEquals(1, columnByGetPositions.getLong(0));
    Assert.assertEquals(1, columnByGetPositions.getLong(1));

    Column columnByCopyPositions = originalColumn.copyPositions(selectedPositions, 1, 2);
    Assert.assertEquals(2, columnByCopyPositions.getPositionCount());
    Assert.assertEquals(1, columnByCopyPositions.getLong(0));
    Assert.assertEquals(1, columnByCopyPositions.getLong(1));
  }

  @Test
  public void dictionaryColumnTest() {
    ColumnBuilder columnBuilder = new LongColumnBuilder(null, 10);
    for (int i = 0; i < 10; i++) {
      columnBuilder.writeLong(i % 5);
    }
    Column originalColumn = columnBuilder.build();
    DictionaryColumn dictionaryColumn =
        (DictionaryColumn) originalColumn.getPositions(new int[] {1, 3, 5, 8, 9}, 1, 4);
    Assert.assertEquals(3, dictionaryColumn.getLong(0));
    Assert.assertEquals(0, dictionaryColumn.getLong(1));
    Assert.assertEquals(3, dictionaryColumn.getLong(2));
    Assert.assertEquals(4, dictionaryColumn.getLong(3));

    int[] selectedPositions = new int[] {0, 2};
    Column columnByGetPositions = dictionaryColumn.getPositions(selectedPositions, 0, 2);
    Assert.assertEquals(2, columnByGetPositions.getPositionCount());
    Assert.assertEquals(3, columnByGetPositions.getLong(0));
    Assert.assertEquals(3, columnByGetPositions.getLong(1));

    Column columnByCopyPositions = dictionaryColumn.copyPositions(selectedPositions, 0, 2);
    Assert.assertEquals(2, columnByCopyPositions.getPositionCount());
    Assert.assertEquals(3, columnByCopyPositions.getLong(0));
    Assert.assertEquals(3, columnByCopyPositions.getLong(1));

    Column columnByGetRegion = dictionaryColumn.getRegion(1, 2);
    Assert.assertEquals(2, columnByGetRegion.getPositionCount());
    Assert.assertEquals(0, columnByGetRegion.getLong(0));
    Assert.assertEquals(3, columnByGetRegion.getLong(1));

    Column columnByGetRegionCopy = dictionaryColumn.getRegionCopy(1, 2);
    Assert.assertEquals(2, columnByGetRegionCopy.getPositionCount());
    Assert.assertEquals(0, columnByGetRegionCopy.getLong(0));
    Assert.assertEquals(3, columnByGetRegionCopy.getLong(1));

    dictionaryColumn.reverse();
    Assert.assertEquals(4, dictionaryColumn.getLong(0));
    Assert.assertEquals(3, dictionaryColumn.getLong(1));
    Assert.assertEquals(0, dictionaryColumn.getLong(2));
    Assert.assertEquals(3, dictionaryColumn.getLong(3));

    try {
      dictionaryColumn.setNull(0, 1);
      Assert.fail();
    } catch (Exception e) {
      // Ignore
    }

    try {
      dictionaryColumn.getLongs();
      Assert.fail();
    } catch (Exception e) {
      // Ignore
    }
  }
}
