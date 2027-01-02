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

package org.apache.tsfile.read.common.block.column;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.block.column.ColumnBuilder;
import org.apache.tsfile.block.column.ColumnBuilderStatus;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.i18n.Messages;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.RamUsageEstimator;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.apache.tsfile.utils.VariantArray;

import java.util.Arrays;

import static java.lang.Math.max;
import static org.apache.tsfile.read.common.block.column.ColumnUtil.calculateBlockResetSize;

/** Builds VARIANT columns while preserving each value's type. */
public class VariantColumnBuilder implements ColumnBuilder {

  private static final int INSTANCE_SIZE =
      (int) RamUsageEstimator.shallowSizeOfInstance(VariantColumnBuilder.class);

  public static final VariantColumn NULL_VALUE_BLOCK = createNullValueBlock();

  private final ColumnBuilderStatus columnBuilderStatus;
  private final TSDataType fixedDataType;
  private final VariantArray array;
  private boolean hasNullValue;
  private boolean hasNonNullValue;
  private boolean[] valueIsNull = new boolean[0];

  public VariantColumnBuilder(ColumnBuilderStatus columnBuilderStatus, int expectedEntries) {
    this(columnBuilderStatus, expectedEntries, null);
  }

  /**
   * Creates a builder whose untyped writes are tagged with {@code fixedDataType}, e.g. a DATE or
   * BLOB physical chunk read into a VARIANT column.
   */
  public VariantColumnBuilder(
      ColumnBuilderStatus columnBuilderStatus, int expectedEntries, TSDataType fixedDataType) {
    this.columnBuilderStatus = columnBuilderStatus;
    this.fixedDataType = fixedDataType;
    this.array = new VariantArray(max(expectedEntries, 1));
  }

  private static VariantColumn createNullValueBlock() {
    VariantArray array = new VariantArray(1);
    array.clear(0);
    return new VariantColumn(array, 1);
  }

  private void ensureRow(int row) {
    if (row >= array.capacity()) {
      array.ensureCapacity(row + 1);
    }
    if (valueIsNull.length < array.capacity()) {
      valueIsNull = Arrays.copyOf(valueIsNull, array.capacity());
    }
  }

  @Override
  public int getPositionCount() {
    return array.getRowCount();
  }

  private TSDataType defaultType(TSDataType type) {
    // support when actual type of Variant is UNKNOWN
    return fixedDataType != null ? fixedDataType : type;
  }

  @Override
  public ColumnBuilder writeBoolean(boolean value) {
    return writeBoolean(defaultType(TSDataType.BOOLEAN), value);
  }

  @Override
  public ColumnBuilder writeInt(int value) {
    return writeInt(defaultType(TSDataType.INT32), value);
  }

  @Override
  public ColumnBuilder writeLong(long value) {
    return writeLong(defaultType(TSDataType.INT64), value);
  }

  @Override
  public ColumnBuilder writeFloat(float value) {
    return writeFloat(defaultType(TSDataType.FLOAT), value);
  }

  @Override
  public ColumnBuilder writeDouble(double value) {
    return writeDouble(defaultType(TSDataType.DOUBLE), value);
  }

  @Override
  public ColumnBuilder writeBinary(Binary value) {
    return writeBinary(defaultType(TSDataType.TEXT), value);
  }

  @Override
  public ColumnBuilder writeTsPrimitiveType(TsPrimitiveType value) {
    if (value == null) {
      return appendNull();
    }
    int row = array.getRowCount();
    ensureRow(row);
    array.setValue(row, value);
    hasNonNullValue = true;
    accountValueBytes(value);
    return this;
  }

  @Override
  public ColumnBuilder writeObject(Object value) {
    if (value == null) {
      return appendNull();
    }
    if (value instanceof TsPrimitiveType primitive) {
      return writeTsPrimitiveType(primitive);
    }
    throw new IllegalArgumentException(
        Messages.format("error.read.col_variant_expected_primitive", value.getClass().getName()));
  }

  @Override
  public ColumnBuilder write(Column column, int index) {
    VariantColumn variant = (VariantColumn) column;
    TSDataType type = variant.getType(index);
    return switch (type) {
      case BOOLEAN -> writeBoolean(type, variant.getBoolean(index));
      case INT32, DATE -> writeInt(type, variant.getInt(index));
      case INT64, TIMESTAMP -> writeLong(type, variant.getLong(index));
      case FLOAT -> writeFloat(type, variant.getFloat(index));
      case DOUBLE -> writeDouble(type, variant.getDouble(index));
      case TEXT, STRING, BLOB, OBJECT -> writeBinary(type, variant.getBinary(index));
      default ->
          throw new UnsupportedOperationException(
              Messages.format("error.read.col_variant_unsupported_type", type));
    };
  }

  @Override
  public ColumnBuilder appendNull() {
    int row = array.getRowCount();
    ensureRow(row);
    array.clear(row);
    valueIsNull[row] = true;
    hasNullValue = true;
    if (columnBuilderStatus != null) {
      columnBuilderStatus.addBytes(VariantColumn.SHALLOW_SIZE_IN_BYTES_PER_POSITION);
    }
    return this;
  }

  @Override
  public Column build() {
    int positionCount = array.getRowCount();
    if (!hasNonNullValue) {
      return new RunLengthEncodedColumn(NULL_VALUE_BLOCK, positionCount);
    }
    return new VariantColumn(array, positionCount, hasNullValue ? valueIsNull : null);
  }

  @Override
  public TSDataType getDataType() {
    return TSDataType.VARIANT;
  }

  @Override
  public long getRetainedSizeInBytes() {
    return INSTANCE_SIZE
        + array.ramBytesUsed()
        + (columnBuilderStatus != null ? ColumnBuilderStatus.INSTANCE_SIZE : 0);
  }

  @Override
  public ColumnBuilder newColumnBuilderLike(ColumnBuilderStatus columnBuilderStatus) {
    return new VariantColumnBuilder(
        columnBuilderStatus, calculateBlockResetSize(array.getRowCount()), fixedDataType);
  }

  /** Writes a BOOLEAN value. */
  public ColumnBuilder writeBoolean(TSDataType type, boolean value) {
    if (type != TSDataType.BOOLEAN) {
      throw new IllegalArgumentException(
          Messages.format("error.read.col_variant_invalid_type", "boolean", type));
    }
    int row = array.getRowCount();
    ensureRow(row);
    array.setBoolean(row, value);
    hasNonNullValue = true;
    accountBytes(type);
    return this;
  }

  /** Writes an INT32 or DATE value. */
  public ColumnBuilder writeInt(TSDataType type, int value) {
    if (type != TSDataType.INT32 && type != TSDataType.DATE) {
      throw new IllegalArgumentException(
          Messages.format("error.read.col_variant_invalid_type", "int", type));
    }
    int row = array.getRowCount();
    ensureRow(row);
    array.setInt(row, value, type);
    hasNonNullValue = true;
    accountBytes(type);
    return this;
  }

  /** Writes an INT64 or TIMESTAMP value. */
  public ColumnBuilder writeLong(TSDataType type, long value) {
    if (type != TSDataType.INT64 && type != TSDataType.TIMESTAMP) {
      throw new IllegalArgumentException(
          Messages.format("error.read.col_variant_invalid_type", "long", type));
    }
    int row = array.getRowCount();
    ensureRow(row);
    array.setLong(row, value, type);
    hasNonNullValue = true;
    accountBytes(type);
    return this;
  }

  /** Writes a FLOAT value. */
  public ColumnBuilder writeFloat(TSDataType type, float value) {
    if (type != TSDataType.FLOAT) {
      throw new IllegalArgumentException(
          Messages.format("error.read.col_variant_invalid_type", "float", type));
    }
    int row = array.getRowCount();
    ensureRow(row);
    array.setFloat(row, value);
    hasNonNullValue = true;
    accountBytes(type);
    return this;
  }

  /** Writes a DOUBLE value. */
  public ColumnBuilder writeDouble(TSDataType type, double value) {
    if (type != TSDataType.DOUBLE) {
      throw new IllegalArgumentException(
          Messages.format("error.read.col_variant_invalid_type", "double", type));
    }
    int row = array.getRowCount();
    ensureRow(row);
    array.setDouble(row, value);
    hasNonNullValue = true;
    accountBytes(type);
    return this;
  }

  /** Writes a TEXT, STRING, BLOB or OBJECT value. */
  public ColumnBuilder writeBinary(TSDataType type, Binary value) {
    if (!isBinaryType(type)) {
      throw new IllegalArgumentException(
          Messages.format("error.read.col_variant_invalid_type", "binary", type));
    }
    int row = array.getRowCount();
    ensureRow(row);
    array.setBinary(row, value, type);
    hasNonNullValue = true;
    if (columnBuilderStatus != null) {
      columnBuilderStatus.addBytes(
          VariantColumn.SHALLOW_SIZE_IN_BYTES_PER_POSITION + (int) value.ramBytesUsed());
    }
    return this;
  }

  private void accountValueBytes(TsPrimitiveType value) {
    if (columnBuilderStatus == null) {
      return;
    }
    TSDataType type = value.getDataType();
    if (isBinaryType(type)) {
      columnBuilderStatus.addBytes(
          VariantColumn.SHALLOW_SIZE_IN_BYTES_PER_POSITION
              + (int) value.getBinary().ramBytesUsed());
    } else {
      accountBytes(type);
    }
  }

  private void accountBytes(TSDataType type) {
    if (columnBuilderStatus != null) {
      columnBuilderStatus.addBytes(
          VariantColumn.SHALLOW_SIZE_IN_BYTES_PER_POSITION + valueSizeOf(type));
    }
  }

  private static boolean isBinaryType(TSDataType type) {
    return type == TSDataType.TEXT
        || type == TSDataType.STRING
        || type == TSDataType.BLOB
        || type == TSDataType.OBJECT;
  }

  private static int valueSizeOf(TSDataType type) {
    return switch (type) {
      case BOOLEAN -> Byte.BYTES;
      case INT32, DATE, FLOAT -> Integer.BYTES;
      case INT64, TIMESTAMP, DOUBLE -> Long.BYTES;
      default -> 0;
    };
  }
}
