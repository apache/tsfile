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

  /**
   * The actual type of the values this builder writes. A VARIANT column's logical type is always
   * VARIANT, while each device binds an actual type for it, e.g. DATE or BLOB, and every actual
   * type has its physical storage type, e.g. DATE is physically stored as INT32 and STRING as TEXT.
   *
   * <p>When non-null, untyped writes such as {@link #writeInt(int)} or {@link #writeBinary(Binary)}
   * are tagged with this actual type, e.g. when the values are read from a chunk of a VARIANT
   * column whose device-bound actual type is DATE. When null, they fall back to the type implied by
   * the write method (INT32 for {@code writeInt}, TEXT for {@code writeBinary}, ...). Writes that
   * carry their own type ({@link #writeTsPrimitiveType}, {@link #write(Column, int)} and the typed
   * {@code writeX(TSDataType, ...)} overloads) ignore it.
   */
  private final TSDataType actualType;

  private final VariantArray array;
  private boolean hasNullValue;
  private boolean hasNonNullValue;
  private boolean[] valueIsNull = new boolean[0];

  public VariantColumnBuilder(ColumnBuilderStatus columnBuilderStatus, int expectedEntries) {
    this(columnBuilderStatus, expectedEntries, null);
  }

  /**
   * Creates a builder whose untyped writes are tagged with {@code actualType}, e.g. a DATE or BLOB
   * chunk read into a VARIANT column.
   */
  public VariantColumnBuilder(
      ColumnBuilderStatus columnBuilderStatus, int expectedEntries, TSDataType actualType) {
    this.columnBuilderStatus = columnBuilderStatus;
    this.actualType = actualType;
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

  /**
   * The actual type an untyped write should be tagged with: the fixed actual type of this builder
   * when set, otherwise the type implied by the write method.
   */
  private TSDataType defaultType(TSDataType type) {
    // support when actual type of Variant is UNKNOWN
    return actualType != null ? actualType : type;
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
    TSDataType actualType = variant.getType(index);
    return switch (actualType) {
      case BOOLEAN -> writeBoolean(actualType, variant.getBoolean(index));
      case INT32, DATE -> writeInt(actualType, variant.getInt(index));
      case INT64, TIMESTAMP -> writeLong(actualType, variant.getLong(index));
      case FLOAT -> writeFloat(actualType, variant.getFloat(index));
      case DOUBLE -> writeDouble(actualType, variant.getDouble(index));
      case TEXT, STRING, BLOB, OBJECT -> writeBinary(actualType, variant.getBinary(index));
      default ->
          throw new UnsupportedOperationException(
              Messages.format("error.read.col_variant_unsupported_type", actualType));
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
        columnBuilderStatus, calculateBlockResetSize(array.getRowCount()), actualType);
  }

  /** Writes a BOOLEAN value of the given actual type. */
  public ColumnBuilder writeBoolean(TSDataType actualType, boolean value) {
    if (actualType != TSDataType.BOOLEAN) {
      throw new IllegalArgumentException(
          Messages.format("error.read.col_variant_invalid_type", "boolean", actualType));
    }
    int row = array.getRowCount();
    ensureRow(row);
    array.setBoolean(row, value);
    hasNonNullValue = true;
    accountBytes(actualType);
    return this;
  }

  /** Writes an INT32 or DATE value of the given actual type. */
  public ColumnBuilder writeInt(TSDataType actualType, int value) {
    if (actualType != TSDataType.INT32 && actualType != TSDataType.DATE) {
      throw new IllegalArgumentException(
          Messages.format("error.read.col_variant_invalid_type", "int", actualType));
    }
    int row = array.getRowCount();
    ensureRow(row);
    array.setInt(row, value, actualType);
    hasNonNullValue = true;
    accountBytes(actualType);
    return this;
  }

  /** Writes an INT64 or TIMESTAMP value of the given actual type. */
  public ColumnBuilder writeLong(TSDataType actualType, long value) {
    if (actualType != TSDataType.INT64 && actualType != TSDataType.TIMESTAMP) {
      throw new IllegalArgumentException(
          Messages.format("error.read.col_variant_invalid_type", "long", actualType));
    }
    int row = array.getRowCount();
    ensureRow(row);
    array.setLong(row, value, actualType);
    hasNonNullValue = true;
    accountBytes(actualType);
    return this;
  }

  /** Writes a FLOAT value of the given actual type. */
  public ColumnBuilder writeFloat(TSDataType actualType, float value) {
    if (actualType != TSDataType.FLOAT) {
      throw new IllegalArgumentException(
          Messages.format("error.read.col_variant_invalid_type", "float", actualType));
    }
    int row = array.getRowCount();
    ensureRow(row);
    array.setFloat(row, value);
    hasNonNullValue = true;
    accountBytes(actualType);
    return this;
  }

  /** Writes a DOUBLE value of the given actual type. */
  public ColumnBuilder writeDouble(TSDataType actualType, double value) {
    if (actualType != TSDataType.DOUBLE) {
      throw new IllegalArgumentException(
          Messages.format("error.read.col_variant_invalid_type", "double", actualType));
    }
    int row = array.getRowCount();
    ensureRow(row);
    array.setDouble(row, value);
    hasNonNullValue = true;
    accountBytes(actualType);
    return this;
  }

  /** Writes a TEXT, STRING, BLOB or OBJECT value of the given actual type. */
  public ColumnBuilder writeBinary(TSDataType actualType, Binary value) {
    if (!isBinaryType(actualType)) {
      throw new IllegalArgumentException(
          Messages.format("error.read.col_variant_invalid_type", "binary", actualType));
    }
    int row = array.getRowCount();
    ensureRow(row);
    array.setBinary(row, value, actualType);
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
    TSDataType actualType = value.getDataType();
    if (isBinaryType(actualType)) {
      columnBuilderStatus.addBytes(
          VariantColumn.SHALLOW_SIZE_IN_BYTES_PER_POSITION
              + (int) value.getBinary().ramBytesUsed());
    } else {
      accountBytes(actualType);
    }
  }

  private void accountBytes(TSDataType actualType) {
    if (columnBuilderStatus != null) {
      columnBuilderStatus.addBytes(
          VariantColumn.SHALLOW_SIZE_IN_BYTES_PER_POSITION + valueSizeOf(actualType));
    }
  }

  private static boolean isBinaryType(TSDataType actualType) {
    return actualType == TSDataType.TEXT
        || actualType == TSDataType.STRING
        || actualType == TSDataType.BLOB
        || actualType == TSDataType.OBJECT;
  }

  private static int valueSizeOf(TSDataType actualType) {
    return switch (actualType) {
      case BOOLEAN -> Byte.BYTES;
      case INT32, DATE, FLOAT -> Integer.BYTES;
      case INT64, TIMESTAMP, DOUBLE -> Long.BYTES;
      default -> 0;
    };
  }
}
