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

import static java.lang.Math.max;
import static org.apache.tsfile.read.common.block.column.ColumnUtil.calculateBlockResetSize;

/** Builds VARIANT columns while preserving each value's type. */
public class VariantColumnBuilder implements ColumnBuilder {

  private static final int INSTANCE_SIZE =
      (int) RamUsageEstimator.shallowSizeOfInstance(VariantColumnBuilder.class);

  public static final VariantColumn NULL_VALUE_BLOCK = createNullValueBlock();

  private final ColumnBuilderStatus columnBuilderStatus;
  private final VariantArray array;
  private boolean hasNonNullValue;

  public VariantColumnBuilder(ColumnBuilderStatus columnBuilderStatus, int expectedEntries) {
    this.columnBuilderStatus = columnBuilderStatus;
    this.array = new VariantArray(max(expectedEntries, 1));
  }

  private static VariantColumn createNullValueBlock() {
    VariantArray array = new VariantArray(1);
    array.appendNull();
    return new VariantColumn(array, 1);
  }

  @Override
  public int getPositionCount() {
    return array.getPositionCount();
  }

  @Override
  public ColumnBuilder writeBoolean(boolean value) {
    return writeBoolean(TSDataType.BOOLEAN, value);
  }

  @Override
  public ColumnBuilder writeInt(int value) {
    return writeInt(TSDataType.INT32, value);
  }

  @Override
  public ColumnBuilder writeLong(long value) {
    return writeLong(TSDataType.INT64, value);
  }

  @Override
  public ColumnBuilder writeFloat(float value) {
    return writeFloat(TSDataType.FLOAT, value);
  }

  @Override
  public ColumnBuilder writeDouble(double value) {
    return writeDouble(TSDataType.DOUBLE, value);
  }

  @Override
  public ColumnBuilder writeBinary(Binary value) {
    return writeBinary(TSDataType.TEXT, value);
  }

  @Override
  public ColumnBuilder writeTsPrimitiveType(TsPrimitiveType value) {
    if (value == null) {
      return appendNull();
    }
    array.appendTsPrimitiveType(value);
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
    if (column.isNull(index)) {
      return appendNull();
    }
    if (!(column instanceof VariantColumn variant)) {
      return writeTsPrimitiveType(column.getTsPrimitiveType(index));
    }
    TSDataType type = variant.getType(index);
    return switch (type) {
      case BOOLEAN -> writeBoolean(type, variant.getBoolean(index));
      case INT32, DATE -> writeInt(type, variant.getInt(index));
      case INT64, TIMESTAMP -> writeLong(type, variant.getLong(index));
      case FLOAT -> writeFloat(type, variant.getFloat(index));
      case DOUBLE -> writeDouble(type, variant.getDouble(index));
      case TEXT, STRING, BLOB -> writeBinary(type, variant.getBinary(index));
      default ->
          throw new UnsupportedOperationException(
              Messages.format("error.read.col_variant_unsupported_type", type));
    };
  }

  @Override
  public ColumnBuilder appendNull() {
    array.appendNull();
    if (columnBuilderStatus != null) {
      columnBuilderStatus.addBytes(VariantColumn.SHALLOW_SIZE_IN_BYTES_PER_POSITION);
    }
    return this;
  }

  @Override
  public Column build() {
    int positionCount = array.getPositionCount();
    if (!hasNonNullValue) {
      return new RunLengthEncodedColumn(NULL_VALUE_BLOCK, positionCount);
    }
    return new VariantColumn(array, positionCount);
  }

  @Override
  public TSDataType getDataType() {
    return TSDataType.VARIANT;
  }

  @Override
  public long getRetainedSizeInBytes() {
    return INSTANCE_SIZE
        + array.getRetainedSizeInBytes()
        + (columnBuilderStatus != null ? ColumnBuilderStatus.INSTANCE_SIZE : 0);
  }

  @Override
  public ColumnBuilder newColumnBuilderLike(ColumnBuilderStatus columnBuilderStatus) {
    return new VariantColumnBuilder(
        columnBuilderStatus, calculateBlockResetSize(array.getPositionCount()));
  }

  /** Writes a BOOLEAN value. */
  public ColumnBuilder writeBoolean(TSDataType type, boolean value) {
    if (type != TSDataType.BOOLEAN) {
      throw new IllegalArgumentException(
          Messages.format("error.read.col_variant_invalid_type", "boolean", type));
    }
    array.appendBoolean(value);
    hasNonNullValue = true;
    accountBytes(type);
    return this;
  }

  /** Writes an INT32 or DATE value. */
  public ColumnBuilder writeInt(TSDataType type, int value) {
    array.appendInt(type, value);
    hasNonNullValue = true;
    accountBytes(type);
    return this;
  }

  /** Writes an INT64 or TIMESTAMP value. */
  public ColumnBuilder writeLong(TSDataType type, long value) {
    array.appendLong(type, value);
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
    array.appendFloat(value);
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
    array.appendDouble(value);
    hasNonNullValue = true;
    accountBytes(type);
    return this;
  }

  /** Writes a TEXT, STRING or BLOB value. */
  public ColumnBuilder writeBinary(TSDataType type, Binary value) {
    array.appendBinary(type, value);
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
    if (type.isTextStringOrBlob()) {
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

  private static int valueSizeOf(TSDataType type) {
    return switch (type) {
      case BOOLEAN -> Byte.BYTES;
      case INT32, DATE, FLOAT -> Integer.BYTES;
      case INT64, TIMESTAMP, DOUBLE -> Long.BYTES;
      default -> 0;
    };
  }
}
