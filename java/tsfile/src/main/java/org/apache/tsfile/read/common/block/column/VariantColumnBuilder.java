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

  private final ColumnBuilderStatus columnBuilderStatus;
  private final VariantArray array;
  private boolean[] valueIsNull;

  public VariantColumnBuilder(ColumnBuilderStatus columnBuilderStatus, int expectedEntries) {
    this.columnBuilderStatus = columnBuilderStatus;
    this.array = new VariantArray(max(expectedEntries, 1));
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
    array.appendTsPrimitiveType(value);
    accountBytes(value.getDataType());
    return this;
  }

  @Override
  public ColumnBuilder writeObject(Object value) {
    if (value instanceof TsPrimitiveType primitive) {
      return writeTsPrimitiveType(primitive);
    }
    throw new IllegalArgumentException(
        Messages.format(
            "error.read.col_variant_expected_primitive",
            value == null ? "null" : value.getClass().getName()));
  }

  @Override
  public ColumnBuilder write(Column column, int index) {
    if (column.isNull(index)) {
      return appendNull();
    }
    if (!(column instanceof VariantColumn variant)) {
      return writeTsPrimitiveType(column.getTsPrimitiveType(index));
    }
    TSDataType type = variant.typeOf(index);
    return switch (type) {
      case BOOLEAN -> writeBoolean(variant.getBoolean(index));
      case INT32, DATE -> writeInt(type, variant.getInt(index));
      case INT64, TIMESTAMP -> writeLong(type, variant.getLong(index));
      case FLOAT -> writeFloat(variant.getFloat(index));
      case DOUBLE -> writeDouble(variant.getDouble(index));
      case TEXT, STRING, BLOB -> writeBinary(type, variant.getBinary(index));
      default ->
          throw new UnsupportedOperationException(
              Messages.format("error.read.col_variant_unsupported_type", type));
    };
  }

  @Override
  public ColumnBuilder appendNull() {
    int position = getPositionCount();
    if (valueIsNull == null) {
      valueIsNull = new boolean[position + 1];
    } else if (position >= valueIsNull.length) {
      valueIsNull = Arrays.copyOf(valueIsNull, Math.max(position + 1, valueIsNull.length * 2));
    }
    valueIsNull[position] = true;
    array.appendNull();
    if (columnBuilderStatus != null) {
      columnBuilderStatus.addBytes(Byte.BYTES + Integer.BYTES);
    }
    return this;
  }

  @Override
  public Column build() {
    boolean[] nulls = valueIsNull == null ? null : Arrays.copyOf(valueIsNull, getPositionCount());
    return new VariantColumn(array.snapshot(), nulls);
  }

  @Override
  public TSDataType getDataType() {
    return TSDataType.VARIANT;
  }

  @Override
  public long getRetainedSizeInBytes() {
    return INSTANCE_SIZE
        + array.getRetainedSizeInBytes()
        + RamUsageEstimator.sizeOf(valueIsNull)
        + (columnBuilderStatus != null ? ColumnBuilderStatus.INSTANCE_SIZE : 0);
  }

  @Override
  public ColumnBuilder newColumnBuilderLike(ColumnBuilderStatus columnBuilderStatus) {
    return new VariantColumnBuilder(
        columnBuilderStatus, calculateBlockResetSize(array.getPositionCount()));
  }

  ColumnBuilder writeBoolean(TSDataType type, boolean value) {
    if (type != TSDataType.BOOLEAN) {
      throw new IllegalArgumentException(
          Messages.format("error.read.col_variant_invalid_type", "boolean", type));
    }
    array.appendBoolean(value);
    accountBytes(type);
    return this;
  }

  ColumnBuilder writeInt(TSDataType type, int value) {
    array.appendInt(type, value);
    accountBytes(type);
    return this;
  }

  ColumnBuilder writeLong(TSDataType type, long value) {
    array.appendLong(type, value);
    accountBytes(type);
    return this;
  }

  ColumnBuilder writeFloat(TSDataType type, float value) {
    if (type != TSDataType.FLOAT) {
      throw new IllegalArgumentException(
          Messages.format("error.read.col_variant_invalid_type", "float", type));
    }
    array.appendFloat(value);
    accountBytes(type);
    return this;
  }

  ColumnBuilder writeDouble(TSDataType type, double value) {
    if (type != TSDataType.DOUBLE) {
      throw new IllegalArgumentException(
          Messages.format("error.read.col_variant_invalid_type", "double", type));
    }
    array.appendDouble(value);
    accountBytes(type);
    return this;
  }

  ColumnBuilder writeBinary(TSDataType type, Binary value) {
    array.appendBinary(type, value);
    accountBytes(type);
    return this;
  }

  private void accountBytes(TSDataType type) {
    if (columnBuilderStatus != null) {
      columnBuilderStatus.addBytes(Byte.BYTES + Integer.BYTES + valueSizeOf(type));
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
