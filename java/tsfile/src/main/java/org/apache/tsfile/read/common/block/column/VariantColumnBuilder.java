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
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.RamUsageEstimator;
import org.apache.tsfile.utils.TsPrimitiveType;

import java.util.Arrays;
import java.util.Optional;

import static java.lang.Math.max;
import static org.apache.tsfile.read.common.block.column.ColumnUtil.calculateBlockResetSize;
import static org.apache.tsfile.read.common.block.column.ColumnUtil.calculateNewArraySize;

/**
 * VARIANT column builder. Values are written into per-type arrays keyed by the actual type carried
 * by each {@link TsPrimitiveType}; positions record the actual type code and the index into the
 * corresponding typed array.
 */
public class VariantColumnBuilder implements ColumnBuilder {

  private static final int INSTANCE_SIZE =
      (int) RamUsageEstimator.shallowSizeOfInstance(VariantColumnBuilder.class);

  private final ColumnBuilderStatus columnBuilderStatus;
  private final int initialEntryCount;
  private boolean initialized;

  private int positionCount;
  private boolean hasNullValue;
  private boolean hasNonNullValue;

  private boolean[] valueIsNull = new boolean[0];
  private byte[] types = new byte[0];
  private int[] offsets = new int[0];
  private boolean[] booleanValues = new boolean[0];
  private int[] intValues = new int[0];
  private long[] longValues = new long[0];
  private float[] floatValues = new float[0];
  private double[] doubleValues = new double[0];
  private Binary[] binaryValues = new Binary[0];

  private int booleanCount;
  private int intCount;
  private int longCount;
  private int floatCount;
  private int doubleCount;
  private int binaryCount;

  private long retainedSizeInBytes;

  public VariantColumnBuilder(ColumnBuilderStatus columnBuilderStatus, int expectedEntries) {
    this.columnBuilderStatus = columnBuilderStatus;
    this.initialEntryCount = max(expectedEntries, 1);
    updateDataSize();
  }

  @Override
  public int getPositionCount() {
    return positionCount;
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
    return switch (value.getDataType()) {
      case BOOLEAN -> writeBoolean(TSDataType.BOOLEAN, value.getBoolean());
      case INT32 -> writeInt(TSDataType.INT32, value.getInt());
      case DATE -> writeInt(TSDataType.DATE, value.getInt());
      case INT64 -> writeLong(TSDataType.INT64, value.getLong());
      case TIMESTAMP -> writeLong(TSDataType.TIMESTAMP, value.getLong());
      case FLOAT -> writeFloat(TSDataType.FLOAT, value.getFloat());
      case DOUBLE -> writeDouble(TSDataType.DOUBLE, value.getDouble());
      case TEXT -> writeBinary(TSDataType.TEXT, value.getBinary());
      case STRING -> writeBinary(TSDataType.STRING, value.getBinary());
      case BLOB -> writeBinary(TSDataType.BLOB, value.getBinary());
      default ->
          throw new UnsupportedOperationException(
              "Unsupported variant type: " + value.getDataType());
    };
  }

  @Override
  public ColumnBuilder writeObject(Object value) {
    if (value instanceof TsPrimitiveType) {
      return writeTsPrimitiveType((TsPrimitiveType) value);
    }
    throw new IllegalArgumentException(
        "Expected TsPrimitiveType for VARIANT, but got "
            + (value == null ? "null" : value.getClass().getName()));
  }

  @Override
  public ColumnBuilder write(Column column, int index) {
    if (column instanceof VariantColumn) {
      // Read the raw typed value directly to avoid materializing a TsPrimitiveType per position.
      VariantColumn variant = (VariantColumn) column;
      return switch (variant.typeOf(index)) {
        case BOOLEAN -> writeBoolean(TSDataType.BOOLEAN, variant.getBoolean(index));
        case INT32 -> writeInt(TSDataType.INT32, variant.getInt(index));
        case DATE -> writeInt(TSDataType.DATE, variant.getInt(index));
        case INT64 -> writeLong(TSDataType.INT64, variant.getLong(index));
        case TIMESTAMP -> writeLong(TSDataType.TIMESTAMP, variant.getLong(index));
        case FLOAT -> writeFloat(TSDataType.FLOAT, variant.getFloat(index));
        case DOUBLE -> writeDouble(TSDataType.DOUBLE, variant.getDouble(index));
        case TEXT -> writeBinary(TSDataType.TEXT, variant.getBinary(index));
        case STRING -> writeBinary(TSDataType.STRING, variant.getBinary(index));
        case BLOB -> writeBinary(TSDataType.BLOB, variant.getBinary(index));
        default ->
            throw new UnsupportedOperationException(
                "Unsupported variant type: " + variant.typeOf(index));
      };
    }
    return writeTsPrimitiveType(column.getTsPrimitiveType(index));
  }

  @Override
  public ColumnBuilder appendNull() {
    ensurePositionCapacity();
    valueIsNull[positionCount] = true;
    types[positionCount] = 0;
    offsets[positionCount] = 0;
    positionCount++;
    hasNullValue = true;
    if (columnBuilderStatus != null) {
      columnBuilderStatus.addBytes(Byte.BYTES + Integer.BYTES);
    }
    return this;
  }

  @Override
  public Column build() {
    return new VariantColumn(
        positionCount,
        hasNullValue ? Optional.of(Arrays.copyOf(valueIsNull, positionCount)) : Optional.empty(),
        Arrays.copyOf(types, positionCount),
        Arrays.copyOf(offsets, positionCount),
        Arrays.copyOf(booleanValues, booleanCount),
        Arrays.copyOf(intValues, intCount),
        Arrays.copyOf(longValues, longCount),
        Arrays.copyOf(floatValues, floatCount),
        Arrays.copyOf(doubleValues, doubleCount),
        Arrays.copyOf(binaryValues, binaryCount));
  }

  @Override
  public TSDataType getDataType() {
    return TSDataType.VARIANT;
  }

  @Override
  public long getRetainedSizeInBytes() {
    return retainedSizeInBytes;
  }

  @Override
  public ColumnBuilder newColumnBuilderLike(ColumnBuilderStatus columnBuilderStatus) {
    return new VariantColumnBuilder(columnBuilderStatus, calculateBlockResetSize(positionCount));
  }

  ColumnBuilder writeBoolean(TSDataType type, boolean value) {
    ensurePositionCapacity();
    if (booleanValues.length <= booleanCount) {
      booleanValues = Arrays.copyOf(booleanValues, calculateNewArraySize(booleanValues.length));
    }
    booleanValues[booleanCount] = value;
    markNonNull(type, booleanCount);
    booleanCount++;
    return this;
  }

  ColumnBuilder writeInt(TSDataType type, int value) {
    ensurePositionCapacity();
    if (intValues.length <= intCount) {
      intValues = Arrays.copyOf(intValues, calculateNewArraySize(intValues.length));
    }
    intValues[intCount] = value;
    markNonNull(type, intCount);
    intCount++;
    return this;
  }

  ColumnBuilder writeLong(TSDataType type, long value) {
    ensurePositionCapacity();
    if (longValues.length <= longCount) {
      longValues = Arrays.copyOf(longValues, calculateNewArraySize(longValues.length));
    }
    longValues[longCount] = value;
    markNonNull(type, longCount);
    longCount++;
    return this;
  }

  ColumnBuilder writeFloat(TSDataType type, float value) {
    ensurePositionCapacity();
    if (floatValues.length <= floatCount) {
      floatValues = Arrays.copyOf(floatValues, calculateNewArraySize(floatValues.length));
    }
    floatValues[floatCount] = value;
    markNonNull(type, floatCount);
    floatCount++;
    return this;
  }

  ColumnBuilder writeDouble(TSDataType type, double value) {
    ensurePositionCapacity();
    if (doubleValues.length <= doubleCount) {
      doubleValues = Arrays.copyOf(doubleValues, calculateNewArraySize(doubleValues.length));
    }
    doubleValues[doubleCount] = value;
    markNonNull(type, doubleCount);
    doubleCount++;
    return this;
  }

  ColumnBuilder writeBinary(TSDataType type, Binary value) {
    ensurePositionCapacity();
    if (binaryValues.length <= binaryCount) {
      binaryValues = Arrays.copyOf(binaryValues, calculateNewArraySize(binaryValues.length));
    }
    binaryValues[binaryCount] = value;
    markNonNull(type, binaryCount);
    binaryCount++;
    return this;
  }

  private void markNonNull(TSDataType type, int typedOffset) {
    types[positionCount] = type.getType();
    offsets[positionCount] = typedOffset;
    positionCount++;
    hasNonNullValue = true;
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

  private void ensurePositionCapacity() {
    if (types.length > positionCount) {
      return;
    }
    int newSize;
    if (initialized) {
      newSize = calculateNewArraySize(types.length);
    } else {
      newSize = initialEntryCount;
      initialized = true;
    }
    valueIsNull = Arrays.copyOf(valueIsNull, newSize);
    types = Arrays.copyOf(types, newSize);
    offsets = Arrays.copyOf(offsets, newSize);
    updateDataSize();
  }

  private void updateDataSize() {
    retainedSizeInBytes =
        INSTANCE_SIZE
            + RamUsageEstimator.sizeOf(valueIsNull)
            + RamUsageEstimator.sizeOf(types)
            + RamUsageEstimator.sizeOf(offsets)
            + RamUsageEstimator.sizeOf(booleanValues)
            + RamUsageEstimator.sizeOf(intValues)
            + RamUsageEstimator.sizeOf(longValues)
            + RamUsageEstimator.sizeOf(floatValues)
            + RamUsageEstimator.sizeOf(doubleValues)
            + RamUsageEstimator.sizeOf(binaryValues);
    if (columnBuilderStatus != null) {
      retainedSizeInBytes += ColumnBuilderStatus.INSTANCE_SIZE;
    }
  }
}
