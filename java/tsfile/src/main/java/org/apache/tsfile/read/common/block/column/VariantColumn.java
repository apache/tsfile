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
import org.apache.tsfile.block.column.ColumnEncoding;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.RamUsageEstimator;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.apache.tsfile.utils.TsPrimitiveType.TsBinary;
import org.apache.tsfile.utils.TsPrimitiveType.TsBoolean;
import org.apache.tsfile.utils.TsPrimitiveType.TsDouble;
import org.apache.tsfile.utils.TsPrimitiveType.TsFloat;
import org.apache.tsfile.utils.TsPrimitiveType.TsInt;
import org.apache.tsfile.utils.TsPrimitiveType.TsLong;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Objects;
import java.util.Optional;

import static org.apache.tsfile.read.common.block.column.ColumnUtil.checkArrayRange;
import static org.apache.tsfile.read.common.block.column.ColumnUtil.checkReadablePosition;
import static org.apache.tsfile.read.common.block.column.ColumnUtil.checkValidPosition;
import static org.apache.tsfile.read.common.block.column.ColumnUtil.checkValidRegion;

/**
 * VARIANT column. Values are stored columnar: each actual type has its own typed array, and every
 * position keeps the actual type code ({@code types}) and the index into that typed array ({@code
 * offsets}). A null position is tracked by {@code valueIsNull} and its type is undefined.
 *
 * <p>Like {@link DictionaryColumn}, the typed arrays act as a shared dictionary: {@code getRegion}
 * and {@code subColumn} return O(1) views over the shared arrays via {@code arrayOffset}, position
 * remapping only copies the {@code types}/{@code offsets} ids, and {@code reverse} swaps ids in
 * place without moving values.
 *
 * <p>The typed accessors read the value according to the actual type of the position and perform
 * numeric-family widening (INT32/INT64/FLOAT/DOUBLE); cross-family access throws. {@link
 * #getTsPrimitiveType(int)} returns the value tagged with its actual type.
 */
public class VariantColumn implements Column {

  private static final int INSTANCE_SIZE =
      (int) RamUsageEstimator.shallowSizeOfInstance(VariantColumn.class);

  private final int arrayOffset;
  private int positionCount;
  private boolean[] valueIsNull;
  private final byte[] types;
  private final int[] offsets;
  private final boolean[] booleanValues;
  private final int[] intValues;
  private final long[] longValues;
  private final float[] floatValues;
  private final double[] doubleValues;
  private final Binary[] binaryValues;
  private final long retainedSizeInBytes;

  public VariantColumn(
      int positionCount,
      Optional<boolean[]> valueIsNull,
      byte[] types,
      int[] offsets,
      boolean[] booleanValues,
      int[] intValues,
      long[] longValues,
      float[] floatValues,
      double[] doubleValues,
      Binary[] binaryValues) {
    this(
        0,
        positionCount,
        valueIsNull != null ? valueIsNull.orElse(null) : null,
        types,
        offsets,
        booleanValues,
        intValues,
        longValues,
        floatValues,
        doubleValues,
        binaryValues);
  }

  VariantColumn(
      int arrayOffset,
      int positionCount,
      boolean[] valueIsNull,
      byte[] types,
      int[] offsets,
      boolean[] booleanValues,
      int[] intValues,
      long[] longValues,
      float[] floatValues,
      double[] doubleValues,
      Binary[] binaryValues) {
    if (arrayOffset < 0) {
      throw new IllegalArgumentException("arrayOffset is negative: " + arrayOffset);
    }
    if (positionCount < 0) {
      throw new IllegalArgumentException("positionCount is negative: " + positionCount);
    }
    if (types.length - arrayOffset < positionCount
        || offsets.length - arrayOffset < positionCount) {
      throw new IllegalArgumentException("types/offsets are shorter than positionCount");
    }
    if (valueIsNull != null && valueIsNull.length - arrayOffset < positionCount) {
      throw new IllegalArgumentException("valueIsNull is shorter than positionCount");
    }
    this.arrayOffset = arrayOffset;
    this.positionCount = positionCount;
    this.valueIsNull = valueIsNull;
    this.types = types;
    this.offsets = offsets;
    this.booleanValues = booleanValues;
    this.intValues = intValues;
    this.longValues = longValues;
    this.floatValues = floatValues;
    this.doubleValues = doubleValues;
    this.binaryValues = binaryValues;
    this.retainedSizeInBytes =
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
  }

  @Override
  public TSDataType getDataType() {
    return TSDataType.VARIANT;
  }

  @Override
  public ColumnEncoding getEncoding() {
    return ColumnEncoding.VARIANT;
  }

  @Override
  public Column convertTo(TSDataType type) {
    if (type == TSDataType.VARIANT) {
      return this;
    }
    throw new UnsupportedOperationException("VariantColumn.convertTo is not implemented yet");
  }

  /** Returns the actual type of the value at {@code position}. */
  TSDataType typeOf(int position) {
    checkValidPosition(position, positionCount);
    return TSDataType.deserialize(types[arrayOffset + position]);
  }

  private int valueIndex(int position) {
    return offsets[arrayOffset + position];
  }

  @Override
  public boolean getBoolean(int position) {
    TSDataType type = typeOf(position);
    if (type == TSDataType.BOOLEAN) {
      return booleanValues[valueIndex(position)];
    }
    throw unsupportedAccess(type, "boolean");
  }

  @Override
  public int getInt(int position) {
    TSDataType type = typeOf(position);
    return switch (type) {
      case INT32, DATE -> intValues[valueIndex(position)];
      case INT64 -> (int) longValues[valueIndex(position)];
      case FLOAT -> (int) floatValues[valueIndex(position)];
      case DOUBLE -> (int) doubleValues[valueIndex(position)];
      default -> throw unsupportedAccess(type, "int");
    };
  }

  @Override
  public long getLong(int position) {
    TSDataType type = typeOf(position);
    return switch (type) {
      case INT32 -> intValues[valueIndex(position)];
      case INT64, TIMESTAMP -> longValues[valueIndex(position)];
      case FLOAT -> (long) floatValues[valueIndex(position)];
      case DOUBLE -> (long) doubleValues[valueIndex(position)];
      default -> throw unsupportedAccess(type, "long");
    };
  }

  @Override
  public float getFloat(int position) {
    TSDataType type = typeOf(position);
    return switch (type) {
      case INT32 -> intValues[valueIndex(position)];
      case INT64 -> longValues[valueIndex(position)];
      case FLOAT -> floatValues[valueIndex(position)];
      case DOUBLE -> (float) doubleValues[valueIndex(position)];
      default -> throw unsupportedAccess(type, "float");
    };
  }

  @Override
  public double getDouble(int position) {
    TSDataType type = typeOf(position);
    return switch (type) {
      case INT32 -> intValues[valueIndex(position)];
      case INT64 -> longValues[valueIndex(position)];
      case FLOAT -> floatValues[valueIndex(position)];
      case DOUBLE -> doubleValues[valueIndex(position)];
      default -> throw unsupportedAccess(type, "double");
    };
  }

  @Override
  public Binary getBinary(int position) {
    TSDataType type = typeOf(position);
    return switch (type) {
      case TEXT, STRING, BLOB -> binaryValues[valueIndex(position)];
      default -> new Binary(getObject(position).toString(), StandardCharsets.UTF_8);
    };
  }

  @Override
  public Object getObject(int position) {
    TSDataType type = typeOf(position);
    return switch (type) {
      case BOOLEAN -> booleanValues[valueIndex(position)];
      case INT32, DATE -> intValues[valueIndex(position)];
      case INT64, TIMESTAMP -> longValues[valueIndex(position)];
      case FLOAT -> floatValues[valueIndex(position)];
      case DOUBLE -> doubleValues[valueIndex(position)];
      case TEXT, STRING, BLOB -> binaryValues[valueIndex(position)];
      default -> throw unsupportedAccess(type, "object");
    };
  }

  @Override
  public TsPrimitiveType getTsPrimitiveType(int position) {
    TSDataType type = typeOf(position);
    int index = valueIndex(position);
    return switch (type) {
      case BOOLEAN -> new TsBoolean(booleanValues[index]);
      case INT32 -> new TsInt(intValues[index]);
      case DATE -> new TsInt(intValues[index], TSDataType.DATE);
      case INT64 -> new TsLong(longValues[index]);
      case TIMESTAMP -> new TsLong(longValues[index], TSDataType.TIMESTAMP);
      case FLOAT -> new TsFloat(floatValues[index]);
      case DOUBLE -> new TsDouble(doubleValues[index]);
      case TEXT -> new TsBinary(binaryValues[index], TSDataType.TEXT);
      case STRING -> new TsBinary(binaryValues[index], TSDataType.STRING);
      case BLOB -> new TsBinary(binaryValues[index], TSDataType.BLOB);
      default -> throw unsupportedAccess(type, "TsPrimitiveType");
    };
  }

  private static UnsupportedOperationException unsupportedAccess(TSDataType type, String target) {
    return new UnsupportedOperationException(
        "variant value of type " + type + " cannot be read as " + target);
  }

  @Override
  public boolean arePositionsEqual(int thisPos, Column that, int thatPos) {
    boolean thisIsNull = isNull(thisPos);
    if (thisIsNull) {
      return that.isNull(thatPos);
    }
    if (that.isNull(thatPos)) {
      return false;
    }
    if (that instanceof VariantColumn) {
      VariantColumn thatColumn = (VariantColumn) that;
      TSDataType thisType = typeOf(thisPos);
      if (thisType != thatColumn.typeOf(thatPos)) {
        return false;
      }
      return switch (thisType) {
        case BOOLEAN -> getBoolean(thisPos) == thatColumn.getBoolean(thatPos);
        case INT32, DATE -> getInt(thisPos) == thatColumn.getInt(thatPos);
        case INT64, TIMESTAMP -> getLong(thisPos) == thatColumn.getLong(thatPos);
        case FLOAT ->
            Float.floatToIntBits(getFloat(thisPos))
                == Float.floatToIntBits(thatColumn.getFloat(thatPos));
        case DOUBLE ->
            Double.doubleToLongBits(getDouble(thisPos))
                == Double.doubleToLongBits(thatColumn.getDouble(thatPos));
        case TEXT, STRING, BLOB ->
            Objects.equals(getBinary(thisPos), thatColumn.getBinary(thatPos));
        default -> false;
      };
    }
    TsPrimitiveType thisValue = getTsPrimitiveType(thisPos);
    TsPrimitiveType thatValue = that.getTsPrimitiveType(thatPos);
    return thisValue.getDataType() == thatValue.getDataType() && thisValue.equals(thatValue);
  }

  @Override
  public boolean mayHaveNull() {
    return valueIsNull != null;
  }

  @Override
  public boolean isNull(int position) {
    return valueIsNull != null && valueIsNull[arrayOffset + position];
  }

  @Override
  public boolean[] isNull() {
    if (valueIsNull == null) {
      boolean[] res = new boolean[positionCount];
      Arrays.fill(res, false);
      return res;
    }
    if (arrayOffset == 0 && valueIsNull.length == positionCount) {
      return valueIsNull;
    }
    return Arrays.copyOfRange(valueIsNull, arrayOffset, arrayOffset + positionCount);
  }

  @Override
  public void setNull(int start, int end) {
    if (valueIsNull == null) {
      valueIsNull = new boolean[types.length];
    }
    Arrays.fill(valueIsNull, arrayOffset + start, arrayOffset + end, true);
  }

  @Override
  public int getPositionCount() {
    return positionCount;
  }

  @Override
  public long getRetainedSizeInBytes() {
    return retainedSizeInBytes;
  }

  @Override
  public long getSizeInBytes() {
    long size =
        (long) types.length
            + (long) offsets.length * Integer.BYTES
            + (long) booleanValues.length
            + (long) intValues.length * Integer.BYTES
            + (long) longValues.length * Long.BYTES
            + (long) floatValues.length * Float.BYTES
            + (long) doubleValues.length * Double.BYTES;
    for (Binary binary : binaryValues) {
      if (binary != null) {
        size += Integer.BYTES + binary.getLength();
      }
    }
    return size;
  }

  @Override
  public Column getRegion(int positionOffset, int length) {
    checkValidRegion(getPositionCount(), positionOffset, length);
    if (length == positionCount) {
      return this;
    }
    return new VariantColumn(
        arrayOffset + positionOffset,
        length,
        valueIsNull,
        types,
        offsets,
        booleanValues,
        intValues,
        longValues,
        floatValues,
        doubleValues,
        binaryValues);
  }

  @Override
  public Column getRegionCopy(int positionOffset, int length) {
    checkValidRegion(getPositionCount(), positionOffset, length);
    int[] positions = new int[length];
    for (int i = 0; i < length; i++) {
      positions[i] = positionOffset + i;
    }
    return compactCopy(positions, 0, length);
  }

  @Override
  public Column subColumn(int fromIndex) {
    if (fromIndex > positionCount) {
      throw new IllegalArgumentException("fromIndex is greater than positionCount: " + fromIndex);
    }
    return getRegion(fromIndex, positionCount - fromIndex);
  }

  @Override
  public Column subColumnCopy(int fromIndex) {
    if (fromIndex > positionCount) {
      throw new IllegalArgumentException("fromIndex is greater than positionCount: " + fromIndex);
    }
    return getRegionCopy(fromIndex, positionCount - fromIndex);
  }

  @Override
  public Column getPositions(int[] positions, int offset, int length) {
    checkArrayRange(positions, offset, length);

    // Keep the shared typed arrays and remap the ids only, like DictionaryColumn.getPositions.
    boolean[] newValueIsNull = mayHaveNull() ? new boolean[length] : null;
    byte[] newTypes = new byte[length];
    int[] newOffsets = new int[length];
    for (int i = 0; i < length; i++) {
      int position = positions[offset + i];
      checkReadablePosition(this, position);
      newTypes[i] = types[arrayOffset + position];
      newOffsets[i] = offsets[arrayOffset + position];
      if (newValueIsNull != null) {
        newValueIsNull[i] = isNull(position);
      }
    }
    return new VariantColumn(
        0,
        length,
        newValueIsNull,
        newTypes,
        newOffsets,
        booleanValues,
        intValues,
        longValues,
        floatValues,
        doubleValues,
        binaryValues);
  }

  @Override
  public Column copyPositions(int[] positions, int offset, int length) {
    checkArrayRange(positions, offset, length);
    return compactCopy(positions, offset, length);
  }

  /** Copies the selected positions into a compact column with only the referenced values. */
  private VariantColumn compactCopy(int[] positions, int offset, int length) {
    boolean[] newValueIsNull = mayHaveNull() ? new boolean[length] : null;
    byte[] newTypes = new byte[length];
    int[] newOffsets = new int[length];
    int booleanCount = 0;
    int intCount = 0;
    int longCount = 0;
    int floatCount = 0;
    int doubleCount = 0;
    int binaryCount = 0;

    for (int i = 0; i < length; i++) {
      int position = positions[offset + i];
      checkReadablePosition(this, position);
      boolean nullValue = isNull(position);
      if (newValueIsNull != null) {
        newValueIsNull[i] = nullValue;
      }
      if (nullValue) {
        continue;
      }
      TSDataType type = typeOf(position);
      newTypes[i] = types[arrayOffset + position];
      switch (type) {
        case BOOLEAN -> booleanCount++;
        case INT32, DATE -> intCount++;
        case INT64, TIMESTAMP -> longCount++;
        case FLOAT -> floatCount++;
        case DOUBLE -> doubleCount++;
        case TEXT, STRING, BLOB -> binaryCount++;
        default -> throw unsupportedAccess(type, "column");
      }
    }

    boolean[] newBooleans = new boolean[booleanCount];
    int[] newInts = new int[intCount];
    long[] newLongs = new long[longCount];
    float[] newFloats = new float[floatCount];
    double[] newDoubles = new double[doubleCount];
    Binary[] newBinaries = new Binary[binaryCount];
    booleanCount = 0;
    intCount = 0;
    longCount = 0;
    floatCount = 0;
    doubleCount = 0;
    binaryCount = 0;

    for (int i = 0; i < length; i++) {
      int position = positions[offset + i];
      if (isNull(position)) {
        continue;
      }
      int valueIndex = valueIndex(position);
      switch (typeOf(position)) {
        case BOOLEAN -> {
          newOffsets[i] = booleanCount;
          newBooleans[booleanCount++] = booleanValues[valueIndex];
        }
        case INT32, DATE -> {
          newOffsets[i] = intCount;
          newInts[intCount++] = intValues[valueIndex];
        }
        case INT64, TIMESTAMP -> {
          newOffsets[i] = longCount;
          newLongs[longCount++] = longValues[valueIndex];
        }
        case FLOAT -> {
          newOffsets[i] = floatCount;
          newFloats[floatCount++] = floatValues[valueIndex];
        }
        case DOUBLE -> {
          newOffsets[i] = doubleCount;
          newDoubles[doubleCount++] = doubleValues[valueIndex];
        }
        case TEXT, STRING, BLOB -> {
          newOffsets[i] = binaryCount;
          newBinaries[binaryCount++] = binaryValues[valueIndex];
        }
        default -> throw new IllegalStateException("Unexpected variant type");
      }
    }

    return new VariantColumn(
        0,
        length,
        newValueIsNull,
        newTypes,
        newOffsets,
        newBooleans,
        newInts,
        newLongs,
        newFloats,
        newDoubles,
        newBinaries);
  }

  @Override
  public void reverse() {
    // Positions reference shared typed arrays, so reversing only swaps the ids.
    int i = arrayOffset;
    int j = arrayOffset + positionCount - 1;
    while (i < j) {
      byte typeTmp = types[i];
      types[i] = types[j];
      types[j] = typeTmp;

      int offsetTmp = offsets[i];
      offsets[i] = offsets[j];
      offsets[j] = offsetTmp;

      if (valueIsNull != null) {
        boolean nullTmp = valueIsNull[i];
        valueIsNull[i] = valueIsNull[j];
        valueIsNull[j] = nullTmp;
      }

      i++;
      j--;
    }
  }

  @Override
  public int getInstanceSize() {
    return INSTANCE_SIZE;
  }

  @Override
  public void setPositionCount(int count) {
    this.positionCount = count;
  }
}
