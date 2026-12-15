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

package org.apache.tsfile.utils;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.i18n.Messages;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Objects;

/**
 * VARIANT storage shared by TsBlock columns and Tablets. Non-null positions store a type tag and an
 * offset into a typed array. Views share the typed arrays.
 *
 * <p>Tablet serialization writes a presence byte per row, followed by a type tag and payload only
 * for non-null values. Binary payloads are length-prefixed.
 */
public class VariantArray {

  private static final int INSTANCE_SIZE =
      (int) RamUsageEstimator.shallowSizeOfInstance(VariantArray.class);
  private static final int MAX_ARRAY_SIZE = Integer.MAX_VALUE - 8;
  private static final int DEFAULT_CAPACITY = 16;
  private static final byte UNSET_TYPE = (byte) -1;

  private int arrayOffset;
  private int positionCount;
  private boolean[] valueIsNull;
  private byte[] types;
  private int[] offsets;
  private boolean[] booleanValues;
  private int[] intValues;
  private long[] longValues;
  private float[] floatValues;
  private double[] doubleValues;
  private Binary[] binaryValues;
  private int booleanCount;
  private int intCount;
  private int longCount;
  private int floatCount;
  private int doubleCount;
  private int binaryCount;
  private long retainedSizeInBytes;

  /**
   * Creates an empty growable variant array with the given position capacity, used as the Tablet
   * value array. Values are filled by {@link #setValue(int, TsPrimitiveType)} or the append APIs.
   */
  public VariantArray(int capacity) {
    if (capacity < 0) {
      throw new IllegalArgumentException(
          Messages.format("error.read.col_negative_argument", "capacity", capacity));
    }
    this.arrayOffset = 0;
    this.positionCount = 0;
    this.types = new byte[capacity];
    Arrays.fill(this.types, UNSET_TYPE);
    this.offsets = new int[capacity];
    this.booleanValues = new boolean[0];
    this.intValues = new int[0];
    this.longValues = new long[0];
    this.floatValues = new float[0];
    this.doubleValues = new double[0];
    this.binaryValues = new Binary[0];
    updateRetainedSize();
  }

  private VariantArray(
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
      Binary[] binaryValues,
      int booleanCount,
      int intCount,
      int longCount,
      int floatCount,
      int doubleCount,
      int binaryCount) {
    if (arrayOffset < 0) {
      throw new IllegalArgumentException(Messages.get("error.read.col_array_offset_negative"));
    }
    if (positionCount < 0) {
      throw new IllegalArgumentException(Messages.get("error.read.col_position_count_negative"));
    }
    if (types.length - arrayOffset < positionCount
        || offsets.length - arrayOffset < positionCount) {
      throw new IllegalArgumentException(Messages.get("error.read.col_values_length_lt_position"));
    }
    if (valueIsNull != null && valueIsNull.length - arrayOffset < positionCount) {
      throw new IllegalArgumentException(Messages.get("error.read.col_isnull_length_lt_position"));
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
    this.booleanCount = booleanCount;
    this.intCount = intCount;
    this.longCount = longCount;
    this.floatCount = floatCount;
    this.doubleCount = doubleCount;
    this.binaryCount = binaryCount;
    updateRetainedSize();
  }

  /** Creates a view over the shared arrays of {@code valuesSource}. */
  private VariantArray(
      int arrayOffset,
      int positionCount,
      boolean[] valueIsNull,
      byte[] types,
      int[] offsets,
      VariantArray valuesSource) {
    this(
        arrayOffset,
        positionCount,
        valueIsNull,
        types,
        offsets,
        valuesSource.booleanValues,
        valuesSource.intValues,
        valuesSource.longValues,
        valuesSource.floatValues,
        valuesSource.doubleValues,
        valuesSource.binaryValues,
        valuesSource.booleanCount,
        valuesSource.intCount,
        valuesSource.longCount,
        valuesSource.floatCount,
        valuesSource.doubleCount,
        valuesSource.binaryCount);
  }

  public int getPositionCount() {
    return positionCount;
  }

  public void setPositionCount(int count) {
    this.positionCount = count;
  }

  public boolean mayHaveNull() {
    return valueIsNull != null;
  }

  public boolean isNull(int position) {
    return position >= positionCount
        || (valueIsNull != null && valueIsNull[arrayOffset + position]);
  }

  /** Returns null indicators for the visible positions. */
  public boolean[] isNullArray() {
    if (valueIsNull == null) {
      return new boolean[positionCount];
    }
    if (arrayOffset == 0 && valueIsNull.length == positionCount) {
      return valueIsNull;
    }
    return Arrays.copyOfRange(valueIsNull, arrayOffset, arrayOffset + positionCount);
  }

  public void setNull(int start, int end) {
    markValueIsNull();
    Arrays.fill(valueIsNull, arrayOffset + start, arrayOffset + end, true);
  }

  /** Returns the actual type of the value at {@code position}. */
  public TSDataType getType(int position) {
    checkValidPosition(position, positionCount);
    return typeAt(arrayOffset + position);
  }

  private TSDataType typeAt(int absolutePosition) {
    return TSDataType.deserialize(types[absolutePosition]);
  }

  private int valueIndex(int position) {
    return offsets[arrayOffset + position];
  }

  public boolean getBoolean(int position) {
    TSDataType type = getType(position);
    if (type == TSDataType.BOOLEAN) {
      return booleanValues[valueIndex(position)];
    }
    throw unsupportedAccess(type, "boolean");
  }

  public int getInt(int position) {
    TSDataType type = getType(position);
    return switch (type) {
      case INT32, DATE -> intValues[valueIndex(position)];
      case INT64 -> (int) longValues[valueIndex(position)];
      case FLOAT -> (int) floatValues[valueIndex(position)];
      case DOUBLE -> (int) doubleValues[valueIndex(position)];
      default -> throw unsupportedAccess(type, "int");
    };
  }

  public long getLong(int position) {
    TSDataType type = getType(position);
    return switch (type) {
      case INT32 -> intValues[valueIndex(position)];
      case INT64, TIMESTAMP -> longValues[valueIndex(position)];
      case FLOAT -> (long) floatValues[valueIndex(position)];
      case DOUBLE -> (long) doubleValues[valueIndex(position)];
      default -> throw unsupportedAccess(type, "long");
    };
  }

  public float getFloat(int position) {
    TSDataType type = getType(position);
    return switch (type) {
      case INT32 -> intValues[valueIndex(position)];
      case INT64 -> longValues[valueIndex(position)];
      case FLOAT -> floatValues[valueIndex(position)];
      case DOUBLE -> (float) doubleValues[valueIndex(position)];
      default -> throw unsupportedAccess(type, "float");
    };
  }

  public double getDouble(int position) {
    TSDataType type = getType(position);
    return switch (type) {
      case INT32 -> intValues[valueIndex(position)];
      case INT64 -> longValues[valueIndex(position)];
      case FLOAT -> floatValues[valueIndex(position)];
      case DOUBLE -> doubleValues[valueIndex(position)];
      default -> throw unsupportedAccess(type, "double");
    };
  }

  public Binary getBinary(int position) {
    TSDataType type = getType(position);
    return switch (type) {
      case TEXT, STRING, BLOB -> binaryValues[valueIndex(position)];
      default -> new Binary(getObject(position).toString(), StandardCharsets.UTF_8);
    };
  }

  public Object getObject(int position) {
    TSDataType type = getType(position);
    return switch (type) {
      case BOOLEAN -> booleanValues[valueIndex(position)];
      case INT32, DATE -> intValues[valueIndex(position)];
      case INT64, TIMESTAMP -> longValues[valueIndex(position)];
      case FLOAT -> floatValues[valueIndex(position)];
      case DOUBLE -> doubleValues[valueIndex(position)];
      case TEXT, STRING, BLOB -> binaryValues[valueIndex(position)];
      default -> throw unsupportedType(type);
    };
  }

  public TsPrimitiveType getTsPrimitiveType(int position) {
    TSDataType type = getType(position);
    int index = valueIndex(position);
    return switch (type) {
      case BOOLEAN -> new TsPrimitiveType.TsBoolean(booleanValues[index]);
      case INT32 -> new TsPrimitiveType.TsInt(intValues[index]);
      case DATE -> new TsPrimitiveType.TsInt(intValues[index], TSDataType.DATE);
      case INT64 -> new TsPrimitiveType.TsLong(longValues[index]);
      case TIMESTAMP -> new TsPrimitiveType.TsLong(longValues[index], TSDataType.TIMESTAMP);
      case FLOAT -> new TsPrimitiveType.TsFloat(floatValues[index]);
      case DOUBLE -> new TsPrimitiveType.TsDouble(doubleValues[index]);
      case TEXT -> new TsPrimitiveType.TsBinary(binaryValues[index], TSDataType.TEXT);
      case STRING -> new TsPrimitiveType.TsBinary(binaryValues[index], TSDataType.STRING);
      case BLOB -> new TsPrimitiveType.TsBinary(binaryValues[index], TSDataType.BLOB);
      default -> throw unsupportedType(type);
    };
  }

  private static UnsupportedOperationException unsupportedType(TSDataType type) {
    return new UnsupportedOperationException(
        Messages.format("error.read.col_variant_unsupported_type", type));
  }

  private static UnsupportedOperationException unsupportedAccess(TSDataType type, String target) {
    return new UnsupportedOperationException(
        Messages.format("error.read.col_variant_unsupported_access", type, target));
  }

  public void appendNull() {
    int pos = arrayOffset + positionCount;
    ensurePositionCapacity(pos + 1);
    markValueIsNull();
    valueIsNull[pos] = true;
    types[pos] = UNSET_TYPE;
    offsets[pos] = -1;
    positionCount++;
  }

  public void appendBoolean(boolean value) {
    int pos = arrayOffset + positionCount;
    ensurePositionCapacity(pos + 1);
    ensureBooleanCapacity();
    booleanValues[booleanCount] = value;
    types[pos] = TSDataType.BOOLEAN.getType();
    offsets[pos] = booleanCount++;
    positionCount++;
  }

  public void appendInt(TSDataType type, int value) {
    if (type != TSDataType.INT32 && type != TSDataType.DATE) {
      throw new IllegalArgumentException(
          Messages.format("error.read.col_variant_invalid_type", "int", type));
    }
    int pos = arrayOffset + positionCount;
    ensurePositionCapacity(pos + 1);
    ensureIntCapacity();
    intValues[intCount] = value;
    types[pos] = type.getType();
    offsets[pos] = intCount++;
    positionCount++;
  }

  public void appendLong(TSDataType type, long value) {
    if (type != TSDataType.INT64 && type != TSDataType.TIMESTAMP) {
      throw new IllegalArgumentException(
          Messages.format("error.read.col_variant_invalid_type", "long", type));
    }
    int pos = arrayOffset + positionCount;
    ensurePositionCapacity(pos + 1);
    ensureLongCapacity();
    longValues[longCount] = value;
    types[pos] = type.getType();
    offsets[pos] = longCount++;
    positionCount++;
  }

  public void appendFloat(float value) {
    int pos = arrayOffset + positionCount;
    ensurePositionCapacity(pos + 1);
    ensureFloatCapacity();
    floatValues[floatCount] = value;
    types[pos] = TSDataType.FLOAT.getType();
    offsets[pos] = floatCount++;
    positionCount++;
  }

  public void appendDouble(double value) {
    int pos = arrayOffset + positionCount;
    ensurePositionCapacity(pos + 1);
    ensureDoubleCapacity();
    doubleValues[doubleCount] = value;
    types[pos] = TSDataType.DOUBLE.getType();
    offsets[pos] = doubleCount++;
    positionCount++;
  }

  public void appendBinary(TSDataType type, Binary value) {
    if (type != TSDataType.TEXT && type != TSDataType.STRING && type != TSDataType.BLOB) {
      throw new IllegalArgumentException(
          Messages.format("error.read.col_variant_invalid_type", "binary", type));
    }
    int pos = arrayOffset + positionCount;
    ensurePositionCapacity(pos + 1);
    ensureBinaryCapacity();
    replaceBinary(binaryCount, value);
    types[pos] = type.getType();
    offsets[pos] = binaryCount++;
    positionCount++;
  }

  /** Appends a value tagged by {@code value.getDataType()}; the type is never VARIANT itself. */
  public void appendTsPrimitiveType(TsPrimitiveType value) {
    switch (value.getDataType()) {
      case BOOLEAN -> appendBoolean(value.getBoolean());
      case INT32, DATE -> appendInt(value.getDataType(), value.getInt());
      case INT64, TIMESTAMP -> appendLong(value.getDataType(), value.getLong());
      case FLOAT -> appendFloat(value.getFloat());
      case DOUBLE -> appendDouble(value.getDouble());
      case TEXT, STRING, BLOB -> appendBinary(value.getDataType(), value.getBinary());
      default -> throw unsupportedType(value.getDataType());
    }
  }

  /**
   * Writes {@code value} at {@code rowIndex}, growing the array if needed. A null value marks the
   * row as null. Rewriting a row with the same actual type reuses the existing typed slot.
   */
  public void setValue(int rowIndex, TsPrimitiveType value) {
    if (rowIndex < 0) {
      throw new IllegalArgumentException(
          Messages.format("error.read.col_util_invalid_position", rowIndex, positionCount));
    }
    int pos = arrayOffset + rowIndex;
    ensurePositionCapacity(pos + 1);
    if (rowIndex > positionCount) {
      setNull(positionCount, rowIndex);
    }
    if (rowIndex >= positionCount) {
      positionCount = rowIndex + 1;
    }
    if (value == null) {
      markValueIsNull();
      valueIsNull[pos] = true;
      types[pos] = UNSET_TYPE;
      offsets[pos] = -1;
      return;
    }
    if (valueIsNull != null) {
      valueIsNull[pos] = false;
    }
    switch (value.getDataType()) {
      case BOOLEAN -> setBooleanAt(pos, value.getBoolean());
      case INT32, DATE -> setIntAt(pos, value.getDataType(), value.getInt());
      case INT64, TIMESTAMP -> setLongAt(pos, value.getDataType(), value.getLong());
      case FLOAT -> setFloatAt(pos, value.getFloat());
      case DOUBLE -> setDoubleAt(pos, value.getDouble());
      case TEXT, STRING, BLOB -> setBinaryAt(pos, value.getDataType(), value.getBinary());
      default -> throw unsupportedType(value.getDataType());
    }
  }

  private void setBooleanAt(int pos, boolean value) {
    if (types[pos] == TSDataType.BOOLEAN.getType()) {
      booleanValues[offsets[pos]] = value;
      return;
    }
    ensureBooleanCapacity();
    booleanValues[booleanCount] = value;
    types[pos] = TSDataType.BOOLEAN.getType();
    offsets[pos] = booleanCount++;
  }

  private void setIntAt(int pos, TSDataType type, int value) {
    if (types[pos] == type.getType()) {
      intValues[offsets[pos]] = value;
      return;
    }
    ensureIntCapacity();
    intValues[intCount] = value;
    types[pos] = type.getType();
    offsets[pos] = intCount++;
  }

  private void setLongAt(int pos, TSDataType type, long value) {
    if (types[pos] == type.getType()) {
      longValues[offsets[pos]] = value;
      return;
    }
    ensureLongCapacity();
    longValues[longCount] = value;
    types[pos] = type.getType();
    offsets[pos] = longCount++;
  }

  private void setFloatAt(int pos, float value) {
    if (types[pos] == TSDataType.FLOAT.getType()) {
      floatValues[offsets[pos]] = value;
      return;
    }
    ensureFloatCapacity();
    floatValues[floatCount] = value;
    types[pos] = TSDataType.FLOAT.getType();
    offsets[pos] = floatCount++;
  }

  private void setDoubleAt(int pos, double value) {
    if (types[pos] == TSDataType.DOUBLE.getType()) {
      doubleValues[offsets[pos]] = value;
      return;
    }
    ensureDoubleCapacity();
    doubleValues[doubleCount] = value;
    types[pos] = TSDataType.DOUBLE.getType();
    offsets[pos] = doubleCount++;
  }

  private void setBinaryAt(int pos, TSDataType type, Binary value) {
    if (types[pos] == type.getType()) {
      replaceBinary(offsets[pos], value);
      return;
    }
    ensureBinaryCapacity();
    replaceBinary(binaryCount, value);
    types[pos] = type.getType();
    offsets[pos] = binaryCount++;
  }

  private void replaceBinary(int index, Binary value) {
    Binary previous = binaryValues[index];
    if (previous != null) {
      retainedSizeInBytes -= previous.ramBytesUsed();
    }
    binaryValues[index] = value;
    if (value != null) {
      retainedSizeInBytes += value.ramBytesUsed();
    }
  }

  private void markValueIsNull() {
    if (valueIsNull == null) {
      valueIsNull = new boolean[types.length];
      updateRetainedSize();
    }
  }

  /** Returns a view over the shared arrays. */
  public VariantArray getRegion(int positionOffset, int length) {
    checkValidRegion(positionCount, positionOffset, length);
    if (length == positionCount) {
      return this;
    }
    return new VariantArray(
        arrayOffset + positionOffset, length, valueIsNull, types, offsets, this);
  }

  /**
   * Returns a column with the selected positions in the given order. The typed arrays are shared
   * and only the {@code types}/{@code offsets} ids are remapped, like DictionaryColumn.
   */
  public VariantArray getPositions(int[] positions, int offset, int length) {
    checkArrayRange(positions, offset, length);

    boolean[] newValueIsNull = mayHaveNull() ? new boolean[length] : null;
    byte[] newTypes = new byte[length];
    int[] newOffsets = new int[length];
    for (int i = 0; i < length; i++) {
      int position = positions[offset + i];
      checkValidPosition(position, positionCount);
      newTypes[i] = types[arrayOffset + position];
      newOffsets[i] = offsets[arrayOffset + position];
      if (newValueIsNull != null) {
        newValueIsNull[i] = isNull(position);
      }
    }
    return new VariantArray(0, length, newValueIsNull, newTypes, newOffsets, this);
  }

  /** Copies the selected positions into a compact array with only the referenced values. */
  public VariantArray copyPositions(int[] positions, int offset, int length) {
    checkArrayRange(positions, offset, length);
    return compactCopy(positions, offset, length);
  }

  /** Copies a contiguous range into a compact array with only the referenced values. */
  public VariantArray copyRegion(int positionOffset, int length) {
    checkValidRegion(positionCount, positionOffset, length);
    return compactCopy(null, positionOffset, length);
  }

  /** Returns a compact copy of the visible positions, used as the column builder snapshot. */
  public VariantArray snapshot() {
    return copyRegion(0, positionCount);
  }

  /** Copies this array, truncating or padding to {@code newLength} positions. */
  public VariantArray copyOf(int newLength) {
    if (newLength < 0) {
      throw new IllegalArgumentException(
          Messages.format("error.read.col_negative_argument", "newLength", newLength));
    }
    int keep = Math.min(positionCount, newLength);
    VariantArray copy = copyRegion(0, keep);
    if (newLength > keep) {
      copy.ensurePositionCapacity(newLength);
      copy.setNull(keep, newLength);
      copy.positionCount = newLength;
    }
    return copy;
  }

  private VariantArray compactCopy(int[] positions, int offset, int length) {
    boolean[] newValueIsNull = mayHaveNull() ? new boolean[length] : null;
    byte[] newTypes = new byte[length];
    Arrays.fill(newTypes, UNSET_TYPE);
    int[] newOffsets = new int[length];
    int booleanCount = 0;
    int intCount = 0;
    int longCount = 0;
    int floatCount = 0;
    int doubleCount = 0;
    int binaryCount = 0;

    for (int i = 0; i < length; i++) {
      int position = positions == null ? offset + i : positions[offset + i];
      checkValidPosition(position, positionCount);
      boolean nullValue = isNull(position);
      if (newValueIsNull != null) {
        newValueIsNull[i] = nullValue;
      }
      if (nullValue) {
        continue;
      }
      TSDataType type = typeAt(arrayOffset + position);
      newTypes[i] = types[arrayOffset + position];
      switch (type) {
        case BOOLEAN -> booleanCount++;
        case INT32, DATE -> intCount++;
        case INT64, TIMESTAMP -> longCount++;
        case FLOAT -> floatCount++;
        case DOUBLE -> doubleCount++;
        case TEXT, STRING, BLOB -> binaryCount++;
        default -> throw unsupportedType(type);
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
      int position = positions == null ? offset + i : positions[offset + i];
      if (isNull(position)) {
        continue;
      }
      int valueIndex = valueIndex(position);
      TSDataType type = typeAt(arrayOffset + position);
      switch (type) {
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
        default -> throw unsupportedType(type);
      }
    }

    return new VariantArray(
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
        newBinaries,
        booleanCount,
        intCount,
        longCount,
        floatCount,
        doubleCount,
        binaryCount);
  }

  /** Reverses the visible positions in place by swapping the ids only. */
  public void reverse() {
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

  public long getRetainedSizeInBytes() {
    return retainedSizeInBytes;
  }

  public long getSizeInBytes() {
    long size = (long) positionCount * (Byte.BYTES + Integer.BYTES);
    if (mayHaveNull()) {
      size += positionCount;
    }
    for (int position = 0; position < positionCount; position++) {
      if (!isNull(position)) {
        size += payloadSize(position);
      }
    }
    return size;
  }

  /** Estimates the retained memory size of a variant array with {@code capacity} positions. */
  public static long estimateRetainedSize(int capacity) {
    return INSTANCE_SIZE
        + RamUsageEstimator.sizeOfByteArray(capacity)
        + RamUsageEstimator.sizeOfIntArray(capacity)
        + RamUsageEstimator.sizeOfBooleanArray(capacity)
        + (long) capacity * Long.BYTES;
  }

  private void updateRetainedSize() {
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
  }

  /** Returns whether the values at the two positions have the same actual type and value. */
  public boolean strictValuesEqual(int thisPos, VariantArray that, int thatPos) {
    boolean thisIsNull = isNull(thisPos);
    boolean thatIsNull = that.isNull(thatPos);
    if (thisIsNull || thatIsNull) {
      return thisIsNull == thatIsNull;
    }
    int left = arrayOffset + thisPos;
    int right = that.arrayOffset + thatPos;
    if (types[left] != that.types[right]) {
      return false;
    }
    int leftIndex = offsets[left];
    int rightIndex = that.offsets[right];
    TSDataType type = typeAt(left);
    return switch (type) {
      case BOOLEAN -> booleanValues[leftIndex] == that.booleanValues[rightIndex];
      case INT32, DATE -> intValues[leftIndex] == that.intValues[rightIndex];
      case INT64, TIMESTAMP -> longValues[leftIndex] == that.longValues[rightIndex];
      case FLOAT -> Float.compare(floatValues[leftIndex], that.floatValues[rightIndex]) == 0;
      case DOUBLE -> Double.compare(doubleValues[leftIndex], that.doubleValues[rightIndex]) == 0;
      case TEXT, STRING, BLOB ->
          Objects.equals(binaryValues[leftIndex], that.binaryValues[rightIndex]);
      default -> throw unsupportedType(type);
    };
  }

  public boolean valuesEqual(int thisPos, VariantArray that, int thatPos) {
    boolean thisIsNull = isNull(thisPos);
    boolean thatIsNull = that.isNull(thatPos);
    if (thisIsNull || thatIsNull) {
      return thisIsNull == thatIsNull;
    }
    TSDataType thisType = getType(thisPos);
    return switch (thisType) {
      case BOOLEAN -> getBoolean(thisPos) == that.getBoolean(thatPos);
      case INT32, DATE -> getInt(thisPos) == that.getInt(thatPos);
      case INT64, TIMESTAMP -> getLong(thisPos) == that.getLong(thatPos);
      case FLOAT ->
          Float.floatToIntBits(getFloat(thisPos)) == Float.floatToIntBits(that.getFloat(thatPos));
      case DOUBLE ->
          Double.doubleToLongBits(getDouble(thisPos))
              == Double.doubleToLongBits(that.getDouble(thatPos));
      case TEXT, STRING, BLOB -> Objects.equals(getBinary(thisPos), that.getBinary(thatPos));
      default -> throw unsupportedType(thisType);
    };
  }

  /** Returns whether two arrays are equal in the first {@code rowSize} positions. */
  public static boolean arrayEquals(VariantArray left, VariantArray right, int rowSize) {
    for (int i = 0; i < rowSize; i++) {
      if (!left.strictValuesEqual(i, right, i)) {
        return false;
      }
    }
    return true;
  }

  public VariantArray withNulls(BitMap bitMap, int rowSize) {
    boolean[] masked = null;
    int length = Math.min(positionCount, rowSize);
    for (int row = 0; row < length; row++) {
      if (bitMap.isMarked(row) && !isNull(row)) {
        if (masked == null) {
          masked = valueIsNull == null ? new boolean[types.length] : valueIsNull.clone();
        }
        masked[arrayOffset + row] = true;
      }
    }
    return masked == null
        ? this
        : new VariantArray(arrayOffset, positionCount, masked, types, offsets, this);
  }

  /** Returns the serialized byte size of the first {@code rowSize} positions. */
  public int serializedSize(int rowSize) {
    return serializedSize(0, rowSize);
  }

  /** Returns the serialized byte size of the positions in {@code [startRow, endRow)}. */
  public int serializedSize(int startRow, int endRow) {
    int size = 0;
    for (int i = startRow; i < endRow; i++) {
      size = Math.addExact(size, Byte.BYTES);
      if (!isNull(i)) {
        size = Math.addExact(size, Byte.BYTES + payloadSize(i));
      }
    }
    return size;
  }

  private int payloadSize(int position) {
    TSDataType type = getType(position);
    return switch (type) {
      case BOOLEAN -> Byte.BYTES;
      case INT32, DATE, FLOAT -> Integer.BYTES;
      case INT64, TIMESTAMP, DOUBLE -> Long.BYTES;
      case TEXT, STRING, BLOB -> Integer.BYTES + binaryValues[valueIndex(position)].getLength();
      default -> throw unsupportedType(type);
    };
  }

  /** Serializes the first {@code rowSize} positions to {@code stream}. */
  public void serialize(DataOutputStream stream, int rowSize) throws IOException {
    for (int i = 0; i < rowSize; i++) {
      if (isNull(i)) {
        stream.writeByte(0);
        continue;
      }
      stream.writeByte(1);
      TSDataType type = getType(i);
      stream.writeByte(type.getType());
      switch (type) {
        case BOOLEAN -> stream.writeByte(getBoolean(i) ? 1 : 0);
        case INT32, DATE -> stream.writeInt(getInt(i));
        case INT64, TIMESTAMP -> stream.writeLong(getLong(i));
        case FLOAT -> stream.writeFloat(getFloat(i));
        case DOUBLE -> stream.writeDouble(getDouble(i));
        case TEXT, STRING, BLOB -> {
          Binary binary = getBinary(i);
          stream.writeInt(binary.getLength());
          stream.write(binary.getValues());
        }
        default -> throw unsupportedType(type);
      }
    }
  }

  /** Serializes the first {@code length} positions to {@code buffer}. */
  public void serialize(ByteBuffer buffer, int length) {
    for (int i = 0; i < length; i++) {
      if (isNull(i)) {
        buffer.put((byte) 0);
        continue;
      }
      buffer.put((byte) 1);
      TSDataType type = getType(i);
      buffer.put(type.getType());
      switch (type) {
        case BOOLEAN -> buffer.put((byte) (getBoolean(i) ? 1 : 0));
        case INT32, DATE -> buffer.putInt(getInt(i));
        case INT64, TIMESTAMP -> buffer.putLong(getLong(i));
        case FLOAT -> buffer.putFloat(getFloat(i));
        case DOUBLE -> buffer.putDouble(getDouble(i));
        case TEXT, STRING, BLOB -> {
          Binary binary = getBinary(i);
          buffer.putInt(binary.getLength());
          buffer.put(binary.getValues());
        }
        default -> throw unsupportedType(type);
      }
    }
  }

  /** Deserializes {@code rowSize} positions from {@code buffer}. */
  public static VariantArray deserialize(ByteBuffer buffer, int rowSize) {
    if (rowSize < 0) {
      throw new IllegalArgumentException(Messages.get("error.read.col_position_count_negative"));
    }
    boolean[] valueIsNull = null;
    byte[] types = new byte[rowSize];
    Arrays.fill(types, UNSET_TYPE);
    int[] offsets = new int[rowSize];
    boolean[] booleanValues = new boolean[rowSize];
    int[] intValues = new int[rowSize];
    long[] longValues = new long[rowSize];
    float[] floatValues = new float[rowSize];
    double[] doubleValues = new double[rowSize];
    Binary[] binaryValues = new Binary[rowSize];
    int booleanCount = 0;
    int intCount = 0;
    int longCount = 0;
    int floatCount = 0;
    int doubleCount = 0;
    int binaryCount = 0;

    for (int i = 0; i < rowSize; i++) {
      if (buffer.get() == 0) {
        if (valueIsNull == null) {
          valueIsNull = new boolean[rowSize];
        }
        valueIsNull[i] = true;
        offsets[i] = -1;
        continue;
      }
      TSDataType type = TSDataType.deserialize(buffer.get());
      types[i] = type.getType();
      switch (type) {
        case BOOLEAN -> {
          offsets[i] = booleanCount;
          booleanValues[booleanCount++] = buffer.get() != 0;
        }
        case INT32, DATE -> {
          offsets[i] = intCount;
          intValues[intCount++] = buffer.getInt();
        }
        case INT64, TIMESTAMP -> {
          offsets[i] = longCount;
          longValues[longCount++] = buffer.getLong();
        }
        case FLOAT -> {
          offsets[i] = floatCount;
          floatValues[floatCount++] = buffer.getFloat();
        }
        case DOUBLE -> {
          offsets[i] = doubleCount;
          doubleValues[doubleCount++] = buffer.getDouble();
        }
        case TEXT, STRING, BLOB -> {
          int length = buffer.getInt();
          byte[] value = new byte[length];
          buffer.get(value);
          offsets[i] = binaryCount;
          binaryValues[binaryCount++] = new Binary(value);
        }
        default -> throw unsupportedType(type);
      }
    }
    return new VariantArray(
        0,
        rowSize,
        valueIsNull,
        types,
        offsets,
        Arrays.copyOf(booleanValues, booleanCount),
        Arrays.copyOf(intValues, intCount),
        Arrays.copyOf(longValues, longCount),
        Arrays.copyOf(floatValues, floatCount),
        Arrays.copyOf(doubleValues, doubleCount),
        Arrays.copyOf(binaryValues, binaryCount),
        booleanCount,
        intCount,
        longCount,
        floatCount,
        doubleCount,
        binaryCount);
  }

  /** Deserializes {@code rowSize} positions from {@code stream}. */
  public static VariantArray deserialize(DataInputStream stream, int rowSize) throws IOException {
    if (rowSize < 0) {
      throw new IllegalArgumentException(Messages.get("error.read.col_position_count_negative"));
    }
    boolean[] valueIsNull = null;
    byte[] types = new byte[rowSize];
    Arrays.fill(types, UNSET_TYPE);
    int[] offsets = new int[rowSize];
    boolean[] booleanValues = new boolean[rowSize];
    int[] intValues = new int[rowSize];
    long[] longValues = new long[rowSize];
    float[] floatValues = new float[rowSize];
    double[] doubleValues = new double[rowSize];
    Binary[] binaryValues = new Binary[rowSize];
    int booleanCount = 0;
    int intCount = 0;
    int longCount = 0;
    int floatCount = 0;
    int doubleCount = 0;
    int binaryCount = 0;

    for (int i = 0; i < rowSize; i++) {
      if (stream.readByte() == 0) {
        if (valueIsNull == null) {
          valueIsNull = new boolean[rowSize];
        }
        valueIsNull[i] = true;
        offsets[i] = -1;
        continue;
      }
      TSDataType type = TSDataType.deserialize(stream.readByte());
      types[i] = type.getType();
      switch (type) {
        case BOOLEAN -> {
          offsets[i] = booleanCount;
          booleanValues[booleanCount++] = stream.readByte() != 0;
        }
        case INT32, DATE -> {
          offsets[i] = intCount;
          intValues[intCount++] = stream.readInt();
        }
        case INT64, TIMESTAMP -> {
          offsets[i] = longCount;
          longValues[longCount++] = stream.readLong();
        }
        case FLOAT -> {
          offsets[i] = floatCount;
          floatValues[floatCount++] = stream.readFloat();
        }
        case DOUBLE -> {
          offsets[i] = doubleCount;
          doubleValues[doubleCount++] = stream.readDouble();
        }
        case TEXT, STRING, BLOB -> {
          int length = stream.readInt();
          byte[] value = new byte[length];
          stream.readFully(value);
          offsets[i] = binaryCount;
          binaryValues[binaryCount++] = new Binary(value);
        }
        default -> throw unsupportedType(type);
      }
    }
    return new VariantArray(
        0,
        rowSize,
        valueIsNull,
        types,
        offsets,
        Arrays.copyOf(booleanValues, booleanCount),
        Arrays.copyOf(intValues, intCount),
        Arrays.copyOf(longValues, longCount),
        Arrays.copyOf(floatValues, floatCount),
        Arrays.copyOf(doubleValues, doubleCount),
        Arrays.copyOf(binaryValues, binaryCount),
        booleanCount,
        intCount,
        longCount,
        floatCount,
        doubleCount,
        binaryCount);
  }

  private void ensurePositionCapacity(int requiredLength) {
    if (requiredLength <= types.length) {
      return;
    }
    int newSize = computeNewCapacity(types.length, requiredLength);
    byte[] newTypes = Arrays.copyOf(types, newSize);
    Arrays.fill(newTypes, types.length, newSize, UNSET_TYPE);
    types = newTypes;
    offsets = Arrays.copyOf(offsets, newSize);
    if (valueIsNull != null) {
      valueIsNull = Arrays.copyOf(valueIsNull, newSize);
    }
    updateRetainedSize();
  }

  private void ensureBooleanCapacity() {
    if (booleanCount == booleanValues.length) {
      booleanValues = Arrays.copyOf(booleanValues, computeNewCapacity(booleanValues.length, 1));
      updateRetainedSize();
    }
  }

  private void ensureIntCapacity() {
    if (intCount == intValues.length) {
      intValues = Arrays.copyOf(intValues, computeNewCapacity(intValues.length, 1));
      updateRetainedSize();
    }
  }

  private void ensureLongCapacity() {
    if (longCount == longValues.length) {
      longValues = Arrays.copyOf(longValues, computeNewCapacity(longValues.length, 1));
      updateRetainedSize();
    }
  }

  private void ensureFloatCapacity() {
    if (floatCount == floatValues.length) {
      floatValues = Arrays.copyOf(floatValues, computeNewCapacity(floatValues.length, 1));
      updateRetainedSize();
    }
  }

  private void ensureDoubleCapacity() {
    if (doubleCount == doubleValues.length) {
      doubleValues = Arrays.copyOf(doubleValues, computeNewCapacity(doubleValues.length, 1));
      updateRetainedSize();
    }
  }

  private void ensureBinaryCapacity() {
    if (binaryCount == binaryValues.length) {
      binaryValues = Arrays.copyOf(binaryValues, computeNewCapacity(binaryValues.length, 1));
      updateRetainedSize();
    }
  }

  /**
   * Grows the capacity by doubling until {@code minimumRequiredCapacity} is covered, with a floor
   * of {@value #DEFAULT_CAPACITY} and the same overflow guard as the aggregation hash table.
   */
  private static int computeNewCapacity(int currentCapacity, int minimumRequiredCapacity) {
    long newCapacity = Math.max((long) currentCapacity * 2L, DEFAULT_CAPACITY);
    while (newCapacity < minimumRequiredCapacity) {
      newCapacity *= 2;
    }
    if (newCapacity > MAX_ARRAY_SIZE) {
      throw new IllegalArgumentException(
          Messages.format("error.read.col_util_cannot_grow", MAX_ARRAY_SIZE));
    }
    return (int) newCapacity;
  }

  private static void checkValidPosition(int position, int positionCount) {
    if (position < 0 || position >= positionCount) {
      throw new IllegalArgumentException(
          Messages.format("error.read.col_util_invalid_position", position, positionCount));
    }
  }

  private static void checkArrayRange(int[] array, int offset, int length) {
    Objects.requireNonNull(array, () -> Messages.get("error.read.col_array_null"));
    if (offset < 0 || length < 0 || offset + length > array.length) {
      throw new IndexOutOfBoundsException(
          Messages.format(
              "error.read.col_util_invalid_offset_length", offset, length, array.length));
    }
  }

  private static void checkValidRegion(int positionCount, int positionOffset, int length) {
    if (positionOffset < 0 || length < 0 || positionOffset + length > positionCount) {
      throw new IndexOutOfBoundsException(
          Messages.format(
              "error.read.col_util_invalid_pos_length", positionOffset, length, positionCount));
    }
  }
}
