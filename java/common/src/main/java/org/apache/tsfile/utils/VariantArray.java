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

/** Each assigned position stores a type tag and an offset into the corresponding typed array. */
public class VariantArray {

  private static final int INSTANCE_SIZE =
      (int) RamUsageEstimator.shallowSizeOfInstance(VariantArray.class);
  private static final int MAX_ARRAY_SIZE = Integer.MAX_VALUE - 8;
  private static final int DEFAULT_CAPACITY = 16;
  private static final byte UNSET_TYPE = (byte) -1;
  private static final int ROW_NEW = 0;
  private static final int ROW_UNSET = 1;
  private static final int ROW_VALUE = 2;

  private int positionCount;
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
  private int[] freeBooleanSlots = new int[0];
  private int freeBooleanCount;
  private int[] freeIntSlots = new int[0];
  private int freeIntCount;
  private int[] freeLongSlots = new int[0];
  private int freeLongCount;
  private int[] freeFloatSlots = new int[0];
  private int freeFloatCount;
  private int[] freeDoubleSlots = new int[0];
  private int freeDoubleCount;
  private int[] freeBinarySlots = new int[0];
  private int freeBinaryCount;
  private int nullCount;
  private long binaryPayloadBytes;
  private boolean shared;
  private long retainedSizeInBytes;

  public VariantArray(int capacity) {
    if (capacity < 0) {
      throw new IllegalArgumentException(
          Messages.format("error.read.col_negative_argument", "capacity", capacity));
    }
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
      int positionCount,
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
    validateLayout(positionCount, types, offsets);
    this.positionCount = positionCount;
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
    int nulls = 0;
    for (int i = 0; i < positionCount; i++) {
      if (types[i] == UNSET_TYPE) {
        nulls++;
      }
    }
    this.nullCount = nulls;
    long payload = 0;
    for (int i = 0; i < binaryCount; i++) {
      Binary value = binaryValues[i];
      if (value != null) {
        payload += value.ramBytesUsed();
      }
    }
    this.binaryPayloadBytes = payload;
    updateRetainedSize();
  }

  /** Creates a view over the shared value arrays of {@code valuesSource}. */
  private VariantArray(int positionCount, byte[] types, int[] offsets, VariantArray valuesSource) {
    validateLayout(positionCount, types, offsets);
    this.positionCount = positionCount;
    this.types = types;
    this.offsets = offsets;
    this.booleanValues = valuesSource.booleanValues;
    this.intValues = valuesSource.intValues;
    this.longValues = valuesSource.longValues;
    this.floatValues = valuesSource.floatValues;
    this.doubleValues = valuesSource.doubleValues;
    this.binaryValues = valuesSource.binaryValues;
    this.booleanCount = valuesSource.booleanCount;
    this.intCount = valuesSource.intCount;
    this.longCount = valuesSource.longCount;
    this.floatCount = valuesSource.floatCount;
    this.doubleCount = valuesSource.doubleCount;
    this.binaryCount = valuesSource.binaryCount;
    this.shared = true;
    int nulls = 0;
    for (int i = 0; i < positionCount; i++) {
      if (types[i] == UNSET_TYPE) {
        nulls++;
      }
    }
    this.nullCount = nulls;
    this.retainedSizeInBytes =
        INSTANCE_SIZE
            + RamUsageEstimator.sizeOfByteArray(types.length)
            + RamUsageEstimator.sizeOfIntArray(offsets.length);
  }

  private static void validateLayout(int positionCount, byte[] types, int[] offsets) {
    if (positionCount < 0) {
      throw new IllegalArgumentException(Messages.get("error.read.col_position_count_negative"));
    }
    if (types.length < positionCount || offsets.length < positionCount) {
      throw new IllegalArgumentException(Messages.get("error.read.col_values_length_lt_position"));
    }
  }

  public int getPositionCount() {
    return positionCount;
  }

  public int getNullCount() {
    return nullCount;
  }

  public boolean isUnset(int position) {
    return types[position] == UNSET_TYPE;
  }

  /** Returns the actual type of the value at {@code position}, or {@code null} if it is unset. */
  public TSDataType getType(int position) {
    return isUnset(position) ? null : typeAt(position);
  }

  private TSDataType typeAt(int absolutePosition) {
    return TSDataType.deserialize(types[absolutePosition]);
  }

  private TSDataType nonNullType(int position, String access) {
    TSDataType type = getType(position);
    if (type == null) {
      throw unsupportedAccess(null, access);
    }
    return type;
  }

  private int valueIndex(int position) {
    return offsets[position];
  }

  public boolean getBoolean(int position) {
    TSDataType type = getType(position);
    if (type == TSDataType.BOOLEAN) {
      return booleanValues[valueIndex(position)];
    }
    throw unsupportedAccess(type, "boolean");
  }

  public int getInt(int position) {
    TSDataType type = nonNullType(position, "int");
    return switch (type) {
      case INT32, DATE -> intValues[valueIndex(position)];
      case INT64, TIMESTAMP -> (int) longValues[valueIndex(position)];
      case FLOAT -> (int) floatValues[valueIndex(position)];
      case DOUBLE -> (int) doubleValues[valueIndex(position)];
      default -> throw unsupportedAccess(type, "int");
    };
  }

  public long getLong(int position) {
    TSDataType type = nonNullType(position, "long");
    return switch (type) {
      case INT32, DATE -> intValues[valueIndex(position)];
      case INT64, TIMESTAMP -> longValues[valueIndex(position)];
      case FLOAT -> (long) floatValues[valueIndex(position)];
      case DOUBLE -> (long) doubleValues[valueIndex(position)];
      default -> throw unsupportedAccess(type, "long");
    };
  }

  public float getFloat(int position) {
    TSDataType type = nonNullType(position, "float");
    return switch (type) {
      case INT32, DATE -> intValues[valueIndex(position)];
      case INT64, TIMESTAMP -> longValues[valueIndex(position)];
      case FLOAT -> floatValues[valueIndex(position)];
      case DOUBLE -> (float) doubleValues[valueIndex(position)];
      default -> throw unsupportedAccess(type, "float");
    };
  }

  public double getDouble(int position) {
    TSDataType type = nonNullType(position, "double");
    return switch (type) {
      case INT32, DATE -> intValues[valueIndex(position)];
      case INT64, TIMESTAMP -> longValues[valueIndex(position)];
      case FLOAT -> floatValues[valueIndex(position)];
      case DOUBLE -> doubleValues[valueIndex(position)];
      default -> throw unsupportedAccess(type, "double");
    };
  }

  public Binary getBinary(int position) {
    TSDataType type = nonNullType(position, "binary");
    int index = valueIndex(position);
    return switch (type) {
      case TEXT, STRING, BLOB -> binaryValues[index];
      case DATE ->
          new Binary(TSDataType.getDateStringValue(intValues[index]), StandardCharsets.UTF_8);
      case BOOLEAN -> new Binary(String.valueOf(booleanValues[index]), StandardCharsets.UTF_8);
      case INT32 -> new Binary(String.valueOf(intValues[index]), StandardCharsets.UTF_8);
      case INT64, TIMESTAMP ->
          new Binary(String.valueOf(longValues[index]), StandardCharsets.UTF_8);
      case FLOAT -> new Binary(String.valueOf(floatValues[index]), StandardCharsets.UTF_8);
      case DOUBLE -> new Binary(String.valueOf(doubleValues[index]), StandardCharsets.UTF_8);
      default -> throw unsupportedAccess(type, "binary");
    };
  }

  public Object getObject(int position) {
    TSDataType type = nonNullType(position, "object");
    int index = valueIndex(position);
    return switch (type) {
      case BOOLEAN -> booleanValues[index];
      case INT32, DATE -> intValues[index];
      case INT64, TIMESTAMP -> longValues[index];
      case FLOAT -> floatValues[index];
      case DOUBLE -> doubleValues[index];
      case TEXT, STRING, BLOB -> binaryValues[index];
      default -> throw unsupportedType(type);
    };
  }

  public TsPrimitiveType getTsPrimitiveType(int position) {
    TSDataType type = nonNullType(position, "TsPrimitiveType");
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

  private static void validateType(TSDataType type) {
    switch (type) {
      case BOOLEAN, INT32, DATE, INT64, TIMESTAMP, FLOAT, DOUBLE, TEXT, STRING, BLOB -> {}
      default -> throw unsupportedType(type);
    }
  }

  private static void validateValue(TsPrimitiveType value) {
    validateType(value.getDataType());
    if (value.getDataType().isTextStringOrBlob()) {
      Objects.requireNonNull(value.getBinary(), "binary value is null");
    }
  }

  public void appendNull() {
    int pos = positionCount;
    ensurePositionCapacity(pos + 1);
    types[pos] = UNSET_TYPE;
    offsets[pos] = -1;
    nullCount++;
    positionCount++;
  }

  public void appendBoolean(boolean value) {
    int pos = positionCount;
    ensurePositionCapacity(pos + 1);
    ensureExclusiveValues();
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
    int pos = positionCount;
    ensurePositionCapacity(pos + 1);
    ensureExclusiveValues();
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
    int pos = positionCount;
    ensurePositionCapacity(pos + 1);
    ensureExclusiveValues();
    ensureLongCapacity();
    longValues[longCount] = value;
    types[pos] = type.getType();
    offsets[pos] = longCount++;
    positionCount++;
  }

  public void appendFloat(float value) {
    int pos = positionCount;
    ensurePositionCapacity(pos + 1);
    ensureExclusiveValues();
    ensureFloatCapacity();
    floatValues[floatCount] = value;
    types[pos] = TSDataType.FLOAT.getType();
    offsets[pos] = floatCount++;
    positionCount++;
  }

  public void appendDouble(double value) {
    int pos = positionCount;
    ensurePositionCapacity(pos + 1);
    ensureExclusiveValues();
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
    Objects.requireNonNull(value, "binary value is null");
    int pos = positionCount;
    ensurePositionCapacity(pos + 1);
    ensureExclusiveValues();
    int slot = acquireBinarySlot();
    replaceBinary(slot, value);
    types[pos] = type.getType();
    offsets[pos] = slot;
    positionCount++;
  }

  /** Appends a value tagged by {@code value.getDataType()}; the type is never VARIANT itself. */
  public void appendTsPrimitiveType(TsPrimitiveType value) {
    validateValue(value);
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
    if (value != null) {
      validateValue(value);
    }
    ensurePositionCapacity(rowIndex + 1);
    ensureExclusiveValues();
    int state = prepareRow(rowIndex);
    if (value == null) {
      markRowNull(rowIndex, state);
      return;
    }
    if (state == ROW_UNSET) {
      nullCount--;
    }
    switch (value.getDataType()) {
      case BOOLEAN -> setBooleanAt(rowIndex, value.getBoolean());
      case INT32, DATE -> setIntAt(rowIndex, value.getDataType(), value.getInt());
      case INT64, TIMESTAMP -> setLongAt(rowIndex, value.getDataType(), value.getLong());
      case FLOAT -> setFloatAt(rowIndex, value.getFloat());
      case DOUBLE -> setDoubleAt(rowIndex, value.getDouble());
      case TEXT, STRING, BLOB -> setBinaryAt(rowIndex, value.getDataType(), value.getBinary());
      default -> throw unsupportedType(value.getDataType());
    }
  }

  /** Copies the value at {@code sourceIndex} in {@code source} to {@code rowIndex}. */
  public void setValue(int rowIndex, VariantArray source, int sourceIndex) {
    if (rowIndex < 0) {
      throw new IllegalArgumentException(
          Messages.format("error.read.col_util_invalid_position", rowIndex, positionCount));
    }
    boolean sourceIsUnset = source.isUnset(sourceIndex);
    TSDataType type = sourceIsUnset ? null : source.getType(sourceIndex);
    if (type != null) {
      validateType(type);
    }
    ensurePositionCapacity(rowIndex + 1);
    ensureExclusiveValues();
    int state = prepareRow(rowIndex);
    if (type == null) {
      markRowNull(rowIndex, state);
      return;
    }
    if (state == ROW_UNSET) {
      nullCount--;
    }
    copyValueAt(rowIndex, source, sourceIndex, type);
  }

  /**
   * Copies {@code length} positions from {@code source} starting at {@code sourceOffset} into this
   * array starting at {@code targetOffset}, growing the array if needed.
   */
  public void setValues(int targetOffset, VariantArray source, int sourceOffset, int length) {
    if (targetOffset < 0 || sourceOffset < 0 || length < 0) {
      throw new IllegalArgumentException(
          Messages.format(
              "error.read.col_negative_argument",
              "offset/length",
              targetOffset + "/" + sourceOffset + "/" + length));
    }
    if (length == 0) {
      return;
    }
    ensurePositionCapacity(targetOffset + length);
    ensureExclusiveValues();
    int currentCount = positionCount;
    if (targetOffset > currentCount) {
      Arrays.fill(types, currentCount, targetOffset, UNSET_TYPE);
      nullCount += targetOffset - currentCount;
      currentCount = targetOffset;
      positionCount = currentCount;
    }
    for (int i = 0; i < length; i++) {
      int target = targetOffset + i;
      int position = sourceOffset + i;
      boolean existed = target < currentCount;
      if (source.isUnset(position)) {
        if (existed) {
          if (types[target] != UNSET_TYPE) {
            releaseSlot(target);
            nullCount++;
          }
        } else {
          nullCount++;
        }
        continue;
      }
      if (existed && types[target] == UNSET_TYPE) {
        nullCount--;
      }
      copyValueAt(target, source, position, source.getType(position));
    }
    if (targetOffset + length > positionCount) {
      positionCount = targetOffset + length;
    }
  }

  private void copyValueAt(int target, VariantArray source, int sourcePosition, TSDataType type) {
    int sourceSlot = source.valueIndex(sourcePosition);
    switch (type) {
      case BOOLEAN -> setBooleanAt(target, source.booleanValues[sourceSlot]);
      case INT32, DATE -> setIntAt(target, type, source.intValues[sourceSlot]);
      case INT64, TIMESTAMP -> setLongAt(target, type, source.longValues[sourceSlot]);
      case FLOAT -> setFloatAt(target, source.floatValues[sourceSlot]);
      case DOUBLE -> setDoubleAt(target, source.doubleValues[sourceSlot]);
      case TEXT, STRING, BLOB -> setBinaryAt(target, type, source.binaryValues[sourceSlot]);
      default -> throw unsupportedType(type);
    }
  }

  /**
   * Ensures the row is addressable, filling positions before it with nulls, and returns its state.
   */
  private int prepareRow(int rowIndex) {
    if (rowIndex > positionCount) {
      Arrays.fill(types, positionCount, rowIndex, UNSET_TYPE);
      nullCount += rowIndex - positionCount;
    }
    if (rowIndex >= positionCount) {
      positionCount = rowIndex + 1;
      return ROW_NEW;
    }
    return types[rowIndex] == UNSET_TYPE ? ROW_UNSET : ROW_VALUE;
  }

  private void markRowNull(int rowIndex, int state) {
    if (state == ROW_NEW) {
      types[rowIndex] = UNSET_TYPE;
      offsets[rowIndex] = -1;
      nullCount++;
    } else if (state == ROW_VALUE) {
      releaseSlot(rowIndex);
      nullCount++;
    }
  }

  private static boolean isIntTag(byte tag) {
    return tag == TSDataType.INT32.getType() || tag == TSDataType.DATE.getType();
  }

  private static boolean isLongTag(byte tag) {
    return tag == TSDataType.INT64.getType() || tag == TSDataType.TIMESTAMP.getType();
  }

  private static boolean isBinaryTag(byte tag) {
    return tag == TSDataType.TEXT.getType()
        || tag == TSDataType.STRING.getType()
        || tag == TSDataType.BLOB.getType();
  }

  private void setBooleanAt(int pos, boolean value) {
    if (types[pos] == TSDataType.BOOLEAN.getType()) {
      booleanValues[offsets[pos]] = value;
      return;
    }
    releaseSlotIfPresent(pos);
    int slot = acquireBooleanSlot();
    booleanValues[slot] = value;
    types[pos] = TSDataType.BOOLEAN.getType();
    offsets[pos] = slot;
  }

  private void setIntAt(int pos, TSDataType type, int value) {
    if (isIntTag(types[pos])) {
      intValues[offsets[pos]] = value;
      types[pos] = type.getType();
      return;
    }
    releaseSlotIfPresent(pos);
    int slot = acquireIntSlot();
    intValues[slot] = value;
    types[pos] = type.getType();
    offsets[pos] = slot;
  }

  private void setLongAt(int pos, TSDataType type, long value) {
    if (isLongTag(types[pos])) {
      longValues[offsets[pos]] = value;
      types[pos] = type.getType();
      return;
    }
    releaseSlotIfPresent(pos);
    int slot = acquireLongSlot();
    longValues[slot] = value;
    types[pos] = type.getType();
    offsets[pos] = slot;
  }

  private void setFloatAt(int pos, float value) {
    if (types[pos] == TSDataType.FLOAT.getType()) {
      floatValues[offsets[pos]] = value;
      return;
    }
    releaseSlotIfPresent(pos);
    int slot = acquireFloatSlot();
    floatValues[slot] = value;
    types[pos] = TSDataType.FLOAT.getType();
    offsets[pos] = slot;
  }

  private void setDoubleAt(int pos, double value) {
    if (types[pos] == TSDataType.DOUBLE.getType()) {
      doubleValues[offsets[pos]] = value;
      return;
    }
    releaseSlotIfPresent(pos);
    int slot = acquireDoubleSlot();
    doubleValues[slot] = value;
    types[pos] = TSDataType.DOUBLE.getType();
    offsets[pos] = slot;
  }

  private void setBinaryAt(int pos, TSDataType type, Binary value) {
    Objects.requireNonNull(value, "binary value is null");
    if (isBinaryTag(types[pos])) {
      replaceBinary(offsets[pos], value);
      types[pos] = type.getType();
      return;
    }
    releaseSlotIfPresent(pos);
    int slot = acquireBinarySlot();
    replaceBinary(slot, value);
    types[pos] = type.getType();
    offsets[pos] = slot;
  }

  private void releaseSlotIfPresent(int pos) {
    if (types[pos] != UNSET_TYPE) {
      releaseSlot(pos);
    }
  }

  /** Frees the typed slot referenced by {@code pos} and marks the position as unset. */
  private void releaseSlot(int pos) {
    int slot = offsets[pos];
    TSDataType type = typeAt(pos);
    switch (type) {
      case BOOLEAN -> freeBooleanSlot(slot);
      case INT32, DATE -> freeIntSlot(slot);
      case INT64, TIMESTAMP -> freeLongSlot(slot);
      case FLOAT -> freeFloatSlot(slot);
      case DOUBLE -> freeDoubleSlot(slot);
      case TEXT, STRING, BLOB -> {
        Binary value = binaryValues[slot];
        if (value != null) {
          binaryValues[slot] = null;
          binaryPayloadBytes -= value.ramBytesUsed();
        }
        freeBinarySlot(slot);
      }
      default -> throw unsupportedType(type);
    }
    types[pos] = UNSET_TYPE;
    offsets[pos] = -1;
    updateRetainedSize();
  }

  private void replaceBinary(int index, Binary value) {
    Binary previous = binaryValues[index];
    if (previous == value) {
      return;
    }
    if (previous != null) {
      binaryPayloadBytes -= previous.ramBytesUsed();
    }
    binaryValues[index] = value;
    if (value != null) {
      binaryPayloadBytes += value.ramBytesUsed();
    }
    updateRetainedSize();
  }

  private int acquireBooleanSlot() {
    if (freeBooleanCount > 0) {
      return freeBooleanSlots[--freeBooleanCount];
    }
    ensureBooleanCapacity();
    return booleanCount++;
  }

  private int acquireIntSlot() {
    if (freeIntCount > 0) {
      return freeIntSlots[--freeIntCount];
    }
    ensureIntCapacity();
    return intCount++;
  }

  private int acquireLongSlot() {
    if (freeLongCount > 0) {
      return freeLongSlots[--freeLongCount];
    }
    ensureLongCapacity();
    return longCount++;
  }

  private int acquireFloatSlot() {
    if (freeFloatCount > 0) {
      return freeFloatSlots[--freeFloatCount];
    }
    ensureFloatCapacity();
    return floatCount++;
  }

  private int acquireDoubleSlot() {
    if (freeDoubleCount > 0) {
      return freeDoubleSlots[--freeDoubleCount];
    }
    ensureDoubleCapacity();
    return doubleCount++;
  }

  private int acquireBinarySlot() {
    if (freeBinaryCount > 0) {
      return freeBinarySlots[--freeBinaryCount];
    }
    ensureBinaryCapacity();
    return binaryCount++;
  }

  private void freeBooleanSlot(int slot) {
    freeBooleanSlots = pushFreeSlot(freeBooleanSlots, freeBooleanCount, slot);
    freeBooleanCount++;
  }

  private void freeIntSlot(int slot) {
    freeIntSlots = pushFreeSlot(freeIntSlots, freeIntCount, slot);
    freeIntCount++;
  }

  private void freeLongSlot(int slot) {
    freeLongSlots = pushFreeSlot(freeLongSlots, freeLongCount, slot);
    freeLongCount++;
  }

  private void freeFloatSlot(int slot) {
    freeFloatSlots = pushFreeSlot(freeFloatSlots, freeFloatCount, slot);
    freeFloatCount++;
  }

  private void freeDoubleSlot(int slot) {
    freeDoubleSlots = pushFreeSlot(freeDoubleSlots, freeDoubleCount, slot);
    freeDoubleCount++;
  }

  private void freeBinarySlot(int slot) {
    freeBinarySlots = pushFreeSlot(freeBinarySlots, freeBinaryCount, slot);
    freeBinaryCount++;
  }

  private static int[] pushFreeSlot(int[] freeSlots, int freeCount, int slot) {
    if (freeCount == freeSlots.length) {
      freeSlots = Arrays.copyOf(freeSlots, computeNewCapacity(freeSlots.length, freeCount + 1));
    }
    freeSlots[freeCount] = slot;
    return freeSlots;
  }

  /** Detaches the shared value arrays of a view before mutating them. */
  private void ensureExclusiveValues() {
    if (!shared) {
      return;
    }
    shared = false;
    booleanValues = Arrays.copyOf(booleanValues, booleanValues.length);
    intValues = Arrays.copyOf(intValues, intValues.length);
    longValues = Arrays.copyOf(longValues, longValues.length);
    floatValues = Arrays.copyOf(floatValues, floatValues.length);
    doubleValues = Arrays.copyOf(doubleValues, doubleValues.length);
    binaryValues = Arrays.copyOf(binaryValues, binaryValues.length);
    freeBooleanSlots = Arrays.copyOf(freeBooleanSlots, freeBooleanSlots.length);
    freeIntSlots = Arrays.copyOf(freeIntSlots, freeIntSlots.length);
    freeLongSlots = Arrays.copyOf(freeLongSlots, freeLongSlots.length);
    freeFloatSlots = Arrays.copyOf(freeFloatSlots, freeFloatSlots.length);
    freeDoubleSlots = Arrays.copyOf(freeDoubleSlots, freeDoubleSlots.length);
    freeBinarySlots = Arrays.copyOf(freeBinarySlots, freeBinarySlots.length);
    long payload = 0;
    for (Binary value : binaryValues) {
      if (value != null) {
        payload += value.ramBytesUsed();
      }
    }
    binaryPayloadBytes = payload;
    updateRetainedSize();
  }

  /**
   * Returns a column with the selected positions in the given order. The value arrays are shared
   * and only the {@code types}/{@code offsets} ids are remapped, like DictionaryColumn.
   */
  public VariantArray getPositions(int[] positions, int offset, int length) {
    return getPositions(0, positions, offset, length);
  }

  /** Like {@link #getPositions(int[], int, int)} with {@code baseOffset} added to each position. */
  public VariantArray getPositions(int baseOffset, int[] positions, int offset, int length) {
    byte[] newTypes = new byte[length];
    int[] newOffsets = new int[length];
    for (int i = 0; i < length; i++) {
      int position = baseOffset + positions[offset + i];
      newTypes[i] = types[position];
      newOffsets[i] = offsets[position];
    }
    return new VariantArray(length, newTypes, newOffsets, this);
  }

  /** Copies the selected positions into a compact array with only the referenced values. */
  public VariantArray copyPositions(int[] positions, int offset, int length) {
    return copyPositions(0, positions, offset, length);
  }

  /**
   * Like {@link #copyPositions(int[], int, int)} with {@code baseOffset} added to each position.
   */
  public VariantArray copyPositions(int baseOffset, int[] positions, int offset, int length) {
    return compactCopy(baseOffset, positions, offset, length);
  }

  /** Copies a contiguous range into a compact array with only the referenced values. */
  public VariantArray copyRegion(int positionOffset, int length) {
    return compactCopy(0, null, positionOffset, length);
  }

  /** Copies this array, keeping at most {@code newLength} positions. */
  public VariantArray copyOf(int newLength) {
    if (newLength < 0) {
      throw new IllegalArgumentException(
          Messages.format("error.read.col_negative_argument", "newLength", newLength));
    }
    int keep = Math.min(positionCount, newLength);
    VariantArray copy = copyRegion(0, keep);
    if (newLength > keep) {
      copy.ensurePositionCapacity(newLength);
    }
    return copy;
  }

  private VariantArray compactCopy(int baseOffset, int[] positions, int offset, int length) {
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
      int position =
          positions == null ? baseOffset + offset + i : baseOffset + positions[offset + i];
      if (isUnset(position)) {
        continue;
      }
      TSDataType type = typeAt(position);
      newTypes[i] = types[position];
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
      int position =
          positions == null ? baseOffset + offset + i : baseOffset + positions[offset + i];
      if (isUnset(position)) {
        continue;
      }
      int valueIndex = valueIndex(position);
      TSDataType type = typeAt(position);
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
        length,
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
  public void reverse(int start, int length) {
    int i = start;
    int j = start + length - 1;
    while (i < j) {
      byte typeTmp = types[i];
      types[i] = types[j];
      types[j] = typeTmp;

      int offsetTmp = offsets[i];
      offsets[i] = offsets[j];
      offsets[j] = offsetTmp;

      i++;
      j--;
    }
  }

  /** Clears all positions without reallocating. */
  public void reset() {
    ensureExclusiveValues();
    Arrays.fill(types, 0, positionCount, UNSET_TYPE);
    for (int i = 0; i < binaryCount; i++) {
      Binary value = binaryValues[i];
      if (value != null) {
        binaryValues[i] = null;
      }
    }
    binaryPayloadBytes = 0;
    positionCount = 0;
    booleanCount = 0;
    intCount = 0;
    longCount = 0;
    floatCount = 0;
    doubleCount = 0;
    binaryCount = 0;
    freeBooleanCount = 0;
    freeIntCount = 0;
    freeLongCount = 0;
    freeFloatCount = 0;
    freeDoubleCount = 0;
    freeBinaryCount = 0;
    nullCount = 0;
    updateRetainedSize();
  }

  public long getRetainedSizeInBytes() {
    return retainedSizeInBytes;
  }

  public long getSizeInBytes() {
    return getSizeInBytes(0, positionCount);
  }

  public long getSizeInBytes(int start, int length) {
    long size = (long) length * (Byte.BYTES + Integer.BYTES);
    for (int position = start; position < start + length; position++) {
      if (!isUnset(position)) {
        size += payloadSize(position);
      }
    }
    return size;
  }

  /** Returns the compacted in-memory size of the value at {@code position}; 0 for a null. */
  public long getValueSizeInBytes(int position) {
    if (isUnset(position)) {
      return 0;
    }
    TSDataType type = typeAt(position);
    return switch (type) {
      case BOOLEAN -> Byte.BYTES;
      case INT32, DATE, FLOAT -> Integer.BYTES;
      case INT64, TIMESTAMP, DOUBLE -> Long.BYTES;
      case TEXT, STRING, BLOB -> binaryValues[valueIndex(position)].ramBytesUsed();
      default -> throw unsupportedType(type);
    };
  }

  /** Estimates the retained memory size of a variant array with {@code capacity} positions. */
  public static long estimateRetainedSize(int capacity) {
    return INSTANCE_SIZE
        + RamUsageEstimator.sizeOfByteArray(capacity)
        + RamUsageEstimator.sizeOfIntArray(capacity);
  }

  private void updateRetainedSize() {
    retainedSizeInBytes =
        INSTANCE_SIZE
            + RamUsageEstimator.sizeOfByteArray(types.length)
            + RamUsageEstimator.sizeOfIntArray(offsets.length)
            + RamUsageEstimator.sizeOfBooleanArray(booleanValues.length)
            + RamUsageEstimator.sizeOfIntArray(intValues.length)
            + RamUsageEstimator.sizeOfLongArray(longValues.length)
            + RamUsageEstimator.sizeOfFloatArray(floatValues.length)
            + RamUsageEstimator.sizeOfDoubleArray(doubleValues.length)
            + RamUsageEstimator.sizeOfObjectArray(binaryValues.length)
            + RamUsageEstimator.sizeOfIntArray(freeBooleanSlots.length)
            + RamUsageEstimator.sizeOfIntArray(freeIntSlots.length)
            + RamUsageEstimator.sizeOfIntArray(freeLongSlots.length)
            + RamUsageEstimator.sizeOfIntArray(freeFloatSlots.length)
            + RamUsageEstimator.sizeOfIntArray(freeDoubleSlots.length)
            + RamUsageEstimator.sizeOfIntArray(freeBinarySlots.length)
            + binaryPayloadBytes;
  }

  /** Returns whether the values at the two positions have the same actual type and value. */
  public boolean strictValuesEqual(int thisPos, VariantArray that, int thatPos) {
    boolean thisIsNull = isUnset(thisPos);
    boolean thatIsNull = that.isUnset(thatPos);
    if (thisIsNull || thatIsNull) {
      return thisIsNull == thatIsNull;
    }
    if (types[thisPos] != that.types[thatPos]) {
      return false;
    }
    int leftIndex = offsets[thisPos];
    int rightIndex = that.offsets[thatPos];
    TSDataType type = typeAt(thisPos);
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

  /** Returns whether two arrays are equal in the first {@code rowSize} positions. */
  public static boolean arrayEquals(VariantArray left, VariantArray right, int rowSize) {
    if (left == null || right == null) {
      return false;
    }
    if (rowSize < 0 || left.types.length < rowSize || right.types.length < rowSize) {
      return false;
    }
    for (int i = 0; i < rowSize; i++) {
      if (!left.strictValuesEqual(i, right, i)) {
        return false;
      }
    }
    return true;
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
      if (!isUnset(i)) {
        size = Math.addExact(size, payloadSize(i));
      }
    }
    return size;
  }

  private int payloadSize(int position) {
    TSDataType type = typeAt(position);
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
    serialize(stream, 0, rowSize);
  }

  /** Serializes positions {@code [arrayOffset, arrayOffset + positionCount)} to {@code stream}. */
  public void serialize(DataOutputStream stream, int arrayOffset, int positionCount)
      throws IOException {
    int end = arrayOffset + positionCount;
    for (int i = arrayOffset; i < end; i++) {
      byte tag = types[i];
      if (tag == UNSET_TYPE) {
        stream.writeByte(UNSET_TYPE);
        continue;
      }
      stream.writeByte(tag);
      int slot = offsets[i];
      TSDataType type = TSDataType.deserialize(tag);
      switch (type) {
        case BOOLEAN -> stream.writeByte(booleanValues[slot] ? 1 : 0);
        case INT32, DATE -> stream.writeInt(intValues[slot]);
        case INT64, TIMESTAMP -> stream.writeLong(longValues[slot]);
        case FLOAT -> stream.writeFloat(floatValues[slot]);
        case DOUBLE -> stream.writeDouble(doubleValues[slot]);
        case TEXT, STRING, BLOB -> {
          Binary binary = binaryValues[slot];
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
      byte tag = types[i];
      if (tag == UNSET_TYPE) {
        buffer.put(UNSET_TYPE);
        continue;
      }
      buffer.put(tag);
      int slot = offsets[i];
      TSDataType type = TSDataType.deserialize(tag);
      switch (type) {
        case BOOLEAN -> buffer.put((byte) (booleanValues[slot] ? 1 : 0));
        case INT32, DATE -> buffer.putInt(intValues[slot]);
        case INT64, TIMESTAMP -> buffer.putLong(longValues[slot]);
        case FLOAT -> buffer.putFloat(floatValues[slot]);
        case DOUBLE -> buffer.putDouble(doubleValues[slot]);
        case TEXT, STRING, BLOB -> {
          Binary binary = binaryValues[slot];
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
    int startPosition = buffer.position();
    int booleanCount = 0;
    int intCount = 0;
    int longCount = 0;
    int floatCount = 0;
    int doubleCount = 0;
    int binaryCount = 0;
    // First pass: validate the layout and count values per type for exact allocation.
    for (int i = 0; i < rowSize; i++) {
      byte tag = buffer.get();
      if (tag == UNSET_TYPE) {
        continue;
      }
      switch (TSDataType.deserialize(tag)) {
        case BOOLEAN -> {
          buffer.get();
          booleanCount++;
        }
        case INT32, DATE -> {
          buffer.getInt();
          intCount++;
        }
        case INT64, TIMESTAMP -> {
          buffer.getLong();
          longCount++;
        }
        case FLOAT -> {
          buffer.getFloat();
          floatCount++;
        }
        case DOUBLE -> {
          buffer.getDouble();
          doubleCount++;
        }
        case TEXT, STRING, BLOB -> {
          int length = buffer.getInt();
          if (length < 0 || length > buffer.remaining()) {
            throw new IllegalArgumentException(
                Messages.format(
                    "error.read.col_variant_invalid_binary_length", length, buffer.remaining()));
          }
          buffer.position(buffer.position() + length);
          binaryCount++;
        }
        default -> throw unsupportedType(TSDataType.deserialize(tag));
      }
    }

    byte[] types = new byte[rowSize];
    Arrays.fill(types, UNSET_TYPE);
    int[] offsets = new int[rowSize];
    boolean[] booleanValues = new boolean[booleanCount];
    int[] intValues = new int[intCount];
    long[] longValues = new long[longCount];
    float[] floatValues = new float[floatCount];
    double[] doubleValues = new double[doubleCount];
    Binary[] binaryValues = new Binary[binaryCount];
    booleanCount = 0;
    intCount = 0;
    longCount = 0;
    floatCount = 0;
    doubleCount = 0;
    binaryCount = 0;

    buffer.position(startPosition);
    for (int i = 0; i < rowSize; i++) {
      byte tag = buffer.get();
      if (tag == UNSET_TYPE) {
        offsets[i] = -1;
        continue;
      }
      types[i] = tag;
      switch (TSDataType.deserialize(tag)) {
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
        default -> throw unsupportedType(TSDataType.deserialize(tag));
      }
    }
    return new VariantArray(
        rowSize,
        types,
        offsets,
        booleanValues,
        intValues,
        longValues,
        floatValues,
        doubleValues,
        binaryValues,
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
    VariantArray array = new VariantArray(rowSize);
    for (int i = 0; i < rowSize; i++) {
      byte tag = stream.readByte();
      if (tag == UNSET_TYPE) {
        array.appendNull();
        continue;
      }
      TSDataType type = TSDataType.deserialize(tag);
      switch (type) {
        case BOOLEAN -> array.appendBoolean(stream.readByte() != 0);
        case INT32, DATE -> array.appendInt(type, stream.readInt());
        case INT64, TIMESTAMP -> array.appendLong(type, stream.readLong());
        case FLOAT -> array.appendFloat(stream.readFloat());
        case DOUBLE -> array.appendDouble(stream.readDouble());
        case TEXT, STRING, BLOB -> {
          int length = stream.readInt();
          if (length < 0 || length > MAX_ARRAY_SIZE) {
            throw new IllegalArgumentException(
                Messages.format("error.read.col_negative_argument", "length", length));
          }
          byte[] value = new byte[length];
          stream.readFully(value);
          Binary binary = new Binary(value);
          array.appendBinary(type, binary);
        }
        default -> throw unsupportedType(type);
      }
    }
    return array;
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
    if (minimumRequiredCapacity > MAX_ARRAY_SIZE) {
      throw new IllegalArgumentException(
          Messages.format("error.read.col_util_cannot_grow", MAX_ARRAY_SIZE));
    }
    long newCapacity = Math.max((long) currentCapacity * 2L, DEFAULT_CAPACITY);
    while (newCapacity < minimumRequiredCapacity) {
      newCapacity *= 2;
    }
    if (newCapacity > MAX_ARRAY_SIZE) {
      newCapacity = MAX_ARRAY_SIZE;
    }
    return (int) newCapacity;
  }

  /** Marks positions {@code [start, end)} as having no value. */
  public void setNull(int start, int end) {
    if (start < 0 || end < start) {
      throw new IllegalArgumentException(
          Messages.format("error.read.col_negative_argument", "start/end", start + "/" + end));
    }
    if (start == end) {
      return;
    }
    ensurePositionCapacity(end);
    ensureExclusiveValues();
    int existing = Math.min(end, positionCount);
    for (int i = start; i < existing; i++) {
      if (types[i] != UNSET_TYPE) {
        releaseSlot(i);
        nullCount++;
      }
    }
    if (end > positionCount) {
      nullCount += end - positionCount;
      positionCount = end;
    }
  }

  /** Marks {@code position} as having no value. */
  public void setNull(int position) {
    setNull(position, position + 1);
  }
}
