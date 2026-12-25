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
import org.apache.tsfile.i18n.Messages;
import org.apache.tsfile.read.common.type.VariantType;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.RamUsageEstimator;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.apache.tsfile.utils.VariantArray;

import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Arrays;

/**
 * A TsBlock column backed by a {@link VariantArray}. Null positions are recorded in {@code
 * valueIsNull}, like the other {@link Column} implementations; when an array already has vacant
 * rows they initialize the mask so such arrays can be wrapped directly.
 */
public class VariantColumn implements Column {

  private static final int INSTANCE_SIZE =
      (int) RamUsageEstimator.shallowSizeOfInstance(VariantColumn.class);
  private static final int ARRAY_INSTANCE_SIZE =
      (int) RamUsageEstimator.shallowSizeOfInstance(VariantArray.class);
  public static final int SHALLOW_SIZE_IN_BYTES_PER_POSITION = Byte.BYTES + Integer.BYTES;

  private final VariantArray array;
  private final int arrayOffset;
  private int positionCount;
  // Indexed by absolute array position; a view shares the same mask.
  private boolean[] valueIsNull;
  // A view reuses the measured value bytes of the column they were measured on.
  private long measuredValueSizeInBytes;
  private int measuredPositionCount;

  public VariantColumn(VariantArray array, int positionCount) {
    this(array, 0, positionCount, deriveNulls(array, positionCount), null);
  }

  /**
   * Creates a column backed by {@code array} with the given null mask, which may be {@code null}
   * when the column has no nulls.
   */
  public VariantColumn(VariantArray array, int positionCount, boolean[] valueIsNull) {
    this(array, 0, positionCount, valueIsNull, null);
  }

  /**
   * Creates a view of {@code other} sharing its array and null mask.
   */
  protected VariantColumn(VariantColumn other) {
    this(other.array, other.arrayOffset, other.positionCount, other.valueIsNull, other);
  }

  private VariantColumn(
      VariantArray array,
      int arrayOffset,
      int positionCount,
      boolean[] valueIsNull,
      VariantColumn parent) {
    if (array == null) {
      throw new IllegalArgumentException(Messages.get("error.read.col_array_null"));
    }
    if (arrayOffset < 0) {
      throw new IllegalArgumentException(Messages.get("error.read.col_array_offset_negative"));
    }
    if (positionCount < 0) {
      throw new IllegalArgumentException(Messages.get("error.read.col_position_count_negative"));
    }
    if (array.capacity() - arrayOffset < positionCount) {
      throw new IllegalArgumentException(Messages.get("error.read.col_values_length_lt_position"));
    }
    if (valueIsNull != null && valueIsNull.length - arrayOffset < positionCount) {
      throw new IllegalArgumentException(Messages.get("error.read.col_isnull_length_lt_position"));
    }
    this.array = array;
    this.arrayOffset = arrayOffset;
    this.positionCount = positionCount;
    if (parent == null) {
      this.valueIsNull = valueIsNull;
      this.measuredPositionCount = positionCount;
      this.measuredValueSizeInBytes = measureValueSize(arrayOffset, arrayOffset + positionCount);
    } else {
      this.valueIsNull = parent.valueIsNull;
      this.measuredPositionCount = parent.measuredPositionCount;
      this.measuredValueSizeInBytes = parent.measuredValueSizeInBytes;
    }
  }

  private static boolean[] deriveNulls(VariantArray array, int positionCount) {
    if (array == null || positionCount <= 0 || positionCount > array.capacity()) {
      // Invalid input is reported by the constructor.
      return null;
    }
    boolean[] nulls = null;
    for (int i = 0; i < positionCount; i++) {
      if (array.getValueType(i) == null) {
        if (nulls == null) {
          nulls = new boolean[array.capacity()];
        }
        nulls[i] = true;
      }
    }
    return nulls;
  }

  private static long valueSizeInBytes(VariantArray array, int row, TSDataType type) {
    return switch (type) {
      case TEXT, STRING, BLOB, OBJECT -> array.getBinary(row).ramBytesUsed();
      default -> array.valueSize(row);
    };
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
    throw new UnsupportedOperationException(
        Messages.format("error.common.unsupported_cast", getDataType(), type));
  }

  private int arrayIndex(int position) {
    ColumnUtil.checkValidPosition(position, positionCount);
    return arrayOffset + position;
  }

  /** Returns the actual type of the value at {@code position}, or {@code null} if it is vacant. */
  public TSDataType getType(int position) {
    return array.getValueType(arrayIndex(position));
  }

  @Override
  public boolean getBoolean(int position) {
    return array.getBoolean(arrayIndex(position));
  }

  // Numeric getters convert any numeric logical type; getBinary also converts scalars to text.
  @Override
  public int getInt(int position) {
    return array.getAsInt(arrayIndex(position));
  }

  @Override
  public long getLong(int position) {
    return array.getAsLong(arrayIndex(position));
  }

  @Override
  public float getFloat(int position) {
    return array.getAsFloat(arrayIndex(position));
  }

  @Override
  public double getDouble(int position) {
    return array.getAsDouble(arrayIndex(position));
  }

  @Override
  public Binary getBinary(int position) {
    return array.getAsBinary(arrayIndex(position));
  }

  @Override
  public Object getObject(int position) {
    return array.getObject(arrayIndex(position));
  }

  @Override
  public TsPrimitiveType getTsPrimitiveType(int position) {
    return VariantType.toTsPrimitiveType(array, arrayIndex(position));
  }

  @Override
  public boolean arePositionsEqual(int thisPos, Column that, int thatPos) {
    if (isNull(thisPos)) {
      return that.isNull(thatPos);
    }
    if (that.isNull(thatPos)) {
      return false;
    }
    if (that instanceof VariantColumn variant) {
      return array.positionEquals(
          arrayOffset + thisPos, variant.array, variant.arrayOffset + thatPos);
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
    return valueIsNull != null && valueIsNull[arrayIndex(position)];
  }

  @Override
  public boolean[] isNull() {
    if (valueIsNull == null) {
      boolean[] res = new boolean[positionCount];
      Arrays.fill(res, false);
      return res;
    }
    return valueIsNull;
  }

  @Override
  public void setNull(int start, int end) {
    ColumnUtil.checkValidRegion(array.capacity() - arrayOffset, start, end - start);
    if (start == end) {
      return;
    }
    if (valueIsNull == null) {
      valueIsNull = new boolean[array.capacity()];
    }
    int absStart = arrayOffset + start;
    int absEnd = arrayOffset + end;
    int visibleEnd = Math.min(absEnd, arrayOffset + positionCount);
    long removed = 0;
    for (int i = absStart; i < visibleEnd; i++) {
      removed += rowValueSize(i);
    }
    Arrays.fill(valueIsNull, absStart, absEnd, true);
    updateMeasuredSize(-removed);
  }

  /** Sets the value at {@code position}; {@code null} marks the position as null. */
  public void setValue(int position, TsPrimitiveType value) {
    if (value == null) {
      setNull(position, position + 1);
      return;
    }
    int index = arrayIndex(position);
    long previous = rowValueSize(index);
    array.setValue(index, value);
    clearNullAt(index);
    updateMeasuredSize(rowValueSize(index) - previous);
  }

  /** Copies the value at {@code sourceIndex} in {@code source} into {@code position}. */
  public void setValue(int position, Column source, int sourceIndex) {
    if (source.isNull(sourceIndex)) {
      setNull(position, position + 1);
      return;
    }
    int index = arrayIndex(position);
    long previous = rowValueSize(index);
    if (source instanceof VariantColumn variant) {
      array.copyFrom(variant.array, variant.arrayIndex(sourceIndex), index, 1);
    } else {
      array.setValue(index, source.getTsPrimitiveType(sourceIndex));
    }
    clearNullAt(index);
    updateMeasuredSize(rowValueSize(index) - previous);
  }

  private void clearNullAt(int index) {
    if (valueIsNull != null) {
      valueIsNull[index] = false;
    }
  }

  private long rowValueSize(int index) {
    if (valueIsNull != null && valueIsNull[index]) {
      return 0;
    }
    TSDataType type = array.getValueType(index);
    if (type == null) {
      return 0;
    }
    return valueSizeInBytes(array, index, type);
  }

  private long measureValueSize(int start, int end) {
    long size = 0;
    for (int i = start; i < end; i++) {
      size += rowValueSize(i);
    }
    return size;
  }

  private void updateMeasuredSize(long changedBytes) {
    if (measuredPositionCount == positionCount) {
      measuredValueSizeInBytes = Math.max(0L, measuredValueSizeInBytes + changedBytes);
    } else {
      // The cached measurement belongs to a different range; remeasure this column.
      measuredValueSizeInBytes = measureValueSize(arrayOffset, arrayOffset + positionCount);
      measuredPositionCount = positionCount;
    }
  }

  /** Copies the value at {@code position} into {@code target} at {@code targetIndex}. */
  public void copyValueTo(int position, VariantArray target, int targetIndex) {
    if (isNull(position)) {
      target.clear(targetIndex);
    } else {
      target.copyFrom(array, arrayOffset + position, targetIndex, 1);
    }
  }

  @Override
  public int getPositionCount() {
    return positionCount;
  }

  @Override
  public long getRetainedSizeInBytes() {
    return INSTANCE_SIZE + array.ramBytesUsed();
  }

  /** Shared regions estimate their value bytes using the average over the measured positions. */
  @Override
  public long getSizeInBytes() {
    long shallowSize =
        INSTANCE_SIZE
            + ARRAY_INSTANCE_SIZE
            + (long) positionCount * SHALLOW_SIZE_IN_BYTES_PER_POSITION;
    if (positionCount == 0 || measuredPositionCount == 0) {
      return shallowSize;
    }
    if (positionCount == measuredPositionCount) {
      return shallowSize + measuredValueSizeInBytes;
    }
    // Scale only the values. Dividing first avoids overflowing when the column is large.
    long bytesPerPosition = measuredValueSizeInBytes / measuredPositionCount;
    long remainder = measuredValueSizeInBytes % measuredPositionCount;
    return shallowSize
        + bytesPerPosition * positionCount
        + remainder * positionCount / measuredPositionCount;
  }

  @Override
  public Column getRegion(int positionOffset, int length) {
    ColumnUtil.checkValidRegion(positionCount, positionOffset, length);
    return length == positionCount
        ? this
        : new VariantColumn(array, arrayOffset + positionOffset, length, valueIsNull, this);
  }

  @Override
  public Column getRegionCopy(int positionOffset, int length) {
    ColumnUtil.checkValidRegion(positionCount, positionOffset, length);
    int from = arrayOffset + positionOffset;
    VariantArray copied = array.copyOfRange(from, from + length);
    return new VariantColumn(copied, 0, length, copyNulls(from, length), null);
  }

  private boolean[] copyNulls(int from, int length) {
    if (valueIsNull == null) {
      return null;
    }
    return Arrays.copyOfRange(valueIsNull, from, from + length);
  }

  @Override
  public Column subColumn(int fromIndex) {
    if (fromIndex < 0 || fromIndex > positionCount) {
      throw new IllegalArgumentException(Messages.get("error.read.col_from_index_invalid"));
    }
    return getRegion(fromIndex, positionCount - fromIndex);
  }

  @Override
  public Column subColumnCopy(int fromIndex) {
    if (fromIndex < 0 || fromIndex > positionCount) {
      throw new IllegalArgumentException(Messages.get("error.read.col_from_index_invalid"));
    }
    return getRegionCopy(fromIndex, positionCount - fromIndex);
  }

  @Override
  public Column getPositions(int[] positions, int offset, int length) {
    return selectPositions(positions, offset, length);
  }

  @Override
  public Column copyPositions(int[] positions, int offset, int length) {
    return selectPositions(positions, offset, length);
  }

  private Column selectPositions(int[] positions, int offset, int length) {
    ColumnUtil.checkArrayRange(positions, offset, length);
    for (int i = 0; i < length; i++) {
      ColumnUtil.checkValidPosition(positions[offset + i], positionCount);
    }
    VariantArray selected = array.copyPositions(arrayOffset, positions, offset, length);
    boolean[] selectedNulls = null;
    if (valueIsNull != null) {
      selectedNulls = new boolean[length];
      for (int i = 0; i < length; i++) {
        selectedNulls[i] = valueIsNull[arrayOffset + positions[offset + i]];
      }
    }
    return new VariantColumn(selected, 0, length, selectedNulls, null);
  }

  @Override
  public void reverse() {
    for (int i = 0, j = positionCount - 1; i < j; i++, j--) {
      array.swap(arrayOffset + i, arrayOffset + j);
      if (valueIsNull != null) {
        boolean tmp = valueIsNull[arrayOffset + i];
        valueIsNull[arrayOffset + i] = valueIsNull[arrayOffset + j];
        valueIsNull[arrayOffset + j] = tmp;
      }
    }
  }

  /** Serializes this column using the block format of {@link VariantArray}. */
  public void serialize(DataOutputStream output) throws IOException {
    array.serialize(arrayOffset, positionCount, i -> isNullAtAbsolute(arrayOffset + i), output);
  }

  private boolean isNullAtAbsolute(int absoluteIndex) {
    return valueIsNull != null && valueIsNull[absoluteIndex];
  }

  @Override
  public int getInstanceSize() {
    return INSTANCE_SIZE;
  }

  @Override
  public void setPositionCount(int count) {
    ColumnUtil.checkValidRegion(array.capacity(), arrayOffset, count);
    if (count == 0) {
      measuredValueSizeInBytes = 0;
      measuredPositionCount = 0;
    } else if (count > positionCount && positionCount == measuredPositionCount) {
      // Rows are appended in place and only [positionCount, count) is newly published.
      measuredValueSizeInBytes +=
          measureValueSize(arrayOffset + positionCount, arrayOffset + count);
      measuredPositionCount = count;
    } else {
      measuredValueSizeInBytes = measureValueSize(arrayOffset, arrayOffset + count);
      measuredPositionCount = count;
    }
    positionCount = count;
  }
}
