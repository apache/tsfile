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

/**
 * A TsBlock column backed by a {@link VariantArray}. A position is null when its array row is
 * vacant ({@link VariantArray#getValueType(int)} returns {@code null}), so the array is the single
 * source of nullness.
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
  // Shared by a column and its region views so setNull is visible to all of them.
  private final boolean[] mayHaveNull;
  // A view reuses the measured value bytes of the column they were measured on. In-place
  // updates keep these in sync like BinaryColumn does for setNull and setPositionCount.
  private long measuredValueSizeInBytes;
  private int measuredPositionCount;

  public VariantColumn(VariantArray array, int positionCount) {
    this(array, 0, positionCount, null);
  }

  private VariantColumn(
      VariantArray array, int arrayOffset, int positionCount, VariantColumn parent) {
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
    this.array = array;
    this.arrayOffset = arrayOffset;
    this.positionCount = positionCount;
    if (parent == null) {
      boolean hasNull = false;
      long valueSize = 0;
      for (int i = arrayOffset; i < arrayOffset + positionCount; i++) {
        TSDataType type = array.getValueType(i);
        if (type == null) {
          hasNull = true;
        } else {
          valueSize += valueSizeInBytes(array, i, type);
        }
      }
      this.mayHaveNull = new boolean[] {hasNull};
      this.measuredPositionCount = positionCount;
      this.measuredValueSizeInBytes = valueSize;
    } else {
      this.mayHaveNull = parent.mayHaveNull;
      this.measuredPositionCount = parent.measuredPositionCount;
      this.measuredValueSizeInBytes = parent.measuredValueSizeInBytes;
    }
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

  /** Returns the actual type of the value at {@code position}, or {@code null} if it is null. */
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
    return mayHaveNull[0];
  }

  @Override
  public boolean isNull(int position) {
    return array.getValueType(arrayIndex(position)) == null;
  }

  @Override
  public boolean[] isNull() {
    boolean[] nulls = new boolean[positionCount];
    for (int i = 0; i < positionCount; i++) {
      nulls[i] = array.getValueType(arrayOffset + i) == null;
    }
    return nulls;
  }

  @Override
  public void setNull(int start, int end) {
    ColumnUtil.checkValidRegion(array.capacity() - arrayOffset, start, end - start);
    if (start == end) {
      return;
    }
    int absStart = arrayOffset + start;
    int absEnd = arrayOffset + end;
    int visibleEnd = Math.min(absEnd, arrayOffset + positionCount);
    long removed = 0;
    for (int i = absStart; i < visibleEnd; i++) {
      removed += rowValueSize(i);
    }
    for (int i = absStart; i < absEnd; i++) {
      array.clear(i);
    }
    mayHaveNull[0] = true;
    updateMeasuredSize(-removed);
  }

  /** Sets the value at {@code position}; {@code null} marks the position as null. */
  public void setValue(int position, TsPrimitiveType value) {
    int index = arrayIndex(position);
    long previous = rowValueSize(index);
    array.setValue(index, value);
    if (value == null) {
      mayHaveNull[0] = true;
    }
    updateMeasuredSize(rowValueSize(index) - previous);
  }

  /** Copies the value at {@code sourceIndex} in {@code source} into {@code position}. */
  public void setValue(int position, Column source, int sourceIndex) {
    int index = arrayIndex(position);
    long previous = rowValueSize(index);
    if (source.isNull(sourceIndex)) {
      array.clear(index);
      mayHaveNull[0] = true;
    } else if (source instanceof VariantColumn variant) {
      array.copyFrom(variant.array, variant.arrayIndex(sourceIndex), index, 1);
    } else {
      array.setValue(index, source.getTsPrimitiveType(sourceIndex));
    }
    updateMeasuredSize(rowValueSize(index) - previous);
  }

  private long rowValueSize(int index) {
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
    int index = arrayIndex(position);
    if (array.getValueType(index) == null) {
      target.clear(targetIndex);
    } else {
      target.copyFrom(array, index, targetIndex, 1);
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
        : new VariantColumn(array, arrayOffset + positionOffset, length, this);
  }

  @Override
  public Column getRegionCopy(int positionOffset, int length) {
    ColumnUtil.checkValidRegion(positionCount, positionOffset, length);
    return new VariantColumn(
        array.copyOfRange(arrayOffset + positionOffset, arrayOffset + positionOffset + length),
        length);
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
    return new VariantColumn(selected, length);
  }

  @Override
  public void reverse() {
    for (int i = 0, j = positionCount - 1; i < j; i++, j--) {
      array.swap(arrayOffset + i, arrayOffset + j);
    }
  }

  /** Serializes this column using the block format of {@link VariantArray}. */
  public void serialize(DataOutputStream output) throws IOException {
    array.serialize(
        arrayOffset, positionCount, i -> array.getValueType(arrayOffset + i) == null, output);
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
