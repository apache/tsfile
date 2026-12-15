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
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.RamUsageEstimator;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.apache.tsfile.utils.VariantArray;

import java.util.Arrays;

/** A TsBlock column backed by a {@link VariantArray}. */
public class VariantColumn implements Column {

  private static final int INSTANCE_SIZE =
      (int) RamUsageEstimator.shallowSizeOfInstance(VariantColumn.class);

  private final VariantArray array;
  private final int arrayOffset;
  private int positionCount;
  private boolean[] valueIsNull;

  VariantColumn(VariantArray array, boolean[] valueIsNull) {
    this(array, valueIsNull, 0, array.getPositionCount());
  }

  private VariantColumn(
      VariantArray array, boolean[] valueIsNull, int arrayOffset, int positionCount) {
    this.positionCount = positionCount;
    this.array = array;
    this.valueIsNull = valueIsNull;
    this.arrayOffset = arrayOffset;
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

  /** Returns the actual type of the value at {@code position}. */
  TSDataType typeOf(int position) {
    return array.getType(arrayIndex(position));
  }

  @Override
  public boolean getBoolean(int position) {
    return array.getBoolean(arrayIndex(position));
  }

  @Override
  public int getInt(int position) {
    return array.getInt(arrayIndex(position));
  }

  @Override
  public long getLong(int position) {
    return array.getLong(arrayIndex(position));
  }

  @Override
  public float getFloat(int position) {
    return array.getFloat(arrayIndex(position));
  }

  @Override
  public double getDouble(int position) {
    return array.getDouble(arrayIndex(position));
  }

  @Override
  public Binary getBinary(int position) {
    return array.getBinary(arrayIndex(position));
  }

  @Override
  public Object getObject(int position) {
    return array.getObject(arrayIndex(position));
  }

  @Override
  public TsPrimitiveType getTsPrimitiveType(int position) {
    return array.getTsPrimitiveType(arrayIndex(position));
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
      return array.valuesEqual(arrayOffset + thisPos, variant.array, variant.arrayOffset + thatPos);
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
    int index = arrayIndex(position);
    return valueIsNull != null && valueIsNull[index];
  }

  @Override
  public boolean[] isNull() {
    return copyNulls(0, getPositionCount());
  }

  private boolean[] copyNulls(int start, int length) {
    return valueIsNull == null
        ? new boolean[length]
        : Arrays.copyOfRange(valueIsNull, arrayOffset + start, arrayOffset + start + length);
  }

  @Override
  public void setNull(int start, int end) {
    ColumnUtil.checkValidRegion(positionCount, start, end - start);
    if (valueIsNull == null) {
      valueIsNull = new boolean[array.getPositionCount()];
    }
    Arrays.fill(valueIsNull, arrayOffset + start, arrayOffset + end, true);
  }

  @Override
  public int getPositionCount() {
    return positionCount;
  }

  @Override
  public long getRetainedSizeInBytes() {
    return INSTANCE_SIZE + array.getRetainedSizeInBytes() + RamUsageEstimator.sizeOf(valueIsNull);
  }

  @Override
  public long getSizeInBytes() {
    ColumnUtil.checkValidRegion(array.getPositionCount(), arrayOffset, positionCount);
    return array.getSizeInBytes(arrayOffset, positionCount)
        + (mayHaveNull() ? getPositionCount() : 0);
  }

  @Override
  public Column getRegion(int positionOffset, int length) {
    ColumnUtil.checkValidRegion(positionCount, positionOffset, length);
    return length == positionCount
        ? this
        : new VariantColumn(array, valueIsNull, arrayOffset + positionOffset, length);
  }

  @Override
  public Column getRegionCopy(int positionOffset, int length) {
    ColumnUtil.checkValidRegion(positionCount, positionOffset, length);
    return new VariantColumn(
        array.copyRegion(arrayOffset + positionOffset, length),
        mayHaveNull() ? copyNulls(positionOffset, length) : null);
  }

  @Override
  public Column subColumn(int fromIndex) {
    if (fromIndex > positionCount) {
      throw new IllegalArgumentException(Messages.get("error.read.col_from_index_invalid"));
    }
    return getRegion(fromIndex, positionCount - fromIndex);
  }

  @Override
  public Column subColumnCopy(int fromIndex) {
    if (fromIndex > positionCount) {
      throw new IllegalArgumentException(Messages.get("error.read.col_from_index_invalid"));
    }
    return getRegionCopy(fromIndex, positionCount - fromIndex);
  }

  @Override
  public Column getPositions(int[] positions, int offset, int length) {
    return selectPositions(positions, offset, length, false);
  }

  @Override
  public Column copyPositions(int[] positions, int offset, int length) {
    return selectPositions(positions, offset, length, true);
  }

  private Column selectPositions(int[] positions, int offset, int length, boolean copy) {
    ColumnUtil.checkArrayRange(positions, offset, length);
    int[] indexes = arrayOffset == 0 ? positions : new int[length];
    boolean[] nulls = mayHaveNull() ? new boolean[length] : null;
    for (int index = 0; index < length; index++) {
      int absolute = arrayIndex(positions[offset + index]);
      if (arrayOffset != 0) {
        indexes[index] = absolute;
      }
      if (nulls != null) {
        nulls[index] = valueIsNull[absolute];
      }
    }
    int start = arrayOffset == 0 ? offset : 0;
    VariantArray selected =
        copy
            ? array.copyPositions(indexes, start, length)
            : array.getPositions(indexes, start, length);
    return new VariantColumn(selected, nulls);
  }

  @Override
  public void reverse() {
    ColumnUtil.checkValidRegion(array.getPositionCount(), arrayOffset, positionCount);
    array.reverse(arrayOffset, positionCount);
    if (valueIsNull != null) {
      int left = arrayOffset;
      int right = arrayOffset + getPositionCount() - 1;
      while (left < right) {
        boolean previous = valueIsNull[left];
        valueIsNull[left++] = valueIsNull[right];
        valueIsNull[right--] = previous;
      }
    }
  }

  @Override
  public int getInstanceSize() {
    return INSTANCE_SIZE;
  }

  @Override
  public void setPositionCount(int count) {
    ColumnUtil.checkValidRegion(array.getPositionCount(), arrayOffset, count);
    positionCount = count;
  }
}
