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

import java.io.DataOutputStream;
import java.io.IOException;

/**
 * A TsBlock column backed by a {@link VariantArray}. A position is null when its array position is
 * unset ({@link VariantArray#isUnset(int)}), so the type array is the single source of nullness.
 */
public class VariantColumn implements Column {

  private static final int INSTANCE_SIZE =
      (int) RamUsageEstimator.shallowSizeOfInstance(VariantColumn.class);

  private final VariantArray array;
  private final int arrayOffset;
  private int positionCount;

  public VariantColumn(VariantArray array, int positionCount) {
    this(array, 0, positionCount);
  }

  private VariantColumn(VariantArray array, int arrayOffset, int positionCount) {
    this.positionCount = positionCount;
    this.array = array;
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
    for (int i = arrayOffset; i < arrayOffset + positionCount; i++) {
      if (array.isUnset(i)) {
        return true;
      }
    }
    return false;
  }

  @Override
  public boolean isNull(int position) {
    return array.isUnset(arrayIndex(position));
  }

  @Override
  public boolean[] isNull() {
    boolean[] nulls = new boolean[positionCount];
    for (int i = 0; i < positionCount; i++) {
      nulls[i] = array.isUnset(arrayOffset + i);
    }
    return nulls;
  }

  @Override
  public void setNull(int start, int end) {
    ColumnUtil.checkValidRegion(positionCount, start, end - start);
    array.setNull(arrayOffset + start, arrayOffset + end);
  }

  @Override
  public int getPositionCount() {
    return positionCount;
  }

  @Override
  public long getRetainedSizeInBytes() {
    return INSTANCE_SIZE + array.getRetainedSizeInBytes();
  }

  @Override
  public long getSizeInBytes() {
    ColumnUtil.checkValidRegion(array.getPositionCount(), arrayOffset, positionCount);
    return array.getSizeInBytes(arrayOffset, positionCount);
  }

  @Override
  public Column getRegion(int positionOffset, int length) {
    ColumnUtil.checkValidRegion(positionCount, positionOffset, length);
    return length == positionCount
        ? this
        : new VariantColumn(array, arrayOffset + positionOffset, length);
  }

  @Override
  public Column getRegionCopy(int positionOffset, int length) {
    ColumnUtil.checkValidRegion(positionCount, positionOffset, length);
    return new VariantColumn(array.copyRegion(arrayOffset + positionOffset, length), length);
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
    for (int index = 0; index < length; index++) {
      int absolute = arrayIndex(positions[offset + index]);
      if (arrayOffset != 0) {
        indexes[index] = absolute;
      }
    }
    int start = arrayOffset == 0 ? offset : 0;
    VariantArray selected =
        copy
            ? array.copyPositions(indexes, start, length)
            : array.getPositions(indexes, start, length);
    return new VariantColumn(selected, length);
  }

  @Override
  public void reverse() {
    ColumnUtil.checkValidRegion(array.getPositionCount(), arrayOffset, positionCount);
    array.reverse(arrayOffset, positionCount);
  }

  /** Serializes this column using the columnar format of {@link VariantArray}. */
  public void serialize(DataOutputStream output) throws IOException {
    array.serialize(output, arrayOffset, positionCount);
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
