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

/** A TsBlock column backed by a {@link VariantArray}. */
public class VariantColumn implements Column {

  private static final int INSTANCE_SIZE =
      (int) RamUsageEstimator.shallowSizeOfInstance(VariantColumn.class);

  private final VariantArray array;

  public VariantColumn(VariantArray array) {
    this.array = array;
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

  /** Returns the actual type of the value at {@code position}. */
  TSDataType typeOf(int position) {
    return array.getType(position);
  }

  @Override
  public boolean getBoolean(int position) {
    return array.getBoolean(position);
  }

  @Override
  public int getInt(int position) {
    return array.getInt(position);
  }

  @Override
  public long getLong(int position) {
    return array.getLong(position);
  }

  @Override
  public float getFloat(int position) {
    return array.getFloat(position);
  }

  @Override
  public double getDouble(int position) {
    return array.getDouble(position);
  }

  @Override
  public Binary getBinary(int position) {
    return array.getBinary(position);
  }

  @Override
  public Object getObject(int position) {
    return array.getObject(position);
  }

  @Override
  public TsPrimitiveType getTsPrimitiveType(int position) {
    return array.getTsPrimitiveType(position);
  }

  @Override
  public boolean arePositionsEqual(int thisPos, Column that, int thatPos) {
    if (that instanceof VariantColumn variant) {
      return array.valuesEqual(thisPos, variant.array, thatPos);
    }
    if (isNull(thisPos)) {
      return that.isNull(thatPos);
    }
    if (that.isNull(thatPos)) {
      return false;
    }
    TsPrimitiveType thisValue = getTsPrimitiveType(thisPos);
    TsPrimitiveType thatValue = that.getTsPrimitiveType(thatPos);
    return thisValue.getDataType() == thatValue.getDataType() && thisValue.equals(thatValue);
  }

  @Override
  public boolean mayHaveNull() {
    return array.mayHaveNull();
  }

  @Override
  public boolean isNull(int position) {
    return array.isNull(position);
  }

  @Override
  public boolean[] isNull() {
    return array.isNullArray();
  }

  @Override
  public void setNull(int start, int end) {
    array.setNull(start, end);
  }

  @Override
  public int getPositionCount() {
    return array.getPositionCount();
  }

  @Override
  public long getRetainedSizeInBytes() {
    return INSTANCE_SIZE + array.getRetainedSizeInBytes();
  }

  @Override
  public long getSizeInBytes() {
    return array.getSizeInBytes();
  }

  @Override
  public Column getRegion(int positionOffset, int length) {
    VariantArray region = array.getRegion(positionOffset, length);
    return region == array ? this : new VariantColumn(region);
  }

  @Override
  public Column getRegionCopy(int positionOffset, int length) {
    return new VariantColumn(array.copyRegion(positionOffset, length));
  }

  @Override
  public Column subColumn(int fromIndex) {
    int positionCount = array.getPositionCount();
    if (fromIndex > positionCount) {
      throw new IllegalArgumentException(Messages.get("error.read.col_from_index_invalid"));
    }
    return getRegion(fromIndex, positionCount - fromIndex);
  }

  @Override
  public Column subColumnCopy(int fromIndex) {
    int positionCount = array.getPositionCount();
    if (fromIndex > positionCount) {
      throw new IllegalArgumentException(Messages.get("error.read.col_from_index_invalid"));
    }
    return getRegionCopy(fromIndex, positionCount - fromIndex);
  }

  @Override
  public Column getPositions(int[] positions, int offset, int length) {
    return new VariantColumn(array.getPositions(positions, offset, length));
  }

  @Override
  public Column copyPositions(int[] positions, int offset, int length) {
    return new VariantColumn(array.copyPositions(positions, offset, length));
  }

  @Override
  public void reverse() {
    array.reverse();
  }

  @Override
  public int getInstanceSize() {
    return INSTANCE_SIZE;
  }

  @Override
  public void setPositionCount(int count) {
    array.setPositionCount(count);
  }
}
