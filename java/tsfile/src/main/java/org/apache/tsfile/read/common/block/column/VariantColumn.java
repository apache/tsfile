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

import java.util.Arrays;
import java.util.Objects;

/**
 * A scan has one physical type per device, so it needs no per-row tags. Merged results use a dense
 * union of native columns. A negative tag denotes NULL.
 */
public final class VariantColumn implements Column {
  private static final int INSTANCE_SIZE =
      (int) RamUsageEstimator.shallowSizeOfInstance(VariantColumn.class);
  private final TSDataType physical;
  private final Column single;
  private final Column[] children;
  private final byte[] tags;
  private final int[] offsets;
  private int count;

  private VariantColumn(TSDataType physical, Column single) {
    this.physical = physical;
    this.single = single;
    children = null;
    tags = null;
    offsets = null;
  }

  VariantColumn(Column[] children, byte[] tags, int[] offsets) {
    this.children = children;
    this.tags = tags;
    this.offsets = offsets;
    count = tags.length;
    physical = null;
    single = null;
  }

  public static VariantColumn wrap(TSDataType type, Column column) {
    if (type == TSDataType.VARIANT || column.getDataType() == TSDataType.VARIANT) {
      throw new IllegalArgumentException(type.name());
    }
    return new VariantColumn(type, column);
  }

  /** Writable storage for the single-device scan only. */
  public static Column unwrap(Column column) {
    return column instanceof VariantColumn variant
        ? Objects.requireNonNull(variant.single)
        : column;
  }

  public TSDataType getValueType(int row) {
    if (isNull(row)) {
      return null;
    }
    return single != null ? physical : TSDataType.getTsDataType(tags[row]);
  }

  private Column child(int row) {
    return single != null ? single : children[tags[row]];
  }

  private int index(int row) {
    return single != null ? row : offsets[row];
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
    throw new UnsupportedOperationException(type.name());
  }

  @Override
  public boolean getBoolean(int row) {
    return child(row).getBoolean(index(row));
  }

  @Override
  public int getInt(int row) {
    return child(row).getInt(index(row));
  }

  @Override
  public long getLong(int row) {
    return child(row).getLong(index(row));
  }

  @Override
  public float getFloat(int row) {
    return child(row).getFloat(index(row));
  }

  @Override
  public double getDouble(int row) {
    return child(row).getDouble(index(row));
  }

  @Override
  public Binary getBinary(int row) {
    return child(row).getBinary(index(row));
  }

  @Override
  public Object getObject(int row) {
    return isNull(row) ? null : child(row).getObject(index(row));
  }

  @Override
  public TsPrimitiveType getTsPrimitiveType(int row) {
    TSDataType type = getValueType(row);
    if (type == null) {
      return null;
    }
    return switch (type) {
      case TIMESTAMP -> new TsPrimitiveType.TsLong(getLong(row), type);
      case STRING, BLOB, OBJECT -> new TsPrimitiveType.TsBinary(getBinary(row), type);
      default -> TsPrimitiveType.getByType(type, getObject(row));
    };
  }

  @Override
  public boolean arePositionsEqual(int row, Column other, int pos) {
    if (isNull(row) || other.isNull(pos)) {
      return isNull(row) && other.isNull(pos);
    }
    TSDataType type = other instanceof VariantColumn v ? v.getValueType(pos) : other.getDataType();
    return getValueType(row) == type && Objects.equals(getObject(row), other.getObject(pos));
  }

  @Override
  public boolean mayHaveNull() {
    return single == null || single.mayHaveNull();
  }

  @Override
  public boolean isNull(int row) {
    return single != null ? single.isNull(row) : tags[row] < 0;
  }

  @Override
  public boolean[] isNull() {
    boolean[] result = new boolean[getPositionCount()];
    for (int i = 0; i < result.length; i++) {
      result[i] = isNull(i);
    }
    return result;
  }

  @Override
  public void setNull(int start, int end) {
    if (single != null) {
      single.setNull(start, end);
    } else {
      Arrays.fill(tags, start, end, (byte) -1);
    }
  }

  @Override
  public int getPositionCount() {
    return single != null ? single.getPositionCount() : count;
  }

  @Override
  public void setPositionCount(int n) {
    if (single != null) {
      single.setPositionCount(n);
    } else {
      Objects.checkFromToIndex(0, n, tags.length);
      count = n;
    }
  }

  @Override
  public int getInstanceSize() {
    return INSTANCE_SIZE;
  }

  @Override
  public long getRetainedSizeInBytes() {
    if (single != null) {
      return INSTANCE_SIZE + single.getRetainedSizeInBytes();
    }
    long size =
        INSTANCE_SIZE
            + RamUsageEstimator.sizeOf(tags)
            + RamUsageEstimator.sizeOf(offsets)
            + RamUsageEstimator.shallowSizeOf(children);
    for (Column c : children) {
      if (c != null) {
        size += c.getRetainedSizeInBytes();
      }
    }
    return size;
  }

  @Override
  public long getSizeInBytes() {
    if (single != null) {
      return single.getSizeInBytes();
    }
    long size = 5L * count;
    for (Column c : children) {
      if (c != null) {
        size += c.getSizeInBytes();
      }
    }
    return size;
  }

  @Override
  public Column getRegion(int start, int length) {
    ColumnUtil.checkValidRegion(getPositionCount(), start, length);
    if (single != null) {
      return wrap(physical, single.getRegion(start, length));
    }
    return new VariantColumn(
        children,
        Arrays.copyOfRange(tags, start, start + length),
        Arrays.copyOfRange(offsets, start, start + length));
  }

  @Override
  public Column getRegionCopy(int start, int length) {
    ColumnUtil.checkValidRegion(getPositionCount(), start, length);
    VariantColumnBuilder out = new VariantColumnBuilder(null, length);
    for (int i = start; i < start + length; i++) {
      out.write(this, i);
    }
    return out.build();
  }

  @Override
  public Column subColumn(int start) {
    return getRegion(start, getPositionCount() - start);
  }

  @Override
  public Column subColumnCopy(int start) {
    return getRegionCopy(start, getPositionCount() - start);
  }

  @Override
  public Column getPositions(int[] positions, int offset, int length) {
    return copyPositions(positions, offset, length);
  }

  @Override
  public Column copyPositions(int[] positions, int offset, int length) {
    ColumnUtil.checkArrayRange(positions, offset, length);
    VariantColumnBuilder out = new VariantColumnBuilder(null, length);
    for (int i = offset; i < offset + length; i++) {
      ColumnUtil.checkValidPosition(positions[i], getPositionCount());
      out.write(this, positions[i]);
    }
    return out.build();
  }

  @Override
  public void reverse() {
    if (single != null) {
      single.reverse();
      return;
    }
    for (int i = 0, j = count - 1; i < j; i++, j--) {
      byte tag = tags[i];
      tags[i] = tags[j];
      tags[j] = tag;
      int offset = offsets[i];
      offsets[i] = offsets[j];
      offsets[j] = offset;
    }
  }

  @Override
  public void reset() {
    if (single != null) {
      single.reset();
    } else {
      count = 0;
    }
  }
}
