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
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.utils.RamUsageEstimator;
import org.apache.tsfile.utils.TsPrimitiveType;

import java.util.Arrays;

/** Collects positions from multiple devices into compact, type-specific child columns. */
public final class VariantColumnBuilder implements ColumnBuilder {
  private static final int INSTANCE_SIZE =
      (int) RamUsageEstimator.shallowSizeOfInstance(VariantColumnBuilder.class);
  private final ColumnBuilderStatus status;
  private final ColumnBuilder[] children = new ColumnBuilder[TSDataType.values().length];
  private byte[] tags;
  private int[] offsets;
  private int count;

  public VariantColumnBuilder(ColumnBuilderStatus status, int expectedEntries) {
    this.status = status;
    tags = new byte[expectedEntries];
    offsets = new int[expectedEntries];
  }

  private void append(byte tag, int offset) {
    if (count == tags.length) {
      int size = ColumnUtil.calculateNewArraySize(count);
      tags = Arrays.copyOf(tags, size);
      offsets = Arrays.copyOf(offsets, size);
    }
    tags[count] = tag;
    offsets[count++] = offset;
    if (status != null) {
      status.addBytes(Byte.BYTES + Integer.BYTES);
    }
  }

  private ColumnBuilder child(TSDataType type) {
    int tag = type.getType();
    if (children[tag] == null) {
      children[tag] =
          Type.fromTsDataType(type).createColumnBuilder(status, Math.min(64, tags.length));
    }
    return children[tag];
  }

  @Override
  public ColumnBuilder write(Column source, int row) {
    if (source.isNull(row)) {
      return appendNull();
    }
    TSDataType type =
        source instanceof VariantColumn variant ? variant.getValueType(row) : source.getDataType();
    ColumnBuilder builder = child(type);
    builder.write(source, row);
    append(type.getType(), builder.getPositionCount() - 1);
    return this;
  }

  @Override
  public ColumnBuilder writeTsPrimitiveType(TsPrimitiveType value) {
    if (value == null) {
      return appendNull();
    }
    TSDataType type = value.getDataType();
    ColumnBuilder builder = child(type);
    builder.writeTsPrimitiveType(value);
    append(type.getType(), builder.getPositionCount() - 1);
    return this;
  }

  @Override
  public ColumnBuilder appendNull() {
    append((byte) -1, 0);
    return this;
  }

  @Override
  public int getPositionCount() {
    return count;
  }

  @Override
  public TSDataType getDataType() {
    return TSDataType.VARIANT;
  }

  @Override
  public Column build() {
    Column[] values = new Column[children.length];
    for (int i = 0; i < values.length; i++) {
      if (children[i] != null) {
        values[i] = children[i].build();
      }
    }
    return new VariantColumn(values, Arrays.copyOf(tags, count), Arrays.copyOf(offsets, count));
  }

  @Override
  public long getRetainedSizeInBytes() {
    long size =
        INSTANCE_SIZE
            + RamUsageEstimator.sizeOf(tags)
            + RamUsageEstimator.sizeOf(offsets)
            + RamUsageEstimator.shallowSizeOf(children);
    for (ColumnBuilder b : children) {
      if (b != null) {
        size += b.getRetainedSizeInBytes();
      }
    }
    return size;
  }

  @Override
  public ColumnBuilder newColumnBuilderLike(ColumnBuilderStatus next) {
    return new VariantColumnBuilder(next, ColumnUtil.calculateBlockResetSize(count));
  }
}
