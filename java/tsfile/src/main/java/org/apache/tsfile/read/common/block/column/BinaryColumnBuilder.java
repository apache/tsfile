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
import org.apache.tsfile.i18n.Messages;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.RamUsageEstimator;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.apache.tsfile.write.UnSupportedDataTypeException;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;

import static java.lang.Math.max;
import static org.apache.tsfile.read.common.block.column.ColumnUtil.calculateBlockResetSize;
import static org.apache.tsfile.utils.RamUsageEstimator.sizeOf;

public class BinaryColumnBuilder implements ColumnBuilder, Binary.ValuesModificationListener {

  private static final long INSTANCE_SIZE =
      RamUsageEstimator.shallowSizeOfInstance(BinaryColumnBuilder.class);

  private final ColumnBuilderStatus columnBuilderStatus;
  public static final BinaryColumn NULL_VALUE_BLOCK =
      new BinaryColumn(0, 1, new boolean[] {true}, new Binary[1]);

  private boolean initialized;
  private final int initialEntryCount;

  private int positionCount;
  private boolean hasNullValue;
  private boolean hasNonNullValue;

  // it is assumed that these arrays are the same length
  private boolean[] valueIsNull = new boolean[0];
  private Binary[] values = new Binary[0];

  private long arraysRetainedSizeInBytes;
  private long binaryValuesRetainedSizeInBytes;
  private IdentitySet retainedBinaryValues;
  private volatile boolean binaryValuesDirty;

  public BinaryColumnBuilder(ColumnBuilderStatus columnBuilderStatus, int expectedEntries) {
    this.initialEntryCount = max(expectedEntries, 1);
    this.columnBuilderStatus = columnBuilderStatus;
    updateArraysDataSize();
  }

  @Override
  public int getPositionCount() {
    return positionCount;
  }

  @Override
  public ColumnBuilder writeBinary(Binary value) {
    updateBinaryValuesRetainedSizeIfNeeded();
    if (values.length <= positionCount) {
      growCapacity();
    }

    values[positionCount] = value;
    addBinaryValuesRetainedSize(value);

    hasNonNullValue = true;
    positionCount++;
    if (columnBuilderStatus != null) {
      long bytesToAdd =
          BinaryColumn.SHALLOW_SIZE_IN_BYTES_PER_POSITION
              + (value == null ? 0 : value.ramBytesUsed());
      columnBuilderStatus.addBytes((int) Math.min(bytesToAdd, Integer.MAX_VALUE));
    }
    return this;
  }

  /** Write an Object to the current entry, which should be the Binary type; */
  @Override
  public ColumnBuilder writeObject(Object value) {
    if (value instanceof Binary) {
      writeBinary((Binary) value);
      return this;
    }
    throw new UnSupportedDataTypeException(Messages.get("error.read.col_builder_binary_type"));
  }

  @Override
  public ColumnBuilder write(Column column, int index) {
    return writeBinary(column.getBinary(index));
  }

  @Override
  public ColumnBuilder writeBoolean(boolean value) {
    return writeBinary(new Binary(String.valueOf(value), StandardCharsets.UTF_8));
  }

  @Override
  public ColumnBuilder writeInt(int value) {
    return writeBinary(new Binary(String.valueOf(value), StandardCharsets.UTF_8));
  }

  @Override
  public ColumnBuilder writeLong(long value) {
    return writeBinary(new Binary(String.valueOf(value), StandardCharsets.UTF_8));
  }

  @Override
  public ColumnBuilder writeFloat(float value) {
    return writeBinary(new Binary(String.valueOf(value), StandardCharsets.UTF_8));
  }

  @Override
  public ColumnBuilder writeDouble(double value) {
    return writeBinary(new Binary(String.valueOf(value), StandardCharsets.UTF_8));
  }

  public ColumnBuilder writeDate(int value) {
    return writeBinary(new Binary(TSDataType.getDateStringValue(value), StandardCharsets.UTF_8));
  }

  @Override
  public ColumnBuilder writeTsPrimitiveType(TsPrimitiveType value) {
    return writeBinary(value.getBinary());
  }

  @Override
  public ColumnBuilder appendNull() {
    if (values.length <= positionCount) {
      growCapacity();
    }

    valueIsNull[positionCount] = true;

    hasNullValue = true;
    positionCount++;
    if (columnBuilderStatus != null) {
      columnBuilderStatus.addBytes(BinaryColumn.SHALLOW_SIZE_IN_BYTES_PER_POSITION);
    }
    return this;
  }

  @Override
  public Column build() {
    if (!hasNonNullValue) {
      return new RunLengthEncodedColumn(NULL_VALUE_BLOCK, positionCount);
    }
    return new BinaryColumn(0, positionCount, hasNullValue ? valueIsNull : null, values);
  }

  @Override
  public TSDataType getDataType() {
    return TSDataType.TEXT;
  }

  @Override
  public long getRetainedSizeInBytes() {
    updateBinaryValuesRetainedSizeIfNeeded();
    long size = INSTANCE_SIZE + arraysRetainedSizeInBytes + binaryValuesRetainedSizeInBytes;
    if (retainedBinaryValues != null) {
      size += retainedBinaryValues.getRetainedSizeInBytes();
    }
    if (columnBuilderStatus != null) {
      size += ColumnBuilderStatus.INSTANCE_SIZE;
    }
    return size;
  }

  @Override
  public ColumnBuilder newColumnBuilderLike(ColumnBuilderStatus columnBuilderStatus) {
    return new BinaryColumnBuilder(columnBuilderStatus, calculateBlockResetSize(positionCount));
  }

  private void growCapacity() {
    int newSize;
    if (initialized) {
      newSize = ColumnUtil.calculateNewArraySize(values.length);
    } else {
      newSize = initialEntryCount;
      initialized = true;
    }

    valueIsNull = Arrays.copyOf(valueIsNull, newSize);
    values = Arrays.copyOf(values, newSize);
    updateArraysDataSize();
  }

  private void updateArraysDataSize() {
    arraysRetainedSizeInBytes = sizeOf(valueIsNull) + RamUsageEstimator.shallowSizeOf(values);
  }

  private void updateBinaryValuesRetainedSizeIfNeeded() {
    if (!binaryValuesDirty) {
      return;
    }
    binaryValuesDirty = false;
    if (retainedBinaryValues != null) {
      retainedBinaryValues.clear();
    }
    binaryValuesRetainedSizeInBytes = 0;
    for (int position = 0; position < positionCount; position++) {
      addBinaryValuesRetainedSize(values[position]);
    }
  }

  @Override
  public void onValuesModified(Binary binary) {
    binaryValuesDirty = true;
  }

  private void addBinaryValuesRetainedSize(Binary value) {
    if (value == null) {
      return;
    }
    if (retainedBinaryValues == null) {
      retainedBinaryValues = new IdentitySet();
    }
    boolean newBinary = retainedBinaryValues.add(value);
    if (newBinary) {
      value.addValuesModificationListener(this);
    }
    byte[] payload = value.getValues();
    if (newBinary) {
      binaryValuesRetainedSizeInBytes +=
          value.ramBytesUsed() - (payload == null ? 0 : sizeOf(payload));
    }
    if (payload != null && retainedBinaryValues.add(payload)) {
      binaryValuesRetainedSizeInBytes += sizeOf(payload);
    }
  }

  private static final class IdentitySet {
    private static final int INITIAL_CAPACITY = 16;

    private Object[] table = new Object[INITIAL_CAPACITY];
    private int size;

    private boolean add(Object value) {
      int index = findIndex(value);
      if (table[index] == value) {
        return false;
      }
      if ((size + 1) * 3 > table.length * 2) {
        grow();
        index = findIndex(value);
      }
      table[index] = value;
      size++;
      return true;
    }

    private void clear() {
      Arrays.fill(table, null);
      size = 0;
    }

    private int findIndex(Object value) {
      int index = System.identityHashCode(value) & (table.length - 1);
      while (table[index] != null && table[index] != value) {
        index = (index + 1) & (table.length - 1);
      }
      return index;
    }

    private void grow() {
      Object[] previousTable = table;
      table = new Object[previousTable.length * 2];
      for (Object value : previousTable) {
        if (value != null) {
          table[findIndex(value)] = value;
        }
      }
    }

    private long getRetainedSizeInBytes() {
      return RamUsageEstimator.shallowSizeOf(this) + RamUsageEstimator.shallowSizeOf(table);
    }
  }
}
