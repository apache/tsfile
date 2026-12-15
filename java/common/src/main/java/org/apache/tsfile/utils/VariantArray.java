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

import java.lang.reflect.Array;
import java.util.Arrays;
import java.util.Objects;

/**
 * Mutable random-access storage for typed scalar values. Owners (Tablet and Column) keep their own
 * null masks. A vacant slot has no payload, and masking an occupied slot does not release it. Use
 * clear to release a slot when overwriting a value with null. Copy operations copy storage only;
 * the caller applies the same permutation to its mask. Binary payloads are shared by reference and
 * must be treated as immutable.
 */
public final class VariantArray implements Accountable {
  private static final int UNALLOCATED = -1;
  private static final long INSTANCE_SIZE =
      RamUsageEstimator.shallowSizeOfInstance(VariantArray.class);
  private byte[] tags;
  private int[] offsets;
  private final Pool[] pools = new Pool[6];

  public VariantArray(int capacity) {
    tags = new byte[capacity];
    offsets = new int[capacity];
    Arrays.fill(offsets, UNALLOCATED);
  }

  // Physical storage is shared, while the original logical tag stays on each row.
  private static int group(TSDataType type) {
    return switch (type) {
      case BOOLEAN -> 0;
      case INT32, DATE -> 1;
      case INT64, TIMESTAMP -> 2;
      case FLOAT -> 3;
      case DOUBLE -> 4;
      case TEXT, STRING, BLOB, OBJECT -> 5;
      default -> throw unsupported(type);
    };
  }

  private static IllegalArgumentException unsupported(TSDataType type) {
    return new IllegalArgumentException(
        Messages.format("error.common.unsupported_data_type", type));
  }

  private static final Class<?>[] COMPONENTS = {
    boolean.class, int.class, long.class, float.class, double.class, Binary.class
  };

  // Append-only builders pay no free-list cost. Random overwrites reuse released slots.
  private static final class Pool {
    private static final long POOL_SIZE = RamUsageEstimator.shallowSizeOfInstance(Pool.class);
    private Object data;
    private int capacity;
    private int size;
    private int[] free;
    private int available;
    private long binaryBytes;

    Pool(Class<?> component, int capacity) {
      this.capacity = capacity;
      data = Array.newInstance(component, capacity);
    }

    int allocate() {
      if (available > 0) return free[--available];
      if (size == capacity) grow();
      return size++;
    }

    private void grow() {
      capacity = Math.multiplyExact(size, 2);
      Object larger = Array.newInstance(data.getClass().getComponentType(), capacity);
      System.arraycopy(data, 0, larger, 0, size);
      data = larger;
    }

    void release(int index) {
      if (data instanceof Binary[] binaries) {
        binaryBytes -= binaries[index].ramBytesUsed();
        binaries[index] = null;
      }
      if (index == size - 1) {
        size--;
        return;
      }
      if (free == null) free = new int[4];
      if (available == free.length) free = Arrays.copyOf(free, available * 2);
      free[available++] = index;
    }

    long retainedBytes() {
      return POOL_SIZE
          + RamUsageEstimator.shallowSizeOf(data)
          + binaryBytes
          + (free == null ? 0 : RamUsageEstimator.sizeOf(free));
    }
  }

  public void ensureCapacity(int required) {
    if (required <= tags.length) return;
    int old = tags.length;
    int capacity = Math.max(required, old + (old >>> 1) + 1);
    tags = Arrays.copyOf(tags, capacity);
    offsets = Arrays.copyOf(offsets, capacity);
    Arrays.fill(offsets, old, capacity, UNALLOCATED);
  }

  /** Returns the stored logical type, or null for an unallocated slot. */
  public TSDataType getValueType(int row) {
    return offsets[row] == UNALLOCATED ? null : TSDataType.getTsDataType(tags[row]);
  }

  public int capacity() {
    return offsets.length;
  }

  public void clear(int row) {
    TSDataType previous = getValueType(row);
    if (previous != null) {
      pools[group(previous)].release(offsets[row]);
      offsets[row] = UNALLOCATED;
    }
  }

  private Pool reserve(int row, TSDataType type, int target) {
    Objects.checkIndex(row, capacity());
    if (group(type) != target) throw unsupported(type);
    Pool pool = pools[target];
    if (pool == null) pools[target] = pool = new Pool(COMPONENTS[target], 4);
    // The append path only touches a fresh row. Overwrites may have to release a slot.
    if (offsets[row] == UNALLOCATED) {
      offsets[row] = pool.allocate();
    } else if (group(getValueType(row)) != target) {
      clear(row);
      offsets[row] = pool.allocate();
    }
    tags[row] = type.getType();
    return pool;
  }

  public void setBoolean(int row, boolean value) {
    boolean[] data = (boolean[]) reserve(row, TSDataType.BOOLEAN, 0).data;
    data[offsets[row]] = value;
  }

  public void setInt(int row, int value) {
    setInt(row, value, TSDataType.INT32);
  }

  public void setInt(int row, int value, TSDataType type) {
    int[] data = (int[]) reserve(row, type, 1).data;
    data[offsets[row]] = value;
  }

  public void setLong(int row, long value) {
    setLong(row, value, TSDataType.INT64);
  }

  public void setLong(int row, long value, TSDataType type) {
    long[] data = (long[]) reserve(row, type, 2).data;
    data[offsets[row]] = value;
  }

  public void setFloat(int row, float value) {
    float[] data = (float[]) reserve(row, TSDataType.FLOAT, 3).data;
    data[offsets[row]] = value;
  }

  public void setDouble(int row, double value) {
    double[] data = (double[]) reserve(row, TSDataType.DOUBLE, 4).data;
    data[offsets[row]] = value;
  }

  public void setBinary(int row, Binary value, TSDataType type) {
    Objects.requireNonNull(value.getValues());
    Pool pool = reserve(row, type, 5);
    Binary[] data = (Binary[]) pool.data;
    int index = offsets[row];
    if (data[index] != null) pool.binaryBytes -= data[index].ramBytesUsed();
    data[index] = value;
    pool.binaryBytes += value.ramBytesUsed();
  }

  public void setValue(int row, TsPrimitiveType value) {
    if (value == null) {
      clear(row);
      return;
    }
    TSDataType type = value.getDataType();
    switch (type) {
      case BOOLEAN -> setBoolean(row, value.getBoolean());
      case INT32, DATE -> setInt(row, value.getInt(), type);
      case INT64, TIMESTAMP -> setLong(row, value.getLong(), type);
      case FLOAT -> setFloat(row, value.getFloat());
      case DOUBLE -> setDouble(row, value.getDouble());
      case TEXT, STRING, OBJECT, BLOB -> setBinary(row, value.getBinary(), type);
      default -> throw unsupported(type);
    }
  }

  private Object data(int row, int expected) {
    TSDataType type = getValueType(row);
    if (type == null || group(type) != expected) throw unsupported(type);
    return pools[expected].data;
  }

  public boolean getBoolean(int row) {
    return ((boolean[]) data(row, 0))[offsets[row]];
  }

  public int getInt(int row) {
    return ((int[]) data(row, 1))[offsets[row]];
  }

  public long getLong(int row) {
    return ((long[]) data(row, 2))[offsets[row]];
  }

  public float getFloat(int row) {
    return ((float[]) data(row, 3))[offsets[row]];
  }

  public double getDouble(int row) {
    return ((double[]) data(row, 4))[offsets[row]];
  }

  public Binary getBinary(int row) {
    return ((Binary[]) data(row, 5))[offsets[row]];
  }

  public Object getObject(int row) {
    TSDataType type = getValueType(row);
    return type == null ? null : Array.get(pools[group(type)].data, offsets[row]);
  }

  public void swap(int left, int right) {
    byte tag = tags[left];
    int index = offsets[left];
    tags[left] = tags[right];
    offsets[left] = offsets[right];
    tags[right] = tag;
    offsets[right] = index;
  }

  public int valueSize(int row) {
    TSDataType type = getValueType(row);
    if (type == null) return 0;
    return group(type) == 5 ? getBinary(row).getLength() : type.getDataTypeSize();
  }

  @Override
  public long ramBytesUsed() {
    long size =
        INSTANCE_SIZE
            + RamUsageEstimator.sizeOf(tags)
            + RamUsageEstimator.sizeOf(offsets)
            + RamUsageEstimator.shallowSizeOf(pools);
    for (Pool pool : pools) if (pool != null) size += pool.retainedBytes();
    return size;
  }

  public VariantArray copyOf(int capacity) {
    VariantArray copy = new VariantArray(capacity);
    copy.copyFrom(this, 0, 0, Math.min(capacity, capacity()));
    return copy;
  }

  public VariantArray copyOfRange(int from, int to) {
    Objects.checkFromToIndex(from, to, capacity());
    VariantArray copy = new VariantArray(to - from);
    copy.copyFrom(this, from, 0, to - from);
    return copy;
  }

  public VariantArray copyPositions(int[] positions) {
    VariantArray copy = new VariantArray(positions.length);
    for (int i = 0; i < positions.length; i++) {
      copy.copyRow(this, positions[i], i);
    }
    return copy;
  }

  /** Copies rows with System.arraycopy overlap semantics, including vacant slots. */
  public void copyFrom(VariantArray src, int srcPos, int destPos, int length) {
    Objects.checkFromIndexSize(srcPos, length, src.capacity());
    Objects.checkFromIndexSize(destPos, length, capacity());
    if (src == this && srcPos < destPos && destPos < srcPos + length) {
      for (int i = length - 1; i >= 0; i--) {
        copyRow(src, srcPos + i, destPos + i);
      }
    } else {
      for (int i = 0; i < length; i++) {
        copyRow(src, srcPos + i, destPos + i);
      }
    }
  }

  private void copyRow(VariantArray src, int from, int to) {
    TSDataType type = src.getValueType(from);
    if (type == null) {
      clear(to);
      return;
    }
    switch (type) {
      case BOOLEAN -> setBoolean(to, src.getBoolean(from));
      case INT32, DATE -> setInt(to, src.getInt(from), type);
      case INT64, TIMESTAMP -> setLong(to, src.getLong(from), type);
      case FLOAT -> setFloat(to, src.getFloat(from));
      case DOUBLE -> setDouble(to, src.getDouble(from));
      case TEXT, STRING, OBJECT, BLOB -> setBinary(to, src.getBinary(from), type);
      default -> throw unsupported(type);
    }
  }

  public void reset() {
    Arrays.fill(offsets, UNALLOCATED);
    for (Pool pool : pools) {
      if (pool == null) continue;
      if (pool.data instanceof Binary[] binaries) Arrays.fill(binaries, 0, pool.size, null);
      pool.size = 0;
      pool.available = 0;
      pool.binaryBytes = 0;
    }
  }
}
