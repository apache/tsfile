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

import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.Objects;
import java.util.function.IntPredicate;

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
  private byte[] types;
  private int[] offsets;
  private boolean[] booleanValues = new boolean[0];
  private int[] intValues = new int[0];
  private long[] longValues = new long[0];
  private float[] floatValues = new float[0];
  private double[] doubleValues = new double[0];
  private Binary[] binaryValues = new Binary[0];
  // Physical array order: boolean, int, long, float, double, binary.
  private final int[] sizes = new int[6];
  private final int[][] free = new int[6][];
  private final int[] freeCount = new int[6];

  public VariantArray(int capacity) {
    types = new byte[capacity];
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

  private static int grow(int length) {
    return Math.max(4, Math.multiplyExact(length, 2));
  }

  public void ensureCapacity(int required) {
    if (required <= types.length) return;
    int old = types.length;
    int capacity = Math.max(required, old + (old >>> 1) + 1);
    types = Arrays.copyOf(types, capacity);
    offsets = Arrays.copyOf(offsets, capacity);
    Arrays.fill(offsets, old, capacity, UNALLOCATED);
  }

  /** Returns the stored logical type, or null for an unallocated slot. */
  public TSDataType getValueType(int row) {
    return offsets[row] == UNALLOCATED ? null : TSDataType.getTsDataType(types[row]);
  }

  public int capacity() {
    return offsets.length;
  }

  public void clear(int row) {
    int slot = offsets[row];
    if (slot == UNALLOCATED) return;
    int g = group(getValueType(row));
    if (g == 5) binaryValues[slot] = null;
    if (slot == sizes[g] - 1) {
      sizes[g]--;
    } else {
      if (free[g] == null) free[g] = new int[4];
      if (freeCount[g] == free[g].length) free[g] = Arrays.copyOf(free[g], grow(freeCount[g]));
      free[g][freeCount[g]++] = slot;
    }
    offsets[row] = UNALLOCATED;
    types[row] = 0;
  }

  private int reserve(int row, TSDataType type, int g) {
    if (group(type) != g) throw unsupported(type);
    if (offsets[row] != UNALLOCATED && group(getValueType(row)) != g) clear(row);
    if (offsets[row] == UNALLOCATED) {
      offsets[row] = freeCount[g] == 0 ? sizes[g]++ : free[g][--freeCount[g]];
    }
    types[row] = type.getType();
    return offsets[row];
  }

  public void setBoolean(int row, boolean value) {
    int slot = reserve(row, TSDataType.BOOLEAN, 0);
    if (slot == booleanValues.length) booleanValues = Arrays.copyOf(booleanValues, grow(slot));
    booleanValues[slot] = value;
  }

  public void setInt(int row, int value) {
    setInt(row, value, TSDataType.INT32);
  }

  public void setInt(int row, int value, TSDataType type) {
    int slot = reserve(row, type, 1);
    if (slot == intValues.length) intValues = Arrays.copyOf(intValues, grow(slot));
    intValues[slot] = value;
  }

  public void setLong(int row, long value) {
    setLong(row, value, TSDataType.INT64);
  }

  public void setLong(int row, long value, TSDataType type) {
    int slot = reserve(row, type, 2);
    if (slot == longValues.length) longValues = Arrays.copyOf(longValues, grow(slot));
    longValues[slot] = value;
  }

  public void setFloat(int row, float value) {
    int slot = reserve(row, TSDataType.FLOAT, 3);
    if (slot == floatValues.length) floatValues = Arrays.copyOf(floatValues, grow(slot));
    floatValues[slot] = value;
  }

  public void setDouble(int row, double value) {
    int slot = reserve(row, TSDataType.DOUBLE, 4);
    if (slot == doubleValues.length) doubleValues = Arrays.copyOf(doubleValues, grow(slot));
    doubleValues[slot] = value;
  }

  public void setBinary(int row, Binary value, TSDataType type) {
    Objects.requireNonNull(value.getValues());
    int slot = reserve(row, type, 5);
    if (slot == binaryValues.length) binaryValues = Arrays.copyOf(binaryValues, grow(slot));
    binaryValues[slot] = value;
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

  private int offset(int row, int expected) {
    TSDataType type = getValueType(row);
    if (type == null || group(type) != expected) throw unsupported(type);
    return offsets[row];
  }

  public boolean getBoolean(int row) {
    return booleanValues[offset(row, 0)];
  }

  public int getInt(int row) {
    return intValues[offset(row, 1)];
  }

  public long getLong(int row) {
    return longValues[offset(row, 2)];
  }

  public float getFloat(int row) {
    return floatValues[offset(row, 3)];
  }

  public double getDouble(int row) {
    return doubleValues[offset(row, 4)];
  }

  public Binary getBinary(int row) {
    return binaryValues[offset(row, 5)];
  }

  public Object getObject(int row) {
    TSDataType type = getValueType(row);
    if (type == null) return null;
    int slot = offsets[row];
    return switch (group(type)) {
      case 0 -> booleanValues[slot];
      case 1 -> intValues[slot];
      case 2 -> longValues[slot];
      case 3 -> floatValues[slot];
      case 4 -> doubleValues[slot];
      case 5 -> binaryValues[slot];
      default -> throw unsupported(type);
    };
  }

  public void swap(int left, int right) {
    byte tag = types[left];
    int index = offsets[left];
    types[left] = types[right];
    offsets[left] = offsets[right];
    types[right] = tag;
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
            + RamUsageEstimator.sizeOf(types)
            + RamUsageEstimator.sizeOf(offsets)
            + RamUsageEstimator.sizeOf(sizes)
            + RamUsageEstimator.sizeOf(freeCount)
            + RamUsageEstimator.shallowSizeOf(free)
            + RamUsageEstimator.sizeOf(booleanValues)
            + RamUsageEstimator.sizeOf(intValues)
            + RamUsageEstimator.sizeOf(longValues)
            + RamUsageEstimator.sizeOf(floatValues)
            + RamUsageEstimator.sizeOf(doubleValues)
            + RamUsageEstimator.sizeOf(binaryValues);
    for (int[] slots : free) size += RamUsageEstimator.sizeOf(slots);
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
    Arrays.fill(types, (byte) 0);
    Arrays.fill(offsets, UNALLOCATED);
    Arrays.fill(binaryValues, 0, sizes[5], null);
    Arrays.fill(sizes, 0);
    Arrays.fill(freeCount, 0);
  }

  /** The outer container supplies the row count and its own null mask. */
  public int serializedSize(int start, int count, IntPredicate isNull) {
    Objects.checkFromIndexSize(start, count, capacity());
    long bytes = 5L * count;
    for (int i = 0; i < count; i++) {
      if (isNull.test(i)) continue;
      int row = start + i;
      if (offsets[row] == UNALLOCATED) throw invalid(i);
      bytes += valueSize(row);
      if (group(getValueType(row)) == 5) bytes += Integer.BYTES;
    }
    return Math.toIntExact(bytes);
  }

  // Preserve physical order for a complete array, including after swaps. Only slices,
  // masked live values and holes left by overwrites need a compact copy.
  private VariantArray forWrite(int start, int count, IntPredicate isNull) {
    Objects.checkFromIndexSize(start, count, capacity());
    int live = 0;
    for (int i = 0; i < count; i++) {
      if (isNull.test(i)) continue;
      if (offsets[start + i] == UNALLOCATED) throw invalid(i);
      live++;
    }
    int slots = 0;
    for (int size : sizes) slots += size;
    if (slots == live) return this;
    VariantArray copy = new VariantArray(count);
    for (int i = 0; i < count; i++) {
      if (!isNull.test(i)) copy.copyRow(this, start + i, i);
    }
    return copy;
  }

  /** Layout: types, offsets, then the six dense value arrays in physical group order. */
  public void serialize(int start, int count, IntPredicate isNull, DataOutputStream out)
      throws IOException {
    VariantArray a = forWrite(start, count, isNull);
    int base = a == this ? start : 0;
    out.write(a.types, base, count);
    for (int i = 0; i < count; i++) out.writeInt(a.offsets[base + i]);
    for (int i = 0; i < a.sizes[0]; i++) out.writeBoolean(a.booleanValues[i]);
    for (int i = 0; i < a.sizes[1]; i++) out.writeInt(a.intValues[i]);
    for (int i = 0; i < a.sizes[2]; i++) out.writeLong(a.longValues[i]);
    for (int i = 0; i < a.sizes[3]; i++) out.writeInt(Float.floatToRawIntBits(a.floatValues[i]));
    for (int i = 0; i < a.sizes[4]; i++)
      out.writeLong(Double.doubleToRawLongBits(a.doubleValues[i]));
    for (int i = 0; i < a.sizes[5]; i++) {
      byte[] bytes = a.binaryValues[i].getValues();
      out.writeInt(bytes.length);
      out.write(bytes);
    }
  }

  public void serialize(int start, int count, IntPredicate isNull, ByteBuffer buffer) {
    OutputStream sink =
        new OutputStream() {
          @Override
          public void write(int b) {
            buffer.put((byte) b);
          }

          @Override
          public void write(byte[] b, int off, int len) {
            buffer.put(b, off, len);
          }
        };
    try {
      serialize(start, count, isNull, new DataOutputStream(sink));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static IllegalArgumentException invalid(int value) {
    return new IllegalArgumentException(Messages.format("error.common.invalid_input", value));
  }

  public static VariantArray deserialize(ByteBuffer buffer, int count, IntPredicate isNull) {
    ByteBuffer in = buffer.duplicate().order(ByteOrder.BIG_ENDIAN);
    if (count < 0 || count > in.remaining() / 5) throw invalid(count);
    VariantArray a = new VariantArray(count);
    in.get(a.types);
    for (int i = 0; i < count; i++) {
      int slot = in.getInt();
      if (isNull.test(i)) {
        if (slot != UNALLOCATED) throw invalid(slot);
        continue;
      }
      if (slot < 0) throw invalid(slot);
      a.offsets[i] = slot;
      a.sizes[group(a.getValueType(i))]++;
    }
    // Each slot must be owned by exactly one row, even after a row permutation.
    boolean[][] seen = new boolean[a.sizes.length][];
    for (int g = 0; g < seen.length; g++) seen[g] = new boolean[a.sizes[g]];
    for (int i = 0; i < count; i++) {
      int slot = a.offsets[i];
      if (slot == UNALLOCATED) continue;
      boolean[] used = seen[group(a.getValueType(i))];
      if (slot >= used.length || used[slot]) throw invalid(slot);
      used[slot] = true;
    }
    a.booleanValues = new boolean[a.sizes[0]];
    for (int i = 0; i < a.sizes[0]; i++) {
      byte b = in.get();
      if (b != 0 && b != 1) throw invalid(b);
      a.booleanValues[i] = b != 0;
    }
    a.intValues = new int[a.sizes[1]];
    for (int i = 0; i < a.sizes[1]; i++) a.intValues[i] = in.getInt();
    a.longValues = new long[a.sizes[2]];
    for (int i = 0; i < a.sizes[2]; i++) a.longValues[i] = in.getLong();
    a.floatValues = new float[a.sizes[3]];
    for (int i = 0; i < a.sizes[3]; i++) a.floatValues[i] = in.getFloat();
    a.doubleValues = new double[a.sizes[4]];
    for (int i = 0; i < a.sizes[4]; i++) a.doubleValues[i] = in.getDouble();
    a.binaryValues = new Binary[a.sizes[5]];
    for (int i = 0; i < a.sizes[5]; i++) {
      int length = in.getInt();
      if (length < 0 || length > in.remaining()) throw invalid(length);
      byte[] bytes = new byte[length];
      in.get(bytes);
      a.binaryValues[i] = new Binary(bytes);
    }
    buffer.position(in.position());
    return a;
  }
}
