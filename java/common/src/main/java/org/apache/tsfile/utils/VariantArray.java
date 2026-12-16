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

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Objects;
import java.util.function.IntPredicate;

/**
 * Stores typed scalars by row. Callers maintain null masks separately. Copies share binary
 * payloads, which must stay immutable for retained size estimates to remain valid.
 *
 * <p>Rows are zero-based. Indexed writes may leave gaps before the next append position. Reads take
 * O(1) and writes amortized O(1), assuming constant-time mask lookups. The first non-tail removal
 * builds a reverse index in O(rowCount). To build it ahead of time, call {@link
 * #enableRandomAccessUpdates()}.
 *
 * <p>Typed getters reject vacant rows and incompatible physical groups.
 *
 * <pre>
 *   Logical rows                     Physical slots
 *   row   types   offsets            group   array          slot   value
 *   ---   ------  -------            -----   ------------   ----   --------
 *    0    INT32      0    -------->    1     intValues       0     42
 *    1    (none)    -1
 *    2    DATE       1    -------->    1     intValues       1     20261010
 *    3    DOUBLE     0    -------->    4     doubleValues    0     2.5
 *
 *   rowCount = 4, sizes = [0, 2, 0, 0, 1, 0]
 *   Optional reverse index: owners[1] = [0, 2], owners[4] = [3]
 * </pre>
 */
public final class VariantArray implements Accountable {
  // Keep the same limit as ColumnUtil in the tsfile module.
  private static final int MAX_ARRAY_SIZE = Integer.MAX_VALUE - 8;

  // Share empty buffers until the first write.
  private static final boolean[] EMPTY_BOOLEAN = new boolean[0];
  private static final int[] EMPTY_INT = new int[0];
  private static final long[] EMPTY_LONG = new long[0];
  private static final float[] EMPTY_FLOAT = new float[0];
  private static final double[] EMPTY_DOUBLE = new double[0];
  private static final Binary[] EMPTY_BINARY = new Binary[0];

  // Bytes per fixed-width value, including just the length prefix for binary values.
  private static final int[] WIDTH = {1, 4, 8, 4, 8, 4};
  private static final int UNALLOCATED = -1;
  // Map validated logical tags to physical groups in copy loops.
  private static final byte[] GROUP_BY_TAG = new byte[256];

  static {
    for (TSDataType type : TSDataType.values()) {
      if (type != TSDataType.VECTOR && type != TSDataType.UNKNOWN && type != TSDataType.VARIANT) {
        GROUP_BY_TAG[Byte.toUnsignedInt(type.getType())] = (byte) group(type);
      }
    }
  }

  private static final long INSTANCE_SIZE =
      RamUsageEstimator.shallowSizeOfInstance(VariantArray.class);

  // Each row stores a logical tag and a physical slot, or UNALLOCATED for a gap.
  private byte[] types;
  private int[] offsets;

  // Logical types with the same representation share a buffer.
  private boolean[] booleanValues = EMPTY_BOOLEAN;
  private int[] intValues = EMPTY_INT;
  private long[] longValues = EMPTY_LONG;
  private float[] floatValues = EMPTY_FLOAT;
  private double[] doubleValues = EMPTY_DOUBLE;
  private Binary[] binaryValues = EMPTY_BINARY;

  // Count binary payloads once per slot, even for shared references.
  private long retainedBinaryBytes;

  // Physical groups (g) in serialization order: boolean, int, long, float, double, binary.
  // Each group occupies slots [0, sizes[g]).
  private final int[] sizes = new int[6];

  // owners[g][slot] maps a dense slot back to its row. Append-only arrays need no index.
  private int[][] owners;

  // Next append position, including gaps.
  private int rowCount;

  /**
   * Allocates row metadata in O(capacity). Value buffers grow on demand.
   *
   * @param capacity initial row capacity
   * @throws IllegalArgumentException if the requested capacity is negative or exceeds the array
   *     limit
   */
  public VariantArray(int capacity) {
    this(capacity, true);
  }

  // Decoding and exact copies assign every offset, including vacant rows.
  private VariantArray(int capacity, boolean initializeOffsets) {
    checkCapacity(capacity);
    types = new byte[capacity];
    offsets = new int[capacity];
    if (initializeOffsets) {
      Arrays.fill(offsets, UNALLOCATED);
    }
  }

  private VariantArray(byte[] types, int[] offsets) {
    this.types = types;
    this.offsets = offsets;
  }

  // Physical storage is shared, while the original logical tag stays on each row.
  private static int group(TSDataType type) {
    if (type == null) {
      throw unsupported(null);
    }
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

  private static void checkCapacity(int capacity) {
    if (capacity < 0 || capacity > MAX_ARRAY_SIZE) {
      throw invalid(capacity);
    }
  }

  private int grow(int length) {
    if (length == 0) {
      return Math.max(4, Math.min(64, capacity()));
    }
    // Exact copies use allocateGroups(). For hot appends avoid repeatedly copying each group.
    return growBulk(length);
  }

  /**
   * Reserves rows without changing rowCount. Takes O(1) unless growth requires O(required).
   *
   * @param required minimum row capacity
   * @throws IllegalArgumentException if the requested capacity is negative or exceeds the array
   *     limit
   */
  public void ensureCapacity(int required) {
    checkCapacity(required);
    if (required <= types.length) {
      return;
    }
    int old = types.length;
    int capacity = (int) Math.min(MAX_ARRAY_SIZE, Math.max(required, (long) old + (old >>> 1) + 1));
    byte[] expanded = Arrays.copyOf(types, capacity);
    offsets = Arrays.copyOf(offsets, capacity);
    types = expanded;
    Arrays.fill(offsets, old, capacity, UNALLOCATED);
  }

  /**
   * Returns the logical type stored at a row, ignoring the external null mask.
   *
   * <p>Runs in O(1).
   *
   * @param row zero-based row index
   * @return the logical type, or {@code null} for a vacant row
   */
  public TSDataType getValueType(int row) {
    return offsets[row] == UNALLOCATED ? null : TSDataType.getTsDataType(types[row]);
  }

  /** Returns the number of addressable rows in O(1). */
  public int capacity() {
    return offsets.length;
  }

  /** Returns the next append position in O(1). Clearing a row never shrinks this range. */
  public int getRowCount() {
    return rowCount;
  }

  /** Builds the reverse index in O(rowCount). Further calls take O(1) until {@link #reset()}. */
  public void enableRandomAccessUpdates() {
    if (owners != null) {
      return;
    }
    int[][] index = new int[sizes.length][];
    for (int g = 0; g < sizes.length; g++) {
      index[g] = sizes[g] == 0 ? EMPTY_INT : new int[sizes[g]];
    }
    owners = index;
    indexRows(0, rowCount);
  }

  private void indexRows(int start, int end) {
    for (int row = start; row < end; row++) {
      int slot = offsets[row];
      if (slot != UNALLOCATED) {
        owners[GROUP_BY_TAG[Byte.toUnsignedInt(types[row])]][slot] = row;
      }
    }
  }

  // Grow the index by demand, independently of retained buffer capacity.
  private void ensureOwnerCapacity(int g, int required) {
    int[] rows = owners[g];
    if (required > rows.length) {
      int length = Math.min(groupCapacity(g), Math.max(required, grow(rows.length)));
      owners[g] = Arrays.copyOf(rows, length);
    }
  }

  /**
   * Clears a row in O(1), extending the written range if needed. Index setup adds O(rowCount).
   *
   * @param row zero-based row index
   */
  public void clear(int row) {
    int slot = offsets[row];
    rowCount = Math.max(rowCount, row + 1);
    if (slot == UNALLOCATED) {
      return;
    }
    int g = GROUP_BY_TAG[Byte.toUnsignedInt(types[row])];
    releaseSlot(g, slot);
    offsets[row] = UNALLOCATED;
    types[row] = 0;
  }

  private void releaseSlot(int g, int slot) {
    int last = sizes[g] - 1;
    if (slot != last) {
      enableRandomAccessUpdates();
      int movedRow = owners[g][last];
      copySlot(this, g, last, slot);
      offsets[movedRow] = slot;
      owners[g][slot] = movedRow;
    }
    sizes[g] = last;
    if (g == 5) {
      // Moving a value via putBinary already replaced the charge for the removed slot.
      retainedBinaryBytes -= binaryValues[last].ramBytesUsed();
      binaryValues[last] = null;
    }
  }

  // Allocate before releasing the old slot. The index never outgrows its value array.
  private int reserveSlot(int row, byte tag, int g) {
    int old = offsets[row];
    int previous = GROUP_BY_TAG[Byte.toUnsignedInt(types[row])];
    if (old != UNALLOCATED && previous == g) {
      types[row] = tag;
      return old;
    }
    int slot = sizes[g];
    if (owners == null || slot >= owners[g].length) {
      ensureSlot(g, slot);
      if (old != UNALLOCATED && owners == null && old != sizes[previous] - 1) {
        enableRandomAccessUpdates();
      }
      if (owners != null) {
        ensureOwnerCapacity(g, slot + 1);
      }
    }
    if (old != UNALLOCATED) {
      releaseSlot(previous, old);
    }
    rowCount = Math.max(rowCount, row + 1);
    types[row] = tag;
    offsets[row] = slot;
    sizes[g]++;
    if (owners != null) {
      owners[g][slot] = row;
    }
    return slot;
  }

  private int groupCapacity(int g) {
    return switch (g) {
      case 0 -> booleanValues.length;
      case 1 -> intValues.length;
      case 2 -> longValues.length;
      case 3 -> floatValues.length;
      case 4 -> doubleValues.length;
      case 5 -> binaryValues.length;
      default -> throw invalid(g);
    };
  }

  private void ensureSlot(int g, int slot) {
    if (slot < groupCapacity(g)) {
      return;
    }
    resizeGroup(g, grow(slot));
  }

  private void resizeGroup(int g, int length) {
    switch (g) {
      case 0 -> booleanValues = Arrays.copyOf(booleanValues, length);
      case 1 -> intValues = Arrays.copyOf(intValues, length);
      case 2 -> longValues = Arrays.copyOf(longValues, length);
      case 3 -> floatValues = Arrays.copyOf(floatValues, length);
      case 4 -> doubleValues = Arrays.copyOf(doubleValues, length);
      case 5 -> binaryValues = Arrays.copyOf(binaryValues, length);
      default -> throw invalid(g);
    }
  }

  /** Stores a {@code BOOLEAN} value at {@code row} in amortized O(1). */
  public void setBoolean(int row, boolean value) {
    int slot = reserveSlot(row, TSDataType.BOOLEAN.getType(), 0);
    booleanValues[slot] = value;
  }

  private void putBoolean(int slot, boolean value) {
    if (slot == booleanValues.length) {
      booleanValues = Arrays.copyOf(booleanValues, grow(slot));
    }
    booleanValues[slot] = value;
  }

  /** Stores an {@code INT32} value at {@code row} in amortized O(1). */
  public void setInt(int row, int value) {
    setInt(row, value, TSDataType.INT32);
  }

  /**
   * Stores a 32-bit integer with its original logical type. Runs in amortized O(1).
   *
   * @param row zero-based row index
   * @param value the encoded integer value
   * @param type {@code INT32} or {@code DATE}
   * @throws IllegalArgumentException if the type is incompatible
   */
  public void setInt(int row, int value, TSDataType type) {
    if (group(type) != 1) {
      throw unsupported(type);
    }
    int slot = reserveSlot(row, type.getType(), 1);
    intValues[slot] = value;
  }

  private void putInt(int slot, int value) {
    if (slot == intValues.length) {
      intValues = Arrays.copyOf(intValues, grow(slot));
    }
    intValues[slot] = value;
  }

  /** Stores an {@code INT64} value at {@code row} in amortized O(1). */
  public void setLong(int row, long value) {
    setLong(row, value, TSDataType.INT64);
  }

  /**
   * Stores a 64-bit integer with its original logical type. Runs in amortized O(1).
   *
   * @param row zero-based row index
   * @param value the encoded integer value
   * @param type {@code INT64} or {@code TIMESTAMP}
   * @throws IllegalArgumentException if the type is incompatible
   */
  public void setLong(int row, long value, TSDataType type) {
    if (group(type) != 2) {
      throw unsupported(type);
    }
    int slot = reserveSlot(row, type.getType(), 2);
    longValues[slot] = value;
  }

  private void putLong(int slot, long value) {
    if (slot == longValues.length) {
      longValues = Arrays.copyOf(longValues, grow(slot));
    }
    longValues[slot] = value;
  }

  /** Stores a {@code FLOAT} value at {@code row} in amortized O(1). */
  public void setFloat(int row, float value) {
    int slot = reserveSlot(row, TSDataType.FLOAT.getType(), 3);
    floatValues[slot] = value;
  }

  private void putFloat(int slot, float value) {
    if (slot == floatValues.length) {
      floatValues = Arrays.copyOf(floatValues, grow(slot));
    }
    floatValues[slot] = value;
  }

  /** Stores a {@code DOUBLE} value at {@code row} in amortized O(1). */
  public void setDouble(int row, double value) {
    int slot = reserveSlot(row, TSDataType.DOUBLE.getType(), 4);
    doubleValues[slot] = value;
  }

  private void putDouble(int slot, double value) {
    if (slot == doubleValues.length) {
      doubleValues = Arrays.copyOf(doubleValues, grow(slot));
    }
    doubleValues[slot] = value;
  }

  /**
   * Stores a shared binary reference. Replacing its backing array invalidates size estimates. Runs
   * in amortized O(1).
   *
   * @param row zero-based row index
   * @param value non-null binary with an immutable, non-null backing array
   * @param type {@code TEXT}, {@code STRING}, {@code BLOB}, or {@code OBJECT}
   * @throws IllegalArgumentException if the type is incompatible
   * @throws NullPointerException if the value or its backing array is null
   */
  public void setBinary(int row, Binary value, TSDataType type) {
    Objects.requireNonNull(value.getValues());
    if (group(type) != 5) {
      throw unsupported(type);
    }
    int slot = reserveSlot(row, type.getType(), 5);
    putBinary(slot, value);
  }

  private void putBinary(int slot, Binary value) {
    if (slot == binaryValues.length) {
      int length = grow(slot);
      // For a binary-only batch, skip the last resize if the next two growths
      // would already cover the entire row capacity.
      if (slot == rowCount && capacity() <= growBulk(length)) {
        length = capacity();
      }
      binaryValues = Arrays.copyOf(binaryValues, length);
    }
    Binary previous = binaryValues[slot];
    if (previous != null) {
      if (previous == value) {
        return;
      }
      retainedBinaryBytes -= previous.ramBytesUsed();
    }
    retainedBinaryBytes += value.ramBytesUsed();
    binaryValues[slot] = value;
  }

  /**
   * Uses wrapper tags. Use {@link #setValue(int, TsPrimitiveType, TSDataType)} to preserve tags.
   * Runs in amortized O(1).
   *
   * @param row zero-based row index
   * @param value wrapped scalar, or {@code null} to clear the row
   * @throws IllegalArgumentException if the wrapper reports an unsupported type
   */
  public void setValue(int row, TsPrimitiveType value) {
    setValue(row, value, value == null ? null : value.getDataType());
  }

  /**
   * Stores a scalar with its original logical type. Runs in amortized O(1).
   *
   * @param row zero-based row index
   * @param value wrapped scalar, or {@code null} to clear the row
   * @param type logical type compatible with the physical value, ignored when the value is null
   * @throws IllegalArgumentException if the type is unsupported or incompatible with the value
   */
  public void setValue(int row, TsPrimitiveType value, TSDataType type) {
    if (value == null) {
      clear(row);
      return;
    }
    if (type == null || group(type) != group(value.getDataType())) {
      throw unsupported(type);
    }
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
    if (type == null || group(type) != expected) {
      throw unsupported(type);
    }
    return offsets[row];
  }

  /** Reads {@code row} stored as {@code BOOLEAN} in O(1). */
  public boolean getBoolean(int row) {
    return booleanValues[offset(row, 0)];
  }

  /** Reads {@code row} stored as {@code INT32} or {@code DATE} in O(1). */
  public int getInt(int row) {
    return intValues[offset(row, 1)];
  }

  /** Reads {@code row} stored as {@code INT64} or {@code TIMESTAMP} in O(1). */
  public long getLong(int row) {
    return longValues[offset(row, 2)];
  }

  /** Reads {@code row} stored as {@code FLOAT} in O(1). */
  public float getFloat(int row) {
    return floatValues[offset(row, 3)];
  }

  /** Reads {@code row} stored as {@code DOUBLE} in O(1). */
  public double getDouble(int row) {
    return doubleValues[offset(row, 4)];
  }

  /** Returns the shared binary reference for {@code row} in O(1). */
  public Binary getBinary(int row) {
    return binaryValues[offset(row, 5)];
  }

  /**
   * Reads {@code row} as a 32-bit number, converting any numeric logical type with a Java cast.
   * Vacant rows, booleans and binary types are rejected.
   *
   * <p>Runs in O(1).
   */
  public int getAsInt(int row) {
    TSDataType type = getValueType(row);
    if (type == null) {
      throw unsupported(null);
    }
    int slot = offsets[row];
    return switch (group(type)) {
      case 1 -> intValues[slot];
      case 2 -> (int) longValues[slot];
      case 3 -> (int) floatValues[slot];
      case 4 -> (int) doubleValues[slot];
      default -> throw unsupported(type);
    };
  }

  /**
   * Reads {@code row} as a 64-bit number, converting any numeric logical type with a Java cast.
   * Vacant rows, booleans and binary types are rejected.
   *
   * <p>Runs in O(1).
   */
  public long getAsLong(int row) {
    TSDataType type = getValueType(row);
    if (type == null) {
      throw unsupported(null);
    }
    int slot = offsets[row];
    return switch (group(type)) {
      case 1 -> intValues[slot];
      case 2 -> longValues[slot];
      case 3 -> (long) floatValues[slot];
      case 4 -> (long) doubleValues[slot];
      default -> throw unsupported(type);
    };
  }

  /**
   * Reads {@code row} as a {@code float}, converting any numeric logical type with a Java cast.
   * Vacant rows, booleans and binary types are rejected.
   *
   * <p>Runs in O(1).
   */
  public float getAsFloat(int row) {
    TSDataType type = getValueType(row);
    if (type == null) {
      throw unsupported(null);
    }
    int slot = offsets[row];
    return switch (group(type)) {
      case 1 -> intValues[slot];
      case 2 -> longValues[slot];
      case 3 -> floatValues[slot];
      case 4 -> (float) doubleValues[slot];
      default -> throw unsupported(type);
    };
  }

  /**
   * Reads {@code row} as a {@code double}, converting any numeric logical type with a Java cast.
   * Vacant rows, booleans and binary types are rejected.
   *
   * <p>Runs in O(1).
   */
  public double getAsDouble(int row) {
    TSDataType type = getValueType(row);
    if (type == null) {
      throw unsupported(null);
    }
    int slot = offsets[row];
    return switch (group(type)) {
      case 1 -> intValues[slot];
      case 2 -> longValues[slot];
      case 3 -> floatValues[slot];
      case 4 -> doubleValues[slot];
      default -> throw unsupported(type);
    };
  }

  /**
   * Reads {@code row} as a {@link Binary}, converting any logical type to its text form like the
   * matching {@link TsPrimitiveType} wrapper. Shared binary references are returned as-is; {@code
   * DATE} values use {@link TSDataType#getDateStringValue(int)}. Vacant rows are rejected.
   *
   * <p>Runs in O(1) for fixed-width values and allocates only the converted text for them.
   */
  public Binary getAsBinary(int row) {
    TSDataType type = getValueType(row);
    if (type == null) {
      throw unsupported(null);
    }
    int slot = offsets[row];
    return switch (type) {
      case TEXT, STRING, BLOB, OBJECT -> binaryValues[slot];
      case DATE ->
          new Binary(TSDataType.getDateStringValue(intValues[slot]), StandardCharsets.UTF_8);
      case BOOLEAN -> new Binary(String.valueOf(booleanValues[slot]), StandardCharsets.UTF_8);
      case INT32 -> new Binary(String.valueOf(intValues[slot]), StandardCharsets.UTF_8);
      case INT64, TIMESTAMP -> new Binary(String.valueOf(longValues[slot]), StandardCharsets.UTF_8);
      case FLOAT -> new Binary(String.valueOf(floatValues[slot]), StandardCharsets.UTF_8);
      case DOUBLE -> new Binary(String.valueOf(doubleValues[slot]), StandardCharsets.UTF_8);
      default -> throw unsupported(type);
    };
  }

  /**
   * Reads a stored value without consulting the external null mask. Runs in O(1).
   *
   * @param row zero-based row index
   * @return a boxed primitive, a shared {@link Binary}, or {@code null} for a vacant row
   */
  public Object getObject(int row) {
    TSDataType type = getValueType(row);
    if (type == null) {
      return null;
    }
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

  /**
   * Uses the ordering and time bounds of {@link #compareRows(int, VariantArray, int)}.
   *
   * @param left first row index
   * @param right second row index
   * @return negative, zero, or positive if left sorts before, equal to, or after right
   */
  public int compareRows(int left, int right) {
    return compareRows(left, this, right);
  }

  /**
   * Orders vacant rows first, then by unsigned logical type code, then by value. No numeric
   * coercion is performed. Floating-point values use Java's total order, and binary values use
   * unsigned lexicographic order. Callers must handle external null masks separately.
   *
   * <p>Runs in O(1) for different types, vacant rows, or primitives. Comparing two binary values of
   * the same type takes O(1 + min(m, n)) for byte lengths m and n.
   *
   * @param left row index in this array
   * @param other array containing the right row
   * @param right row index in {@code other}
   * @return negative, zero, or positive if left sorts before, equal to, or after right
   */
  public int compareRows(int left, VariantArray other, int right) {
    int a = offsets[left];
    int b = other.offsets[right];
    if (a == UNALLOCATED || b == UNALLOCATED) {
      return Integer.compare(a, b);
    }
    byte tag = types[left];
    int typeOrder = Byte.compareUnsigned(tag, other.types[right]);
    if (typeOrder != 0) {
      return typeOrder;
    }
    return switch (GROUP_BY_TAG[Byte.toUnsignedInt(tag)]) {
      case 0 -> Boolean.compare(booleanValues[a], other.booleanValues[b]);
      case 1 -> Integer.compare(intValues[a], other.intValues[b]);
      case 2 -> Long.compare(longValues[a], other.longValues[b]);
      case 3 -> Float.compare(floatValues[a], other.floatValues[b]);
      case 4 -> Double.compare(doubleValues[a], other.doubleValues[b]);
      case 5 -> binaryValues[a].compareTo(other.binaryValues[b]);
      default -> throw invalid(tag);
    };
  }

  /**
   * Compares logical types and values without boxing. Two vacant rows compare equal.
   *
   * <p>Runs in O(1) for fixed-width values and O(bytes compared) for binary values.
   *
   * @param row index in this array
   * @param other array containing the right row
   * @param otherRow index in the other array
   * @return whether both rows have the same logical type and value
   */
  public boolean positionEquals(int row, VariantArray other, int otherRow) {
    return compareRows(row, other, otherRow) == 0;
  }

  /**
   * Hashes the logical type and stored value consistently with {@link #compareRows(int, int)}. The
   * external null mask is ignored.
   *
   * <p>Runs in O(1) for vacant rows or primitives and O(1 + n) for a binary value of n bytes.
   *
   * @param row zero-based row index
   * @return the row hash, or zero for a vacant row
   */
  public int hashRow(int row) {
    int slot = offsets[row];
    if (slot == UNALLOCATED) {
      return 0;
    }
    int tag = Byte.toUnsignedInt(types[row]);
    int hash =
        switch (GROUP_BY_TAG[tag]) {
          case 0 -> Boolean.hashCode(booleanValues[slot]);
          case 1 -> Integer.hashCode(intValues[slot]);
          case 2 -> Long.hashCode(longValues[slot]);
          case 3 -> Float.hashCode(floatValues[slot]);
          case 4 -> Double.hashCode(doubleValues[slot]);
          case 5 -> binaryValues[slot].hashCode();
          default -> throw invalid(tag);
        };
    return 31 * tag + hash;
  }

  /**
   * Exchanges two row mappings without moving payloads. The written range expands to include both
   * indexes. Runs in O(1).
   *
   * @param left first row index
   * @param right second row index
   */
  public void swap(int left, int right) {
    byte tag = types[left];
    int index = offsets[left];
    types[left] = types[right];
    offsets[left] = offsets[right];
    types[right] = tag;
    offsets[right] = index;
    rowCount = Math.max(rowCount, Math.max(left, right) + 1);
    if (owners != null) {
      indexRows(left, left + 1);
      indexRows(right, right + 1);
    }
  }

  /**
   * Measures the stored payload only, excluding the tag, slot offset, and binary length prefix.
   *
   * <p>Runs in O(1).
   *
   * @param row zero-based row index
   * @return the payload size in bytes, or zero for a vacant row
   */
  public int valueSize(int row) {
    int slot = offsets[row];
    if (slot == UNALLOCATED) {
      return 0;
    }
    int g = GROUP_BY_TAG[Byte.toUnsignedInt(types[row])];
    return g == 5 ? binaryValues[slot].getLength() : WIDTH[g];
  }

  /**
   * Estimates retained memory including unused capacity and the optional reverse index. Shared
   * binary payloads count once per occupied slot.
   *
   * <p>Runs in O(1) using the cached binary total and a fixed number of arrays.
   *
   * @return estimated retained size in bytes, excluding the external null mask
   */
  @Override
  public long ramBytesUsed() {
    long indexBytes = RamUsageEstimator.shallowSizeOf(owners);
    if (owners != null) {
      for (int[] rows : owners) {
        if (rows != EMPTY_INT) {
          indexBytes += RamUsageEstimator.sizeOf(rows);
        }
      }
    }
    return INSTANCE_SIZE
        + indexBytes
        + RamUsageEstimator.sizeOf(types)
        + RamUsageEstimator.sizeOf(offsets)
        + RamUsageEstimator.sizeOf(sizes)
        + (booleanValues == EMPTY_BOOLEAN ? 0 : RamUsageEstimator.sizeOf(booleanValues))
        + (intValues == EMPTY_INT ? 0 : RamUsageEstimator.sizeOf(intValues))
        + (longValues == EMPTY_LONG ? 0 : RamUsageEstimator.sizeOf(longValues))
        + (floatValues == EMPTY_FLOAT ? 0 : RamUsageEstimator.sizeOf(floatValues))
        + (doubleValues == EMPTY_DOUBLE ? 0 : RamUsageEstimator.sizeOf(doubleValues))
        + (binaryValues == EMPTY_BINARY ? 0 : RamUsageEstimator.shallowSizeOf(binaryValues))
        + retainedBinaryBytes;
  }

  /**
   * Copies the written prefix that fits in a new array. Extra capacity remains available for
   * appends. Runs in O(capacity).
   *
   * @param capacity requested row capacity of the copy
   * @return a new array with at most {@code capacity} written rows
   * @throws IllegalArgumentException if the requested capacity is negative or exceeds the array
   *     limit
   */
  public VariantArray copyOf(int capacity) {
    if (capacity >= 0 && capacity < rowCount) {
      return copyOfRange(0, capacity);
    }
    VariantArray copy = new VariantArray(capacity);
    copy.appendFrom(this, 0, Math.min(capacity, rowCount));
    return copy;
  }

  /**
   * Copies the half-open range {@code [from, to)} in row order, including vacant rows.
   *
   * <p>Runs in O(to - from).
   *
   * @param from inclusive start index
   * @param to exclusive end index
   * @return a new array of {@code to - from} rows
   * @throws IndexOutOfBoundsException if the range is invalid or exceeds the row capacity
   */
  public VariantArray copyOfRange(int from, int to) {
    Objects.checkFromToIndex(from, to, capacity());
    if (from == 0 && to >= rowCount) {
      VariantArray all = copyOf(to);
      all.rowCount = to;
      return all;
    }
    int length = to - from;
    VariantArray copy = new VariantArray(length, false);
    System.arraycopy(types, from, copy.types, 0, length);
    System.arraycopy(offsets, from, copy.offsets, 0, length);
    return copy.gather(this);
  }

  /**
   * Gathers rows in the requested order, preserving duplicates and vacant rows.
   *
   * <p>Runs in O(positions.length).
   *
   * @param positions source row indexes in result order, possibly repeated
   * @return a new array with one row per position
   * @throws IndexOutOfBoundsException if a selected row is outside the array
   */
  public VariantArray copyPositions(int[] positions) {
    return copyPositions(positions, 0, positions.length);
  }

  /**
   * Gathers rows in the order specified by a slice of the position vector. Repeated positions
   * produce separate rows that share any binary payload by reference. Runs in O(length).
   *
   * @param positions source row indexes in result order, possibly repeated
   * @param offset index of the first entry to read from {@code positions}
   * @param length number of entries to read
   * @return a new array of {@code length} rows
   * @throws IndexOutOfBoundsException if the vector slice or a selected row is out of bounds
   */
  public VariantArray copyPositions(int[] positions, int offset, int length) {
    return copyPositions(0, positions, offset, length);
  }

  /**
   * Gathers positions relative to a source slice in O(length), without a translated index array.
   *
   * @param rowOffset first source row of the slice
   * @param positions relative row indexes
   * @param offset first index in positions
   * @param length number of indexes
   * @return a dense independent copy in selection order
   */
  public VariantArray copyPositions(int rowOffset, int[] positions, int offset, int length) {
    Objects.checkFromIndexSize(offset, length, positions.length);
    Objects.checkFromIndexSize(rowOffset, 0, capacity());
    VariantArray copy = new VariantArray(length, false);
    if (sizes[5] == capacity() && length > 0) {
      copy.binaryValues = new Binary[length];
      for (int i = 0; i < length; i++) {
        int row = positions[offset + i];
        if (rowOffset != 0) {
          row = rowOffset + Objects.checkIndex(row, capacity() - rowOffset);
        }
        Binary value = binaryValues[offsets[row]];
        copy.types[i] = types[row];
        copy.offsets[i] = i;
        copy.binaryValues[i] = value;
      }
      copy.retainedBinaryBytes =
          RamUsageEstimator.sizeOf(copy.binaryValues)
              - RamUsageEstimator.shallowSizeOf(copy.binaryValues);
      copy.sizes[5] = length;
      copy.rowCount = length;
      return copy;
    }
    for (int i = 0; i < length; i++) {
      int row = positions[offset + i];
      if (rowOffset != 0) {
        row = rowOffset + Objects.checkIndex(row, capacity() - rowOffset);
      }
      copy.types[i] = types[row];
      copy.offsets[i] = offsets[row];
    }
    return copy.gather(this);
  }

  // Stage source slots in the destination offsets so random row metadata is read only once.
  private VariantArray gather(VariantArray src) {
    rowCount = capacity();
    for (int i = 0; i < rowCount; i++) {
      if (offsets[i] != UNALLOCATED) {
        sizes[GROUP_BY_TAG[Byte.toUnsignedInt(types[i])]]++;
      }
    }
    allocateGroups();
    Arrays.fill(sizes, 0);
    for (int i = 0; i < rowCount; i++) {
      int slot = offsets[i];
      if (slot != UNALLOCATED) {
        int g = GROUP_BY_TAG[Byte.toUnsignedInt(types[i])];
        int dest = sizes[g]++;
        offsets[i] = dest;
        // All target arrays are exact-sized and initially empty.
        switch (g) {
          case 0 -> booleanValues[dest] = src.booleanValues[slot];
          case 1 -> intValues[dest] = src.intValues[slot];
          case 2 -> longValues[dest] = src.longValues[slot];
          case 3 -> floatValues[dest] = src.floatValues[slot];
          case 4 -> doubleValues[dest] = src.doubleValues[slot];
          case 5 -> {
            Binary value = src.binaryValues[slot];
            retainedBinaryBytes += value.ramBytesUsed();
            binaryValues[dest] = value;
          }
          default -> throw invalid(g);
        }
      }
    }
    return this;
  }

  // Used on fresh arrays with known group counts.
  private void allocateGroups() {
    for (int g = 0; g < sizes.length; g++) {
      if (sizes[g] != 0) {
        resizeGroup(g, sizes[g]);
      }
    }
  }

  /**
   * Appends one row in amortized O(1). Vacant rows also advance the append position.
   *
   * @param src source array, which may be this array
   * @param srcPos source row index
   * @throws IndexOutOfBoundsException if the source row is out of bounds
   * @throws IllegalArgumentException if the result would exceed the array limit
   */
  public void appendFrom(VariantArray src, int srcPos) {
    Objects.checkIndex(srcPos, src.capacity());
    if (rowCount == capacity()) {
      ensureCapacity(rowCount + 1);
    }
    copyRow(src, srcPos, rowCount);
    rowCount++;
  }

  /**
   * Appends a range, including vacant rows, in amortized O(length).
   *
   * @param src source array, which may be this array
   * @param srcPos first source row index
   * @param length number of rows to copy, including vacant rows
   * @throws IndexOutOfBoundsException if the source range is invalid
   * @throws IllegalArgumentException if the result would exceed the array limit
   */
  public void appendFrom(VariantArray src, int srcPos, int length) {
    Objects.checkFromIndexSize(srcPos, length, src.capacity());
    if (length > MAX_ARRAY_SIZE - rowCount) {
      throw invalid(length);
    }
    ensureCapacity(rowCount + length);
    copyRange(src, srcPos, rowCount, length);
  }

  /**
   * Replaces rows in amortized O(length) within existing capacity. Vacant rows clear their
   * destinations. Overlapping ranges follow {@code System.arraycopy} semantics.
   *
   * @param src source array, which may be this array
   * @param srcPos first source row index
   * @param destPos first destination row index
   * @param length number of rows to copy, including vacant rows
   * @throws IndexOutOfBoundsException if either range is invalid
   */
  public void copyFrom(VariantArray src, int srcPos, int destPos, int length) {
    Objects.checkFromIndexSize(srcPos, length, src.capacity());
    Objects.checkFromIndexSize(destPos, length, capacity());
    if (src == this && srcPos == destPos) {
      return;
    }
    if (destPos >= rowCount) {
      copyRange(src, srcPos, destPos, length);
      return;
    }
    copyIntoExistingRows(src, srcPos, destPos, length);
  }

  private void copyIntoExistingRows(VariantArray src, int srcPos, int destPos, int length) {
    boolean backwards = src == this && srcPos < destPos && destPos < srcPos + length;
    for (int i = 0; i < length; i++) {
      int index = backwards ? length - 1 - i : i;
      int from = srcPos + index;
      int to = destPos + index;
      if (src.offsets[from] == UNALLOCATED) {
        clear(to);
      } else {
        byte tag = src.types[from];
        int g = GROUP_BY_TAG[Byte.toUnsignedInt(tag)];
        int slot = reserveSlot(to, tag, g);
        copySlot(src, g, src.offsets[from], slot);
      }
    }
  }

  private void copyRange(VariantArray src, int srcPos, int destPos, int length) {
    if (length == 0) {
      return;
    }
    if (length == 1) {
      copyRow(src, srcPos, destPos);
      rowCount = destPos + 1;
      return;
    }
    // A self-append may include unused capacity. Never read newly appended rows as input.
    int count = Math.min(length, Math.max(0, src.rowCount - srcPos));
    if (srcPos == 0 && count == src.rowCount && count > 0) {
      copyGroups(src);
      // All physical slots are included, even when the source rows have been permuted.
      System.arraycopy(src.types, 0, types, destPos, count);
      int firstGroup = GROUP_BY_TAG[Byte.toUnsignedInt(src.types[0])];
      if (rowCount == 0) {
        System.arraycopy(src.offsets, 0, offsets, destPos, count);
      } else if (src.sizes[firstGroup] == count) {
        // No vacant rows and only one physical group, even for mixed INT32/DATE tags.
        int base = sizes[firstGroup];
        for (int i = 0; i < count; i++) {
          offsets[destPos + i] = src.offsets[i] + base;
        }
      } else {
        for (int i = 0; i < count; i++) {
          int slot = src.offsets[i];
          offsets[destPos + i] =
              slot == UNALLOCATED
                  ? UNALLOCATED
                  : slot + sizes[GROUP_BY_TAG[Byte.toUnsignedInt(src.types[i])]];
        }
      }
      for (int g = 0; g < sizes.length; g++) {
        sizes[g] += src.sizes[g];
      }
      if (owners != null) {
        indexRows(destPos, destPos + count);
      }
    } else if (count > 0) {
      appendSlice(src, srcPos, destPos, count);
    }
    rowCount = Math.max(rowCount, destPos + length);
  }

  // A slice has no group counts. Keep the common path single-pass and undo only the
  // newly appended suffix on failure. Each new slot is at the tail of its group.
  private void appendSlice(VariantArray src, int srcPos, int destPos, int count) {
    long previousBytes = retainedBinaryBytes;
    int i = 0;
    try {
      for (; i < count; i++) {
        copyRow(src, srcPos + i, destPos + i);
      }
    } catch (RuntimeException | OutOfMemoryError failure) {
      while (i > 0) {
        int row = destPos + --i;
        if (offsets[row] == UNALLOCATED) {
          continue;
        }
        int g = GROUP_BY_TAG[Byte.toUnsignedInt(types[row])];
        sizes[g]--;
        if (g == 5) {
          binaryValues[offsets[row]] = null;
        }
        offsets[row] = UNALLOCATED;
        types[row] = 0;
      }
      retainedBinaryBytes = previousBytes;
      throw failure;
    }
  }

  private static int growBulk(int length) {
    return (int) Math.min(MAX_ARRAY_SIZE, 2L * length);
  }

  // Stage values beyond each live prefix. Binary goes last so that a failed allocation
  // never retains new references. Publish counts only after all copies succeed.
  private void copyGroups(VariantArray src) {
    for (int g = 0; g < sizes.length; g++) {
      int count = src.sizes[g];
      if (count == 0) {
        continue;
      }
      int end = sizes[g] + count;
      int current = groupCapacity(g);
      if (end > current) {
        resizeGroup(g, Math.max(end, growBulk(current)));
      }
      if (owners != null) {
        ensureOwnerCapacity(g, end);
      }
      switch (g) {
        case 0 -> System.arraycopy(src.booleanValues, 0, booleanValues, sizes[g], count);
        case 1 -> System.arraycopy(src.intValues, 0, intValues, sizes[g], count);
        case 2 -> System.arraycopy(src.longValues, 0, longValues, sizes[g], count);
        case 3 -> System.arraycopy(src.floatValues, 0, floatValues, sizes[g], count);
        case 4 -> System.arraycopy(src.doubleValues, 0, doubleValues, sizes[g], count);
        case 5 -> System.arraycopy(src.binaryValues, 0, binaryValues, sizes[g], count);
        default -> throw invalid(g);
      }
    }
    retainedBinaryBytes += src.retainedBinaryBytes;
  }

  // Gather a single row without boxing, repeated type checks or allocating a wrapper.
  private void copyRow(VariantArray src, int from, int to) {
    int slot = src.offsets[from];
    if (slot == UNALLOCATED) {
      return;
    }
    byte tag = src.types[from];
    int g = GROUP_BY_TAG[Byte.toUnsignedInt(tag)];
    int dest = sizes[g];
    if (owners != null) {
      prepareOwner(g, dest, to);
    }
    // The destination is vacant. If the typed put fails, restore the mapping and
    // live prefix before propagating the failure. rowCount advances only on success.
    types[to] = tag;
    offsets[to] = dest;
    sizes[g] = dest + 1;
    try {
      copySlot(src, g, slot, dest);
    } catch (RuntimeException | OutOfMemoryError failure) {
      sizes[g] = dest;
      offsets[to] = UNALLOCATED;
      types[to] = 0;
      throw failure;
    }
  }

  private void prepareOwner(int g, int dest, int row) {
    if (dest == owners[g].length) {
      ensureSlot(g, dest);
      ensureOwnerCapacity(g, dest + 1);
    }
    // An unused entry beyond the live prefix needs no cleanup if the typed put fails.
    owners[g][dest] = row;
  }

  private void copySlot(VariantArray src, int g, int from, int to) {
    switch (g) {
      case 0 -> putBoolean(to, src.booleanValues[from]);
      case 1 -> putInt(to, src.intValues[from]);
      case 2 -> putLong(to, src.longValues[from]);
      case 3 -> putFloat(to, src.floatValues[from]);
      case 4 -> putDouble(to, src.doubleValues[from]);
      case 5 -> putBinary(to, src.binaryValues[from]);
      default -> throw invalid(g);
    }
  }

  // Keep small buffers for reuse. Release larger ones only after a sparse batch.
  private static final int RESET_RETAIN_LIMIT = 1024;

  private boolean shouldRelease(int group) {
    int capacity = groupCapacity(group);
    return capacity > RESET_RETAIN_LIMIT && sizes[group] < capacity / 4;
  }

  /**
   * Empties the array for reuse. Releases binary references and the reverse index while retaining
   * row capacity and small or actively used value arrays. Runs in O(rowCount).
   */
  public void reset() {
    Arrays.fill(types, 0, rowCount, (byte) 0);
    Arrays.fill(offsets, 0, rowCount, UNALLOCATED);
    if (shouldRelease(0)) {
      booleanValues = EMPTY_BOOLEAN;
    }
    if (shouldRelease(1)) {
      intValues = EMPTY_INT;
    }
    if (shouldRelease(2)) {
      longValues = EMPTY_LONG;
    }
    if (shouldRelease(3)) {
      floatValues = EMPTY_FLOAT;
    }
    if (shouldRelease(4)) {
      doubleValues = EMPTY_DOUBLE;
    }
    if (shouldRelease(5)) {
      binaryValues = EMPTY_BINARY;
    } else {
      Arrays.fill(binaryValues, 0, sizes[5], null);
    }
    retainedBinaryBytes = 0;
    Arrays.fill(sizes, 0);
    owners = null;
    rowCount = 0;
  }

  /**
   * Computes the encoded size without copying payloads. The caller supplies the row count and null
   * mask separately. Runs in O(count).
   *
   * @param start first row index in this array
   * @param count number of rows in the range
   * @param isNull stable null mask indexed relative to {@code start}
   * @return the number of bytes written by either serialization overload
   * @throws IndexOutOfBoundsException if the range is invalid
   * @throws IllegalArgumentException if a vacant row is marked non-null
   * @throws ArithmeticException if the byte count exceeds {@link Integer#MAX_VALUE}
   */
  public int serializedSize(int start, int count, IntPredicate isNull) {
    Objects.checkFromIndexSize(start, count, capacity());
    long bytes = 5L * count;
    for (int i = 0; i < count; i++) {
      if (isNull.test(i)) {
        continue;
      }
      int row = start + i;
      if (offsets[row] == UNALLOCATED) {
        throw invalid(i);
      }
      int g = GROUP_BY_TAG[Byte.toUnsignedInt(types[row])];
      bytes += WIDTH[g];
      if (g == 5) {
        bytes += binaryValues[offsets[row]].getLength();
      }
    }
    return Math.toIntExact(bytes);
  }

  // A permutation can keep its physical order if every stored slot is included.
  private boolean includesAllSlots(int start, int count, IntPredicate isNull) {
    Objects.checkFromIndexSize(start, count, capacity());
    int live = 0;
    for (int i = 0; i < count; i++) {
      if (!isNull.test(i)) {
        if (offsets[start + i] == UNALLOCATED) {
          throw invalid(i);
        }
        live++;
      }
    }
    for (int size : sizes) {
      live -= size;
    }
    return live == 0;
  }

  // Only six counters are needed. Emit relative slots in row order, then each active group.
  // Exactly one destination is present. Keep the buffer path free of stream adapters.
  private void writeCompact(
      int start, int count, IntPredicate isNull, DataOutputStream stream, ByteBuffer buffer)
      throws IOException {
    int booleans = 0, ints = 0, longs = 0, floats = 0, doubles = 0, binaries = 0;
    int activeGroups = 0;
    for (int i = 0; i < count; i++) {
      byte tag = isNull.test(i) ? 0 : types[start + i];
      if (buffer != null) {
        buffer.put(tag);
      } else {
        stream.writeByte(tag);
      }
    }
    for (int i = 0; i < count; i++) {
      int slot = UNALLOCATED;
      if (!isNull.test(i)) {
        int group = GROUP_BY_TAG[Byte.toUnsignedInt(types[start + i])];
        activeGroups |= 1 << group;
        slot =
            switch (group) {
              case 0 -> booleans++;
              case 1 -> ints++;
              case 2 -> longs++;
              case 3 -> floats++;
              case 4 -> doubles++;
              case 5 -> binaries++;
              default -> throw invalid(group);
            };
      }
      writeInt(stream, buffer, slot);
    }
    for (int g = 0; g < sizes.length; g++) {
      if ((activeGroups & (1 << g)) == 0) {
        continue;
      }
      for (int i = 0; i < count; i++) {
        int row = start + i;
        if (GROUP_BY_TAG[Byte.toUnsignedInt(types[row])] != g || isNull.test(i)) {
          continue;
        }
        int slot = offsets[row];
        switch (g) {
          case 0 -> {
            if (buffer != null) {
              buffer.put((byte) (booleanValues[slot] ? 1 : 0));
            } else {
              stream.writeBoolean(booleanValues[slot]);
            }
          }
          case 1 -> writeInt(stream, buffer, intValues[slot]);
          case 2 -> writeLong(stream, buffer, longValues[slot]);
          case 3 -> writeInt(stream, buffer, Float.floatToRawIntBits(floatValues[slot]));
          case 4 -> writeLong(stream, buffer, Double.doubleToRawLongBits(doubleValues[slot]));
          case 5 -> {
            byte[] bytes = binaryValues[slot].getValues();
            writeInt(stream, buffer, bytes.length);
            if (buffer != null) {
              buffer.put(bytes);
            } else {
              stream.write(bytes);
            }
          }
          default -> throw invalid(g);
        }
      }
    }
  }

  private static void writeInt(DataOutputStream stream, ByteBuffer buffer, int value)
      throws IOException {
    if (buffer != null) {
      buffer.putInt(value);
    } else {
      stream.writeInt(value);
    }
  }

  private static void writeLong(DataOutputStream stream, ByteBuffer buffer, long value)
      throws IOException {
    if (buffer != null) {
      buffer.putLong(value);
    } else {
      stream.writeLong(value);
    }
  }

  /**
   * Writes type tags, big-endian offsets, and dense values in physical group order. The row count
   * and null mask are omitted. The stream remains open.
   *
   * <p>Runs in O(count + payload), where payload is the total number of unmasked binary bytes.
   *
   * @param start first row index in this array
   * @param count number of rows in the range
   * @param isNull stable null mask indexed relative to {@code start}
   * @param out destination stream
   * @throws IndexOutOfBoundsException if the range is invalid
   * @throws IllegalArgumentException if a vacant row is marked non-null
   * @throws IOException if the stream cannot accept the data
   */
  public void serialize(int start, int count, IntPredicate isNull, DataOutputStream out)
      throws IOException {
    if (!includesAllSlots(start, count, isNull)) {
      writeCompact(start, count, isNull, out, null);
      return;
    }
    out.write(types, start, count);
    for (int i = 0; i < count; i++) {
      out.writeInt(offsets[start + i]);
    }
    for (int i = 0; i < sizes[0]; i++) {
      out.writeBoolean(booleanValues[i]);
    }
    for (int i = 0; i < sizes[1]; i++) {
      out.writeInt(intValues[i]);
    }
    for (int i = 0; i < sizes[2]; i++) {
      out.writeLong(longValues[i]);
    }
    for (int i = 0; i < sizes[3]; i++) {
      out.writeInt(Float.floatToRawIntBits(floatValues[i]));
    }
    for (int i = 0; i < sizes[4]; i++) {
      out.writeLong(Double.doubleToRawLongBits(doubleValues[i]));
    }
    for (int i = 0; i < sizes[5]; i++) {
      byte[] bytes = binaryValues[i].getValues();
      out.writeInt(bytes.length);
      out.write(bytes);
    }
  }

  /**
   * Writes the same big-endian layout as {@link #serialize(int, int, IntPredicate,
   * DataOutputStream)}. Advances the buffer position on success and preserves its byte order.
   *
   * <p>Runs in O(count + payload), where payload is the total number of unmasked binary bytes.
   *
   * @param start first row index in this array
   * @param count number of rows in the range
   * @param isNull stable null mask indexed relative to {@code start}
   * @param buffer writable destination at the current position
   * @throws IndexOutOfBoundsException if the range is invalid
   * @throws IllegalArgumentException if a vacant row is marked non-null
   * @throws java.nio.BufferOverflowException if the remaining space is insufficient
   * @throws java.nio.ReadOnlyBufferException if the destination is read-only
   */
  public void serialize(int start, int count, IntPredicate isNull, ByteBuffer buffer) {
    ByteBuffer out = buffer.duplicate().order(ByteOrder.BIG_ENDIAN);
    if (!includesAllSlots(start, count, isNull)) {
      try {
        writeCompact(start, count, isNull, null, out);
      } catch (IOException impossible) {
        throw new AssertionError(impossible);
      }
    } else {
      out.put(types, start, count);
      if (count > 0) {
        out.asIntBuffer().put(offsets, start, count);
        out.position(out.position() + 4 * count);
      }
      for (int i = 0; i < sizes[0]; i++) {
        out.put((byte) (booleanValues[i] ? 1 : 0));
      }
      if (sizes[1] > 0) {
        out.asIntBuffer().put(intValues, 0, sizes[1]);
        out.position(out.position() + 4 * sizes[1]);
      }
      if (sizes[2] > 0) {
        out.asLongBuffer().put(longValues, 0, sizes[2]);
        out.position(out.position() + 8 * sizes[2]);
      }
      if (sizes[3] > 0) {
        out.asFloatBuffer().put(floatValues, 0, sizes[3]);
        out.position(out.position() + 4 * sizes[3]);
      }
      if (sizes[4] > 0) {
        out.asDoubleBuffer().put(doubleValues, 0, sizes[4]);
        out.position(out.position() + 8 * sizes[4]);
      }
      for (int i = 0; i < sizes[5]; i++) {
        byte[] bytes = binaryValues[i].getValues();
        out.putInt(bytes.length).put(bytes);
      }
    }
    buffer.position(out.position());
  }

  private static IllegalArgumentException invalid(int value) {
    return new IllegalArgumentException(Messages.format("error.common.invalid_input", value));
  }

  /**
   * Reads one big-endian block using the externally supplied row count and null mask. Advances the
   * buffer position only on success and preserves its byte order.
   *
   * <p>Runs in O(count + payload), where payload is the total number of unmasked binary bytes.
   *
   * @param buffer source buffer positioned at the first type tag
   * @param count number of rows originally serialized
   * @param isNull original null predicate indexed from zero within the block
   * @return a new array containing the decoded rows in their original logical order
   * @throws IllegalArgumentException if the count is invalid, the data is truncated, or the encoded
   *     slots are inconsistent with the types or mask
   */
  public static VariantArray deserialize(ByteBuffer buffer, int count, IntPredicate isNull) {
    ByteBuffer in = buffer.duplicate().order(ByteOrder.BIG_ENDIAN);
    if (count < 0 || count > in.remaining() / 5) {
      throw invalid(count);
    }
    VariantArray a = new VariantArray(count, false);
    in.get(a.types);
    in.asIntBuffer().get(a.offsets);
    in.position(in.position() + Integer.BYTES * count);
    a.validateHeader(isNull, in.remaining());
    a.allocateGroups();
    for (int i = 0; i < a.sizes[0]; i++) {
      a.booleanValues[i] = decodeBoolean(in.get());
    }
    if (a.sizes[1] > 0) {
      in.asIntBuffer().get(a.intValues);
      in.position(in.position() + 4 * a.sizes[1]);
    }
    if (a.sizes[2] > 0) {
      in.asLongBuffer().get(a.longValues);
      in.position(in.position() + 8 * a.sizes[2]);
    }
    if (a.sizes[3] > 0) {
      in.asFloatBuffer().get(a.floatValues);
      in.position(in.position() + 4 * a.sizes[3]);
    }
    if (a.sizes[4] > 0) {
      in.asDoubleBuffer().get(a.doubleValues);
      in.position(in.position() + 8 * a.sizes[4]);
    }
    for (int i = 0; i < a.sizes[5]; i++) {
      if (in.remaining() < Integer.BYTES) {
        throw invalid(in.remaining());
      }
      int length = in.getInt();
      if (length < 0 || length > in.remaining()) {
        throw invalid(length);
      }
      byte[] bytes = new byte[length];
      in.get(bytes);
      a.putBinary(i, new Binary(bytes));
    }
    a.rowCount = count;
    buffer.position(in.position());
    return a;
  }

  /**
   * Reads one big-endian block, inferring the null mask from the vacant rows recorded in the
   * serialized slots. Use this overload when the block carries no external null mask.
   *
   * <p>Runs in O(count + payload), where payload is the total number of unmasked binary bytes.
   *
   * @param buffer source buffer positioned at the first type tag
   * @param count number of rows originally serialized
   * @return a new array containing the decoded rows in their original logical order
   * @throws IllegalArgumentException if the count is invalid, the data is truncated, or the encoded
   *     slots are inconsistent with the types or mask
   */
  public static VariantArray deserialize(ByteBuffer buffer, int count) {
    ByteBuffer peek = buffer.duplicate().order(ByteOrder.BIG_ENDIAN);
    if (count < 0 || count > peek.remaining() / 5) {
      throw invalid(count);
    }
    peek.position(peek.position() + count);
    boolean[] nulls = new boolean[count];
    for (int i = 0; i < count; i++) {
      nulls[i] = peek.getInt() == UNALLOCATED;
    }
    return deserialize(buffer, count, i -> nulls[i]);
  }

  private static boolean decodeBoolean(byte value) {
    if (value != 0 && value != 1) {
      throw invalid(value);
    }
    return value != 0;
  }

  private void validateHeader(IntPredicate isNull, long remaining) {
    boolean ordered = true;
    long minimumBytes = 0;
    for (int i = 0; i < offsets.length; i++) {
      int slot = offsets[i];
      if (isNull.test(i)) {
        if (slot != UNALLOCATED) {
          throw invalid(slot);
        }
        types[i] = 0;
        continue;
      }
      if (slot < 0) {
        throw invalid(slot);
      }
      int g = group(getValueType(i));
      int expected = sizes[g]++;
      if (slot != expected) {
        ordered = false;
      }
      minimumBytes += WIDTH[g];
    }
    if (remaining < minimumBytes) {
      throw invalid((int) remaining);
    }
    // Sequential offsets already establish a bijection. Only permutations need a second pass.
    if (ordered) {
      return;
    }
    boolean[][] seen = new boolean[sizes.length][];
    for (int g = 0; g < sizes.length; g++) {
      if (sizes[g] > 0) {
        seen[g] = new boolean[sizes[g]];
      }
    }
    for (int i = 0; i < offsets.length; i++) {
      int slot = offsets[i];
      if (slot != UNALLOCATED) {
        boolean[] used = seen[GROUP_BY_TAG[Byte.toUnsignedInt(types[i])]];
        if (slot >= used.length || used[slot]) {
          throw invalid(slot);
        }
        used[slot] = true;
      }
    }
  }

  // Limit the initial offset allocation until the stream supplies the header.
  private static final int STREAM_HEADER_CHUNK = 8192;

  /**
   * Reads one big-endian block in O(count + payload) time without closing the stream.
   *
   * <p>Callers reading untrusted streams should enforce their block size and row limits. A complete
   * header still requires storage proportional to the declared number of rows.
   *
   * @param in input positioned at the first type tag
   * @param count number of encoded rows
   * @param isNull original null mask relative to the start of the block
   * @return decoded rows in logical order
   * @throws IOException on truncated input or an I/O failure
   * @throws IllegalArgumentException for invalid types, offsets, lengths or boolean values
   */
  public static VariantArray deserialize(DataInputStream in, int count, IntPredicate isNull)
      throws IOException {
    checkCapacity(count);
    // A stream has no reliable remaining-byte count. Read the tags before committing to
    // the larger offset allocation, and grow large headers only as data arrives.
    byte[] tags = in.readNBytes(count);
    if (tags.length != count) {
      throw new EOFException();
    }
    int[] slots = new int[Math.min(count, STREAM_HEADER_CHUNK)];
    for (int i = 0; i < count; i++) {
      int slot = in.readInt();
      if (i == slots.length) {
        slots = Arrays.copyOf(slots, Math.min(count, growBulk(i)));
      }
      slots[i] = slot;
    }
    VariantArray a = new VariantArray(tags, slots);
    a.validateHeader(isNull, Long.MAX_VALUE);
    a.readGroups(in);
    a.rowCount = count;
    return a;
  }

  /**
   * Reads one big-endian block, inferring the null mask from the vacant rows recorded in the
   * serialized slots. Use this overload when the block carries no external null mask.
   *
   * @param in input positioned at the first type tag
   * @param count number of encoded rows
   * @return decoded rows in logical order
   * @throws IOException on truncated input or an I/O failure
   * @throws IllegalArgumentException for invalid types, offsets, lengths or boolean values
   */
  public static VariantArray deserialize(DataInputStream in, int count) throws IOException {
    checkCapacity(count);
    byte[] tags = in.readNBytes(count);
    if (tags.length != count) {
      throw new EOFException();
    }
    int[] slots = new int[Math.min(count, STREAM_HEADER_CHUNK)];
    for (int i = 0; i < count; i++) {
      int slot = in.readInt();
      if (i == slots.length) {
        slots = Arrays.copyOf(slots, Math.min(count, growBulk(i)));
      }
      slots[i] = slot;
    }
    VariantArray a = new VariantArray(tags, slots);
    a.validateHeader(i -> a.offsets[i] == UNALLOCATED, Long.MAX_VALUE);
    a.readGroups(in);
    a.rowCount = count;
    return a;
  }

  private void readGroups(DataInputStream in) throws IOException {
    allocateGroups();
    for (int i = 0; i < sizes[0]; i++) {
      booleanValues[i] = decodeBoolean(in.readByte());
    }
    for (int i = 0; i < sizes[1]; i++) {
      intValues[i] = in.readInt();
    }
    for (int i = 0; i < sizes[2]; i++) {
      longValues[i] = in.readLong();
    }
    for (int i = 0; i < sizes[3]; i++) {
      floatValues[i] = in.readFloat();
    }
    for (int i = 0; i < sizes[4]; i++) {
      doubleValues[i] = in.readDouble();
    }
    for (int i = 0; i < sizes[5]; i++) {
      int length = in.readInt();
      if (length < 0) {
        throw invalid(length);
      }
      byte[] bytes = in.readNBytes(length);
      if (bytes.length != length) {
        throw new EOFException();
      }
      putBinary(i, new Binary(bytes));
    }
  }
}
