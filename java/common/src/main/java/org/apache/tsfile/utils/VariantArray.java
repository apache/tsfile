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
import java.lang.reflect.Array;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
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

  private static final int STREAM_BUFFER_BYTES = 8192;
  private static final int BULK_THRESHOLD = 16;

  // Share empty buffers until the first write.
  private static final boolean[] EMPTY_BOOLEAN = new boolean[0];
  private static final int[] EMPTY_INT = new int[0];
  private static final long[] EMPTY_LONG = new long[0];
  private static final float[] EMPTY_FLOAT = new float[0];
  private static final double[] EMPTY_DOUBLE = new double[0];
  private static final Binary[] EMPTY_BINARY = new Binary[0];

  // Physical group indexes shared by WIDTH, GROUP_TYPE_ORDINALS and sizes.
  private static final int BOOLEAN_GROUP = 0;
  private static final int INT_GROUP = 1;
  private static final int LONG_GROUP = 2;
  private static final int FLOAT_GROUP = 3;
  private static final int DOUBLE_GROUP = 4;
  private static final int BINARY_GROUP = 5;

  // Bytes per fixed-width value, including just the length prefix for binary values.
  private static final int[] WIDTH = {1, 4, 8, 4, 8, 4};
  private static final int UNALLOCATED = -1;
  private static final byte NULL_MARKER = -1;
  private static final byte END_MARKER = -2;
  // Group headers use stable TSDataType.getType() codes, not enum.ordinal() or group indexes.
  private static final byte[] GROUP_TYPE_ORDINALS = {
    TSDataType.BOOLEAN.getType(), TSDataType.INT32.getType(), TSDataType.INT64.getType(),
    TSDataType.FLOAT.getType(), TSDataType.DOUBLE.getType(), TSDataType.TEXT.getType()
  };
  // Unsupported type codes (including NULL_MARKER) do not belong to any physical group.
  private static final byte[] GROUP_BY_TYPE_ORDINAL = new byte[256];

  static {
    Arrays.fill(GROUP_BY_TYPE_ORDINAL, (byte) -1);
    for (TSDataType type : TSDataType.values()) {
      if (type != TSDataType.VECTOR && type != TSDataType.UNKNOWN && type != TSDataType.VARIANT) {
        GROUP_BY_TYPE_ORDINAL[Byte.toUnsignedInt(type.getType())] = (byte) group(type);
      }
    }
  }

  private static final long INSTANCE_SIZE =
      RamUsageEstimator.shallowSizeOfInstance(VariantArray.class);

  // Each row stores a logical type code and a physical slot, or UNALLOCATED for a gap.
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
  private final int[] sizes = new int[GROUP_TYPE_ORDINALS.length];

  // owners[g][slot] maps a dense slot back to its row. Append-only arrays need no index.
  private int[][] owners;

  // Next append position, including gaps.
  private int rowCount;

  // A swap, backfill or copy of a permuted array may have disturbed the slot order.
  private boolean needsOrderCheck;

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

  // Physical storage is shared, while the original logical type stays on each row.
  private static int group(TSDataType type) {
    if (type == null) {
      throw unsupported(null);
    }
    return switch (type) {
      case BOOLEAN -> BOOLEAN_GROUP;
      case INT32, DATE -> INT_GROUP;
      case INT64, TIMESTAMP -> LONG_GROUP;
      case FLOAT -> FLOAT_GROUP;
      case DOUBLE -> DOUBLE_GROUP;
      case TEXT, STRING, BLOB, OBJECT -> BINARY_GROUP;
      case VECTOR, UNKNOWN, VARIANT -> throw unsupported(type);
    };
  }

  private static IllegalArgumentException unsupported(TSDataType type) {
    return new IllegalArgumentException(
        Messages.format("error.common.unsupported_data_type", type));
  }

  private static void checkCapacity(int capacity) {
    if (capacity < 0 || capacity > MAX_ARRAY_SIZE) {
      throw invalid("capacity", capacity);
    }
  }

  private int sizeToGrow(int length) {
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

  /** Returns whether the row has no stored value, ignoring external null masks. */
  public boolean isVacant(int row) {
    return offsets[row] == UNALLOCATED;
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
        owners[GROUP_BY_TYPE_ORDINAL[Byte.toUnsignedInt(types[row])]][slot] = row;
      }
    }
  }

  // Grow the index by demand, independently of retained buffer capacity.
  private void ensureOwnerCapacity(int g, int required) {
    int[] rows = owners[g];
    if (required > rows.length) {
      int length = Math.min(groupCapacity(g), Math.max(required, sizeToGrow(rows.length)));
      owners[g] = Arrays.copyOf(rows, length);
    }
  }

  /**
   * Writes a null at {@code row}. A null occupies a logical row even though it has no physical
   * slot. For example, column builders call {@code clear(getRowCount())} to append a null without
   * letting the next write overwrite it. Clearing an existing row leaves the row count unchanged.
   *
   * <p>Takes O(1) after optional O(rowCount) reverse index setup.
   *
   * @param row zero-based row index
   */
  public void clear(int row) {
    int slot = offsets[row];
    rowCount = Math.max(rowCount, row + 1);
    if (slot == UNALLOCATED) {
      return;
    }
    int g = GROUP_BY_TYPE_ORDINAL[Byte.toUnsignedInt(types[row])];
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
      needsOrderCheck = true;
      offsets[movedRow] = slot;
      owners[g][slot] = movedRow;
    }
    sizes[g] = last;
    if (g == BINARY_GROUP) {
      // Moving a value via putBinary already replaced the charge for the removed slot.
      retainedBinaryBytes -= binaryValues[last].ramBytesUsed();
      binaryValues[last] = null;
    }
  }

  // Allocate before releasing the old slot. The index never outgrows its value array.
  private int reserveSlot(int row, byte typeCode, int g) {
    int old = offsets[row];
    int previous = GROUP_BY_TYPE_ORDINAL[Byte.toUnsignedInt(types[row])];
    if (old != UNALLOCATED && previous == g) {
      types[row] = typeCode;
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
    needsOrderCheck |= row < rowCount;
    rowCount = Math.max(rowCount, row + 1);
    types[row] = typeCode;
    offsets[row] = slot;
    sizes[g]++;
    if (owners != null) {
      owners[g][slot] = row;
    }
    return slot;
  }

  private int groupCapacity(int g) {
    return switch (g) {
      case BOOLEAN_GROUP -> booleanValues.length;
      case INT_GROUP -> intValues.length;
      case LONG_GROUP -> longValues.length;
      case FLOAT_GROUP -> floatValues.length;
      case DOUBLE_GROUP -> doubleValues.length;
      case BINARY_GROUP -> binaryValues.length;
      default -> throw invalid("group", g);
    };
  }

  private void ensureSlot(int g, int slot) {
    if (slot < groupCapacity(g)) {
      return;
    }
    resizeGroup(g, sizeToGrow(slot));
  }

  private void resizeGroup(int g, int length) {
    switch (g) {
      case BOOLEAN_GROUP -> booleanValues = Arrays.copyOf(booleanValues, length);
      case INT_GROUP -> intValues = Arrays.copyOf(intValues, length);
      case LONG_GROUP -> longValues = Arrays.copyOf(longValues, length);
      case FLOAT_GROUP -> floatValues = Arrays.copyOf(floatValues, length);
      case DOUBLE_GROUP -> doubleValues = Arrays.copyOf(doubleValues, length);
      case BINARY_GROUP -> binaryValues = Arrays.copyOf(binaryValues, length);
      default -> throw invalid("group", g);
    }
  }

  /** Stores a {@code BOOLEAN} value at {@code row} in amortized O(1). */
  public void setBoolean(int row, boolean value) {
    int slot = reserveSlot(row, TSDataType.BOOLEAN.getType(), BOOLEAN_GROUP);
    booleanValues[slot] = value;
  }

  private void putBoolean(int slot, boolean value) {
    if (slot == booleanValues.length) {
      booleanValues = Arrays.copyOf(booleanValues, sizeToGrow(slot));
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
    if (group(type) != INT_GROUP) {
      throw unsupported(type);
    }
    int slot = reserveSlot(row, type.getType(), INT_GROUP);
    intValues[slot] = value;
  }

  private void putInt(int slot, int value) {
    if (slot == intValues.length) {
      intValues = Arrays.copyOf(intValues, sizeToGrow(slot));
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
    if (group(type) != LONG_GROUP) {
      throw unsupported(type);
    }
    int slot = reserveSlot(row, type.getType(), LONG_GROUP);
    longValues[slot] = value;
  }

  private void putLong(int slot, long value) {
    if (slot == longValues.length) {
      longValues = Arrays.copyOf(longValues, sizeToGrow(slot));
    }
    longValues[slot] = value;
  }

  /** Stores a {@code FLOAT} value at {@code row} in amortized O(1). */
  public void setFloat(int row, float value) {
    int slot = reserveSlot(row, TSDataType.FLOAT.getType(), FLOAT_GROUP);
    floatValues[slot] = value;
  }

  private void putFloat(int slot, float value) {
    if (slot == floatValues.length) {
      floatValues = Arrays.copyOf(floatValues, sizeToGrow(slot));
    }
    floatValues[slot] = value;
  }

  /** Stores a {@code DOUBLE} value at {@code row} in amortized O(1). */
  public void setDouble(int row, double value) {
    int slot = reserveSlot(row, TSDataType.DOUBLE.getType(), DOUBLE_GROUP);
    doubleValues[slot] = value;
  }

  private void putDouble(int slot, double value) {
    if (slot == doubleValues.length) {
      doubleValues = Arrays.copyOf(doubleValues, sizeToGrow(slot));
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
    if (group(type) != BINARY_GROUP) {
      throw unsupported(type);
    }
    int slot = reserveSlot(row, type.getType(), BINARY_GROUP);
    putBinary(slot, value);
  }

  private void putBinary(int slot, Binary value) {
    if (slot == binaryValues.length) {
      int length = sizeToGrow(slot);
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
   * Uses the wrapper's type. Use {@link #setValue(int, TsPrimitiveType, TSDataType)} to preserve
   * the original logical type. Runs in amortized O(1).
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
      case VECTOR, UNKNOWN, VARIANT -> throw unsupported(type);
    }
  }

  private int offset(int row, int expectedGroup) {
    TSDataType type = getValueType(row);
    if (type == null || group(type) != expectedGroup) {
      throw unsupported(type);
    }
    return offsets[row];
  }

  /** Reads {@code row} stored as {@code BOOLEAN} in O(1). */
  public boolean getBoolean(int row) {
    return booleanValues[offset(row, BOOLEAN_GROUP)];
  }

  /** Reads {@code row} stored as {@code INT32} or {@code DATE} in O(1). */
  public int getInt(int row) {
    return intValues[offset(row, INT_GROUP)];
  }

  /** Reads {@code row} stored as {@code INT64} or {@code TIMESTAMP} in O(1). */
  public long getLong(int row) {
    return longValues[offset(row, LONG_GROUP)];
  }

  /** Reads {@code row} stored as {@code FLOAT} in O(1). */
  public float getFloat(int row) {
    return floatValues[offset(row, FLOAT_GROUP)];
  }

  /** Reads {@code row} stored as {@code DOUBLE} in O(1). */
  public double getDouble(int row) {
    return doubleValues[offset(row, DOUBLE_GROUP)];
  }

  /** Returns the shared binary reference for {@code row} in O(1). */
  public Binary getBinary(int row) {
    return binaryValues[offset(row, BINARY_GROUP)];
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
      case INT_GROUP -> intValues[slot];
      case LONG_GROUP -> (int) longValues[slot];
      case FLOAT_GROUP -> (int) floatValues[slot];
      case DOUBLE_GROUP -> (int) doubleValues[slot];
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
      case INT_GROUP -> intValues[slot];
      case LONG_GROUP -> longValues[slot];
      case FLOAT_GROUP -> (long) floatValues[slot];
      case DOUBLE_GROUP -> (long) doubleValues[slot];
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
      case INT_GROUP -> intValues[slot];
      case LONG_GROUP -> longValues[slot];
      case FLOAT_GROUP -> floatValues[slot];
      case DOUBLE_GROUP -> (float) doubleValues[slot];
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
      case INT_GROUP -> intValues[slot];
      case LONG_GROUP -> longValues[slot];
      case FLOAT_GROUP -> floatValues[slot];
      case DOUBLE_GROUP -> doubleValues[slot];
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
      case VECTOR, UNKNOWN, VARIANT -> throw unsupported(type);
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
      case BOOLEAN_GROUP -> booleanValues[slot];
      case INT_GROUP -> intValues[slot];
      case LONG_GROUP -> longValues[slot];
      case FLOAT_GROUP -> floatValues[slot];
      case DOUBLE_GROUP -> doubleValues[slot];
      case BINARY_GROUP -> binaryValues[slot];
      default -> throw unsupported(type);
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
    int a = offsets[row];
    int b = other.offsets[otherRow];
    if (a == UNALLOCATED || b == UNALLOCATED) {
      return a == b;
    }
    if (types[row] != other.types[otherRow]) {
      return false;
    }
    int typeCode = Byte.toUnsignedInt(types[row]);
    return switch (GROUP_BY_TYPE_ORDINAL[typeCode]) {
      case BOOLEAN_GROUP -> booleanValues[a] == other.booleanValues[b];
      case INT_GROUP -> intValues[a] == other.intValues[b];
      case LONG_GROUP -> longValues[a] == other.longValues[b];
      case FLOAT_GROUP -> Float.compare(floatValues[a], other.floatValues[b]) == 0;
      case DOUBLE_GROUP -> Double.compare(doubleValues[a], other.doubleValues[b]) == 0;
      case BINARY_GROUP ->
          Arrays.equals(binaryValues[a].getValues(), other.binaryValues[b].getValues());
      default -> throw invalid("type", typeCode);
    };
  }

  /**
   * Hashes the logical type and stored value consistently with {@link #positionEquals}. The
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
    int typeCode = Byte.toUnsignedInt(types[row]);
    int hash =
        switch (GROUP_BY_TYPE_ORDINAL[typeCode]) {
          case BOOLEAN_GROUP -> Boolean.hashCode(booleanValues[slot]);
          case INT_GROUP -> Integer.hashCode(intValues[slot]);
          case LONG_GROUP -> Long.hashCode(longValues[slot]);
          case FLOAT_GROUP -> Float.hashCode(floatValues[slot]);
          case DOUBLE_GROUP -> Double.hashCode(doubleValues[slot]);
          case BINARY_GROUP -> binaryValues[slot].hashCode();
          default -> throw invalid("type", typeCode);
        };
    return 31 * typeCode + hash;
  }

  /**
   * Exchanges two rows within capacity in O(1). A column can have trailing null rows beyond the
   * last stored value. Reversing it may move a value into such a row, extending the written range.
   * Swapping two vacant rows does nothing.
   *
   * @param left first row index
   * @param right second row index
   */
  public void swap(int left, int right) {
    byte typeCode = types[left];
    int offset = offsets[left];
    if (left == right || (offset == UNALLOCATED && offsets[right] == UNALLOCATED)) {
      return;
    }
    types[left] = types[right];
    offsets[left] = offsets[right];
    types[right] = typeCode;
    offsets[right] = offset;
    needsOrderCheck = true;
    rowCount = Math.max(rowCount, Math.max(left, right) + 1);
    if (owners != null) {
      indexRows(left, left + 1);
      indexRows(right, right + 1);
    }
  }

  /**
   * Measures the stored payload only, excluding the type code, slot offset, and binary length
   * prefix.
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
    int g = GROUP_BY_TYPE_ORDINAL[Byte.toUnsignedInt(types[row])];
    return g == BINARY_GROUP ? binaryValues[slot].getLength() : WIDTH[g];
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
    if (sizes[BINARY_GROUP] == capacity() && length > 0) {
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
      copy.sizes[BINARY_GROUP] = length;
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
        sizes[GROUP_BY_TYPE_ORDINAL[Byte.toUnsignedInt(types[i])]]++;
      }
    }
    allocateGroups();
    Arrays.fill(sizes, 0);
    for (int i = 0; i < rowCount; i++) {
      int slot = offsets[i];
      if (slot != UNALLOCATED) {
        int g = GROUP_BY_TYPE_ORDINAL[Byte.toUnsignedInt(types[i])];
        int dest = sizes[g]++;
        offsets[i] = dest;
        // All target arrays are exact-sized and initially empty.
        switch (g) {
          case BOOLEAN_GROUP -> booleanValues[dest] = src.booleanValues[slot];
          case INT_GROUP -> intValues[dest] = src.intValues[slot];
          case LONG_GROUP -> longValues[dest] = src.longValues[slot];
          case FLOAT_GROUP -> floatValues[dest] = src.floatValues[slot];
          case DOUBLE_GROUP -> doubleValues[dest] = src.doubleValues[slot];
          case BINARY_GROUP -> {
            Binary value = src.binaryValues[slot];
            retainedBinaryBytes += value.ramBytesUsed();
            binaryValues[dest] = value;
          }
          default -> throw invalid("group", g);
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
      throw invalid("append", rowCount, length);
    }
    ensureCapacity(rowCount + length);
    copyRange(src, srcPos, rowCount, length);
  }

  /**
   * Copies a dense range in logical row order into a primitive array or {@code Binary[]}. Rows must
   * share a physical group, as for the typed getters. For example, INT32 and DATE can both be
   * copied into an {@code int[]}. Binary payloads are shared.
   *
   * @param srcPos first source row
   * @param dest destination array matching the physical group
   * @param destPos first destination index
   * @param length number of rows to copy
   * @throws IndexOutOfBoundsException if either range is invalid
   * @throws IllegalArgumentException if a row is vacant or the range spans physical groups
   * @throws ArrayStoreException if the destination array has the wrong type
   */
  public void copyTo(int srcPos, Object dest, int destPos, int length) {
    Objects.checkFromIndexSize(srcPos, length, capacity());
    Objects.checkFromIndexSize(destPos, length, Array.getLength(dest));
    if (length == 0) {
      return;
    }
    int g = checkedGroup(srcPos);
    Object source =
        switch (g) {
          case BOOLEAN_GROUP -> booleanValues;
          case INT_GROUP -> intValues;
          case LONG_GROUP -> longValues;
          case FLOAT_GROUP -> floatValues;
          case DOUBLE_GROUP -> doubleValues;
          case BINARY_GROUP -> binaryValues;
          default -> throw invalid("group", g);
        };
    if (source.getClass() != dest.getClass()) {
      throw new ArrayStoreException();
    }
    int first = offsets[srcPos];
    if (isContiguousRange(srcPos, length, g, first)) {
      System.arraycopy(source, first, dest, destPos, length);
      return;
    }
    for (int i = 0; i < length; i++) {
      int slot = offsets[srcPos + i];
      int index = destPos + i;
      switch (g) {
        case BOOLEAN_GROUP -> ((boolean[]) dest)[index] = booleanValues[slot];
        case INT_GROUP -> ((int[]) dest)[index] = intValues[slot];
        case LONG_GROUP -> ((long[]) dest)[index] = longValues[slot];
        case FLOAT_GROUP -> ((float[]) dest)[index] = floatValues[slot];
        case DOUBLE_GROUP -> ((double[]) dest)[index] = doubleValues[slot];
        case BINARY_GROUP -> ((Binary[]) dest)[index] = binaryValues[slot];
        default -> throw invalid("group", g);
      }
    }
  }

  private boolean isContiguousRange(int start, int length, int g, int first) {
    // In row order, each row advances this group's slot by at most one. Matching endpoints
    // prove that no row in between is vacant or belongs to another group.
    if (!needsOrderCheck && offset(start + length - 1, g) - first == length - 1) {
      return true;
    }
    // Validate every row before writing, even after finding a noncontiguous slot.
    boolean contiguous = true;
    for (int i = 1; i < length; i++) {
      contiguous &= offset(start + i, g) == first + i;
    }
    return contiguous;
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
        byte typeCode = src.types[from];
        int g = GROUP_BY_TYPE_ORDINAL[Byte.toUnsignedInt(typeCode)];
        int slot = reserveSlot(to, typeCode, g);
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
      needsOrderCheck |= src.needsOrderCheck;
      // All physical slots are included, even when the source rows have been permuted.
      System.arraycopy(src.types, 0, types, destPos, count);
      int firstGroup = GROUP_BY_TYPE_ORDINAL[Byte.toUnsignedInt(src.types[0])];
      if (rowCount == 0) {
        System.arraycopy(src.offsets, 0, offsets, destPos, count);
      } else if (src.sizes[firstGroup] == count) {
        // No vacant rows and only one physical group, even for mixed INT32/DATE types.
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
                  : slot + sizes[GROUP_BY_TYPE_ORDINAL[Byte.toUnsignedInt(src.types[i])]];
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
        int g = GROUP_BY_TYPE_ORDINAL[Byte.toUnsignedInt(types[row])];
        sizes[g]--;
        if (g == BINARY_GROUP) {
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
        case BOOLEAN_GROUP ->
            System.arraycopy(src.booleanValues, 0, booleanValues, sizes[g], count);
        case INT_GROUP -> System.arraycopy(src.intValues, 0, intValues, sizes[g], count);
        case LONG_GROUP -> System.arraycopy(src.longValues, 0, longValues, sizes[g], count);
        case FLOAT_GROUP -> System.arraycopy(src.floatValues, 0, floatValues, sizes[g], count);
        case DOUBLE_GROUP -> System.arraycopy(src.doubleValues, 0, doubleValues, sizes[g], count);
        case BINARY_GROUP -> System.arraycopy(src.binaryValues, 0, binaryValues, sizes[g], count);
        default -> throw invalid("group", g);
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
    byte typeCode = src.types[from];
    int g = GROUP_BY_TYPE_ORDINAL[Byte.toUnsignedInt(typeCode)];
    int dest = sizes[g];
    if (owners != null) {
      prepareOwner(g, dest, to);
    }
    // The destination is vacant. If the typed put fails, restore the mapping and
    // live prefix before propagating the failure. rowCount advances only on success.
    types[to] = typeCode;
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
      case BOOLEAN_GROUP -> putBoolean(to, src.booleanValues[from]);
      case INT_GROUP -> putInt(to, src.intValues[from]);
      case LONG_GROUP -> putLong(to, src.longValues[from]);
      case FLOAT_GROUP -> putFloat(to, src.floatValues[from]);
      case DOUBLE_GROUP -> putDouble(to, src.doubleValues[from]);
      case BINARY_GROUP -> putBinary(to, src.binaryValues[from]);
      default -> throw invalid("group", g);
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
    if (shouldRelease(BOOLEAN_GROUP)) {
      booleanValues = EMPTY_BOOLEAN;
    }
    if (shouldRelease(INT_GROUP)) {
      intValues = EMPTY_INT;
    }
    if (shouldRelease(LONG_GROUP)) {
      longValues = EMPTY_LONG;
    }
    if (shouldRelease(FLOAT_GROUP)) {
      floatValues = EMPTY_FLOAT;
    }
    if (shouldRelease(DOUBLE_GROUP)) {
      doubleValues = EMPTY_DOUBLE;
    }
    if (shouldRelease(BINARY_GROUP)) {
      binaryValues = EMPTY_BINARY;
    } else {
      Arrays.fill(binaryValues, 0, sizes[BINARY_GROUP], null);
    }
    retainedBinaryBytes = 0;
    Arrays.fill(sizes, 0);
    owners = null;
    needsOrderCheck = false;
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
    long bytes = count + 1L; // One type code per row and the end marker.
    // Bit g accounts for one header for physical group g.
    int groupMask = 0;
    for (int i = 0; i < count; i++) {
      if (isNull.test(i)) {
        continue;
      }
      int row = start + i;
      int g = checkedGroup(row);
      groupMask |= 1 << g;
      bytes += valueSize(row, g);
    }
    return Math.toIntExact(bytes + Integer.bitCount(groupMask));
  }

  /**
   * Computes the size of the single block written by {@link #serialize(List, IntPredicate,
   * DataOutputStream)}.
   *
   * @param ranges half-open source ranges {@code [start, end)} in output order
   * @param isNull stable null mask indexed by absolute source row
   * @throws IndexOutOfBoundsException if a range is invalid
   * @throws IllegalArgumentException if a vacant row is marked non-null
   * @throws ArithmeticException if the byte count exceeds {@link Integer#MAX_VALUE}
   */
  public int serializedSize(List<int[]> ranges, IntPredicate isNull) {
    long bytes = 1; // One end marker for all ranges.
    int groupMask = 0;
    for (int[] range : ranges) {
      bytes += checkedLength(range);
      for (int row = range[0]; row < range[1]; row++) {
        if (!isNull.test(row)) {
          int g = checkedGroup(row);
          groupMask |= 1 << g;
          bytes += valueSize(row, g);
        }
      }
    }
    return Math.toIntExact(bytes + Integer.bitCount(groupMask));
  }

  private int checkedLength(int[] range) {
    Objects.checkFromToIndex(range[0], range[1], capacity());
    return range[1] - range[0];
  }

  private int checkedGroup(int row) {
    if (isVacant(row)) {
      throw invalid("vacant_row", row);
    }
    return GROUP_BY_TYPE_ORDINAL[Byte.toUnsignedInt(types[row])];
  }

  private long valueSize(int row, int group) {
    return WIDTH[group] + (group == BINARY_GROUP ? binaryValues[offsets[row]].getLength() : 0L);
  }

  private void writeBlock(
      int start, int count, IntPredicate isNull, DataOutputStream stream, ByteBuffer buffer)
      throws IOException {
    Objects.checkFromIndexSize(start, count, capacity());
    int live = 0;
    for (int i = 0; i < count; i++) {
      if (!isNull.test(i)) {
        if (isVacant(start + i)) {
          throw invalid("vacant_row", start + i);
        }
        live++;
      }
    }
    IntPredicate nulls = live == count ? null : isNull;
    writeTypeCodes(start, count, nulls, stream, buffer);
    if (canWriteDirectly(start, count, live)) {
      ByteBuffer scratch = null;
      for (int g = 0; g < sizes.length; g++) {
        if (sizes[g] != 0) {
          writeByte(stream, buffer, GROUP_TYPE_ORDINALS[g]);
          if (stream != null && g != BINARY_GROUP && sizes[g] >= BULK_THRESHOLD) {
            if (scratch == null) {
              scratch = streamBuffer(sizes);
            }
            writeFixedGroup(g, stream, scratch);
          } else {
            writeGroup(g, 0, sizes[g], stream, buffer);
          }
        }
      }
    } else if (live > 0) {
      writeSelected(start, count, nulls, stream, buffer);
    }
    writeByte(stream, buffer, END_MARKER);
  }

  // Nulls need a distinct marker on the wire. Patch the buffer in place, or batch stream writes
  // with bounded scratch space instead of copying the whole column.
  private void writeTypeCodes(
      int start, int count, IntPredicate nulls, DataOutputStream stream, ByteBuffer buffer)
      throws IOException {
    if (buffer != null) {
      int pos = buffer.position();
      buffer.put(types, start, count);
      if (nulls != null) {
        for (int i = 0; i < count; i++) {
          if (nulls.test(i)) {
            buffer.put(pos + i, NULL_MARKER);
          }
        }
      }
    } else if (nulls == null) {
      stream.write(types, start, count);
    } else {
      byte[] typeCodes = new byte[Math.min(256, count)];
      for (int i = 0; i < count; ) {
        int n = Math.min(typeCodes.length, count - i);
        for (int j = 0; j < n; j++) {
          typeCodes[j] = nulls.test(i + j) ? NULL_MARKER : types[start + i + j];
        }
        stream.write(typeCodes, 0, n);
        i += n;
      }
    }
  }

  // A swap or backfill may still leave every group in row order. Verify once before bulk output.
  private boolean canWriteDirectly(int start, int count, int live) {
    int stored = 0;
    for (int size : sizes) {
      stored += size;
    }
    if (live != stored) {
      return false;
    }
    if (!needsOrderCheck) {
      return true;
    }
    int[] next = new int[sizes.length];
    for (int row = start; row < start + count; row++) {
      if (offsets[row] != UNALLOCATED) {
        int g = GROUP_BY_TYPE_ORDINAL[Byte.toUnsignedInt(types[row])];
        if (offsets[row] != next[g]++) {
          return false;
        }
      }
    }
    needsOrderCheck = false;
    return true;
  }

  // For partial or reordered groups, use one bit per row in each active group.
  private void writeSelected(
      int start, int count, IntPredicate nulls, DataOutputStream stream, ByteBuffer buffer)
      throws IOException {
    long[][] rows = new long[sizes.length][];
    for (int i = 0; i < count; i++) {
      if (nulls == null || !nulls.test(i)) {
        int g = GROUP_BY_TYPE_ORDINAL[Byte.toUnsignedInt(types[start + i])];
        if (rows[g] == null) {
          rows[g] = new long[(count - 1) / Long.SIZE + 1];
        }
        rows[g][i / Long.SIZE] |= 1L << (i % Long.SIZE);
      }
    }
    ByteBuffer scratch = null;
    for (int g = 0; g < rows.length; g++) {
      if (rows[g] == null) {
        continue;
      }
      writeByte(stream, buffer, GROUP_TYPE_ORDINALS[g]);
      boolean batch =
          stream != null
              && g != BINARY_GROUP
              && count >= BULK_THRESHOLD
              && sizes[g] >= BULK_THRESHOLD;
      if (batch && scratch == null) {
        scratch = streamBuffer(sizes);
      }
      int base = start;
      for (long word : rows[g]) {
        // Visit the lowest remaining row, then clear its bit.
        for (long bits = word; bits != 0; bits &= bits - 1) {
          if (batch && scratch.remaining() < WIDTH[g]) {
            flushGroup(stream, scratch);
          }
          writeValue(
              g,
              offsets[base + Long.numberOfTrailingZeros(bits)],
              stream,
              batch ? scratch : buffer);
        }
        base += Long.SIZE;
      }
      if (batch) {
        flushGroup(stream, scratch);
      }
    }
  }

  // Share one bounded, big-endian buffer across the fixed-width groups in this block.
  private static ByteBuffer streamBuffer(int[] groupSizes) {
    int bytes = 0;
    for (int g = BOOLEAN_GROUP; g < BINARY_GROUP; g++) {
      bytes = Math.max(bytes, Math.min(groupSizes[g], STREAM_BUFFER_BYTES / WIDTH[g]) * WIDTH[g]);
    }
    return ByteBuffer.allocate(bytes);
  }

  private static void flushGroup(DataOutputStream out, ByteBuffer scratch) throws IOException {
    out.write(scratch.array(), 0, scratch.position());
    scratch.clear();
  }

  private void writeFixedGroup(int g, DataOutputStream out, ByteBuffer scratch) throws IOException {
    for (int start = 0; start < sizes[g]; ) {
      int n = Math.min(sizes[g] - start, scratch.capacity() / WIDTH[g]);
      writeGroup(g, start, n, null, scratch);
      flushGroup(out, scratch);
      start += n;
    }
  }

  private void writeGroup(int g, int start, int size, DataOutputStream stream, ByteBuffer buffer)
      throws IOException {
    if (buffer != null && g >= INT_GROUP && g <= DOUBLE_GROUP) {
      switch (g) {
        case INT_GROUP -> buffer.asIntBuffer().put(intValues, start, size);
        case LONG_GROUP -> buffer.asLongBuffer().put(longValues, start, size);
        case FLOAT_GROUP -> buffer.asFloatBuffer().put(floatValues, start, size);
        case DOUBLE_GROUP -> buffer.asDoubleBuffer().put(doubleValues, start, size);
        default -> throw invalid("group", g);
      }
      buffer.position(buffer.position() + size * WIDTH[g]);
    } else {
      for (int i = 0; i < size; i++) {
        writeValue(g, start + i, stream, buffer);
      }
    }
  }

  private void writeValue(int g, int slot, DataOutputStream stream, ByteBuffer buffer)
      throws IOException {
    switch (g) {
      case BOOLEAN_GROUP -> writeByte(stream, buffer, (byte) (booleanValues[slot] ? 1 : 0));
      case INT_GROUP -> writeInt(stream, buffer, intValues[slot]);
      case LONG_GROUP -> writeLong(stream, buffer, longValues[slot]);
      case FLOAT_GROUP -> writeInt(stream, buffer, Float.floatToRawIntBits(floatValues[slot]));
      case DOUBLE_GROUP ->
          writeLong(stream, buffer, Double.doubleToRawLongBits(doubleValues[slot]));
      case BINARY_GROUP -> {
        byte[] bytes = binaryValues[slot].getValues();
        writeInt(stream, buffer, bytes.length);
        if (buffer != null) {
          buffer.put(bytes);
        } else {
          stream.write(bytes);
        }
      }
      default -> throw invalid("group", g);
    }
  }

  private static void writeByte(DataOutputStream stream, ByteBuffer buffer, byte value)
      throws IOException {
    if (buffer != null) {
      buffer.put(value);
    } else {
      stream.writeByte(value);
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
   * Writes one logical type code per row (0xff for null), then each nonempty physical group
   * prefixed by its type code, and a final 0xfe. Values in a group follow logical row order, so the
   * reader can derive group sizes and offsets from the type codes. The caller supplies the row
   * count separately. Values are big-endian and the stream remains open.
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
    writeBlock(start, count, isNull, out, null);
  }

  /**
   * Writes the selected rows as one block in the format of {@link #serialize(int, int,
   * IntPredicate, DataOutputStream)}. Overlapping ranges repeat rows. The reader needs only the
   * total row count, even for an empty selection.
   *
   * @param ranges half-open source ranges {@code [start, end)} in output order
   * @param isNull stable null mask indexed by absolute source row, including for a single range
   * @param out destination stream
   * @throws ArithmeticException if the total row count exceeds {@link Integer#MAX_VALUE}
   * @throws IndexOutOfBoundsException if a range is invalid
   * @throws IllegalArgumentException if a vacant row is marked non-null
   * @throws IOException if the stream cannot accept the data
   */
  public void serialize(List<int[]> ranges, IntPredicate isNull, DataOutputStream out)
      throws IOException {
    if (ranges.size() == 1) {
      int[] range = ranges.get(0);
      int start = range[0];
      serialize(start, checkedLength(range), i -> isNull.test(start + i), out);
      return;
    }

    int count = 0;
    for (int[] range : ranges) {
      count = Math.addExact(count, checkedLength(range));
    }
    // Reuse the output type codes for group selection so the null mask is read only once.
    byte[] outputTypes = new byte[count];
    int[] counts = new int[sizes.length];
    int index = 0;
    for (int[] range : ranges) {
      for (int row = range[0]; row < range[1]; row++) {
        if (isNull.test(row)) {
          outputTypes[index++] = NULL_MARKER;
        } else {
          counts[checkedGroup(row)]++;
          outputTypes[index++] = types[row];
        }
      }
    }
    out.write(outputTypes);

    // Write values directly from the source arrays in the same order as the type codes.
    ByteBuffer scratch = null;
    for (int g = 0; g < counts.length; g++) {
      if (counts[g] == 0) {
        continue;
      }
      out.writeByte(GROUP_TYPE_ORDINALS[g]);
      boolean batch = g != BINARY_GROUP && counts[g] >= BULK_THRESHOLD;
      if (batch && scratch == null) {
        scratch = streamBuffer(counts);
      }
      writeRangeGroup(g, ranges, outputTypes, out, batch ? scratch : null);
    }
    out.writeByte(END_MARKER);
  }

  private void writeRangeGroup(
      int g, List<int[]> ranges, byte[] outputTypes, DataOutputStream out, ByteBuffer scratch)
      throws IOException {
    int index = 0;
    for (int[] range : ranges) {
      for (int row = range[0]; row < range[1]; row++) {
        if (GROUP_BY_TYPE_ORDINAL[Byte.toUnsignedInt(outputTypes[index++])] != g) {
          continue;
        }
        if (scratch != null && scratch.remaining() < WIDTH[g]) {
          flushGroup(out, scratch);
        }
        writeValue(g, offsets[row], out, scratch);
      }
    }
    if (scratch != null) {
      flushGroup(out, scratch);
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
    try {
      writeBlock(start, count, isNull, null, out);
    } catch (IOException impossible) {
      throw new AssertionError(impossible);
    }
    buffer.position(out.position());
  }

  private static IllegalArgumentException invalid(String reason, Object... details) {
    return new IllegalArgumentException(Messages.format("error.variant." + reason, details));
  }

  /**
   * Reads one big-endian block using the externally supplied row count and null mask. Advances the
   * buffer position only on success and preserves its byte order.
   *
   * <p>Runs in O(count + payload), where payload is the total number of unmasked binary bytes.
   *
   * @param buffer source buffer positioned at the start of the block
   * @param count number of rows originally serialized
   * @param isNull optional null mask to validate against the encoded type codes, indexed from zero
   * @return a new array containing the decoded rows in their original logical order
   * @throws IllegalArgumentException if the count is invalid, the data is truncated, or the encoded
   *     groups are inconsistent with the types or mask
   */
  public static VariantArray deserialize(ByteBuffer buffer, int count, IntPredicate isNull) {
    ByteBuffer in = buffer.duplicate().order(ByteOrder.BIG_ENDIAN);
    if (count < 0 || count >= in.remaining()) {
      throw invalid("count", count, in.remaining());
    }
    VariantArray a = new VariantArray(count, false);
    in.get(a.types);
    try {
      a.readGroups(isNull, null, in);
    } catch (BufferUnderflowException e) {
      throw invalid("truncated", in.position() - buffer.position());
    } catch (IOException impossible) {
      throw new AssertionError(impossible);
    }
    buffer.position(in.position());
    return a;
  }

  /** Reads a block without an external null mask. Nulls are encoded in the row type codes. */
  public static VariantArray deserialize(ByteBuffer buffer, int count) {
    return deserialize(buffer, count, null);
  }

  private static boolean decodeBoolean(byte value) {
    if (value != 0 && value != 1) {
      throw invalid("boolean", value);
    }
    return value != 0;
  }

  // Rebuild offsets from row type codes. Bit g is set in the returned bitmap exactly when
  // physical group g has at least one value and must appear once in the serialized block.
  private int rebuildOffsets(IntPredicate isNull) {
    int groupMask = 0;
    for (int i = 0; i < types.length; i++) {
      byte typeCode = types[i];
      if (isNull != null && isNull.test(i) != (typeCode == NULL_MARKER)) {
        throw invalid("mask", i);
      }
      if (typeCode == NULL_MARKER) {
        types[i] = 0;
        offsets[i] = UNALLOCATED;
        continue;
      }
      int g = GROUP_BY_TYPE_ORDINAL[Byte.toUnsignedInt(typeCode)];
      if (g < 0) {
        throw invalid("row_type", i, Byte.toUnsignedInt(typeCode));
      }
      offsets[i] = sizes[g]++;
      groupMask |= 1 << g;
    }
    return groupMask;
  }

  /**
   * Reads one big-endian block in O(count + payload) time without closing the stream.
   *
   * <p>Callers reading untrusted streams should enforce their block size and row limits. A complete
   * header still requires storage proportional to the declared number of rows.
   *
   * @param in input positioned at the start of the block
   * @param count number of encoded rows
   * @param isNull optional null mask to validate against the encoded type codes, indexed from zero
   * @return decoded rows in logical order
   * @throws IOException on truncated input or an I/O failure
   * @throws IllegalArgumentException for invalid type codes, groups, lengths or boolean values
   */
  public static VariantArray deserialize(DataInputStream in, int count, IntPredicate isNull)
      throws IOException {
    checkCapacity(count);
    // Read the type codes before allocating offsets for a possibly truncated stream.
    byte[] typeCodes = in.readNBytes(count);
    if (typeCodes.length != count) {
      throw new EOFException(Messages.format("error.variant.codes_eof", count, typeCodes.length));
    }
    VariantArray a = new VariantArray(typeCodes, new int[count]);
    a.readGroups(isNull, in, null);
    return a;
  }

  /** Reads a block without an external null mask. Nulls are encoded in the row type codes. */
  public static VariantArray deserialize(DataInputStream in, int count) throws IOException {
    return deserialize(in, count, null);
  }

  // Group order is not significant. Require each expected group exactly once.
  private void readGroups(IntPredicate isNull, DataInputStream stream, ByteBuffer buffer)
      throws IOException {
    // Each header clears its bit. A nonzero mask at the end identifies missing groups.
    int pending = rebuildOffsets(isNull);
    ByteBuffer scratch = null;
    while (true) {
      byte typeCode = buffer != null ? buffer.get() : stream.readByte();
      if (typeCode == END_MARKER) {
        if (pending != 0) {
          throw invalid("missing", Integer.toHexString(pending));
        }
        rowCount = types.length;
        return;
      }
      int g = GROUP_BY_TYPE_ORDINAL[Byte.toUnsignedInt(typeCode)];
      if (g < 0 || GROUP_TYPE_ORDINALS[g] != typeCode) {
        throw invalid("header", Byte.toUnsignedInt(typeCode));
      }
      if ((pending & (1 << g)) == 0) {
        throw invalid(sizes[g] == 0 ? "unexpected" : "duplicate", g);
      }
      pending &= ~(1 << g);
      int size = sizes[g];
      if (buffer != null && (long) size * WIDTH[g] > buffer.remaining()) {
        throw invalid("payload", g, (long) size * WIDTH[g], buffer.remaining());
      }
      resizeGroup(g, size);
      if (stream != null && g != BINARY_GROUP && size >= BULK_THRESHOLD) {
        if (scratch == null) {
          scratch = streamBuffer(sizes);
        }
        for (int start = 0; start < size; ) {
          int n = Math.min(size - start, scratch.capacity() / WIDTH[g]);
          stream.readFully(scratch.array(), 0, n * WIDTH[g]);
          scratch.clear();
          readGroup(g, start, n, null, scratch);
          start += n;
        }
      } else {
        readGroup(g, 0, size, stream, buffer);
      }
    }
  }

  private void readGroup(int g, int start, int size, DataInputStream stream, ByteBuffer buffer)
      throws IOException {
    if (buffer != null && g >= INT_GROUP && g <= DOUBLE_GROUP) {
      switch (g) {
        case INT_GROUP -> buffer.asIntBuffer().get(intValues, start, size);
        case LONG_GROUP -> buffer.asLongBuffer().get(longValues, start, size);
        case FLOAT_GROUP -> buffer.asFloatBuffer().get(floatValues, start, size);
        case DOUBLE_GROUP -> buffer.asDoubleBuffer().get(doubleValues, start, size);
        default -> throw invalid("group", g);
      }
      buffer.position(buffer.position() + size * WIDTH[g]);
      return;
    }
    for (int i = start; i < start + size; i++) {
      switch (g) {
        case BOOLEAN_GROUP ->
            booleanValues[i] = decodeBoolean(buffer != null ? buffer.get() : stream.readByte());
        case INT_GROUP -> intValues[i] = stream.readInt();
        case LONG_GROUP -> longValues[i] = stream.readLong();
        case FLOAT_GROUP -> floatValues[i] = stream.readFloat();
        case DOUBLE_GROUP -> doubleValues[i] = stream.readDouble();
        case BINARY_GROUP -> {
          int length = buffer != null ? buffer.getInt() : stream.readInt();
          if (length < 0 || (buffer != null && length > buffer.remaining())) {
            throw invalid("length", i, length);
          }
          byte[] bytes;
          if (buffer != null) {
            bytes = new byte[length];
            buffer.get(bytes);
          } else {
            bytes = stream.readNBytes(length);
            if (bytes.length != length) {
              throw new EOFException(
                  Messages.format("error.variant.binary_eof", i, length, bytes.length));
            }
          }
          putBinary(i, new Binary(bytes));
        }
        default -> throw invalid("group", g);
      }
    }
  }
}
