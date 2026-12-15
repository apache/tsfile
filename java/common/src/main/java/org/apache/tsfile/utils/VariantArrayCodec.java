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
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Objects;
import java.util.function.IntPredicate;

/**
 * Encodes a range of values with an external null mask. The owner supplies the same row count and
 * null positions on read. Mask indices are relative to the range, including for column views. No
 * offsets, unused capacity, masked values or released slots are written.
 *
 * <p>Layout: mode byte, then either nothing (empty), one type and dense values (uniform), or
 * type/value pairs (mixed). All multi-byte fields are big endian. Binary values have int lengths.
 */
public final class VariantArrayCodec {
  private static final int EMPTY = 0;
  private static final int UNIFORM = 1;
  private static final int MIXED = 2;

  private VariantArrayCodec() {}

  private static int mode(VariantArray array, int start, int count, IntPredicate isNull) {
    Objects.checkFromIndexSize(start, count, array.capacity());
    TSDataType first = null;
    boolean mixed = false;
    for (int i = 0; i < count; i++) {
      if (isNull.test(i)) continue;
      TSDataType type = array.getValueType(start + i);
      if (type == null) throw invalid(i);
      if (first == null) first = type;
      else if (first != type) mixed = true;
    }
    if (first == null) return EMPTY;
    return mixed ? MIXED : UNIFORM;
  }

  private static IllegalArgumentException invalid(int value) {
    return new IllegalArgumentException(Messages.format("error.common.invalid_input", value));
  }

  public static int serializedSize(VariantArray array, int start, int count, IntPredicate isNull) {
    int mode = mode(array, start, count, isNull);
    if (mode == EMPTY) return 1;
    long bytes = mode == UNIFORM ? 2 : 1;
    for (int i = 0; i < count; i++) {
      if (isNull.test(i)) continue;
      if (mode == MIXED) bytes++;
      int row = start + i;
      bytes += array.valueSize(row);
      switch (array.getValueType(row)) {
        case TEXT, STRING, BLOB, OBJECT -> bytes += Integer.BYTES;
        default -> {}
      }
    }
    return Math.toIntExact(bytes);
  }

  public static void serialize(
      VariantArray array, int start, int count, IntPredicate isNull, DataOutputStream out)
      throws IOException {
    int mode = mode(array, start, count, isNull);
    out.writeByte(mode);
    if (mode == EMPTY) return;
    boolean first = true;
    for (int i = 0; i < count; i++) {
      if (isNull.test(i)) continue;
      int row = start + i;
      TSDataType type = array.getValueType(row);
      if (first || mode == MIXED) out.writeByte(type.getType());
      first = false;
      switch (type) {
        case BOOLEAN -> out.writeBoolean(array.getBoolean(row));
        case INT32, DATE -> out.writeInt(array.getInt(row));
        case INT64, TIMESTAMP -> out.writeLong(array.getLong(row));
        case FLOAT -> out.writeInt(Float.floatToRawIntBits(array.getFloat(row)));
        case DOUBLE -> out.writeLong(Double.doubleToRawLongBits(array.getDouble(row)));
        case TEXT, STRING, BLOB, OBJECT -> {
          byte[] bytes = array.getBinary(row).getValues();
          out.writeInt(bytes.length);
          out.write(bytes);
        }
        default -> throw invalid(type.getType());
      }
    }
  }

  public static void serialize(
      VariantArray array, int start, int count, IntPredicate isNull, ByteBuffer buffer) {
    DataOutputStream out =
        new DataOutputStream(
            new java.io.OutputStream() {
              @Override
              public void write(int value) {
                buffer.put((byte) value);
              }

              @Override
              public void write(byte[] bytes, int offset, int length) {
                buffer.put(bytes, offset, length);
              }
            });
    try {
      serialize(array, start, count, isNull, out);
    } catch (IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
  }

  public static VariantArray deserialize(ByteBuffer buffer, int count, IntPredicate isNull) {
    ByteBuffer in = buffer.duplicate().order(ByteOrder.BIG_ENDIAN);
    int mode = in.get();
    if (mode < EMPTY || mode > MIXED) throw invalid(mode);
    VariantArray result = new VariantArray(count);
    TSDataType type = null;
    for (int i = 0; i < count; i++) {
      if (isNull.test(i)) continue;
      if (mode == EMPTY) throw invalid(i);
      if (type == null || mode == MIXED) type = TSDataType.deserialize(in.get());
      switch (type) {
        case BOOLEAN -> {
          byte value = in.get();
          if (value != 0 && value != 1) throw invalid(value);
          result.setBoolean(i, value != 0);
        }
        case INT32, DATE -> result.setInt(i, in.getInt(), type);
        case INT64, TIMESTAMP -> result.setLong(i, in.getLong(), type);
        case FLOAT -> result.setFloat(i, in.getFloat());
        case DOUBLE -> result.setDouble(i, in.getDouble());
        case TEXT, STRING, BLOB, OBJECT -> {
          int length = in.getInt();
          if (length < 0 || length > in.remaining()) throw invalid(length);
          byte[] bytes = new byte[length];
          in.get(bytes);
          result.setBinary(i, new Binary(bytes), type);
        }
        default -> throw invalid(type.getType());
      }
    }
    if (mode != EMPTY && type == null) throw invalid(mode);
    buffer.position(in.position());
    return result;
  }
}
