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

package org.apache.tsfile.read.common.type;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.block.column.ColumnBuilder;
import org.apache.tsfile.block.column.ColumnBuilderStatus;
import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.i18n.Messages;
import org.apache.tsfile.read.common.block.column.RunLengthEncodedColumn;
import org.apache.tsfile.read.common.block.column.VariantColumn;
import org.apache.tsfile.read.common.block.column.VariantColumnBuilder;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BytesUtils;
import org.apache.tsfile.utils.RamUsageEstimator;
import org.apache.tsfile.utils.ReadWriteIOUtils;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.apache.tsfile.utils.TsPrimitiveType.TsBinary;
import org.apache.tsfile.utils.TsPrimitiveType.TsBoolean;
import org.apache.tsfile.utils.TsPrimitiveType.TsDouble;
import org.apache.tsfile.utils.TsPrimitiveType.TsFloat;
import org.apache.tsfile.utils.TsPrimitiveType.TsInt;
import org.apache.tsfile.utils.TsPrimitiveType.TsLong;
import org.apache.tsfile.utils.VariantArray;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.List;
import java.util.function.IntPredicate;

/** VARIANT values retain their actual type in {@link TsPrimitiveType} and {@link VariantArray}. */
public class VariantType extends AbstractType {

  public static final VariantType VARIANT = new VariantType();

  private VariantType() {}

  /** Converts the value stored in {@code row} to a {@link TsPrimitiveType}, or {@code null}. */
  public static TsPrimitiveType toTsPrimitiveType(VariantArray array, int row) {
    TSDataType type = array.getValueType(row);
    if (type == null) {
      return null;
    }
    return switch (type) {
      case BOOLEAN -> new TsBoolean(array.getBoolean(row));
      case INT32 -> new TsInt(array.getInt(row));
      case DATE -> new TsInt(array.getInt(row), TSDataType.DATE);
      case INT64 -> new TsLong(array.getLong(row));
      case TIMESTAMP -> new TsLong(array.getLong(row), TSDataType.TIMESTAMP);
      case FLOAT -> new TsFloat(array.getFloat(row));
      case DOUBLE -> new TsDouble(array.getDouble(row));
      case TEXT -> new TsBinary(array.getBinary(row), TSDataType.TEXT);
      case STRING -> new TsBinary(array.getBinary(row), TSDataType.STRING);
      case BLOB -> new TsBinary(array.getBinary(row), TSDataType.BLOB);
      case OBJECT -> new TsBinary(array.getBinary(row), TSDataType.OBJECT);
      default -> throw unsupportedType(type);
    };
  }

  @Override
  public boolean getBoolean(Column c, int position) {
    return c.getBoolean(position);
  }

  @Override
  public int getInt(Column c, int position) {
    return c.getInt(position);
  }

  @Override
  public long getLong(Column c, int position) {
    return c.getLong(position);
  }

  @Override
  public float getFloat(Column c, int position) {
    return c.getFloat(position);
  }

  @Override
  public double getDouble(Column c, int position) {
    return c.getDouble(position);
  }

  @Override
  public Binary getBinary(Column c, int position) {
    return c.getBinary(position);
  }

  @Override
  public TsPrimitiveType deserialize(ByteBuffer buffer) {
    TSDataType type = TSDataType.deserialize(buffer.get());
    return switch (type) {
      case BOOLEAN -> new TsBoolean(ReadWriteIOUtils.readBoolean(buffer));
      case INT32 -> new TsInt(ReadWriteIOUtils.readInt(buffer));
      case DATE -> new TsInt(ReadWriteIOUtils.readInt(buffer), TSDataType.DATE);
      case INT64 -> new TsLong(ReadWriteIOUtils.readLong(buffer));
      case TIMESTAMP -> new TsLong(ReadWriteIOUtils.readLong(buffer), TSDataType.TIMESTAMP);
      case FLOAT -> new TsFloat(ReadWriteIOUtils.readFloat(buffer));
      case DOUBLE -> new TsDouble(ReadWriteIOUtils.readDouble(buffer));
      case TEXT -> new TsBinary(ReadWriteIOUtils.readBinary(buffer), TSDataType.TEXT);
      case STRING -> new TsBinary(ReadWriteIOUtils.readBinary(buffer), TSDataType.STRING);
      case BLOB -> new TsBinary(ReadWriteIOUtils.readBinary(buffer), TSDataType.BLOB);
      case OBJECT -> new TsBinary(ReadWriteIOUtils.readBinary(buffer), TSDataType.OBJECT);
      default -> throw unsupportedType(type);
    };
  }

  @Override
  public int serialize(TsPrimitiveType value, DataOutputStream stream) throws IOException {
    TSDataType type = value.getDataType();
    stream.writeByte(type.getType());
    switch (type) {
      case BOOLEAN -> stream.writeBoolean(value.getBoolean());
      case INT32, DATE -> stream.writeInt(value.getInt());
      case INT64, TIMESTAMP -> stream.writeLong(value.getLong());
      case FLOAT -> stream.writeFloat(value.getFloat());
      case DOUBLE -> stream.writeDouble(value.getDouble());
      case TEXT, STRING, BLOB, OBJECT -> {
        Binary binary = value.getBinary();
        stream.writeInt(binary.getLength());
        stream.write(binary.getValues());
      }
      default -> throw unsupportedType(type);
    }
    return calcTypeSize(value);
  }

  @Override
  public void toBytes(TsPrimitiveType value, byte[] valueBytes, int offset) {
    TSDataType type = value.getDataType();
    valueBytes[offset] = type.getType();
    int payloadOffset = offset + Byte.BYTES;
    switch (type) {
      case BOOLEAN -> BytesUtils.boolToBytes(value.getBoolean(), valueBytes, payloadOffset);
      case INT32, DATE -> BytesUtils.intToBytes(value.getInt(), valueBytes, payloadOffset);
      case INT64, TIMESTAMP -> BytesUtils.longToBytes(value.getLong(), valueBytes, payloadOffset);
      case FLOAT -> BytesUtils.floatToBytes(value.getFloat(), valueBytes, payloadOffset);
      case DOUBLE -> BytesUtils.doubleToBytes(value.getDouble(), valueBytes, payloadOffset);
      case TEXT, STRING, BLOB, OBJECT -> binaryToBytes(value, valueBytes, payloadOffset);
      default -> throw unsupportedType(type);
    }
  }

  @Override
  public int calcTypeSize(TsPrimitiveType value) {
    return Byte.BYTES + payloadSize(value);
  }

  @Override
  public int calcTypeSize(Object value) {
    return calcTypeSize((TsPrimitiveType) value);
  }

  private static int payloadSize(TsPrimitiveType value) {
    return switch (value.getDataType()) {
      case BOOLEAN -> Byte.BYTES;
      case INT32, DATE, FLOAT -> Integer.BYTES;
      case INT64, TIMESTAMP, DOUBLE -> Long.BYTES;
      case TEXT, STRING, BLOB, OBJECT -> Integer.BYTES + value.getBinary().getLength();
      default -> throw unsupportedType(value.getDataType());
    };
  }

  private static UnsupportedOperationException unsupportedType(TSDataType type) {
    return new UnsupportedOperationException(
        Messages.format("error.read.col_variant_unsupported_type", type));
  }

  @Override
  public TsPrimitiveType getTsPrimitiveType() {
    return new TsBinary();
  }

  @Override
  public TsPrimitiveType getTsPrimitiveType(Object value) {
    return (TsPrimitiveType) value;
  }

  @Override
  public void write(ColumnBuilder builder, TsPrimitiveType value) {
    builder.writeTsPrimitiveType(value);
  }

  @Override
  public void write(ColumnBuilder builder, byte[] bytes, int offset) {
    builder.writeTsPrimitiveType(
        deserialize(ByteBuffer.wrap(bytes, offset, bytes.length - offset)));
  }

  @Override
  public void write(ColumnBuilder builder, Column column, int index) {
    builder.write(column, index);
  }

  @Override
  public void write(TsPrimitiveType from, Object toArray, int index) {
    ((VariantArray) toArray).setValue(index, from);
  }

  @Override
  public void writeBoolean(ColumnBuilder builder, boolean value) {
    builder.writeBoolean(value);
  }

  @Override
  public void writeInt(ColumnBuilder builder, int value) {
    builder.writeInt(value);
  }

  @Override
  public void writeLong(ColumnBuilder builder, long value) {
    builder.writeLong(value);
  }

  @Override
  public void writeFloat(ColumnBuilder builder, float value) {
    builder.writeFloat(value);
  }

  @Override
  public void writeDouble(ColumnBuilder builder, double value) {
    builder.writeDouble(value);
  }

  @Override
  public void writeBinary(ColumnBuilder builder, Binary value) {
    builder.writeBinary(value);
  }

  @Override
  public void setTo(TsPrimitiveType from, Column to, int index) {
    requireVariantColumn(to).setValue(index, from);
  }

  @Override
  public void setTo(Object value, Column to, int startIndex, int endIndex) {
    if (!(value instanceof TsPrimitiveType primitive)) {
      throw new IllegalArgumentException(
          Messages.format(
              "error.read.col_variant_expected_primitive",
              value == null ? "null" : value.getClass().getName()));
    }
    VariantColumn column = requireVariantColumn(to);
    for (int i = startIndex; i < endIndex; i++) {
      column.setValue(i, primitive);
    }
  }

  @Override
  public void setTo(Column from, int fromIndex, Column to, int toIndex) {
    requireVariantColumn(to).setValue(toIndex, from, fromIndex);
  }

  private static VariantColumn requireVariantColumn(Column column) {
    if (column instanceof VariantColumn variant) {
      return variant;
    }
    throw new UnsupportedOperationException(column.getClass().getName());
  }

  @Override
  public void setTo(Column from, int fromIndex, Object toArray, int toIndex) {
    VariantArray array = (VariantArray) toArray;
    if (from.isNull(fromIndex)) {
      array.clear(toIndex);
    } else if (from instanceof VariantColumn variant) {
      variant.copyValueTo(fromIndex, array, toIndex);
    } else {
      array.setValue(toIndex, from.getTsPrimitiveType(fromIndex));
    }
  }

  @Override
  public ColumnBuilder createColumnBuilder(int expectedEntries) {
    return new VariantColumnBuilder(null, expectedEntries);
  }

  @Override
  public ColumnBuilder createColumnBuilder(
      ColumnBuilderStatus columnBuilderStatus, int expectedEntries) {
    return new VariantColumnBuilder(columnBuilderStatus, expectedEntries);
  }

  @Override
  public Column createColumnWithMaxPosition(int positionCount) {
    VariantArray array = new VariantArray(positionCount);
    for (int i = 0; i < positionCount; i++) {
      array.clear(i);
    }
    return new VariantColumn(array, positionCount);
  }

  @Override
  public Column createColumnWithZeroPosition(int positionCount) {
    return new VariantColumn(new VariantArray(positionCount), 0);
  }

  @Override
  public Column createNullColumn(int positionCount) {
    return new RunLengthEncodedColumn(VariantColumnBuilder.NULL_VALUE_BLOCK, positionCount);
  }

  @Override
  public TypeEnum getTypeEnum() {
    return TypeEnum.VARIANT;
  }

  @Override
  public String getDisplayName() {
    return "VARIANT";
  }

  @Override
  public boolean isComparable() {
    return false;
  }

  @Override
  public boolean isOrderable() {
    return false;
  }

  @Override
  public List<Type> getTypeParameters() {
    return Collections.emptyList();
  }

  public static VariantType getInstance() {
    return VARIANT;
  }

  @Override
  public TSEncoding getDefaultEncoding(TSFileConfig config) {
    return TSEncoding.PLAIN;
  }

  @Override
  public CompressionType getDefaultCompressor(TSFileConfig config) {
    return config.getTextCompressor();
  }

  @Override
  public int getOneItemMaxSize(int valveLength) {
    // one type tag + worst-case length prefix + text payload
    return Byte.BYTES + Integer.BYTES + TSFileConfig.BYTE_SIZE_PER_CHAR * valveLength;
  }

  @Override
  public Object createArray(int capacity) {
    return new VariantArray(capacity);
  }

  @Override
  public void addValue(int rowIndex, Object value, Object array) {
    if (value != null && !(value instanceof TsPrimitiveType)) {
      throw new IllegalArgumentException(
          Messages.format("error.read.col_variant_expected_primitive", value.getClass().getName()));
    }
    ((VariantArray) array).setValue(rowIndex, (TsPrimitiveType) value);
  }

  @Override
  public void copyArrayElement(Object source, int sourceIndex, Object target, int targetIndex) {
    ((VariantArray) target).copyFrom((VariantArray) source, sourceIndex, targetIndex, 1);
  }

  @Override
  public void copyArrayRange(
      Object source, int sourceOffset, Object target, int targetOffset, int length) {
    ((VariantArray) target).copyFrom((VariantArray) source, sourceOffset, targetOffset, length);
  }

  @Override
  public void resetArray(Object array) {
    ((VariantArray) array).reset();
  }

  @Override
  public Object arrayCopyOf(Object array, int newLength) {
    return ((VariantArray) array).copyOf(newLength);
  }

  @Override
  public long estimateArraySize(int size) {
    return RamUsageEstimator.shallowSizeOfInstance(VariantArray.class)
        + RamUsageEstimator.sizeOfIntArray(6)
        + RamUsageEstimator.sizeOfByteArray(size)
        + RamUsageEstimator.sizeOfIntArray(size);
  }

  @Override
  public long estimateArraySize(Object array) {
    return ((VariantArray) array).ramBytesUsed();
  }

  @Override
  public long estimateValueSize() {
    // actual type code + offset into the typed array + a worst-case 8-byte value
    return Byte.BYTES + Integer.BYTES + Long.BYTES;
  }

  @Override
  public Object getValue(Object array, int rowIndex) {
    return getValueAsTsPrimitiveType(array, rowIndex);
  }

  @Override
  public TsPrimitiveType getValueAsTsPrimitiveType(Object array, int rowIndex) {
    return toTsPrimitiveType((VariantArray) array, rowIndex);
  }

  @Override
  public boolean arrayEquals(Object left, Object right, int rowSize) {
    if (left == null || right == null) {
      return false;
    }
    VariantArray leftArray = (VariantArray) left;
    VariantArray rightArray = (VariantArray) right;
    if (rowSize < 0 || leftArray.capacity() < rowSize || rightArray.capacity() < rowSize) {
      return false;
    }
    for (int i = 0; i < rowSize; i++) {
      if (!leftArray.positionEquals(i, rightArray, i)) {
        return false;
      }
    }
    return true;
  }

  @Override
  public int serializedSize(Object array, int rowSize) {
    VariantArray variantArray = (VariantArray) array;
    return variantArray.serializedSize(0, rowSize, rowNullPredicate(variantArray, 0));
  }

  @Override
  public int serializedSize(Object array, int startRow, int endRow) {
    VariantArray variantArray = (VariantArray) array;
    return variantArray.serializedSize(
        startRow, endRow - startRow, rowNullPredicate(variantArray, startRow));
  }

  @Override
  public void serializeArray(Object array, int rowSize, DataOutputStream stream)
      throws IOException {
    VariantArray variantArray = (VariantArray) array;
    variantArray.serialize(0, rowSize, rowNullPredicate(variantArray, 0), stream);
  }

  @Override
  public void serializeArray(Object array, int length, ByteBuffer buffer) {
    VariantArray variantArray = (VariantArray) array;
    variantArray.serialize(0, length, rowNullPredicate(variantArray, 0), buffer);
  }

  @Override
  public Object deserializeArray(ByteBuffer buffer, int rowSize) {
    return VariantArray.deserialize(buffer, rowSize);
  }

  @Override
  public Object deserializeArray(DataInputStream stream, int rowSize) throws IOException {
    return VariantArray.deserialize(stream, rowSize);
  }

  // Vacant rows are the in-memory null representation of a VARIANT array.
  private static IntPredicate rowNullPredicate(VariantArray array, int startRow) {
    return i -> array.getValueType(startRow + i) == null;
  }
}
