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

import org.apache.tsfile.block.column.ColumnBuilder;
import org.apache.tsfile.block.column.ColumnBuilderStatus;
import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.read.common.block.column.VariantColumnBuilder;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.RamUsageEstimator;
import org.apache.tsfile.utils.ReadWriteIOUtils;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.apache.tsfile.utils.TsPrimitiveType.TsBinary;
import org.apache.tsfile.utils.TsPrimitiveType.TsBoolean;
import org.apache.tsfile.utils.TsPrimitiveType.TsDouble;
import org.apache.tsfile.utils.TsPrimitiveType.TsFloat;
import org.apache.tsfile.utils.TsPrimitiveType.TsInt;
import org.apache.tsfile.utils.TsPrimitiveType.TsLong;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * VARIANT type. In memory a variant value is carried as a {@link TsPrimitiveType} tagged with its
 * actual type ({@code getDataType()} of the primitive is never VARIANT). On the wire each value is
 * self-describing: {@code [hasValue: 1 byte][tag: 1 byte][payload]} with a big-endian payload
 * ({@code BOOLEAN} 1B, {@code INT32/DATE/FLOAT} 4B, {@code INT64/TIMESTAMP/DOUBLE} 8B, {@code
 * TEXT/STRING/BLOB} length-prefixed bytes).
 *
 * <p>{@code isComparable()}/{@code isOrderable()} return true so analysis (DISTINCT / ORDER BY /
 * window PARTITION BY / comparison) lets VARIANT through; the actual family check is performed
 * against the refined type of the column.
 */
public class VariantType extends AbstractType {

  public static final VariantType VARIANT = new VariantType();

  private VariantType() {}

  @Override
  public TsPrimitiveType deserialize(ByteBuffer buffer) {
    return new TsBinary(ReadWriteIOUtils.readBinary(buffer));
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
  public TypeEnum getTypeEnum() {
    return TypeEnum.VARIANT;
  }

  @Override
  public String getDisplayName() {
    return "VARIANT";
  }

  @Override
  public boolean isComparable() {
    return true;
  }

  @Override
  public boolean isOrderable() {
    return true;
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

  // ---------------------------------------------------------------------------------------------
  // Tablet value array support. A VARIANT value array is a TsPrimitiveType[] whose entries are
  // tagged with their actual type.
  // ---------------------------------------------------------------------------------------------

  @Override
  public Object createArray(int capacity) {
    return new TsPrimitiveType[capacity];
  }

  @Override
  public void addValue(int rowIndex, Object value, Object array) {
    if (value != null && !(value instanceof TsPrimitiveType)) {
      throw new IllegalArgumentException(
          "Expected TsPrimitiveType for VARIANT, but got " + value.getClass().getName());
    }
    ((TsPrimitiveType[]) array)[rowIndex] = (TsPrimitiveType) value;
  }

  @Override
  public void copyArrayElement(Object source, int sourceIndex, Object target, int targetIndex) {
    ((TsPrimitiveType[]) target)[targetIndex] = ((TsPrimitiveType[]) source)[sourceIndex];
  }

  @Override
  public Object arrayCopyOf(Object array, int newLength) {
    return Arrays.copyOf((TsPrimitiveType[]) array, newLength);
  }

  @Override
  public long estimateArraySize(int size) {
    return RamUsageEstimator.sizeOfObjectArray(size);
  }

  @Override
  public long estimateArraySize(Object array) {
    return RamUsageEstimator.sizeOfObjectArray(((TsPrimitiveType[]) array).length);
  }

  @Override
  public long estimateValueSize() {
    return RamUsageEstimator.NUM_BYTES_OBJECT_REF;
  }

  @Override
  public TsPrimitiveType getValueAsTsPrimitiveType(Object array, int rowIndex) {
    return ((TsPrimitiveType[]) array)[rowIndex];
  }

  @Override
  public boolean arrayEquals(Object left, Object right, int rowSize) {
    TsPrimitiveType[] leftValues = (TsPrimitiveType[]) left;
    TsPrimitiveType[] rightValues = (TsPrimitiveType[]) right;
    if (leftValues.length < rowSize || rightValues.length < rowSize) {
      return false;
    }
    for (int i = 0; i < rowSize; i++) {
      TsPrimitiveType leftValue = leftValues[i];
      TsPrimitiveType rightValue = rightValues[i];
      if (leftValue == null || rightValue == null) {
        if (leftValue != rightValue) {
          return false;
        }
        continue;
      }
      if (leftValue.getDataType() != rightValue.getDataType()
          || !Objects.equals(leftValue.getValue(), rightValue.getValue())) {
        return false;
      }
    }
    return true;
  }

  @Override
  public int serializedSize(Object array, int rowSize) {
    return serializedSize(array, 0, rowSize);
  }

  @Override
  public int serializedSize(Object array, int startRow, int endRow) {
    TsPrimitiveType[] values = (TsPrimitiveType[]) array;
    int size = 0;
    for (int i = startRow; i < endRow; i++) {
      size = Math.addExact(size, Byte.BYTES);
      if (values[i] != null) {
        size = Math.addExact(size, Byte.BYTES + payloadSize(values[i]));
      }
    }
    return size;
  }

  @Override
  public void serializeArray(Object array, int rowSize, DataOutputStream stream)
      throws IOException {
    TsPrimitiveType[] values = (TsPrimitiveType[]) array;
    for (int i = 0; i < rowSize; i++) {
      if (values[i] == null) {
        ReadWriteIOUtils.write((byte) 0, stream);
      } else {
        ReadWriteIOUtils.write((byte) 1, stream);
        ReadWriteIOUtils.write(values[i].getDataType().getType(), stream);
        writePayload(values[i], stream);
      }
    }
  }

  @Override
  public void serializeArray(Object array, int length, ByteBuffer buffer) {
    TsPrimitiveType[] values = (TsPrimitiveType[]) array;
    for (int i = 0; i < length; i++) {
      if (values[i] == null) {
        ReadWriteIOUtils.write((byte) 0, buffer);
      } else {
        ReadWriteIOUtils.write((byte) 1, buffer);
        ReadWriteIOUtils.write(values[i].getDataType().getType(), buffer);
        writePayload(values[i], buffer);
      }
    }
  }

  @Override
  public Object deserializeArray(ByteBuffer buffer, int rowSize) {
    TsPrimitiveType[] values = new TsPrimitiveType[rowSize];
    for (int i = 0; i < rowSize; i++) {
      if (ReadWriteIOUtils.readByte(buffer) != 0) {
        values[i] = readValue(TSDataType.deserialize(ReadWriteIOUtils.readByte(buffer)), buffer);
      }
    }
    return values;
  }

  @Override
  public Object deserializeArray(DataInputStream stream, int rowSize) throws IOException {
    TsPrimitiveType[] values = new TsPrimitiveType[rowSize];
    for (int i = 0; i < rowSize; i++) {
      if (ReadWriteIOUtils.readByte(stream) != 0) {
        values[i] = readValue(TSDataType.deserialize(ReadWriteIOUtils.readByte(stream)), stream);
      }
    }
    return values;
  }

  private static int payloadSize(TsPrimitiveType value) {
    return switch (value.getDataType()) {
      case BOOLEAN -> Byte.BYTES;
      case INT32, DATE, FLOAT -> Integer.BYTES;
      case INT64, TIMESTAMP, DOUBLE -> Long.BYTES;
      case TEXT, STRING, BLOB -> ReadWriteIOUtils.sizeToWrite(value.getBinary());
      default ->
          throw new UnsupportedOperationException(
              "Unsupported variant type: " + value.getDataType());
    };
  }

  private static void writePayload(TsPrimitiveType value, DataOutputStream stream)
      throws IOException {
    switch (value.getDataType()) {
      case BOOLEAN -> ReadWriteIOUtils.write((byte) (value.getBoolean() ? 1 : 0), stream);
      case INT32, DATE -> ReadWriteIOUtils.write(value.getInt(), stream);
      case INT64, TIMESTAMP -> ReadWriteIOUtils.write(value.getLong(), stream);
      case FLOAT -> ReadWriteIOUtils.write(value.getFloat(), stream);
      case DOUBLE -> ReadWriteIOUtils.write(value.getDouble(), stream);
      case TEXT, STRING, BLOB -> ReadWriteIOUtils.write(value.getBinary(), stream);
      default ->
          throw new UnsupportedOperationException(
              "Unsupported variant type: " + value.getDataType());
    }
  }

  private static void writePayload(TsPrimitiveType value, ByteBuffer buffer) {
    switch (value.getDataType()) {
      case BOOLEAN -> ReadWriteIOUtils.write((byte) (value.getBoolean() ? 1 : 0), buffer);
      case INT32, DATE -> ReadWriteIOUtils.write(value.getInt(), buffer);
      case INT64, TIMESTAMP -> ReadWriteIOUtils.write(value.getLong(), buffer);
      case FLOAT -> ReadWriteIOUtils.write(value.getFloat(), buffer);
      case DOUBLE -> ReadWriteIOUtils.write(value.getDouble(), buffer);
      case TEXT, STRING, BLOB -> ReadWriteIOUtils.write(value.getBinary(), buffer);
      default ->
          throw new UnsupportedOperationException(
              "Unsupported variant type: " + value.getDataType());
    }
  }

  private static TsPrimitiveType readValue(TSDataType dataType, ByteBuffer buffer) {
    switch (dataType) {
      case BOOLEAN:
        return new TsBoolean(ReadWriteIOUtils.readByte(buffer) != 0);
      case INT32:
        return new TsInt(ReadWriteIOUtils.readInt(buffer));
      case DATE:
        return new TsInt(ReadWriteIOUtils.readInt(buffer), TSDataType.DATE);
      case INT64:
        return new TsLong(ReadWriteIOUtils.readLong(buffer));
      case TIMESTAMP:
        return new TsLong(ReadWriteIOUtils.readLong(buffer), TSDataType.TIMESTAMP);
      case FLOAT:
        return new TsFloat(ReadWriteIOUtils.readFloat(buffer));
      case DOUBLE:
        return new TsDouble(ReadWriteIOUtils.readDouble(buffer));
      case TEXT:
      case STRING:
      case BLOB:
        Binary binary = ReadWriteIOUtils.readBinary(buffer);
        return new TsBinary(binary, dataType);
      default:
        throw new UnsupportedOperationException("Unsupported variant tag: " + dataType);
    }
  }

  private static TsPrimitiveType readValue(TSDataType dataType, DataInputStream stream)
      throws IOException {
    switch (dataType) {
      case BOOLEAN:
        return new TsBoolean(ReadWriteIOUtils.readByte(stream) != 0);
      case INT32:
        return new TsInt(ReadWriteIOUtils.readInt(stream));
      case DATE:
        return new TsInt(ReadWriteIOUtils.readInt(stream), TSDataType.DATE);
      case INT64:
        return new TsLong(ReadWriteIOUtils.readLong(stream));
      case TIMESTAMP:
        return new TsLong(ReadWriteIOUtils.readLong(stream), TSDataType.TIMESTAMP);
      case FLOAT:
        return new TsFloat(ReadWriteIOUtils.readFloat(stream));
      case DOUBLE:
        return new TsDouble(ReadWriteIOUtils.readDouble(stream));
      case TEXT:
      case STRING:
      case BLOB:
        Binary binary = ReadWriteIOUtils.readBinary(stream);
        return new TsBinary(binary, dataType);
      default:
        throw new UnsupportedOperationException("Unsupported variant tag: " + dataType);
    }
  }
}
