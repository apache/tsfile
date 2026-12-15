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
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.i18n.Messages;
import org.apache.tsfile.read.common.block.column.VariantColumnBuilder;
import org.apache.tsfile.utils.ReadWriteIOUtils;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.apache.tsfile.utils.TsPrimitiveType.TsBinary;
import org.apache.tsfile.utils.VariantArray;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.List;

/** VARIANT values retain their actual type in {@link TsPrimitiveType} and {@link VariantArray}. */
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
    ((VariantArray) target).setValue(targetIndex, getValueAsTsPrimitiveType(source, sourceIndex));
  }

  @Override
  public Object arrayCopyOf(Object array, int newLength) {
    return ((VariantArray) array).copyOf(newLength);
  }

  @Override
  public long estimateArraySize(int size) {
    return VariantArray.estimateRetainedSize(size);
  }

  @Override
  public long estimateArraySize(Object array) {
    return ((VariantArray) array).getRetainedSizeInBytes();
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
    VariantArray variantArray = (VariantArray) array;
    return variantArray.isUnset(rowIndex) ? null : variantArray.getTsPrimitiveType(rowIndex);
  }

  @Override
  public boolean arrayEquals(Object left, Object right, int rowSize) {
    return VariantArray.arrayEquals((VariantArray) left, (VariantArray) right, rowSize);
  }

  @Override
  public int serializedSize(Object array, int rowSize) {
    return ((VariantArray) array).serializedSize(rowSize);
  }

  @Override
  public int serializedSize(Object array, int startRow, int endRow) {
    return ((VariantArray) array).serializedSize(startRow, endRow);
  }

  @Override
  public void serializeArray(Object array, int rowSize, DataOutputStream stream)
      throws IOException {
    ((VariantArray) array).serialize(stream, rowSize);
  }

  @Override
  public void serializeArray(Object array, int length, ByteBuffer buffer) {
    ((VariantArray) array).serialize(buffer, length);
  }

  @Override
  public Object deserializeArray(ByteBuffer buffer, int rowSize) {
    return VariantArray.deserialize(buffer, rowSize);
  }

  @Override
  public Object deserializeArray(DataInputStream stream, int rowSize) throws IOException {
    return VariantArray.deserialize(stream, rowSize);
  }
}
