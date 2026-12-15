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
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.i18n.Messages;
import org.apache.tsfile.utils.Binary;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;

public class VariantColumnEncoder implements ColumnEncoder {

  @Override
  public Column readColumn(ByteBuffer input, TSDataType dataType, int positionCount) {

    // Serialized data layout:
    //    +---------------+-----------------+-------------+
    //    | may have null | null indicators |   values    |
    //    +---------------+-----------------+-------------+
    //    | byte          | list[byte]      | list[entry] |
    //    +---------------+-----------------+-------------+
    //
    // Each non-null entry is represented as:
    //    +---------------+----------+
    //    | type tag      | payload  |
    //    +---------------+----------+
    //    | byte          | variable |
    //    +---------------+----------+
    //
    // The payload layout depends on the actual type: BOOLEAN 1 byte, INT32/DATE/FLOAT 4 bytes,
    // INT64/TIMESTAMP/DOUBLE 8 bytes, TEXT/STRING/BLOB length-prefixed bytes.

    if (dataType != TSDataType.VARIANT) {
      throw new IllegalArgumentException(
          Messages.format("error.read.col_encoder_invalid_type", dataType));
    }

    boolean[] nullIndicators = ColumnEncoder.deserializeNullIndicators(input, positionCount);
    VariantColumnBuilder builder = new VariantColumnBuilder(null, positionCount);
    for (int i = 0; i < positionCount; i++) {
      if (nullIndicators != null && nullIndicators[i]) {
        builder.appendNull();
        continue;
      }
      TSDataType valueType = TSDataType.deserialize(input.get());
      switch (valueType) {
        case BOOLEAN -> builder.writeBoolean(TSDataType.BOOLEAN, input.get() != 0);
        case INT32 -> builder.writeInt(TSDataType.INT32, input.getInt());
        case DATE -> builder.writeInt(TSDataType.DATE, input.getInt());
        case INT64 -> builder.writeLong(TSDataType.INT64, input.getLong());
        case TIMESTAMP -> builder.writeLong(TSDataType.TIMESTAMP, input.getLong());
        case FLOAT -> builder.writeFloat(TSDataType.FLOAT, input.getFloat());
        case DOUBLE -> builder.writeDouble(TSDataType.DOUBLE, input.getDouble());
        case TEXT, STRING, BLOB -> {
          int length = input.getInt();
          byte[] value = new byte[length];
          input.get(value);
          builder.writeBinary(valueType, new Binary(value));
        }
        default -> throw new IllegalArgumentException("Unsupported VARIANT type: " + valueType);
      }
    }
    return builder.build();
  }

  @Override
  public void writeColumn(DataOutputStream output, Column column) throws IOException {

    ColumnEncoder.serializeNullIndicators(output, column);

    TSDataType dataType = column.getDataType();
    if (dataType != TSDataType.VARIANT) {
      throw new IllegalArgumentException(
          Messages.format("error.read.col_encoder_invalid_type", dataType));
    }
    VariantColumn variantColumn = (VariantColumn) column;
    int positionCount = column.getPositionCount();
    for (int i = 0; i < positionCount; i++) {
      if (column.isNull(i)) {
        continue;
      }
      TSDataType valueType = variantColumn.typeOf(i);
      output.write(valueType.getType());
      switch (valueType) {
        case BOOLEAN -> output.writeBoolean(variantColumn.getBoolean(i));
        case INT32, DATE -> output.writeInt(variantColumn.getInt(i));
        case INT64, TIMESTAMP -> output.writeLong(variantColumn.getLong(i));
        case FLOAT -> output.writeFloat(variantColumn.getFloat(i));
        case DOUBLE -> output.writeDouble(variantColumn.getDouble(i));
        case TEXT, STRING, BLOB -> {
          Binary value = variantColumn.getBinary(i);
          output.writeInt(value.getLength());
          output.write(value.getValues());
        }
        default -> throw new IllegalArgumentException("Unsupported VARIANT type: " + valueType);
      }
    }
  }
}
