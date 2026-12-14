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
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.TsPrimitiveType;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Objects;

/** TsBlock transport only. File chunks continue using their physical encodings. */
final class VariantColumnEncoder implements ColumnEncoder {
  @Override
  public void writeColumn(DataOutputStream out, Column column) throws IOException {
    VariantColumn source = (VariantColumn) column;
    for (int i = 0; i < source.getPositionCount(); i++) {
      TSDataType type = source.getValueType(i);
      if (type == null) {
        out.writeByte(-1);
        continue;
      }
      out.writeByte(type.getType());
      switch (type) {
        case BOOLEAN -> out.writeBoolean(source.getBoolean(i));
        case INT32, DATE -> out.writeInt(source.getInt(i));
        case INT64, TIMESTAMP -> out.writeLong(source.getLong(i));
        case FLOAT -> out.writeFloat(source.getFloat(i));
        case DOUBLE -> out.writeDouble(source.getDouble(i));
        case STRING, BLOB, TEXT, OBJECT -> {
          Binary binary = source.getBinary(i);
          out.writeInt(binary.getLength());
          out.write(binary.getValues());
        }
        default -> throw new IllegalArgumentException(type.name());
      }
    }
  }

  @Override
  public Column readColumn(ByteBuffer in, TSDataType dataType, int count) {
    if (dataType != TSDataType.VARIANT || count < 0 || count > in.remaining()) {
      throw new IllegalArgumentException(dataType.name());
    }
    VariantColumnBuilder builder = new VariantColumnBuilder(null, count);
    for (int i = 0; i < count; i++) {
      byte tag = in.get();
      if (tag == -1) {
        builder.appendNull();
        continue;
      }
      TSDataType type = TSDataType.getTsDataType(tag);
      builder.writeTsPrimitiveType(
          switch (type) {
            case BOOLEAN -> new TsPrimitiveType.TsBoolean(in.get() != 0);
            case INT32, DATE -> new TsPrimitiveType.TsInt(in.getInt(), type);
            case INT64, TIMESTAMP -> new TsPrimitiveType.TsLong(in.getLong(), type);
            case FLOAT -> new TsPrimitiveType.TsFloat(in.getFloat());
            case DOUBLE -> new TsPrimitiveType.TsDouble(in.getDouble());
            case STRING, BLOB, TEXT, OBJECT -> {
              int len = in.getInt();
              Objects.checkFromIndexSize(0, len, in.remaining());
              byte[] bytes = new byte[len];
              in.get(bytes);
              yield new TsPrimitiveType.TsBinary(new Binary(bytes), type);
            }
            default -> throw new IllegalArgumentException(type.name());
          });
    }
    return builder.build();
  }
}
