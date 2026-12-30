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

package org.apache.tsfile.encoding.numeric;

import org.apache.tsfile.encoding.encoder.Encoder;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.exception.encoding.TsFileEncodingException;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.i18n.Messages;

import java.io.ByteArrayOutputStream;
import java.util.Arrays;

/** Buffers at most one independently decodable numeric block per value column. */
public final class NumericBlockEncoder extends Encoder {
  private final TSDataType type;
  private final int width;
  private long[] values = new long[32];
  private int count;

  public NumericBlockEncoder(TSEncoding encoding, TSDataType type) {
    super(encoding);
    if (!NumericBlock.supports(encoding, type)) {
      throw new TsFileEncodingException(
          Messages.format("error.encoding.ts_encoding_builder_unsupported_type", encoding, type));
    }
    this.type = type;
    width = NumericBlock.width(type);
  }

  private void add(long value, ByteArrayOutputStream out) {
    if (count == values.length) {
      values = Arrays.copyOf(values, count * 2);
    }
    values[count++] = value;
    if (count == NumericBlock.CAPACITY) {
      flush(out);
    }
  }

  @Override
  public void encode(int value, ByteArrayOutputStream out) {
    if (type != TSDataType.INT32 && type != TSDataType.DATE) {
      super.encode(value, out);
    }
    add(Integer.toUnsignedLong(value), out);
  }

  @Override
  public void encode(long value, ByteArrayOutputStream out) {
    if (type != TSDataType.INT64 && type != TSDataType.TIMESTAMP) {
      super.encode(value, out);
    }
    add(value, out);
  }

  @Override
  public void encode(float value, ByteArrayOutputStream out) {
    if (type != TSDataType.FLOAT) {
      super.encode(value, out);
    }
    add(Integer.toUnsignedLong(Float.floatToRawIntBits(value)), out);
  }

  @Override
  public void encode(double value, ByteArrayOutputStream out) {
    if (type != TSDataType.DOUBLE) {
      super.encode(value, out);
    }
    add(Double.doubleToRawLongBits(value), out);
  }

  @Override
  public void flush(ByteArrayOutputStream out) {
    if (count == 0) {
      return;
    }
    byte[] body = NumericBlock.encode(getType(), type, values, count);
    boolean raw = body.length >= count * width;
    int length = raw ? count * width : body.length;
    out.write(NumericBlock.VERSION);
    out.write(raw ? 1 : 0);
    out.write(count);
    out.write(count >>> 8);
    out.write(length);
    out.write(length >>> 8);
    if (raw) {
      for (int i = 0; i < count; i++) {
        for (int b = 0; b < width; b++) {
          out.write((int) (values[i] >>> (8 * b)));
        }
      }
    } else {
      out.write(body, 0, length);
    }
    count = 0;
  }

  @Override
  public int getOneItemMaxSize() {
    return NumericBlock.HEADER + width;
  }

  @Override
  public long getMaxByteSize() {
    // Writers use this estimate for memory pressure as well as a flush bound.
    // The reusable array retains 64-bit words even for 32-bit columns.
    long pending = count == 0 ? 0 : NumericBlock.HEADER + count * width;
    return Math.max(pending, (long) values.length * Long.BYTES);
  }
}
