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

import org.apache.tsfile.encoding.decoder.Decoder;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;

import static org.apache.tsfile.encoding.numeric.BitInput.require;

/** Reads an exact value count, without reserving any input word as a sentinel. */
public final class NumericBlockDecoder extends Decoder {
  private final TSDataType type;
  private final int width;
  private long[] values = new long[0];
  private int position;
  private int count;

  public NumericBlockDecoder(TSEncoding encoding, TSDataType type) {
    super(encoding);
    require(NumericBlock.supports(encoding, type));
    this.type = type;
    width = NumericBlock.width(type);
  }

  @Override
  public boolean hasNext(ByteBuffer buffer) {
    return position < count || buffer.hasRemaining();
  }

  @Override
  public void reset() {
    position = 0;
    count = 0;
  }

  private void load(ByteBuffer buffer) {
    require(buffer.remaining() >= NumericBlock.HEADER);
    ByteBuffer in = buffer.slice().order(ByteOrder.LITTLE_ENDIAN);
    require(in.get() == NumericBlock.VERSION);
    int mode = in.get();
    int size = Short.toUnsignedInt(in.getShort());
    int length = Short.toUnsignedInt(in.getShort());
    require(size > 0 && size <= NumericBlock.CAPACITY && length > 0 && length <= in.remaining());
    require(mode == 0 ? length < size * width : mode == 1 && length == size * width);
    if (values.length < size) {
      values = new long[size];
    }
    if (mode == 1) {
      for (int i = 0; i < size; i++) {
        values[i] = width == 4 ? Integer.toUnsignedLong(in.getInt()) : in.getLong();
      }
    } else {
      byte[] payload = new byte[length];
      in.get(payload);
      BitInput bits = new BitInput(payload);
      NumericBlock.decode(getType(), type, bits, values, size);
      bits.finish();
    }
    buffer.position(buffer.position() + in.position());
    count = size;
    position = 0;
  }

  private long next(ByteBuffer in) {
    if (position == count) {
      load(in);
    }
    return values[position++];
  }

  @Override
  public int readInt(ByteBuffer in) {
    require(type == TSDataType.INT32 || type == TSDataType.DATE);
    return (int) next(in);
  }

  @Override
  public long readLong(ByteBuffer in) {
    require(type == TSDataType.INT64 || type == TSDataType.TIMESTAMP);
    return next(in);
  }

  @Override
  public float readFloat(ByteBuffer in) {
    require(type == TSDataType.FLOAT);
    return Float.intBitsToFloat((int) next(in));
  }

  @Override
  public double readDouble(ByteBuffer in) {
    require(type == TSDataType.DOUBLE);
    return Double.longBitsToDouble(next(in));
  }
}
