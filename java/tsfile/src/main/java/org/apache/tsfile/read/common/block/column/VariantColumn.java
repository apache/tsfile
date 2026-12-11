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
import org.apache.tsfile.block.column.ColumnEncoding;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BytesUtils;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.apache.tsfile.utils.TsPrimitiveType.TsBinary;
import org.apache.tsfile.utils.TsPrimitiveType.TsBoolean;
import org.apache.tsfile.utils.TsPrimitiveType.TsDouble;
import org.apache.tsfile.utils.TsPrimitiveType.TsFloat;
import org.apache.tsfile.utils.TsPrimitiveType.TsInt;
import org.apache.tsfile.utils.TsPrimitiveType.TsLong;

import java.util.Arrays;
import java.util.Optional;

/**
 * VARIANT column. A value is a self-describing binary: {@code [tag: 1 byte][payload]}.
 *
 * <ul>
 *   <li>{@code tag} is the {@link TSDataType} code of the actual scalar type (BOOLEAN..BLOB, never
 *       VARIANT itself);
 *   <li>{@code payload} (big-endian): BOOLEAN 1B; INT32/DATE 4B; INT64/TIMESTAMP 8B; FLOAT 4B;
 *       DOUBLE 8B; TEXT/BLOB variable-length bytes.
 * </ul>
 *
 * <p>The typed accessors perform numeric-family widening (INT32/INT64/FLOAT/DOUBLE) and throw on
 * cross-family access; {@link #getBinary(int)} returns the whole encoded bytes for pass-through.
 */
public class VariantColumn implements Column {

  private final BinaryColumn delegate;

  public VariantColumn(int positionCount, Optional<boolean[]> valueIsNull, Binary[] values) {
    this.delegate = new BinaryColumn(positionCount, valueIsNull, values);
  }

  public VariantColumn(BinaryColumn delegate) {
    this.delegate = delegate;
  }

  @Override
  public TSDataType getDataType() {
    return TSDataType.VARIANT;
  }

  @Override
  public ColumnEncoding getEncoding() {
    return delegate.getEncoding();
  }

  @Override
  public Column convertTo(TSDataType type) {
    throw new UnsupportedOperationException("VariantColumn.convertTo is not implemented yet");
  }

  @Override
  public int getInt(int position) {
    byte[] bytes = delegate.getBinary(position).getValues();
    byte tag = bytes[0];
    if (tag == TSDataType.INT32.getType() || tag == TSDataType.DATE.getType()) {
      return BytesUtils.bytesToInt(bytes, 1);
    } else if (tag == TSDataType.INT64.getType()) {
      return (int) BytesUtils.bytesToLong(bytes, 1);
    } else if (tag == TSDataType.FLOAT.getType()) {
      return (int) BytesUtils.bytesToFloat(bytes, 1);
    } else if (tag == TSDataType.DOUBLE.getType()) {
      return (int) BytesUtils.bytesToDouble(bytes, 1);
    }
    throw unsupportedAccess(tag, "int");
  }

  @Override
  public long getLong(int position) {
    byte[] bytes = delegate.getBinary(position).getValues();
    byte tag = bytes[0];
    if (tag == TSDataType.INT32.getType()) {
      return BytesUtils.bytesToInt(bytes, 1);
    } else if (tag == TSDataType.INT64.getType() || tag == TSDataType.TIMESTAMP.getType()) {
      return BytesUtils.bytesToLong(bytes, 1);
    } else if (tag == TSDataType.FLOAT.getType()) {
      return (long) BytesUtils.bytesToFloat(bytes, 1);
    } else if (tag == TSDataType.DOUBLE.getType()) {
      return (long) BytesUtils.bytesToDouble(bytes, 1);
    }
    throw unsupportedAccess(tag, "long");
  }

  @Override
  public float getFloat(int position) {
    byte[] bytes = delegate.getBinary(position).getValues();
    byte tag = bytes[0];
    if (tag == TSDataType.INT32.getType()) {
      return BytesUtils.bytesToInt(bytes, 1);
    } else if (tag == TSDataType.INT64.getType()) {
      return BytesUtils.bytesToLong(bytes, 1);
    } else if (tag == TSDataType.FLOAT.getType()) {
      return BytesUtils.bytesToFloat(bytes, 1);
    } else if (tag == TSDataType.DOUBLE.getType()) {
      return (float) BytesUtils.bytesToDouble(bytes, 1);
    }
    throw unsupportedAccess(tag, "float");
  }

  @Override
  public double getDouble(int position) {
    byte[] bytes = delegate.getBinary(position).getValues();
    byte tag = bytes[0];
    if (tag == TSDataType.INT32.getType()) {
      return BytesUtils.bytesToInt(bytes, 1);
    } else if (tag == TSDataType.INT64.getType()) {
      return BytesUtils.bytesToLong(bytes, 1);
    } else if (tag == TSDataType.FLOAT.getType()) {
      return BytesUtils.bytesToFloat(bytes, 1);
    } else if (tag == TSDataType.DOUBLE.getType()) {
      return BytesUtils.bytesToDouble(bytes, 1);
    }
    throw unsupportedAccess(tag, "double");
  }

  @Override
  public boolean getBoolean(int position) {
    byte[] bytes = delegate.getBinary(position).getValues();
    byte tag = bytes[0];
    if (tag == TSDataType.BOOLEAN.getType()) {
      return BytesUtils.bytesToBool(bytes, 1);
    }
    throw unsupportedAccess(tag, "boolean");
  }

  @Override
  public Binary getBinary(int position) {
    return delegate.getBinary(position);
  }

  @Override
  public Binary[] getBinaries() {
    return delegate.getBinaries();
  }

  @Override
  public Object getObject(int position) {
    return delegate.getObject(position);
  }

  @Override
  public TsPrimitiveType getTsPrimitiveType(int position) {
    byte[] bytes = delegate.getBinary(position).getValues();
    byte tag = bytes[0];
    if (tag == TSDataType.INT32.getType()) {
      return new TsInt(BytesUtils.bytesToInt(bytes, 1));
    } else if (tag == TSDataType.INT64.getType()) {
      return new TsLong(BytesUtils.bytesToLong(bytes, 1));
    } else if (tag == TSDataType.FLOAT.getType()) {
      return new TsFloat(BytesUtils.bytesToFloat(bytes, 1));
    } else if (tag == TSDataType.DOUBLE.getType()) {
      return new TsDouble(BytesUtils.bytesToDouble(bytes, 1));
    } else if (tag == TSDataType.BOOLEAN.getType()) {
      return new TsBoolean(BytesUtils.bytesToBool(bytes, 1));
    } else if (tag == TSDataType.DATE.getType()) {
      return new TsInt(BytesUtils.bytesToInt(bytes, 1), TSDataType.DATE);
    } else if (tag == TSDataType.TIMESTAMP.getType()) {
      return new TsLong(BytesUtils.bytesToLong(bytes, 1), TSDataType.TIMESTAMP);
    } else if (tag == TSDataType.TEXT.getType()) {
      return new TsBinary(new Binary(Arrays.copyOfRange(bytes, 1, bytes.length)), TSDataType.TEXT);
    } else if (tag == TSDataType.BLOB.getType()) {
      return new TsBinary(new Binary(Arrays.copyOfRange(bytes, 1, bytes.length)), TSDataType.BLOB);
    }
    throw new UnsupportedOperationException("unknown variant tag " + tag);
  }

  private static UnsupportedOperationException unsupportedAccess(byte tag, String target) {
    return new UnsupportedOperationException(
        "variant value of tag " + tag + " cannot be read as " + target);
  }

  @Override
  public boolean arePositionsEqual(int thisPos, Column that, int thatPos) {
    return delegate.arePositionsEqual(thisPos, that, thatPos);
  }

  @Override
  public boolean mayHaveNull() {
    return delegate.mayHaveNull();
  }

  @Override
  public boolean isNull(int position) {
    return delegate.isNull(position);
  }

  @Override
  public boolean[] isNull() {
    return delegate.isNull();
  }

  @Override
  public void setNull(int start, int end) {
    delegate.setNull(start, end);
  }

  @Override
  public int getPositionCount() {
    return delegate.getPositionCount();
  }

  @Override
  public long getRetainedSizeInBytes() {
    return delegate.getRetainedSizeInBytes();
  }

  @Override
  public long getSizeInBytes() {
    return delegate.getSizeInBytes();
  }

  @Override
  public Column getRegion(int positionOffset, int length) {
    return delegate.getRegion(positionOffset, length);
  }

  @Override
  public Column getRegionCopy(int positionOffset, int length) {
    return delegate.getRegionCopy(positionOffset, length);
  }

  @Override
  public Column subColumn(int fromIndex) {
    return delegate.subColumn(fromIndex);
  }

  @Override
  public Column subColumnCopy(int fromIndex) {
    return delegate.subColumnCopy(fromIndex);
  }

  @Override
  public Column getPositions(int[] positions, int offset, int length) {
    return delegate.getPositions(positions, offset, length);
  }

  @Override
  public Column copyPositions(int[] positions, int offset, int length) {
    return delegate.copyPositions(positions, offset, length);
  }

  @Override
  public void reverse() {
    delegate.reverse();
  }

  @Override
  public int getInstanceSize() {
    return delegate.getInstanceSize();
  }

  @Override
  public void setPositionCount(int count) {
    delegate.setPositionCount(count);
  }
}
