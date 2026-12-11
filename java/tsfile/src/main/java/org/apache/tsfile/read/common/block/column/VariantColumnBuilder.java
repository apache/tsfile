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
import org.apache.tsfile.block.column.ColumnBuilder;
import org.apache.tsfile.block.column.ColumnBuilderStatus;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.TsPrimitiveType;

/**
 * VARIANT column builder. Minimal interface form: delegates to {@link BinaryColumnBuilder} and
 * builds a {@link VariantColumn}.
 */
public class VariantColumnBuilder implements ColumnBuilder {

  private final BinaryColumnBuilder delegate;

  public VariantColumnBuilder(ColumnBuilderStatus columnBuilderStatus, int expectedEntries) {
    this.delegate = new BinaryColumnBuilder(columnBuilderStatus, expectedEntries);
  }

  @Override
  public int getPositionCount() {
    return delegate.getPositionCount();
  }

  @Override
  public ColumnBuilder write(Column column, int index) {
    delegate.write(column, index);
    return this;
  }

  @Override
  public ColumnBuilder writeBinary(Binary value) {
    delegate.writeBinary(value);
    return this;
  }

  @Override
  public ColumnBuilder writeTsPrimitiveType(TsPrimitiveType value) {
    delegate.writeTsPrimitiveType(value);
    return this;
  }

  @Override
  public ColumnBuilder writeObject(Object value) {
    delegate.writeObject(value);
    return this;
  }

  @Override
  public ColumnBuilder appendNull() {
    delegate.appendNull();
    return this;
  }

  @Override
  public Column build() {
    Column built = delegate.build();
    return built instanceof BinaryColumn ? new VariantColumn((BinaryColumn) built) : built;
  }

  @Override
  public TSDataType getDataType() {
    return TSDataType.VARIANT;
  }

  @Override
  public long getRetainedSizeInBytes() {
    return delegate.getRetainedSizeInBytes();
  }

  @Override
  public ColumnBuilder newColumnBuilderLike(ColumnBuilderStatus columnBuilderStatus) {
    return new VariantColumnBuilder(columnBuilderStatus, delegate.getPositionCount());
  }
}
