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
import org.apache.tsfile.utils.VariantArray;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;

public class VariantColumnEncoder implements ColumnEncoder {

  @Override
  public Column readColumn(ByteBuffer input, TSDataType dataType, int positionCount) {
    if (dataType != TSDataType.VARIANT) {
      throw new IllegalArgumentException(
          Messages.format("error.read.col_encoder_invalid_type", dataType));
    }
    return new VariantColumn(VariantArray.deserialize(input, positionCount), positionCount);
  }

  @Override
  public void writeColumn(DataOutputStream output, Column column) throws IOException {
    TSDataType dataType = column.getDataType();
    if (dataType != TSDataType.VARIANT) {
      throw new IllegalArgumentException(
          Messages.format("error.read.col_encoder_invalid_type", dataType));
    }
    ((VariantColumn) column).serialize(output);
  }
}
