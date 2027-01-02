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
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.common.block.TsBlockBuilder;
import org.apache.tsfile.utils.Binary;

import org.junit.Assert;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;

public class VariantColumnBuilderTest {

  @Test
  public void testFixedDataTypeTagsUntypedWrites() {
    VariantColumnBuilder dateBuilder = new VariantColumnBuilder(null, 3, TSDataType.DATE);
    dateBuilder.writeInt(7);
    dateBuilder.appendNull();
    dateBuilder.writeInt(9);
    VariantColumn dates = (VariantColumn) dateBuilder.build();
    Assert.assertEquals(TSDataType.DATE, dates.getType(0));
    Assert.assertTrue(dates.isNull(1));
    Assert.assertEquals(TSDataType.DATE, dates.getType(2));

    VariantColumnBuilder blobBuilder = new VariantColumnBuilder(null, 1, TSDataType.BLOB);
    blobBuilder.writeBinary(
        new Binary(new String(new byte[] {1, 2}, StandardCharsets.UTF_8), StandardCharsets.UTF_8));
    VariantColumn blobs = (VariantColumn) blobBuilder.build();
    Assert.assertEquals(TSDataType.BLOB, blobs.getType(0));
  }

  @Test
  public void testFixedDataTypeAllNullBuildsRleNullColumn() {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 2, TSDataType.DOUBLE);
    builder.appendNull();
    builder.appendNull();
    Column column = builder.build();
    Assert.assertTrue(column instanceof RunLengthEncodedColumn);
    Assert.assertTrue(column.isNull(0));
    Assert.assertTrue(column.isNull(1));
  }

  @Test
  public void testTsBlockBuilderUsesPhysicalTypesForVariantColumns() {
    TsBlockBuilder blockBuilder =
        new TsBlockBuilder(
            Arrays.asList(TSDataType.VARIANT, TSDataType.VARIANT),
            Arrays.asList(TSDataType.BLOB, TSDataType.TIMESTAMP));
    blockBuilder.getTimeColumnBuilder().writeLong(1);
    blockBuilder.getColumnBuilder(0).writeBinary(new Binary("v", StandardCharsets.UTF_8));
    blockBuilder.getColumnBuilder(1).writeLong(1000L);
    blockBuilder.declarePosition();
    TsBlock block = blockBuilder.build();
    VariantColumn blobColumn = (VariantColumn) block.getColumn(0);
    VariantColumn timestampColumn = (VariantColumn) block.getColumn(1);
    Assert.assertEquals(TSDataType.BLOB, blobColumn.getType(0));
    Assert.assertEquals(TSDataType.TIMESTAMP, timestampColumn.getType(0));
  }

  @Test
  public void testTsBlockBuilderRejectsNullTypes() {
    NullPointerException missingTypes =
        Assert.assertThrows(NullPointerException.class, () -> new TsBlockBuilder(null));
    Assert.assertEquals(
        Messages.get("error.read.tsblock_builder_types_null"), missingTypes.getMessage());
    NullPointerException missingPhysicalTypes =
        Assert.assertThrows(
            NullPointerException.class,
            () -> new TsBlockBuilder(Arrays.asList(TSDataType.INT32), null));
    Assert.assertEquals(
        Messages.get("error.read.tsblock_builder_physical_types_null"),
        missingPhysicalTypes.getMessage());
  }
}
