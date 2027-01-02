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

package org.apache.tsfile.read.common.block;

import org.apache.tsfile.block.TsBlockBuilderStatus;
import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.block.column.ColumnBuilder;
import org.apache.tsfile.block.column.ColumnBuilderStatus;
import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.i18n.Messages;
import org.apache.tsfile.read.common.block.column.TimeColumn;
import org.apache.tsfile.read.common.block.column.TimeColumnBuilder;
import org.apache.tsfile.read.common.block.column.VariantColumnBuilder;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.utils.Binary;

import java.util.List;

import static java.util.Objects.requireNonNull;
import static org.apache.tsfile.utils.Preconditions.checkArgument;

public class TsBlockBuilder {

  // We choose default initial size to be 8 for TsBlockBuilder and ColumnBuilder
  // so the underlying data is larger than the object overhead, and the size is power of 2.
  //
  // This could be any other small number.
  private static final int DEFAULT_INITIAL_EXPECTED_ENTRIES = 8;

  private TimeColumnBuilder timeColumnBuilder;
  private ColumnBuilder[] valueColumnBuilders;
  private List<TSDataType> types;
  private TsBlockBuilderStatus tsBlockBuilderStatus;
  private int declaredPositions;
  private int maxTsBlockLineNumber =
      TSFileDescriptor.getInstance().getConfig().getMaxTsBlockLineNumber();

  private TsBlockBuilder() {}

  /**
   * Create a TsBlockBuilder with given logical types. No device-bound actual type is given, so a
   * VARIANT column must be written with values carrying their own actual types.
   *
   * <p>A TsBlockBuilder instance created with this constructor has no estimation about bytes per
   * entry, therefore it can resize frequently while appending new rows.
   *
   * <p>This constructor should only be used to get the initial TsBlockBuilder. Once the
   * TsBlockBuilder is full use reset() or createTsBlockBuilderLike() to create a new TsBlockBuilder
   * instance with its size estimated based on previous data.
   */
  public TsBlockBuilder(List<TSDataType> logicalTypes) {
    this(DEFAULT_INITIAL_EXPECTED_ENTRIES, logicalTypes);
  }

  public TsBlockBuilder(int initialExpectedEntries, List<TSDataType> logicalTypes) {
    this(
        initialExpectedEntries,
        TSFileDescriptor.getInstance().getConfig().getMaxTsBlockSizeInBytes(),
        logicalTypes,
        logicalTypes);
  }

  /**
   * Create a TsBlockBuilder with the logical types of all columns and the actual types aligned with
   * them. The logical type of a VARIANT column is always VARIANT, while its actual type is the real
   * data type the device binds to it, e.g. DATE or BLOB, and every actual type has its own physical
   * storage type, e.g. DATE is physically stored as INT32. A VARIANT column is built with a builder
   * tagging every value with its actual type; other columns ignore {@code actualTypes}, so callers
   * without VARIANT columns may pass {@code logicalTypes} itself.
   */
  public TsBlockBuilder(List<TSDataType> logicalTypes, List<TSDataType> actualTypes) {
    this(DEFAULT_INITIAL_EXPECTED_ENTRIES, logicalTypes, actualTypes);
  }

  public TsBlockBuilder(
      int initialExpectedEntries, List<TSDataType> logicalTypes, List<TSDataType> actualTypes) {
    this(
        initialExpectedEntries,
        TSFileDescriptor.getInstance().getConfig().getMaxTsBlockSizeInBytes(),
        logicalTypes,
        actualTypes);
  }

  public static TsBlockBuilder createWithOnlyTimeColumn() {
    TsBlockBuilder res = new TsBlockBuilder();
    res.tsBlockBuilderStatus = new TsBlockBuilderStatus(DEFAULT_INITIAL_EXPECTED_ENTRIES);
    res.timeColumnBuilder =
        new TimeColumnBuilder(
            res.tsBlockBuilderStatus.createColumnBuilderStatus(), DEFAULT_INITIAL_EXPECTED_ENTRIES);
    res.valueColumnBuilders = new ColumnBuilder[0];
    return res;
  }

  public static TsBlockBuilder withMaxTsBlockSize(
      int maxTsBlockBytes, List<TSDataType> logicalTypes) {
    return new TsBlockBuilder(
        DEFAULT_INITIAL_EXPECTED_ENTRIES, maxTsBlockBytes, logicalTypes, logicalTypes);
  }

  private TsBlockBuilder(
      int initialExpectedEntries,
      int maxTsBlockBytes,
      List<TSDataType> logicalTypes,
      List<TSDataType> actualTypes) {
    this.types =
        requireNonNull(logicalTypes, Messages.get("error.read.tsblock_builder_types_null"));
    requireNonNull(actualTypes, Messages.get("error.read.tsblock_builder_actual_types_null"));

    tsBlockBuilderStatus = new TsBlockBuilderStatus(maxTsBlockBytes);
    timeColumnBuilder =
        new TimeColumnBuilder(
            tsBlockBuilderStatus.createColumnBuilderStatus(), initialExpectedEntries);
    valueColumnBuilders = new ColumnBuilder[types.size()];

    for (int i = 0; i < valueColumnBuilders.length; i++) {
      ColumnBuilderStatus columnBuilderStatus = tsBlockBuilderStatus.createColumnBuilderStatus();
      TSDataType logicalType = logicalTypes.get(i);
      valueColumnBuilders[i] =
          logicalType == TSDataType.VARIANT
              ? new VariantColumnBuilder(
                  columnBuilderStatus, initialExpectedEntries, actualTypes.get(i))
              : Type.fromTsDataType(logicalType)
                  .createColumnBuilder(columnBuilderStatus, initialExpectedEntries);
    }
  }

  private TsBlockBuilder(
      int maxTsBlockBytes,
      List<TSDataType> types,
      TimeColumnBuilder templateTimeColumnBuilder,
      ColumnBuilder[] templateValueColumnBuilders) {
    this.types = requireNonNull(types, "types is null");

    tsBlockBuilderStatus = new TsBlockBuilderStatus(maxTsBlockBytes);
    valueColumnBuilders = new ColumnBuilder[types.size()];

    checkArgument(
        templateValueColumnBuilders.length == types.size(),
        "Size of templates and types should match");
    timeColumnBuilder =
        (TimeColumnBuilder)
            templateTimeColumnBuilder.newColumnBuilderLike(
                tsBlockBuilderStatus.createColumnBuilderStatus());
    for (int i = 0; i < valueColumnBuilders.length; i++) {
      valueColumnBuilders[i] =
          templateValueColumnBuilders[i].newColumnBuilderLike(
              tsBlockBuilderStatus.createColumnBuilderStatus());
    }
  }

  public void buildValueColumnBuilders(List<TSDataType> types) {
    this.types = requireNonNull(types, "types is null");
    valueColumnBuilders = new ColumnBuilder[types.size()];
    int initialExpectedEntries = timeColumnBuilder.getPositionCount();
    for (int i = 0; i < valueColumnBuilders.length; i++) {
      valueColumnBuilders[i] =
          Type.fromTsDataType(types.get(i))
              .createColumnBuilder(
                  tsBlockBuilderStatus.createColumnBuilderStatus(), initialExpectedEntries);
    }
  }

  public void reset() {
    if (isEmpty()) {
      return;
    }
    tsBlockBuilderStatus =
        new TsBlockBuilderStatus(tsBlockBuilderStatus.getMaxTsBlockSizeInBytes());

    declaredPositions = 0;

    timeColumnBuilder =
        (TimeColumnBuilder)
            timeColumnBuilder.newColumnBuilderLike(
                tsBlockBuilderStatus.createColumnBuilderStatus());
    for (int i = 0; i < valueColumnBuilders.length; i++) {
      valueColumnBuilders[i] =
          valueColumnBuilders[i].newColumnBuilderLike(
              tsBlockBuilderStatus.createColumnBuilderStatus());
    }
  }

  public TsBlockBuilder newTsBlockBuilderLike() {
    return new TsBlockBuilder(
        tsBlockBuilderStatus.getMaxTsBlockSizeInBytes(),
        types,
        timeColumnBuilder,
        valueColumnBuilders);
  }

  public TimeColumnBuilder getTimeColumnBuilder() {
    return timeColumnBuilder;
  }

  public ColumnBuilder getColumnBuilder(int channel) {
    return valueColumnBuilders[channel];
  }

  public ColumnBuilder[] getValueColumnBuilders() {
    return valueColumnBuilders;
  }

  public TSDataType getType(int channel) {
    return types.get(channel);
  }

  // Indicate current row number
  public void declarePosition() {
    declaredPositions++;
  }

  public void declarePositions(int deltaPositions) {
    declaredPositions += deltaPositions;
  }

  public boolean isFull() {
    return declaredPositions >= maxTsBlockLineNumber || tsBlockBuilderStatus.isFull();
  }

  public boolean isEmpty() {
    return declaredPositions == 0;
  }

  public int getPositionCount() {
    return declaredPositions;
  }

  public int getMaxTsBlockLineNumber() {
    return this.maxTsBlockLineNumber;
  }

  public void setMaxTsBlockLineNumber(int maxTsBlockLineNumber) {
    if (maxTsBlockLineNumber > 0) {
      this.maxTsBlockLineNumber = maxTsBlockLineNumber;
    }
  }

  public long getSizeInBytes() {
    return tsBlockBuilderStatus.getSizeInBytes();
  }

  public long getRetainedSizeInBytes() {
    // We use a foreach loop instead of streams
    // as it has much better performance.
    long retainedSizeInBytes = timeColumnBuilder.getRetainedSizeInBytes();
    for (ColumnBuilder columnBuilder : valueColumnBuilders) {
      retainedSizeInBytes += columnBuilder.getRetainedSizeInBytes();
    }
    return retainedSizeInBytes;
  }

  public TsBlock build() {
    TimeColumn timeColumn = (TimeColumn) timeColumnBuilder.build();
    return build(timeColumn);
  }

  public TsBlock build(Column timeColumn) {
    if (timeColumn.getPositionCount() != declaredPositions) {
      throw new IllegalStateException(
          Messages.format(
              "error.read.tsblock_builder_time_mismatch",
              declaredPositions,
              timeColumn.getPositionCount()));
    }

    Column[] columns = new Column[valueColumnBuilders.length];
    for (int i = 0; i < columns.length; i++) {
      columns[i] = valueColumnBuilders[i].build();
      if (columns[i].getPositionCount() != declaredPositions) {
        throw new IllegalStateException(
            Messages.format(
                "error.read.tsblock_builder_col_mismatch",
                declaredPositions,
                i,
                columns[i].getPositionCount()));
      }
    }

    return TsBlock.wrapBlocksWithoutCopy(declaredPositions, timeColumn, columns);
  }

  /**
   * Write a text value to the columnIndex. If the value is null, then the place will be recorded
   * with null.
   *
   * @param columnIndex the target column index.
   * @param value the text value to be inserted.
   */
  public void writeNullableText(int columnIndex, String value) {
    if (value == null) {
      getColumnBuilder(columnIndex).appendNull();
    } else {
      getColumnBuilder(columnIndex).writeBinary(new Binary(value, TSFileConfig.STRING_CHARSET));
    }
  }
}
