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

package org.apache.tsfile.write.v4;

import org.apache.tsfile.annotations.TsFileApi;
import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.exception.write.NoMeasurementException;
import org.apache.tsfile.exception.write.NoTableException;
import org.apache.tsfile.exception.write.WriteProcessException;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.TableSchema;
import org.apache.tsfile.i18n.Messages;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.utils.WriteUtils;
import org.apache.tsfile.write.chunk.AlignedChunkGroupWriterImpl;
import org.apache.tsfile.write.chunk.IChunkGroupWriter;
import org.apache.tsfile.write.record.TSRecord;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.record.datapoint.DataPoint;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.apache.tsfile.write.schema.TableWriteSchema;
import org.apache.tsfile.write.writer.TsFileOutput;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class DeviceTableModelWriter extends AbstractTableModelTsFileWriter {

  private final TableWriteSchema tableWriteSchema = new TableWriteSchema(null);
  private final BitSet recordVariantFields = new BitSet();
  private String tableName;
  private TableSchema tableSchema;
  private boolean isTableWriteAligned = true;

  public DeviceTableModelWriter(File file, TableSchema tableSchema, long memoryThreshold)
      throws IOException {
    super(file, memoryThreshold);
    registerTableSchema(tableSchema);
  }

  public DeviceTableModelWriter(
      TsFileOutput tsFileOutput, TableSchema tableSchema, long memoryThreshold) throws IOException {
    super(tsFileOutput, memoryThreshold);
    registerTableSchema(tableSchema);
  }

  /**
   * Write the tablet in to the TsFile with the table-view. The method will try to split the tablet
   * by device.
   *
   * @param table data to write
   * @throws IOException if the file cannot be written
   * @throws WriteProcessException if the schema is not registered first
   */
  @TsFileApi
  public void write(Tablet table) throws IOException, WriteProcessException {
    // make sure the ChunkGroupWriter for this Tablet exist and there is no type conflict
    Map<String, IMeasurementSchema> variantColumns = validateTableTablet(table);
    // spilt the tablet by deviceId
    List<Pair<IDeviceID, Integer>> deviceIdEndIndexPairs = WriteUtils.splitTabletByDevice(table);

    tableWriteSchema.validateDevices(
        deviceIdEndIndexPairs, variantColumns, flushedMeasurementsInDeviceMap);
    int startIndex = 0;
    for (Pair<IDeviceID, Integer> pair : deviceIdEndIndexPairs) {
      IChunkGroupWriter group = tryToInitialGroupWriter(pair.left, isTableWriteAligned, true);
      try {
        recordCount += group.write(table, startIndex, pair.right);
      } finally {
        tableWriteSchema.bindWrittenColumns(pair.left, variantColumns, group);
      }
      startIndex = pair.right;
    }
    checkMemorySizeAndMayFlushChunks();
  }

  @TsFileApi
  @Override
  public void write(TSRecord record) throws IOException, WriteProcessException {
    String tableName = record.getTableName();
    if (tableName == null) {
      tableName = this.tableName;
    }
    if (tableName == null) {
      throw new WriteProcessException(Messages.get("error.write.v4_table_name_null"));
    }

    final TableSchema tableSchema = getSchema().getTableSchemaMap().get(tableName);
    if (tableSchema == null) {
      throw new NoTableException(tableName);
    }

    IDeviceID deviceId = record.getDeviceId(tableSchema);
    List<DataPoint> fieldDataPoints = new ArrayList<>(record.dataPointList.size());
    Map<String, IMeasurementSchema> newColumns = null;
    recordVariantFields.clear();
    for (DataPoint dataPoint : record.dataPointList) {
      int columnIndex = tableSchema.findColumnIndex(dataPoint.getMeasurementId());
      if (columnIndex < 0) {
        throw new NoMeasurementException(tableName, dataPoint.getMeasurementId());
      }
      ColumnCategory columnCategory = tableSchema.getColumnTypes().get(columnIndex);
      if (columnCategory == ColumnCategory.FIELD) {
        fieldDataPoints.add(dataPoint);
        IMeasurementSchema column = tableSchema.getColumnSchemas().get(columnIndex);
        if (column.getType() == TSDataType.VARIANT) {
          String name = column.getMeasurementName();
          if (recordVariantFields.get(columnIndex)) {
            throw new WriteProcessException(
                Messages.format("error.write.duplicate_variant_field", name));
          }
          recordVariantFields.set(columnIndex);
          IMeasurementSchema bound =
              tableWriteSchema.boundRecordColumn(deviceId, name, dataPoint.getType());
          if (bound != null) {
            dataPoint.setBoundMeasurementSchema(bound);
            continue;
          }
          column = new MeasurementSchema(name, dataPoint.getType());
          if (newColumns == null) {
            newColumns = new HashMap<>();
          }
          TableWriteSchema.addVariantColumn(newColumns, column);
        }
        dataPoint.setMeasurementSchema(column);
      }
    }
    if (newColumns != null) {
      tableWriteSchema.validateDevice(deviceId, newColumns, flushedMeasurementsInDeviceMap);
    }
    IChunkGroupWriter group = tryToInitialGroupWriter(deviceId, isTableWriteAligned, true);
    try {
      recordCount += group.write(record.time, fieldDataPoints);
    } finally {
      if (newColumns != null) {
        tableWriteSchema.bindWrittenColumns(deviceId, newColumns, group);
      }
    }
    checkMemorySizeAndMayFlushChunks();
  }

  @Override
  protected void initAllSeriesWriterForAlignedSeries(
      AlignedChunkGroupWriterImpl alignedChunkGroupWriter) throws IOException {
    tableWriteSchema.initialize(
        alignedChunkGroupWriter, tableSchema, alignedChunkGroupWriter.getDeviceId());
  }

  private Map<String, IMeasurementSchema> validateTableTablet(Tablet tablet)
      throws WriteProcessException {
    String tabletTableName = tablet.getTableName();
    if (tabletTableName != null && !this.tableName.equals(tabletTableName)) {
      throw new NoTableException(tabletTableName);
    }
    tablet.setTableName(this.tableName);
    final TableSchema tableSchema = getSchema().getTableSchemaMap().get(tableName);
    if (tableSchema == null) {
      throw new NoTableException(tabletTableName);
    }

    return tableWriteSchema.validateTablet(tableSchema, tablet);
  }

  private void registerTableSchema(TableSchema tableSchema) {
    this.tableName = tableSchema.getTableName();
    this.tableSchema = tableSchema;
    getSchema().registerTableSchema(tableSchema);
  }
}
