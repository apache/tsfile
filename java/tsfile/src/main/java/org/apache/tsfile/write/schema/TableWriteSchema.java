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
package org.apache.tsfile.write.schema;

import org.apache.tsfile.common.constant.TsFileConstant;
import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.exception.write.ConflictDataTypeException;
import org.apache.tsfile.exception.write.NoMeasurementException;
import org.apache.tsfile.exception.write.WriteProcessException;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.TableSchema;
import org.apache.tsfile.i18n.Messages;
import org.apache.tsfile.utils.MeasurementGroup;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.write.chunk.AlignedChunkGroupWriterImpl;
import org.apache.tsfile.write.chunk.IChunkGroupWriter;
import org.apache.tsfile.write.chunk.NonAlignedChunkGroupWriterImpl;
import org.apache.tsfile.write.record.Tablet;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Physical types bound by this file writer. Bindings outlive chunk group flushes. */
public final class TableWriteSchema {
  private final Map<IDeviceID, Map<String, IMeasurementSchema>> variants = new HashMap<>();

  private final Schema recoveredSchema;

  public TableWriteSchema(Schema recoveredSchema) {
    this.recoveredSchema = recoveredSchema;
  }

  /**
   * Checks tablet columns against the table declaration and sets their categories for device
   * splitting. Returns the proposed physical schemas for VARIANT fields, keyed by lowercase name.
   */
  public Map<String, IMeasurementSchema> validateTablet(TableSchema schema, Tablet tablet)
      throws WriteProcessException {
    List<ColumnCategory> categories = new ArrayList<>(tablet.getSchemas().size());
    Map<String, IMeasurementSchema> variantColumns = new HashMap<>();
    for (IMeasurementSchema column : tablet.getSchemas()) {
      int index = schema.findColumnIndex(column.getMeasurementName());
      if (index < 0) {
        throw new NoMeasurementException(schema.getTableName(), column.getMeasurementName());
      }
      TSDataType declared = schema.getColumnSchemas().get(index).getType();
      if (declared == TSDataType.VARIANT) {
        addVariantColumn(variantColumns, column);
      } else if (declared != column.getType()) {
        throw new ConflictDataTypeException(
            Messages.format(
                "error.write.table_column_type_mismatch",
                schema.getTableName(),
                column.getMeasurementName(),
                declared,
                column.getType()));
      }
      categories.add(schema.getColumnTypes().get(index));
    }
    tablet.setColumnCategories(categories);
    return variantColumns;
  }

  /** Collects one concrete schema per VARIANT field in the current tablet or record. */
  public static void addVariantColumn(
      Map<String, IMeasurementSchema> columns, IMeasurementSchema column)
      throws WriteProcessException {
    TSDataType type = column.getType();
    if (type == TSDataType.VARIANT || type == TSDataType.UNKNOWN || type == TSDataType.VECTOR) {
      throw new ConflictDataTypeException(
          Messages.format(
              "error.write.variant_requires_physical_type", column.getMeasurementName(), type));
    }
    if (columns.putIfAbsent(column.getMeasurementName().toLowerCase(), column) != null) {
      throw new WriteProcessException(
          Messages.format("error.write.duplicate_variant_field", column.getMeasurementName()));
    }
  }

  /** Checks all device ranges before writing the first range of a multi-device tablet. */
  public void validateDevices(
      List<Pair<IDeviceID, Integer>> devices,
      Map<String, IMeasurementSchema> columns,
      Map<IDeviceID, List<String>> flushed)
      throws WriteProcessException {
    if (!columns.isEmpty()) {
      for (Pair<IDeviceID, Integer> device : devices) {
        validateDevice(device.left, columns, flushed);
      }
    }
  }

  /**
   * Checks proposed field types against this device's bindings, including those recovered from
   * disk. An aligned device can first bind a field only before its first chunk group is flushed.
   */
  public void validateDevice(
      IDeviceID device,
      Map<String, IMeasurementSchema> columns,
      Map<IDeviceID, List<String>> flushed)
      throws WriteProcessException {
    Map<String, IMeasurementSchema> bound = variants.getOrDefault(device, Map.of());
    Map<String, IMeasurementSchema> recovered = recoveredColumns(device);
    for (Map.Entry<String, IMeasurementSchema> entry : columns.entrySet()) {
      String name = entry.getKey();
      IMeasurementSchema column = entry.getValue();
      IMeasurementSchema previous = bound.getOrDefault(name, recovered.get(name));
      // A recovered time column also identifies an aligned group flushed by a previous writer.
      if (previous == null
          && (flushed.containsKey(device)
              || recovered.containsKey(TsFileConstant.TIME_COLUMN_ID))) {
        throw new WriteProcessException(
            Messages.format("error.write.variant_first_write_after_flush", name, device));
      }
      checkBoundType(device, name, previous, column.getType());
    }
  }

  /** Returns the device binding for a record field and checks the incoming physical type. */
  public IMeasurementSchema boundRecordColumn(IDeviceID device, String name, TSDataType type)
      throws ConflictDataTypeException {
    IMeasurementSchema previous = variants.getOrDefault(device, Map.of()).get(name);
    checkBoundType(device, name, previous, type);
    return previous;
  }

  private static void checkBoundType(
      IDeviceID device, String name, IMeasurementSchema previous, TSDataType type)
      throws ConflictDataTypeException {
    if (previous != null && previous.getType() != type) {
      throw new ConflictDataTypeException(
          Messages.format(
              "error.write.variant_device_type_mismatch", name, device, previous.getType(), type));
    }
  }

  private Map<String, IMeasurementSchema> recoveredColumns(IDeviceID device) {
    MeasurementGroup group =
        recoveredSchema == null ? null : recoveredSchema.getSeriesSchema(device);
    return group == null ? Map.of() : group.getMeasurementSchemaMap();
  }

  /**
   * Retains bindings across flushes. Called even after a failed write because an earlier part of
   * the input may have been written. The chunk group identifies which fields to bind.
   */
  public void bindWrittenColumns(
      IDeviceID device, Map<String, IMeasurementSchema> columns, IChunkGroupWriter writer) {
    if (!columns.isEmpty()) {
      Map<String, IMeasurementSchema> bound =
          variants.computeIfAbsent(device, key -> new HashMap<>());
      for (IMeasurementSchema column : columns.values()) {
        String columnName = column.getMeasurementName().toLowerCase();
        boolean written =
            writer instanceof AlignedChunkGroupWriterImpl aligned
                ? aligned.hasSeriesWriter(columnName)
                : ((NonAlignedChunkGroupWriterImpl) writer)
                    .getLastTimeMap()
                    .containsKey(columnName);
        if (!written) {
          continue;
        }
        bound.computeIfAbsent(
            columnName,
            name ->
                new MeasurementSchema(
                    name,
                    column.getType(),
                    column.getEncodingType(),
                    column.getCompressor(),
                    column.getProps()));
      }
    }
  }

  /**
   * Creates series writers for a new chunk group using the device's bound or recovered types. A
   * VARIANT field with no physical schema is initialized when the device first writes it.
   */
  public void initialize(IChunkGroupWriter writer, TableSchema schema, IDeviceID device)
      throws IOException {
    Map<String, IMeasurementSchema> bound = variants.getOrDefault(device, Map.of());
    Map<String, IMeasurementSchema> recovered = recoveredColumns(device);
    for (IMeasurementSchema column : schema.getColumnSchemas()) {
      if (column.getType() == TSDataType.VARIANT) {
        String name = column.getMeasurementName();
        column = bound.getOrDefault(name, recovered.get(name));
        if (column == null) {
          continue;
        }
      }
      writer.tryToAddSeriesWriter(column);
    }
  }
}
