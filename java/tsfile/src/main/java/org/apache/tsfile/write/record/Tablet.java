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

package org.apache.tsfile.write.record;

import org.apache.tsfile.annotations.TableModel;
import org.apache.tsfile.annotations.TreeModel;
import org.apache.tsfile.annotations.TsFileApi;
import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.StringArrayDeviceID;
import org.apache.tsfile.i18n.Messages;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.utils.Accountable;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.utils.BytesUtils;
import org.apache.tsfile.utils.DateUtils;
import org.apache.tsfile.utils.RamUsageEstimator;
import org.apache.tsfile.utils.ReadWriteIOUtils;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.apache.tsfile.utils.VariantArray;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.IntPredicate;

import static org.apache.tsfile.utils.RamUsageEstimator.shallowSizeOfList;

/**
 * A tablet data of one device, the tablet contains multiple measurements of this device that share
 * the same time column.
 *
 * <p>for example: device root.sg1.d1
 *
 * <p>time, m1, m2, m3 1, 1, 2, 3 2, 1, 2, 3 3, 1, 2, 3
 *
 * <p>Notice: The tablet should not have empty cell, please use BitMap to denote null value
 */
@SuppressWarnings("SuspiciousSystemArraycopy")
public class Tablet implements Accountable {
  private static final long TABLET_SIZE = RamUsageEstimator.shallowSizeOfInstance(Tablet.class);
  private static final int DEFAULT_SIZE = 1024;

  /** DeviceId if using tree-view interfaces or TableName when using table-view interfaces. */
  private String insertTargetName;

  private boolean treeModel;

  /** The list of {@link MeasurementSchema}s for creating the {@link Tablet} */
  private List<IMeasurementSchema> schemas;

  /**
   * Marking the type of each column, namely ID or MEASUREMENT. Notice: the ID columns must be the
   * FIRST ones.
   */
  private List<ColumnCategory> columnCategories;

  /** Columns in the list are all ID columns. */
  private final List<Integer> tagColumnIndexes = new ArrayList<>();

  /** MeasurementId->indexOf({@link MeasurementSchema}) */
  private Map<String, Integer> measurementIndex;

  private long[] timestamps;

  private Object[] values;

  // Only VARIANT columns have internal state to discard on reset.
  private int[] variantColumnIndexes;

  private BitMap[] bitMaps;

  /**
   * For compatibility with the usage of directly modifying Tablet content through public fields.
   */
  private boolean autoUpdateBitMaps = false;

  private int rowSize;

  /** The maximum number of rows for this {@link Tablet} */
  private int maxRowNumber;

  /**
   * Return a {@link Tablet} with default specified row number. This is the standard constructor
   * (all Tablet should be the same size).
   *
   * @param deviceId the name of the device specified to be written in
   * @param schemas the list of {@link MeasurementSchema}s for creating the tablet, only
   *     measurementId and type take effects
   */
  @TreeModel
  public Tablet(String deviceId, List<IMeasurementSchema> schemas) {
    this(deviceId, schemas, DEFAULT_SIZE);
  }

  @TreeModel
  public Tablet(String deviceId, List<IMeasurementSchema> schemas, int maxRowNumber) {
    this.insertTargetName = deviceId;
    indexSchemas(new ArrayList<>(schemas));
    initTreeModel();
    setColumnCategories(ColumnCategory.nCopy(ColumnCategory.FIELD, schemas.size()));
    this.maxRowNumber = maxRowNumber;

    createColumns();
  }

  @TreeModel
  public Tablet(IDeviceID deviceID, List<String> measurementList, List<TSDataType> dataTypeList) {
    this(deviceID, measurementList, dataTypeList, DEFAULT_SIZE);
  }

  @TreeModel
  public Tablet(
      IDeviceID deviceID,
      List<String> measurementList,
      List<TSDataType> dataTypeList,
      int maxRowNumber) {
    this(
        deviceID.toString(),
        measurementList,
        dataTypeList,
        ColumnCategory.nCopy(ColumnCategory.FIELD, measurementList.size()),
        maxRowNumber,
        true);
    initTreeModel();
  }

  private void initTreeModel() {
    treeModel = true;
    if (variantColumnIndexes != null) {
      throw new IllegalArgumentException(Messages.get("error.write.tablet_variant_field"));
    }
  }

  @TsFileApi
  @TableModel
  public Tablet(List<String> columnNameList, List<TSDataType> dataTypeList) {
    this(columnNameList, dataTypeList, DEFAULT_SIZE);
  }

  /**
   * Return a {@link Tablet} with the specified number of rows (maxBatchSize). Only for writing in
   * DeviceTableModelWriter.
   *
   * @param columnNameList the list of measurement names for creating the row batch
   * @param dataTypeList the list of {@link TSDataType}s for creating the row batch
   * @param maxRowNum the maximum number of rows for this tablet
   */
  @TsFileApi
  @TableModel
  public Tablet(List<String> columnNameList, List<TSDataType> dataTypeList, int maxRowNum) {
    this(null, columnNameList, dataTypeList, null, maxRowNum, false);
  }

  @TableModel
  public Tablet(
      String tableName,
      List<String> columnNameList,
      List<TSDataType> dataTypeList,
      List<ColumnCategory> columnCategoryList) {
    this(tableName, columnNameList, dataTypeList, columnCategoryList, DEFAULT_SIZE);
  }

  @TableModel
  public Tablet(
      String tableName,
      List<String> columnNameList,
      List<TSDataType> dataTypeList,
      List<ColumnCategory> columnCategoryList,
      int maxRowNum) {
    this(tableName, columnNameList, dataTypeList, columnCategoryList, maxRowNum, true);
  }

  protected Tablet(
      String insertTargetName,
      List<String> measurementList,
      List<TSDataType> dataTypeList,
      List<ColumnCategory> columnCategoryList,
      int maxRowNum,
      boolean hasColumnCategory) {
    this.insertTargetName = insertTargetName;
    if (measurementList == null
        || dataTypeList == null
        || measurementList.size() != dataTypeList.size()) {
      throw new IllegalArgumentException(Messages.get("error.write.tablet_column_count"));
    }
    List<IMeasurementSchema> columns = new ArrayList<>(measurementList.size());
    for (int i = 0; i < measurementList.size(); i++) {
      columns.add(new MeasurementSchema(measurementList.get(i), dataTypeList.get(i)));
    }
    indexSchemas(columns);
    if (hasColumnCategory) {
      setColumnCategories(columnCategoryList);
    }
    this.maxRowNumber = maxRowNum;

    createColumns();
  }

  /**
   * Return a {@link Tablet} with specified timestamps and values. Only call this constructor
   * directly for Trigger.
   *
   * @param deviceId the name of the device specified to be written in
   * @param schemas the list of {@link MeasurementSchema}s for creating the row batch, only
   *     measurementId and type take effects
   * @param timestamps given timestamps
   * @param values given values
   * @param bitMaps given {@link BitMap}s
   * @param maxRowNumber the maximum number of rows for this {@link Tablet}
   */
  @TreeModel
  public Tablet(
      String deviceId,
      List<IMeasurementSchema> schemas,
      long[] timestamps,
      Object[] values,
      BitMap[] bitMaps,
      int maxRowNumber) {
    this.insertTargetName = deviceId;
    indexSchemas(schemas);
    initTreeModel();
    setColumnCategories(ColumnCategory.nCopy(ColumnCategory.FIELD, schemas.size()));
    this.timestamps = timestamps;
    this.values = values;
    this.bitMaps = bitMaps;
    this.maxRowNumber = maxRowNumber;
    // rowSize == maxRowNumber in this case
    this.rowSize = maxRowNumber;
  }

  @TableModel
  public Tablet(
      String tableName,
      List<IMeasurementSchema> schemas,
      List<ColumnCategory> columnCategories,
      long[] timestamps,
      Object[] values,
      BitMap[] bitMaps,
      int maxRowNumber) {
    this.insertTargetName = tableName;
    indexSchemas(schemas);
    setColumnCategories(columnCategories);
    this.timestamps = timestamps;
    this.values = values;
    this.bitMaps = bitMaps;
    this.maxRowNumber = maxRowNumber;
    // rowSize == maxRowNumber in this case
    this.rowSize = maxRowNumber;
  }

  private void indexSchemas(List<IMeasurementSchema> columns) {
    if (columnCategories != null && columns.size() != columnCategories.size()) {
      throw new IllegalArgumentException(Messages.get("error.write.tablet_column_count"));
    }
    Map<String, Integer> indexes = new HashMap<>();
    int index = 0;
    int variants = 0;
    for (IMeasurementSchema schema : columns) {
      if (schema.getType() == TSDataType.VARIANT) {
        if (!allowsVariant(index)) {
          throw new IllegalArgumentException(Messages.get("error.write.tablet_variant_field"));
        }
        variants++;
      }
      indexes.put(schema.getMeasurementName(), index++);
    }
    schemas = columns;
    measurementIndex = indexes;
    variantColumnIndexes = variants == 0 ? null : new int[variants];
    if (variants > 0) {
      int next = 0;
      index = 0;
      for (IMeasurementSchema schema : columns) {
        if (schema.getType() == TSDataType.VARIANT) {
          variantColumnIndexes[next++] = index;
        }
        index++;
      }
    }
  }

  private boolean allowsVariant(int index) {
    return !treeModel
        && (columnCategories == null || columnCategories.get(index) == ColumnCategory.FIELD);
  }

  public void setInsertTargetName(String insertTargetName) {
    this.insertTargetName = insertTargetName;
  }

  public void setSchemas(List<IMeasurementSchema> schemas) {
    checkColumnStorage(schemas);
    indexSchemas(schemas);
  }

  // The schema determines how the reader decodes each column. Check before writing any bytes
  // because callers can also replace columns directly through getValues().
  private void checkColumnStorage(List<IMeasurementSchema> columns) {
    if (values == null) {
      return;
    }
    if (columns.size() != values.length) {
      throw new IllegalArgumentException(Messages.get("error.write.tablet_column_count"));
    }
    for (int i = 0; i < values.length; i++) {
      Object column = values[i];
      if (column == null) {
        continue;
      }
      TSDataType type = columns.get(i).getType();
      boolean matches =
          switch (type) {
            case VARIANT -> allowsVariant(i) && column instanceof VariantArray;
            case INT32 -> column instanceof int[];
            case INT64, TIMESTAMP -> column instanceof long[];
            case FLOAT -> column instanceof float[];
            case DOUBLE -> column instanceof double[];
            case BOOLEAN -> column instanceof boolean[];
            case DATE -> column instanceof LocalDate[] || column instanceof int[];
            case TEXT, STRING, BLOB, OBJECT -> column instanceof Binary[];
            default -> false;
          };
      if (!matches) {
        throw new IllegalArgumentException(
            Messages.format("error.write.tablet_col_wrong_type", i, type));
      }
    }
  }

  public void initBitMaps() {
    this.bitMaps = new BitMap[schemas.size()];
    for (int column = 0; column < schemas.size(); column++) {
      BitMap bitMap = new BitMap(getMaxRowNumber());
      this.bitMaps[column] = bitMap;
    }
  }

  @TsFileApi
  public void addTimestamp(int rowIndex, long timestamp) {
    timestamps[rowIndex] = timestamp;
    this.rowSize = Math.max(this.rowSize, rowIndex + 1);
    initBitMapsWithApiUsage();
  }

  public void addValue(final String measurementId, final int rowIndex, final Object value) {
    int column = getColumnIndexByMeasurement(measurementId);
    TSDataType type = schemas.get(column).getType();
    if (type == TSDataType.VARIANT && value != null && !(value instanceof TsPrimitiveType)) {
      writeValue(rowIndex, column, null, value);
      return;
    }
    Type.fromTsDataType(type).addValue(rowIndex, value, values[column]);
    updateBitMap(rowIndex, column, value == null);
  }

  /**
   * Specifies the logical type of a non-null value. For ordinary columns the type must match the
   * schema. Use the object path or chunk API for OBJECT values.
   */
  @TsFileApi
  public void addValue(String measurement, int row, TSDataType type, Object value) {
    int column = getColumnIndexByMeasurement(measurement);
    if (type == null) {
      throw new IllegalArgumentException(
          Messages.format("error.write.tablet_unsupported_type", type));
    }
    writeValue(row, column, type, value);
  }

  // A null type requests inference from the Java value for a VARIANT field.
  private void writeValue(int row, int column, TSDataType type, Object value) {
    if (value == null) {
      if (type != null) {
        checkWriteType(column, type);
      }
      clearValue(row, column);
    } else if (value instanceof Integer v) {
      addValue(row, column, type == null ? TSDataType.INT32 : type, v.intValue());
    } else if (value instanceof Long v) {
      addValue(row, column, type == null ? TSDataType.INT64 : type, v.longValue());
    } else if (value instanceof Float v) {
      addValue(row, column, type == null ? TSDataType.FLOAT : type, v.floatValue());
    } else if (value instanceof Double v) {
      addValue(row, column, type == null ? TSDataType.DOUBLE : type, v.doubleValue());
    } else if (value instanceof Boolean v) {
      addValue(row, column, type == null ? TSDataType.BOOLEAN : type, v.booleanValue());
    } else if (value instanceof LocalDate v) {
      addValue(row, column, type == null ? TSDataType.DATE : type, v);
    } else if (value instanceof String v) {
      addValue(row, column, type == null ? TSDataType.STRING : type, v);
    } else if (value instanceof byte[] v) {
      addValue(row, column, type == null ? TSDataType.BLOB : type, v);
    } else if (value instanceof Binary v) {
      TSDataType target = type == null ? TSDataType.TEXT : type;
      checkWriteType(column, target);
      if (!target.isTextStringOrBlob()) {
        throw incompatibleValue(Binary.class, target);
      }
      writeBinary(row, column, target, v);
    } else {
      throw incompatibleValue(value.getClass(), type == null ? TSDataType.VARIANT : type);
    }
  }

  private void checkWriteType(int column, TSDataType type) {
    if (type == null
        || type == TSDataType.VARIANT
        || type == TSDataType.UNKNOWN
        || type == TSDataType.VECTOR
        || type == TSDataType.OBJECT) {
      throw new IllegalArgumentException(
          Messages.format("error.write.tablet_unsupported_type", type));
    }
    TSDataType declared = schemas.get(column).getType();
    if (declared != TSDataType.VARIANT && declared != type) {
      throw new IllegalArgumentException(
          Messages.format("error.write.tablet_col_wrong_type", column, type));
    }
  }

  private static IllegalArgumentException incompatibleValue(Class<?> source, TSDataType type) {
    return new IllegalArgumentException(
        Messages.format("error.write.tablet_variant_value", source.getName(), type));
  }

  private void clearValue(int row, int column) {
    Type.fromTsDataType(schemas.get(column).getType()).addValue(row, null, values[column]);
    updateBitMap(row, column, true);
  }

  private void writeBinary(int row, int column, TSDataType type, Binary value) {
    if (value == null) {
      clearValue(row, column);
      return;
    }
    if (values[column] instanceof VariantArray array) {
      array.setBinary(row, value, type);
    } else {
      ((Binary[]) values[column])[row] = value;
    }
    updateBitMap(row, column, false);
  }

  @TsFileApi
  public void addValue(int row, String measurement, TSDataType type, int val) {
    addValue(row, getColumnIndexByMeasurement(measurement), type, val);
  }

  @TsFileApi
  public void addValue(int row, int column, TSDataType type, int val) {
    checkWriteType(column, type);
    switch (type) {
      case INT32 -> addValue(row, column, val);
      case INT64 -> addValue(row, column, (long) val);
      case FLOAT -> addValue(row, column, (float) val);
      case DOUBLE -> addValue(row, column, (double) val);
      default -> throw incompatibleValue(int.class, type);
    }
  }

  @TsFileApi
  public void addValue(int rowIndex, String measurement, int val) {
    int columnIndex = getColumnIndexByMeasurement(measurement);
    addValue(rowIndex, columnIndex, val);
  }

  @TsFileApi
  public void addValue(int rowIndex, int columnIndex, int val) {
    Object column = values[columnIndex];
    if (column instanceof VariantArray array) {
      array.setInt(rowIndex, val);
    } else if (column instanceof int[] data) {
      data[rowIndex] = val;
    } else if (column instanceof long[] data) {
      data[rowIndex] = val;
    } else {
      throw new IllegalArgumentException(
          Messages.format("error.write.tablet_col_wrong_type", columnIndex, "INT32 or INT64"));
    }
    updateBitMap(rowIndex, columnIndex, false);
  }

  @TsFileApi
  public void addValue(int row, String measurement, TSDataType type, long val) {
    addValue(row, getColumnIndexByMeasurement(measurement), type, val);
  }

  @TsFileApi
  public void addValue(int row, int column, TSDataType type, long val) {
    checkWriteType(column, type);
    switch (type) {
      case INT64, TIMESTAMP -> writeLong(row, column, type, val);
      case DOUBLE -> addValue(row, column, (double) val);
      default -> throw incompatibleValue(long.class, type);
    }
  }

  @TsFileApi
  public void addValue(int rowIndex, String measurement, long val) {
    int columnIndex = getColumnIndexByMeasurement(measurement);
    addValue(rowIndex, columnIndex, val);
  }

  @TsFileApi
  public void addValue(int rowIndex, int columnIndex, long val) {
    writeLong(rowIndex, columnIndex, TSDataType.INT64, val);
  }

  private void writeLong(int rowIndex, int columnIndex, TSDataType type, long val) {
    Object column = values[columnIndex];
    if (column instanceof long[] data) {
      data[rowIndex] = val;
    } else if (column instanceof VariantArray array) {
      array.setLong(rowIndex, val, type);
    } else {
      throw new IllegalArgumentException(
          Messages.format("error.write.tablet_col_wrong_type", columnIndex, "INT64/TIMESTAMP"));
    }
    updateBitMap(rowIndex, columnIndex, false);
  }

  @TsFileApi
  public void addValue(int row, String measurement, TSDataType type, float val) {
    addValue(row, getColumnIndexByMeasurement(measurement), type, val);
  }

  @TsFileApi
  public void addValue(int row, int column, TSDataType type, float val) {
    checkWriteType(column, type);
    switch (type) {
      case FLOAT -> addValue(row, column, val);
      case DOUBLE -> addValue(row, column, (double) val);
      default -> throw incompatibleValue(float.class, type);
    }
  }

  @TsFileApi
  public void addValue(int rowIndex, String measurement, float val) {
    int columnIndex = getColumnIndexByMeasurement(measurement);
    addValue(rowIndex, columnIndex, val);
  }

  @TsFileApi
  public void addValue(int rowIndex, int columnIndex, float val) {
    Object column = values[columnIndex];
    if (column instanceof float[] data) {
      data[rowIndex] = val;
    } else if (column instanceof VariantArray array) {
      array.setFloat(rowIndex, val);
    } else {
      throw new IllegalArgumentException(
          Messages.format("error.write.tablet_col_wrong_type", columnIndex, "FLOAT"));
    }
    updateBitMap(rowIndex, columnIndex, false);
  }

  @TsFileApi
  public void addValue(int row, String measurement, TSDataType type, double val) {
    addValue(row, getColumnIndexByMeasurement(measurement), type, val);
  }

  @TsFileApi
  public void addValue(int row, int column, TSDataType type, double val) {
    checkWriteType(column, type);
    if (type != TSDataType.DOUBLE) {
      throw incompatibleValue(double.class, type);
    }
    addValue(row, column, val);
  }

  @TsFileApi
  public void addValue(int rowIndex, String measurement, double val) {
    int columnIndex = getColumnIndexByMeasurement(measurement);
    addValue(rowIndex, columnIndex, val);
  }

  @TsFileApi
  public void addValue(int rowIndex, int columnIndex, double val) {
    Object column = values[columnIndex];
    if (column instanceof double[] data) {
      data[rowIndex] = val;
    } else if (column instanceof VariantArray array) {
      array.setDouble(rowIndex, val);
    } else {
      throw new IllegalArgumentException(
          Messages.format("error.write.tablet_col_wrong_type", columnIndex, "DOUBLE"));
    }
    updateBitMap(rowIndex, columnIndex, false);
  }

  @TsFileApi
  public void addValue(int row, String measurement, TSDataType type, boolean val) {
    addValue(row, getColumnIndexByMeasurement(measurement), type, val);
  }

  @TsFileApi
  public void addValue(int row, int column, TSDataType type, boolean val) {
    checkWriteType(column, type);
    if (type != TSDataType.BOOLEAN) {
      throw incompatibleValue(boolean.class, type);
    }
    addValue(row, column, val);
  }

  @TsFileApi
  public void addValue(int rowIndex, String measurement, boolean val) {
    int columnIndex = getColumnIndexByMeasurement(measurement);
    addValue(rowIndex, columnIndex, val);
  }

  @TsFileApi
  public void addValue(int rowIndex, int columnIndex, boolean val) {
    Object column = values[columnIndex];
    if (column instanceof boolean[] data) {
      data[rowIndex] = val;
    } else if (column instanceof VariantArray array) {
      array.setBoolean(rowIndex, val);
    } else {
      throw new IllegalArgumentException(
          Messages.format("error.write.tablet_col_wrong_type", columnIndex, "BOOLEAN"));
    }
    updateBitMap(rowIndex, columnIndex, false);
  }

  @TsFileApi
  public void addValue(int row, String measurement, TSDataType type, String val) {
    addValue(row, getColumnIndexByMeasurement(measurement), type, val);
  }

  @TsFileApi
  public void addValue(int row, int column, TSDataType type, String val) {
    checkWriteType(column, type);
    if (type != TSDataType.STRING && type != TSDataType.TEXT) {
      throw incompatibleValue(String.class, type);
    }
    writeBinary(
        row, column, type, val == null ? null : new Binary(val, TSFileConfig.STRING_CHARSET));
  }

  @TsFileApi
  public void addValue(int rowIndex, String measurement, String val) {
    int columnIndex = getColumnIndexByMeasurement(measurement);
    addValue(rowIndex, columnIndex, val);
  }

  @TsFileApi
  public void addValue(int rowIndex, int columnIndex, String val) {
    if (values[columnIndex] instanceof VariantArray) {
      writeBinary(
          rowIndex,
          columnIndex,
          TSDataType.STRING,
          val == null ? null : new Binary(val, TSFileConfig.STRING_CHARSET));
    } else if (!(values[columnIndex] instanceof Binary[] data)
        || !schemas.get(columnIndex).getType().isTextStringOrBlob()) {
      throw new IllegalArgumentException(
          Messages.format("error.write.tablet_col_wrong_type", columnIndex, "TEXT/STRING/BLOB"));
    } else if (val != null) {
      data[rowIndex] = new Binary(val, TSFileConfig.STRING_CHARSET);
      updateBitMap(rowIndex, columnIndex, false);
    }
  }

  @TsFileApi
  public void addValue(int row, String measurement, TSDataType type, byte[] val) {
    addValue(row, getColumnIndexByMeasurement(measurement), type, val);
  }

  @TsFileApi
  public void addValue(int row, int column, TSDataType type, byte[] val) {
    checkWriteType(column, type);
    if (!type.isTextStringOrBlob()) {
      throw incompatibleValue(byte[].class, type);
    }
    writeBinary(row, column, type, val == null ? null : new Binary(val));
  }

  @TsFileApi
  public void addValue(int rowIndex, String measurement, byte[] val) {
    int columnIndex = getColumnIndexByMeasurement(measurement);
    addValue(rowIndex, columnIndex, val);
  }

  @TsFileApi
  public void addObjectPathValue(int rowIndex, String measurement, String objectPath) {
    int columnIndex = getColumnIndexByMeasurement(measurement);
    addObjectPathValue(rowIndex, columnIndex, objectPath);
  }

  @TsFileApi
  public void addObjectPathValue(int rowIndex, int columnIndex, String objectPath) {
    addObjectPathValue(
        rowIndex,
        columnIndex,
        objectPath == null ? null : objectPath.getBytes(TSFileConfig.STRING_CHARSET));
  }

  @TsFileApi
  public void addObjectPathValue(int rowIndex, String measurement, byte[] objectPath) {
    int columnIndex = getColumnIndexByMeasurement(measurement);
    addObjectPathValue(rowIndex, columnIndex, objectPath);
  }

  @TsFileApi
  public void addObjectPathValue(int rowIndex, int columnIndex, byte[] objectPath) {
    if (!(values[columnIndex] instanceof VariantArray)) {
      if (!(values[columnIndex] instanceof Binary[])
          || schemas.get(columnIndex).getType() != TSDataType.OBJECT) {
        throw new IllegalArgumentException(
            Messages.format("error.write.tablet_col_wrong_type", columnIndex, "OBJECT"));
      }
      if (objectPath == null) {
        return;
      }
    }
    writeBinary(
        rowIndex,
        columnIndex,
        TSDataType.OBJECT,
        objectPath == null ? null : new Binary(objectPath));
  }

  @TsFileApi
  public void addValue(int rowIndex, int columnIndex, byte[] val) {
    if (values[columnIndex] instanceof VariantArray) {
      writeBinary(rowIndex, columnIndex, TSDataType.BLOB, val == null ? null : new Binary(val));
    } else if (!(values[columnIndex] instanceof Binary[] data)
        || !schemas.get(columnIndex).getType().isTextStringOrBlob()) {
      throw new IllegalArgumentException(
          Messages.format("error.write.tablet_col_wrong_type", columnIndex, "TEXT/STRING/BLOB"));
    } else if (val != null) {
      data[rowIndex] = new Binary(val);
      updateBitMap(rowIndex, columnIndex, false);
    }
  }

  @TsFileApi
  public void addValue(int row, String measurement, TSDataType type, LocalDate val) {
    addValue(row, getColumnIndexByMeasurement(measurement), type, val);
  }

  @TsFileApi
  public void addValue(int row, int column, TSDataType type, LocalDate val) {
    checkWriteType(column, type);
    if (type != TSDataType.DATE) {
      throw incompatibleValue(LocalDate.class, type);
    }
    if (val == null) {
      clearValue(row, column);
    } else {
      addValue(row, column, val);
    }
  }

  @TsFileApi
  public void addValue(int rowIndex, String measurement, LocalDate val) {
    int columnIndex = getColumnIndexByMeasurement(measurement);
    addValue(rowIndex, columnIndex, val);
  }

  @TsFileApi
  public void addValue(int rowIndex, int columnIndex, LocalDate val) {
    if (values[columnIndex] instanceof VariantArray array) {
      if (val == null) {
        clearValue(rowIndex, columnIndex);
      } else {
        array.setInt(rowIndex, DateUtils.parseDateExpressionToInt(val), TSDataType.DATE);
        updateBitMap(rowIndex, columnIndex, false);
      }
      return;
    }
    if (!(values[columnIndex] instanceof LocalDate[])) {
      throw new IllegalArgumentException(
          Messages.format("error.write.tablet_col_wrong_type", columnIndex, "DATE"));
    }
    if (val == null) {
      return;
    }
    final LocalDate[] sensor = (LocalDate[]) values[columnIndex];
    sensor[rowIndex] = val;
    updateBitMap(rowIndex, columnIndex, false);
  }

  public void addValue(int rowIndex, int columnIndex, boolean isEOF, long offset, byte[] content) {
    byte[] val = new byte[content.length + 9];
    val[0] = (byte) (isEOF ? 1 : 0);
    System.arraycopy(BytesUtils.longToBytes(offset), 0, val, 1, 8);
    System.arraycopy(content, 0, val, 9, content.length);
    addObjectPathValue(rowIndex, columnIndex, val);
  }

  private int getColumnIndexByMeasurement(String measurement) {
    if (measurement == null) {
      throw new IllegalArgumentException(Messages.get("error.write.tablet_null_measurement"));
    }
    Integer columnIndex = measurementIndex.get(measurement);
    if (columnIndex == null) {
      throw new IllegalArgumentException(
          Messages.format("error.write.tablet_no_measurement", measurement));
    }
    return columnIndex;
  }

  private void updateBitMap(int rowIndex, int columnIndex, boolean mark) {
    initBitMapsWithApiUsage();
    if (mark) {
      bitMaps[columnIndex].mark(rowIndex);
    } else {
      bitMaps[columnIndex].unmark(rowIndex);
    }
  }

  private void initBitMapsWithApiUsage() {
    if (bitMaps == null) {
      initBitMaps();
    }
    if (!autoUpdateBitMaps) {
      autoUpdateBitMaps = true;
      for (BitMap bitMap : bitMaps) {
        bitMap.markAll();
      }
    }
  }

  public List<IMeasurementSchema> getSchemas() {
    return schemas;
  }

  /** Return the maximum number of rows for this tablet */
  public int getMaxRowNumber() {
    return maxRowNumber;
  }

  /** Clears the row count, VARIANT storage and null markers for reuse. */
  public void reset() {
    this.rowSize = 0;
    if (variantColumnIndexes != null && values != null) {
      for (int column : variantColumnIndexes) {
        if (values[column] instanceof VariantArray array) {
          array.reset();
        }
      }
    }
    if (bitMaps != null) {
      for (BitMap bitMap : bitMaps) {
        if (bitMap == null) {
          continue;
        }
        if (autoUpdateBitMaps) {
          bitMap.markAll();
        } else {
          bitMap.reset();
        }
      }
    }
  }

  private void createColumns() {
    // create timestamp column
    timestamps = new long[maxRowNumber];

    // calculate total value column size
    int valueColumnsSize = schemas.size();

    // value column
    values = new Object[valueColumnsSize];
    int columnIndex = 0;
    for (int i = 0; i < schemas.size(); i++) {
      IMeasurementSchema schema = schemas.get(i);
      TSDataType dataType = schema.getType();
      values[columnIndex] = createValueColumnOfDataType(dataType);
      columnIndex++;
    }
  }

  private Object createValueColumnOfDataType(TSDataType dataType) {
    return createValueColumnOfDataType(dataType, maxRowNumber);
  }

  private Object createValueColumnOfDataType(TSDataType dataType, int capacity) {
    return Type.fromTsDataType(dataType).createArray(capacity);
  }

  /** Serialize {@link Tablet} */
  public ByteBuffer serialize() throws IOException {
    // Keep plans local: callers can mutate the exposed values and bitmaps between calls.
    VariantArray.SerializationPlan[] plans =
        variantColumnIndexes == null ? null : new VariantArray.SerializationPlan[schemas.size()];
    final ByteBuffer buffer = ByteBuffer.allocate(serializedSize(plans));
    writeTablet(buffer, plans);
    buffer.flip();
    return buffer;
  }

  /**
   * Serialize this tablet at the buffer's current position using the same big-endian format as
   * {@link #serialize(DataOutputStream)}. The buffer's position advances and its byte order is
   * preserved. The caller must provide at least {@link #serializedSize()} remaining bytes.
   */
  public void serialize(ByteBuffer buffer) {
    checkColumnStorage(schemas);
    final ByteOrder previousOrder = buffer.order();
    buffer.order(ByteOrder.BIG_ENDIAN);
    try {
      writeTablet(buffer, null);
    } finally {
      buffer.order(previousOrder);
    }
  }

  private void writeTablet(ByteBuffer buffer, VariantArray.SerializationPlan[] plans) {
    ReadWriteIOUtils.write(insertTargetName, buffer);
    ReadWriteIOUtils.write(rowSize, buffer);
    writeMeasurementSchemas(buffer);
    writeTimes(buffer);
    writeBitMaps(buffer);
    writeValues(buffer, plans);
  }

  /** Return the exact serialized byte size of this tablet. */
  public int serializedSize() {
    return serializedSize(null);
  }

  private int serializedSize(VariantArray.SerializationPlan[] plans) {
    checkColumnStorage(schemas);
    int size = 0;
    size = Math.addExact(size, ReadWriteIOUtils.sizeToWrite(insertTargetName));
    size = Math.addExact(size, Integer.BYTES);
    size = Math.addExact(size, serializedSizeOfMeasurementSchemas());
    size = Math.addExact(size, serializedSizeOfTimes());
    size = Math.addExact(size, serializedSizeOfBitMaps());
    size = Math.addExact(size, serializedSizeOfValues(plans));
    return size;
  }

  public void serialize(DataOutputStream stream) throws IOException {
    checkColumnStorage(schemas);
    ReadWriteIOUtils.write(insertTargetName, stream);
    ReadWriteIOUtils.write(rowSize, stream);
    writeMeasurementSchemas(stream);
    writeTimes(stream);
    writeBitMaps(stream);
    writeValues(stream);
  }

  private int serializedSizeOfMeasurementSchemas() {
    int size = Byte.BYTES;
    if (schemas != null) {
      size = Math.addExact(size, Integer.BYTES);
      for (int i = 0; i < schemas.size(); i++) {
        size = Math.addExact(size, Byte.BYTES);
        final IMeasurementSchema schema = schemas.get(i);
        if (schema != null) {
          size = Math.addExact(size, schema.serializedSize());
          size = Math.addExact(size, Byte.BYTES);
        }
      }
    }
    return size;
  }

  private int serializedSizeOfTimes() {
    int size = Byte.BYTES;
    if (timestamps != null) {
      size = Math.addExact(size, Math.multiplyExact(Long.BYTES, rowSize));
    }
    return size;
  }

  private int serializedSizeOfBitMaps() {
    int size = Byte.BYTES;
    if (bitMaps != null) {
      final int columnCount = schemas == null ? 0 : schemas.size();
      for (int i = 0; i < columnCount; i++) {
        if (bitMaps[i] == null || bitMaps[i].isAllUnmarked(rowSize)) {
          size = Math.addExact(size, Byte.BYTES);
        } else {
          size = Math.addExact(size, Byte.BYTES);
          size = Math.addExact(size, Integer.BYTES);
          size = Math.addExact(size, bitMaps[i].serializedSize(rowSize));
        }
      }
    }
    return size;
  }

  private int serializedSizeOfValues(VariantArray.SerializationPlan[] plans) {
    int size = Byte.BYTES;
    if (values != null) {
      final int columnCount = schemas == null ? 0 : schemas.size();
      for (int i = 0; i < columnCount; i++) {
        size = Math.addExact(size, serializedSizeOfColumn(i, plans));
      }
    }
    return size;
  }

  // A caller may mark an existing value null through getBitMaps() without clearing its slot.
  private static IntPredicate nullMask(BitMap[] maps, int column) {
    return maps == null || maps[column] == null ? row -> false : maps[column]::isMarked;
  }

  private int serializedSizeOfColumn(int index, VariantArray.SerializationPlan[] plans) {
    Object column = values[index];
    int size = Byte.BYTES;
    if (column == null) {
      return size;
    }
    if (plans != null && column instanceof VariantArray array) {
      plans[index] = array.prepareSerialization(0, rowSize, nullMask(bitMaps, index));
      return Math.addExact(size, plans[index].serializedSize());
    }
    int bytes =
        column instanceof VariantArray array
            ? array.serializedSize(0, rowSize, nullMask(bitMaps, index))
            : Type.fromTsDataType(schemas.get(index).getType()).serializedSize(column, rowSize);
    return Math.addExact(size, bytes);
  }

  /** Serialize {@link MeasurementSchema}s */
  private void writeMeasurementSchemas(DataOutputStream stream) throws IOException {
    ReadWriteIOUtils.write(BytesUtils.boolToByte(schemas != null), stream);
    if (schemas != null) {
      ReadWriteIOUtils.write(schemas.size(), stream);
      for (int i = 0; i < schemas.size(); i++) {
        IMeasurementSchema schema = schemas.get(i);
        ColumnCategory columnCategory = columnCategories.get(i);
        if (schema == null) {
          ReadWriteIOUtils.write(BytesUtils.boolToByte(false), stream);
        } else {
          ReadWriteIOUtils.write(BytesUtils.boolToByte(true), stream);
          schema.serializeTo(stream);
          ReadWriteIOUtils.write((byte) columnCategory.ordinal(), stream);
        }
      }
    }
  }

  private void writeMeasurementSchemas(ByteBuffer buffer) {
    ReadWriteIOUtils.write(BytesUtils.boolToByte(schemas != null), buffer);
    if (schemas != null) {
      ReadWriteIOUtils.write(schemas.size(), buffer);
      for (int i = 0; i < schemas.size(); i++) {
        IMeasurementSchema schema = schemas.get(i);
        ReadWriteIOUtils.write(BytesUtils.boolToByte(schema != null), buffer);
        if (schema != null) {
          schema.serializeTo(buffer);
          ReadWriteIOUtils.write((byte) columnCategories.get(i).ordinal(), buffer);
        }
      }
    }
  }

  private void writeTimes(DataOutputStream stream) throws IOException {
    ReadWriteIOUtils.write(BytesUtils.boolToByte(timestamps != null), stream);
    if (timestamps != null) {
      for (int i = 0; i < rowSize; i++) {
        ReadWriteIOUtils.write(timestamps[i], stream);
      }
    }
  }

  private void writeTimes(ByteBuffer buffer) {
    ReadWriteIOUtils.write(BytesUtils.boolToByte(timestamps != null), buffer);
    if (timestamps != null) {
      for (int i = 0; i < rowSize; i++) {
        buffer.putLong(timestamps[i]);
      }
    }
  }

  /** Serialize {@link BitMap}s */
  private void writeBitMaps(DataOutputStream stream) throws IOException {
    ReadWriteIOUtils.write(BytesUtils.boolToByte(bitMaps != null), stream);
    if (bitMaps != null) {
      int size = (schemas == null ? 0 : schemas.size());
      for (int i = 0; i < size; i++) {
        if (bitMaps[i] == null || bitMaps[i].isAllUnmarked(rowSize)) {
          ReadWriteIOUtils.write(BytesUtils.boolToByte(false), stream);
        } else {
          ReadWriteIOUtils.write(BytesUtils.boolToByte(true), stream);
          ReadWriteIOUtils.write(rowSize, stream);
          ReadWriteIOUtils.write(new Binary(bitMaps[i].getTruncatedByteArray(rowSize)), stream);
        }
      }
    }
  }

  private void writeBitMaps(ByteBuffer buffer) {
    ReadWriteIOUtils.write(BytesUtils.boolToByte(bitMaps != null), buffer);
    if (bitMaps != null) {
      int size = schemas == null ? 0 : schemas.size();
      for (int i = 0; i < size; i++) {
        final boolean hasNull = bitMaps[i] != null && !bitMaps[i].isAllUnmarked(rowSize);
        ReadWriteIOUtils.write(BytesUtils.boolToByte(hasNull), buffer);
        if (hasNull) {
          ReadWriteIOUtils.write(rowSize, buffer);
          bitMaps[i].serializeTo(buffer, rowSize);
        }
      }
    }
  }

  /** Serialize values */
  private void writeValues(DataOutputStream stream) throws IOException {
    ReadWriteIOUtils.write(BytesUtils.boolToByte(values != null), stream);
    if (values != null) {
      int size = (schemas == null ? 0 : schemas.size());
      for (int i = 0; i < size; i++) {
        Object column = values[i];
        ReadWriteIOUtils.write(BytesUtils.boolToByte(column != null), stream);
        if (column instanceof VariantArray array) {
          array.serialize(0, rowSize, nullMask(bitMaps, i), stream);
        } else if (column != null) {
          Type.fromTsDataType(schemas.get(i).getType()).serializeArray(column, rowSize, stream);
        }
      }
    }
  }

  private void writeValues(ByteBuffer buffer, VariantArray.SerializationPlan[] plans) {
    ReadWriteIOUtils.write(BytesUtils.boolToByte(values != null), buffer);
    if (values != null) {
      int size = schemas == null ? 0 : schemas.size();
      for (int i = 0; i < size; i++) {
        final Object column = values[i];
        ReadWriteIOUtils.write(BytesUtils.boolToByte(column != null), buffer);
        if (plans != null && plans[i] != null) {
          plans[i].writeTo(buffer);
        } else if (column instanceof VariantArray array) {
          array.serialize(0, rowSize, nullMask(bitMaps, i), buffer);
        } else if (column != null) {
          Type.fromTsDataType(schemas.get(i).getType()).serializeArray(column, rowSize, buffer);
        }
      }
    }
  }

  /** Deserialize Tablet */
  public static Tablet deserialize(ByteBuffer byteBuffer) {
    String deviceId = ReadWriteIOUtils.readString(byteBuffer);
    int rowSize = ReadWriteIOUtils.readInt(byteBuffer);

    // deserialize schemas
    int schemaSize = 0;
    List<IMeasurementSchema> schemas = new ArrayList<>();
    List<ColumnCategory> columnCategories = new ArrayList<>();
    boolean isSchemasNotNull = BytesUtils.byteToBool(ReadWriteIOUtils.readByte(byteBuffer));
    if (isSchemasNotNull) {
      schemaSize = ReadWriteIOUtils.readInt(byteBuffer);
      for (int i = 0; i < schemaSize; i++) {
        boolean hasSchema = BytesUtils.byteToBool(ReadWriteIOUtils.readByte(byteBuffer));
        if (hasSchema) {
          schemas.add(MeasurementSchema.deserializeFrom(byteBuffer));
          columnCategories.add(ColumnCategory.values()[byteBuffer.get()]);
        }
      }
    }

    // deserialize times
    long[] times = new long[rowSize];
    boolean isTimesNotNull = BytesUtils.byteToBool(ReadWriteIOUtils.readByte(byteBuffer));
    if (isTimesNotNull) {
      for (int i = 0; i < rowSize; i++) {
        times[i] = ReadWriteIOUtils.readLong(byteBuffer);
      }
    }

    // deserialize bitmaps
    BitMap[] bitMaps =
        BytesUtils.byteToBool(ReadWriteIOUtils.readByte(byteBuffer))
            ? readBitMapsFromBuffer(byteBuffer, schemaSize)
            : new BitMap[schemaSize];

    // deserialize values
    TSDataType[] dataTypes =
        schemas.stream().map(IMeasurementSchema::getType).toArray(TSDataType[]::new);
    Object[] values =
        BytesUtils.byteToBool(ReadWriteIOUtils.readByte(byteBuffer))
            ? readvaluesFromBuffer(
                byteBuffer, dataTypes, columnCategories, schemaSize, rowSize, bitMaps)
            : new Object[schemaSize];

    return new Tablet(deviceId, schemas, columnCategories, times, values, bitMaps, rowSize);
  }

  /** deserialize bitmaps */
  public static BitMap[] readBitMapsFromBuffer(ByteBuffer byteBuffer, int columns) {
    BitMap[] bitMaps = new BitMap[columns];
    for (int i = 0; i < columns; i++) {
      boolean hasBitMap = BytesUtils.byteToBool(ReadWriteIOUtils.readByte(byteBuffer));
      if (hasBitMap) {
        final int size = ReadWriteIOUtils.readInt(byteBuffer);
        final Binary valueBinary = ReadWriteIOUtils.readBinary(byteBuffer);
        bitMaps[i] = new BitMap(size, valueBinary.getValues());
      }
    }
    return bitMaps;
  }

  /** Reads standalone columns using the null information encoded in each VARIANT column. */
  public static Object[] readvaluesFromBuffer(
      ByteBuffer byteBuffer,
      TSDataType[] types,
      List<ColumnCategory> columnCategories,
      int columns,
      int rowSize) {
    return readvaluesFromBuffer(byteBuffer, types, columnCategories, columns, rowSize, null);
  }

  /** Validates the encoded VARIANT null positions against the supplied Tablet bitmaps. */
  private static Object[] readvaluesFromBuffer(
      ByteBuffer byteBuffer,
      TSDataType[] types,
      List<ColumnCategory> columnCategories,
      int columns,
      int rowSize,
      BitMap[] bitMaps) {
    Object[] values = new Object[columns];
    for (int i = 0; i < columns; i++) {
      boolean isValueColumnsNotNull = BytesUtils.byteToBool(ReadWriteIOUtils.readByte(byteBuffer));

      if (isValueColumnsNotNull) {
        values[i] =
            types[i] == TSDataType.VARIANT && bitMaps != null
                ? VariantArray.deserialize(byteBuffer, rowSize, nullMask(bitMaps, i))
                : Type.fromTsDataType(types[i]).deserializeArray(byteBuffer, rowSize);
      }
    }
    return values;
  }

  /**
   * Note that the function will judge 2 {@link Tablet}s to be equal when their contents are
   * logically the same. Namely, a {@link Tablet} with {@link BitMap} "null" may be equal to another
   * {@link Tablet} with 3 columns and
   * {@link BitMap "[null, null, null]", and a {@link Tablet} with rowSize 2 is judged identical to
   * other {@link Tablet}s regardless of any timeStamps with indexes larger than or equal to 2.
   *
   * @param o the tablet to compare
   * @return {@code true} if the tablets are logically equal
   */
  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || !getClass().equals(o.getClass())) {
      return false;
    }
    Tablet that = (Tablet) o;

    boolean flag =
        that.rowSize == rowSize
            && Objects.equals(that.insertTargetName, insertTargetName)
            && Objects.equals(that.schemas, schemas)
            && Objects.equals(that.columnCategories, columnCategories)
            && Objects.equals(that.measurementIndex, measurementIndex);
    if (!flag) {
      return false;
    }

    // assert timestamps and bitmaps
    int columns = (schemas == null ? 0 : schemas.size());
    if (!isTimestampsEqual(this.timestamps, that.timestamps, rowSize)
        || !isBitMapsEqual(this.bitMaps, that.bitMaps, columns)) {
      return false;
    }

    // assert values
    Object[] thatValues = that.values;
    if (thatValues == values) {
      return true;
    }
    if (thatValues == null || values == null) {
      return false;
    }
    if (thatValues.length != values.length) {
      return false;
    }
    for (int i = 0, n = values.length; i < n; i++) {
      if (thatValues[i] == values[i]) {
        continue;
      }
      if (thatValues[i] == null || values[i] == null) {
        return false;
      }
      if (!thatValues[i].getClass().equals(values[i].getClass())) {
        return false;
      }

      if (values[i] instanceof VariantArray array) {
        for (int row = 0; row < rowSize; row++) {
          if (!isNull(row, i) && !array.positionEquals(row, (VariantArray) thatValues[i], row)) {
            return false;
          }
        }
      } else if (values[i] instanceof Binary[] left
          && thatValues[i] instanceof Binary[] right
          && bitMaps != null
          && bitMaps[i] != null) {
        // Null cells may have different placeholders after a round trip (e.g. Binary.EMPTY_VALUE).
        if (left.length < rowSize || right.length < rowSize) {
          return false;
        }
        for (int row = 0; row < rowSize; row++) {
          if (!isNull(row, i) && !Objects.equals(left[row], right[row])) {
            return false;
          }
        }
      } else if (!Type.fromTsDataType(schemas.get(i).getType())
          .arrayEquals(values[i], thatValues[i], rowSize)) {
        return false;
      }
    }

    return true;
  }

  @Override
  public int hashCode() {
    // Must stay consistent with equals(): `schemas` is left out so the hash
    // does not depend on the List's element hash implementations; the
    // remaining partial fields keep equal tablets on the same hash, and
    // unequal tablets may still collide, which is allowed.
    return Objects.hash(rowSize, insertTargetName, columnCategories, measurementIndex);
  }

  private boolean isTimestampsEqual(long[] thisTimestamps, long[] thatTimestamps, int rowSize) {
    if (thisTimestamps == thatTimestamps) {
      return true;
    }
    if (thisTimestamps == null || thatTimestamps == null) {
      return false;
    }

    for (int i = 0; i < rowSize; i++) {
      if (thisTimestamps[i] != thatTimestamps[i]) {
        return false;
      }
    }
    return true;
  }

  private boolean isBitMapsEqual(BitMap[] thisBitMaps, BitMap[] thatBitMaps, int columns) {
    if (thisBitMaps == thatBitMaps) {
      return true;
    }
    for (int i = 0; i < columns; i++) {
      BitMap left = thisBitMaps == null ? null : thisBitMaps[i];
      BitMap right = thatBitMaps == null ? null : thatBitMaps[i];
      if (!isBitMapEqual(left, right)) {
        return false;
      }
    }
    return true;
  }

  private boolean isBitMapEqual(BitMap thisBitMap, BitMap thatBitMap) {
    if (thisBitMap == thatBitMap) {
      return true;
    }
    if (thisBitMap == null) {
      return thatBitMap.isAllUnmarked(rowSize);
    }
    if (thatBitMap == null) {
      return thisBitMap.isAllUnmarked(rowSize);
    }
    return thisBitMap.equalsInRange(thatBitMap, rowSize);
  }

  public boolean isNull(int i, int j) {
    return bitMaps != null && bitMaps[j] != null && bitMaps[j].isMarked(i);
  }

  /**
   * @param i row number
   * @param j column number
   * @return the cell value, a {@link TsPrimitiveType} for VARIANT, or null if missing.
   */
  public Object getValue(int i, int j) {
    if (isNull(i, j)) {
      return null;
    }
    return Type.fromTsDataType(schemas.get(j).getType()).getValue(values[j], i);
  }

  /**
   * Only used when the tablet is used for table-view interfaces。
   *
   * @param i a row number.
   * @return the IDeviceID of the i-th row.
   */
  @TableModel
  public IDeviceID getDeviceID(int i) {
    String[] idArray = new String[tagColumnIndexes.size() + 1];
    idArray[0] = getTableName();
    for (int j = 0; j < tagColumnIndexes.size(); j++) {
      final Object value = getValue(i, tagColumnIndexes.get(j));
      idArray[j + 1] = value != null ? value.toString() : null;
    }
    return new StringArrayDeviceID(idArray);
  }

  public void setColumnCategories(List<ColumnCategory> columnCategories) {
    if (columnCategories == null || columnCategories.size() != schemas.size()) {
      throw new IllegalArgumentException(Messages.get("error.write.tablet_column_count"));
    }
    if (variantColumnIndexes != null) {
      for (int column : variantColumnIndexes) {
        if (columnCategories.get(column) != ColumnCategory.FIELD) {
          throw new IllegalArgumentException(Messages.get("error.write.tablet_variant_field"));
        }
      }
    }
    this.columnCategories = columnCategories;
    tagColumnIndexes.clear();
    for (int i = 0; i < columnCategories.size(); i++) {
      if (columnCategories.get(i) == ColumnCategory.TAG) {
        tagColumnIndexes.add(i);
      }
    }
  }

  /** The number of rows to include in this {@link Tablet} */
  public int getRowSize() {
    return rowSize;
  }

  public void setRowSize(int rowSize) {
    this.rowSize = rowSize;
  }

  public long getTimestamp(int i) {
    return timestamps[i];
  }

  public long[] getTimestamps() {
    return timestamps;
  }

  public void setTimestamps(long[] timestamps) {
    this.timestamps = timestamps;
  }

  public Object[] getValues() {
    return values;
  }

  public void setValues(Object[] values) {
    this.values = values;
  }

  public BitMap[] getBitMaps() {
    return bitMaps;
  }

  public void setBitMaps(BitMap[] bitMaps) {
    this.bitMaps = bitMaps;
  }

  /**
   * A tree-interface.
   *
   * @return the insertTargetName as the deviceId
   */
  @TreeModel
  public String getDeviceId() {
    return insertTargetName;
  }

  /**
   * A tree-interface.
   *
   * @param deviceId set the deviceId as the insertTargetName
   */
  @TreeModel
  public void setDeviceId(String deviceId) {
    this.insertTargetName = deviceId;
  }

  @TableModel
  public String getTableName() {
    return insertTargetName == null ? null : insertTargetName.toLowerCase();
  }

  /**
   * A table-interface.
   *
   * @param tableName set the tableName as the insertTargetName
   */
  @TableModel
  public void setTableName(String tableName) {
    this.insertTargetName = tableName.toLowerCase();
  }

  public List<ColumnCategory> getColumnTypes() {
    return columnCategories;
  }

  public boolean isSorted() {
    for (int i = 1; i < rowSize; i++) {
      if (timestamps[i] < timestamps[i - 1]) {
        return false;
      }
    }
    return true;
  }

  /**
   * Append `another` to the tail of this tablet.
   *
   * @return true if append successfully, false if the tablets have inconsistent insertTarget of
   *     schemas.
   */
  public boolean append(Tablet another) {
    return append(another, 0);
  }

  /**
   * Append `another` to the tail of this tablet, with a preferred capacity after appending. To
   * avoid frequent memory copy, it is highly recommended to use this method instead of
   * `append(Tablet)` when multiple appending could be involved.
   *
   * @param preferredCapacity if the total size of the two tablets is below this value, this tablet
   *     will extend to the capacity.
   * @return true if append successfully, false if the tablets have inconsistent insertTarget of *
   *     schemas.
   */
  public boolean append(Tablet another, int preferredCapacity) {
    if (!Objects.equals(insertTargetName, another.insertTargetName)) {
      return false;
    }

    if (!Objects.equals(schemas, another.schemas)) {
      return false;
    }

    if (!Objects.equals(columnCategories, another.columnCategories)) {
      return false;
    }

    int prevCapacity = timestamps.length;
    appendTimestamps(another, preferredCapacity);
    appendValues(another, prevCapacity, preferredCapacity);
    appendBitMaps(another, prevCapacity, preferredCapacity);

    maxRowNumber = Math.max(preferredCapacity, Math.max(maxRowNumber, rowSize + another.rowSize));
    rowSize = rowSize + another.rowSize;
    return true;
  }

  private void appendTimestamps(Tablet another, int preferredCapacity) {
    int capacity = timestamps.length;
    int thisSize = rowSize;
    int thatSize = another.rowSize;
    int totalSize = Math.max(thisSize + thatSize, preferredCapacity);

    if (thisSize + thatSize <= capacity && capacity >= preferredCapacity) {
      System.arraycopy(another.timestamps, 0, timestamps, thisSize, thatSize);
    } else {
      timestamps = Arrays.copyOf(timestamps, totalSize);
      System.arraycopy(another.timestamps, 0, timestamps, thisSize, thatSize);
    }
  }

  private void appendValues(Tablet another, int prevCapacity, int preferredCapacity) {
    for (int i = 0; i < schemas.size(); i++) {
      appendValue(another, prevCapacity, i, schemas.get(i).getType(), preferredCapacity);
    }
  }

  private void appendValue(
      Tablet another,
      int prevCapacity,
      int columnIndex,
      TSDataType dataType,
      int preferredCapacity) {
    Object thisCol = values[columnIndex];
    Object anotherCol = another.values[columnIndex];

    int thisSize = rowSize;
    int thatSize = another.rowSize;
    int totalSize = Math.max(thisSize + thatSize, preferredCapacity);
    Type type = Type.fromTsDataType(dataType);

    if (thisSize + thatSize <= prevCapacity && prevCapacity >= preferredCapacity) {
      type.copyArrayRange(anotherCol, 0, thisCol, thisSize, thatSize);
    } else {
      Object newCol = createValueColumnOfDataType(dataType, totalSize);
      type.copyArrayRange(thisCol, 0, newCol, 0, thisSize);
      type.copyArrayRange(anotherCol, 0, newCol, thisSize, thatSize);
      values[columnIndex] = newCol;
    }
  }

  private void appendBitMaps(Tablet another, int prevCapacity, int preferredCapacity) {
    if (bitMaps == null && another.bitMaps == null) {
      return;
    }

    if (bitMaps == null) {
      appendBitMapsWhenThisNull(another, prevCapacity, preferredCapacity);
    } else if (another.bitMaps == null) {
      appendBitMapsWhenThatNull(another, prevCapacity, preferredCapacity);
    } else {
      appendBitMapsWhenNoNull(another, prevCapacity, preferredCapacity);
    }
  }

  private void appendBitMapsWhenThisNull(Tablet another, int prevCapacity, int preferredCapacity) {
    int thisSize = rowSize;
    int thatSize = another.rowSize;
    bitMaps = new BitMap[schemas.size()];
    int totalSize = Math.max(prevCapacity, Math.max(thisSize + thatSize, preferredCapacity));
    for (int i = 0; i < bitMaps.length; i++) {
      if (another.bitMaps[i] != null) {
        bitMaps[i] = new BitMap(totalSize);
        bitMaps[i].append(another.bitMaps[i], thisSize, thatSize);
      }
    }
  }

  private void appendBitMapsWhenThatNull(Tablet another, int prevCapacity, int preferredCapacity) {
    int thisSize = rowSize;
    int thatSize = another.rowSize;
    int totalSize = Math.max(prevCapacity, Math.max(thisSize + thatSize, preferredCapacity));
    for (BitMap bitMap : bitMaps) {
      if (bitMap != null) {
        bitMap.extend(totalSize);
        for (int j = 0; j < thatSize; j++) {
          bitMap.unmark(j + thisSize);
        }
      }
    }
  }

  private void appendBitMapsWhenNoNull(Tablet another, int prevCapacity, int preferredCapacity) {
    int thisSize = rowSize;
    int thatSize = another.rowSize;
    int totalSize = Math.max(prevCapacity, Math.max(thisSize + thatSize, preferredCapacity));

    for (int i = 0; i < bitMaps.length; i++) {
      if (bitMaps[i] == null && another.bitMaps[i] == null) {
        continue;
      }

      if (bitMaps[i] == null && another.bitMaps[i] != null) {
        bitMaps[i] = new BitMap(totalSize);
        bitMaps[i].append(another.bitMaps[i], thisSize, thatSize);
      } else if (bitMaps[i] != null && another.bitMaps[i] == null) {
        bitMaps[i].extend(totalSize);
        for (int j = 0; j < thatSize; j++) {
          bitMaps[i].unmark(j + thisSize);
        }
      } else if (bitMaps[i] != null && another.bitMaps[i] != null) {
        bitMaps[i].extend(totalSize);
        bitMaps[i].append(another.bitMaps[i], thisSize, thatSize);
      }
    }
  }

  @Override
  public long ramBytesUsed() {
    long totalSizeInBytes =
        TABLET_SIZE
            + RamUsageEstimator.sizeOf(insertTargetName)
            + RamUsageEstimator.sizeOf(timestamps)
            + RamUsageEstimator.sizeOf(variantColumnIndexes)
            + shallowSizeOfList(columnCategories)
            + RamUsageEstimator.sizeOf(bitMaps)
            + RamUsageEstimator.shallowSizeOfList(tagColumnIndexes)
            + RamUsageEstimator.sizeOfMap(measurementIndex);

    // values
    final List<IMeasurementSchema> timeSeries = schemas;

    if (timeSeries != null) {
      totalSizeInBytes += RamUsageEstimator.shallowSizeOfList(timeSeries);
      for (int column = 0; column < timeSeries.size(); column++) {
        final IMeasurementSchema measurementSchema = timeSeries.get(column);
        if (measurementSchema == null) {
          continue;
        }
        // Measurement schema size
        totalSizeInBytes += 75;

        final TSDataType tsDataType = measurementSchema.getType();
        if (tsDataType == null) {
          continue;
        }

        if (values == null || values.length <= column) {
          continue;
        }
        totalSizeInBytes += Type.fromTsDataType(tsDataType).estimateArraySize(values[column]);
      }
    }

    return totalSizeInBytes;
  }
}
