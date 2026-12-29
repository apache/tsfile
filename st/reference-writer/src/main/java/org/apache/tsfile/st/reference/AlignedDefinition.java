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
package org.apache.tsfile.st.reference;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * One aligned device, fixed at initialisation: the device path and up to {@link #MAX_COLUMNS}
 * measurements (columns) that share one time column.
 *
 * <p>Device path and measurement names follow the rules of {@link SeriesDefinition}. Columns are
 * numbered 1..n in definition order; the file stores the value chunks in this order, while its
 * metadata lists them by name ({@link #nameOrder()}).
 *
 * <p>The data space of a block is shared by the time area and the value areas in proportion to
 * their weights. The default weights (time 12; BOOLEAN 4, INT32 12, INT64 18, FLOAT 8, DOUBLE 8)
 * give one column the same split as the single-series default time-area shares.
 */
public final class AlignedDefinition {

  public static final int MAX_COLUMNS = 16;

  public static final int MAX_WEIGHT = 255;

  public static final int DEFAULT_TIME_WEIGHT = 12;

  /** One measurement of the device. */
  public static final class Column {

    private final String name;
    private final DataType dataType;
    private final int weight;

    /** Column with the default weight of its data type. */
    public Column(String name, DataType dataType) {
      this(name, dataType, 0);
    }

    /**
     * @param weight share of the data space relative to the other areas, 1-255, or 0 for the data
     *     type's default
     */
    public Column(String name, DataType dataType, int weight) {
      if (name == null || dataType == null) {
        throw new IllegalArgumentException("Column name and data type are required");
      }
      if (weight < 0 || weight > MAX_WEIGHT) {
        throw new IllegalArgumentException(
            "Column weight must be 1.." + MAX_WEIGHT + " (or 0 for the default): " + weight);
      }
      this.name = name;
      this.dataType = dataType;
      this.weight = weight == 0 ? defaultWeight(dataType) : weight;
    }

    public String name() {
      return name;
    }

    public DataType dataType() {
      return dataType;
    }

    /** Effective weight (the data type's default if 0 was given). */
    public int weight() {
      return weight;
    }
  }

  private final String devicePath;
  private final List<Column> columns;
  private final int timeBlockSize;
  private final int timeWeight;
  private final int maxRows;
  private final int maxMessageSize;

  private final byte[][] deviceSegments;
  private final byte[][] names;
  private final int[] nameOrder;

  /** Automatic time block size and row limit, default weights, no message size limit. */
  public AlignedDefinition(String devicePath, List<Column> columns) {
    this(devicePath, columns, SeriesDefinition.AUTO_TIME_BLOCK_SIZE, 0, 0, 0);
  }

  /**
   * @param timeBlockSize TS_2DIFF block size of the time and integer value streams, 1-128, or 0 to
   *     choose it per stream from its area (see {@link AlignedSizing.Areas#blockSize})
   * @param timeWeight weight of the time area, 1-255, or 0 for the default (12)
   * @param maxRows most rows in one message, or 0 to derive it from the block size
   * @param maxMessageSize largest allowed message in bytes, or 0 for no limit
   */
  public AlignedDefinition(
      String devicePath,
      List<Column> columns,
      int timeBlockSize,
      int timeWeight,
      int maxRows,
      int maxMessageSize) {
    if (devicePath == null || columns == null) {
      throw new IllegalArgumentException("Device path and columns are required");
    }
    if (columns.isEmpty() || columns.size() > MAX_COLUMNS) {
      throw new IllegalArgumentException(
          "An aligned device needs 1.." + MAX_COLUMNS + " columns: " + columns.size());
    }
    if (timeBlockSize < 0 || timeBlockSize > SeriesDefinition.MAX_TIME_BLOCK_SIZE) {
      throw new IllegalArgumentException(
          "Time block size must be 1.."
              + SeriesDefinition.MAX_TIME_BLOCK_SIZE
              + " (or 0 for automatic): "
              + timeBlockSize);
    }
    if (timeWeight < 0 || timeWeight > MAX_WEIGHT) {
      throw new IllegalArgumentException(
          "Time weight must be 1.." + MAX_WEIGHT + " (or 0 for the default): " + timeWeight);
    }
    if (maxRows < 0) {
      throw new IllegalArgumentException("Maximum rows must not be negative");
    }
    if (maxMessageSize < 0) {
      throw new IllegalArgumentException("Maximum message size must not be negative");
    }
    this.devicePath = devicePath;
    this.columns = Collections.unmodifiableList(new ArrayList<>(columns));
    this.timeBlockSize = timeBlockSize;
    this.timeWeight = timeWeight == 0 ? DEFAULT_TIME_WEIGHT : timeWeight;
    this.maxRows = maxRows;
    this.maxMessageSize = maxMessageSize;
    this.deviceSegments = SeriesDefinition.splitDevicePath(devicePath);
    this.names = new byte[columns.size()][];
    for (int i = 0; i < names.length; i++) {
      Column c = columns.get(i);
      if (c == null) {
        throw new IllegalArgumentException("Column " + (i + 1) + " is missing");
      }
      SeriesDefinition.checkIdentifier("Measurement", c.name());
      names[i] = SeriesDefinition.checkName("Measurement", c.name());
      for (int j = 0; j < i; j++) {
        if (Arrays.equals(names[i], names[j])) {
          throw new IllegalArgumentException("Duplicate measurement '" + c.name() + "'");
        }
      }
    }
    this.nameOrder = sortedByName(names);
  }

  /** Column numbers (1-based) sorted by the unsigned byte order of their UTF-8 names. */
  private static int[] sortedByName(byte[][] names) {
    int[] order = new int[names.length];
    for (int i = 0; i < order.length; i++) {
      order[i] = i + 1;
    }
    // insertion sort, as on the PLC
    for (int i = 1; i < order.length; i++) {
      int c = order[i];
      int j = i - 1;
      while (j >= 0 && Arrays.compareUnsigned(names[order[j] - 1], names[c - 1]) > 0) {
        order[j + 1] = order[j];
        j--;
      }
      order[j + 1] = c;
    }
    return order;
  }

  /** Default weight of a data type's value area (the time area's default is 12). */
  public static int defaultWeight(DataType type) {
    switch (type) {
      case BOOLEAN:
        return 4;
      case INT32:
        return 12;
      case INT64:
        return 18;
      case FLOAT:
      case DOUBLE:
        return 8;
      default:
        throw new IllegalStateException("Unknown data type " + type);
    }
  }

  public String devicePath() {
    return devicePath;
  }

  public List<Column> columns() {
    return columns;
  }

  public int columnCount() {
    return columns.size();
  }

  /** Column {@code number}, 1-based. */
  public Column column(int number) {
    return columns.get(number - 1);
  }

  /** Effective weight of column {@code number} (1-based). */
  public int weight(int number) {
    return column(number).weight();
  }

  /** Effective weight of the time area. */
  public int timeWeight() {
    return timeWeight;
  }

  /** TS_2DIFF block size as set, 0 = automatic. */
  public int timeBlockSize() {
    return timeBlockSize;
  }

  /** Row limit as set, 0 = automatic. */
  public int maxRows() {
    return maxRows;
  }

  /** Largest allowed message in bytes, 0 = no limit. */
  public int maxMessageSize() {
    return maxMessageSize;
  }

  /** Bytes of a block the device uses: the block length, or the maximum message size if smaller. */
  public int usableSize(int blockLength) {
    return maxMessageSize > 0 ? Math.min(blockLength, maxMessageSize) : blockLength;
  }

  /** Column numbers (1-based) in the order the file metadata lists them: by name, byte order. */
  public int[] nameOrder() {
    return nameOrder.clone();
  }

  /** Serialised device id segments (UTF-8); segment 0 is the table name. */
  byte[][] deviceSegments() {
    byte[][] copy = new byte[deviceSegments.length][];
    for (int i = 0; i < copy.length; i++) {
      copy[i] = Arrays.copyOf(deviceSegments[i], deviceSegments[i].length);
    }
    return copy;
  }

  /** UTF-8 name of column {@code number} (1-based). */
  byte[] nameBytes(int number) {
    return Arrays.copyOf(names[number - 1], names[number - 1].length);
  }
}
