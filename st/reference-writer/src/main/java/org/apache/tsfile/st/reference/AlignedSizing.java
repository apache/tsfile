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

/**
 * Memory layout of an aligned block: fixed parts, the row limit that sizes the null bitmaps, and
 * the split of the remaining data space between the time area and the value areas by weight.
 *
 * <pre>
 * | file start + time chunk header | time area | head 1 | bitmap 1 | values 1 | ... | head n | bitmap n | values n | file end reserve |
 * </pre>
 */
public final class AlignedSizing {

  /**
   * Time chunk header: marker, empty name, data size (3), type/compression/encoding, page sizes.
   */
  static final int TIME_CHUNK_HEADER = 1 + 1 + 3 + 3 + 3 + 3;

  /** Bytes of a time column entry in the file end (row count with the reserved 4 bytes). */
  static final int TIME_ENTRY = 1 + 1 + 1 + 1 + (Layout.MAX_COUNT_UVARINT_BYTES + 16) + 8;

  private AlignedSizing() {}

  /** Bytes of the serialised device id: segment count + length bytes + names. */
  static int deviceIdSize(AlignedDefinition def) {
    byte[][] segments = def.deviceSegments();
    int size = ByteWriter.uvarintSize(segments.length);
    for (byte[] segment : segments) {
      size += 1 + segment.length;
    }
    return size;
  }

  /** Magic, version, chunk group marker, device id and the time chunk header. */
  public static int fileStartSize(AlignedDefinition def) {
    return Layout.MAGIC.length + 1 + 1 + deviceIdSize(def) + TIME_CHUNK_HEADER;
  }

  /**
   * Value chunk header up to the row count of column {@code column} (1-based): marker, name, data
   * size, type/compression/encoding, page sizes, row count.
   */
  public static int columnHeadSize(AlignedDefinition def, int column) {
    return emptyColumnHeadSize(def, column) + 3 + 3 + 4;
  }

  /** Value chunk header of a column without values: marker, name, data size, type/encoding. */
  static int emptyColumnHeadSize(AlignedDefinition def, int column) {
    return 1 + 1 + def.nameBytes(column).length + 3 + 3;
  }

  /** Bytes of the file end entry of column {@code column} for a statistics count of n bytes. */
  static int columnEntrySize(AlignedDefinition def, int column, int countBytes) {
    DataType t = def.column(column).dataType();
    return 1
        + 1
        + def.nameBytes(column).length
        + 1
        + 1
        + countBytes
        + 16
        + t.statisticsValueBytes()
        + 8;
  }

  /** Space reserved for the file end: its size with the largest statistics counts. */
  public static int tailReserve(AlignedDefinition def) {
    int size = 1 + TIME_ENTRY;
    for (int c = 1; c <= def.columnCount(); c++) {
      size += columnEntrySize(def, c, Layout.MAX_COUNT_UVARINT_BYTES);
    }
    byte[][] segments = def.deviceSegments();
    size += 1 + 1 + 8 + 8 + 1; // measurement index node
    size += 1 + 1 + segments[0].length + 1 + deviceIdSize(def) + 8 + 8 + 1; // table/device index
    size += 1 + 8 + 4 + Layout.MAGIC.length;
    return size;
  }

  /** Bytes of a null bitmap for {@code rows} rows. */
  public static int bitmapBytes(int rows) {
    return (int) ((rows + 7L) / 8);
  }

  /**
   * Automatic row limit for {@code space} bytes (the usable block without the fixed parts) and
   * {@code columns} columns: assumes a quarter byte per row for the time column and half a byte per
   * value, plus one bit per column for the bitmaps. Of the rules evaluated (time and value bytes
   * per row 0.25-2), this one has the best worst-case ratio to the best row limit over 2, 4 and 8
   * columns, blocks of 2-64 KB and slowly changing as well as noisy values.
   */
  public static int autoMaxRows(int space, int columns) {
    if (space <= 0) {
      return 0;
    }
    return (int) (8L * space / (2 + 5L * columns));
  }

  /**
   * Splits {@code dataSpace} by weight: element 0 is the time area, element i the value area of
   * column i. Each share is rounded down; the last value area gets the remainder.
   */
  public static int[] split(int dataSpace, int timeWeight, int[] weights) {
    long total = timeWeight;
    for (int w : weights) {
      total += w;
    }
    int[] areas = new int[weights.length + 1];
    areas[0] = (int) ((long) dataSpace * timeWeight / total);
    int rest = dataSpace - areas[0];
    for (int i = 0; i < weights.length - 1; i++) {
      areas[i + 1] = (int) ((long) dataSpace * weights[i] / total);
      rest -= areas[i + 1];
    }
    areas[weights.length] = rest;
    return areas;
  }

  /**
   * The block layout for {@code def} in a block of {@code blockLength} bytes.
   *
   * @throws IllegalArgumentException if the block (or the row limit) leaves no room for one row
   */
  public static Areas areas(AlignedDefinition def, int blockLength) {
    int n = def.columnCount();
    int usable = def.usableSize(blockLength);
    int fileStart = fileStartSize(def);
    int tailReserve = tailReserve(def);
    int fixed = fileStart + tailReserve;
    for (int c = 1; c <= n; c++) {
      fixed += columnHeadSize(def, c);
    }
    int space = usable - fixed;
    int maxRows = def.maxRows() > 0 ? def.maxRows() : autoMaxRows(space, n);
    long dataSpaceL = space - (long) n * bitmapBytes(maxRows);
    if (dataSpaceL > SeriesBlock.MAX_DATA_SPACE) {
      throw new IllegalArgumentException(
          "Data space of "
              + dataSpaceL
              + " bytes exceeds the limit of "
              + SeriesBlock.MAX_DATA_SPACE
              + " bytes; use a smaller block or a maximum message size");
    }
    if (dataSpaceL <= 0) {
      // the bitmaps alone exceed the space: refused before narrowing to int (a large negative
      // value would wrap to a positive one)
      throw new IllegalArgumentException(
          (def.maxRows() > 0
                  ? "Row limit of " + def.maxRows() + " leaves"
                  : "Block of " + usable + " bytes leaves")
              + " no room for one row: fixed parts "
              + fixed
              + " bytes, data space "
              + dataSpaceL
              + " bytes");
    }
    int dataSpace = (int) dataSpaceL;
    int[] weights = new int[n];
    for (int c = 1; c <= n; c++) {
      weights[c - 1] = def.weight(c);
    }
    int[] split = dataSpace > 0 ? split(dataSpace, def.timeWeight(), weights) : new int[n + 1];
    boolean fits = maxRows > 0 && dataSpace > 0 && split[0] >= SeriesBlock.minTimeArea();
    for (int c = 1; c <= n && fits; c++) {
      fits = split[c] >= SeriesBlock.minValueArea(def.column(c).dataType());
    }
    if (!fits) {
      throw new IllegalArgumentException(
          (def.maxRows() > 0
                  ? "Row limit of " + def.maxRows() + " leaves"
                  : "Block of " + usable + " bytes leaves")
              + " no room for one row: fixed parts "
              + fixed
              + " bytes, data space "
              + dataSpace
              + " bytes");
    }
    int set = def.timeBlockSize();
    int[] blockSize = new int[n + 1];
    blockSize[0] = set > 0 ? set : blockSizeFor(split[0], 8);
    for (int c = 1; c <= n; c++) {
      DataType type = def.column(c).dataType();
      if (type.encoding() == DataType.Encoding.TS_2DIFF) {
        blockSize[c] = set > 0 ? set : blockSizeFor(split[c], type == DataType.INT32 ? 4 : 8);
      }
    }
    return new Areas(def, fileStart, split, maxRows, usable - tailReserve, blockSize);
  }

  /**
   * Automatic TS_2DIFF block size of a stream: the largest of 128, 64, 32, 16 and 8 whose open
   * block ({@code blockSize} raw values of {@code rawBytes} each) needs at most half of the
   * stream's area; 8 for smaller areas.
   */
  static int blockSizeFor(int areaBytes, int rawBytes) {
    int size = 128;
    while (size > 8 && 2L * size * rawBytes > areaBytes) {
      size >>>= 1;
    }
    return size;
  }

  /** Positions of all areas in the block (columns 1-based). */
  public static final class Areas {

    private final int headerEnd;
    private final int timeLimit;
    private final int[] headStart;
    private final int[] bitmapStart;
    private final int[] valueStart;
    private final int[] valueLimit;
    private final int tailStart;
    private final int maxRows;
    private final int[] blockSize;

    private Areas(
        AlignedDefinition def,
        int headerEnd,
        int[] split,
        int maxRows,
        int tailStart,
        int[] blockSize) {
      int n = def.columnCount();
      this.headerEnd = headerEnd;
      this.timeLimit = headerEnd + split[0];
      this.headStart = new int[n + 1];
      this.bitmapStart = new int[n + 1];
      this.valueStart = new int[n + 1];
      this.valueLimit = new int[n + 1];
      int pos = timeLimit;
      for (int c = 1; c <= n; c++) {
        headStart[c] = pos;
        bitmapStart[c] = pos + columnHeadSize(def, c);
        valueStart[c] = bitmapStart[c] + bitmapBytes(maxRows);
        valueLimit[c] = valueStart[c] + split[c];
        pos = valueLimit[c];
      }
      if (pos != tailStart) {
        throw new IllegalStateException("Layout does not add up: " + pos + " != " + tailStart);
      }
      this.tailStart = tailStart;
      this.maxRows = maxRows;
      this.blockSize = blockSize;
    }

    public int headerEnd() {
      return headerEnd;
    }

    public int timeLimit() {
      return timeLimit;
    }

    public int headStart(int column) {
      return headStart[column];
    }

    public int bitmapStart(int column) {
      return bitmapStart[column];
    }

    public int valueStart(int column) {
      return valueStart[column];
    }

    public int valueLimit(int column) {
      return valueLimit[column];
    }

    public int tailStart() {
      return tailStart;
    }

    public int maxRows() {
      return maxRows;
    }

    /** TS_2DIFF block size of the time stream. */
    public int timeBlockSize() {
      return blockSize[0];
    }

    /** TS_2DIFF block size of column {@code column}'s values; 0 if it is not TS_2DIFF-encoded. */
    public int blockSize(int column) {
      return blockSize[column];
    }
  }
}
