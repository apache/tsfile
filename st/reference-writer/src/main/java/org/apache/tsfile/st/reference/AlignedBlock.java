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
import java.util.List;

/**
 * One aligned device recorded into a fixed memory block in TsFile form: a time column shared by up
 * to {@link AlignedDefinition#MAX_COLUMNS} columns. The reference model for the PLC functions.
 *
 * <pre>
 * | file start + time chunk header | time area | head 1 + bitmap 1 | values 1 | ... | file end reserve |
 * </pre>
 *
 * A row is staged with {@link #set} (one call per present value) and recorded with {@link
 * #appendRow}; columns not set in a row are missing (null) at that timestamp. A row is stored whole
 * or not at all. {@link #prepare()} closes the streams, fills in the size fields and row counts and
 * writes the file end into the reserve; nothing recorded moves. The message is then the {@link
 * #messageSegments() segments} sent back to back: the file start with the time stream, per column
 * its head with the bitmap and its values, and the file end.
 */
public final class AlignedBlock {

  private final byte[] block;
  private final AlignedDefinition def;
  private final AlignedSizing.Areas areas;
  private final AlignedLayout layout;
  private final int n;

  private final Ts2Diff time;
  private final Ts2Diff[] ints;
  private final Gorilla[] floats;
  private final RleBoolean[] booleans;
  private final Statistics[] stats;

  private final boolean[] staged;
  private final long[] stagedValue;

  private State state = State.RECORDING;
  private int rows;
  private long firstTime;
  private long lastTimestamp;
  private boolean full;
  private boolean done;
  private long rejectedCount;
  private long timeOrderCount;
  private Segment[] segments = new Segment[0];

  /**
   * Initialises the block: writes the file start and the column heads and reserves the file end.
   *
   * @throws IllegalArgumentException if the block (or the row limit) leaves no room for one row, or
   *     the data space exceeds {@link SeriesBlock#MAX_DATA_SPACE}
   */
  public AlignedBlock(byte[] block, AlignedDefinition def) {
    this.block = block;
    this.def = def;
    this.n = def.columnCount();
    this.areas = AlignedSizing.areas(def, block.length);
    this.layout = new AlignedLayout(def, areas);
    if (layout.writeFileStart(block) != areas.headerEnd()) {
      throw new IllegalStateException("File start size mismatch");
    }
    this.time =
        new Ts2Diff(block, areas.headerEnd(), areas.timeLimit(), areas.timeBlockSize(), false);
    this.ints = new Ts2Diff[n + 1];
    this.floats = new Gorilla[n + 1];
    this.booleans = new RleBoolean[n + 1];
    this.stats = new Statistics[n + 1];
    for (int c = 1; c <= n; c++) {
      if (layout.writeHead(block, c) != areas.bitmapStart(c)) {
        throw new IllegalStateException("Column head size mismatch");
      }
      DataType type = def.column(c).dataType();
      int start = areas.valueStart(c);
      int limit = areas.valueLimit(c);
      switch (type.encoding()) {
        case TS_2DIFF:
          ints[c] = new Ts2Diff(block, start, limit, areas.blockSize(c), type == DataType.INT32);
          break;
        case GORILLA:
          floats[c] = new Gorilla(block, start, limit, type == DataType.DOUBLE);
          break;
        default:
          booleans[c] = new RleBoolean(block, start, limit);
      }
      stats[c] = new Statistics(type);
    }
    this.staged = new boolean[n + 1];
    this.stagedValue = new long[n + 1];
  }

  // ---------------------------------------------------------------- recording

  public SetResult set(int column, boolean v) {
    return stage(column, DataType.BOOLEAN, v ? 1 : 0);
  }

  public SetResult set(int column, int v) {
    return stage(column, DataType.INT32, v);
  }

  public SetResult set(int column, long v) {
    return stage(column, DataType.INT64, v);
  }

  /** Stages a FLOAT; its bits are kept exactly (NaN payloads included). */
  public SetResult set(int column, float v) {
    return stage(column, DataType.FLOAT, Float.floatToRawIntBits(v) & 0xFFFFFFFFL);
  }

  /** Stages a DOUBLE; its bits are kept exactly (NaN payloads included). */
  public SetResult set(int column, double v) {
    return stage(column, DataType.DOUBLE, Double.doubleToRawLongBits(v));
  }

  private SetResult stage(int column, DataType type, long value) {
    if (state != State.RECORDING) {
      return SetResult.REJECTED_BUSY;
    }
    if (column < 1 || column > n) {
      return SetResult.REJECTED_COLUMN;
    }
    if (def.column(column).dataType() != type) {
      return SetResult.REJECTED_TYPE;
    }
    staged[column] = true;
    stagedValue[column] = value;
    return SetResult.OK;
  }

  /** Records the staged row at {@code timestamp}, or rejects it whole; clears the staged row. */
  public AppendResult appendRow(long timestamp) {
    AppendResult result = checkRow(timestamp);
    if (result == AppendResult.OK) {
      storeRow(timestamp);
    } else {
      rejectedCount++;
      if (result == AppendResult.REJECTED_TIME_ORDER) {
        timeOrderCount++;
      }
    }
    clearRow();
    return result;
  }

  /**
   * Discards the staged row. Package-private: the PLC writer also clears it when an append is
   * refused before the row is checked (a changed block), which this class has no counterpart for.
   */
  void clearRow() {
    for (int c = 1; c <= n; c++) {
      staged[c] = false;
    }
  }

  private AppendResult checkRow(long timestamp) {
    if (state != State.RECORDING) {
      return AppendResult.REJECTED_BUSY;
    }
    boolean any = false;
    for (int c = 1; c <= n; c++) {
      any |= staged[c];
    }
    if (!any) {
      return AppendResult.REJECTED_EMPTY_ROW;
    }
    if (rows > 0 && timestamp <= lastTimestamp) {
      return AppendResult.REJECTED_TIME_ORDER;
    }
    boolean fits = rows < areas.maxRows() && time.fits();
    for (int c = 1; c <= n && fits; c++) {
      if (staged[c]) {
        fits = valueFits(c);
      }
    }
    if (!fits) {
      full = true;
      return AppendResult.REJECTED_FULL;
    }
    return AppendResult.OK;
  }

  private boolean valueFits(int c) {
    if (ints[c] != null) {
      return ints[c].fits();
    }
    if (floats[c] != null) {
      return floats[c].fits(stagedValue[c]);
    }
    return booleans[c].fits();
  }

  private void storeRow(long timestamp) {
    time.append(timestamp);
    int bit = rows & 7;
    for (int c = 1; c <= n; c++) {
      int pos = areas.bitmapStart(c) + (rows >>> 3);
      if (bit == 0) {
        block[pos] = (byte) (staged[c] ? 0x80 : 0);
      } else if (staged[c]) {
        block[pos] |= (byte) (0x80 >>> bit);
      }
      if (staged[c]) {
        appendValue(c, timestamp, stagedValue[c]);
      }
    }
    if (rows == 0) {
      firstTime = timestamp;
    }
    lastTimestamp = timestamp;
    rows++;
  }

  private void appendValue(int c, long t, long value) {
    switch (def.column(c).dataType()) {
      case BOOLEAN:
        booleans[c].append(value != 0);
        stats[c].update(t, value != 0);
        break;
      case INT32:
        ints[c].append(value);
        stats[c].update(t, (int) value);
        break;
      case INT64:
        ints[c].append(value);
        stats[c].update(t, value);
        break;
      case FLOAT:
        floats[c].append(value);
        stats[c].update(t, Float.intBitsToFloat((int) value));
        break;
      default:
        floats[c].append(value);
        stats[c].update(t, Double.longBitsToDouble(value));
    }
  }

  // ---------------------------------------------------------------- flush

  /**
   * Closes the streams, writes the heads with their sizes and row counts and the file end. Nothing
   * recorded moves; the message is described by {@link #messageSegments()}.
   */
  public PrepareResult prepare() {
    if (state != State.RECORDING) {
      return PrepareResult.NOT_RECORDING;
    }
    if (rows == 0) {
      return PrepareResult.NOTHING_RECORDED;
    }
    List<Segment> list = new ArrayList<>();
    int timeEnd = time.finish();
    int start = layout.writeTimeHead(block, timeEnd - areas.headerEnd());
    list.add(new Segment(start, timeEnd - start));
    long logical = timeEnd - start;
    long[] chunkOffsets = new long[n + 1];
    for (int c = 1; c <= n; c++) {
      chunkOffsets[c] = logical;
      int valueLength = stats[c].count() == 0 ? 0 : finishValues(c) - areas.valueStart(c);
      Segment head = layout.writeColumnHead(block, c, rows, valueLength);
      list.add(head);
      logical += head.length();
      if (valueLength > 0) {
        list.add(new Segment(areas.valueStart(c), valueLength));
        logical += valueLength;
      }
    }
    int tailEnd =
        layout.writeTail(
            block, areas.tailStart(), logical, rows, firstTime, lastTimestamp, stats, chunkOffsets);
    list.add(new Segment(areas.tailStart(), tailEnd - areas.tailStart()));
    segments = list.toArray(new Segment[0]);
    state = State.PREPARED;
    return PrepareResult.READY;
  }

  private int finishValues(int c) {
    if (ints[c] != null) {
      return ints[c].finish();
    }
    if (floats[c] != null) {
      return floats[c].finish();
    }
    return booleans[c].finish();
  }

  /** The application starts using the file (sending, copying, storing it): Prepared to Locked. */
  public void lock() {
    requireState(State.PREPARED, "lock");
    done = false;
    state = State.LOCKED;
  }

  /**
   * The application could not use the file (for example, delivery failed): back to Prepared with
   * the same bytes and segments, ready for another attempt. The application keeps its own error.
   */
  public void unlock() {
    requireState(State.LOCKED, "unlock");
    state = State.PREPARED;
  }

  /** The application is done with the file: the block is reset and records again. */
  public void release() {
    requireState(State.LOCKED, "release");
    time.reset();
    for (int c = 1; c <= n; c++) {
      if (ints[c] != null) {
        ints[c].reset();
      }
      if (floats[c] != null) {
        floats[c].reset();
      }
      if (booleans[c] != null) {
        booleans[c].reset();
      }
      stats[c].reset();
      staged[c] = false;
    }
    rows = 0;
    segments = new Segment[0];
    full = false;
    done = true;
    state = State.RECORDING;
  }

  private void requireState(State expected, String operation) {
    if (state != expected) {
      throw new IllegalStateException(operation + " requires state " + expected + ", is " + state);
    }
  }

  // ---------------------------------------------------------------- outputs

  /** The message segments, valid in Prepared and Locked (empty otherwise). */
  public Segment[] messageSegments() {
    return segments.clone();
  }

  /** Sum of the segment lengths. */
  public int messageLength() {
    int length = 0;
    for (Segment s : segments) {
      length += s.length();
    }
    return length;
  }

  /**
   * Status; the sample count is the number of rows, the fill level the largest used share of any
   * area (time, values, or the row limit).
   */
  public Status status() {
    int fill = percent(time.used() - areas.headerEnd(), areas.timeLimit() - areas.headerEnd());
    fill = Math.max(fill, percent(rows, areas.maxRows()));
    for (int c = 1; c <= n; c++) {
      fill =
          Math.max(
              fill,
              percent(
                  valueUsed(c) - areas.valueStart(c), areas.valueLimit(c) - areas.valueStart(c)));
    }
    return new Status(state, done, fill, full, rejectedCount, timeOrderCount, rows);
  }

  private static int percent(long used, long size) {
    return (int) (used * 100 / size);
  }

  /** End of the used part of column {@code c}'s value area. */
  int valueUsed(int c) {
    if (ints[c] != null) {
      return ints[c].used();
    }
    if (floats[c] != null) {
      return floats[c].used();
    }
    return booleans[c].used();
  }

  /** End of the used part of the time area. */
  int timeUsed() {
    return time.used();
  }

  public AlignedDefinition definition() {
    return def;
  }

  /** Positions of all areas in the block. */
  public AlignedSizing.Areas areas() {
    return areas;
  }
}
