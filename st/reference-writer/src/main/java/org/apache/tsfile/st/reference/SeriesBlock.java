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
 * One series recorded into a fixed memory block in TsFile form. The reference model for the PLC
 * function block.
 *
 * <pre>
 * 0                headerEnd       valueStart              tailStart       blockSize
 * | header (fixed) | time area ... | value area ...         | tail reserve  |
 * </pre>
 *
 * Samples are encoded into the time and value areas as they arrive. {@link #prepare()} closes both
 * streams, fills in the size fields and writes the tail into the reserve; nothing recorded moves.
 * The message is then the three {@link #messageSegments() segments} {@code [0, timeEnd)}, {@code
 * [valueStart, valueEnd)} and {@code [tailStart, tailEnd)} sent back to back.
 *
 * <p>If the series has a maximum message size, the layout uses only that many bytes of the block,
 * so a prepared message never exceeds it.
 */
public final class SeriesBlock {

  /** Largest data space the {@code uvarint3} size fields allow. */
  public static final int MAX_DATA_SPACE = ByteWriter.UVARINT3_MAX - 9;

  private final byte[] block;
  private final SeriesDefinition def;
  private final DataType type;
  private final Layout layout;
  private final int headerEnd;
  private final int valueStart;
  private final int tailStart;

  private final Ts2Diff time;
  private final Ts2Diff ints;
  private final Gorilla floats;
  private final RleBoolean booleans;
  private final Statistics stats;

  private State state = State.RECORDING;
  private long lastTimestamp;
  private boolean full;
  private boolean done;
  private long rejectedCount;
  private long timeOrderCount;
  private Segment[] segments = new Segment[0];

  /**
   * Initialises the block: writes the header and reserves the size fields and the tail.
   *
   * @throws IllegalArgumentException if the block is too small for one sample, or its data space
   *     exceeds {@link #MAX_DATA_SPACE}
   */
  public SeriesBlock(byte[] block, SeriesDefinition def) {
    this.block = block;
    this.def = def.resolvedFor(block.length);
    this.type = this.def.dataType();
    this.layout = new Layout(this.def);
    int dataSpace = checkBlock(this.def, block.length);
    int timeArea = (int) ((long) dataSpace * def.timeAreaShare() / 100);
    int valueArea = dataSpace - timeArea;
    this.headerEnd = layout.writeHeader(block);
    this.valueStart = headerEnd + timeArea;
    this.tailStart = valueStart + valueArea;
    int blockSize = this.def.timeBlockSize();
    this.time = new Ts2Diff(block, headerEnd, valueStart, blockSize, false);
    this.ints =
        type.encoding() == DataType.Encoding.TS_2DIFF
            ? new Ts2Diff(block, valueStart, tailStart, blockSize, type == DataType.INT32)
            : null;
    this.floats =
        type.encoding() == DataType.Encoding.GORILLA
            ? new Gorilla(block, valueStart, tailStart, type == DataType.DOUBLE)
            : null;
    this.booleans = type == DataType.BOOLEAN ? new RleBoolean(block, valueStart, tailStart) : null;
    this.stats = new Statistics(type);
  }

  /**
   * Checks that a block of {@code blockLength} bytes is accepted for {@code resolved} (a definition
   * resolved for that length) and returns its data space. The constructor and {@link
   * Sizing#samplesFor} both use it, so they accept the same blocks.
   *
   * @throws IllegalArgumentException if the block is too small for one sample, or its data space
   *     exceeds {@link #MAX_DATA_SPACE}
   */
  static int checkBlock(SeriesDefinition resolved, int blockLength) {
    Layout layout = new Layout(resolved);
    int size = resolved.usableSize(blockLength);
    int headerSize = layout.headerSize();
    int tailReserve = layout.tailReserve();
    int dataSpace = size - headerSize - tailReserve;
    if (dataSpace > MAX_DATA_SPACE) {
      throw new IllegalArgumentException(
          "Data space of "
              + dataSpace
              + " bytes exceeds the limit of "
              + MAX_DATA_SPACE
              + " bytes; use a smaller block or a maximum message size");
    }
    int timeArea = (int) ((long) dataSpace * resolved.timeAreaShare() / 100);
    int valueArea = dataSpace - timeArea;
    DataType type = resolved.dataType();
    if (dataSpace <= 0 || timeArea < minTimeArea() || valueArea < minValueArea(type)) {
      throw new IllegalArgumentException(
          "Block of "
              + size
              + " bytes is too small for one sample: header "
              + headerSize
              + ", tail reserve "
              + tailReserve
              + ", needs at least "
              + minTimeArea()
              + " bytes time area and "
              + minValueArea(type)
              + " bytes value area");
    }
    return dataSpace;
  }

  static int minTimeArea() {
    return 24;
  }

  static int minValueArea(DataType type) {
    switch (type) {
      case BOOLEAN:
        return RleBoolean.STREAM_HEADER + 3;
      case INT32:
        return 16;
      case INT64:
        return 24;
      case FLOAT:
        return (32 + 44 + 8 + 7) / 8;
      case DOUBLE:
        return (64 + 78 + 8 + 7) / 8;
      default:
        throw new IllegalStateException("Unknown data type " + type);
    }
  }

  // ---------------------------------------------------------------- recording

  public AppendResult append(long timestamp, boolean v) {
    AppendResult check = check(timestamp, DataType.BOOLEAN, booleans != null && booleans.fits());
    if (check == AppendResult.OK) {
      time.append(timestamp);
      booleans.append(v);
      stats.update(timestamp, v);
      lastTimestamp = timestamp;
    }
    return check;
  }

  public AppendResult append(long timestamp, int v) {
    AppendResult check = check(timestamp, DataType.INT32, ints != null && ints.fits());
    if (check == AppendResult.OK) {
      time.append(timestamp);
      ints.append(v);
      stats.update(timestamp, v);
      lastTimestamp = timestamp;
    }
    return check;
  }

  public AppendResult append(long timestamp, long v) {
    AppendResult check = check(timestamp, DataType.INT64, ints != null && ints.fits());
    if (check == AppendResult.OK) {
      time.append(timestamp);
      ints.append(v);
      stats.update(timestamp, v);
      lastTimestamp = timestamp;
    }
    return check;
  }

  public AppendResult append(long timestamp, float v) {
    long bits = Float.floatToRawIntBits(v) & 0xFFFFFFFFL;
    AppendResult check = check(timestamp, DataType.FLOAT, floats != null && floats.fits(bits));
    if (check == AppendResult.OK) {
      time.append(timestamp);
      floats.appendFloat(v);
      stats.update(timestamp, v);
      lastTimestamp = timestamp;
    }
    return check;
  }

  public AppendResult append(long timestamp, double v) {
    long bits = Double.doubleToRawLongBits(v);
    AppendResult check = check(timestamp, DataType.DOUBLE, floats != null && floats.fits(bits));
    if (check == AppendResult.OK) {
      time.append(timestamp);
      floats.appendDouble(v);
      stats.update(timestamp, v);
      lastTimestamp = timestamp;
    }
    return check;
  }

  private AppendResult check(long timestamp, DataType valueType, boolean valueFits) {
    AppendResult result;
    if (state != State.RECORDING) {
      result = AppendResult.REJECTED_BUSY;
    } else if (valueType != type) {
      result = AppendResult.REJECTED_TYPE;
    } else if (stats.count() > 0 && timestamp <= lastTimestamp) {
      result = AppendResult.REJECTED_TIME_ORDER;
    } else if (!time.fits() || !valueFits) {
      full = true;
      result = AppendResult.REJECTED_FULL;
    } else {
      return AppendResult.OK;
    }
    rejectedCount++;
    if (result == AppendResult.REJECTED_TIME_ORDER) {
      timeOrderCount++;
    }
    return result;
  }

  // ---------------------------------------------------------------- flush

  /**
   * Closes the streams, writes the head with its sizes (ending where the time stream starts) and
   * the tail. Nothing recorded moves; the message is described by {@link #messageSegments()}.
   */
  public PrepareResult prepare() {
    if (state != State.RECORDING) {
      return PrepareResult.NOT_RECORDING;
    }
    if (stats.count() == 0) {
      return PrepareResult.NOTHING_RECORDED;
    }
    int timeEnd = time.finish();
    int valueEnd;
    if (ints != null) {
      valueEnd = ints.finish();
    } else if (floats != null) {
      valueEnd = floats.finish();
    } else {
      valueEnd = booleans.finish();
    }
    int timeLength = timeEnd - headerEnd;
    int valueLength = valueEnd - valueStart;
    int start = layout.writeHead(block, timeLength, valueLength);
    int metaOffset = timeEnd - start + valueLength;
    int tailEnd = layout.writeTail(block, tailStart, metaOffset, stats);
    segments =
        new Segment[] {
          new Segment(start, timeEnd - start),
          new Segment(valueStart, valueLength),
          new Segment(tailStart, tailEnd - tailStart)
        };
    state = State.PREPARED;
    return PrepareResult.READY;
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
    if (ints != null) {
      ints.reset();
    }
    if (floats != null) {
      floats.reset();
    }
    if (booleans != null) {
      booleans.reset();
    }
    stats.reset();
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

  public Status status() {
    int dataSpace = tailStart - headerEnd;
    int used = (time.used() - headerEnd) + (valueUsed() - valueStart);
    int fillLevel = (int) ((long) used * 100 / dataSpace);
    return new Status(state, done, fillLevel, full, rejectedCount, timeOrderCount, stats.count());
  }

  /** End of the used part of the value area. */
  int valueUsed() {
    if (ints != null) {
      return ints.used();
    }
    if (floats != null) {
      return floats.used();
    }
    return booleans.used();
  }

  public SeriesDefinition definition() {
    return def;
  }

  /** Bytes of the fixed header. */
  public int headerSize() {
    return headerEnd;
  }

  /** Bytes reserved for the tail. */
  public int tailReserve() {
    return layout.tailReserve();
  }

  /** Start of the value area in the block. */
  public int valueStart() {
    return valueStart;
  }

  /** Start of the tail reserve in the block. */
  public int tailStart() {
    return tailStart;
  }
}
