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

import java.util.zip.CRC32;

/**
 * The Structured Text writer's behaviour on top of the Java reference writer: numeric results
 * instead of enums and exceptions, and the PLC status fields. The expected results of the PLC test
 * programs are produced with this class.
 */
final class StModel {

  static final int OK = 0;
  static final int BLOCK_TOO_SMALL = 0x8101;
  static final int BLOCK_TOO_LARGE = 0x8102;
  static final int BAD_DEVICE_PATH = 0x8103;
  static final int BAD_MEASUREMENT = 0x8104;
  static final int BAD_DATA_TYPE = 0x8105;
  static final int BAD_TIME_BLOCK_SIZE = 0x8106;
  static final int BAD_TIME_AREA_SHARE = 0x8107;
  static final int BAD_MAX_MESSAGE_SIZE = 0x8108;
  static final int REJECTED_BUSY = 0x8201;
  static final int REJECTED_FULL = 0x8202;
  static final int REJECTED_TIME_ORDER = 0x8203;
  static final int REJECTED_TYPE = 0x8204;
  static final int NOTHING_TO_SEND = 0x8301;
  static final int NOT_RECORDING = 0x8302;
  static final int NOT_PREPARED = 0x8401;
  static final int NOT_SENDING = 0x8402;
  static final int SEND_FAILED = 0x8403;
  static final int BLOCK_CHANGED = 0x8F01;
  static final int NOT_INITIALISED = 0x8F02;

  /** PLC state codes (State field). */
  static final int UNINITIALISED = 0;

  /** A series definition as the PLC passes it (data type as code, 0 = default sizes). */
  static final class Definition {
    final String devicePath;
    final String measurement;
    final int dataType;
    final int timeBlockSize;
    final int timeAreaShare;
    final int maxMessageSize;

    Definition(
        String devicePath,
        String measurement,
        int dataType,
        int timeBlockSize,
        int timeAreaShare,
        int maxMessageSize) {
      this.devicePath = devicePath;
      this.measurement = measurement;
      this.dataType = dataType;
      this.timeBlockSize = timeBlockSize;
      this.timeAreaShare = timeAreaShare;
      this.maxMessageSize = maxMessageSize;
    }

    Definition(String devicePath, String measurement, DataType type) {
      this(devicePath, measurement, type.code(), 0, 0, 0);
    }
  }

  private byte[] block;
  private SeriesBlock series;
  private DataType type;

  // status that the Java model does not have in this form
  private boolean error;
  private int errorId;
  private long transportError;

  /** The writer's block (the PLC passes its own block on every call). */
  byte[] block() {
    return block;
  }

  int init(Definition d, int blockLength) {
    int code = validate(d, blockLength);
    if (code == OK) {
      block = new byte[blockLength];
      series = new SeriesBlock(block, javaDefinition(d));
      type = series.definition().dataType();
      error = false;
      errorId = OK;
      transportError = 0;
    } else {
      // a refused init leaves the writer uninitialised
      block = null;
      series = null;
      type = null;
      error = true;
      errorId = code;
      transportError = 0;
    }
    return code;
  }

  /** Same checks and order as TSF_Init. */
  static int validate(Definition d, int blockLength) {
    if (d.dataType < 0 || d.dataType > 4) {
      return BAD_DATA_TYPE;
    }
    if (d.timeBlockSize < 0 || d.timeBlockSize > SeriesDefinition.MAX_TIME_BLOCK_SIZE) {
      return BAD_TIME_BLOCK_SIZE;
    }
    if (d.timeAreaShare < 0 || d.timeAreaShare > 99) {
      return BAD_TIME_AREA_SHARE;
    }
    if (d.maxMessageSize < 0) {
      return BAD_MAX_MESSAGE_SIZE;
    }
    try {
      SeriesDefinition.splitDevicePath(d.devicePath);
    } catch (IllegalArgumentException e) {
      return BAD_DEVICE_PATH;
    }
    SeriesDefinition def;
    try {
      def = javaDefinition(d);
    } catch (IllegalArgumentException e) {
      return BAD_MEASUREMENT;
    }
    Layout layout = new Layout(def);
    int size = d.maxMessageSize > 0 ? Math.min(blockLength, d.maxMessageSize) : blockLength;
    int dataSpace = size - layout.headerSize() - layout.tailReserve();
    if (dataSpace > SeriesBlock.MAX_DATA_SPACE) {
      return BLOCK_TOO_LARGE;
    }
    try {
      new SeriesBlock(new byte[blockLength], def);
    } catch (IllegalArgumentException e) {
      return BLOCK_TOO_SMALL;
    }
    return OK;
  }

  static SeriesDefinition javaDefinition(Definition d) {
    return new SeriesDefinition(
        d.devicePath,
        d.measurement,
        dataType(d.dataType),
        d.timeBlockSize,
        d.timeAreaShare,
        d.maxMessageSize);
  }

  static DataType dataType(int code) {
    for (DataType t : DataType.values()) {
      if (t.code() == code) {
        return t;
      }
    }
    throw new IllegalArgumentException("data type code " + code);
  }

  /** Appends with the append function of {@code vtype}; {@code bits} is the raw value. */
  int append(int vtype, long time, long bits, boolean otherBlock) {
    int check = common(otherBlock);
    if (check != OK) {
      return check;
    }
    AppendResult r;
    switch (vtype) {
      case 0:
        r = series.append(time, bits != 0);
        break;
      case 1:
        r = series.append(time, (int) bits);
        break;
      case 2:
        r = series.append(time, bits);
        break;
      case 3:
        r = series.append(time, Float.intBitsToFloat((int) bits));
        break;
      case 4:
        r = series.append(time, Double.longBitsToDouble(bits));
        break;
      default:
        throw new IllegalArgumentException("vtype " + vtype);
    }
    switch (r) {
      case OK:
        return OK;
      case REJECTED_BUSY:
        return REJECTED_BUSY;
      case REJECTED_FULL:
        return REJECTED_FULL;
      case REJECTED_TIME_ORDER:
        return REJECTED_TIME_ORDER;
      case REJECTED_TYPE:
        return REJECTED_TYPE;
      default:
        throw new IllegalStateException(r.toString());
    }
  }

  /** Appends a sample given as Java value (recording cases). */
  int append(long time, Object value) {
    return append(type.code(), time, bits(value), false);
  }

  static long bits(Object value) {
    if (value instanceof Boolean) {
      return (Boolean) value ? 1 : 0;
    } else if (value instanceof Integer) {
      return (Integer) value;
    } else if (value instanceof Long) {
      return (Long) value;
    } else if (value instanceof Float) {
      return Float.floatToRawIntBits((Float) value) & 0xFFFFFFFFL;
    } else {
      return Double.doubleToRawLongBits((Double) value);
    }
  }

  int prepare(boolean otherBlock) {
    int check = common(otherBlock);
    if (check != OK) {
      return check;
    }
    switch (series.prepare()) {
      case READY:
        error = false;
        errorId = OK;
        transportError = 0;
        return OK;
      case NOTHING_TO_SEND:
        return NOTHING_TO_SEND;
      default:
        return NOT_RECORDING;
    }
  }

  int sendStarted() {
    int check = common(false);
    if (check != OK) {
      return check;
    }
    if (series.status().state() != State.PREPARED) {
      return fail(NOT_PREPARED);
    }
    series.sendStarted();
    return OK;
  }

  int sendFailed(long transportCode) {
    int check = common(false);
    if (check != OK) {
      return check;
    }
    if (series.status().state() != State.SENDING) {
      return fail(NOT_SENDING);
    }
    series.sendFailed("transport error " + transportCode);
    error = true;
    errorId = SEND_FAILED;
    transportError = transportCode;
    return OK;
  }

  int sendConfirmed() {
    int check = common(false);
    if (check != OK) {
      return check;
    }
    if (series.status().state() != State.SENDING) {
      return fail(NOT_SENDING);
    }
    series.sendConfirmed();
    error = false;
    errorId = OK;
    transportError = 0;
    return OK;
  }

  private int common(boolean otherBlock) {
    if (series == null) {
      return fail(NOT_INITIALISED);
    }
    if (otherBlock) {
      return fail(BLOCK_CHANGED);
    }
    return OK;
  }

  private int fail(int code) {
    error = true;
    errorId = code;
    return code;
  }

  // ---------------------------------------------------------------- status

  int state() {
    if (series == null) {
      return UNINITIALISED;
    }
    return series.status().state().ordinal() + 1;
  }

  boolean busy() {
    return series != null && series.status().busy();
  }

  boolean done() {
    return series != null && series.status().done();
  }

  boolean error() {
    return error;
  }

  int errorId() {
    return errorId;
  }

  long transportError() {
    return transportError;
  }

  boolean full() {
    return series != null && series.status().full();
  }

  long rejectedCount() {
    return series == null ? 0 : series.status().rejectedCount();
  }

  int sampleCount() {
    return series == null ? 0 : series.status().sampleCount();
  }

  int fillLevel() {
    return series == null ? 0 : series.status().fillLevel();
  }

  boolean hasMessage() {
    int s = state();
    return s == State.PREPARED.ordinal() + 1 || s == State.SENDING.ordinal() + 1;
  }

  int msgLength() {
    return hasMessage() ? series.messageLength() : 0;
  }

  /** The message (segments concatenated), or an empty array without a message. */
  byte[] message() {
    return hasMessage() ? TestFiles.message(block, series) : new byte[0];
  }

  long crc() {
    return hasMessage() ? crc(message(), 0, msgLength()) : 0;
  }

  static long crc(byte[] bytes, int from, int to) {
    CRC32 c = new CRC32();
    c.update(bytes, from, to - from);
    return c.getValue();
  }
}
