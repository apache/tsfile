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
import java.util.List;
import java.util.Locale;

/**
 * The Structured Text aligned writer's behaviour on top of {@link AlignedBlock}: numeric results
 * instead of enums and exceptions, the PLC's check order and status fields (as {@link StModel} for
 * the single-series writer).
 */
final class StAlignedModel {

  static final int OK = StModel.OK;
  static final int BAD_COLUMN_COUNT = 0x8109;
  static final int DUPLICATE_MEASUREMENT = 0x810A;
  static final int BAD_MAX_ROWS = 0x810B;
  static final int REJECTED_EMPTY_ROW = 0x8205;
  static final int BAD_COLUMN = 0x8206;

  /** An aligned definition as the PLC passes it (codes, 0 = default). */
  static final class Definition {
    final String devicePath;
    final List<String> names = new ArrayList<>();
    final List<Integer> types = new ArrayList<>();
    final List<Integer> weights = new ArrayList<>();
    int timeWeight;
    int timeBlockSize;
    int maxRows;
    int maxMessageSize;

    Definition(String devicePath) {
      this.devicePath = devicePath;
    }

    Definition column(String name, int type, int weight) {
      names.add(name);
      types.add(type);
      weights.add(weight);
      return this;
    }

    Definition column(String name, DataType type) {
      return column(name, type.code(), 0);
    }

    int columnCount() {
      return names.size();
    }

    AlignedDefinition java() {
      List<AlignedDefinition.Column> cols = new ArrayList<>();
      for (int i = 0; i < names.size(); i++) {
        cols.add(
            new AlignedDefinition.Column(
                names.get(i), StModel.dataType(types.get(i)), weights.get(i)));
      }
      return new AlignedDefinition(
          devicePath, cols, timeBlockSize, timeWeight, maxRows, maxMessageSize);
    }
  }

  private byte[] block;
  private AlignedBlock aligned;
  private boolean error;
  private int errorId;

  /** As TSF_AlignedInit: refused while locked (first check, nothing changes), else starts over. */
  int init(Definition d, int blockLength) {
    if (aligned != null && aligned.status().state() == State.LOCKED) {
      return StModel.LOCKED_INIT;
    }
    int code = validate(d, blockLength);
    if (code == OK) {
      block = new byte[blockLength];
      aligned = new AlignedBlock(block, d.java());
      error = false;
      errorId = OK;
    } else {
      block = null;
      aligned = null;
      error = true;
      errorId = code;
    }
    return code;
  }

  /** Same checks and order as TSF_AlignedInit. */
  static int validate(Definition d, int blockLength) {
    int n = d.columnCount();
    if (n == 0 || n > AlignedDefinition.MAX_COLUMNS) {
      return BAD_COLUMN_COUNT;
    }
    if (d.timeBlockSize < 0 || d.timeBlockSize > SeriesDefinition.MAX_TIME_BLOCK_SIZE) {
      return StModel.BAD_TIME_BLOCK_SIZE;
    }
    if (d.maxRows < 0) {
      return BAD_MAX_ROWS;
    }
    if (d.maxMessageSize < 0) {
      return StModel.BAD_MAX_MESSAGE_SIZE;
    }
    try {
      SeriesDefinition.splitDevicePath(d.devicePath);
    } catch (IllegalArgumentException e) {
      return StModel.BAD_DEVICE_PATH;
    }
    for (int c = 0; c < n; c++) {
      if (d.types.get(c) < 0 || d.types.get(c) > 4) {
        return StModel.BAD_DATA_TYPE;
      }
      try {
        SeriesDefinition.checkIdentifier("Measurement", d.names.get(c));
        SeriesDefinition.checkName("Measurement", d.names.get(c));
      } catch (IllegalArgumentException e) {
        return StModel.BAD_MEASUREMENT;
      }
      for (int j = 0; j < c; j++) {
        if (d.names.get(j).equals(d.names.get(c))) {
          return DUPLICATE_MEASUREMENT;
        }
      }
    }
    try {
      AlignedSizing.areas(d.java(), blockLength);
    } catch (IllegalArgumentException e) {
      if (e.getMessage().startsWith("Data space")) {
        return StModel.BLOCK_TOO_LARGE;
      }
      return d.maxRows > 0 ? BAD_MAX_ROWS : StModel.BLOCK_TOO_SMALL;
    }
    return OK;
  }

  private int common(boolean otherBlock) {
    if (aligned == null) {
      return fail(StModel.NOT_INITIALISED);
    }
    if (otherBlock) {
      return fail(StModel.BLOCK_CHANGED);
    }
    return OK;
  }

  private int fail(int code) {
    error = true;
    errorId = code;
    return code;
  }

  /** TSF_AlignedSetBits: stages a value given as raw bits for the function of {@code vtype}. */
  int set(int column, int vtype, long bits, boolean otherBlock) {
    int check = common(otherBlock);
    if (check != OK) {
      return check;
    }
    SetResult r;
    switch (vtype) {
      case 0:
        r = aligned.set(column, bits != 0);
        break;
      case 1:
        r = aligned.set(column, (int) bits);
        break;
      case 2:
        r = aligned.set(column, bits);
        break;
      case 3:
        r = aligned.set(column, Float.intBitsToFloat((int) bits));
        break;
      default:
        r = aligned.set(column, Double.longBitsToDouble(bits));
    }
    switch (r) {
      case OK:
        return OK;
      case REJECTED_BUSY:
        return StModel.REJECTED_BUSY;
      case REJECTED_COLUMN:
        return BAD_COLUMN;
      default:
        return StModel.REJECTED_TYPE;
    }
  }

  int appendRow(long time, boolean otherBlock) {
    int check = common(otherBlock);
    if (check != OK) {
      if (aligned != null) {
        aligned.clearRow(); // TSF_AlignedAppendRow clears the staged row on every refusal
      }
      return check;
    }
    switch (aligned.appendRow(time)) {
      case OK:
        return OK;
      case REJECTED_BUSY:
        return StModel.REJECTED_BUSY;
      case REJECTED_FULL:
        return StModel.REJECTED_FULL;
      case REJECTED_TIME_ORDER:
        return StModel.REJECTED_TIME_ORDER;
      case REJECTED_EMPTY_ROW:
        return REJECTED_EMPTY_ROW;
      default:
        throw new IllegalStateException();
    }
  }

  int prepare(boolean otherBlock) {
    int check = common(otherBlock);
    if (check != OK) {
      return check;
    }
    switch (aligned.prepare()) {
      case READY:
        error = false;
        errorId = OK;
        return OK;
      case NOTHING_RECORDED:
        return StModel.NOTHING_RECORDED;
      default:
        return StModel.NOT_RECORDING;
    }
  }

  int lock() {
    int check = common(false);
    if (check != OK) {
      return check;
    }
    if (aligned.status().state() != State.PREPARED) {
      return fail(StModel.NOT_PREPARED);
    }
    aligned.lock();
    return OK;
  }

  int unlock() {
    int check = common(false);
    if (check != OK) {
      return check;
    }
    if (aligned.status().state() != State.LOCKED) {
      return fail(StModel.NOT_LOCKED);
    }
    aligned.unlock();
    return OK;
  }

  int release() {
    int check = common(false);
    if (check != OK) {
      return check;
    }
    if (aligned.status().state() != State.LOCKED) {
      return fail(StModel.NOT_LOCKED);
    }
    aligned.release();
    error = false;
    errorId = OK;
    return OK;
  }

  // ---------------------------------------------------------------- status

  int state() {
    return aligned == null ? StModel.UNINITIALISED : aligned.status().state().ordinal() + 1;
  }

  boolean busy() {
    return aligned != null && aligned.status().busy();
  }

  boolean done() {
    return aligned != null && aligned.status().done();
  }

  boolean error() {
    return error;
  }

  int errorId() {
    return errorId;
  }

  boolean full() {
    return aligned != null && aligned.status().full();
  }

  long rejectedCount() {
    return aligned == null ? 0 : aligned.status().rejectedCount();
  }

  long timeOrderCount() {
    return aligned == null ? 0 : aligned.status().timeOrderCount();
  }

  int rowCount() {
    return aligned == null ? 0 : aligned.status().sampleCount();
  }

  boolean hasMessage() {
    int s = state();
    return s == State.PREPARED.ordinal() + 1 || s == State.LOCKED.ordinal() + 1;
  }

  int msgLength() {
    return hasMessage() ? aligned.messageLength() : 0;
  }

  int segCount() {
    return hasMessage() ? aligned.messageSegments().length : 0;
  }

  byte[] message() {
    return hasMessage() ? TestFiles.message(block, aligned) : new byte[0];
  }

  long crc() {
    byte[] m = message();
    return m.length == 0 ? 0 : StModel.crc(m, 0, m.length);
  }

  AlignedDefinition definition() {
    return aligned == null ? null : aligned.definition();
  }

  static String[] names(String prefix, int n) {
    String[] out = new String[n];
    for (int i = 0; i < n; i++) {
      out[i] = String.format(Locale.ROOT, "%s%02d", prefix, i + 1);
    }
    return Arrays.copyOf(out, n);
  }
}
