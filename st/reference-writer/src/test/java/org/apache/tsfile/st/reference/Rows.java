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

/** Test data: rows of an aligned device; a null value is a missing value. */
final class Rows {

  final String device;
  final List<AlignedDefinition.Column> columns;
  final List<Long> times = new ArrayList<>();
  final List<Object[]> values = new ArrayList<>();

  Rows(String device, List<AlignedDefinition.Column> columns) {
    this.device = device;
    this.columns = columns;
  }

  Rows add(long t, Object... v) {
    if (v.length != columns.size()) {
      throw new IllegalArgumentException("Row needs " + columns.size() + " values: " + v.length);
    }
    times.add(t);
    values.add(v.clone());
    return this;
  }

  int size() {
    return times.size();
  }

  int columnCount() {
    return columns.size();
  }

  String name(int column) {
    return columns.get(column - 1).name();
  }

  DataType type(int column) {
    return columns.get(column - 1).dataType();
  }

  /** Value of column {@code column} (1-based) in row {@code row}, null if missing. */
  Object value(int row, int column) {
    return values.get(row)[column - 1];
  }

  /** The present values of one column, as single-series samples. */
  Samples column(int column) {
    Samples s = new Samples(type(column));
    for (int r = 0; r < size(); r++) {
      Object v = value(r, column);
      if (v != null) {
        s.add(times.get(r), v);
      }
    }
    return s;
  }

  AlignedDefinition definition() {
    return new AlignedDefinition(device, columns);
  }

  /** Appends all rows; fails if one is not accepted. */
  void appendTo(AlignedBlock block) {
    for (int r = 0; r < size(); r++) {
      AppendResult result = appendRow(block, times.get(r), values.get(r));
      if (result != AppendResult.OK) {
        throw new AssertionError("Row " + r + " not accepted: " + result + " " + block.status());
      }
    }
  }

  /** Stages the present values and records the row. */
  static AppendResult appendRow(AlignedBlock block, long t, Object[] row) {
    for (int c = 1; c <= row.length; c++) {
      if (row[c - 1] != null) {
        SetResult s = set(block, c, row[c - 1]);
        if (s != SetResult.OK) {
          throw new AssertionError("Column " + c + " not set: " + s);
        }
      }
    }
    return block.appendRow(t);
  }

  static SetResult set(AlignedBlock block, int column, Object v) {
    if (v instanceof Boolean) {
      return block.set(column, (boolean) (Boolean) v);
    } else if (v instanceof Integer) {
      return block.set(column, (int) (Integer) v);
    } else if (v instanceof Long) {
      return block.set(column, (long) (Long) v);
    } else if (v instanceof Float) {
      return block.set(column, (float) (Float) v);
    } else if (v instanceof Double) {
      return block.set(column, (double) (Double) v);
    }
    throw new IllegalArgumentException("Unsupported value " + v);
  }

  @Override
  public String toString() {
    StringBuilder sb = new StringBuilder(device).append(' ').append(size()).append(" rows");
    for (int r = 0; r < Math.min(size(), 5); r++) {
      sb.append("\n  ").append(times.get(r)).append(' ').append(Arrays.toString(values.get(r)));
    }
    return sb.toString();
  }
}
