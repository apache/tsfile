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
import java.util.Random;

/** Test data: timestamps and values of one series. */
final class Samples {

  final DataType type;
  final List<Long> times = new ArrayList<>();
  final List<Object> values = new ArrayList<>();

  Samples(DataType type) {
    this.type = type;
  }

  Samples add(long t, Object v) {
    times.add(t);
    values.add(v);
    return this;
  }

  int size() {
    return times.size();
  }

  /** Converts a number to the series' Java value type. */
  static Object value(DataType type, double x) {
    switch (type) {
      case BOOLEAN:
        return ((long) x & 1) == 1;
      case INT32:
        return (int) x;
      case INT64:
        return (long) x;
      case FLOAT:
        return (float) x;
      case DOUBLE:
        return x;
      default:
        throw new IllegalArgumentException(type.toString());
    }
  }

  /** Appends all samples; fails if one is not accepted. */
  void appendTo(SeriesBlock block) {
    for (int i = 0; i < size(); i++) {
      AppendResult r = append(block, times.get(i), values.get(i));
      if (r != AppendResult.OK) {
        throw new AssertionError("Sample " + i + " not accepted: " + r + " " + block.status());
      }
    }
  }

  static AppendResult append(SeriesBlock block, long t, Object v) {
    if (v instanceof Boolean) {
      return block.append(t, (boolean) (Boolean) v);
    } else if (v instanceof Integer) {
      return block.append(t, (int) (Integer) v);
    } else if (v instanceof Long) {
      return block.append(t, (long) (Long) v);
    } else if (v instanceof Float) {
      return block.append(t, (float) (Float) v);
    } else {
      return block.append(t, (double) (Double) v);
    }
  }

  // ------------------------------------------------------------------ patterns

  static Samples single(DataType type) {
    return new Samples(type).add(1_700_000_000_000L, value(type, 42.5));
  }

  static Samples regular(DataType type, int n) {
    Samples s = new Samples(type);
    for (int i = 0; i < n; i++) {
      s.add(1_700_000_000_000L + i * 1000L, value(type, 20 + Math.sin(i / 10.0) * 5 + i));
    }
    return s;
  }

  static Samples irregular(DataType type, int n, long seed) {
    Random r = new Random(seed);
    Samples s = new Samples(type);
    long t = 1_600_000_000_000L;
    for (int i = 0; i < n; i++) {
      t += 1 + r.nextInt(5_000) + (r.nextInt(50) == 0 ? (long) r.nextInt(Integer.MAX_VALUE) : 0);
      s.add(t, value(type, i % 7));
    }
    return s;
  }

  static Samples constant(DataType type, int n) {
    Samples s = new Samples(type);
    for (int i = 0; i < n; i++) {
      s.add(1000L + i * 100L, value(type, 1));
    }
    return s;
  }

  static Samples noisy(DataType type, int n, long seed) {
    Random r = new Random(seed);
    Samples s = new Samples(type);
    for (int i = 0; i < n; i++) {
      Object v;
      switch (type) {
        case BOOLEAN:
          v = r.nextBoolean();
          break;
        case INT32:
          v = r.nextInt();
          break;
        case INT64:
          v = r.nextLong();
          break;
        case FLOAT:
          v = Float.intBitsToFloat(r.nextInt() & 0x7f7fffff | (r.nextBoolean() ? 0x80000000 : 0));
          break;
        default:
          v = r.nextDouble() * 1e6 - 5e5;
      }
      s.add(5_000L + i * 7L + r.nextInt(3), v);
    }
    return s;
  }

  /** n samples whose time deltas alternate between huge positive jumps (64-bit width). */
  static Samples extremeTimesRepeated(DataType type, int n) {
    Samples s = new Samples(type);
    long t = Long.MIN_VALUE;
    long step = n > 1 ? (Long.MAX_VALUE / n) * 2 : 1;
    for (int i = 0; i < n; i++) {
      s.add(t, value(type, i * 1.0e6 + 0.123));
      t += (i % 2 == 0) ? 1 : step - 1;
    }
    return s;
  }

  /** Timestamps near the int64 limits and before 1970, with full 64-bit deltas. */
  static Samples extremeTimes(DataType type) {
    return new Samples(type)
        .add(Long.MIN_VALUE, value(type, 1))
        .add(Long.MIN_VALUE + 1, value(type, 2))
        .add(-86_400_000L, value(type, 3))
        .add(0L, value(type, 4))
        .add(Long.MAX_VALUE - 1, value(type, 5))
        .add(Long.MAX_VALUE, value(type, 6));
  }
}
