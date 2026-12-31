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
import java.util.Locale;

/**
 * The test cases of the PLC test programs. The recording patterns must stay identical to {@code
 * st/codesys/test/TSF_TestPatterns.st} and its SCL port.
 */
final class StPatterns {

  static final long T0 = 1_765_000_000_000L;
  static final String DEVICE = "root.plc.t1";
  static final int BLOCK = 4096;
  static final int BLOCK_16K = 16384;
  static final int FIXED_COUNT = 1000;

  /** Safety limit for "until full" cases. */
  static final int MAX_ATTEMPTS = 2_000_000;

  private StPatterns() {}

  // ---------------------------------------------------------------- random numbers

  /** xorshift32, unsigned; identical on the PLC. */
  static final class Rng {
    private int x;

    Rng(int seed) {
      if (seed == 0) {
        throw new IllegalArgumentException("seed must not be 0");
      }
      x = seed;
    }

    long next() {
      x ^= x << 13;
      x ^= x >>> 17;
      x ^= x << 5;
      return Integer.toUnsignedLong(x);
    }
  }

  // ---------------------------------------------------------------- recording cases

  enum Pattern {
    SINGLE(1, 1),
    REGULAR(2, FIXED_COUNT),
    IRREGULAR(3, FIXED_COUNT),
    CONSTANT(4, FIXED_COUNT),
    NOISY(5, 0),
    FILL(6, 0);

    final int code;

    /** Number of samples; 0 = until full. */
    final int count;

    Pattern(int code, int count) {
      this.code = code;
      this.count = count;
    }
  }

  static final class RecordingCase {
    final String name;
    final Pattern pattern;
    final DataType type;
    final int blockSize;
    final int seed;
    final boolean codesysOnly;

    RecordingCase(
        String name, Pattern pattern, DataType type, int blockSize, int seed, boolean codesysOnly) {
      this.name = name;
      this.pattern = pattern;
      this.type = type;
      this.blockSize = blockSize;
      this.seed = seed;
      this.codesysOnly = codesysOnly;
    }

    StModel.Definition definition() {
      return new StModel.Definition(DEVICE, name, type);
    }
  }

  static String lower(DataType t) {
    return t.name().toLowerCase(Locale.ROOT);
  }

  static List<RecordingCase> recordingCases() {
    List<RecordingCase> cases = new ArrayList<>();
    int seed = 0x2545F491;
    for (Pattern p : Pattern.values()) {
      for (DataType t : DataType.values()) {
        String name = p.name().toLowerCase(Locale.ROOT) + "_" + lower(t);
        cases.add(new RecordingCase(name, p, t, BLOCK, seed, false));
        seed += 0x01000193;
      }
    }
    cases.add(
        new RecordingCase("fill_16k_double", Pattern.FILL, DataType.DOUBLE, BLOCK_16K, seed, true));
    seed += 0x01000193;
    cases.add(
        new RecordingCase(
            "fill_16k_boolean", Pattern.FILL, DataType.BOOLEAN, BLOCK_16K, seed, true));
    return cases;
  }

  /** base + step · m. */
  static Object stepValue(DataType t, long m) {
    switch (t) {
      case BOOLEAN:
        return (m % 2) == 1;
      case INT32:
        return (int) (20 + m);
      case INT64:
        return 20 + m;
      case FLOAT:
        return (float) (20 + 0.125 * m);
      default:
        return 20 + 0.125 * m;
    }
  }

  static Object noisyValue(DataType t, Rng r) {
    switch (t) {
      case BOOLEAN:
        return (r.next() % 2) == 1;
      case INT32:
        return (int) (r.next() % 2001 - 1000);
      case INT64:
        long high = r.next() % 2001 - 1000;
        return (high << 32) + r.next();
      case FLOAT:
        return (float) ((r.next() % 16001 - 8000) * 0.125);
      default:
        return (r.next() % 16001 - 8000) * 0.125;
    }
  }

  /** Records the case into the model; the samples accepted are returned. */
  static Samples record(RecordingCase c, StModel w) {
    Rng r = new Rng(c.seed);
    Samples accepted = new Samples(c.type);
    long t = T0;
    int count = c.pattern.count;
    for (int k = 0; k < (count == 0 ? MAX_ATTEMPTS : count); k++) {
      switch (c.pattern) {
        case IRREGULAR:
          t = k == 0 ? T0 : t + 1000 + r.next() % 500;
          break;
        case SINGLE:
          t = T0;
          break;
        default:
          t = T0 + 1000L * k;
      }
      Object v;
      switch (c.pattern) {
        case SINGLE:
        case CONSTANT:
          v = stepValue(c.type, 0);
          break;
        case NOISY:
          v = noisyValue(c.type, r);
          break;
        default:
          v = stepValue(c.type, k / 60);
      }
      int result = w.append(t, v);
      if (result == StModel.OK) {
        accepted.add(t, v);
      } else if (result == StModel.REJECTED_FULL && count == 0) {
        return accepted;
      }
    }
    if (count == 0) {
      throw new IllegalStateException(c.name + " did not fill the block");
    }
    return accepted;
  }

  // ---------------------------------------------------------------- step cases

  static final int INIT = 1;
  static final int APPEND = 2;
  static final int PREPARE = 3;
  static final int LOCK = 4;
  static final int UNLOCK = 5;
  static final int RELEASE = 6;

  static final class Step {
    final int op;
    final int vtype;
    final long time;
    final long bits;
    final long arg;

    // expected, filled in by the generator
    int result;
    int state;
    boolean busy;
    boolean done;
    boolean error;
    int errorId;
    boolean full;
    long rejectedCount;
    long timeOrderCount;
    int sampleCount;
    int msgLength;
    long crc;

    Step(int op, int vtype, long time, long bits, long arg) {
      this.op = op;
      this.vtype = vtype;
      this.time = time;
      this.bits = bits;
      this.arg = arg;
    }
  }

  static final class StepCase {
    final String name;
    final StModel.Definition def;
    final int blockSize;
    final List<Step> steps = new ArrayList<>();

    /** Golden cases: the expected message after PREPARE. */
    byte[] golden;

    StepCase(String name, StModel.Definition def, int blockSize) {
      this.name = name;
      this.def = def;
      this.blockSize = blockSize;
    }

    StepCase init() {
      steps.add(new Step(INIT, 0, 0, 0, 0));
      return this;
    }

    StepCase append(int vtype, long time, long bits) {
      steps.add(new Step(APPEND, vtype, time, bits, 0));
      return this;
    }

    StepCase append(DataType t, long time, Object v) {
      return append(t.code(), time, StModel.bits(v));
    }

    StepCase op(int op) {
      steps.add(new Step(op, 0, 0, 0, 0));
      return this;
    }

    StepCase op(int op, long arg) {
      steps.add(new Step(op, 0, 0, 0, arg));
      return this;
    }
  }

  static List<StepCase> stepCases() {
    List<StepCase> cases = new ArrayList<>();
    for (DataType t : DataType.values()) {
      StepCase c =
          new StepCase(
              "golden_" + lower(t),
              new StModel.Definition(GoldenFileTest.DEVICE, GoldenFileTest.MEASUREMENT, t),
              BLOCK);
      c.init();
      Samples s = GoldenFileTest.goldenSamples(t);
      for (int i = 0; i < s.size(); i++) {
        c.append(t, s.times.get(i), s.values.get(i));
      }
      c.op(PREPARE);
      c.golden = GoldenFileTest.goldenMessage(t);
      cases.add(c);
    }

    long[] extremeTimes = {
      Long.MIN_VALUE, Long.MIN_VALUE + 1, -1L, 0L, Long.MAX_VALUE - 1, Long.MAX_VALUE
    };
    for (DataType t : new DataType[] {DataType.DOUBLE, DataType.INT64}) {
      StepCase c =
          new StepCase("extreme_times_" + lower(t), def("extreme_times_" + lower(t), t), BLOCK);
      c.init();
      for (int k = 0; k < extremeTimes.length; k++) {
        c.append(
            t, extremeTimes[k], t == DataType.DOUBLE ? (Object) (20.0 + k) : (Object) (20L + k));
      }
      cases.add(c.op(PREPARE));
    }

    StepCase i32 =
        new StepCase("int_extremes_int32", def("int_extremes_int32", DataType.INT32), BLOCK);
    i32.init();
    int[] ints = {
      Integer.MIN_VALUE,
      Integer.MAX_VALUE,
      Integer.MIN_VALUE,
      0,
      Integer.MAX_VALUE,
      -1,
      Integer.MIN_VALUE + 1,
      Integer.MAX_VALUE - 1
    };
    for (int k = 0; k < ints.length; k++) {
      i32.append(DataType.INT32, T0 + k, ints[k]);
    }
    cases.add(i32.op(PREPARE));

    StepCase i64 =
        new StepCase("int_extremes_int64", def("int_extremes_int64", DataType.INT64), BLOCK);
    i64.init();
    long[] longs = {
      Long.MIN_VALUE,
      Long.MAX_VALUE,
      Long.MIN_VALUE,
      0L,
      Long.MAX_VALUE,
      -1L,
      Long.MIN_VALUE + 1,
      Long.MAX_VALUE - 1
    };
    for (int k = 0; k < longs.length; k++) {
      i64.append(DataType.INT64, T0 + k, longs[k]);
    }
    cases.add(i64.op(PREPARE));

    long[] floatBits = {
      Float.floatToRawIntBits(1.5f),
      0x7FC00000L,
      0x7F800000L,
      0xFF800000L,
      0x80000000L,
      0L,
      1L,
      0x007FFFFFL,
      0x7FC00001L,
      Float.floatToRawIntBits(1.5f),
      0x7FC00000L,
      0x7FC00000L
    };
    StepCase sf =
        new StepCase("special_floats_float", def("special_floats_float", DataType.FLOAT), BLOCK);
    sf.init();
    for (int k = 0; k < floatBits.length; k++) {
      sf.append(DataType.FLOAT.code(), T0 + k, floatBits[k] & 0xFFFFFFFFL);
    }
    cases.add(sf.op(PREPARE));

    long[] doubleBits = {
      Double.doubleToRawLongBits(1.5),
      0x7FF8000000000000L,
      0x7FF0000000000000L,
      0xFFF0000000000000L,
      0x8000000000000000L,
      0L,
      1L,
      0x000FFFFFFFFFFFFFL,
      0x7FF8000000000001L,
      Double.doubleToRawLongBits(1.5),
      0x7FF8000000000000L,
      0x7FF8000000000000L
    };
    StepCase sd =
        new StepCase("special_floats_double", def("special_floats_double", DataType.DOUBLE), BLOCK);
    sd.init();
    for (int k = 0; k < doubleBits.length; k++) {
      sd.append(DataType.DOUBLE.code(), T0 + k, doubleBits[k]);
    }
    cases.add(sd.op(PREPARE));

    // negative zero only: the sum keeps its sign, as in the standard writer
    StepCase zf =
        new StepCase("negative_zero_float", def("negative_zero_float", DataType.FLOAT), BLOCK);
    zf.init();
    zf.append(DataType.FLOAT.code(), T0, 0x80000000L)
        .append(DataType.FLOAT.code(), T0 + 1, 0x80000000L);
    cases.add(zf.op(PREPARE));
    StepCase zd =
        new StepCase("negative_zero_double", def("negative_zero_double", DataType.DOUBLE), BLOCK);
    zd.init();
    zd.append(DataType.DOUBLE.code(), T0, 0x8000000000000000L);
    cases.add(zd.op(PREPARE));

    // a NaN with a payload first: min, max, first, last and sum are written as the canonical NaN
    StepCase nf = new StepCase("nan_first_float", def("nan_first_float", DataType.FLOAT), BLOCK);
    nf.init();
    nf.append(DataType.FLOAT.code(), T0, 0xFFC00123L)
        .append(DataType.FLOAT.code(), T0 + 1, Float.floatToRawIntBits(2.5f) & 0xFFFFFFFFL);
    cases.add(nf.op(PREPARE));
    StepCase nd = new StepCase("nan_first_double", def("nan_first_double", DataType.DOUBLE), BLOCK);
    nd.init();
    nd.append(DataType.DOUBLE.code(), T0, 0x7FF0000000000001L)
        .append(DataType.DOUBLE.code(), T0 + 1, Double.doubleToRawLongBits(2.5));
    cases.add(nd.op(PREPARE));

    // lifecycle (LifecycleTest, with deterministic values)
    StepCase l1 = lifecycle("life_record_release_record");
    regular(l1, 20, T0);
    l1.op(PREPARE).op(LOCK).op(RELEASE);
    regular(l1, 10, T0 + 100_000);
    cases.add(l1.op(PREPARE).op(LOCK).op(RELEASE));

    StepCase l2 = lifecycle("life_busy");
    regular(l2, 10, T0);
    l2.op(PREPARE);
    l2.append(DataType.DOUBLE, T0 + 50_000, 1.0);
    l2.op(LOCK);
    l2.append(DataType.DOUBLE, T0 + 50_001, 1.0);
    cases.add(l2.op(PREPARE).op(RELEASE));

    StepCase l3 = lifecycle("life_unlock");
    regular(l3, 10, T0);
    l3.op(PREPARE).op(LOCK).op(UNLOCK).op(RELEASE);
    cases.add(l3.op(LOCK).op(RELEASE));

    StepCase l4 = lifecycle("life_rejections");
    l4.op(PREPARE).op(LOCK).op(RELEASE);
    l4.append(DataType.DOUBLE, 100, 1.0);
    l4.append(DataType.DOUBLE, 100, 2.0);
    l4.append(DataType.DOUBLE, 99, 2.0);
    l4.append(DataType.INT32, 101, 2);
    l4.append(DataType.BOOLEAN, 102, true);
    l4.steps.add(new Step(APPEND, DataType.DOUBLE.code(), 103, StModel.bits(3.0), 1));
    l4.steps.add(new Step(PREPARE, 0, 0, 0, 1));
    cases.add(l4.op(PREPARE).op(UNLOCK));

    // init refusals and checks
    cases.add(initCase("init_bad_type", new StModel.Definition(DEVICE, "x", 5, 0, 0, 0), BLOCK));
    cases.add(
        initCase("init_bad_block_size", new StModel.Definition(DEVICE, "x", 4, 129, 0, 0), BLOCK));
    cases.add(initCase("init_bad_share", new StModel.Definition(DEVICE, "x", 4, 0, 100, 0), BLOCK));
    cases.add(
        initCase("init_bad_max_message", new StModel.Definition(DEVICE, "x", 4, 0, 0, -1), BLOCK));
    cases.add(
        initCase(
            "init_bad_path_levels", new StModel.Definition("root.plc", "x", 4, 0, 0, 0), BLOCK));
    cases.add(
        initCase(
            "init_bad_path_root", new StModel.Definition("base.plc.t1", "x", 4, 0, 0, 0), BLOCK));
    cases.add(
        initCase(
            "init_bad_path_char", new StModel.Definition("root.plc.t-1", "x", 4, 0, 0, 0), BLOCK));
    cases.add(
        initCase(
            "init_bad_measurement", new StModel.Definition(DEVICE, "temp.1", 4, 0, 0, 0), BLOCK));
    // names the standard path parser does not read as identifiers
    cases.add(
        initCase(
            "init_numeric_level", new StModel.Definition("root.plc.123", "x", 4, 0, 0, 0), BLOCK));
    cases.add(
        initCase(
            "init_exponent_level", new StModel.Definition("root.plc.1e5", "x", 4, 0, 0, 0), BLOCK));
    cases.add(
        initCase(
            "init_keyword_level", new StModel.Definition("root.Time.d1", "x", 4, 0, 0, 0), BLOCK));
    cases.add(
        initCase(
            "init_keyword_measurement",
            new StModel.Definition(DEVICE, "TIMESTAMP", 4, 0, 0, 0),
            BLOCK));
    cases.add(
        initCase(
            "init_numeric_measurement", new StModel.Definition(DEVICE, "42", 4, 0, 0, 0), BLOCK));
    StepCase durations =
        initCase(
            "init_duration_names",
            new StModel.Definition("root.plc.1d", "10ms", 4, 0, 0, 0),
            BLOCK);
    durations.append(DataType.DOUBLE, T0, 1.0);
    cases.add(durations.op(PREPARE));
    cases.add(initCase("init_too_small", new StModel.Definition(DEVICE, "x", 4, 0, 0, 0), 100));
    cases.add(
        initCase(
            "init_too_small_max_message",
            new StModel.Definition(DEVICE, "x", 4, 0, 0, 150),
            BLOCK));
    String s63 = repeat('a', 63);
    StepCase longNames =
        initCase(
            "init_long_names",
            new StModel.Definition("root." + repeat('b', 58) + "." + s63, s63, 4, 0, 0, 0),
            BLOCK);
    longNames.append(DataType.DOUBLE, T0, 1.0);
    cases.add(longNames.op(PREPARE));
    StepCase fourLevels =
        initCase(
            "init_four_levels",
            new StModel.Definition("root.plc.line1.d1", "temp", 4, 0, 0, 0),
            BLOCK);
    fourLevels.append(DataType.DOUBLE, T0, 1.0);
    cases.add(fourLevels.op(PREPARE));

    StepCase notInit =
        new StepCase("not_initialised", def("not_initialised", DataType.DOUBLE), BLOCK);
    notInit.append(DataType.DOUBLE, T0, 1.0).op(PREPARE).op(LOCK);
    cases.add(notInit);

    // init is refused while locked, with either block; allowed again after release
    StepCase l5 = lifecycle("lock_init");
    regular(l5, 3, T0);
    l5.op(PREPARE).op(LOCK).op(INIT).op(INIT, 1).op(RELEASE);
    cases.add(l5.op(INIT));

    // a backward clock jump: samples at and before the last time are refused and counted in
    // TimeOrderCount as well as RejectedCount; other refusals leave TimeOrderCount alone; init
    // resets it
    StepCase tj = lifecycle("time_jump");
    regular(tj, 3, T0);
    tj.append(DataType.DOUBLE, T0 + 2000, stepValue(DataType.DOUBLE, 3));
    tj.append(DataType.DOUBLE, T0 + 1999, stepValue(DataType.DOUBLE, 3));
    tj.append(DataType.INT32, T0 + 3000, 3);
    tj.append(DataType.DOUBLE, T0 + 3000, stepValue(DataType.DOUBLE, 3));
    tj.op(PREPARE);
    tj.append(DataType.DOUBLE, T0 + 4000, stepValue(DataType.DOUBLE, 4));
    tj.op(LOCK).op(RELEASE);
    cases.add(tj.op(INIT));
    return cases;
  }

  private static StModel.Definition def(String measurement, DataType t) {
    return new StModel.Definition(DEVICE, measurement, t);
  }

  private static StepCase lifecycle(String name) {
    StepCase c = new StepCase(name, def(name, DataType.DOUBLE), BLOCK);
    return c.init();
  }

  private static void regular(StepCase c, int n, long start) {
    for (int k = 0; k < n; k++) {
      c.append(DataType.DOUBLE, start + 1000L * k, stepValue(DataType.DOUBLE, k / 3));
    }
  }

  private static StepCase initCase(String name, StModel.Definition d, int blockSize) {
    return new StepCase(name, d, blockSize).init();
  }

  private static String repeat(char c, int n) {
    StringBuilder b = new StringBuilder(n);
    for (int i = 0; i < n; i++) {
      b.append(c);
    }
    return b.toString();
  }
}
