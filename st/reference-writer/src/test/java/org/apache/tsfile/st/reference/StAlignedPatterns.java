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
 * The aligned test cases of the PLC test programs. The recording rules must stay identical to
 * {@code st/codesys/test/TSF_AlignedTest.st} and its SCL port.
 *
 * <p>Per row {@code k} (0-based): the timestamp ({@code REGULAR}/{@code NOISY}: {@code T0 + period
 * k}; {@code IRREGULAR}: {@code T0}, then {@code + period + rnd mod (period / 2)}); then per column
 * in order: a {@code SOMETIMES} column draws {@code rnd} and is present unless {@code rnd mod 4 =
 * 0}, a {@code NEVER} column is missing; a present value is {@code noisyValue} ({@code NOISY}) or
 * {@code stepValue(type, k / 60 + column - 1)}. Then the row is appended. Cases with a count stop
 * after that many rows (rejected ones included), the others at the first full rejection.
 */
final class StAlignedPatterns {

  static final int EXPLICIT = 0;
  static final int REGULAR = 2;
  static final int IRREGULAR = 3;
  static final int NOISY = 5;

  static final int PRESENT = 0;
  static final int SOMETIMES = 1;
  static final int NEVER = 2;

  private StAlignedPatterns() {}

  static final class Column {
    final String name;
    final DataType type;
    final int presence;

    Column(String name, DataType type, int presence) {
      this.name = name;
      this.type = type;
      this.presence = presence;
    }
  }

  static final class Case {
    final String name;
    final String device;
    final List<Column> columns;
    final int pattern;
    final int period;
    final int count;
    final int blockSize;
    final int seed;
    final boolean codesysOnly;

    /**
     * Name of the case whose rows, columns and expected message this one shares; the PLC test
     * stages its values through the typed setters instead of TSF_AlignedSetBits.
     */
    String typedOf;

    /** Explicit cases: the rows and the expected message. */
    Rows rows;

    byte[] golden;

    Case(
        String name,
        String device,
        List<Column> columns,
        int pattern,
        int period,
        int count,
        int blockSize,
        int seed,
        boolean codesysOnly) {
      this.name = name;
      this.device = device;
      this.columns = columns;
      this.pattern = pattern;
      this.period = period;
      this.count = count;
      this.blockSize = blockSize;
      this.seed = seed;
      this.codesysOnly = codesysOnly;
    }

    AlignedDefinition definition() {
      List<AlignedDefinition.Column> cols = new ArrayList<>();
      for (Column c : columns) {
        cols.add(new AlignedDefinition.Column(c.name, c.type));
      }
      return new AlignedDefinition(device, cols);
    }
  }

  private static List<Column> named(String prefix, DataType... types) {
    List<Column> list = new ArrayList<>();
    for (int i = 0; i < types.length; i++) {
      list.add(new Column(prefix + (i + 1), types[i], PRESENT));
    }
    return list;
  }

  private static List<Column> fromRows(Rows rows) {
    List<Column> list = new ArrayList<>();
    for (int c = 1; c <= rows.columnCount(); c++) {
      list.add(new Column(rows.name(c), rows.type(c), PRESENT));
    }
    return list;
  }

  private static List<Column> everyType(int presence) {
    List<Column> list = new ArrayList<>();
    for (DataType t : DataType.values()) {
      list.add(new Column("v_" + StPatterns.lower(t), t, presence));
    }
    return list;
  }

  static List<Case> cases() {
    List<Case> cases = new ArrayList<>();
    String[] golden = {"a_golden_3_columns", "a_golden_all_types", "a_golden_gaps"};
    int g = 0;
    for (Rows rows : AlignedGoldenFileTest.cases().values()) {
      Case c =
          new Case(
              golden[g++],
              AlignedGoldenFileTest.DEVICE,
              fromRows(rows),
              EXPLICIT,
              0,
              rows.size(),
              1024,
              0,
              false);
      c.rows = rows;
      c.golden = AlignedGoldenFileTest.goldenMessage(rows);
      cases.add(c);
    }
    String d = StPatterns.DEVICE;
    int seed = 0x6C078965;
    DataType dbl = DataType.DOUBLE;
    cases.add(
        new Case(
            "a_regular_4d",
            d,
            named("m", dbl, dbl, dbl, dbl),
            REGULAR,
            100,
            1000,
            4096,
            seed,
            false));
    seed += 0x01000193;
    cases.add(
        new Case(
            "a_irregular_mixed", d, everyType(PRESENT), IRREGULAR, 1000, 1000, 4096, seed, false));
    seed += 0x01000193;
    List<Column> gaps = everyType(SOMETIMES);
    gaps.add(new Column("v_never", dbl, NEVER));
    cases.add(new Case("a_gaps", d, gaps, REGULAR, 1000, 1000, 4096, seed, false));
    seed += 0x01000193;
    DataType b = DataType.BOOLEAN;
    DataType i32 = DataType.INT32;
    DataType i64 = DataType.INT64;
    cases.add(
        new Case(
            "a_fill_16k",
            d,
            named("m", b, b, i32, i32, i64, i64, dbl, dbl),
            NOISY,
            1000,
            0,
            StPatterns.BLOCK_16K,
            seed,
            true));
    seed += 0x01000193;
    cases.add(
        new Case(
            "a_booleans",
            d,
            named("b", b, b, b, b, b, b, b, b),
            NOISY,
            1000,
            0,
            4096,
            seed,
            false));
    seed += 0x01000193;
    cases.add(new Case("a_one_column", d, named("m", dbl), REGULAR, 1000, 1000, 4096, seed, false));
    // last, so the numbers of the other cases stay the same: the rows and message of
    // a_golden_all_types, staged through TSF_AlignedSetBool, ...SetDInt, ...SetLInt (SCL
    // ...SetInt64), ...SetReal and ...SetLReal
    Case base = null;
    for (Case c : cases) {
      if (c.name.equals("a_golden_all_types")) {
        base = c;
      }
    }
    Case typed =
        new Case(
            "a_golden_all_types_typed",
            base.device,
            base.columns,
            EXPLICIT,
            0,
            base.count,
            1024,
            0,
            false);
    typed.rows = base.rows;
    typed.golden = base.golden;
    typed.typedOf = base.name;
    cases.add(typed);
    return cases;
  }

  /** Records the case; returns the rows accepted. */
  static Rows record(Case c, AlignedBlock a) {
    if (c.pattern == EXPLICIT) {
      c.rows.appendTo(a);
      return c.rows;
    }
    List<AlignedDefinition.Column> defs = c.definition().columns();
    Rows accepted = new Rows(c.device, defs);
    StPatterns.Rng r = new StPatterns.Rng(c.seed);
    long t = StPatterns.T0;
    int n = c.columns.size();
    for (int k = 0; k < (c.count == 0 ? StPatterns.MAX_ATTEMPTS : c.count); k++) {
      if (c.pattern == IRREGULAR) {
        t = k == 0 ? StPatterns.T0 : t + c.period + r.next() % (c.period / 2);
      } else {
        t = StPatterns.T0 + (long) c.period * k;
      }
      Object[] row = new Object[n];
      for (int col = 0; col < n; col++) {
        Column column = c.columns.get(col);
        boolean present =
            column.presence == PRESENT || (column.presence == SOMETIMES && r.next() % 4 != 0);
        if (present) {
          row[col] =
              c.pattern == NOISY
                  ? StPatterns.noisyValue(column.type, r)
                  : StPatterns.stepValue(column.type, k / 60 + col);
        }
      }
      AppendResult result = Rows.appendRow(a, t, row);
      if (result == AppendResult.OK) {
        accepted.add(t, row);
      } else if (result == AppendResult.REJECTED_FULL && c.count == 0) {
        return accepted;
      }
    }
    if (c.count == 0) {
      throw new IllegalStateException(c.name + " did not fill the block");
    }
    return accepted;
  }

  // ---------------------------------------------------------------- step cases

  static final int INIT = StPatterns.INIT;
  static final int APPEND_ROW = StPatterns.APPEND;
  static final int PREPARE = StPatterns.PREPARE;
  static final int LOCK = StPatterns.LOCK;
  static final int UNLOCK = StPatterns.UNLOCK;
  static final int RELEASE = StPatterns.RELEASE;
  static final int SET = 7;

  static final class Step {
    final int op;
    final int column;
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
    int rowCount;
    int msgLength;
    int segCount;
    long crc;

    Step(int op, int column, int vtype, long time, long bits, long arg) {
      this.op = op;
      this.column = column;
      this.vtype = vtype;
      this.time = time;
      this.bits = bits;
      this.arg = arg;
    }
  }

  static final class StepCase {
    final String name;
    final StAlignedModel.Definition def;
    final int blockSize;
    final List<Step> steps = new ArrayList<>();

    StepCase(String name, StAlignedModel.Definition def, int blockSize) {
      this.name = name;
      this.def = def;
      this.blockSize = blockSize;
    }

    StepCase op(int op) {
      steps.add(new Step(op, 0, 0, 0, 0, 0));
      return this;
    }

    StepCase op(int op, long arg) {
      steps.add(new Step(op, 0, 0, 0, 0, arg));
      return this;
    }

    StepCase set(int column, int vtype, long bits) {
      steps.add(new Step(SET, column, vtype, 0, bits, 0));
      return this;
    }

    StepCase set(int column, Object v) {
      int vtype;
      if (v instanceof Boolean) {
        vtype = 0;
      } else if (v instanceof Integer) {
        vtype = 1;
      } else if (v instanceof Long) {
        vtype = 2;
      } else if (v instanceof Float) {
        vtype = 3;
      } else {
        vtype = 4;
      }
      return set(column, vtype, StModel.bits(v));
    }

    StepCase append(long time) {
      steps.add(new Step(APPEND_ROW, 0, 0, time, 0, 0));
      return this;
    }

    /** Sets the present values of a row (null = missing) and appends it. */
    StepCase row(long time, Object... values) {
      for (int c = 0; c < values.length; c++) {
        if (values[c] != null) {
          set(c + 1, values[c]);
        }
      }
      return append(time);
    }
  }

  private static StAlignedModel.Definition example() {
    return new StAlignedModel.Definition(StPatterns.DEVICE)
        .column("temp", DataType.DOUBLE)
        .column("count", DataType.INT32)
        .column("valve", DataType.BOOLEAN);
  }

  private static StepCase lifecycle(String name) {
    return new StepCase(name, example(), StPatterns.BLOCK).op(INIT);
  }

  private static void rows(StepCase c, int n, long start) {
    for (int k = 0; k < n; k++) {
      c.row(start + 1000L * k, 20.0 + 0.125 * (k / 3), k, k % 4 == 0 ? null : k % 2 == 0);
    }
  }

  static List<StepCase> stepCases() {
    List<StepCase> cases = new ArrayList<>();
    long t0 = StPatterns.T0;

    StepCase l1 = lifecycle("al_record_release_record");
    rows(l1, 20, t0);
    l1.op(PREPARE).op(LOCK).op(RELEASE);
    rows(l1, 10, t0 + 100_000);
    cases.add(l1.op(PREPARE).op(LOCK).op(RELEASE));

    StepCase l2 = lifecycle("al_busy");
    rows(l2, 5, t0);
    l2.op(PREPARE);
    l2.set(1, 1.0).append(t0 + 50_000);
    l2.op(LOCK);
    l2.append(t0 + 50_001);
    cases.add(l2.op(PREPARE).op(RELEASE).op(RELEASE));

    StepCase l3 = lifecycle("al_unlock");
    rows(l3, 5, t0);
    l3.op(PREPARE).op(LOCK).op(UNLOCK).op(RELEASE);
    cases.add(l3.op(LOCK).op(RELEASE));

    StepCase l4 = lifecycle("al_rejections");
    l4.op(PREPARE).op(LOCK);
    l4.append(100);
    l4.set(0, 1.0).set(4, true).set(1, 7).set(2, 7L).set(3, 1.5f);
    l4.append(100);
    l4.row(100, 1.0, null, null);
    l4.row(100, 2.0, 2, null);
    l4.row(99, 2.0, 2, null);
    l4.set(2, 5).set(2, 6).append(101);
    l4.steps.add(new Step(APPEND_ROW, 0, 0, 102, 0, 1));
    l4.steps.add(new Step(SET, 1, 4, 0, StModel.bits(3.0), 1));
    l4.steps.add(new Step(PREPARE, 0, 0, 0, 0, 1));
    cases.add(l4.op(PREPARE).op(UNLOCK));

    StAlignedModel.Definition limited = example();
    limited.maxRows = 10;
    StepCase l5 = new StepCase("al_row_limit", limited, StPatterns.BLOCK).op(INIT);
    rows(l5, 10, t0);
    l5.row(t0 + 50_000, 1.0, 1, true);
    cases.add(l5.op(PREPARE));

    // DOUBLE gets little room: rows with large changing values fill it first
    StAlignedModel.Definition narrow =
        new StAlignedModel.Definition(StPatterns.DEVICE)
            .column("temp", DataType.DOUBLE.code(), 4)
            .column("count", DataType.INT32.code(), 40)
            .column("valve", DataType.BOOLEAN.code(), 40);
    StepCase l6 = new StepCase("al_value_area_full", narrow, StPatterns.BLOCK).op(INIT);
    StPatterns.Rng r = new StPatterns.Rng(0x1234567);
    StAlignedModel probe = new StAlignedModel();
    probe.init(narrow, StPatterns.BLOCK);
    int k = 0;
    while (true) {
      double temp = ((long) (r.next() % 2_000_001) - 1_000_000) * 1.000001;
      long time = t0 + 1000L * k;
      probe.set(1, 4, StModel.bits(temp), false);
      probe.set(2, 1, k, false);
      int result = probe.appendRow(time, false);
      l6.row(time, temp, k, null);
      k++;
      if (result != StModel.OK) {
        break;
      }
    }
    l6.row(t0 + 1000L * k, 1.5, k, true);
    l6.row(t0 + 1000L * k + 1, null, k, true);
    cases.add(l6.op(PREPARE));

    StAlignedModel.Definition sixteen = new StAlignedModel.Definition(StPatterns.DEVICE);
    DataType[] types = DataType.values();
    for (int c = 0; c < AlignedDefinition.MAX_COLUMNS; c++) {
      sixteen.column(String.format(Locale.ROOT, "c%02d", 16 - c), types[c % types.length]);
    }
    StepCase l7 = new StepCase("al_sixteen_columns", sixteen, StPatterns.BLOCK).op(INIT);
    for (int row = 0; row < 5; row++) {
      Object[] values = new Object[AlignedDefinition.MAX_COLUMNS];
      for (int c = 0; c < values.length; c++) {
        if ((row + c) % 3 != 0) {
          values[c] = StPatterns.stepValue(types[c % types.length], row + c);
        }
      }
      l7.row(t0 + 1000L * row, values);
    }
    cases.add(l7.op(PREPARE));

    // init refusals
    cases.add(initCase("al_init_no_columns", new StAlignedModel.Definition(StPatterns.DEVICE)));
    StAlignedModel.Definition many = new StAlignedModel.Definition(StPatterns.DEVICE);
    for (int c = 1; c <= AlignedDefinition.MAX_COLUMNS + 1; c++) {
      many.column("c" + c, DataType.DOUBLE);
    }
    cases.add(initCase("al_init_too_many_columns", many));
    StAlignedModel.Definition badBlock = example();
    badBlock.timeBlockSize = 129;
    cases.add(initCase("al_init_bad_block_size", badBlock));
    StAlignedModel.Definition badRows = example();
    badRows.maxRows = -1;
    cases.add(initCase("al_init_bad_max_rows", badRows));
    StAlignedModel.Definition badMessage = example();
    badMessage.maxMessageSize = -1;
    cases.add(initCase("al_init_bad_max_message", badMessage));
    cases.add(
        initCase(
            "al_init_bad_path",
            new StAlignedModel.Definition("root.plc").column("temp", DataType.DOUBLE)));
    cases.add(
        initCase(
            "al_init_bad_type",
            new StAlignedModel.Definition(StPatterns.DEVICE)
                .column("temp", DataType.DOUBLE)
                .column("x", 5, 0)));
    cases.add(
        initCase(
            "al_init_bad_name",
            new StAlignedModel.Definition(StPatterns.DEVICE)
                .column("temp", DataType.DOUBLE)
                .column("temp.1", DataType.DOUBLE)));
    cases.add(
        initCase(
            "al_init_keyword_name",
            new StAlignedModel.Definition(StPatterns.DEVICE)
                .column("temp", DataType.DOUBLE)
                .column("time", DataType.INT32)));
    cases.add(
        initCase(
            "al_init_numeric_level",
            new StAlignedModel.Definition("root.plc.7").column("temp", DataType.DOUBLE)));
    cases.add(
        initCase(
            "al_init_duplicate",
            new StAlignedModel.Definition(StPatterns.DEVICE)
                .column("temp", DataType.DOUBLE)
                .column("count", DataType.INT32)
                .column("temp", DataType.INT32)));
    StAlignedModel.Definition tooManyRows = example();
    tooManyRows.maxRows = 100_000;
    cases.add(initCase("al_init_max_rows_too_large", tooManyRows));
    StAlignedModel.Definition small = example();
    small.maxMessageSize = 300;
    cases.add(initCase("al_init_too_small", small));

    StepCase notInit = new StepCase("al_not_initialised", example(), StPatterns.BLOCK);
    notInit.set(1, 1.0).append(t0).op(PREPARE).op(LOCK);
    cases.add(notInit);
    // init is refused while locked, with either block; allowed again after release
    StepCase lockInit = lifecycle("al_lock_init");
    rows(lockInit, 3, t0);
    lockInit.op(PREPARE).op(LOCK).op(INIT).op(INIT, 1).op(RELEASE);
    cases.add(lockInit.op(INIT));
    // an append refused because the block changed clears the staged row like any other refusal:
    // the next row holds only what was staged for it (column 1 missing)
    StepCase blockChange = lifecycle("al_block_change_clears_row");
    blockChange.set(1, 11.0);
    blockChange.steps.add(new Step(APPEND_ROW, 0, 0, t0, 0, 1));
    blockChange.set(2, 22).append(t0 + 100);
    cases.add(blockChange.op(PREPARE));
    // a backward clock jump: rows at and before the last time are refused and counted in
    // TimeOrderCount as well as RejectedCount; an empty row leaves TimeOrderCount alone; init
    // resets it
    StepCase timeJump = lifecycle("al_time_jump");
    rows(timeJump, 3, t0);
    timeJump.row(t0 + 2000, 21.0, 3, true);
    timeJump.row(t0 + 1999, 21.0, 3, true);
    timeJump.append(t0 + 3000);
    timeJump.row(t0 + 3000, 21.0, 3, true);
    timeJump.op(PREPARE);
    timeJump.row(t0 + 4000, 22.0, 4, false);
    timeJump.op(LOCK).op(RELEASE);
    cases.add(timeJump.op(INIT));
    return cases;
  }

  private static StepCase initCase(String name, StAlignedModel.Definition d) {
    StepCase c = new StepCase(name, d, StPatterns.BLOCK).op(INIT);
    // a refused init leaves the writer uninitialised
    return c.set(1, 1.0).append(StPatterns.T0);
  }
}
