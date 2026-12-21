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

import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Produces the expected results of the aligned PLC test programs (as {@link StVectorsTest} for the
 * single-series writer). Run with {@code -Dst.vectors.update=true} to rewrite the files.
 */
public class StAlignedVectorsTest {

  static final File CODESYS =
      new File(StVectorsTest.ROOT, "codesys/test/TSF_AlignedTestVectors.st");
  static final File SIEMENS =
      new File(StVectorsTest.ROOT, "siemens/test/TSF_AlignedTestVectors.db");

  static final class Result {
    final StAlignedPatterns.Case c;
    int msgLength;
    int rowCount;
    long rejectedCount;
    int segCount;
    long crc;
    final List<Long> windows = new ArrayList<>();

    Result(StAlignedPatterns.Case c) {
      this.c = c;
    }
  }

  @Test
  public void vectors() throws IOException {
    List<Result> results = new ArrayList<>();
    for (StAlignedPatterns.Case c : StAlignedPatterns.cases()) {
      results.add(run(c));
    }
    // a typed case reuses its base case's stored data, so its message must be the same
    for (Result r : results) {
      if (r.c.typedOf != null) {
        Result base = null;
        for (Result o : results) {
          if (o.c.name.equals(r.c.typedOf)) {
            base = o;
          }
        }
        assertEquals(r.c.name, base.windows, r.windows);
        assertEquals(r.c.name, base.crc, r.crc);
        assertEquals(r.c.name, base.msgLength, r.msgLength);
      }
    }
    List<StAlignedPatterns.StepCase> steps = StAlignedPatterns.stepCases();
    for (StAlignedPatterns.StepCase c : steps) {
      runSteps(c);
    }
    StVectorsTest.check(CODESYS, codesys(results, steps));
    List<Result> siemens = new ArrayList<>();
    for (Result r : results) {
      if (!r.c.codesysOnly) {
        siemens.add(r);
      }
    }
    StVectorsTest.check(SIEMENS, siemens(siemens, steps));
    String script = StVectorsTest.read(StVectorsTest.EXPORT_RESULTS);
    script =
        StVectorsTest.withFallbackCount(
            script, "TSF_AlignedTestVectors.STEP_CASE_COUNT", steps.size());
    script =
        StVectorsTest.withFallbackCount(
            script, "TSF_AlignedTestVectors.CASE_COUNT", results.size());
    StVectorsTest.check(StVectorsTest.EXPORT_RESULTS, script);
  }

  /** The model refuses keyword measurement names as TSF_AlignedInit does (TSF_IsIdentifier). */
  @Test
  public void modelRefusesKeywordMeasurementNames() {
    for (String keyword : new String[] {"time", "TIME", "timestamp", "root"}) {
      StAlignedModel.Definition d =
          new StAlignedModel.Definition(StPatterns.DEVICE)
              .column("temp", DataType.DOUBLE)
              .column(keyword, DataType.INT32);
      assertEquals(keyword, StModel.BAD_MEASUREMENT, StAlignedModel.validate(d, 4096));
    }
  }

  /** Every Codesys step case points at its own columns (ColumnFirst..+ColumnCount-1). */
  @Test
  public void codesysStepCasesReferenceTheirOwnColumns() throws IOException {
    List<Result> results = new ArrayList<>();
    for (StAlignedPatterns.Case c : StAlignedPatterns.cases()) {
      results.add(run(c));
    }
    List<StAlignedPatterns.StepCase> steps = StAlignedPatterns.stepCases();
    String text = codesys(results, steps);
    List<String> names = new ArrayList<>();
    java.util.regex.Matcher m =
        java.util.regex.Pattern.compile("\\(Name := '([^']*)', DataType := ").matcher(text);
    while (m.find()) {
      names.add(m.group(1));
    }
    m =
        java.util.regex.Pattern.compile("ColumnFirst := (\\d+), ColumnCount := (\\d+)")
            .matcher(text);
    List<int[]> refs = new ArrayList<>();
    while (m.find()) {
      refs.add(new int[] {Integer.parseInt(m.group(1)), Integer.parseInt(m.group(2))});
    }
    List<int[]> stepRefs = refs.subList(refs.size() - steps.size(), refs.size());
    for (int i = 0; i < steps.size(); i++) {
      StAlignedPatterns.StepCase c = steps.get(i);
      int first = stepRefs.get(i)[0];
      List<String> got = new ArrayList<>();
      for (int k = 0; k < c.def.columnCount(); k++) {
        got.add(names.get(first - 1 + k));
      }
      assertEquals(c.name, c.def.names, got);
    }
  }

  static void runSteps(StAlignedPatterns.StepCase c) throws IOException {
    StAlignedModel w = new StAlignedModel();
    Rows accepted = null;
    Object[] staged = null;
    int prepared = 0;
    for (StAlignedPatterns.Step s : c.steps) {
      switch (s.op) {
        case StAlignedPatterns.INIT:
          s.result = w.init(c.def, c.blockSize);
          if (s.arg == 1 && s.result != StModel.LOCKED_INIT) {
            // the model has no second block: init on it is only modelled where it is refused
            throw new IllegalStateException(
                c.name + ": init with the other block on an unlocked writer");
          }
          if (s.result == StModel.OK) {
            accepted = new Rows(c.def.devicePath, w.definition().columns());
            staged = new Object[c.def.columnCount()];
          }
          break;
        case StAlignedPatterns.SET:
          s.result = w.set(s.column, s.vtype, s.bits, s.arg == 1);
          if (s.result == StModel.OK) {
            staged[s.column - 1] = StVectorsTest.value(s.vtype, s.bits);
          }
          break;
        case StAlignedPatterns.APPEND_ROW:
          s.result = w.appendRow(s.time, s.arg == 1);
          if (s.result == StModel.OK) {
            accepted.add(s.time, staged);
          }
          // every append clears the staged row, accepted or refused (also with a changed block)
          if (staged != null) {
            staged = new Object[staged.length];
          }
          break;
        case StAlignedPatterns.PREPARE:
          s.result = w.prepare(s.arg == 1);
          if (s.result == StModel.OK) {
            String name = c.name + (prepared == 0 ? "" : "-" + prepared);
            prepared++;
            byte[] message = w.message();
            File f = TestFiles.write(name, message);
            StVectorsTest.copyToOut(name, message);
            AlignedCheck.verify(f, accepted);
          }
          break;
        case StAlignedPatterns.LOCK:
          s.result = w.lock();
          break;
        case StAlignedPatterns.UNLOCK:
          s.result = w.unlock();
          break;
        case StAlignedPatterns.RELEASE:
          s.result = w.release();
          if (s.result == StModel.OK) {
            accepted = new Rows(accepted.device, accepted.columns);
          }
          break;
        default:
          throw new IllegalArgumentException("op " + s.op);
      }
      s.state = w.state();
      s.busy = w.busy();
      s.done = w.done();
      s.error = w.error();
      s.errorId = w.errorId();
      s.full = w.full();
      s.rejectedCount = w.rejectedCount();
      s.timeOrderCount = w.timeOrderCount();
      s.rowCount = w.rowCount();
      s.msgLength = w.msgLength();
      s.segCount = w.segCount();
      s.crc = w.crc();
    }
  }

  static Result run(StAlignedPatterns.Case c) throws IOException {
    byte[] block = new byte[c.blockSize];
    AlignedBlock a = new AlignedBlock(block, c.definition());
    Rows accepted = StAlignedPatterns.record(c, a);
    assertEquals(c.name, PrepareResult.READY, a.prepare());
    byte[] message = TestFiles.message(block, a);
    File f = TestFiles.write(c.name, message);
    StVectorsTest.copyToOut(c.name, message);
    AlignedCheck.verify(f, accepted);
    if (c.golden != null) {
      assertArrayEquals(c.name, c.golden, message);
    }
    Result r = new Result(c);
    Status s = a.status();
    r.msgLength = message.length;
    r.rowCount = s.sampleCount();
    r.rejectedCount = s.rejectedCount();
    r.segCount = a.messageSegments().length;
    r.crc = StModel.crc(message, 0, message.length);
    for (int from = 0; from < message.length; from += StVectorsTest.WINDOW) {
      r.windows.add(
          StModel.crc(message, from, Math.min(message.length, from + StVectorsTest.WINDOW)));
    }
    assertEquals(c.name, accepted.size(), r.rowCount);
    if (c.count == 0) {
      assertEquals(c.name, 1, r.rejectedCount);
    }
    return r;
  }

  // ---------------------------------------------------------------- rendering

  /** The results whose columns, rows, cells, windows and golden bytes are stored. */
  static List<Result> stored(List<Result> rs) {
    List<Result> out = new ArrayList<>();
    for (Result r : rs) {
      if (r.c.typedOf == null) {
        out.add(r);
      }
    }
    return out;
  }

  /** First column, row, cell, window and golden byte of each stored case, by name. */
  static java.util.Map<String, int[]> firsts(List<Result> rs) {
    java.util.Map<String, int[]> m = new java.util.HashMap<>();
    int col = 1;
    int row = 1;
    int cell = 1;
    int win = 1;
    int gold = 1;
    for (Result r : stored(rs)) {
      StAlignedPatterns.Case c = r.c;
      int rows = c.rows == null ? 0 : c.rows.size();
      int gl = c.golden == null ? 0 : c.golden.length;
      m.put(
          c.name,
          new int[] {col, rows == 0 ? 0 : row, rows == 0 ? 0 : cell, win, gl == 0 ? 0 : gold});
      col += c.columns.size();
      row += rows;
      cell += rows * c.columns.size();
      win += r.windows.size();
      gold += gl;
    }
    return m;
  }

  static int columnCount(List<Result> rs) {
    int n = 0;
    for (Result r : stored(rs)) {
      n += r.c.columns.size();
    }
    return n;
  }

  static int stepColumnCount(List<StAlignedPatterns.StepCase> cs) {
    int n = 0;
    for (StAlignedPatterns.StepCase c : cs) {
      n += c.def.columnCount();
    }
    return n;
  }

  static int stepCount(List<StAlignedPatterns.StepCase> cs) {
    int n = 0;
    for (StAlignedPatterns.StepCase c : cs) {
      n += c.steps.size();
    }
    return n;
  }

  static int rowCount(List<Result> rs) {
    int n = 0;
    for (Result r : stored(rs)) {
      n += r.c.rows == null ? 0 : r.c.rows.size();
    }
    return n;
  }

  static int cellCount(List<Result> rs) {
    int n = 0;
    for (Result r : stored(rs)) {
      n += r.c.rows == null ? 0 : r.c.rows.size() * r.c.columns.size();
    }
    return n;
  }

  static int windowCount(List<Result> rs) {
    int n = 0;
    for (Result r : stored(rs)) {
      n += r.windows.size();
    }
    return n;
  }

  static int goldenCount(List<Result> rs) {
    int n = 0;
    for (Result r : stored(rs)) {
      n += r.c.golden == null ? 0 : r.c.golden.length;
    }
    return n;
  }

  /** Bits of a cell; 0 for a missing value. */
  static long bits(Rows rows, int row, int column) {
    Object v = rows.value(row, column);
    return v == null ? 0 : StModel.bits(v);
  }

  private static String dw(long v) {
    return StVectorsTest.Render.dw(v);
  }

  private static String lw(long v) {
    return StVectorsTest.Render.lw(v);
  }

  private static String sep(int i, int n) {
    return i < n ? "," : "";
  }

  static String codesys(List<Result> rs, List<StAlignedPatterns.StepCase> cs) {
    StringBuilder b = new StringBuilder(StVectorsTest.Render.header());
    int nCols = columnCount(rs) + stepColumnCount(cs);
    int nRows = Math.max(1, rowCount(rs));
    int nCells = Math.max(1, cellCount(rs));
    int nWin = windowCount(rs);
    int nGold = goldenCount(rs);
    int nSteps = stepCount(cs);
    b.append("{attribute 'qualified_only'}\n");
    b.append("VAR_GLOBAL CONSTANT\n");
    b.append("    CASE_COUNT : INT := ").append(rs.size()).append(";\n");
    b.append("    COLUMN_COUNT : INT := ").append(nCols).append(";\n");
    b.append("    ROW_COUNT : INT := ").append(nRows).append(";\n");
    b.append("    CELL_COUNT : INT := ").append(nCells).append(";\n");
    b.append("    WINDOW_COUNT : INT := ").append(nWin).append(";\n");
    b.append("    GOLDEN_COUNT : INT := ").append(nGold).append(";\n");
    b.append("    STEP_CASE_COUNT : INT := ").append(cs.size()).append(";\n");
    b.append("    STEP_COUNT : INT := ").append(nSteps).append(";\n\n");

    b.append("    Cases : ARRAY[1..CASE_COUNT] OF TSF_VecAlignedCase := [\n");
    java.util.Map<String, int[]> firsts = firsts(rs);
    for (int i = 0; i < rs.size(); i++) {
      Result r = rs.get(i);
      StAlignedPatterns.Case c = r.c;
      int[] f = firsts.get(c.typedOf == null ? c.name : c.typedOf);
      int gl = c.golden == null ? 0 : c.golden.length;
      b.append("        (Name := '").append(c.name);
      b.append("', DevicePath := '").append(c.device);
      b.append("', Pattern := ").append(c.pattern);
      b.append(", Period := ").append(c.period);
      b.append(", Count := ").append(c.count);
      b.append(", BlockSize := ").append(c.blockSize);
      b.append(", Seed := ").append(dw(c.seed));
      b.append(", Typed := ").append(c.typedOf == null ? "FALSE" : "TRUE");
      b.append(",\n         ColumnFirst := ").append(f[0]);
      b.append(", ColumnCount := ").append(c.columns.size());
      b.append(", RowFirst := ").append(f[1]);
      b.append(", CellFirst := ").append(f[2]);
      b.append(",\n         MsgLength := ").append(r.msgLength);
      b.append(", RowCount := ").append(r.rowCount);
      b.append(", RejectedCount := ").append(r.rejectedCount);
      b.append(", SegCount := ").append(r.segCount);
      b.append(", Crc := ").append(dw(r.crc));
      b.append(",\n         WindowFirst := ").append(f[3]);
      b.append(", WindowCount := ").append(r.windows.size());
      b.append(", GoldenFirst := ").append(f[4]);
      b.append(", GoldenLength := ").append(gl);
      b.append(")").append(sep(i + 1, rs.size())).append("\n");
    }
    b.append("    ];\n\n");

    b.append("    Columns : ARRAY[1..COLUMN_COUNT] OF TSF_VecAlignedColumn := [\n");
    int k = 0;
    for (Result r : stored(rs)) {
      for (StAlignedPatterns.Column c : r.c.columns) {
        k++;
        b.append("        (Name := '").append(c.name);
        b.append("', DataType := ").append(c.type.code());
        b.append(", Weight := 0");
        b.append(", Presence := ").append(c.presence).append(")");
        b.append(sep(k, nCols)).append("\n");
      }
    }
    for (StAlignedPatterns.StepCase c : cs) {
      for (int i = 0; i < c.def.columnCount(); i++) {
        k++;
        b.append("        (Name := '").append(c.def.names.get(i));
        b.append("', DataType := ").append(c.def.types.get(i));
        b.append(", Weight := ").append(c.def.weights.get(i));
        b.append(", Presence := 0)");
        b.append(sep(k, nCols)).append("\n");
      }
    }
    b.append("    ];\n\n");

    b.append("    Rows : ARRAY[1..ROW_COUNT] OF LWORD := [");
    k = 0;
    for (Result r : stored(rs)) {
      if (r.c.rows != null) {
        for (long t : r.c.rows.times) {
          b.append(k % 4 == 0 ? "\n        " : " ").append(lw(t));
          k++;
          b.append(sep(k, nRows));
        }
      }
    }
    if (k == 0) {
      b.append("\n        0");
    }
    b.append("\n    ];\n\n");

    b.append("    Cells : ARRAY[1..CELL_COUNT] OF TSF_VecCell := [");
    k = 0;
    for (Result r : stored(rs)) {
      Rows rows = r.c.rows;
      if (rows == null) {
        continue;
      }
      for (int i = 0; i < rows.size(); i++) {
        for (int c = 1; c <= rows.columnCount(); c++) {
          b.append(k % 3 == 0 ? "\n        " : " ");
          b.append("(Present := ")
              .append(StVectorsTest.Render.bool(rows.value(i, c) != null))
              .append(", Bits := ")
              .append(lw(bits(rows, i, c)))
              .append(")");
          k++;
          b.append(sep(k, nCells));
        }
      }
    }
    b.append("\n    ];\n\n");

    b.append("    Windows : ARRAY[1..WINDOW_COUNT] OF DWORD := [");
    k = 0;
    for (Result r : stored(rs)) {
      for (long crc : r.windows) {
        b.append(k % 6 == 0 ? "\n        " : " ").append(dw(crc));
        k++;
        b.append(sep(k, nWin));
      }
    }
    b.append("\n    ];\n\n");

    b.append("    Golden : ARRAY[1..GOLDEN_COUNT] OF BYTE := [");
    k = 0;
    for (Result r : stored(rs)) {
      if (r.c.golden == null) {
        continue;
      }
      for (byte x : r.c.golden) {
        b.append(k % 12 == 0 ? "\n        " : " ")
            .append(String.format(Locale.ROOT, "16#%02X", x & 0xFF));
        k++;
        b.append(sep(k, nGold));
      }
    }
    b.append("\n    ];\n\n");

    b.append("    StepCases : ARRAY[1..STEP_CASE_COUNT] OF TSF_VecAlignedStepCase := [\n");
    int stepCol = columnCount(rs) + 1;
    int step = 1;
    for (int i = 0; i < cs.size(); i++) {
      StAlignedPatterns.StepCase c = cs.get(i);
      b.append("        (Name := '").append(c.name);
      b.append("', DevicePath := '").append(c.def.devicePath);
      b.append("',\n         ColumnFirst := ").append(stepCol);
      b.append(", ColumnCount := ").append(c.def.columnCount());
      b.append(", TimeWeight := ").append(c.def.timeWeight);
      b.append(", TimeBlockSize := ").append(c.def.timeBlockSize);
      b.append(", MaxRows := ").append(c.def.maxRows);
      b.append(", MaxMessageSize := ").append(c.def.maxMessageSize);
      b.append(", BlockSize := ").append(c.blockSize);
      b.append(",\n         StepFirst := ").append(step);
      b.append(", StepCount := ").append(c.steps.size()).append(")");
      b.append(sep(i + 1, cs.size())).append("\n");
      stepCol += c.def.columnCount();
      step += c.steps.size();
    }
    b.append("    ];\n\n");

    b.append("    Steps : ARRAY[1..STEP_COUNT] OF TSF_VecAlignedStep := [\n");
    k = 0;
    for (StAlignedPatterns.StepCase c : cs) {
      for (StAlignedPatterns.Step st : c.steps) {
        k++;
        b.append("        (Op := ").append(st.op);
        b.append(", Column := ").append(st.column);
        b.append(", VType := ").append(st.vtype);
        b.append(", Stamp := ").append(lw(st.time));
        b.append(", Bits := ").append(lw(st.bits));
        b.append(", Arg := ").append(dw(st.arg));
        b.append(", Result := ").append(StVectorsTest.Render.w(st.result));
        b.append(",\n         State := ").append(st.state);
        b.append(", Busy := ").append(StVectorsTest.Render.bool(st.busy));
        b.append(", Done := ").append(StVectorsTest.Render.bool(st.done));
        b.append(", Error := ").append(StVectorsTest.Render.bool(st.error));
        b.append(", ErrorID := ").append(StVectorsTest.Render.w(st.errorId));
        b.append(", Full := ").append(StVectorsTest.Render.bool(st.full));
        b.append(", RejectedCount := ").append(st.rejectedCount);
        b.append(", TimeOrderCount := ").append(st.timeOrderCount);
        b.append(", RowCount := ").append(st.rowCount);
        b.append(", MsgLength := ").append(st.msgLength);
        b.append(", SegCount := ").append(st.segCount);
        b.append(", Crc := ").append(dw(st.crc)).append(")");
        b.append(sep(k, nSteps)).append("\n");
      }
    }
    b.append("    ];\n");
    b.append("END_VAR\n");
    return b.toString();
  }

  static String siemens(List<Result> rs, List<StAlignedPatterns.StepCase> cs) {
    StringBuilder b = new StringBuilder(StVectorsTest.Render.header());
    int nRows = Math.max(1, rowCount(rs));
    int nCells = Math.max(1, cellCount(rs));
    b.append("DATA_BLOCK \"TSF_AlignedTestVectors\"\n");
    b.append("{ S7_Optimized_Access := 'TRUE' }\n");
    b.append("VERSION : 0.1\n");
    b.append("NON_RETAIN\n");
    b.append("   VAR\n");
    b.append("      Cases : Array[1..").append(rs.size()).append("] of \"TSF_VecAlignedCase\";\n");
    b.append("      Columns : Array[1..")
        .append(columnCount(rs) + stepColumnCount(cs))
        .append("] of \"TSF_VecAlignedColumn\";\n");
    b.append("      Rows : Array[1..").append(nRows).append("] of \"TSF_Int64\";\n");
    b.append("      Cells : Array[1..").append(nCells).append("] of \"TSF_VecCell\";\n");
    b.append("      Windows : Array[1..").append(windowCount(rs)).append("] of DWord;\n");
    b.append("      Golden : Array[1..").append(goldenCount(rs)).append("] of Byte;\n");
    b.append("      StepCases : Array[1..")
        .append(cs.size())
        .append("] of \"TSF_VecAlignedStepCase\";\n");
    b.append("      Steps : Array[1..")
        .append(stepCount(cs))
        .append("] of \"TSF_VecAlignedStep\";\n");
    b.append("   END_VAR\n\n");
    b.append("BEGIN\n");
    java.util.Map<String, int[]> firsts = firsts(rs);
    for (int i = 0; i < rs.size(); i++) {
      Result r = rs.get(i);
      StAlignedPatterns.Case c = r.c;
      int[] f = firsts.get(c.typedOf == null ? c.name : c.typedOf);
      int gl = c.golden == null ? 0 : c.golden.length;
      String p = "   Cases[" + (i + 1) + "].";
      b.append(p).append("CaseName := '").append(c.name).append("';\n");
      b.append(p).append("DevicePath := '").append(c.device).append("';\n");
      b.append(p).append("Pattern := ").append(c.pattern).append(";\n");
      b.append(p).append("Period := ").append(c.period).append(";\n");
      b.append(p).append("Count := ").append(c.count).append(";\n");
      b.append(p).append("BlockSize := ").append(c.blockSize).append(";\n");
      b.append(p).append("Seed := ").append(dw(c.seed)).append(";\n");
      b.append(p).append("Typed := ").append(c.typedOf == null ? "FALSE" : "TRUE").append(";\n");
      b.append(p).append("ColumnFirst := ").append(f[0]).append(";\n");
      b.append(p).append("ColumnCount := ").append(c.columns.size()).append(";\n");
      b.append(p).append("RowFirst := ").append(f[1]).append(";\n");
      b.append(p).append("CellFirst := ").append(f[2]).append(";\n");
      b.append(p).append("MsgLength := ").append(r.msgLength).append(";\n");
      b.append(p).append("RowCount := ").append(r.rowCount).append(";\n");
      b.append(p).append("RejectedCount := ").append(r.rejectedCount).append(";\n");
      b.append(p).append("SegCount := ").append(r.segCount).append(";\n");
      b.append(p).append("Crc := ").append(dw(r.crc)).append(";\n");
      b.append(p).append("WindowFirst := ").append(f[3]).append(";\n");
      b.append(p).append("WindowCount := ").append(r.windows.size()).append(";\n");
      b.append(p).append("GoldenFirst := ").append(f[4]).append(";\n");
      b.append(p).append("GoldenLength := ").append(gl).append(";\n");
    }
    int k = 1;
    for (Result r : stored(rs)) {
      for (StAlignedPatterns.Column c : r.c.columns) {
        String p = "   Columns[" + k++ + "].";
        b.append(p).append("ColumnName := '").append(c.name).append("';\n");
        b.append(p).append("DataType := ").append(c.type.code()).append(";\n");
        b.append(p).append("Weight := 0;\n");
        b.append(p).append("Presence := ").append(c.presence).append(";\n");
      }
    }
    for (StAlignedPatterns.StepCase sc : cs) {
      for (int i = 0; i < sc.def.columnCount(); i++) {
        String p = "   Columns[" + k++ + "].";
        b.append(p).append("ColumnName := '").append(sc.def.names.get(i)).append("';\n");
        b.append(p).append("DataType := ").append(sc.def.types.get(i)).append(";\n");
        b.append(p).append("Weight := ").append(sc.def.weights.get(i)).append(";\n");
        b.append(p).append("Presence := 0;\n");
      }
    }
    k = 1;
    for (Result r : stored(rs)) {
      if (r.c.rows != null) {
        for (long t : r.c.rows.times) {
          b.append("   Rows[").append(k).append("].Hi := ").append(dw(t >>> 32)).append(";\n");
          b.append("   Rows[").append(k).append("].Lo := ").append(dw(t)).append(";\n");
          k++;
        }
      }
    }
    k = 1;
    for (Result r : stored(rs)) {
      Rows rows = r.c.rows;
      if (rows == null) {
        continue;
      }
      for (int i = 0; i < rows.size(); i++) {
        for (int c = 1; c <= rows.columnCount(); c++) {
          long v = bits(rows, i, c);
          String p = "   Cells[" + k++ + "].";
          b.append(p)
              .append("Present := ")
              .append(StVectorsTest.Render.bool(rows.value(i, c) != null))
              .append(";\n");
          b.append(p).append("Bits.Hi := ").append(dw(v >>> 32)).append(";\n");
          b.append(p).append("Bits.Lo := ").append(dw(v)).append(";\n");
        }
      }
    }
    k = 1;
    for (Result r : stored(rs)) {
      for (long crc : r.windows) {
        b.append("   Windows[").append(k++).append("] := ").append(dw(crc)).append(";\n");
      }
    }
    k = 1;
    for (Result r : stored(rs)) {
      if (r.c.golden == null) {
        continue;
      }
      for (byte x : r.c.golden) {
        b.append("   Golden[")
            .append(k++)
            .append("] := ")
            .append(String.format(Locale.ROOT, "16#%02X", x & 0xFF))
            .append(";\n");
      }
    }
    int stepCol = columnCount(rs) + 1;
    int step = 1;
    for (int i = 0; i < cs.size(); i++) {
      StAlignedPatterns.StepCase c = cs.get(i);
      String p = "   StepCases[" + (i + 1) + "].";
      b.append(p).append("CaseName := '").append(c.name).append("';\n");
      b.append(p).append("DevicePath := '").append(c.def.devicePath).append("';\n");
      b.append(p).append("ColumnFirst := ").append(stepCol).append(";\n");
      b.append(p).append("ColumnCount := ").append(c.def.columnCount()).append(";\n");
      b.append(p).append("TimeWeight := ").append(c.def.timeWeight).append(";\n");
      b.append(p).append("TimeBlockSize := ").append(c.def.timeBlockSize).append(";\n");
      b.append(p).append("MaxRows := ").append(c.def.maxRows).append(";\n");
      b.append(p).append("MaxMessageSize := ").append(c.def.maxMessageSize).append(";\n");
      b.append(p).append("BlockSize := ").append(c.blockSize).append(";\n");
      b.append(p).append("StepFirst := ").append(step).append(";\n");
      b.append(p).append("StepCount := ").append(c.steps.size()).append(";\n");
      stepCol += c.def.columnCount();
      step += c.steps.size();
    }
    k = 1;
    for (StAlignedPatterns.StepCase c : cs) {
      for (StAlignedPatterns.Step st : c.steps) {
        String p = "   Steps[" + k++ + "].";
        b.append(p).append("Op := ").append(st.op).append(";\n");
        b.append(p).append("Column := ").append(st.column).append(";\n");
        b.append(p).append("VType := ").append(st.vtype).append(";\n");
        b.append(p).append("Stamp.Hi := ").append(dw(st.time >>> 32)).append(";\n");
        b.append(p).append("Stamp.Lo := ").append(dw(st.time)).append(";\n");
        b.append(p).append("Bits.Hi := ").append(dw(st.bits >>> 32)).append(";\n");
        b.append(p).append("Bits.Lo := ").append(dw(st.bits)).append(";\n");
        b.append(p).append("Arg := ").append(dw(st.arg)).append(";\n");
        b.append(p).append("Result := ").append(StVectorsTest.Render.w(st.result)).append(";\n");
        b.append(p).append("State := ").append(st.state).append(";\n");
        b.append(p).append("Busy := ").append(StVectorsTest.Render.bool(st.busy)).append(";\n");
        b.append(p).append("Done := ").append(StVectorsTest.Render.bool(st.done)).append(";\n");
        b.append(p).append("Error := ").append(StVectorsTest.Render.bool(st.error)).append(";\n");
        b.append(p).append("ErrorID := ").append(StVectorsTest.Render.w(st.errorId)).append(";\n");
        b.append(p).append("Full := ").append(StVectorsTest.Render.bool(st.full)).append(";\n");
        b.append(p).append("RejectedCount := ").append(st.rejectedCount).append(";\n");
        b.append(p).append("TimeOrderCount := ").append(st.timeOrderCount).append(";\n");
        b.append(p).append("RowCount := ").append(st.rowCount).append(";\n");
        b.append(p).append("MsgLength := ").append(st.msgLength).append(";\n");
        b.append(p).append("SegCount := ").append(st.segCount).append(";\n");
        b.append(p).append("Crc := ").append(dw(st.crc)).append(";\n");
      }
    }
    b.append("END_DATA_BLOCK\n");
    return b.toString();
  }

  /** A locked writer refuses init with either block; message and state stay; release frees it. */
  @Test
  public void initIsRefusedWhileLocked() throws IOException {
    StAlignedPatterns.StepCase c = null;
    for (StAlignedPatterns.StepCase s : StAlignedPatterns.stepCases()) {
      if (s.name.equals("al_lock_init")) {
        c = s;
      }
    }
    assertTrue("al_lock_init exists", c != null);
    runSteps(c);
    int n = c.steps.size();
    StAlignedPatterns.Step locked = c.steps.get(n - 5);
    for (StAlignedPatterns.Step s : c.steps.subList(n - 4, n - 2)) {
      assertEquals(0x810C, s.result);
      assertEquals(3, s.state);
      assertEquals(locked.msgLength, s.msgLength);
      assertEquals(locked.crc, s.crc);
      assertEquals(false, s.error);
    }
    assertEquals(StModel.OK, c.steps.get(n - 2).result);
    assertEquals(StModel.OK, c.steps.get(n - 1).result);
    assertEquals(1, c.steps.get(n - 1).state);
  }

  /** A backward clock jump is counted in TimeOrderCount only for time-order refusals. */
  @Test
  public void timeJumpCountsOnlyTimeOrder() throws IOException {
    StAlignedPatterns.StepCase c = null;
    for (StAlignedPatterns.StepCase s : StAlignedPatterns.stepCases()) {
      if (s.name.equals("al_time_jump")) {
        c = s;
      }
    }
    assertTrue("al_time_jump exists", c != null);
    runSteps(c);
    // the appends: three accepted, equal time, earlier time, another refusal, a later one, busy
    int[] results = {0, 0, 0, 0x8203, 0x8203, 0x8205, 0, 0x8201};
    long[] timeOrder = {0, 0, 0, 1, 2, 2, 2, 2};
    long[] rejected = {0, 0, 0, 1, 2, 3, 3, 4};
    int k = 0;
    for (StAlignedPatterns.Step s : c.steps) {
      if (s.op == StAlignedPatterns.APPEND_ROW) {
        assertEquals("append " + k, results[k], s.result);
        assertEquals("append " + k, timeOrder[k], s.timeOrderCount);
        assertEquals("append " + k, rejected[k], s.rejectedCount);
        k++;
      }
    }
    assertEquals(results.length, k);
    StAlignedPatterns.Step last = c.steps.get(c.steps.size() - 1);
    assertEquals(StModel.OK, last.result);
    assertEquals(0, last.timeOrderCount);
    assertEquals(0, last.rejectedCount);
  }
}
