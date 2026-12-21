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
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Produces the expected results of the PLC test programs. Every case runs through {@link StModel};
 * every prepared message is checked with the standard readers. The rendered vector files must equal
 * the committed ones; run with {@code -Dst.vectors.update=true} to rewrite them.
 */
public class StVectorsTest {

  static final int WINDOW = 256;
  static final File ROOT = new File("..");
  static final File CODESYS = new File(ROOT, "codesys/test/TSF_TestVectors.st");
  static final File SIEMENS = new File(ROOT, "siemens/test/TSF_TestVectors.db");
  static final File EXPORT_RESULTS = new File(ROOT, "codesys/tools/export_results.py");
  static final File OUT = new File("target/st-vectors");

  /** Results of one recording case. */
  static final class RecordingResult {
    final StPatterns.RecordingCase c;
    int msgLength;
    int sampleCount;
    long rejectedCount;
    long crc;
    final List<Long> windows = new ArrayList<>();

    RecordingResult(StPatterns.RecordingCase c) {
      this.c = c;
    }
  }

  @Test
  public void vectors() throws IOException {
    List<RecordingResult> recordings = new ArrayList<>();
    for (StPatterns.RecordingCase c : StPatterns.recordingCases()) {
      recordings.add(runRecording(c));
    }
    List<StPatterns.StepCase> stepCases = StPatterns.stepCases();
    for (StPatterns.StepCase c : stepCases) {
      runSteps(c);
    }
    check(CODESYS, Render.codesys(recordings, stepCases));
    check(SIEMENS, Render.siemens(recordings, stepCases));
    String script = read(EXPORT_RESULTS);
    script = withFallbackCount(script, "TSF_TestVectors.CASE_COUNT", stepCases.size());
    script = withFallbackCount(script, "TSF_TestVectors.REC_COUNT", recordings.size());
    check(EXPORT_RESULTS, script);
  }

  /**
   * export_results.py falls back to the case counts of the current vectors when the PLC does not
   * let it read the constants online; the generators keep those fallbacks in step with the vectors.
   * Returns the script with the fallback of {@code constant} set to {@code value}.
   */
  static String withFallbackCount(String script, String constant, int value) {
    String call = "count(\"" + constant + "\", ";
    int at = script.indexOf(call);
    assertTrue(EXPORT_RESULTS + " has no fallback count for " + constant, at >= 0);
    int from = at + call.length();
    int to = script.indexOf(')', from);
    return script.substring(0, from) + value + script.substring(to);
  }

  static String read(File file) throws IOException {
    return new String(Files.readAllBytes(file.toPath()), StandardCharsets.UTF_8);
  }

  static RecordingResult runRecording(StPatterns.RecordingCase c) throws IOException {
    StModel w = new StModel();
    assertEquals(c.name, StModel.OK, w.init(c.definition(), c.blockSize));
    Samples accepted = StPatterns.record(c, w);
    assertEquals(c.name, StModel.OK, w.prepare(false));
    byte[] message = w.message();
    File f = TestFiles.write(c.name, message);
    copyToOut(c.name, message);
    TsFileCheck.verify(f, StPatterns.DEVICE, c.name, accepted);

    RecordingResult r = new RecordingResult(c);
    r.msgLength = w.msgLength();
    r.sampleCount = w.sampleCount();
    r.rejectedCount = w.rejectedCount();
    r.crc = w.crc();
    for (int from = 0; from < message.length; from += WINDOW) {
      r.windows.add(StModel.crc(message, from, Math.min(message.length, from + WINDOW)));
    }
    assertEquals(c.name, accepted.size(), r.sampleCount);
    if (c.pattern.count == 0) {
      assertEquals(c.name, 1, r.rejectedCount);
    }
    return r;
  }

  static void runSteps(StPatterns.StepCase c) throws IOException {
    StModel w = new StModel();
    Samples accepted = null;
    int prepared = 0;
    for (StPatterns.Step s : c.steps) {
      switch (s.op) {
        case StPatterns.INIT:
          s.result = w.init(c.def, c.blockSize);
          if (s.arg == 1 && s.result != StModel.LOCKED_INIT) {
            // the model has no second block: init on it is only modelled where it is refused
            throw new IllegalStateException(
                c.name + ": init with the other block on an unlocked writer");
          }
          if (s.result != StModel.LOCKED_INIT) {
            accepted =
                s.result == StModel.OK ? new Samples(StModel.dataType(c.def.dataType)) : null;
          }
          break;
        case StPatterns.APPEND:
          s.result = w.append(s.vtype, s.time, s.bits, s.arg == 1);
          if (s.result == StModel.OK) {
            accepted.add(s.time, value(s.vtype, s.bits));
          }
          break;
        case StPatterns.PREPARE:
          s.result = w.prepare(s.arg == 1);
          if (s.result == StModel.OK) {
            String name = c.name + (prepared == 0 ? "" : "-" + prepared);
            prepared++;
            byte[] message = w.message();
            File f = TestFiles.write(name, message);
            copyToOut(name, message);
            TsFileCheck.verify(f, c.def.devicePath, c.def.measurement, accepted);
            if (c.golden != null) {
              assertArrayEquals(c.name, c.golden, message);
            }
          }
          break;
        case StPatterns.LOCK:
          s.result = w.lock();
          break;
        case StPatterns.UNLOCK:
          s.result = w.unlock();
          break;
        case StPatterns.RELEASE:
          s.result = w.release();
          if (s.result == StModel.OK) {
            accepted = new Samples(accepted.type);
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
      s.sampleCount = w.sampleCount();
      s.msgLength = w.msgLength();
      s.crc = w.crc();
    }
    assertTrue(c.name + " has steps", !c.steps.isEmpty());
  }

  static Object value(int vtype, long bits) {
    switch (vtype) {
      case 0:
        return bits != 0;
      case 1:
        return (int) bits;
      case 2:
        return bits;
      case 3:
        return Float.intBitsToFloat((int) bits);
      default:
        return Double.longBitsToDouble(bits);
    }
  }

  static void copyToOut(String name, byte[] message) throws IOException {
    if (!OUT.isDirectory() && !OUT.mkdirs()) {
      throw new IOException("Cannot create " + OUT);
    }
    Files.write(new File(OUT, name + ".tsfile").toPath(), message);
  }

  static void check(File file, String content) throws IOException {
    if (Boolean.getBoolean("st.vectors.update")) {
      Files.write(file.toPath(), content.getBytes(StandardCharsets.UTF_8));
      return;
    }
    assertTrue(file + " is missing; run with -Dst.vectors.update=true", file.isFile());
    String committed = new String(Files.readAllBytes(file.toPath()), StandardCharsets.UTF_8);
    assertEquals(file + " is out of date; run with -Dst.vectors.update=true", committed, content);
  }

  // ---------------------------------------------------------------- rendering

  /** Renders the vector files for Codesys and Siemens. */
  static final class Render {

    private Render() {}

    static final String NOTE =
        "Generated by StVectorsTest (reference writer). Do not edit; regenerate with"
            + " -Dst.vectors.update=true.";

    static String header() {
      return "(*\n"
          + " * Licensed to the Apache Software Foundation (ASF) under one\n"
          + " * or more contributor license agreements.  See the NOTICE file\n"
          + " * distributed with this work for additional information\n"
          + " * regarding copyright ownership.  The ASF licenses this file\n"
          + " * to you under the Apache License, Version 2.0 (the\n"
          + " * \"License\"); you may not use this file except in compliance\n"
          + " * with the License.  You may obtain a copy of the License at\n"
          + " *\n"
          + " *     http://www.apache.org/licenses/LICENSE-2.0\n"
          + " *\n"
          + " * Unless required by applicable law or agreed to in writing,\n"
          + " * software distributed under the License is distributed on an\n"
          + " * \"AS IS\" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY\n"
          + " * KIND, either express or implied.  See the License for the\n"
          + " * specific language governing permissions and limitations\n"
          + " * under the License.\n"
          + " *)\n"
          + "(* "
          + NOTE.replace("\n", "\n   ")
          + " *)\n";
    }

    static String dw(long v) {
      return String.format(Locale.ROOT, "16#%08X", v & 0xFFFFFFFFL);
    }

    static String lw(long v) {
      return String.format(Locale.ROOT, "16#%016X", v);
    }

    static String bool(boolean b) {
      return b ? "TRUE" : "FALSE";
    }

    static String w(int v) {
      return String.format(Locale.ROOT, "16#%04X", v);
    }

    static List<RecordingResult> forSiemens(List<RecordingResult> all) {
      List<RecordingResult> out = new ArrayList<>();
      for (RecordingResult r : all) {
        if (!r.c.codesysOnly) {
          out.add(r);
        }
      }
      return out;
    }

    static int windowCount(List<RecordingResult> rs) {
      int n = 0;
      for (RecordingResult r : rs) {
        n += r.windows.size();
      }
      return n;
    }

    static int stepCount(List<StPatterns.StepCase> cs) {
      int n = 0;
      for (StPatterns.StepCase c : cs) {
        n += c.steps.size();
      }
      return n;
    }

    static int goldenCount(List<StPatterns.StepCase> cs) {
      int n = 0;
      for (StPatterns.StepCase c : cs) {
        n += c.golden == null ? 0 : c.golden.length;
      }
      return n;
    }

    // ------------------------------------------------------------ Codesys

    static String codesys(List<RecordingResult> rs, List<StPatterns.StepCase> cs) {
      StringBuilder b = new StringBuilder(header());
      b.append("{attribute 'qualified_only'}\n");
      b.append("VAR_GLOBAL CONSTANT\n");
      b.append("    REC_COUNT : INT := ").append(rs.size()).append(";\n");
      b.append("    WINDOW_COUNT : INT := ").append(windowCount(rs)).append(";\n");
      b.append("    CASE_COUNT : INT := ").append(cs.size()).append(";\n");
      b.append("    STEP_COUNT : INT := ").append(stepCount(cs)).append(";\n");
      b.append("    GOLDEN_COUNT : INT := ").append(goldenCount(cs)).append(";\n");
      b.append("    T0 : LWORD := ").append(lw(StPatterns.T0)).append(";\n");
      b.append("    WINDOW : DINT := ").append(WINDOW).append(";\n\n");

      b.append("    Rec : ARRAY[1..REC_COUNT] OF TSF_VecRecording := [\n");
      int window = 1;
      for (int i = 0; i < rs.size(); i++) {
        RecordingResult r = rs.get(i);
        b.append("        (Name := '")
            .append(r.c.name)
            .append("', Pattern := ")
            .append(r.c.pattern.code)
            .append(", DataType := ")
            .append(r.c.type.code())
            .append(", BlockSize := ")
            .append(r.c.blockSize)
            .append(", Seed := ")
            .append(dw(r.c.seed))
            .append(", Count := ")
            .append(r.c.pattern.count)
            .append(",\n         MsgLength := ")
            .append(r.msgLength)
            .append(", SampleCount := ")
            .append(r.sampleCount)
            .append(", RejectedCount := ")
            .append(r.rejectedCount)
            .append(", Crc := ")
            .append(dw(r.crc))
            .append(", WindowFirst := ")
            .append(window)
            .append(", WindowCount := ")
            .append(r.windows.size())
            .append(")")
            .append(i < rs.size() - 1 ? ",\n" : "\n");
        window += r.windows.size();
      }
      b.append("    ];\n\n");

      b.append("    Windows : ARRAY[1..WINDOW_COUNT] OF DWORD := [");
      int n = 0;
      for (RecordingResult r : rs) {
        for (long crc : r.windows) {
          b.append(n % 6 == 0 ? "\n        " : " ").append(dw(crc));
          n++;
          if (n < windowCount(rs)) {
            b.append(",");
          }
        }
      }
      b.append("\n    ];\n\n");

      b.append("    Cases : ARRAY[1..CASE_COUNT] OF TSF_VecStepCase := [\n");
      int step = 1;
      int golden = 1;
      for (int i = 0; i < cs.size(); i++) {
        StPatterns.StepCase c = cs.get(i);
        int gl = c.golden == null ? 0 : c.golden.length;
        b.append("        (Name := '")
            .append(c.name)
            .append("',\n         DevicePath := '")
            .append(c.def.devicePath)
            .append("',\n         Measurement := '")
            .append(c.def.measurement)
            .append("',\n         DataType := ")
            .append(c.def.dataType)
            .append(", TimeBlockSize := ")
            .append(c.def.timeBlockSize)
            .append(", TimeAreaShare := ")
            .append(c.def.timeAreaShare)
            .append(", MaxMessageSize := ")
            .append(c.def.maxMessageSize)
            .append(", BlockSize := ")
            .append(c.blockSize)
            .append(",\n         StepFirst := ")
            .append(step)
            .append(", StepCount := ")
            .append(c.steps.size())
            .append(", GoldenFirst := ")
            .append(gl == 0 ? 0 : golden)
            .append(", GoldenLength := ")
            .append(gl)
            .append(")")
            .append(i < cs.size() - 1 ? ",\n" : "\n");
        step += c.steps.size();
        golden += gl;
      }
      b.append("    ];\n\n");

      b.append("    Steps : ARRAY[1..STEP_COUNT] OF TSF_VecStep := [\n");
      int total = stepCount(cs);
      int k = 0;
      for (StPatterns.StepCase c : cs) {
        for (StPatterns.Step s : c.steps) {
          k++;
          b.append("        (Op := ")
              .append(s.op)
              .append(", VType := ")
              .append(s.vtype)
              .append(", Stamp := ")
              .append(lw(s.time))
              .append(", Bits := ")
              .append(lw(s.bits))
              .append(", Arg := ")
              .append(dw(s.arg))
              .append(", Result := ")
              .append(w(s.result))
              .append(",\n         State := ")
              .append(s.state)
              .append(", Busy := ")
              .append(bool(s.busy))
              .append(", Done := ")
              .append(bool(s.done))
              .append(", Error := ")
              .append(bool(s.error))
              .append(", ErrorID := ")
              .append(w(s.errorId))
              .append(", Full := ")
              .append(bool(s.full))
              .append(", RejectedCount := ")
              .append(s.rejectedCount)
              .append(", TimeOrderCount := ")
              .append(s.timeOrderCount)
              .append(", SampleCount := ")
              .append(s.sampleCount)
              .append(", MsgLength := ")
              .append(s.msgLength)
              .append(", Crc := ")
              .append(dw(s.crc))
              .append(")")
              .append(k < total ? ",\n" : "\n");
        }
      }
      b.append("    ];\n\n");

      b.append("    Golden : ARRAY[1..GOLDEN_COUNT] OF BYTE := [");
      int g = 0;
      int gc = goldenCount(cs);
      for (StPatterns.StepCase c : cs) {
        if (c.golden == null) {
          continue;
        }
        for (byte x : c.golden) {
          b.append(g % 12 == 0 ? "\n        " : " ")
              .append(String.format(Locale.ROOT, "16#%02X", x & 0xFF));
          g++;
          if (g < gc) {
            b.append(",");
          }
        }
      }
      b.append("\n    ];\n");
      b.append("END_VAR\n");
      return b.toString();
    }

    // ------------------------------------------------------------ Siemens

    static String siemens(List<RecordingResult> all, List<StPatterns.StepCase> cs) {
      List<RecordingResult> rs = forSiemens(all);
      // TIA external sources accept (* *) block comments
      StringBuilder b = new StringBuilder(header());
      b.append("DATA_BLOCK \"TSF_TestVectors\"\n");
      b.append("{ S7_Optimized_Access := 'TRUE' }\n");
      b.append("VERSION : 0.1\n");
      b.append("NON_RETAIN\n");
      b.append("   VAR\n");
      b.append("      Rec : Array[1..").append(rs.size()).append("] of \"TSF_VecRecording\";\n");
      b.append("      Windows : Array[1..").append(windowCount(rs)).append("] of DWord;\n");
      b.append("      Cases : Array[1..").append(cs.size()).append("] of \"TSF_VecStepCase\";\n");
      b.append("      Steps : Array[1..").append(stepCount(cs)).append("] of \"TSF_VecStep\";\n");
      b.append("      Golden : Array[1..").append(goldenCount(cs)).append("] of Byte;\n");
      b.append("   END_VAR\n\n");
      b.append("BEGIN\n");

      int window = 1;
      for (int i = 0; i < rs.size(); i++) {
        RecordingResult r = rs.get(i);
        String p = "   Rec[" + (i + 1) + "].";
        b.append(p).append("CaseName := '").append(r.c.name).append("';\n");
        b.append(p).append("Pattern := ").append(r.c.pattern.code).append(";\n");
        b.append(p).append("DataType := ").append(r.c.type.code()).append(";\n");
        b.append(p).append("BlockSize := ").append(r.c.blockSize).append(";\n");
        b.append(p).append("Seed := ").append(dw(r.c.seed)).append(";\n");
        b.append(p).append("Count := ").append(r.c.pattern.count).append(";\n");
        b.append(p).append("MsgLength := ").append(r.msgLength).append(";\n");
        b.append(p).append("SampleCount := ").append(r.sampleCount).append(";\n");
        b.append(p).append("RejectedCount := ").append(r.rejectedCount).append(";\n");
        b.append(p).append("Crc := ").append(dw(r.crc)).append(";\n");
        b.append(p).append("WindowFirst := ").append(window).append(";\n");
        b.append(p).append("WindowCount := ").append(r.windows.size()).append(";\n");
        window += r.windows.size();
      }
      int n = 1;
      for (RecordingResult r : rs) {
        for (long crc : r.windows) {
          b.append("   Windows[").append(n++).append("] := ").append(dw(crc)).append(";\n");
        }
      }

      int step = 1;
      int golden = 1;
      for (int i = 0; i < cs.size(); i++) {
        StPatterns.StepCase c = cs.get(i);
        int gl = c.golden == null ? 0 : c.golden.length;
        String p = "   Cases[" + (i + 1) + "].";
        b.append(p).append("CaseName := '").append(c.name).append("';\n");
        b.append(p).append("DevicePath := '").append(c.def.devicePath).append("';\n");
        b.append(p).append("Measurement := '").append(c.def.measurement).append("';\n");
        b.append(p).append("DataType := ").append(c.def.dataType).append(";\n");
        b.append(p).append("TimeBlockSize := ").append(c.def.timeBlockSize).append(";\n");
        b.append(p).append("TimeAreaShare := ").append(c.def.timeAreaShare).append(";\n");
        b.append(p).append("MaxMessageSize := ").append(c.def.maxMessageSize).append(";\n");
        b.append(p).append("BlockSize := ").append(c.blockSize).append(";\n");
        b.append(p).append("StepFirst := ").append(step).append(";\n");
        b.append(p).append("StepCount := ").append(c.steps.size()).append(";\n");
        b.append(p).append("GoldenFirst := ").append(gl == 0 ? 0 : golden).append(";\n");
        b.append(p).append("GoldenLength := ").append(gl).append(";\n");
        step += c.steps.size();
        golden += gl;
      }

      int k = 1;
      for (StPatterns.StepCase c : cs) {
        for (StPatterns.Step s : c.steps) {
          String p = "   Steps[" + k++ + "].";
          b.append(p).append("Op := ").append(s.op).append(";\n");
          b.append(p).append("VType := ").append(s.vtype).append(";\n");
          b.append(p).append("Stamp.Hi := ").append(dw(s.time >>> 32)).append(";\n");
          b.append(p).append("Stamp.Lo := ").append(dw(s.time)).append(";\n");
          b.append(p).append("Bits.Hi := ").append(dw(s.bits >>> 32)).append(";\n");
          b.append(p).append("Bits.Lo := ").append(dw(s.bits)).append(";\n");
          b.append(p).append("Arg := ").append(dw(s.arg)).append(";\n");
          b.append(p).append("Result := ").append(w(s.result)).append(";\n");
          b.append(p).append("State := ").append(s.state).append(";\n");
          b.append(p).append("Busy := ").append(bool(s.busy)).append(";\n");
          b.append(p).append("Done := ").append(bool(s.done)).append(";\n");
          b.append(p).append("Error := ").append(bool(s.error)).append(";\n");
          b.append(p).append("ErrorID := ").append(w(s.errorId)).append(";\n");
          b.append(p).append("Full := ").append(bool(s.full)).append(";\n");
          b.append(p).append("RejectedCount := ").append(s.rejectedCount).append(";\n");
          b.append(p).append("TimeOrderCount := ").append(s.timeOrderCount).append(";\n");
          b.append(p).append("SampleCount := ").append(s.sampleCount).append(";\n");
          b.append(p).append("MsgLength := ").append(s.msgLength).append(";\n");
          b.append(p).append("Crc := ").append(dw(s.crc)).append(";\n");
        }
      }

      int g = 1;
      for (StPatterns.StepCase c : cs) {
        if (c.golden == null) {
          continue;
        }
        for (byte x : c.golden) {
          b.append("   Golden[")
              .append(g++)
              .append("] := ")
              .append(String.format(Locale.ROOT, "16#%02X", x & 0xFF))
              .append(";\n");
        }
      }
      b.append("END_DATA_BLOCK\n");
      return b.toString();
    }
  }

  /** A locked writer refuses init with either block; message and state stay; release frees it. */
  @Test
  public void initIsRefusedWhileLocked() throws IOException {
    StPatterns.StepCase c = null;
    for (StPatterns.StepCase s : StPatterns.stepCases()) {
      if (s.name.equals("lock_init")) {
        c = s;
      }
    }
    assertTrue("lock_init exists", c != null);
    runSteps(c);
    int n = c.steps.size();
    StPatterns.Step locked = c.steps.get(n - 5);
    for (StPatterns.Step s : c.steps.subList(n - 4, n - 2)) {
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
    StPatterns.StepCase c = null;
    for (StPatterns.StepCase s : StPatterns.stepCases()) {
      if (s.name.equals("time_jump")) {
        c = s;
      }
    }
    assertTrue("time_jump exists", c != null);
    runSteps(c);
    // the appends: three accepted, equal time, earlier time, another refusal, a later one, busy
    int[] results = {0, 0, 0, 0x8203, 0x8203, 0x8204, 0, 0x8201};
    long[] timeOrder = {0, 0, 0, 1, 2, 2, 2, 2};
    long[] rejected = {0, 0, 0, 1, 2, 3, 3, 4};
    int k = 0;
    for (StPatterns.Step s : c.steps) {
      if (s.op == StPatterns.APPEND) {
        assertEquals("append " + k, results[k], s.result);
        assertEquals("append " + k, timeOrder[k], s.timeOrderCount);
        assertEquals("append " + k, rejected[k], s.rejectedCount);
        k++;
      }
    }
    assertEquals(results.length, k);
    StPatterns.Step last = c.steps.get(c.steps.size() - 1);
    assertEquals(StModel.OK, last.result);
    assertEquals(0, last.timeOrderCount);
    assertEquals(0, last.rejectedCount);
  }
}
