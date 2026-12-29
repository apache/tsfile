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

import org.junit.Assume;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Random;

/**
 * Evaluates the automatic row limit (and compares aligned with single-series blocks). Runs only
 * with {@code -Daligned.evaluate=true}; prints its tables. The rule assumes {@code tb} bytes per
 * row for the time column and {@code vb} bytes per value: {@code MaxRows = 8 D / (8 (tb + vb N) +
 * N)}; for every scenario the optimum is the largest row count any explicit limit reaches.
 */
public class AlignedSizingEvaluationTest {

  static final String DEVICE = "root.plc.d1";
  static final int[] SIZES = {2048, 4096, 10240, 16384, 65536};

  static List<AlignedDefinition.Column> mix(DataType... types) {
    List<AlignedDefinition.Column> list = new ArrayList<>();
    for (int i = 0; i < types.length; i++) {
      list.add(new AlignedDefinition.Column("m" + i, types[i]));
    }
    return list;
  }

  static final List<List<AlignedDefinition.Column>> MIXES =
      Arrays.asList(
          mix(DataType.DOUBLE, DataType.BOOLEAN),
          mix(DataType.DOUBLE, DataType.DOUBLE, DataType.INT32, DataType.BOOLEAN),
          mix(
              DataType.BOOLEAN,
              DataType.BOOLEAN,
              DataType.INT32,
              DataType.INT32,
              DataType.INT64,
              DataType.INT64,
              DataType.DOUBLE,
              DataType.DOUBLE));

  /** Value of a pattern: "typical" (one step per minute at 1 s) or "noisy" (random). */
  static Object value(DataType t, int r, boolean noisy, Random rnd) {
    if (noisy) {
      return AlignedReaderCompatibilityTest.value(t, rnd, r, true);
    }
    int step = r / 60;
    switch (t) {
      case BOOLEAN:
        return step % 2 == 0;
      case INT32:
        return 1000 + step;
      case INT64:
        return 1_000_000L + step;
      case FLOAT:
        return 20.0f + step * 0.5f;
      default:
        return 20.0 + step * 0.25;
    }
  }

  /** Rows a block of {@code size} bytes accepts with the given row limit (0 = automatic). */
  static int rows(
      List<AlignedDefinition.Column> cols, int size, int maxRows, boolean noisy, int jitterMs) {
    return rows(cols, size, 0, maxRows, noisy, jitterMs);
  }

  static int rows(
      List<AlignedDefinition.Column> cols,
      int size,
      int timeWeight,
      int maxRows,
      boolean noisy,
      int jitterMs) {
    AlignedDefinition def = new AlignedDefinition(DEVICE, cols, 0, timeWeight, maxRows, 0);
    AlignedBlock a;
    try {
      a = new AlignedBlock(new byte[size], def);
    } catch (IllegalArgumentException e) {
      return 0;
    }
    Random rnd = new Random(42);
    Object[] row = new Object[cols.size()];
    for (int r = 0; ; r++) {
      for (int c = 0; c < row.length; c++) {
        row[c] = value(cols.get(c).dataType(), r, noisy, rnd);
      }
      long t = 1_765_000_000_000L + r * 1000L + (jitterMs > 0 ? rnd.nextInt(2 * jitterMs + 1) : 0);
      if (Rows.appendRow(a, t, row) != AppendResult.OK) {
        return r;
      }
    }
  }

  /** Largest row count any explicit limit reaches (rows(m) = m up to the optimum, then falls). */
  static int optimum(List<AlignedDefinition.Column> cols, int size, boolean noisy) {
    int lo = 1;
    int hi = 8 * size;
    while (lo < hi) {
      int mid = (lo + hi + 1) >>> 1;
      if (rows(cols, size, mid, noisy, 0) >= mid) {
        lo = mid;
      } else {
        hi = mid - 1;
      }
    }
    return Math.max(rows(cols, size, lo, noisy, 0), rows(cols, size, lo + 1, noisy, 0));
  }

  static int ruleRows(int space, int n, double tb, double vb) {
    return (int) (8.0 * space / (8 * (tb + vb * n) + n));
  }

  /** Space after the fixed parts (what the automatic rule sees). */
  static int space(List<AlignedDefinition.Column> cols, int size) {
    AlignedDefinition def = new AlignedDefinition(DEVICE, cols);
    int fixed = AlignedSizing.fileStartSize(def) + AlignedSizing.tailReserve(def);
    for (int c = 1; c <= cols.size(); c++) {
      fixed += AlignedSizing.columnHeadSize(def, c);
    }
    return size - fixed;
  }

  @Test
  public void evaluateRowLimitRule() {
    Assume.assumeTrue(Boolean.getBoolean("aligned.evaluate"));
    double[] tbs = {0.25, 0.5, 1};
    double[] vbs = {0.25, 0.5, 1, 2};
    double[][] worst = new double[tbs.length][vbs.length];
    for (double[] w : worst) {
      Arrays.fill(w, 1.0);
    }
    StringBuilder table = new StringBuilder("mix size pattern optimum | rows(tb,vb)...\n");
    for (List<AlignedDefinition.Column> cols : MIXES) {
      for (int size : SIZES) {
        for (boolean noisy : new boolean[] {false, true}) {
          int opt = optimum(cols, size, noisy);
          table
              .append(cols.size())
              .append(' ')
              .append(size)
              .append(noisy ? " noisy " : " typical ");
          table.append(opt).append(" |");
          for (int i = 0; i < tbs.length; i++) {
            for (int j = 0; j < vbs.length; j++) {
              int m = ruleRows(space(cols, size), cols.size(), tbs[i], vbs[j]);
              int got = rows(cols, size, Math.max(1, m), noisy, 0);
              double ratio = opt == 0 ? 1 : (double) got / opt;
              worst[i][j] = Math.min(worst[i][j], ratio);
              table.append(' ').append(got);
            }
          }
          table.append('\n');
        }
      }
    }
    System.out.println(table);
    StringBuilder summary = new StringBuilder("worst ratio to optimum:\n");
    for (int i = 0; i < tbs.length; i++) {
      for (int j = 0; j < vbs.length; j++) {
        summary.append(
            String.format(Locale.ROOT, "tb=%.2f vb=%.2f: %.3f%n", tbs[i], vbs[j], worst[i][j]));
      }
    }
    System.out.println(summary);
  }

  /** Time weight 6, 12 (default) and 24 with the automatic row limit; ratio to the best of them. */
  @Test
  public void evaluateTimeWeight() {
    Assume.assumeTrue(Boolean.getBoolean("aligned.evaluate"));
    int[] weights = {6, 12, 24};
    double[] worst = {1, 1, 1};
    StringBuilder out = new StringBuilder("time weight 6 / 12 / 24 (automatic row limit):\n");
    for (List<AlignedDefinition.Column> cols : MIXES) {
      for (int size : SIZES) {
        for (boolean noisy : new boolean[] {false, true}) {
          int[] got = new int[3];
          int best = 0;
          for (int i = 0; i < 3; i++) {
            got[i] = rows(cols, size, weights[i], 0, noisy, 0);
            best = Math.max(best, got[i]);
          }
          for (int i = 0; i < 3; i++) {
            worst[i] = Math.min(worst[i], best == 0 ? 1 : (double) got[i] / best);
          }
          out.append(
              String.format(
                  Locale.ROOT,
                  "%d %d %s: %d %d %d%n",
                  cols.size(),
                  size,
                  noisy ? "noisy" : "typical",
                  got[0],
                  got[1],
                  got[2]));
        }
      }
    }
    out.append(
        String.format(Locale.ROOT, "worst ratio: %.3f %.3f %.3f%n", worst[0], worst[1], worst[2]));
    System.out.println(out);
  }

  /** SC-004: 4 DOUBLE, slowly changing values; 16 KB aligned against 4 x 4 KB single-series. */
  @Test
  public void compareWithSingleSeries() {
    Assume.assumeTrue(Boolean.getBoolean("aligned.evaluate"));
    List<AlignedDefinition.Column> cols =
        mix(DataType.DOUBLE, DataType.DOUBLE, DataType.DOUBLE, DataType.DOUBLE);
    StringBuilder out = new StringBuilder("SC-004 (4 DOUBLE, 1 s, one step per minute):\n");
    for (int jitter : new int[] {0, 3}) {
      int aligned = rows(cols, 16384, 0, false, jitter);
      int alignedOpt = jitter == 0 ? optimum(cols, 16384, false) : aligned;
      int single = Integer.MAX_VALUE;
      for (int s = 0; s < 4; s++) {
        SeriesBlock b =
            new SeriesBlock(new byte[4096], new SeriesDefinition(DEVICE, "m" + s, DataType.DOUBLE));
        Random rnd = new Random(42);
        int r = 0;
        while (true) {
          long t = 1_765_000_000_000L + r * 1000L + (jitter > 0 ? rnd.nextInt(2 * jitter + 1) : 0);
          if (b.append(t, (double) (Double) value(DataType.DOUBLE, r, false, rnd))
              != AppendResult.OK) {
            break;
          }
          r++;
        }
        single = Math.min(single, r);
      }
      out.append(
          String.format(
              Locale.ROOT,
              "jitter %d ms: aligned %d rows (optimum %d), single-series %d rows each: %.0f %%%n",
              jitter,
              aligned,
              alignedOpt,
              single,
              100.0 * aligned / single));
    }
    System.out.println(out);
  }

  /** Value of row {@code r} (one per second) of column {@code c}. */
  interface Values {
    Object value(DataType t, int c, int r);
  }

  /** Rows a block accepts with the given row limit (0 = automatic) and values. */
  static int rowsWith(List<AlignedDefinition.Column> cols, int size, int maxRows, Values v) {
    AlignedBlock a;
    try {
      a = new AlignedBlock(new byte[size], new AlignedDefinition(DEVICE, cols, 0, 0, maxRows, 0));
    } catch (IllegalArgumentException e) {
      return 0;
    }
    Object[] row = new Object[cols.size()];
    for (int r = 0; ; r++) {
      for (int c = 0; c < row.length; c++) {
        row[c] = v.value(cols.get(c).dataType(), c, r);
      }
      if (Rows.appendRow(a, 1_765_000_000_000L + r * 1000L, row) != AppendResult.OK) {
        return r;
      }
    }
  }

  static int optimumWith(List<AlignedDefinition.Column> cols, int size, Values v) {
    int lo = 1;
    int hi = 8 * size;
    while (lo < hi) {
      int mid = (lo + hi + 1) >>> 1;
      if (rowsWith(cols, size, mid, v) >= mid) {
        lo = mid;
      } else {
        hi = mid - 1;
      }
    }
    return Math.max(rowsWith(cols, size, lo, v), rowsWith(cols, size, lo + 1, v));
  }

  /**
   * Highly compressible data, where the automatic row limit stays well under the best one: eight
   * BOOLEAN columns changing once a minute (a review case), constant INT32 and INT64 columns and
   * rarely changing FLOAT columns, at regular one-second timestamps.
   */
  @Test
  public void evaluateCompressibleData() {
    Assume.assumeTrue(Boolean.getBoolean("aligned.evaluate"));
    Values minuteBits = (t, c, r) -> ((r / 60 + c) % 2) == 0;
    Values constant =
        (t, c, r) ->
            t == DataType.INT32
                ? (Object) (1000 + c)
                : t == DataType.INT64 ? (Object) (1_000_000L + c) : 20.0f;
    Values hourly = (t, c, r) -> 20.0f + (r / 3600 + c) * 0.5f;
    Object[][] cases = {
      {
        "8 BOOLEAN, change once a minute",
        mix(
            DataType.BOOLEAN,
            DataType.BOOLEAN,
            DataType.BOOLEAN,
            DataType.BOOLEAN,
            DataType.BOOLEAN,
            DataType.BOOLEAN,
            DataType.BOOLEAN,
            DataType.BOOLEAN),
        minuteBits
      },
      {
        "4 INT32 constant",
        mix(DataType.INT32, DataType.INT32, DataType.INT32, DataType.INT32),
        constant
      },
      {
        "2 INT32 + 2 INT64 constant",
        mix(DataType.INT32, DataType.INT32, DataType.INT64, DataType.INT64),
        constant
      },
      {
        "4 FLOAT, change once an hour",
        mix(DataType.FLOAT, DataType.FLOAT, DataType.FLOAT, DataType.FLOAT),
        hourly
      },
    };
    StringBuilder table = new StringBuilder("case size automatic best ratio\n");
    for (Object[] c : cases) {
      @SuppressWarnings("unchecked")
      List<AlignedDefinition.Column> cols = (List<AlignedDefinition.Column>) c[1];
      for (int size : new int[] {4096, 16384, 65536}) {
        int auto = rowsWith(cols, size, 0, (Values) c[2]);
        int best = optimumWith(cols, size, (Values) c[2]);
        table.append(
            String.format(
                Locale.ROOT, "%s %d %d %d %.3f%n", c[0], size, auto, best, (double) auto / best));
      }
    }
    System.out.println(table);
  }
}
