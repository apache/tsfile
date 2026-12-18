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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/** Aligned messages read back exactly with the standard readers. */
public class AlignedReaderCompatibilityTest {

  static final String DEVICE = "root.plc.d1";
  static final long T0 = 1765000000000L;

  static List<AlignedDefinition.Column> example() {
    return AlignedSizingTest.example().columns();
  }

  static List<AlignedDefinition.Column> allTypes() {
    List<AlignedDefinition.Column> list = new ArrayList<>();
    for (DataType t : DataType.values()) {
      list.add(new AlignedDefinition.Column("v_" + t.name().toLowerCase(), t));
    }
    return list;
  }

  /** Writes the rows into a block of {@code size} bytes, prepares and returns the message. */
  static byte[] message(Rows rows, int size) {
    byte[] block = new byte[size];
    AlignedBlock b = new AlignedBlock(block, rows.definition());
    rows.appendTo(b);
    assertEquals(PrepareResult.READY, b.prepare());
    return TestFiles.message(block, b);
  }

  static void check(String name, Rows rows, int size) throws Exception {
    File f = TestFiles.write("aligned-" + name, message(rows, size));
    AlignedCheck.verify(f, rows);
    // the standard writer's file of the same rows reads back the same
    File standard = AlignedCheck.writeStandard("aligned-" + name, rows);
    AlignedCheck.assertSameRows(
        "standard writer", AlignedCheck.readQuery(standard, rows), AlignedCheck.readQuery(f, rows));
  }

  static Object value(DataType t, Random rnd, int r, boolean noisy) {
    switch (t) {
      case BOOLEAN:
        return noisy ? rnd.nextBoolean() : (r / 50) % 2 == 0;
      case INT32:
        return noisy ? rnd.nextInt() : 1000 + r / 10;
      case INT64:
        return noisy ? rnd.nextLong() : 1_000_000L + r;
      case FLOAT:
        return noisy ? rnd.nextFloat() * 1000 : 20.0f + (r / 20) * 0.5f;
      case DOUBLE:
        return noisy ? rnd.nextGaussian() * 100 : 20.0 + (r / 20) * 0.25;
      default:
        throw new IllegalArgumentException(t.toString());
    }
  }

  /**
   * Appends generated rows until the block is full or {@code limit} rows are stored; returns the
   * accepted rows. {@code missingEvery} > 0 leaves values out at random (one in n).
   */
  static Rows fill(
      AlignedBlock block, Rows schema, int limit, boolean noisy, int missingEvery, long seed) {
    Random rnd = new Random(seed);
    Rows accepted = new Rows(schema.device, schema.columns);
    for (int r = 0; r < limit; r++) {
      long t = T0 + r * 100L + (noisy ? rnd.nextInt(7) - 3 : 0);
      Object[] row = new Object[schema.columnCount()];
      boolean any = false;
      for (int c = 1; c <= row.length; c++) {
        Object v = value(schema.type(c), rnd, r, noisy);
        if (missingEvery > 0 && rnd.nextInt(missingEvery) == 0) {
          v = null;
        }
        row[c - 1] = v;
        any |= v != null;
      }
      if (!any) {
        row[0] = value(schema.type(1), rnd, r, noisy);
      }
      AppendResult result = Rows.appendRow(block, t, row);
      if (result == AppendResult.REJECTED_FULL) {
        break;
      }
      assertEquals("row " + r, AppendResult.OK, result);
      accepted.add(t, row);
    }
    return accepted;
  }

  static void checkFilled(String name, Rows schema, int size, boolean noisy, int missingEvery)
      throws Exception {
    byte[] block = new byte[size];
    AlignedBlock b = new AlignedBlock(block, schema.definition());
    Rows rows = fill(b, schema, 1000, noisy, missingEvery, name.hashCode());
    assertTrue(name + ": rows accepted " + rows.size(), rows.size() >= 100);
    assertEquals(PrepareResult.READY, b.prepare());
    File f = TestFiles.write("aligned-" + name, TestFiles.message(block, b));
    AlignedCheck.verify(f, rows);
  }

  @Test
  public void threeColumns() throws Exception {
    Rows rows =
        new Rows(DEVICE, example())
            .add(1000, 20.5, 7, false)
            .add(1100, 21.5, 8, true)
            .add(1200, 22.5, 9, false);
    check("example", rows, 1024);
  }

  @Test
  public void everyTypeRegularAndNoisy() throws Exception {
    checkFilled("all-regular", new Rows(DEVICE, allTypes()), 16384, false, 0);
    checkFilled("all-noisy", new Rows(DEVICE, allTypes()), 16384, true, 0);
  }

  @Test
  public void missingValues() throws Exception {
    Rows rows =
        new Rows(DEVICE, example())
            .add(1000, null, 7, null)
            .add(1100, 21.5, 8, null)
            .add(1200, 22.5, null, null);
    check("gaps", rows, 1024);
    checkFilled("all-gaps", new Rows(DEVICE, allTypes()), 16384, true, 4);
  }

  @Test
  public void columnMissingInEveryRow() throws Exception {
    Rows rows = new Rows(DEVICE, example()).add(1000, 20.5, null, null).add(1100, null, 8, null);
    check("valve-empty", rows, 1024);
  }

  @Test
  public void oneColumn() throws Exception {
    Rows rows =
        new Rows(DEVICE, Arrays.asList(new AlignedDefinition.Column("temp", DataType.DOUBLE)))
            .add(1000, 20.5)
            .add(1100, 21.0);
    check("one-column", rows, 1024);
  }

  @Test
  public void specialValuesPerColumn() throws Exception {
    Rows rows =
        new Rows(DEVICE, allTypes())
            .add(1000, true, Integer.MIN_VALUE, Long.MIN_VALUE, Float.NaN, Double.NaN)
            .add(
                1001,
                false,
                Integer.MAX_VALUE,
                Long.MAX_VALUE,
                Float.intBitsToFloat(0x7fc00001),
                Double.longBitsToDouble(0x7ff8000000000001L))
            .add(1002, true, 0, 0L, Float.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY)
            .add(1003, null, -1, -1L, -0.0f, -0.0)
            .add(1004, false, null, null, Float.MIN_VALUE, Double.MIN_VALUE)
            .add(Long.MAX_VALUE, true, 1, 1L, null, Double.MAX_VALUE);
    check("special", rows, 2048);
  }
}
