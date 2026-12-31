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
import java.util.Arrays;
import java.util.List;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/** The recording lifecycle of an aligned block; rows are stored whole or not at all. */
public class AlignedLifecycleTest {

  private static final String DEVICE = "root.plc.d1";

  private static List<AlignedDefinition.Column> example() {
    return AlignedReaderCompatibilityTest.example();
  }

  private static AlignedBlock aligned(byte[] block) {
    return new AlignedBlock(block, new AlignedDefinition(DEVICE, example()));
  }

  private static Rows rows(long t0, int n) {
    Rows rows = new Rows(DEVICE, example());
    for (int i = 0; i < n; i++) {
      rows.add(t0 + 100L * i, 20.0 + i * 0.25, i, i % 3 == 0);
    }
    return rows;
  }

  @Test
  public void recordReleaseRecord() throws Exception {
    byte[] block = new byte[4096];
    AlignedBlock a = aligned(block);
    Rows first = rows(1000, 50);
    first.appendTo(a);
    int[] starts = segmentStarts(a);
    AlignedCheck.verify(TestFiles.write("aligned-lifecycle-1", TestFiles.message(block, a)), first);
    a.lock();
    a.release();
    assertTrue(a.status().done());
    assertEquals(State.RECORDING, a.status().state());
    assertEquals(0, a.status().sampleCount());
    // the new file uses the same areas
    Rows second = new Rows(DEVICE, example());
    for (int i = 0; i < 20; i++) {
      second.add(
          2_000_000_000_000L + i * 500L, i % 2 == 0 ? null : i * 0.5, i, i == 5 ? true : null);
    }
    second.appendTo(a);
    assertArrayEquals(starts, segmentStarts(a));
    AlignedCheck.verify(
        TestFiles.write("aligned-lifecycle-2", TestFiles.message(block, a)), second);
  }

  /** Prepares and returns the start of every segment (columns with values only). */
  private static int[] segmentStarts(AlignedBlock a) {
    assertEquals(PrepareResult.READY, a.prepare());
    return Arrays.stream(a.messageSegments()).mapToInt(Segment::start).toArray();
  }

  @Test
  public void rowIsRejectedWholeWhenOneValueAreaIsFull() throws Exception {
    // DOUBLE gets little space: noisy values fill it long before the others
    AlignedDefinition def =
        new AlignedDefinition(
            DEVICE,
            Arrays.asList(
                new AlignedDefinition.Column("temp", DataType.DOUBLE, 1),
                new AlignedDefinition.Column("count", DataType.INT32, 40),
                new AlignedDefinition.Column("valve", DataType.BOOLEAN, 40)),
            0,
            0,
            0,
            0);
    byte[] block = new byte[4096];
    AlignedBlock a = new AlignedBlock(block, def);
    Rows accepted = new Rows(DEVICE, def.columns());
    java.util.Random rnd = new java.util.Random(7);
    int r = 0;
    AppendResult result;
    do {
      Object[] row = {rnd.nextGaussian() * 1e6, r, r % 2 == 0};
      result = Rows.appendRow(a, 1000 + 100L * r, row);
      if (result == AppendResult.OK) {
        accepted.add(1000 + 100L * r, row);
      }
      r++;
    } while (result == AppendResult.OK);
    assertEquals(AppendResult.REJECTED_FULL, result);
    assertTrue(a.status().full());
    assertEquals(1, a.status().rejectedCount());
    // the count and valve areas still have room: a row without temp fits, one with temp does not
    byte[] before = block.clone();
    assertEquals(
        AppendResult.REJECTED_FULL, Rows.appendRow(a, 9_000_000, new Object[] {1.5, 1, true}));
    assertArrayEquals("nothing stored", before, block);
    assertEquals(AppendResult.OK, Rows.appendRow(a, 9_000_001, new Object[] {null, 1, true}));
    accepted.add(9_000_001, null, 1, true);
    assertEquals(accepted.size(), a.status().sampleCount());
    assertEquals(2, a.status().rejectedCount());
    assertEquals(PrepareResult.READY, a.prepare());
    AlignedCheck.verify(TestFiles.write("aligned-full", TestFiles.message(block, a)), accepted);
  }

  @Test
  public void rowLimitMakesTheBlockFull() throws Exception {
    AlignedDefinition def = new AlignedDefinition(DEVICE, example(), 0, 0, 10, 0);
    byte[] block = new byte[4096];
    AlignedBlock a = new AlignedBlock(block, def);
    Rows ten = rows(1000, 10);
    ten.appendTo(a);
    assertEquals(100, a.status().fillLevel());
    assertEquals(AppendResult.REJECTED_FULL, Rows.appendRow(a, 5000, new Object[] {1.0, 1, true}));
    assertTrue(a.status().full());
    assertEquals(PrepareResult.READY, a.prepare());
    AlignedCheck.verify(TestFiles.write("aligned-row-limit", TestFiles.message(block, a)), ten);
  }

  @Test
  public void emptyRowAndTimeOrderAreRejected() {
    AlignedBlock a = aligned(new byte[4096]);
    assertEquals(AppendResult.REJECTED_EMPTY_ROW, a.appendRow(1000));
    assertEquals(1, a.status().rejectedCount());
    assertEquals(AppendResult.OK, Rows.appendRow(a, 1000, new Object[] {1.0, null, null}));
    assertEquals(
        AppendResult.REJECTED_TIME_ORDER, Rows.appendRow(a, 1000, new Object[] {2.0, 2, null}));
    assertEquals(
        AppendResult.REJECTED_TIME_ORDER, Rows.appendRow(a, 999, new Object[] {2.0, 2, null}));
    assertEquals(3, a.status().rejectedCount());
    assertEquals(1, a.status().sampleCount());
    // the rejected rows' staged values were cleared: an empty row is still empty
    assertEquals(AppendResult.REJECTED_EMPTY_ROW, a.appendRow(1001));
    assertFalse(a.status().full());
  }

  /** Rows refused for their time are counted on their own, and also in the rejected count. */
  @Test
  public void timeOrderRejectionsAreCountedSeparately() {
    AlignedBlock a = aligned(new byte[4096]);
    assertEquals(AppendResult.OK, Rows.appendRow(a, 1000, new Object[] {1.0, null, null}));
    assertEquals(0, a.status().timeOrderCount());
    assertEquals(
        AppendResult.REJECTED_TIME_ORDER, Rows.appendRow(a, 1000, new Object[] {2.0, 2, null}));
    assertEquals(1, a.status().timeOrderCount());
    assertEquals(
        AppendResult.REJECTED_TIME_ORDER, Rows.appendRow(a, 999, new Object[] {2.0, 2, null}));
    assertEquals(2, a.status().timeOrderCount());
    assertEquals(AppendResult.REJECTED_EMPTY_ROW, a.appendRow(1001));
    assertEquals(2, a.status().timeOrderCount());
    assertEquals(3, a.status().rejectedCount());
    assertEquals(AppendResult.OK, Rows.appendRow(a, 1001, new Object[] {3.0, 3, null}));
    assertEquals(2, a.status().timeOrderCount());
    assertEquals(3, a.status().rejectedCount());
  }

  @Test
  public void refusedSetsDoNotChangeTheStagedRow() throws Exception {
    byte[] block = new byte[4096];
    AlignedBlock a = aligned(block);
    assertEquals(SetResult.OK, a.set(1, 20.5));
    assertEquals(SetResult.REJECTED_TYPE, a.set(1, 7));
    assertEquals(SetResult.REJECTED_TYPE, a.set(2, 7L));
    assertEquals(SetResult.REJECTED_TYPE, a.set(3, 1.0f));
    assertEquals(SetResult.REJECTED_COLUMN, a.set(0, 1.0));
    assertEquals(SetResult.REJECTED_COLUMN, a.set(4, true));
    assertEquals(SetResult.OK, a.set(2, 7));
    assertEquals(SetResult.OK, a.set(2, 8)); // the last value counts
    assertEquals(AppendResult.OK, a.appendRow(1000));
    assertEquals(0, a.status().rejectedCount());
    assertEquals(PrepareResult.READY, a.prepare());
    Rows expected = new Rows(DEVICE, example()).add(1000, 20.5, 8, null);
    AlignedCheck.verify(TestFiles.write("aligned-staging", TestFiles.message(block, a)), expected);
  }

  @Test
  public void busyRejectsAndChangesNothing() {
    byte[] block = new byte[4096];
    AlignedBlock a = aligned(block);
    rows(1000, 10).appendTo(a);
    assertEquals(PrepareResult.READY, a.prepare());
    byte[] copy = block.clone();
    assertEquals(SetResult.REJECTED_BUSY, a.set(1, 1.0));
    assertEquals(AppendResult.REJECTED_BUSY, a.appendRow(9_000_000));
    assertEquals(1, a.status().rejectedCount());
    assertTrue(a.status().busy());
    a.lock();
    assertEquals(AppendResult.REJECTED_BUSY, a.appendRow(9_000_001));
    assertEquals(2, a.status().rejectedCount());
    assertArrayEquals(copy, block);
    assertEquals(PrepareResult.NOT_RECORDING, a.prepare());
  }

  @Test
  public void nothingRecordedAndUnlock() throws Exception {
    byte[] block = new byte[4096];
    AlignedBlock a = aligned(block);
    assertEquals(PrepareResult.NOTHING_RECORDED, a.prepare());
    Rows rows = rows(1000, 5);
    rows.appendTo(a);
    assertEquals(PrepareResult.READY, a.prepare());
    byte[] message = TestFiles.message(block, a);
    a.lock();
    a.unlock();
    assertEquals(State.PREPARED, a.status().state());
    assertEquals(State.PREPARED, a.status().state());
    assertArrayEquals(message, TestFiles.message(block, a));
    a.lock();
    a.release();
    assertTrue(a.status().done());
    assertThrows(IllegalStateException.class, a::lock);
    File f = TestFiles.write("aligned-unlock", message);
    AlignedCheck.verify(f, rows);
  }

  @Test
  public void acceptedPlusRejectedEqualsCalls() {
    AlignedBlock a =
        new AlignedBlock(new byte[1024], new AlignedDefinition(DEVICE, example(), 0, 0, 0, 0));
    java.util.Random rnd = new java.util.Random(3);
    int calls = 0;
    long t = 1000;
    for (int i = 0; i < 2000; i++) {
      Object[] row = {
        rnd.nextInt(5) == 0 ? null : rnd.nextGaussian(),
        rnd.nextInt(5) == 0 ? null : rnd.nextInt(),
        rnd.nextInt(5) == 0 ? null : rnd.nextBoolean()
      };
      t += rnd.nextInt(10) == 0 ? -50 : 100;
      for (int c = 1; c <= 3; c++) {
        if (row[c - 1] != null) {
          Rows.set(a, c, row[c - 1]);
        }
      }
      a.appendRow(t);
      calls++;
    }
    Status s = a.status();
    assertEquals(calls, s.sampleCount() + s.rejectedCount());
    assertTrue(s.full());
  }
}
