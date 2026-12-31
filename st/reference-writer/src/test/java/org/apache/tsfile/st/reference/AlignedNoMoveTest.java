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

import java.util.Arrays;
import java.util.Random;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Prepare moves nothing: the time stream, every bitmap and the value bytes written so far stay
 * where they are; the heads are written anew, each ending where it ended before.
 */
public class AlignedNoMoveTest {

  static final String DEVICE = "root.plc.d1";

  private static void assertRange(String what, byte[] before, byte[] after, int from, int to) {
    assertTrue(what + ": empty range " + from + ".." + to, to > from);
    assertArrayEquals(
        what, Arrays.copyOfRange(before, from, to), Arrays.copyOfRange(after, from, to));
  }

  @Test
  public void recordedBytesStayInPlace() {
    AlignedDefinition def =
        new AlignedDefinition(DEVICE, AlignedReaderCompatibilityTest.allTypes(), 8, 0, 0, 0);
    byte[] block = new byte[8192];
    AlignedBlock a = new AlignedBlock(block, def);
    AlignedSizing.Areas areas = a.areas();
    Random rnd = new Random(31);
    // 27 rows = 3 closed TS_2DIFF blocks of 9 values (time, INT32, INT64)
    for (int r = 0; r < 27; r++) {
      Object[] row = new Object[5];
      for (int c = 1; c <= 5; c++) {
        row[c - 1] = AlignedReaderCompatibilityTest.value(def.column(c).dataType(), rnd, r, true);
      }
      assertEquals(AppendResult.OK, Rows.appendRow(a, 1000 + 100L * r + rnd.nextInt(5), row));
    }
    byte[] before = block.clone();
    int[] used = new int[6];
    for (int c = 1; c <= 5; c++) {
      used[c] = a.valueUsed(c);
    }
    assertEquals(PrepareResult.READY, a.prepare());

    int h = areas.headerEnd();
    // the file start, the time chunk header and the column heads are written anew at prepare,
    // each ending where it ended before (see HeadEncodingTest)
    assertRange("time stream", before, block, h, a.timeUsed());
    for (int c = 1; c <= 5; c++) {
      DataType t = def.column(c).dataType();
      int bitmap = areas.bitmapStart(c);
      assertRange(t + " bitmap", before, block, bitmap, bitmap + AlignedSizing.bitmapBytes(27));
      int v = areas.valueStart(c);
      switch (t) {
        case FLOAT:
        case DOUBLE:
          assertRange(t + " values", before, block, v, used[c] - 1);
          break;
        case BOOLEAN:
          assertRange(t + " values", before, block, v + 6, used[c] - 1);
          break;
        default:
          assertRange(t + " values", before, block, v, used[c]);
      }
    }

    Segment[] seg = a.messageSegments();
    assertEquals(12, seg.length);
    assertTrue(seg[0].start() >= 0 && seg[0].start() <= 6);
    for (int c = 1; c <= 5; c++) {
      int headSegment = seg[2 * c - 1].start();
      assertTrue(headSegment >= areas.headStart(c) && headSegment <= areas.headStart(c) + 6);
      assertEquals(areas.valueStart(c), seg[2 * c].start());
    }
    assertEquals(areas.tailStart(), seg[11].start());
  }

  @Test
  public void bitmapBytesAreWrittenWhole() {
    AlignedDefinition def = new AlignedDefinition(DEVICE, AlignedReaderCompatibilityTest.example());
    byte[] block = new byte[2048];
    Arrays.fill(block, (byte) 0xFF);
    AlignedBlock a = new AlignedBlock(block, def);
    for (int r = 0; r < 10; r++) {
      Double temp = r == 2 || r == 9 ? null : 20.0 + r;
      assertEquals(AppendResult.OK, Rows.appendRow(a, 1000 + r, new Object[] {temp, r, null}));
    }
    int temp = a.areas().bitmapStart(1);
    assertEquals(0xDF, block[temp] & 0xFF); // 1101 1111
    assertEquals(0x80, block[temp + 1] & 0xFF); // rows 8 (present), 9 (missing), rest unused
    int count = a.areas().bitmapStart(2);
    assertEquals(0xFF, block[count] & 0xFF);
    assertEquals(0xC0, block[count + 1] & 0xFF);
    int valve = a.areas().bitmapStart(3);
    assertEquals(0x00, block[valve] & 0xFF);
    assertEquals(0x00, block[valve + 1] & 0xFF);
  }
}
