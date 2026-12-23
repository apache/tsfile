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
import java.util.Collections;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class AlignedSizingTest {

  static final String DEVICE = "root.plc.d1";

  /** The three-column example: temp DOUBLE, count INT32, valve BOOLEAN. */
  static AlignedDefinition example() {
    return new AlignedDefinition(
        DEVICE,
        Arrays.asList(
            new AlignedDefinition.Column("temp", DataType.DOUBLE),
            new AlignedDefinition.Column("count", DataType.INT32),
            new AlignedDefinition.Column("valve", DataType.BOOLEAN)));
  }

  @Test
  public void fixedParts() {
    AlignedDefinition d = example();
    // magic 6, version, chunk group marker, device id 13 (1 + 9 + 3), time chunk header 14
    assertEquals(35, AlignedSizing.fileStartSize(d));
    // marker, zstr, data size 3, type/compression/encoding 3, page sizes 6, row count 4
    assertEquals(22, AlignedSizing.columnHeadSize(d, 1));
    assertEquals(23, AlignedSizing.columnHeadSize(d, 2));
    assertEquals(23, AlignedSizing.columnHeadSize(d, 3));
    // separator, time entry 32, temp 76, count 61, valve 47, index node 19, file metadata 41,
    // table schemas, metaOffset, size, magic 19
    assertEquals(296, AlignedSizing.tailReserve(d));
  }

  @Test
  public void bitmapBytesAndAutomaticRows() {
    assertEquals(1, AlignedSizing.bitmapBytes(1));
    assertEquals(1, AlignedSizing.bitmapBytes(8));
    assertEquals(2, AlignedSizing.bitmapBytes(9));
    assertEquals(125, AlignedSizing.bitmapBytes(1000));
    // 8 x D / (8 + 9 x N)
    assertEquals(800, AlignedSizing.autoMaxRows(1700, 3)); // 8 * 1700 / (2 + 15)
    assertEquals(8 * 4000 / 7, AlignedSizing.autoMaxRows(4000, 1));
  }

  @Test
  public void oneColumnSplitsLikeTheSingleSeriesShares() {
    for (DataType t : DataType.values()) {
      for (int dataSpace : new int[] {1500, 3900, 16000, 65000, 65537}) {
        int[] areas =
            AlignedSizing.split(
                dataSpace,
                AlignedDefinition.DEFAULT_TIME_WEIGHT,
                new int[] {AlignedDefinition.defaultWeight(t)});
        int singleTime = (int) ((long) dataSpace * t.defaultTimeAreaShare() / 100);
        assertEquals(t + " " + dataSpace, singleTime, areas[0]);
        assertEquals(t + " " + dataSpace, dataSpace - singleTime, areas[1]);
      }
    }
  }

  @Test
  public void splitGivesTheRemainderToTheLastArea() {
    int[] areas = AlignedSizing.split(1001, 12, new int[] {8, 12, 4});
    // 1001 * 12 / 36 = 333, * 8 / 36 = 222, * 12 / 36 = 333, rest 113
    assertEquals(333, areas[0]);
    assertEquals(222, areas[1]);
    assertEquals(333, areas[2]);
    assertEquals(113, areas[3]);
    assertEquals(1001, areas[0] + areas[1] + areas[2] + areas[3]);
  }

  @Test
  public void areasAreContiguousAndFillTheUsableBlock() {
    AlignedDefinition d = example();
    AlignedSizing.Areas a = AlignedSizing.areas(d, 4096);
    int fixed = 35 + 22 + 23 + 23 + 296;
    int rows = AlignedSizing.autoMaxRows(4096 - fixed, 3);
    assertEquals(rows, a.maxRows());
    assertEquals(35, a.headerEnd());
    int pos = a.timeLimit();
    for (int c = 1; c <= 3; c++) {
      assertEquals("head " + c, pos, a.headStart(c));
      assertEquals(
          "bitmap " + c, a.headStart(c) + AlignedSizing.columnHeadSize(d, c), a.bitmapStart(c));
      assertEquals(
          "values " + c, a.bitmapStart(c) + AlignedSizing.bitmapBytes(rows), a.valueStart(c));
      assertTrue(a.valueLimit(c) > a.valueStart(c));
      pos = a.valueLimit(c);
    }
    assertEquals(pos, a.tailStart());
    assertEquals(4096 - 296, a.tailStart());
    // per stream: the largest block size whose open block needs at most half of its area
    assertEquals(AlignedSizing.blockSizeFor(a.timeLimit() - a.headerEnd(), 8), a.timeBlockSize());
    assertEquals(AlignedSizing.blockSizeFor(a.valueLimit(2) - a.valueStart(2), 4), a.blockSize(2));
  }

  @Test
  public void automaticBlockSizePerArea() {
    assertEquals(128, AlignedSizing.blockSizeFor(2048, 8));
    assertEquals(64, AlignedSizing.blockSizeFor(2047, 8));
    assertEquals(64, AlignedSizing.blockSizeFor(1024, 8));
    assertEquals(32, AlignedSizing.blockSizeFor(512, 8));
    assertEquals(16, AlignedSizing.blockSizeFor(256, 8));
    assertEquals(8, AlignedSizing.blockSizeFor(255, 8));
    assertEquals(8, AlignedSizing.blockSizeFor(100, 8));
    assertEquals(128, AlignedSizing.blockSizeFor(1024, 4));
    // automatic: every TS_2DIFF stream follows the rule for its own area
    AlignedDefinition all =
        new AlignedDefinition(DEVICE, AlignedReaderCompatibilityTest.allTypes());
    for (int size : new int[] {2048, 4096, 10240, 65536}) {
      AlignedSizing.Areas a = AlignedSizing.areas(all, size);
      assertEquals(AlignedSizing.blockSizeFor(a.timeLimit() - a.headerEnd(), 8), a.timeBlockSize());
      for (int c = 1; c <= all.columnCount(); c++) {
        DataType t = all.column(c).dataType();
        int expected =
            t == DataType.INT32 || t == DataType.INT64
                ? AlignedSizing.blockSizeFor(
                    a.valueLimit(c) - a.valueStart(c), t == DataType.INT32 ? 4 : 8)
                : 0;
        assertEquals(t + " " + size, expected, a.blockSize(c));
      }
    }
    // a set block size applies to every stream
    AlignedDefinition set = new AlignedDefinition(DEVICE, example().columns(), 16, 0, 0, 0);
    assertEquals(16, AlignedSizing.areas(set, 65536).timeBlockSize());
    assertEquals(16, AlignedSizing.areas(set, 65536).blockSize(2));
  }

  @Test
  public void maximumMessageSizeLimitsTheLayout() {
    AlignedDefinition d =
        new AlignedDefinition(
            DEVICE,
            Collections.singletonList(new AlignedDefinition.Column("v", DataType.DOUBLE)),
            0,
            0,
            0,
            2000);
    assertEquals(2000 - AlignedSizing.tailReserve(d), AlignedSizing.areas(d, 16384).tailStart());
    // the block size follows the time area of the 2000-byte message, not the 16 KB block
    AlignedSizing.Areas a = AlignedSizing.areas(d, 16384);
    assertTrue(a.timeLimit() - a.headerEnd() < 1024);
    assertEquals(32, a.timeBlockSize());
  }

  @Test
  public void refusesTooSmallBlocksAndTooManyRows() {
    AlignedDefinition d = example();
    assertThrows(IllegalArgumentException.class, () -> AlignedSizing.areas(d, 400));
    AlignedDefinition rows = new AlignedDefinition(DEVICE, example().columns(), 0, 0, 30000, 0);
    assertThrows(IllegalArgumentException.class, () -> AlignedSizing.areas(rows, 4096));
    AlignedDefinition fewRows = new AlignedDefinition(DEVICE, example().columns(), 0, 0, 100, 0);
    assertEquals(100, AlignedSizing.areas(fewRows, 4096).maxRows());
  }

  /** 16 INT32 columns s0..s15 with the given row limit. */
  static AlignedDefinition sixteenInts(int maxRows) {
    java.util.List<AlignedDefinition.Column> columns = new java.util.ArrayList<>();
    for (int c = 0; c < 16; c++) {
      columns.add(new AlignedDefinition.Column("s" + c, DataType.INT32));
    }
    return new AlignedDefinition(DEVICE, columns, 0, 0, maxRows, 0);
  }

  /** A row limit whose bitmaps exceed the block is refused, not wrapped to a positive space. */
  @Test
  public void hugeRowLimitIsRefused() {
    assertThrows(
        IllegalArgumentException.class,
        () -> new AlignedBlock(new byte[4096], sixteenInts(2_000_000_000)));
  }

  @Test
  public void bitmapBytesNearTheIntLimit() {
    assertEquals(268_435_456, AlignedSizing.bitmapBytes(Integer.MAX_VALUE));
    assertEquals(268_435_456, AlignedSizing.bitmapBytes(Integer.MAX_VALUE - 3));
    assertEquals(268_435_455, AlignedSizing.bitmapBytes(Integer.MAX_VALUE - 8));
  }

  /** Large row limits fail only with IllegalArgumentException (no wrap, no other exception). */
  @Test
  public void largeRowLimitsOnlyFailWithIllegalArgument() {
    for (long rows = 1_000; rows <= Integer.MAX_VALUE; rows = rows * 3 + 1) {
      for (long r : new long[] {rows, Integer.MAX_VALUE - rows % 8}) {
        try {
          new AlignedBlock(new byte[4096], sixteenInts((int) r));
          assertTrue("accepted " + r, r * 16 / 8 < 4096);
        } catch (IllegalArgumentException expected) {
          // refused: fine
        }
      }
    }
  }
}
