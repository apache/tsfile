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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Prepare moves nothing. Closed TS_2DIFF blocks and the value bytes written so far stay where they
 * are; prepare only closes the open block, ends the value stream, writes the head with its sizes
 * (ending where the time stream starts) and the tail.
 */
public class NoMoveTest {

  @Test
  public void recordedBytesStayInPlace() {
    for (DataType t : DataType.values()) {
      SeriesDefinition def = new SeriesDefinition("root.plc.d1", "temp", t, 8, 0, 0);
      byte[] block = new byte[8192];
      SeriesBlock s = new SeriesBlock(block, def);
      // 3 closed time blocks of 9 samples, then an open one with 4 samples
      Samples.noisy(t, 31, 9).appendTo(s);
      byte[] before = block.clone();
      int closedTimeEnd = s.headerSize() + closedBytes(before, s.headerSize(), 3, false);
      int[] stable = stableValueRange(t, before, s);
      s.prepare();
      Segment[] seg = s.messageSegments();
      assertEquals(3, seg.length);
      // the head is written anew at prepare, ending at headerSize(); the message starts after
      // the bytes its shortest size fields save (0..8, see HeadEncodingTest)
      assertTrue(seg[0].start() >= 0 && seg[0].start() <= 8);
      assertEquals(s.valueStart(), seg[1].start());
      assertEquals(s.tailStart(), seg[2].start());
      int h = s.headerSize();
      // closed time blocks
      assertArrayEquals(
          t.name(),
          Arrays.copyOfRange(before, h, closedTimeEnd),
          Arrays.copyOfRange(block, h, closedTimeEnd));
      // value bytes already final before prepare
      assertTrue(t.name(), stable[1] > stable[0]);
      assertArrayEquals(
          t.name(),
          Arrays.copyOfRange(before, stable[0], stable[1]),
          Arrays.copyOfRange(block, stable[0], stable[1]));
    }
  }

  private static int closedBytes(byte[] b, int start, int blocks, boolean int32) {
    int off = start;
    for (int i = 0; i < blocks; i++) {
      int packNum = ByteWriter.getInt(b, off);
      int width = ByteWriter.getInt(b, off + 4);
      off += (int32 ? 16 : 24) + (packNum * width + 7) / 8;
    }
    return off - start;
  }

  /** Block range of value bytes that are final before prepare. */
  private static int[] stableValueRange(DataType t, byte[] before, SeriesBlock s) {
    int v = s.valueStart();
    switch (t) {
      case FLOAT:
      case DOUBLE:
        return new int[] {v, s.valueUsed() - 1}; // all but the partly written last byte
      case BOOLEAN:
        return new int[] {v + 6, s.valueUsed() - 1}; // groups after the run header
      default:
        return new int[] {v, v + closedBytes(before, v, 3, t == DataType.INT32)};
    }
  }
}
