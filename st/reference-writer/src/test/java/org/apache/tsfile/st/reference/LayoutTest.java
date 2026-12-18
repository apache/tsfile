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

import static org.junit.Assert.assertEquals;

/** Header bytes; header size = 26 + S + D + M. */
public class LayoutTest {

  @Test
  public void headerOfDoubleSeries() {
    SeriesDefinition def = new SeriesDefinition("root.plc.d1", "temp", DataType.DOUBLE);
    byte[] block = new byte[4096];
    SeriesBlock series = new SeriesBlock(block, def);
    String expected =
        "54 73 46 69 6c 65 04 00 " // magic, version, chunk group marker
            + "02 10 72 6f 6f 74 2e 70 6c 63 04 64 31 " // device id: 2 segments "root.plc" "d1"
            + "05 08 74 65 6d 70 " // one-page chunk marker, "temp"
            + "80 80 00 " // chunk data size (uvarint3, filled at flush)
            + "04 00 08 " // DOUBLE, uncompressed, GORILLA
            + "80 80 00 80 80 00 " // page sizes
            + "80 80 00"; // time stream length
    assertEquals(expected, TsFileCheck.hex(Arrays.copyOf(block, series.headerSize())));
    // 26 + S + D + M with S = 2 segments, D = 8 + 2 bytes, M = 4 bytes
    assertEquals(26 + 2 + 10 + 4, series.headerSize());
    assertEquals(0x15, new Layout(def).chunkHeaderOffset());
  }

  @Test
  public void headerSizeFormula() {
    String[][] cases = {
      {"root.plc.d1", "temp"},
      {"root.plc.line1.d1", "t"},
      {"root.plc.line1.cell2.d1", "x".repeat(63)},
    };
    for (String[] c : cases) {
      SeriesDefinition def = new SeriesDefinition(c[0], c[1], DataType.INT32);
      byte[][] segments = def.deviceSegments();
      int d = 0;
      for (byte[] s : segments) {
        d += s.length;
      }
      int expected = 26 + segments.length + d + c[1].length();
      assertEquals(c[0], expected, Sizing.headerSize(def));
    }
  }

  @Test
  public void encodingPerType() {
    int[][] expected = {{0x00, 0x02}, {0x01, 0x04}, {0x02, 0x04}, {0x03, 0x08}, {0x04, 0x08}};
    for (DataType t : DataType.values()) {
      byte[] block = new byte[4096];
      SeriesBlock s = new SeriesBlock(block, new SeriesDefinition("root.plc.d1", "temp", t));
      int typeOff = s.headerSize() - 12;
      assertEquals(t.name(), expected[t.ordinal()][0], block[typeOff]);
      assertEquals(t.name(), 0, block[typeOff + 1]);
      assertEquals(t.name(), expected[t.ordinal()][1], block[typeOff + 2]);
    }
  }
}
