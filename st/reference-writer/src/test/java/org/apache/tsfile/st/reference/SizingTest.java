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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/** Fixed sizes are exact, worst-case predictions are never too small. */
public class SizingTest {

  private static final String[][] NAMES = {
    {"root.plc.d1", "temp"}, {"root.plc.line1.d1", "t"}, {"root.a.b", "x".repeat(63)}
  };

  @Test
  public void tailSizeIsExact() throws Exception {
    for (DataType t : DataType.values()) {
      for (String[] n : NAMES) {
        SeriesDefinition def = new SeriesDefinition(n[0], n[1], t);
        for (int count : new int[] {1, 127, 128, 1000}) {
          byte[] block = new byte[Sizing.blockSizeFor(count, def)];
          SeriesBlock s = new SeriesBlock(block, def);
          Samples samples = Samples.noisy(t, count, count);
          samples.appendTo(s);
          s.prepare();
          Segment[] seg = s.messageSegments();
          assertEquals(Sizing.headerSize(def), s.headerSize());
          assertEquals(t + " " + n[0] + " " + count, Sizing.tailSize(def, count), seg[2].length());
          assertTrue(Sizing.tailSize(def, count) <= Sizing.tailReserve(def));
        }
      }
    }
  }

  @Test
  public void worstCaseNeverTooSmall() {
    for (DataType t : DataType.values()) {
      SeriesDefinition def = new SeriesDefinition("root.plc.d1", "temp", t);
      for (int n : new int[] {1, 2, 33, 100, 1000}) {
        Samples[] patterns = {
          Samples.regular(t, n),
          Samples.irregular(t, n, n),
          Samples.constant(t, n),
          Samples.noisy(t, n, n)
        };
        for (Samples p : patterns) {
          byte[] block = new byte[1 << 20];
          SeriesBlock s = new SeriesBlock(block, def);
          p.appendTo(s);
          s.prepare();
          assertTrue(
              t + " n=" + n + ": " + s.messageLength() + " > worst case",
              s.messageLength() <= Sizing.worstCaseMessageLength(def.resolvedFor(block.length), n));
        }
      }
    }
  }

  /** A block sized with blockSizeFor accepts that many samples of any pattern. */
  @Test
  public void guaranteedCapacity() {
    for (DataType t : DataType.values()) {
      SeriesDefinition def = new SeriesDefinition("root.plc.d1", "temp", t);
      for (int n : new int[] {1, 10, 100, 1000}) {
        int size = Sizing.blockSizeFor(n, def);
        assertTrue(Sizing.samplesFor(size, def) >= n);
        assertTrue(Sizing.samplesFor(size - 1, def) < n || n == 1);
        for (Samples p :
            new Samples[] {Samples.noisy(t, n, 5), Samples.extremeTimesRepeated(t, n)}) {
          SeriesBlock s = new SeriesBlock(new byte[size], def);
          p.appendTo(s);
        }
      }
    }
  }

  /** Regular sampling of a slowly changing value beats raw storage at least 4 times. */
  @Test
  public void compressionAgainstRaw() {
    SeriesDefinition def = new SeriesDefinition("root.plc.d1", "temp", DataType.DOUBLE);
    byte[] block = new byte[16 * 1024];
    SeriesBlock s = new SeriesBlock(block, def);
    long t = 1_700_000_000_000L;
    double v = 20.0;
    int n = 0;
    while (s.append(t + n * 1000L, v + (n / 60) * 0.1) == AppendResult.OK) {
      n++;
    }
    int raw = n * 16;
    int dataSpace = block.length - s.headerSize() - s.tailReserve();
    assertTrue("samples " + n + " raw " + raw + " space " + dataSpace, raw >= 4 * dataSpace);
  }
}
