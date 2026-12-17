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
import static org.junit.Assert.assertThrows;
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
        if (n > 1) {
          assertTrue(Sizing.samplesFor(size - 1, def) < n);
        }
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

  /** The reviewer's example: the maximum message size caps the block; the search must finish. */
  @Test(timeout = 10000)
  public void blockSizeForFinishesWhenTheMessageSizeCaps() {
    SeriesDefinition def = new SeriesDefinition("root.plc.d1", "temp", DataType.INT32, 0, 0, 4096);
    int n = Sizing.samplesFor(4096, def);
    int size = Sizing.blockSizeFor(n, def);
    assertTrue(size <= 4096 || Sizing.samplesFor(size, def) >= n);
    new SeriesBlock(new byte[size], def);
    assertTrue(Sizing.samplesFor(size, def) >= n);
  }

  @Test(timeout = 10000)
  public void blockSizeForRefusesUnreachableCounts() {
    SeriesDefinition capped =
        new SeriesDefinition("root.plc.d1", "temp", DataType.INT32, 32, 0, 4096);
    int n = Sizing.samplesFor(4096, capped);
    assertThrows(IllegalArgumentException.class, () -> Sizing.blockSizeFor(n + 1, capped));
    SeriesDefinition open = new SeriesDefinition("root.plc.d1", "temp", DataType.INT32, 32, 0, 0);
    int largest = Sizing.headerSize(open) + Sizing.tailReserve(open) + SeriesBlock.MAX_DATA_SPACE;
    int max = Sizing.samplesFor(largest, open);
    assertThrows(IllegalArgumentException.class, () -> Sizing.blockSizeFor(max + 1, open));
  }

  /** Every size the helper returns is accepted by the writer and holds the samples. */
  @Test(timeout = 60000)
  public void blockSizeForSweep() {
    for (DataType type : DataType.values()) {
      for (int blockSize : new int[] {0, 32}) {
        for (int maxMessage : new int[] {0, 512, 4096, 65536}) {
          SeriesDefinition def =
              new SeriesDefinition("root.plc.d1", "temp", type, blockSize, 0, maxMessage);
          int cap =
              maxMessage > 0
                  ? maxMessage
                  : Sizing.headerSize(def) + Sizing.tailReserve(def) + SeriesBlock.MAX_DATA_SPACE;
          int reachable = Sizing.samplesFor(cap, def);
          for (int samples : new int[] {1, 10, 100, 1000, reachable, reachable + 1}) {
            String what = type + " block " + blockSize + " max " + maxMessage + " n " + samples;
            int size;
            try {
              size = Sizing.blockSizeFor(samples, def);
            } catch (IllegalArgumentException e) {
              assertTrue(what + ": refused although reachable", samples > reachable);
              continue;
            }
            assertTrue(what + ": holds the samples", Sizing.samplesFor(size, def) >= samples);
            new SeriesBlock(new byte[size], def);
          }
        }
      }
    }
  }

  /** The reviewer's example: a block the writer refuses as too large gets no capacity. */
  @Test
  public void samplesForRefusesTooLargeBlock() {
    SeriesDefinition def = new SeriesDefinition("root.plc.d1", "temp", DataType.INT32);
    assertThrows(IllegalArgumentException.class, () -> new SeriesBlock(new byte[4194304], def));
    assertThrows(IllegalArgumentException.class, () -> Sizing.samplesFor(4194304, def));
  }

  /** A block the writer refuses as too small gets no capacity either. */
  @Test
  public void samplesForRefusesTooSmallBlock() {
    for (DataType t : DataType.values()) {
      SeriesDefinition def = new SeriesDefinition("root.plc.d1", "temp", t);
      int smallest = smallestAccepted(def);
      assertThrows(
          t.toString(), IllegalArgumentException.class, () -> Sizing.samplesFor(smallest - 1, def));
    }
  }

  /** The reviewer's example: no block size for zero or a negative number of samples. */
  @Test
  public void blockSizeForRefusesNonPositiveSamples() {
    SeriesDefinition def = new SeriesDefinition("root.plc.d1", "temp", DataType.INT32);
    assertThrows(IllegalArgumentException.class, () -> Sizing.blockSizeFor(0, def));
    assertThrows(IllegalArgumentException.class, () -> Sizing.blockSizeFor(-1, def));
  }

  /**
   * Around both limits, with and without a maximum message size: the capacity helper refuses
   * exactly the blocks the writer refuses, and an accepted block takes the samples it promises.
   */
  @Test(timeout = 60000)
  public void samplesForAgreesWithTheWriter() {
    for (DataType t : DataType.values()) {
      for (int maxMessage : new int[] {0, 4096}) {
        SeriesDefinition def = new SeriesDefinition("root.plc.d1", "temp", t, 0, 0, maxMessage);
        int smallest = smallestAccepted(def);
        int largest = Sizing.headerSize(def) + Sizing.tailReserve(def) + SeriesBlock.MAX_DATA_SPACE;
        for (int base : new int[] {smallest, largest}) {
          for (int size = base - 2; size <= base + 2; size++) {
            String what = t + " max " + maxMessage + " size " + size;
            boolean accepted = accepts(size, def);
            int samples;
            try {
              samples = Sizing.samplesFor(size, def);
            } catch (IllegalArgumentException e) {
              assertTrue(what + ": refused although the writer accepts it", !accepted);
              continue;
            }
            assertTrue(what + ": answered although the writer refuses it", accepted);
            if (base == smallest) {
              SeriesBlock s = new SeriesBlock(new byte[size], def);
              Samples.noisy(t, samples, 7).appendTo(s);
            }
          }
        }
      }
    }
  }

  private static boolean accepts(int size, SeriesDefinition def) {
    try {
      new SeriesBlock(new byte[size], def);
      return true;
    } catch (IllegalArgumentException e) {
      return false;
    }
  }

  private static int smallestAccepted(SeriesDefinition def) {
    for (int size = 1; ; size++) {
      if (accepts(size, def)) {
        return size;
      }
    }
  }
}
