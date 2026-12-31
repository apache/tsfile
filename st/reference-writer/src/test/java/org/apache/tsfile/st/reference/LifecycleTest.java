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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/** The recording lifecycle of a series block. */
public class LifecycleTest {

  private static final String DEVICE = "root.plc.d1";
  private static final String M = "temp";

  private static SeriesBlock series(byte[] block) {
    return new SeriesBlock(block, new SeriesDefinition(DEVICE, M, DataType.DOUBLE));
  }

  @Test
  public void recordReleaseRecord() throws Exception {
    byte[] block = new byte[4096];
    SeriesBlock s = series(block);
    Samples first = Samples.regular(DataType.DOUBLE, 50);
    first.appendTo(s);
    assertEquals(PrepareResult.READY, s.prepare());
    TsFileCheck.verify(TestFiles.write("lifecycle-1", block, s), DEVICE, M, first);
    s.lock();
    s.release();
    assertTrue(s.status().done());
    assertEquals(State.RECORDING, s.status().state());
    assertEquals(0, s.status().sampleCount());

    Samples second = new Samples(DataType.DOUBLE);
    for (int i = 0; i < 20; i++) {
      second.add(2_000_000_000_000L + i * 500L, i * 0.25);
    }
    second.appendTo(s);
    assertEquals(PrepareResult.READY, s.prepare());
    TsFileCheck.verify(TestFiles.write("lifecycle-2", block, s), DEVICE, M, second);
  }

  @Test
  public void appendWhileBusyIsRejectedAndChangesNothing() {
    byte[] block = new byte[4096];
    SeriesBlock s = series(block);
    Samples.regular(DataType.DOUBLE, 10).appendTo(s);
    s.prepare();
    byte[] copy = block.clone();
    assertEquals(AppendResult.REJECTED_BUSY, s.append(9_000_000_000_000L, 1.0));
    assertEquals(1, s.status().rejectedCount());
    assertTrue(s.status().busy());
    s.lock();
    assertEquals(AppendResult.REJECTED_BUSY, s.append(9_000_000_000_001L, 1.0));
    assertEquals(2, s.status().rejectedCount());
    assertArrayEquals(copy, block);
    assertEquals(PrepareResult.NOT_RECORDING, s.prepare());
  }

  @Test
  public void unlockKeepsTheMessage() throws Exception {
    byte[] block = new byte[4096];
    SeriesBlock s = series(block);
    Samples data = Samples.regular(DataType.DOUBLE, 30);
    data.appendTo(s);
    s.prepare();
    byte[] message = TestFiles.message(block, s);
    s.lock();
    s.unlock();
    assertEquals(State.PREPARED, s.status().state());
    assertEquals(State.PREPARED, s.status().state());
    assertArrayEquals(message, TestFiles.message(block, s));
    s.lock();
    s.release();
    assertTrue(s.status().done());
    assertTrue(s.status().done());
  }

  @Test
  public void fullBlockStillGivesAValidMessage() throws Exception {
    byte[] block = new byte[600];
    SeriesBlock s = series(block);
    Samples accepted = new Samples(DataType.DOUBLE);
    int attempted = 0;
    int rejected = 0;
    for (int i = 0; i < 1000; i++) {
      double v = Math.sin(i) * 1000;
      attempted++;
      AppendResult r = s.append(1000L + i * 10L, v);
      if (r == AppendResult.OK) {
        accepted.add(1000L + i * 10L, v);
      } else {
        assertEquals(AppendResult.REJECTED_FULL, r);
        rejected++;
      }
    }
    assertTrue(s.status().full());
    assertEquals(attempted, accepted.size() + rejected);
    assertEquals(rejected, s.status().rejectedCount());
    assertEquals(PrepareResult.READY, s.prepare());
    assertTrue(s.messageLength() <= block.length);
    File f = TestFiles.write("lifecycle-full", block, s);
    TsFileCheck.verify(f, DEVICE, M, accepted);
  }

  @Test
  public void otherRejections() {
    SeriesBlock s = series(new byte[4096]);
    assertEquals(PrepareResult.NOTHING_RECORDED, s.prepare());
    assertEquals(AppendResult.OK, s.append(100L, 1.0));
    assertEquals(AppendResult.REJECTED_TIME_ORDER, s.append(100L, 2.0));
    assertEquals(AppendResult.REJECTED_TIME_ORDER, s.append(99L, 2.0));
    assertEquals(AppendResult.REJECTED_TYPE, s.append(101L, 2));
    assertEquals(3, s.status().rejectedCount());
    assertEquals(1, s.status().sampleCount());
    assertThrows(IllegalStateException.class, s::lock);
    assertThrows(IllegalStateException.class, s::release);
  }

  /** Samples refused for their time are counted on their own, and also in the rejected count. */
  @Test
  public void timeOrderRejectionsAreCountedSeparately() {
    SeriesBlock s = series(new byte[4096]);
    assertEquals(AppendResult.OK, s.append(100L, 1.0));
    assertEquals(0, s.status().timeOrderCount());
    assertEquals(AppendResult.REJECTED_TIME_ORDER, s.append(100L, 2.0));
    assertEquals(1, s.status().timeOrderCount());
    assertEquals(1, s.status().rejectedCount());
    assertEquals(AppendResult.REJECTED_TIME_ORDER, s.append(99L, 2.0));
    assertEquals(2, s.status().timeOrderCount());
    assertEquals(2, s.status().rejectedCount());
    assertEquals(AppendResult.REJECTED_TYPE, s.append(101L, 2));
    assertEquals(2, s.status().timeOrderCount());
    assertEquals(3, s.status().rejectedCount());
    s.prepare();
    assertEquals(AppendResult.REJECTED_BUSY, s.append(50L, 2.0));
    assertEquals(2, s.status().timeOrderCount());
    assertEquals(4, s.status().rejectedCount());
    s.lock();
    s.release();
    assertEquals(AppendResult.OK, s.append(101L, 3.0));
    assertEquals(2, s.status().timeOrderCount());
    assertEquals(4, s.status().rejectedCount());
  }

  @Test
  public void statusAfterEachStep() {
    SeriesBlock s = series(new byte[4096]);
    assertEquals(0, s.status().fillLevel());
    Samples.noisy(DataType.DOUBLE, 100, 1).appendTo(s);
    Status st = s.status();
    assertTrue(st.fillLevel() > 0 && st.fillLevel() < 100);
    assertFalse(st.busy());
    assertFalse(st.done());
    s.prepare();
    assertTrue(s.status().busy());
    s.lock();
    assertTrue(s.status().busy());
    s.release();
    assertFalse(s.status().busy());
    assertEquals(0, s.status().fillLevel());
  }

  /** The maximum message size limits the prepared message. */
  @Test
  public void maximumMessageSize() throws Exception {
    SeriesDefinition def = new SeriesDefinition(DEVICE, M, DataType.DOUBLE, 32, 0, 1000);
    byte[] block = new byte[64 * 1024];
    SeriesBlock s = new SeriesBlock(block, def);
    Samples accepted = new Samples(DataType.DOUBLE);
    for (int i = 0; i < 10_000; i++) {
      double v = Math.cos(i) * 77;
      if (s.append(1000L + i, v) == AppendResult.OK) {
        accepted.add(1000L + i, v);
      }
    }
    assertTrue(s.status().full());
    s.prepare();
    assertTrue(s.messageLength() + " > 1000", s.messageLength() <= 1000);
    TsFileCheck.verify(TestFiles.write("max-message-size", block, s), DEVICE, M, accepted);
    assertEquals(Sizing.samplesFor(64 * 1024, def), Sizing.samplesFor(1000, def));
  }

  @Test
  public void blockLimits() {
    SeriesDefinition def = new SeriesDefinition(DEVICE, M, DataType.DOUBLE);
    assertThrows(IllegalArgumentException.class, () -> new SeriesBlock(new byte[100], def));
    assertThrows(
        IllegalArgumentException.class, () -> new SeriesBlock(new byte[3 * 1024 * 1024], def));
    byte[] big = new byte[3 * 1024 * 1024];
    SeriesDefinition limited = new SeriesDefinition(DEVICE, M, DataType.DOUBLE, 32, 0, 2_000_000);
    new SeriesBlock(big, limited);
    assertTrue(Arrays.equals(Arrays.copyOf(big, 6), "TsFile".getBytes()));
  }
}
