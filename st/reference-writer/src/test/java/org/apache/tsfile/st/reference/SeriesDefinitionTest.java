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

import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.StringArrayDeviceID;

import org.junit.Test;

import java.nio.charset.StandardCharsets;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

public class SeriesDefinitionTest {

  /** The device id segments equal those of the standard library. */
  @Test
  public void deviceSplitMatchesStandard() {
    for (String path :
        new String[] {"root.plc.d1", "root.plc.line1.d1", "root.plc.line1.cell2.d1", "root.a.b"}) {
      byte[][] ours = SeriesDefinition.splitDevicePath(path);
      IDeviceID theirs = IDeviceID.Factory.DEFAULT_FACTORY.create(path);
      String[] segments = ((StringArrayDeviceID) theirs).getSegments();
      assertEquals(path, segments.length, ours.length);
      for (int i = 0; i < ours.length; i++) {
        assertArrayEquals(path, segments[i].getBytes(StandardCharsets.UTF_8), ours[i]);
      }
    }
  }

  @Test
  public void rejectsInvalidNames() {
    DataType t = DataType.DOUBLE;
    assertThrows(IllegalArgumentException.class, () -> new SeriesDefinition("root.d1", "m", t));
    assertThrows(IllegalArgumentException.class, () -> new SeriesDefinition("plc.a.b", "m", t));
    assertThrows(IllegalArgumentException.class, () -> new SeriesDefinition("root..b", "m", t));
    assertThrows(
        IllegalArgumentException.class, () -> new SeriesDefinition("root.anlage.halle_ä", "m", t));
    assertThrows(
        IllegalArgumentException.class, () -> new SeriesDefinition("root.a.b", "temp°C", t));
    assertThrows(IllegalArgumentException.class, () -> new SeriesDefinition("root.a.b", "", t));
    assertThrows(
        IllegalArgumentException.class, () -> new SeriesDefinition("root.a.b", "x".repeat(64), t));
    assertThrows(
        IllegalArgumentException.class,
        () -> new SeriesDefinition("root." + "y".repeat(59) + ".b", "m", t));
    assertThrows(
        IllegalArgumentException.class, () -> new SeriesDefinition("root.a.b", "m", t, -1, 0, 0));
    assertThrows(
        IllegalArgumentException.class, () -> new SeriesDefinition("root.a.b", "m", t, 129, 0, 0));
    assertThrows(
        IllegalArgumentException.class, () -> new SeriesDefinition("root.a.b", "m", t, 32, 100, 0));
  }

  /** Automatic time block size: 32 below 3 KB usable size, 64 below 8 KB, 128 from 8 KB. */
  @Test
  public void automaticTimeBlockSizeFollowsTheUsableSize() {
    SeriesDefinition auto = new SeriesDefinition("root.a.b", "m", DataType.DOUBLE);
    assertEquals(SeriesDefinition.AUTO_TIME_BLOCK_SIZE, auto.timeBlockSize());
    assertEquals(32, auto.timeBlockSizeFor(3071));
    assertEquals(64, auto.timeBlockSizeFor(3072));
    assertEquals(64, auto.timeBlockSizeFor(8191));
    assertEquals(128, auto.timeBlockSizeFor(8192));
    assertEquals(128, auto.resolvedFor(65536).timeBlockSize());
    // the maximum message size limits the usable size
    SeriesDefinition limited = new SeriesDefinition("root.a.b", "m", DataType.DOUBLE, 0, 0, 4000);
    assertEquals(64, limited.timeBlockSizeFor(65536));
    // a size set explicitly is kept
    SeriesDefinition fixed = new SeriesDefinition("root.a.b", "m", DataType.DOUBLE, 16, 0, 0);
    assertEquals(16, fixed.timeBlockSizeFor(65536));
  }
}
