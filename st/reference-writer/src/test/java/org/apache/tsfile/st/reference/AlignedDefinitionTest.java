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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

public class AlignedDefinitionTest {

  static final String DEVICE = "root.plc.d1";

  static AlignedDefinition.Column col(String name, DataType type) {
    return new AlignedDefinition.Column(name, type);
  }

  static List<AlignedDefinition.Column> columns(int n) {
    List<AlignedDefinition.Column> list = new ArrayList<>();
    for (int i = 0; i < n; i++) {
      list.add(col("m" + i, DataType.values()[i % DataType.values().length]));
    }
    return list;
  }

  @Test
  public void acceptsOneToSixteenColumnsOfEveryType() {
    assertEquals(1, new AlignedDefinition(DEVICE, columns(1)).columnCount());
    AlignedDefinition d = new AlignedDefinition(DEVICE, columns(AlignedDefinition.MAX_COLUMNS));
    assertEquals(16, d.columnCount());
    for (int i = 0; i < 16; i++) {
      assertEquals(DataType.values()[i % 5], d.column(i + 1).dataType());
    }
  }

  @Test
  public void refusesBadColumnCounts() {
    assertThrows(
        IllegalArgumentException.class,
        () -> new AlignedDefinition(DEVICE, Collections.emptyList()));
    assertThrows(
        IllegalArgumentException.class,
        () -> new AlignedDefinition(DEVICE, columns(AlignedDefinition.MAX_COLUMNS + 1)));
  }

  @Test
  public void refusesDuplicateAndBadNames() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new AlignedDefinition(
                DEVICE, Arrays.asList(col("temp", DataType.DOUBLE), col("temp", DataType.INT32))));
    for (String bad : new String[] {"", "a.b", "a b", "ä", "x".repeat(64), "`q`"}) {
      assertThrows(
          bad,
          IllegalArgumentException.class,
          () -> new AlignedDefinition(DEVICE, Collections.singletonList(col(bad, DataType.INT32))));
    }
    assertThrows(IllegalArgumentException.class, () -> new AlignedDefinition.Column("temp", null));
  }

  @Test
  public void refusesBadDevicePath() {
    for (String bad : new String[] {"root.plc", "plc.a.b", "root.a.b-c", "root.`a`.b"}) {
      assertThrows(
          bad, IllegalArgumentException.class, () -> new AlignedDefinition(bad, columns(2)));
    }
  }

  @Test
  public void refusesBadSettings() {
    assertThrows(
        IllegalArgumentException.class,
        () -> new AlignedDefinition.Column("temp", DataType.DOUBLE, 256));
    assertThrows(
        IllegalArgumentException.class,
        () -> new AlignedDefinition.Column("temp", DataType.DOUBLE, -1));
    assertThrows(
        IllegalArgumentException.class,
        () -> new AlignedDefinition(DEVICE, columns(2), 129, 0, 0, 0));
    assertThrows(
        IllegalArgumentException.class,
        () -> new AlignedDefinition(DEVICE, columns(2), -1, 0, 0, 0));
    assertThrows(
        IllegalArgumentException.class,
        () -> new AlignedDefinition(DEVICE, columns(2), 0, 256, 0, 0));
    assertThrows(
        IllegalArgumentException.class,
        () -> new AlignedDefinition(DEVICE, columns(2), 0, 0, -1, 0));
    assertThrows(
        IllegalArgumentException.class,
        () -> new AlignedDefinition(DEVICE, columns(2), 0, 0, 0, -1));
  }

  @Test
  public void defaultsResolveToTypeWeights() {
    AlignedDefinition d = new AlignedDefinition(DEVICE, columns(5));
    assertEquals(12, d.timeWeight());
    assertEquals(4, d.weight(1)); // BOOLEAN
    assertEquals(12, d.weight(2)); // INT32
    assertEquals(18, d.weight(3)); // INT64
    assertEquals(8, d.weight(4)); // FLOAT
    assertEquals(8, d.weight(5)); // DOUBLE
    AlignedDefinition set =
        new AlignedDefinition(
            DEVICE,
            Arrays.asList(new AlignedDefinition.Column("a", DataType.BOOLEAN, 7)),
            32,
            3,
            100,
            2000);
    assertEquals(3, set.timeWeight());
    assertEquals(7, set.weight(1));
    assertEquals(32, set.timeBlockSize());
    assertEquals(100, set.maxRows());
    assertEquals(2000, set.maxMessageSize());
  }

  @Test
  public void defaultWeightsReproduceTheSingleSeriesShares() {
    for (DataType t : DataType.values()) {
      int w = AlignedDefinition.defaultWeight(t);
      assertEquals(t.name(), t.defaultTimeAreaShare(), 100 * 12 / (12 + w));
    }
  }

  @Test
  public void nameOrderIsByteOrderOfTheNames() {
    AlignedDefinition d =
        new AlignedDefinition(
            DEVICE,
            Arrays.asList(
                col("temp", DataType.DOUBLE),
                col("count", DataType.INT32),
                col("valve", DataType.BOOLEAN)));
    assertArrayEquals(new int[] {2, 1, 3}, d.nameOrder());
    AlignedDefinition mixed =
        new AlignedDefinition(
            DEVICE,
            Arrays.asList(
                col("a", DataType.INT32), col("_", DataType.INT32), col("B", DataType.INT32)));
    // byte order: 'B' (0x42) < '_' (0x5f) < 'a' (0x61)
    assertArrayEquals(new int[] {3, 2, 1}, mixed.nameOrder());
  }

  @Test
  public void refusesColumnNamesAndLevelsThePathParserRejects() {
    for (String bad : new String[] {"TIME", "timestamp", "Root", "123", "1e5"}) {
      assertThrows(
          bad,
          IllegalArgumentException.class,
          () -> new AlignedDefinition(DEVICE, Arrays.asList(col(bad, DataType.DOUBLE))));
    }
    for (String bad : new String[] {"root.plc.123", "root.time.d1"}) {
      assertThrows(
          bad, IllegalArgumentException.class, () -> new AlignedDefinition(bad, columns(2)));
    }
    new AlignedDefinition(
        DEVICE, Arrays.asList(col("1d", DataType.DOUBLE), col("10ms", DataType.INT32)));
  }
}
