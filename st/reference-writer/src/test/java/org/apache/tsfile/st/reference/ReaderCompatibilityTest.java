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
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameters;

import java.io.File;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

import static org.junit.Assert.assertEquals;

/**
 * Files written by the reference writer are read back exactly by the standard sequential reader,
 * the query reader and the self-check, for every type and sample pattern.
 */
@RunWith(Parameterized.class)
public class ReaderCompatibilityTest {

  private static final String DEVICE = "root.plc.d1";
  private static final String MEASUREMENT = "temp";

  @Parameters(name = "{0} {1}")
  public static Collection<Object[]> parameters() {
    List<Object[]> p = new ArrayList<>();
    for (DataType type : DataType.values()) {
      for (String pattern :
          new String[] {
            "single", "regular1000", "irregular", "constant", "noisy", "extremeTimes"
          }) {
        p.add(new Object[] {type, pattern});
      }
    }
    return p;
  }

  private final DataType type;
  private final String pattern;

  public ReaderCompatibilityTest(DataType type, String pattern) {
    this.type = type;
    this.pattern = pattern;
  }

  private Samples samples() {
    switch (pattern) {
      case "single":
        return Samples.single(type);
      case "regular1000":
        return Samples.regular(type, 1000);
      case "irregular":
        return Samples.irregular(type, 1000, 7);
      case "constant":
        return Samples.constant(type, 1000);
      case "noisy":
        return Samples.noisy(type, 1000, 11);
      case "extremeTimes":
        return Samples.extremeTimes(type);
      default:
        throw new IllegalArgumentException(pattern);
    }
  }

  @Test
  public void roundTrip() throws Exception {
    check(DEVICE, MEASUREMENT, samples(), type.name().toLowerCase() + "-" + pattern);
  }

  @Test
  public void namesAtTheLimits() throws Exception {
    if (!pattern.equals("regular1000")) {
      return;
    }
    // 63-byte table name, device level and measurement; 4- and 5-level paths
    String l63 = "x".repeat(63);
    check("root." + "y".repeat(57) + "." + l63, l63, samples(), type + "-names63");
    check("root.plc.line1.d1", "temp", samples(), type + "-4levels");
    check("root.plc.line1.cell2.d1", "temp", samples(), type + "-5levels");
  }

  static void check(String device, String measurement, Samples s, String fileName)
      throws Exception {
    byte[] block = new byte[256 * 1024];
    SeriesBlock series = new SeriesBlock(block, new SeriesDefinition(device, measurement, s.type));
    s.appendTo(series);
    assertEquals(PrepareResult.READY, series.prepare());
    File f = TestFiles.write(fileName, block, series);
    TsFileCheck.verify(f, device, measurement, s);
  }
}
