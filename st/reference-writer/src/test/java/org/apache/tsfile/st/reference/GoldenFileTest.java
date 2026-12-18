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
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertNotNull;

/**
 * The writer's output for the format examples equals the golden files byte for byte. Run with
 * {@code -Dgolden.update=true} to (re)write them into {@code src/test/resources/golden}.
 */
public class GoldenFileTest {

  static final String DEVICE = "root.plc.d1";
  static final String MEASUREMENT = "temp";
  static final long[] TIMES = {1000, 1100, 1200};

  static Samples goldenSamples(DataType t) {
    Object[][] values = {
      {true, true, false}, {20, 20, 21}, {20L, 20L, 21L}, {20.5f, 20.5f, 21.0f}, {20.5, 20.5, 21.0}
    };
    Samples s = new Samples(t);
    for (int i = 0; i < 3; i++) {
      s.add(TIMES[i], values[t.ordinal()][i]);
    }
    return s;
  }

  static byte[] goldenMessage(DataType t) {
    byte[] block = new byte[1024];
    SeriesBlock s = new SeriesBlock(block, new SeriesDefinition(DEVICE, MEASUREMENT, t));
    goldenSamples(t).appendTo(s);
    s.prepare();
    return TestFiles.message(block, s);
  }

  static String name(DataType t) {
    return t.name().toLowerCase() + "-3-samples.tsfile";
  }

  @Test
  public void matchesGoldenFiles() throws IOException {
    boolean update = Boolean.getBoolean("golden.update");
    for (DataType t : DataType.values()) {
      byte[] actual = goldenMessage(t);
      if (update) {
        File dir = new File("src/test/resources/golden");
        dir.mkdirs();
        Files.write(new File(dir, name(t)).toPath(), actual);
        continue;
      }
      try (InputStream in = getClass().getResourceAsStream("/golden/" + name(t))) {
        assertNotNull("missing golden file " + name(t), in);
        assertArrayEquals(name(t), in.readAllBytes(), actual);
      }
      TsFileCheck.verify(
          TestFiles.write("golden-" + t.name().toLowerCase(), actual),
          DEVICE,
          MEASUREMENT,
          goldenSamples(t));
    }
  }
}
