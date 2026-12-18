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
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertNotNull;

/**
 * The writer's output for the aligned format examples equals the golden files byte for byte. Run
 * with {@code -Dgolden.update=true} to (re)write them into {@code src/test/resources/golden}.
 */
public class AlignedGoldenFileTest {

  static final String DEVICE = "root.plc.d1";

  /** The golden cases by file name. */
  static Map<String, Rows> cases() {
    Map<String, Rows> cases = new LinkedHashMap<>();
    cases.put(
        "aligned-3-columns.tsfile",
        new Rows(DEVICE, AlignedReaderCompatibilityTest.example())
            .add(1000, 20.5, 7, false)
            .add(1100, 21.5, 8, true)
            .add(1200, 22.5, 9, false));
    cases.put(
        "aligned-all-types.tsfile",
        new Rows(DEVICE, AlignedReaderCompatibilityTest.allTypes())
            .add(1000, true, 20, 20L, 20.5f, 20.5)
            .add(1100, true, 20, 20L, 20.5f, 20.5)
            .add(1200, false, 21, 21L, 21.0f, 21.0));
    cases.put(
        "aligned-gaps.tsfile",
        new Rows(DEVICE, AlignedReaderCompatibilityTest.example())
            .add(1000, null, 7, null)
            .add(1100, 21.5, 8, null)
            .add(1200, 22.5, null, null));
    return cases;
  }

  static byte[] goldenMessage(Rows rows) {
    return AlignedReaderCompatibilityTest.message(rows, 1024);
  }

  @Test
  public void matchesGoldenFiles() throws IOException {
    boolean update = Boolean.getBoolean("golden.update");
    for (Map.Entry<String, Rows> e : cases().entrySet()) {
      byte[] actual = goldenMessage(e.getValue());
      if (update) {
        File dir = new File("src/test/resources/golden");
        dir.mkdirs();
        Files.write(new File(dir, e.getKey()).toPath(), actual);
        continue;
      }
      try (InputStream in = getClass().getResourceAsStream("/golden/" + e.getKey())) {
        assertNotNull("missing golden file " + e.getKey(), in);
        assertArrayEquals(e.getKey(), in.readAllBytes(), actual);
      }
      AlignedCheck.verify(TestFiles.write("golden-" + e.getKey(), actual), e.getValue());
    }
  }
}
