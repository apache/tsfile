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

/** NaN, infinities, -0.0 and subnormals round-trip bit-exactly (IEEE 754 edge cases). */
public class SpecialFloatTest {

  private static final String DEVICE = "root.plc.special";

  @Test
  public void doubles() throws Exception {
    double nanPayload = Double.longBitsToDouble(0x7ff8000000000001L);
    double[] values = {
      1.5,
      -0.0,
      0.0,
      Double.POSITIVE_INFINITY,
      Double.NEGATIVE_INFINITY,
      Double.MIN_VALUE,
      -Double.MIN_NORMAL / 3,
      nanPayload,
      Double.MAX_VALUE,
      2.5
    };
    Samples s = new Samples(DataType.DOUBLE);
    for (int i = 0; i < values.length; i++) {
      s.add(1000L + i, values[i]);
    }
    ReaderCompatibilityTest.check(DEVICE, "d", s, "special-double");
  }

  @Test
  public void floats() throws Exception {
    float nanPayload = Float.intBitsToFloat(0x7fc00001);
    float[] values = {
      1.5f,
      -0.0f,
      0.0f,
      Float.POSITIVE_INFINITY,
      Float.NEGATIVE_INFINITY,
      Float.MIN_VALUE,
      -Float.MIN_NORMAL / 3,
      nanPayload,
      Float.MAX_VALUE,
      2.5f
    };
    Samples s = new Samples(DataType.FLOAT);
    for (int i = 0; i < values.length; i++) {
      s.add(1000L + i, values[i]);
    }
    ReaderCompatibilityTest.check(DEVICE, "f", s, "special-float");
  }

  @Test
  public void canonicalNaN() throws Exception {
    Samples s = new Samples(DataType.DOUBLE);
    s.add(1000L, 1.0).add(1001L, Double.NaN).add(1002L, 2.0);
    ReaderCompatibilityTest.check(DEVICE, "n", s, "canonical-nan");
    // the canonical NaN is also GORILLA's end marker: as the last value too
    Samples last = new Samples(DataType.FLOAT);
    last.add(1000L, 1.0f).add(1001L, Float.NaN);
    ReaderCompatibilityTest.check(DEVICE, "nl", last, "canonical-nan-last");
    Samples only = new Samples(DataType.DOUBLE);
    only.add(1000L, Double.NaN);
    ReaderCompatibilityTest.check(DEVICE, "no", only, "canonical-nan-only");
  }
}
