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

import org.apache.tsfile.encoding.decoder.IntRleDecoder;

import org.junit.Test;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Random;

import static org.junit.Assert.assertEquals;

/** The bit-packed-only RLE stream is decoded by the standard RLE decoder for BOOLEAN. */
public class RleBooleanTest {

  private static void check(boolean[] values) {
    byte[] buf = new byte[values.length / 4 + 64];
    Arrays.fill(buf, (byte) 0x3C);
    RleBoolean enc = new RleBoolean(buf, 0, buf.length);
    for (boolean v : values) {
      assertEquals(true, enc.fits());
      enc.append(v);
    }
    byte[] stream = Arrays.copyOf(buf, enc.finish());
    IntRleDecoder dec = new IntRleDecoder();
    ByteBuffer bb = ByteBuffer.wrap(stream);
    for (int i = 0; i < values.length; i++) {
      assertEquals("value " + i + " of " + values.length, values[i], dec.readBoolean(bb));
    }
    assertEquals(0, bb.remaining());
    // cost: 4 bytes stream header, 2 bytes per run of up to 504 values, 1 bit per value
    int runs = (values.length + 503) / 504;
    assertEquals(4 + 2 * runs + (values.length + 7) / 8, stream.length);
  }

  @Test
  public void patterns() {
    Random r = new Random(3);
    for (int n : new int[] {1, 7, 8, 9, 503, 504, 505, 1000, 5000}) {
      boolean[] constant = new boolean[n];
      Arrays.fill(constant, true);
      boolean[] alternating = new boolean[n];
      boolean[] random = new boolean[n];
      boolean[] runs = new boolean[n];
      for (int i = 0; i < n; i++) {
        alternating[i] = i % 2 == 0;
        random[i] = r.nextBoolean();
        runs[i] = (i / 37) % 2 == 0;
      }
      check(constant);
      check(alternating);
      check(random);
      check(runs);
    }
  }
}
