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

import org.apache.tsfile.encoding.decoder.DoublePrecisionDecoderV2;
import org.apache.tsfile.encoding.decoder.SinglePrecisionDecoderV2;
import org.apache.tsfile.encoding.encoder.DoublePrecisionEncoderV2;
import org.apache.tsfile.encoding.encoder.SinglePrecisionEncoderV2;

import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Random;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;

/** The in-place GORILLA stream equals the standard V2 encoder's output byte for byte. */
public class GorillaTest {

  private static double[] doubles(int n, long seed, int pattern) {
    Random r = new Random(seed);
    double[] v = new double[n];
    for (int i = 0; i < n; i++) {
      switch (pattern) {
        case 0:
          v[i] = 21.5;
          break;
        case 1:
          v[i] = 20 + Math.round(Math.sin(i / 10.0) * 50) / 10.0;
          break;
        default:
          v[i] = r.nextDouble() * 1e9 - 5e8;
      }
    }
    return v;
  }

  @Test
  public void doublesMatchStandard() throws Exception {
    for (int pattern = 0; pattern < 3; pattern++) {
      for (int n : new int[] {1, 2, 3, 7, 8, 100, 1000}) {
        double[] v = doubles(n, n, pattern);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        DoublePrecisionEncoderV2 enc = new DoublePrecisionEncoderV2();
        for (double x : v) {
          enc.encode(x, out);
        }
        enc.flush(out);

        byte[] buf = new byte[n * 12 + 32];
        Arrays.fill(buf, (byte) 0xA5);
        Gorilla ours = new Gorilla(buf, 0, buf.length, true);
        for (double x : v) {
          assertEquals(true, ours.fits(Double.doubleToRawLongBits(x)));
          ours.appendDouble(x);
        }
        byte[] stream = Arrays.copyOf(buf, ours.finish());
        assertArrayEquals("pattern " + pattern + " n " + n, out.toByteArray(), stream);

        DoublePrecisionDecoderV2 dec = new DoublePrecisionDecoderV2();
        ByteBuffer bb = ByteBuffer.wrap(stream);
        for (double x : v) {
          assertEquals(
              Double.doubleToRawLongBits(x), Double.doubleToRawLongBits(dec.readDouble(bb)));
        }
      }
    }
  }

  @Test
  public void floatsMatchStandard() throws Exception {
    for (int pattern = 0; pattern < 3; pattern++) {
      for (int n : new int[] {1, 2, 3, 7, 8, 100, 1000}) {
        double[] d = doubles(n, n + 5, pattern);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SinglePrecisionEncoderV2 enc = new SinglePrecisionEncoderV2();
        for (double x : d) {
          enc.encode((float) x, out);
        }
        enc.flush(out);

        byte[] buf = new byte[n * 8 + 32];
        Arrays.fill(buf, (byte) 0xA5);
        Gorilla ours = new Gorilla(buf, 0, buf.length, false);
        for (double x : d) {
          ours.appendFloat((float) x);
        }
        byte[] stream = Arrays.copyOf(buf, ours.finish());
        assertArrayEquals("pattern " + pattern + " n " + n, out.toByteArray(), stream);

        SinglePrecisionDecoderV2 dec = new SinglePrecisionDecoderV2();
        ByteBuffer bb = ByteBuffer.wrap(stream);
        for (double x : d) {
          assertEquals(
              Float.floatToRawIntBits((float) x), Float.floatToRawIntBits(dec.readFloat(bb)));
        }
      }
    }
  }
}
