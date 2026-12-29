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

import org.apache.tsfile.encoding.decoder.DeltaBinaryDecoder;
import org.apache.tsfile.encoding.encoder.DeltaBinaryEncoder;

import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Random;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

/** The in-place TS_2DIFF stream is decoded by the standard decoder and matches its encoder. */
public class Ts2DiffTest {

  private static final int[] BLOCK_SIZES = {1, 8, 32, 128};

  private static long[] regular(int n) {
    long[] v = new long[n];
    for (int i = 0; i < n; i++) {
      v[i] = 1_700_000_000_000L + i * 1000L;
    }
    return v;
  }

  private static long[] mixed(int n, long seed) {
    Random r = new Random(seed);
    long[] v = new long[n];
    long t = 0;
    for (int i = 0; i < n; i++) {
      t += r.nextInt(1000) - 300;
      v[i] = t;
    }
    return v;
  }

  private static long[] full(int n, long seed) {
    Random r = new Random(seed);
    long[] v = new long[n];
    for (int i = 0; i < n; i++) {
      v[i] = r.nextLong();
    }
    return v;
  }

  private static byte[] ours(long[] values, int blockSize, boolean int32) {
    byte[] buf = new byte[values.length * 24 + 64];
    Arrays.fill(buf, (byte) 0x5A); // garbage must not leak into the stream
    Ts2Diff enc = new Ts2Diff(buf, 0, buf.length, blockSize, int32);
    for (long v : values) {
      assertEquals(true, enc.fits());
      enc.append(v);
    }
    return Arrays.copyOf(buf, enc.finish());
  }

  private static byte[] standard(long[] values, int blockSize, boolean int32) throws Exception {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    if (int32) {
      DeltaBinaryEncoder.IntDeltaEncoder enc = new DeltaBinaryEncoder.IntDeltaEncoder(blockSize);
      for (long v : values) {
        enc.encode((int) v, out);
      }
      enc.flush(out);
    } else {
      DeltaBinaryEncoder.LongDeltaEncoder enc = new DeltaBinaryEncoder.LongDeltaEncoder(blockSize);
      for (long v : values) {
        enc.encode(v, out);
      }
      enc.flush(out);
    }
    return out.toByteArray();
  }

  private static void check(long[] values, int blockSize, boolean int32) throws Exception {
    byte[] stream = ours(values, blockSize, int32);
    ByteBuffer bb = ByteBuffer.wrap(stream);
    if (int32) {
      DeltaBinaryDecoder.IntDeltaDecoder dec = new DeltaBinaryDecoder.IntDeltaDecoder();
      for (long v : values) {
        assertEquals((int) v, dec.readInt(bb));
      }
      assertFalse(dec.hasNext(bb));
    } else {
      DeltaBinaryDecoder.LongDeltaDecoder dec = new DeltaBinaryDecoder.LongDeltaDecoder();
      for (long v : values) {
        assertEquals(v, dec.readLong(bb));
      }
      assertFalse(dec.hasNext(bb));
    }
    // Byte equality for a single block (the standard encoder reuses its pack buffer, so the
    // padding bits of later blocks may differ; they carry no data).
    if (values.length <= blockSize + 1) {
      assertArrayEquals(standard(values, blockSize, int32), stream);
    } else {
      assertEquals(standard(values, blockSize, int32).length, stream.length);
    }
  }

  @Test
  public void allPatterns() throws Exception {
    for (boolean int32 : new boolean[] {false, true}) {
      for (int bs : BLOCK_SIZES) {
        for (int n : new int[] {1, 2, bs, bs + 1, bs + 2, 1000}) {
          check(regular(n), bs, int32);
          check(mixed(n, n), bs, int32);
          check(full(n, n * 31L), bs, int32);
        }
      }
    }
  }

  @Test
  public void regularSamplingCostsOnlyTheBlockHeader() {
    byte[] stream = ours(regular(33), 32, false);
    assertEquals(24, stream.length);
  }
}
