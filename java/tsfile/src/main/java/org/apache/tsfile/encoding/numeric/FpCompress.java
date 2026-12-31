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

package org.apache.tsfile.encoding.numeric;

import java.util.HashMap;
import java.util.Map;

import static org.apache.tsfile.encoding.numeric.BitInput.require;
import static org.apache.tsfile.encoding.numeric.NumericBlock.bits;
import static org.apache.tsfile.encoding.numeric.NumericBlock.signed;
import static org.apache.tsfile.encoding.numeric.NumericBlock.zigzag;

/** The two FPCompress pipelines over 64-bit words, with TsFile block framing. */
final class FpCompress {
  private FpCompress() {}

  static void encode(long[] x, int n, boolean ratio, BitOutput out) {
    long[] v = ratio ? contextMatches(x, n) : java.util.Arrays.copyOf(x, n);
    // DIFFMS uses modular differences followed by signed magnitude mapping.
    for (int i = v.length - 1; i >= 0; i--) {
      v[i] = zigzag(v[i] - (i == 0 ? 0 : v[i - 1]));
    }
    if (!ratio) {
      hclog(v, out);
      return;
    }
    BitOutput first = new BitOutput(n * 8);
    eliminate(v, false, first);
    byte[] data = first.bytes();
    long[] words = new long[(data.length + 7) / 8];
    for (int i = 0; i < data.length; i++) {
      words[i / 8] |= (data[i] & 255L) << (8 * (i % 8));
    }
    out.varint(data.length);
    eliminate(words, true, out);
  }

  static void decode(BitInput in, long[] x, int n, boolean ratio) {
    if (!ratio) {
      unhclog(in, x, n);
      for (int i = 1; i < n; i++) {
        x[i] += x[i - 1];
      }
      return;
    }
    int len = in.bounded(1 + 16 * n);
    require(len > 0);
    long[] words = expand(in, (len + 7) / 8, true);
    byte[] data = new byte[len];
    for (int i = 0; i < len; i++) {
      data[i] = (byte) (words[i / 8] >>> (8 * (i % 8)));
    }
    if (len % 8 != 0) {
      require((words[words.length - 1] >>> (8 * (len % 8))) == 0);
    }
    BitInput first = new BitInput(data);
    long[] v = expand(first, 2 * n, false);
    first.finish();
    long last = 0;
    for (int i = 0; i < v.length; i++) {
      last += signed(v[i]);
      v[i] = last;
    }
    for (int i = 0; i < n; i++) {
      long distance = v[i + n];
      require(distance >= 0 && distance <= i && (distance == 0 || v[i] == 0));
      x[i] = distance == 0 ? v[i] : x[i - (int) distance];
    }
  }

  // FCMp keeps a literal and distance stream. Search at most four occurrences
  // of the same three-word context, irrespective of the hash table's layout.
  private static long[] contextMatches(long[] x, int n) {
    long[] result = new long[2 * n];
    int[] previous = new int[n];
    Map<Integer, Integer> heads = new HashMap<>();
    for (int i = 0; i < n; i++) {
      long context = 0;
      for (int k = 1; k <= 3 && k <= i; k++) {
        context ^= x[i - k];
      }
      Integer p = heads.put((int) (context ^ (context >>> 32)), i);
      previous[i] = p == null ? -1 : p;
      result[i] = x[i];
      int j = previous[i];
      for (int k = 0; k < 4 && j >= 0; k++, j = previous[j]) {
        if (x[j] == x[i]) {
          result[i] = 0;
          result[i + n] = i - j;
          break;
        }
      }
    }
    return result;
  }

  // RAZE removes high zero bits. RARE removes high bits equal to those of
  // the preceding word. Select the split minimizing the literal/low-bit cost.
  private static void eliminate(long[] v, boolean repeat, BitOutput out) {
    int[] histogram = new int[65];
    for (int i = 0; i < v.length; i++) {
      histogram[bits(v[i] ^ (repeat && i > 0 ? v[i - 1] : 0))]++;
    }
    int keep = 64;
    int best = 0;
    int fit = 0;
    for (int b = 0; b < 64; b++) {
      fit += histogram[b];
      int saving = (64 - b) * fit - v.length;
      if (saving > best) {
        keep = b;
        best = saving;
      }
    }
    out.octet(keep);
    for (int i = 0; i < v.length; i++) {
      if (keep == 64) {
        out.put(v[i], 64);
      } else {
        long prev = repeat && i > 0 ? v[i - 1] : 0;
        boolean literal = ((prev ^ v[i]) >>> keep) != 0;
        out.put(literal ? 1 : 0, 1);
        out.put(v[i], literal ? 64 : keep);
      }
    }
  }

  private static long[] expand(BitInput in, int n, boolean repeat) {
    int keep = in.octet();
    require(keep <= 64);
    long[] v = new long[n];
    for (int i = 0; i < n; i++) {
      if (keep == 64 || in.get(1) != 0) {
        v[i] = in.get(64);
      } else {
        long prev = repeat && i > 0 ? v[i - 1] : 0;
        v[i] = (prev & (-1L << keep)) | in.get(keep);
      }
    }
    return v;
  }

  // HCLOG uses 32 subchunks, independently choosing whether to remap signs.
  private static void hclog(long[] v, BitOutput out) {
    for (int group = 0; group < 32; group++) {
      int from = group * v.length / 32;
      int end = (group + 1) * v.length / 32;
      if (from == end) {
        continue;
      }
      // Keep the reductions separate. Combining them can crash the JDK 17
      // C2 SuperWord pass when this method becomes hot.
      long direct = 0;
      for (int i = from; i < end; i++) {
        direct |= v[i];
      }
      long mapped = 0;
      for (int i = from; i < end; i++) {
        mapped |= zigzag(v[i]);
      }
      boolean remap = bits(mapped) < bits(direct);
      int b = bits(remap ? mapped : direct);
      out.octet(b | (remap ? 128 : 0));
      for (int i = from; i < end; i++) {
        out.put(remap ? zigzag(v[i]) : v[i], b);
      }
    }
  }

  private static void unhclog(BitInput in, long[] x, int n) {
    for (int group = 0; group < 32; group++) {
      int from = group * n / 32;
      int end = (group + 1) * n / 32;
      if (from == end) {
        continue;
      }
      int tag = in.octet();
      for (int i = from; i < end; i++) {
        long v = in.get(tag & 127);
        x[i] = signed((tag & 128) != 0 ? signed(v) : v);
      }
    }
  }
}
