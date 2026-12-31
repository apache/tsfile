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

import java.util.Arrays;

import static org.apache.tsfile.encoding.numeric.BitInput.require;
import static org.apache.tsfile.encoding.numeric.NumericBlock.bits;
import static org.apache.tsfile.encoding.numeric.NumericBlock.signed;
import static org.apache.tsfile.encoding.numeric.NumericBlock.zigzag;

/** Eight interleaved byte-renormalized rANS states and a block-local integer predictor. */
final class Rans8 {
  private static final int LANES = 8;
  private static final int ESCAPE = 31;
  private static final int PATCHED = 65;
  private static final int PLANES = 66;
  private static final int ENTROPY = 128;

  private Rans8() {}

  // The four predictors share their temporary symbol and renormalization buffers.
  private static final class Scratch {
    final byte[] quotients;
    byte[] planes;
    byte[] stack;

    Scratch(int n) {
      quotients = new byte[n];
      stack = new byte[n];
    }
  }

  static boolean encode(long[] x, BitOutput out, int budget) {
    if (out.size() >= budget) {
      return false;
    }
    long min = x[0];
    boolean constant = true;
    for (long v : x) {
      if (Long.compareUnsigned(v, min) < 0) {
        min = v;
      }
      constant &= v == x[0];
    }
    if (constant) {
      out.octet(4);
      out.varint(min);
      return out.size() <= budget;
    }
    BitOutput best = null;
    long[] codes = new long[x.length];
    Scratch scratch = new Scratch(x.length);
    int limit = budget - out.size();
    for (int predictor = 0; predictor <= 3; predictor++) {
      long seed = predictor == 0 ? min : predictor == 3 ? 0 : x[0];
      long last = seed;
      long stride = 0;
      for (int i = 0; i < x.length; i++) {
        long delta = x[i] - last;
        codes[i] =
            switch (predictor) {
              case 0 -> x[i] - seed;
              case 1 -> zigzag(delta);
              case 2 -> zigzag(delta - stride);
              default -> zigzag(x[i]);
            };
        last = x[i];
        stride = delta;
      }
      BitOutput candidate = new BitOutput(x.length);
      candidate.octet(predictor);
      candidate.varint(seed);
      if (candidate.size() >= limit) {
        continue;
      }
      BitOutput payload = choose(codes, limit - candidate.size(), scratch);
      if (payload != null) {
        candidate.append(payload.bytes());
        best = candidate;
        limit = candidate.size() - 1;
      }
    }
    if (best == null) {
      return false;
    }
    out.append(best.bytes());
    return true;
  }

  private static BitOutput choose(long[] codes, int budget, Scratch scratch) {
    int[] histogram = new int[65];
    long all = 0;
    for (long v : codes) {
      histogram[bits(v)]++;
      all |= v;
    }
    int width = bits(all);
    // The plane heuristic depends on whether another mode fits in one byte
    // per value. Keep that decision stable even under a smaller external budget.
    int limit = Math.max(codes.length, budget);
    BitOutput best = null;
    int size = 1 + (width * codes.length + 7) / 8;
    if (size <= limit) {
      best = new BitOutput(size);
      best.octet(width);
      for (long v : codes) {
        best.put(v, width);
      }
      limit = size - 1;
    }
    BitOutput patched = patched(codes, limit);
    if (patched != null) {
      best = patched;
      limit = best.size() - 1;
    }
    if (codes.length < 64 || limit < 22) {
      return best != null && best.size() <= budget ? best : null;
    }

    int median = 0;
    int count = histogram[0];
    while (count < codes.length / 2) {
      count += histogram[++median];
    }
    for (int cut = 3; cut >= 0; cut--) {
      int low = median - cut;
      if (low < 0 || low >= 64 || 22 + low * codes.length / 8 > limit) {
        continue;
      }
      BitOutput trial = quotients(codes, low, limit, scratch);
      if (trial != null) {
        best = trial;
        limit = best.size() - 1;
      }
    }
    // Entropy-code the byte planes with the same eight states. This path
    // needs no optional page-compressor library in either reader.
    limit = Math.min(limit, budget);
    if (width > 8 && limit >= 23 && (best == null || best.size() > codes.length)) {
      int planes = (width + 7) / 8;
      int countSymbols = codes.length * 2 * planes;
      if (scratch.planes == null || scratch.planes.length != countSymbols) {
        scratch.planes = new byte[countSymbols];
      }
      byte[] symbols = scratch.planes;
      int k = 0;
      for (int b = 0; b < planes * 8; b += 4) {
        for (long v : codes) {
          symbols[k++] = (byte) ((v >>> b) & 15);
        }
      }
      BitOutput trial = new BitOutput(codes.length);
      trial.octet(PLANES);
      trial.octet(planes);
      if (entropy(symbols, trial, limit, scratch)) {
        best = trial;
      }
    }
    return best != null && best.size() <= budget ? best : null;
  }

  // Small groups can be cheaper as packed low fields and sparse high patches.
  private static BitOutput patched(long[] codes, int limit) {
    if (limit < 1 + (codes.length + 127) / 128) {
      return null;
    }
    BitOutput out = new BitOutput(codes.length);
    out.octet(PATCHED);
    int[] histogram = new int[65];
    for (int start = 0; start < codes.length; start += 128) {
      int end = Math.min(codes.length, start + 128);
      Arrays.fill(histogram, 0);
      int max = 0;
      for (int i = start; i < end; i++) {
        int n = bits(codes[i]);
        histogram[n]++;
        max = Math.max(max, n);
      }
      int width = max;
      int cost = max * (end - start);
      int patches = 0;
      int high = 0;
      int tail = 0;
      for (int b = max - 1; b >= 0; b--) {
        high += histogram[b + 1];
        for (int k = b + 1; k <= max; k += 7) {
          tail += histogram[k];
        }
        int trial = b * (end - start) + 8 * (1 + high + tail);
        if (trial < cost) {
          width = b;
          cost = trial;
          patches = high;
        }
      }
      if (out.size() + 1 + (cost + 7) / 8 > limit) {
        return null;
      }
      out.octet(width | (patches == 0 ? 0 : 128));
      for (int i = start; i < end; i++) {
        out.put(codes[i], width);
      }
      if (patches != 0) {
        out.octet(patches);
        for (int i = start; i < end; i++) {
          long patch = codes[i] >>> width;
          if (patch != 0) {
            out.octet(i - start);
            out.varint(patch);
          }
        }
      }
    }
    return out;
  }

  private static BitOutput quotients(long[] codes, int low, int limit, Scratch scratch) {
    BitOutput out = new BitOutput(codes.length);
    out.octet(ENTROPY + low);
    byte[] symbols = scratch.quotients;
    int tail = low * codes.length;
    for (int i = 0; i < codes.length; i++) {
      long q = codes[i] >>> low;
      if (Long.compareUnsigned(q, ESCAPE) >= 0) {
        symbols[i] = ESCAPE;
        tail += 8 * Math.max(1, (bits(q - ESCAPE) + 6) / 7);
      } else {
        symbols[i] = (byte) q;
      }
    }
    if (!entropy(symbols, out, limit - (tail + 7) / 8, scratch)) {
      return null;
    }
    for (int i = 0; i < codes.length; i++) {
      out.put(codes[i], low);
      if (symbols[i] == ESCAPE) {
        out.varint((codes[i] >>> low) - ESCAPE);
      }
    }
    return out;
  }

  // Give each present symbol a slot, then apportion the rest by largest
  // remainder. Ties use symbol order, so no floating-point logarithms enter
  // the format or the choice of a model.
  private static int[] frequencies(byte[] symbols) {
    int[] freq = new int[32];
    int used = 0;
    for (byte s : symbols) {
      if (freq[s]++ == 0) {
        used++;
      }
    }
    int[] remainder = new int[32];
    Arrays.fill(remainder, -1);
    int remaining = 256;
    for (int s = 0; s < 32; s++) {
      if (freq[s] == 0) {
        continue;
      }
      int weight = (256 - used) * freq[s];
      freq[s] = 1 + weight / symbols.length;
      remainder[s] = weight % symbols.length;
      remaining -= freq[s];
    }
    while (remaining-- > 0) {
      int best = 0;
      for (int s = 1; s < 32; s++) {
        if (remainder[s] > remainder[best]) {
          best = s;
        }
      }
      freq[best]++;
      remainder[best] = -1;
    }
    return freq;
  }

  private static boolean entropy(byte[] symbols, BitOutput out, int limit, Scratch scratch) {
    if (out.size() + 4 + 1 + 2 * LANES > limit) {
      return false;
    }
    int[] freq = frequencies(symbols);
    int[] start = new int[32];
    int mask = 0;
    for (int i = 0; i < 32; i++) {
      if (freq[i] > 0) {
        mask |= 1 << i;
      }
      if (i > 0) {
        start[i] = start[i - 1] + freq[i - 1];
      }
    }
    out.put(mask, 32);
    for (int f : freq) {
      if (f != 0) {
        out.octet(f - 1);
      }
    }
    // Once the model, final states and emitted bytes exceed the incumbent,
    // no remaining symbols can make this candidate smaller.
    int available = limit - out.size() - 2 * LANES;
    if (available < 0) {
      return false;
    }
    int[] states = new int[LANES];
    Arrays.fill(states, 256);
    if (scratch.stack.length < Math.min(available, symbols.length)) {
      scratch.stack = new byte[Math.min(available, symbols.length)];
    }
    byte[] stack = scratch.stack;
    int used = 0;
    for (int i = symbols.length - 1; i >= 0; i--) {
      int s = symbols[i];
      int f = freq[s];
      int state = states[i % LANES];
      if (state >= 256 * f) {
        if (used == available) {
          return false;
        }
        stack[used++] = (byte) state;
        state >>>= 8;
      }
      states[i % LANES] = (state / f) * 256 + state % f + start[s];
    }
    for (int state : states) {
      out.put(state, 16);
    }
    while (used > 0) {
      out.octet(stack[--used]);
    }
    return true;
  }

  private static byte[] symbols(BitInput in, int n) {
    int mask = (int) in.get(32);
    int[] start = new int[32];
    int[] freq = new int[32];
    byte[] table = new byte[256];
    int used = 0;
    for (int s = 0; s < 32; s++) {
      if ((mask & (1 << s)) == 0) {
        continue;
      }
      freq[s] = in.octet() + 1;
      start[s] = used;
      used += freq[s];
      require(used <= 256);
      Arrays.fill(table, start[s], used, (byte) s);
    }
    require(used == 256);
    int[] states = new int[LANES];
    for (int i = 0; i < LANES; i++) {
      states[i] = (int) in.get(16);
      require(states[i] >= 256);
    }
    byte[] result = new byte[n];
    for (int i = 0; i < n; i++) {
      int state = states[i % LANES];
      int slot = state & 255;
      int s = table[slot];
      result[i] = (byte) s;
      state = (state >>> 8) * freq[s] + slot - start[s];
      states[i % LANES] = state < 256 ? (state << 8) | in.octet() : state;
    }
    for (int state : states) {
      require(state == 256);
    }
    return result;
  }

  private static void unpatch(BitInput in, long[] x, int n) {
    for (int start = 0; start < n; start += 128) {
      int end = Math.min(n, start + 128);
      int tag = in.octet();
      int width = tag & 127;
      for (int i = start; i < end; i++) {
        x[i] = in.get(width);
      }
      if ((tag & 128) != 0) {
        int patches = in.octet();
        require(width < 64 && patches > 0 && patches <= end - start);
        int prev = -1;
        for (int j = 0; j < patches; j++) {
          int p = in.octet();
          long high = in.varint();
          require(p > prev && p < end - start && high != 0 && bits(high) <= 64 - width);
          x[start + p] |= high << width;
          prev = p;
        }
      }
    }
  }

  static void decode(BitInput in, long[] x, int n) {
    int pred = in.octet();
    long seed = in.varint();
    require(pred <= 4 && (pred != 3 || seed == 0));
    if (pred == 4) {
      Arrays.fill(x, 0, n, seed);
      return;
    }
    int tag = in.octet();
    if (tag <= 64) {
      for (int i = 0; i < n; i++) {
        x[i] = in.get(tag);
      }
    } else if (tag == PATCHED) {
      unpatch(in, x, n);
    } else if (tag == PLANES) {
      int planes = in.octet();
      require(planes >= 1 && planes <= 8);
      byte[] symbols = symbols(in, n * 2 * planes);
      Arrays.fill(x, 0, n, 0L);
      for (int k = 0; k < symbols.length; k++) {
        require(symbols[k] < 16);
        x[k % n] |= (long) symbols[k] << (4 * (k / n));
      }
    } else {
      require(tag >= ENTROPY && tag < ENTROPY + 64);
      int low = tag - ENTROPY;
      byte[] symbols = symbols(in, n);
      for (int i = 0; i < n; i++) {
        long lower = in.get(low);
        long high = symbols[i];
        if (high == ESCAPE) {
          high += in.varint();
          require(Long.compareUnsigned(high, ESCAPE) >= 0);
        }
        require(bits(high) <= 64 - low);
        x[i] = (high << low) | lower;
      }
    }
    long stride = 0;
    for (int i = 0; i < n; i++) {
      switch (pred) {
        case 0 -> x[i] += seed;
        case 1 -> {
          seed += signed(x[i]);
          x[i] = seed;
        }
        case 2 -> {
          stride += signed(x[i]);
          seed += stride;
          x[i] = seed;
        }
        case 3 -> x[i] = signed(x[i]);
        default -> throw new AssertionError(pred);
      }
    }
  }
}
