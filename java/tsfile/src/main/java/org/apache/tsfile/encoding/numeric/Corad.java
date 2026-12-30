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

/**
 * A single-column CORAD dictionary. Consecutive 40-value segments are signals. Each selects one of
 * the last four normalized segments, with coefficient +1 or -1, or an empty dictionary. Two sparse
 * XOR streams make both the projection and the normalization reversible.
 */
final class Corad {
  private static final int SEGMENT = 40;
  private static final int ATOMS = 4;

  private Corad() {}

  private static long prediction(long z, double center, double scale) {
    double product = Double.longBitsToDouble(z) * scale;
    double value = product + center;
    return Double.isFinite(value) ? Double.doubleToRawLongBits(value) : 0;
  }

  private static long reference(long[] z, int i, int selector) {
    if (selector == 0) {
      return i == 0 ? 0 : z[i - 1];
    }
    int distance = (selector + 1) / 2;
    long sign = (selector & 1) == 0 ? Long.MIN_VALUE : 0;
    return z[i - distance * SEGMENT] ^ sign;
  }

  private static void sparse(long value, BitOutput out) {
    int width = bits(value);
    out.put(width == 0 ? 0 : 1, 1);
    if (width > 0) {
      out.put(width - 1, 6);
      out.put(value, width - 1);
    }
  }

  private static long residual(BitInput in) {
    if (in.get(1) == 0) {
      return 0;
    }
    int b = (int) in.get(6);
    return (1L << b) | in.get(b);
  }

  static void encode(long[] words, int n, BitOutput out) {
    boolean constant = true;
    double magnitude = 0;
    int finite = 0;
    for (int i = 0; i < n; i++) {
      constant &= words[i] == words[0];
      double value = Double.longBitsToDouble(words[i]);
      if (Double.isFinite(value)) {
        magnitude = Math.max(magnitude, Math.abs(value));
        finite++;
      }
    }
    if (constant) {
      out.octet(0);
      out.put(words[0], 64);
      return;
    }

    double center = 0;
    double scale = 1;
    if (magnitude > 0) {
      for (int i = 0; i < n; i++) {
        double v = Double.longBitsToDouble(words[i]);
        if (Double.isFinite(v)) {
          center += v / magnitude;
        }
      }
      center /= finite;
      double sum = 0;
      for (int i = 0; i < n; i++) {
        double v = Double.longBitsToDouble(words[i]);
        if (Double.isFinite(v)) {
          double diff = v / magnitude - center;
          sum += diff * diff;
        }
      }
      center *= magnitude;
      if (!Double.isFinite(center)) {
        center = 0;
      }
      double deviation = Math.sqrt(sum / finite) * magnitude;
      if (Double.isFinite(deviation) && deviation > 0) {
        scale = deviation;
      }
    }
    out.octet(1);
    out.put(Double.doubleToRawLongBits(center), 64);
    out.put(Double.doubleToRawLongBits(scale), 64);
    long[] z = new long[n];
    for (int i = 0; i < n; i++) {
      double v = (Double.longBitsToDouble(words[i]) - center) / scale;
      if (Double.isFinite(v)) {
        z[i] = Double.doubleToRawLongBits(v);
      }
    }
    for (int start = 0; start < n; start += SEGMENT) {
      int end = Math.min(n, start + SEGMENT);
      int best = Integer.MAX_VALUE;
      int selector = 0;
      for (int s = 0; s <= 2 * Math.min(ATOMS, start / SEGMENT); s++) {
        int cost = 0;
        for (int i = start; i < end; i++) {
          int width = bits(z[i] ^ reference(z, i, s));
          cost += width == 0 ? 1 : width + 6;
        }
        if (cost < best) {
          best = cost;
          selector = s;
        }
      }
      out.put(selector, 4);
      for (int i = start; i < end; i++) {
        sparse(z[i] ^ reference(z, i, selector), out);
      }
    }
    for (int i = 0; i < n; i++) {
      sparse(words[i] ^ prediction(z[i], center, scale), out);
    }
  }

  static void decode(BitInput in, long[] x, int n) {
    int mode = in.octet();
    if (mode == 0) {
      Arrays.fill(x, 0, n, in.get(64));
      return;
    }
    require(mode == 1);
    double center = Double.longBitsToDouble(in.get(64));
    double scale = Double.longBitsToDouble(in.get(64));
    require(Double.isFinite(center) && Double.isFinite(scale) && scale > 0);
    for (int start = 0; start < n; start += SEGMENT) {
      int selector = (int) in.get(4);
      require(selector <= 2 * Math.min(ATOMS, start / SEGMENT));
      for (int i = start; i < Math.min(n, start + SEGMENT); i++) {
        x[i] = reference(x, i, selector) ^ residual(in);
        require(Double.isFinite(Double.longBitsToDouble(x[i])));
      }
    }
    for (int i = 0; i < n; i++) {
      x[i] = prediction(x[i], center, scale) ^ residual(in);
    }
  }
}
