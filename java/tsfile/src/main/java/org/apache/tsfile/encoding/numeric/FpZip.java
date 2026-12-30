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
 * Full-precision one-dimensional FPZIP. The Lorenzo predictor is the preceding sample. Code the
 * signed bit length with an adaptive 129-symbol model and the remaining bits with a uniform model,
 * both in one 32-bit arithmetic interval.
 */
final class FpZip {
  private static final long TOP = 1L << 32;
  private static final long HALF = TOP >>> 1;
  private static final long QUARTER = TOP >>> 2;
  private static final int ZERO = 64;
  private final int[] frequency = new int[129];
  private int total = 129;
  private long low;
  private long high = TOP - 1;
  private long code;
  private int pending;

  private FpZip() {
    Arrays.fill(frequency, 1);
  }

  private static long ordered(long word) {
    return word ^ ((word >> 63) | Long.MIN_VALUE);
  }

  static void encode(long[] words, int n, BitOutput out) {
    FpZip model = new FpZip();
    long prediction = ordered(0);
    for (int i = 0; i < n; i++) {
      long value = ordered(words[i]);
      boolean smaller = Long.compareUnsigned(value, prediction) < 0;
      long delta = smaller ? prediction - value : value - prediction;
      int width = bits(delta);
      int symbol = smaller ? ZERO - width : ZERO + width;
      int start = 0;
      for (int s = 0; s < symbol; s++) {
        start += model.frequency[s];
      }
      model.write(out, start, model.frequency[symbol]++, model.total++);
      for (int shift = 0; shift < width - 1; shift += 16) {
        int scale = 1 << Math.min(16, width - 1 - shift);
        model.write(out, (int) (delta >>> shift) & (scale - 1), 1, scale);
      }
      prediction = value;
    }
    model.pending++;
    model.emit(out, model.low < QUARTER ? 0 : 1);
    // Supply all the bits the decoder needs, including its lookahead.
    out.put(0, 30);
  }

  static void decode(BitInput in, long[] words, int n) {
    FpZip model = new FpZip();
    for (int i = 0; i < 32; i++) {
      model.code = (model.code << 1) | in.get(1);
    }
    long prediction = ordered(0);
    for (int i = 0; i < n; i++) {
      int point = model.point(model.total);
      int symbol = 0;
      int start = 0;
      while (start + model.frequency[symbol] <= point) {
        start += model.frequency[symbol++];
      }
      model.read(in, start, model.frequency[symbol]++, model.total++);
      int width = Math.abs(symbol - ZERO);
      long delta = width == 0 ? 0 : 1L << (width - 1);
      for (int shift = 0; shift < width - 1; shift += 16) {
        int scale = 1 << Math.min(16, width - 1 - shift);
        int part = model.point(scale);
        model.read(in, part, 1, scale);
        delta |= (long) part << shift;
      }
      long value = symbol < ZERO ? prediction - delta : prediction + delta;
      require(
          Integer.signum(Long.compareUnsigned(value, prediction)) == Integer.signum(symbol - ZERO));
      words[i] = value < 0 ? value ^ Long.MIN_VALUE : ~value;
      prediction = value;
    }
    require(model.code == (model.low < QUARTER ? QUARTER : HALF));
  }

  private int point(int scale) {
    require(low <= code && code <= high);
    return (int) (((code - low + 1) * scale - 1) / (high - low + 1));
  }

  private void shrink(int base, int freq, int scale) {
    long span = high - low + 1;
    high = low + span * (base + freq) / scale - 1;
    low += span * base / scale;
  }

  private long offset() {
    if (high < HALF) {
      return 0;
    }
    if (low >= HALF) {
      return HALF;
    }
    if (low >= QUARTER && high < 3 * QUARTER) {
      return QUARTER;
    }
    return -1;
  }

  private void emit(BitOutput out, int bit) {
    out.put(bit, 1);
    while (pending > 0) {
      out.put(bit ^ 1, 1);
      pending--;
    }
  }

  private void write(BitOutput out, int base, int freq, int scale) {
    shrink(base, freq, scale);
    for (long origin = offset(); origin >= 0; origin = offset()) {
      if (origin == QUARTER) {
        pending++;
      } else {
        emit(out, origin == 0 ? 0 : 1);
      }
      low = (low - origin) << 1;
      high = ((high - origin) << 1) | 1;
    }
  }

  private void read(BitInput in, int base, int freq, int scale) {
    shrink(base, freq, scale);
    for (long origin = offset(); origin >= 0; origin = offset()) {
      low = (low - origin) << 1;
      high = ((high - origin) << 1) | 1;
      code = ((code - origin) << 1) | in.get(1);
    }
  }
}
