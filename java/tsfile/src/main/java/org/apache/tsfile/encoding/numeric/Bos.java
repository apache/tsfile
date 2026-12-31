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

/** Bit packing with outlier separation, with independent frames of reference. */
final class Bos {
  private Bos() {}

  static void encode(long[] x, int n, BitOutput out) {
    out.varint(x[0]);
    if (n == 1) {
      return;
    }
    int size = n - 1;
    long[] codes = new long[size];
    long[] sorted = new long[size];
    for (int i = 0; i < size; i++) {
      codes[i] = zigzag(x[i + 1] - x[i]);
      sorted[i] = codes[i] ^ Long.MIN_VALUE;
    }
    // Bias only for sorting, so the order is unsigned on both platforms.
    Arrays.sort(sorted);
    for (int i = 0; i < size; i++) {
      sorted[i] ^= Long.MIN_VALUE;
    }
    Range range = new Range(sorted);
    out.varint(range.outliers);
    out.varint(range.base);
    out.octet(range.width);
    boolean[] outside = new boolean[size];
    if (range.outliers > 0) {
      out.varint(range.otherBase);
      out.octet(range.otherWidth);
      int next = 0;
      for (int i = 0; i < size; i++) {
        outside[i] =
            Long.compareUnsigned(codes[i], range.base) < 0
                || Long.compareUnsigned(codes[i], range.end) > 0;
        if (10 * range.outliers < size) {
          if (outside[i]) {
            out.varint(i - next);
            next = i + 1;
          }
        } else {
          out.put(outside[i] ? 1 : 0, 1);
        }
      }
    }
    for (int i = 0; i < size; i++) {
      if (outside[i]) {
        out.put(codes[i] - range.otherBase, range.otherWidth);
      } else {
        out.put(codes[i] - range.base, range.width);
      }
    }
  }

  private static final class Range {
    long base;
    long end;
    int width;
    long otherBase;
    int otherWidth;
    int outliers;

    // For each possible packed width, slide a window over sorted deltas.
    // The exception span is determined by the two remaining tails.
    Range(long[] sorted) {
      int size = sorted.length;
      base = sorted[0];
      end = sorted[size - 1];
      width = bits(end - base);
      int best = size * width;
      int maxWidth = width;
      for (int b = 0; b < maxWidth; b++) {
        long mask = (1L << b) - 1;
        int right = 0;
        for (int left = 0; left <= size / 2; left++) {
          if (left > 0 && sorted[left] == sorted[left - 1]) {
            continue;
          }
          while (right < size && Long.compareUnsigned(sorted[right] - sorted[left], mask) <= 0) {
            right++;
          }
          int count = right - left;
          int outside = size - count;
          if (outside == 0 || outside > size / 2) {
            continue;
          }
          long lo = left == 0 ? sorted[right] : sorted[0];
          long hi = right == size ? sorted[left - 1] : sorted[size - 1];
          int extra = bits(hi - lo);
          int cost =
              b * count
                  + extra * outside
                  + Math.min(size, 10 * outside)
                  + 8
                  + 8 * Math.max(1, (bits(lo) + 6) / 7);
          if (cost < best) {
            best = cost;
            base = sorted[left];
            end = sorted[right - 1];
            width = b;
            otherBase = lo;
            otherWidth = extra;
            outliers = outside;
          }
        }
      }
    }
  }

  static void decode(BitInput in, long[] x, int n) {
    x[0] = in.varint();
    if (n == 1) {
      return;
    }
    int size = n - 1;
    int outliers = in.bounded(size / 2);
    long base = in.varint();
    int width = in.octet();
    require(width <= 64);
    boolean[] outside = new boolean[size];
    long otherBase = 0;
    int otherWidth = 0;
    if (outliers > 0) {
      otherBase = in.varint();
      otherWidth = in.octet();
      require(otherWidth <= 64);
      if (10 * outliers < size) {
        int next = 0;
        for (int k = 0; k < outliers; k++) {
          int p = next + in.bounded(size - 1 - next);
          outside[p] = true;
          next = p + 1;
        }
      } else {
        int count = 0;
        for (int i = 0; i < size; i++) {
          outside[i] = in.get(1) != 0;
          if (outside[i]) {
            count++;
          }
        }
        require(count == outliers);
      }
    }
    for (int i = 0; i < size; i++) {
      long minimum = outside[i] ? otherBase : base;
      long code = minimum + in.get(outside[i] ? otherWidth : width);
      require(Long.compareUnsigned(code, minimum) >= 0);
      x[i + 1] = x[i] + signed(code);
    }
  }
}
