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

import org.apache.tsfile.file.metadata.enums.TSEncoding;

import java.util.Arrays;

import static org.apache.tsfile.encoding.numeric.BitInput.require;
import static org.apache.tsfile.encoding.numeric.NumericBlock.bits;
import static org.apache.tsfile.encoding.numeric.NumericBlock.signed;
import static org.apache.tsfile.encoding.numeric.NumericBlock.zigzag;

/** Integer codecs. The 32-bit packers process low and high limbs separately. */
final class IntegerCodecs {
  private static final int PFOR_GROUP = 128;
  private static final int MODEL_GROUP = 512;
  private static final int[] COUNTS = {240, 120, 60, 30, 20, 15, 12, 10, 8, 7, 6, 5, 4, 3, 2, 1};
  private static final int[] WIDTHS = {0, 0, 1, 2, 3, 4, 5, 6, 7, 8, 10, 12, 15, 20, 30, 60};
  private static final long UINT = 0xffff_ffffL;

  private IntegerCodecs() {}

  static void encode(TSEncoding codec, long[] x, int n, int width, BitOutput out) {
    if (codec == TSEncoding.DBP) {
      out.put(x[0], width * 8);
      for (int i = 1; i < n; i++) {
        long delta = x[i] - x[i - 1];
        out.varint(zigzag(width == 4 ? (int) delta : delta));
      }
    } else if (codec == TSEncoding.LECO) {
      for (int start = 0; start < n; start += MODEL_GROUP) {
        fit(x, start, Math.min(n - start, MODEL_GROUP), width, out);
      }
    } else if (codec == TSEncoding.SVB) {
      encodeLimbs(codec, x, n, width, false, out);
    } else {
      long sign = 1L << (width * 8 - 1);
      boolean negative = false;
      for (int i = 0; i < n; i++) {
        if ((x[i] & sign) != 0) {
          negative = true;
          break;
        }
      }
      if (!negative) {
        out.octet(0);
        encodeLimbs(codec, x, n, width, false, out);
        return;
      }
      BitOutput direct = new BitOutput(n);
      BitOutput mapped = new BitOutput(n);
      encodeLimbs(codec, x, n, width, false, direct);
      encodeLimbs(codec, x, n, width, true, mapped);
      boolean useMapping = mapped.size() < direct.size();
      out.octet(useMapping ? 1 : 0);
      out.append((useMapping ? mapped : direct).bytes());
    }
  }

  private static void encodeLimbs(
      TSEncoding codec, long[] x, int n, int width, boolean mapped, BitOutput out) {
    long[] limb = new long[n];
    for (int shift = 0; shift < width * 8; shift += 32) {
      for (int i = 0; i < n; i++) {
        // Apply ZigZag to the signed value before splitting it into 32-bit limbs.
        long word = mapped ? zigzag(width == 4 ? (int) x[i] : x[i]) : x[i];
        limb[i] = (word >>> shift) & UINT;
      }
      switch (codec) {
        case FASTPFOR -> patch(limb, out);
        case SIMPLE8B -> simple(limb, out);
        case SVB -> stream(limb, out);
        default -> throw new AssertionError(codec);
      }
    }
  }

  static void decode(TSEncoding codec, BitInput in, long[] x, int n, int width) {
    if (codec == TSEncoding.DBP) {
      x[0] = in.get(width * 8);
      for (int i = 1; i < n; i++) {
        long delta = in.varint();
        require(width == 8 || (delta >>> 32) == 0);
        long v = x[i - 1] + signed(delta);
        x[i] = width == 4 ? v & UINT : v;
      }
    } else if (codec == TSEncoding.LECO) {
      for (int start = 0; start < n; start += MODEL_GROUP) {
        reconstruct(in, x, start, Math.min(n - start, MODEL_GROUP), width);
      }
    } else {
      int mapping = codec == TSEncoding.SVB ? 0 : in.octet();
      require(mapping <= 1);
      Arrays.fill(x, 0, n, 0L);
      for (int shift = 0; shift < width * 8; shift += 32) {
        switch (codec) {
          case FASTPFOR -> unpatch(in, x, n, shift);
          case SIMPLE8B -> unsimple(in, x, n, shift);
          case SVB -> unstream(in, x, n, shift);
          default -> throw new AssertionError(codec);
        }
      }
      if (mapping != 0) {
        for (int i = 0; i < n; i++) {
          long word = signed(x[i]);
          x[i] = width == 4 ? word & UINT : word;
        }
      }
    }
  }

  // Fit a least-squares line using positions 0..n-1. Storing the fitted rise over
  // the whole group retains fractional slopes without platform-dependent FP math.
  private static long nearest(long v, int divisor) {
    return (v + (v < 0 ? -divisor / 2 : divisor / 2)) / divisor;
  }

  private static long predict(long base, long rise, int i, int n) {
    return base + nearest(rise * i, Math.max(1, n - 1));
  }

  private static void fit(long[] x, int start, int n, int width, BitOutput out) {
    long origin = x[start];
    long sum = 0;
    long covariance = 0;
    for (int i = 0; i < n; i++) {
      long y = x[start + i] - origin;
      if (width == 4) {
        y = (int) y;
      }
      // The bound keeps both centered sums and rise*i within signed 64 bits.
      // Very wide data use a constant predictor and still have exact residuals.
      if (y < -(1L << 40) || y > (1L << 40)) {
        sum = 0;
        covariance = 0;
        break;
      }
      sum += y;
      covariance += (2 * i - n + 1) * y;
    }
    long rise = nearest(6 * covariance, n * (n + 1));
    long base = origin + nearest(2 * sum - n * rise, 2 * n);
    out.put(base, width * 8);
    out.varint(zigzag(rise));
    long residuals = 0;
    for (int i = 0; i < n; i++) {
      long d = x[start + i] - predict(base, rise, i, n);
      residuals |= zigzag(width == 4 ? (int) d : d);
    }
    int b = bits(residuals);
    out.octet(b);
    for (int i = 0; i < n; i++) {
      long d = x[start + i] - predict(base, rise, i, n);
      out.put(zigzag(width == 4 ? (int) d : d), b);
    }
  }

  private static void reconstruct(BitInput in, long[] x, int start, int n, int width) {
    long base = in.get(width * 8);
    long rise = signed(in.varint());
    int b = in.octet();
    require(b <= width * 8 && rise >= -(1L << 42) && rise <= (1L << 42));
    for (int i = 0; i < n; i++) {
      long v = predict(base, rise, i, n) + signed(in.get(b));
      x[start + i] = width == 4 ? v & UINT : v;
    }
  }

  // FastPFOR: cost a common low-bit width, patch exceptions with separate
  // position and high-bit streams, and use VariableByte for the final tail.
  private static void patch(long[] v, BitOutput out) {
    int[] histogram = new int[33];
    int start = 0;
    for (; start + PFOR_GROUP <= v.length; start += PFOR_GROUP) {
      Arrays.fill(histogram, 0);
      int max = 0;
      for (int i = start; i < start + PFOR_GROUP; i++) {
        int b = bits(v[i]);
        histogram[b]++;
        max = Math.max(max, b);
      }
      int width = max;
      int cost = max * PFOR_GROUP;
      int exceptions = 0;
      int above = 0;
      for (int b = max - 1; b >= 0; b--) {
        above += histogram[b + 1];
        int patchBits = max - b == 1 ? 0 : max - b;
        int trial = b * PFOR_GROUP + 8 + above * (8 + patchBits);
        if (trial < cost) {
          cost = trial;
          width = b;
          exceptions = above;
        }
      }
      out.octet(width);
      out.octet(exceptions);
      for (int i = 0; i < PFOR_GROUP; i++) {
        out.put(v[start + i], width);
      }
      if (exceptions != 0) {
        out.octet(max - width);
        for (int i = 0; i < PFOR_GROUP; i++) {
          if ((v[start + i] >>> width) != 0) {
            out.octet(i);
          }
        }
        if (max - width > 1) {
          for (int i = 0; i < PFOR_GROUP; i++) {
            long high = v[start + i] >>> width;
            if (high != 0) {
              out.put(high, max - width);
            }
          }
        }
      }
    }
    for (; start < v.length; start++) {
      out.varint(v[start]);
    }
  }

  private static void unpatch(BitInput in, long[] x, int n, int shift) {
    int start = 0;
    int[] positions = new int[PFOR_GROUP];
    for (; start + PFOR_GROUP <= n; start += PFOR_GROUP) {
      int b = in.octet();
      int exceptions = in.octet();
      require(b <= 32 && exceptions <= PFOR_GROUP);
      for (int i = 0; i < PFOR_GROUP; i++) {
        x[start + i] |= in.get(b) << shift;
      }
      if (exceptions != 0) {
        int extra = in.octet();
        require(extra > 0 && b + extra <= 32);
        for (int i = 0; i < exceptions; i++) {
          int p = in.octet();
          require(p < PFOR_GROUP && (i == 0 || p > positions[i - 1]));
          positions[i] = p;
        }
        for (int i = 0; i < exceptions; i++) {
          long high = extra == 1 ? 1 : in.get(extra);
          require(high != 0);
          x[start + positions[i]] |= high << (shift + b);
        }
      }
    }
    for (; start < n; start++) {
      long value = in.varint();
      require((value >>> 32) == 0);
      x[start] |= value << shift;
    }
  }

  private static void simple(long[] v, BitOutput out) {
    int i = 0;
    while (i < v.length) {
      int selector = 0;
      while (selector < 15) {
        int n = Math.min(COUNTS[selector], v.length - i);
        int j = 0;
        while (j < n && bits(v[i + j]) <= WIDTHS[selector]) {
          j++;
        }
        if (j == n) {
          break;
        }
        selector++;
      }
      int n = Math.min(COUNTS[selector], v.length - i);
      int b = WIDTHS[selector];
      long word = (long) selector << 60;
      for (int j = 0; j < n; j++) {
        word |= v[i + j] << (b * j);
      }
      out.put(word, 64);
      i += n;
    }
  }

  private static void unsimple(BitInput in, long[] x, int n, int shift) {
    for (int i = 0; i < n; ) {
      long word = in.get(64);
      int selector = (int) (word >>> 60);
      word &= (1L << 60) - 1;
      int count = Math.min(COUNTS[selector], n - i);
      int b = WIDTHS[selector];
      for (int j = 0; j < count; j++) {
        long value = word & ((1L << b) - 1);
        require(value <= UINT);
        x[i++] |= value << shift;
        word >>>= b;
      }
      require(word == 0);
    }
  }

  private static void stream(long[] v, BitOutput out) {
    byte[] control = new byte[(v.length + 3) / 4];
    for (int i = v.length - 1; i >= 0; i--) {
      if (i != 0) {
        v[i] = (v[i] - v[i - 1]) & UINT;
      }
      int code = Math.max(0, bits(v[i]) - 1) / 8;
      control[i / 4] |= (byte) (code << (2 * (i % 4)));
    }
    out.append(control);
    for (int i = 0; i < v.length; i++) {
      int code = (control[i / 4] >>> (2 * (i % 4))) & 3;
      out.put(v[i], 8 * (code + 1));
    }
  }

  private static void unstream(BitInput in, long[] x, int n, int shift) {
    int[] control = new int[(n + 3) / 4];
    for (int i = 0; i < control.length; i++) {
      control[i] = in.octet();
    }
    if (n % 4 != 0) {
      require((control[control.length - 1] >>> (2 * (n % 4))) == 0);
    }
    long v = 0;
    for (int i = 0; i < n; i++) {
      int code = (control[i / 4] >>> (2 * (i % 4))) & 3;
      v = (v + in.get(8 * (code + 1))) & UINT;
      x[i] |= v << shift;
    }
  }
}
