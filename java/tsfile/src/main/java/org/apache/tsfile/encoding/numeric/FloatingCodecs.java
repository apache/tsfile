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
import static org.apache.tsfile.encoding.numeric.Decimal.EXCEPTION;
import static org.apache.tsfile.encoding.numeric.Decimal.LIMIT;
import static org.apache.tsfile.encoding.numeric.Decimal.POWERS;
import static org.apache.tsfile.encoding.numeric.NumericBlock.bits;
import static org.apache.tsfile.encoding.numeric.NumericBlock.signed;
import static org.apache.tsfile.encoding.numeric.NumericBlock.zigzag;

/** Exact profiles of the decimal, erasure and dictionary-based floating-point encodings. */
final class FloatingCodecs {
  private static final int[] LEADING = {0, 8, 12, 16, 18, 20, 22, 24};
  private static final int BUFF_SCALE = 10000;

  private FloatingCodecs() {}

  static void encode(TSEncoding codec, long[] x, int n, BitOutput out) {
    switch (codec) {
      case BUFF -> buff(x, n, out);
      case CORAD -> Corad.encode(x, n, out);
      case PONGO, ELF, ELF_PLUS -> transform(codec, x, n, out);
      default -> throw new AssertionError(codec);
    }
  }

  static void decode(TSEncoding codec, BitInput in, long[] x, int n) {
    switch (codec) {
      case BUFF -> unbuff(in, x, n);
      case CORAD -> Corad.decode(in, x, n);
      case PONGO, ELF, ELF_PLUS -> inverse(codec, in, x, n);
      default -> throw new AssertionError(codec);
    }
  }

  // BUFF stores the offset planes most significant first. Out-of-grid values
  // have no decimal representation in the payload, only an exact exception.
  private static void buff(long[] x, int n, BitOutput out) {
    long[] scaled = new long[n];
    long base = LIMIT;
    long max = -LIMIT;
    int exceptions = 0;
    for (int i = 0; i < n; i++) {
      long s = Decimal.exact(x[i], BUFF_SCALE, false);
      scaled[i] = s;
      if (s == EXCEPTION) {
        exceptions++;
      } else {
        base = Math.min(base, s);
        max = Math.max(max, s);
      }
    }
    if (exceptions == n) {
      base = max = 0;
    }
    int b = bits(max - base);
    out.varint(zigzag(base));
    out.octet(b | (exceptions == 0 ? 0 : 128));
    if (exceptions != 0) {
      for (long v : scaled) {
        out.put(v == EXCEPTION ? 1 : 0, 1);
      }
      for (int i = 0; i < n; i++) {
        if (scaled[i] == EXCEPTION) {
          out.put(x[i], 64);
        }
      }
    }
    for (int shift = ((b + 7) / 8 - 1) * 8; shift >= 0; shift -= 8) {
      for (long v : scaled) {
        if (v != EXCEPTION) {
          out.put((v - base) >>> shift, Math.min(8, b - shift));
        }
      }
    }
  }

  private static void unbuff(BitInput in, long[] x, int n) {
    long base = signed(in.varint());
    int tag = in.octet();
    int b = tag & 127;
    require(base >= -LIMIT && base <= LIMIT && b <= 54);
    boolean[] exception = new boolean[n];
    Arrays.fill(x, 0, n, 0L);
    if ((tag & 128) != 0) {
      for (int i = 0; i < n; i++) {
        exception[i] = in.get(1) != 0;
      }
      for (int i = 0; i < n; i++) {
        if (exception[i]) {
          x[i] = in.get(64);
        }
      }
    }
    for (int shift = ((b + 7) / 8 - 1) * 8; shift >= 0; shift -= 8) {
      for (int i = 0; i < n; i++) {
        if (!exception[i]) {
          x[i] |= in.get(Math.min(8, b - shift)) << shift;
        }
      }
    }
    for (int i = 0; i < n; i++) {
      if (!exception[i]) {
        require(base + x[i] <= LIMIT);
        x[i] = Decimal.restore(base + x[i], BUFF_SCALE, false);
      }
    }
  }

  private static int exponent(long word) {
    return (int) ((word >>> 52) & 2047) - 1023;
  }

  private static int decimalOrder(double value) {
    int order = 0;
    while (order < 16 && value >= POWERS[order + 1]) {
      order++;
    }
    if (order > 0) {
      return order;
    }
    while (order > -16 && value < 1.0 / POWERS[-order]) {
      order--;
    }
    return order;
  }

  private static long reverse(long value, int width) {
    return Long.reverse(value) >>> (64 - width);
  }

  // Pongo puts the reversed decimal fraction at the top of the unused
  // mantissa field. The field's final one bit supplies its original length.
  private static long restorePongo(long prime, int zeros) {
    int available = 52 - Math.max(0, exponent(prime));
    if (available <= 0) {
      return EXCEPTION;
    }
    long fraction = reverse(prime, available);
    if (fraction == 0) {
      return EXCEPTION;
    }
    int d = 1;
    while (d < 16 && fraction >= POWERS[d]) {
      d++;
    }
    d += zeros;
    if (d > 16) {
      return EXCEPTION;
    }
    long integral = (long) Math.abs(Double.longBitsToDouble(prime));
    if (integral > (LIMIT - fraction) / POWERS[d]) {
      return EXCEPTION;
    }
    long coordinate = integral * POWERS[d] + fraction;
    return Decimal.restore(prime < 0 ? -coordinate : coordinate, POWERS[d], false);
  }

  private static long restoreElf(long prime, int beta) {
    double magnitude = Math.abs(Double.longBitsToDouble(prime));
    if (!(magnitude > 0 && magnitude < POWERS[16])) {
      return EXCEPTION;
    }
    int order = decimalOrder(magnitude);
    int alpha = beta - order - 1;
    if (alpha < 0 || alpha > 16) {
      return EXCEPTION;
    }
    double restored =
        beta == 0 ? 1.0 / POWERS[alpha] : Math.ceil(magnitude * POWERS[alpha]) / POWERS[alpha];
    return Double.doubleToRawLongBits(prime < 0 ? -restored : restored);
  }

  private static void transform(TSEncoding codec, long[] x, int n, BitOutput out) {
    Window window = new Window(codec);
    long previous = 0;
    int previousTag = -1;
    for (int i = 0; i < n; i++) {
      long word = x[i];
      long prime = word;
      int tag = -1;
      int d = Decimal.places(word);
      if (d > 0 && codec == TSEncoding.PONGO) {
        long fraction = Math.abs(Decimal.exact(word, POWERS[d], false)) % POWERS[d];
        int available = 52 - Math.max(0, exponent(word));
        if (fraction != 0 && bits(fraction) <= available) {
          int zeros = 0;
          while (zeros < d - 1 && fraction < POWERS[d - zeros - 1]) {
            zeros++;
          }
          long candidate = (word & (-1L << available)) | reverse(fraction, available);
          if (restorePongo(candidate, zeros) == word) {
            prime = candidate;
            tag = zeros;
          }
        }
      } else if (d > 0) {
        int erase = 52 - exponent(word) - bits(POWERS[d] - 1);
        if (erase > 4 && erase <= 52) {
          long candidate = word & (-1L << erase);
          int beta = d + decimalOrder(Math.abs(Double.longBitsToDouble(word))) + 1;
          if (candidate != word && beta > 0 && beta <= 15) {
            if (restoreElf(candidate, beta) == word) {
              prime = candidate;
              tag = beta;
            } else if (restoreElf(candidate, 0) == word) {
              prime = candidate;
              tag = 0;
            }
          }
        }
      }
      out.put(tag < 0 ? 0 : 1, 1);
      if (tag >= 0) {
        boolean reuse = codec == TSEncoding.ELF_PLUS && tag == previousTag;
        if (codec == TSEncoding.ELF_PLUS) {
          out.put(reuse ? 1 : 0, 1);
        }
        if (!reuse) {
          out.put(tag, 4);
        }
        previousTag = tag;
      }
      if (i == 0) {
        out.put(prime, 64);
      } else {
        window.write(prime ^ previous, out);
      }
      previous = prime;
    }
  }

  private static void inverse(TSEncoding codec, BitInput in, long[] x, int n) {
    Window window = new Window(codec);
    long previous = 0;
    int previousTag = -1;
    for (int i = 0; i < n; i++) {
      boolean changed = in.get(1) != 0;
      if (changed) {
        if (codec != TSEncoding.ELF_PLUS || in.get(1) == 0) {
          previousTag = (int) in.get(4);
        }
        require(previousTag >= 0);
      }
      long prime = i == 0 ? in.get(64) : previous ^ window.read(in);
      previous = prime;
      if (changed) {
        x[i] =
            codec == TSEncoding.PONGO
                ? restorePongo(prime, previousTag)
                : restoreElf(prime, previousTag);
        require(x[i] != EXCEPTION);
      } else {
        x[i] = prime;
      }
    }
  }

  // Elf's Chimp-style codes can reuse a leading-zero bucket or send the
  // significant field explicitly. Elf+ also reuses trailing-zero windows.
  private static final class Window {
    final TSEncoding codec;
    int leading = -1;
    int trailing;

    Window(TSEncoding codec) {
      this.codec = codec;
    }

    void write(long xor, BitOutput out) {
      if (xor == 0) {
        out.put(0, 2);
        return;
      }
      int l = Long.numberOfLeadingZeros(xor);
      int t = Long.numberOfTrailingZeros(xor);
      int bucket = 7;
      while (LEADING[bucket] > l) {
        bucket--;
      }
      if (codec != TSEncoding.PONGO) {
        l = LEADING[bucket];
      }
      if (leading >= 0
          && t >= trailing
          && (codec == TSEncoding.PONGO
              ? l >= leading
              : l == leading && (codec == TSEncoding.ELF_PLUS || trailing == 0 && t <= 6))) {
        out.put(1, 2);
      } else {
        leading = l;
        trailing = codec == TSEncoding.ELF && t <= 6 ? 0 : t;
        out.put(trailing == 0 ? 2 : 3, 2);
        if (codec == TSEncoding.PONGO) {
          out.put(l, 6);
        } else {
          out.put(bucket, 3);
        }
        if (trailing != 0) {
          out.put(64 - leading - trailing, 6);
        }
      }
      out.put(xor >>> trailing, 64 - leading - trailing);
    }

    long read(BitInput in) {
      int mode = (int) in.get(2);
      if (mode == 0) {
        return 0;
      }
      if (mode == 1) {
        require(leading >= 0);
      } else {
        leading = codec == TSEncoding.PONGO ? (int) in.get(6) : LEADING[(int) in.get(3)];
        trailing = 0;
        if (mode == 3) {
          int width = (int) in.get(6);
          require(width > 0 && width + leading < 64);
          trailing = 64 - width - leading;
        }
      }
      long xor = in.get(64 - leading - trailing) << trailing;
      require(xor != 0);
      return xor;
    }
  }
}
