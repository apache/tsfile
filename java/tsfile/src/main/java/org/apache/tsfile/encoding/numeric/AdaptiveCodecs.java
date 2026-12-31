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

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;

import java.util.Arrays;

import static org.apache.tsfile.encoding.numeric.BitInput.require;
import static org.apache.tsfile.encoding.numeric.Decimal.EXCEPTION;
import static org.apache.tsfile.encoding.numeric.Decimal.LIMIT;
import static org.apache.tsfile.encoding.numeric.Decimal.POWERS;
import static org.apache.tsfile.encoding.numeric.NumericBlock.bits;

/** Reversible front ends for BOS and rANS8-Native. All metadata is block local. */
final class AdaptiveCodecs {
  private static final int WORDS = 0;
  private static final int GRID = 1;
  private static final int DICTIONARY = 2;
  private static final int[] FACTORS = {2, 3, 4, 5, 6, 7, 8, 9, 12, 15, 24, 36, 48, 72};

  private AdaptiveCodecs() {}

  static void encode(TSEncoding codec, long[] x, int n, TSDataType type, BitOutput out) {
    boolean single = type == TSDataType.FLOAT;
    boolean floating = single || type == TSDataType.DOUBLE;
    boolean ans = codec == TSEncoding.RANS8_NATIVE;
    long[] words = new long[n];
    // Price the structured representations first. Their sizes bound the
    // work on raw IEEE words. Ties still prefer WORDS, then GRID.
    BitOutput best = null;
    if (floating) {
      long den = denominator(x, n, single, ans);
      if (den != 0) {
        best = grid(x, words, single, den);
        if (best != null) {
          pack(words, ans, best, Integer.MAX_VALUE);
        }
      }
    }
    if (ans && n >= 8) {
      BitOutput dictionary = dictionary(x, words);
      if (dictionary != null
          && pack(words, true, dictionary, best == null ? Integer.MAX_VALUE : best.size() - 1)) {
        best = dictionary;
      }
    }

    long all = 0;
    for (int i = 0; i < n; i++) {
      all |= x[i];
    }
    int shift = floating && all != 0 ? Long.numberOfTrailingZeros(all) : 0;
    // INT32 and DATE deltas must stay small when the values cross zero.
    boolean signed32 = !floating && NumericBlock.width(type) == 4;
    for (int i = 0; i < n; i++) {
      words[i] = signed32 ? (int) x[i] : x[i] >>> shift;
    }
    BitOutput raw = new BitOutput(n);
    raw.octet(WORDS);
    raw.octet(shift);
    boolean fits = pack(words, ans, raw, best == null ? Integer.MAX_VALUE : best.size());
    out.append((fits ? raw : best).bytes());
  }

  private static boolean pack(long[] words, boolean ans, BitOutput out, int budget) {
    if (ans) {
      return Rans8.encode(words, out, budget);
    }
    Bos.encode(words, words.length, out);
    return out.size() <= budget;
  }

  // Price candidate grids on a small stratified sample. Every coordinate is
  // checked again on the entire block before it is used.
  private static long denominator(long[] x, int n, boolean single, boolean rational) {
    int samples = Math.min(n, 64);
    int best = Integer.MAX_VALUE;
    long denominator = 0;
    for (long power : POWERS) {
      int cost = cost(x, n, single, power, samples);
      if (cost < best) {
        best = cost;
        denominator = power;
      }
      if (best <= bits(power) * samples) {
        break;
      }
    }
    if (rational && best > samples) {
      for (int mul = 1; mul <= 100000; mul *= 10) {
        if (bits(mul) * samples >= best) {
          break;
        }
        for (int factor : FACTORS) {
          long den = (long) mul * factor;
          int cost = cost(x, n, single, den, samples);
          if (cost < best) {
            best = cost;
            denominator = den;
          }
        }
      }
      for (int b = 4; b <= 21 && b * samples < best; b++) {
        int cost = cost(x, n, single, 1L << b, samples);
        if (cost < best) {
          best = cost;
          denominator = 1L << b;
        }
      }
    }
    return denominator;
  }

  private static int cost(long[] x, int n, boolean single, long den, int samples) {
    int bad = 0;
    for (int i = 0; i < samples; i++) {
      if (Decimal.exact(x[i * n / samples], den, single) == EXCEPTION && ++bad * 4 > samples) {
        return Integer.MAX_VALUE;
      }
    }
    return bits(den) * samples + bad * (single ? 48 : 80);
  }

  private static BitOutput grid(long[] x, long[] words, boolean single, long den) {
    BitOutput exceptions = new BitOutput(16);
    int count = 0;
    int next = 0;
    for (int i = 0; i < words.length; i++) {
      long coordinate = Decimal.exact(x[i], den, single);
      if (coordinate == EXCEPTION) {
        if (++count * 4 > words.length) {
          return null;
        }
        exceptions.varint(i - next);
        exceptions.put(x[i], single ? 32 : 64);
        next = i + 1;
        coordinate = i == 0 ? 0 : words[i - 1];
      }
      words[i] = coordinate;
    }
    BitOutput out = new BitOutput(16);
    out.octet(GRID);
    out.varint(den);
    out.varint(count);
    out.append(exceptions.bytes());
    return out;
  }

  private static BitOutput dictionary(long[] x, long[] indices) {
    int n = indices.length;
    long[] sorted = new long[n];
    for (int i = 0; i < n; i++) {
      sorted[i] = x[i] ^ Long.MIN_VALUE;
    }
    Arrays.sort(sorted);
    int count = 1;
    for (int i = 1; i < n; i++) {
      if (sorted[i] != sorted[count - 1]) {
        sorted[count++] = sorted[i];
      }
    }
    if (count < 2 || count > 2 * n / 5) {
      return null;
    }
    BitOutput out = new BitOutput(2 + count);
    out.octet(DICTIONARY);
    out.varint(count);
    long prev = 0;
    for (int i = 0; i < count; i++) {
      long word = sorted[i] ^ Long.MIN_VALUE;
      out.varint(word - prev);
      prev = word;
    }
    for (int i = 0; i < n; i++) {
      indices[i] = Arrays.binarySearch(sorted, 0, count, x[i] ^ Long.MIN_VALUE);
    }
    return out;
  }

  static void decode(TSEncoding codec, BitInput in, long[] x, int n, TSDataType type) {
    boolean ans = codec == TSEncoding.RANS8_NATIVE;
    boolean single = type == TSDataType.FLOAT;
    boolean floating = single || type == TSDataType.DOUBLE;
    int width = NumericBlock.width(type) * 8;
    int mode = in.octet();
    long den = 0;
    int shift = 0;
    int[] positions = null;
    long[] literals = null;
    long[] dictionary = null;
    switch (mode) {
      case WORDS -> {
        shift = in.octet();
        require(shift < width && (floating || shift == 0));
      }
      case GRID -> {
        require(floating);
        den = in.varint();
        require(den > 0 && den <= POWERS[16]);
        int exceptions = in.bounded(n / 4);
        positions = new int[exceptions];
        literals = new long[exceptions];
        int next = 0;
        for (int i = 0; i < exceptions; i++) {
          positions[i] = next + in.bounded(n - 1 - next);
          literals[i] = in.get(width);
          next = positions[i] + 1;
        }
      }
      case DICTIONARY -> {
        require(ans);
        int count = in.bounded(2 * n / 5);
        require(count >= 2);
        dictionary = new long[count];
        for (int i = 0; i < count; i++) {
          long delta = in.varint();
          dictionary[i] = i == 0 ? delta : dictionary[i - 1] + delta;
          require(i == 0 || Long.compareUnsigned(dictionary[i], dictionary[i - 1]) > 0);
          require(bits(dictionary[i]) <= width);
        }
      }
      default -> {
        require(false);
        return;
      }
    }
    if (ans) {
      Rans8.decode(in, x, n);
    } else {
      Bos.decode(in, x, n);
    }
    if (mode == WORDS) {
      for (int i = 0; i < n; i++) {
        if (!floating && width == 32) {
          require(x[i] == (int) x[i]);
          x[i] = Integer.toUnsignedLong((int) x[i]);
        }
        require(bits(x[i]) <= width - shift);
        x[i] <<= shift;
      }
    } else if (mode == GRID) {
      for (int i = 0; i < n; i++) {
        require(x[i] >= -LIMIT && x[i] <= LIMIT);
        x[i] = Decimal.restore(x[i], den, single);
      }
      for (int i = 0; i < positions.length; i++) {
        x[positions[i]] = literals[i];
      }
    } else {
      for (int i = 0; i < n; i++) {
        require(x[i] >= 0 && x[i] < dictionary.length);
        x[i] = dictionary[(int) x[i]];
      }
    }
  }
}
