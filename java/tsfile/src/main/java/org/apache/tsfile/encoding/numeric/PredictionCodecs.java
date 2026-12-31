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

/** Context and differential predictors over the unmodified binary64 words. */
final class PredictionCodecs {
  private PredictionCodecs() {}

  static void encode(TSEncoding codec, long[] x, int n, BitOutput out) {
    switch (codec) {
      case FPC, PFPC -> fpc(x, n, codec == TSEncoding.PFPC, out);
      case FPCMP_R, FPCMP_S -> FpCompress.encode(x, n, codec == TSEncoding.FPCMP_R, out);
      case FPZIP -> FpZip.encode(x, n, out);
      case SPDP -> spdp(x, n, out);
      default -> throw new AssertionError(codec);
    }
  }

  static void decode(TSEncoding codec, BitInput in, long[] x, int n) {
    switch (codec) {
      case FPC, PFPC -> unfpc(in, x, n, codec == TSEncoding.PFPC);
      case FPCMP_R, FPCMP_S -> FpCompress.decode(in, x, n, codec == TSEncoding.FPCMP_R);
      case FPZIP -> FpZip.decode(in, x, n);
      case SPDP -> unspdp(in, x, n);
      default -> throw new AssertionError(codec);
    }
  }

  private static final class Predictor {
    private static final int MASK = 4095;
    final long[] values = new long[MASK + 1];
    final long[] strides = new long[MASK + 1];
    int history;
    int deltas;
    long last;

    long value(boolean differential) {
      return differential ? last + strides[deltas] : values[history];
    }

    void update(long word) {
      long delta = word - last;
      values[history] = word;
      strides[deltas] = delta;
      history = ((history << 6) ^ (int) (word >>> 48)) & MASK;
      deltas = ((deltas << 2) ^ (int) (delta >>> 40)) & MASK;
      last = word;
    }

    void reset() {
      Arrays.fill(values, 0);
      Arrays.fill(strides, 0);
      history = 0;
      deltas = 0;
      last = 0;
    }
  }

  // FPC uses one predictor pair for the block. The single-worker pFPC profile
  // restarts the predictors for each independently addressable 256-word chunk.
  private static void fpc(long[] x, int n, boolean partitioned, BitOutput out) {
    Predictor state = new Predictor();
    for (int start = 0; start < n; ) {
      int end = partitioned ? Math.min(n, start + 256) : n;
      if (start != 0) {
        state.reset();
      }
      BitOutput codes = new BitOutput((end - start + 1) / 2);
      BitOutput residuals = new BitOutput(end - start);
      for (int i = start; i < end; i++) {
        long a = x[i] ^ state.value(false);
        long b = x[i] ^ state.value(true);
        boolean useStride = Long.compareUnsigned(b, a) < 0;
        long residual = useStride ? b : a;
        int bytes = (bits(residual) + 7) / 8;
        // There are only eight size codes. A four-byte XOR occupies five bytes.
        int code = bytes > 4 ? bytes - 1 : bytes;
        codes.put((useStride ? 8 : 0) | code, 4);
        residuals.put(residual, (code + (code >>> 2)) * 8);
        state.update(x[i]);
      }
      if (partitioned) {
        out.put(residuals.size(), 16);
      }
      out.append(codes.bytes());
      out.append(residuals.bytes());
      start = end;
    }
  }

  private static void unfpc(BitInput in, long[] x, int n, boolean partitioned) {
    Predictor state = new Predictor();
    for (int start = 0; start < n; ) {
      int end = partitioned ? Math.min(n, start + 256) : n;
      if (start != 0) {
        state.reset();
      }
      int length = partitioned ? (int) in.get(16) : 0;
      int[] codes = new int[end - start];
      for (int i = 0; i < codes.length; i++) {
        codes[i] = (int) in.get(4);
      }
      if ((codes.length & 1) != 0) {
        require(in.get(4) == 0);
      }
      int consumed = 0;
      for (int i = start; i < end; i++) {
        int tag = codes[i - start];
        int code = tag & 7;
        int bytes = code + (code >>> 2);
        x[i] = state.value((tag & 8) != 0) ^ in.get(bytes * 8);
        state.update(x[i]);
        consumed += bytes;
      }
      require(!partitioned || consumed == length);
      start = end;
    }
  }

  private static boolean sameContext(byte[] plane, int a, int b) {
    if (a < 6 || a >= b) {
      return false;
    }
    for (int k = 1; k <= 6; k++) {
      if (plane[a - k] != plane[b - k]) {
        return false;
      }
    }
    return true;
  }

  // SPDP level 5. The six-byte context determines when a length precedes
  // the next literal. Even a zero-length match is explicit at those positions.
  private static void spdp(long[] x, int n, BitOutput out) {
    byte[] plane = new byte[8 * n];
    int prev = 0;
    for (int b = 0; b < 8; b++) {
      for (int i = 0; i < n; i++) {
        long delta = x[i] - (i < 2 ? 0 : x[i - 2]);
        int v = (int) (delta >>> (8 * b)) & 255;
        plane[b * n + i] = (byte) (v - prev);
        prev = v;
      }
    }
    int[] table = new int[1 << 14];
    int hash = 0;
    for (int i = 0; i < plane.length; ) {
      int ref = table[hash];
      int count = 0;
      if (sameContext(plane, ref, i)) {
        while (count < 255
            && i + count + 1 < plane.length
            && plane[i + count] == plane[ref + count]) {
          count++;
        }
        out.octet(count);
      }
      out.octet(plane[i + count]);
      for (int k = 0; k <= count; k++) {
        table[hash] = i;
        hash = ((hash << 2) ^ (plane[i++] & 255)) & (table.length - 1);
      }
    }
  }

  private static void unspdp(BitInput in, long[] x, int n) {
    byte[] plane = new byte[8 * n];
    int[] table = new int[1 << 14];
    int hash = 0;
    for (int i = 0; i < plane.length; ) {
      int ref = table[hash];
      int count = sameContext(plane, ref, i) ? in.octet() : 0;
      require(i + count < plane.length);
      for (int k = 0; k <= count; k++) {
        plane[i] = k == count ? (byte) in.octet() : plane[ref + k];
        table[hash] = i;
        hash = ((hash << 2) ^ (plane[i++] & 255)) & (table.length - 1);
      }
    }
    Arrays.fill(x, 0, n, 0L);
    int prev = 0;
    for (int b = 0; b < 8; b++) {
      for (int i = 0; i < n; i++) {
        prev = (prev + plane[b * n + i]) & 255;
        x[i] |= (long) prev << (8 * b);
      }
    }
    for (int i = 2; i < n; i++) {
      x[i] += x[i - 2];
    }
  }
}
