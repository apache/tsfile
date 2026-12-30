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

/** Exact integer coordinates for decimal and rational representations. */
final class Decimal {
  static final long[] POWERS = new long[17];
  static final long LIMIT = (1L << 53) - 1;
  static final long EXCEPTION = Long.MIN_VALUE;

  static {
    POWERS[0] = 1;
    for (int i = 1; i < POWERS.length; i++) {
      POWERS[i] = 10 * POWERS[i - 1];
    }
  }

  private Decimal() {}

  static long restore(long coordinate, long denominator, boolean single) {
    double value = (double) coordinate / denominator;
    return single
        ? Integer.toUnsignedLong(Float.floatToRawIntBits((float) value))
        : Double.doubleToRawLongBits(value);
  }

  // A rounded product is not sufficient evidence: adjacent doubles can map
  // to the same integer. Always check the actual inverse, including the sign of zero.
  static long exact(long word, long denominator, boolean single) {
    double value = single ? Float.intBitsToFloat((int) word) : Double.longBitsToDouble(word);
    double product = value * denominator;
    if (!(Math.abs(product) <= LIMIT)) {
      return EXCEPTION;
    }
    long coordinate = (long) product;
    if (restore(coordinate, denominator, single) == word) {
      return coordinate;
    }
    coordinate += product < 0 ? -1 : 1;
    return Math.abs(coordinate) <= LIMIT && restore(coordinate, denominator, single) == word
        ? coordinate
        : EXCEPTION;
  }

  static int places(long word) {
    double value = Double.longBitsToDouble(word);
    // The finest grid is 10^-16. Small integer words in PONGO also look
    // like subnormals, so reject them before any scaling or division.
    double magnitude = Math.abs(value);
    if (!(magnitude >= 1e-16 && magnitude <= LIMIT) || value == Math.rint(value)) {
      return -1;
    }
    for (int d = 1; d < POWERS.length; d++) {
      if (exact(word, POWERS[d], false) != EXCEPTION) {
        return d;
      }
    }
    return -1;
  }
}
