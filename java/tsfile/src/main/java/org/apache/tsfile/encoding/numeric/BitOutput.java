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

/** LSB-first fields. Whole bytes at byte boundaries are in little-endian order. */
final class BitOutput {
  private byte[] data;
  private int bits;

  BitOutput(int initialBytes) {
    data = new byte[Math.max(8, initialBytes)];
  }

  int size() {
    return (bits + 7) >>> 3;
  }

  byte[] bytes() {
    return Arrays.copyOf(data, size());
  }

  void put(long value, int width) {
    if (width == 0) {
      return;
    }
    int end = bits + width;
    if (end > data.length * 8) {
      data = Arrays.copyOf(data, data.length * 2);
    }
    while (bits < end) {
      int offset = bits & 7;
      int take = Math.min(end - bits, 8 - offset);
      data[bits >>> 3] |= (byte) ((value & ((1 << take) - 1)) << offset);
      bits += take;
      value >>>= take;
    }
  }

  void octet(int value) {
    if ((bits & 7) != 0) {
      put(value, 8);
      return;
    }
    int index = bits >>> 3;
    if (index == data.length) {
      data = Arrays.copyOf(data, data.length * 2);
    }
    data[index] = (byte) value;
    bits += 8;
  }

  void varint(long value) {
    while ((value & ~127L) != 0) {
      octet((int) value | 128);
      value >>>= 7;
    }
    octet((int) value);
  }

  void append(byte[] payload) {
    if ((bits & 7) != 0) {
      for (byte b : payload) {
        octet(b);
      }
      return;
    }
    int end = size() + payload.length;
    if (end > data.length) {
      data = Arrays.copyOf(data, Math.max(end, data.length * 2));
    }
    System.arraycopy(payload, 0, data, size(), payload.length);
    bits += payload.length * 8;
  }
}
