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

import org.apache.tsfile.exception.encoding.TsFileDecodingException;
import org.apache.tsfile.i18n.Messages;

/** A decoder can never read past the declared payload of its current block. */
final class BitInput {
  private final byte[] data;
  private int bits;

  BitInput(byte[] payload) {
    this.data = payload;
  }

  static void require(boolean test) {
    if (!test) {
      throw new TsFileDecodingException(Messages.get("error.encoding.numeric_block_malformed"));
    }
  }

  long get(int width) {
    require(width >= 0 && width <= 64 && width <= data.length * 8 - bits);
    long value = 0;
    int shift = 0;
    while (shift < width) {
      int offset = bits & 7;
      int take = Math.min(width - shift, 8 - offset);
      int part = (data[bits >>> 3] >>> offset) & ((1 << take) - 1);
      value |= (long) part << shift;
      bits += take;
      shift += take;
    }
    return value;
  }

  int octet() {
    if ((bits & 7) != 0) {
      return (int) get(8);
    }
    int index = bits >>> 3;
    require(index < data.length);
    bits += 8;
    return Byte.toUnsignedInt(data[index]);
  }

  long varint() {
    long value = 0;
    for (int shift = 0; ; shift += 7) {
      int part = octet();
      // Exactly one payload bit is available in the tenth byte.
      require(shift < 63 || part == 1);
      value |= (long) (part & 127) << shift;
      if (part < 128) {
        require(shift == 0 || part != 0);
        return value;
      }
    }
  }

  int bounded(int limit) {
    long value = varint();
    require(value >= 0 && value <= limit);
    return (int) value;
  }

  void finish() {
    int unused = data.length * 8 - bits;
    require(unused < 8 && get(unused) == 0);
  }
}
