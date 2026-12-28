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

package org.apache.tsfile.encoding.decoder;

import java.nio.ByteBuffer;

import static org.apache.tsfile.common.conf.TSFileConfig.GORILLA_ENCODING_ENDING_FLOAT;

/**
 * This class includes code modified from Michael Burman's gorilla-tsc project.
 *
 * <p>Copyright: 2016-2018 Michael Burman and/or other contributors
 *
 * <p>Project page: https://github.com/burmanm/gorilla-tsc
 *
 * <p>License: http://www.apache.org/licenses/LICENSE-2.0
 */
public class SinglePrecisionDecoderV2 extends IntGorillaDecoder {

  private static final int GORILLA_ENCODING_ENDING =
      Float.floatToRawIntBits(GORILLA_ENCODING_ENDING_FLOAT);

  @Override
  public final float readFloat(ByteBuffer in) {
    return Float.intBitsToFloat(readInt(in));
  }

  protected boolean isEndingValue(int value) {
    return value == GORILLA_ENCODING_ENDING;
  }

  /**
   * Direct batch Gorilla decode. {@code count} is authoritative, mirroring {@link
   * DoublePrecisionDecoderV2#readDoubles}; an embedded canonical NaN is decoded as data.
   */
  public int readFloats(ByteBuffer in, float[] values, int offset, int count) {
    if (count <= 0) {
      return 0;
    }
    ensureReader(in);
    if (!firstValueWasRead) {
      storedValue = (int) reader.readBits(32);
      firstValueWasRead = true;
    }
    int produced = 0;
    while (produced < count) {
      values[offset + produced++] = Float.intBitsToFloat(storedValue);
      int control = (int) reader.peekBits(2);
      if ((control & 2) == 0) {
        reader.consume(1);
      } else {
        reader.consume(2);
        if (control == 3) {
          storedLeadingZeros = (int) reader.readBits(5);
          byte significantBits = (byte) (reader.readBits(5) + 1);
          storedTrailingZeros = 32 - significantBits - storedLeadingZeros;
        }
        int xor = (int) reader.readBits(32 - storedLeadingZeros - storedTrailingZeros);
        xor <<= storedTrailingZeros;
        storedValue ^= xor;
      }
      if (isEndingValue(storedValue)) {
        hasNext = false;
      }
    }
    syncReader(in);
    return produced;
  }

  @Override
  public boolean supportsBatch() {
    return true;
  }

  @Override
  protected int cacheNext(ByteBuffer in) {
    readNext(in);
    if (storedValue == GORILLA_ENCODING_ENDING) {
      hasNext = false;
    }
    syncReader(in);
    return storedValue;
  }
}
