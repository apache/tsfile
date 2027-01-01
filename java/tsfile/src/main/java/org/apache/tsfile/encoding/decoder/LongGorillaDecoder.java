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

import static org.apache.tsfile.common.conf.TSFileConfig.GORILLA_ENCODING_ENDING_LONG;
import static org.apache.tsfile.common.conf.TSFileConfig.LEADING_ZERO_BITS_LENGTH_64BIT;
import static org.apache.tsfile.common.conf.TSFileConfig.MEANINGFUL_XOR_BITS_LENGTH_64BIT;
import static org.apache.tsfile.common.conf.TSFileConfig.VALUE_BITS_LENGTH_64BIT;

/**
 * This class includes code modified from Michael Burman's gorilla-tsc project.
 *
 * <p>Copyright: 2016-2018 Michael Burman and/or other contributors
 *
 * <p>Project page: https://github.com/burmanm/gorilla-tsc
 *
 * <p>License: http://www.apache.org/licenses/LICENSE-2.0
 */
public class LongGorillaDecoder extends GorillaDecoderV2 {

  protected long storedValue = 0;

  @Override
  public void reset() {
    super.reset();
    storedValue = 0;
  }

  @Override
  public final long readLong(ByteBuffer in) {
    long returnValue = storedValue;
    if (!firstValueWasRead) {
      flipByte(in);
      storedValue = readLong(VALUE_BITS_LENGTH_64BIT, in);
      firstValueWasRead = true;
      returnValue = storedValue;
    }
    cacheNext(in);
    return returnValue;
  }

  protected long cacheNext(ByteBuffer in) {
    readNext(in);
    if (storedValue == GORILLA_ENCODING_ENDING_LONG) {
      hasNext = false;
    }
    syncReader(in);
    return storedValue;
  }

  protected long readNext(ByteBuffer in) {
    ensureReader(in);
    long control = reader.peekBits(2);
    if ((control & 2L) == 0L) {
      reader.consume(1);
      return storedValue;
    }
    if ((control & 3L) == 2L) {
      reader.consume(2);
      long xor =
          reader.readBits(VALUE_BITS_LENGTH_64BIT - storedLeadingZeros - storedTrailingZeros);
      xor <<= storedTrailingZeros;
      storedValue ^= xor;
      return storedValue;
    }
    int header =
        (int)
            (reader.readBits(LEADING_ZERO_BITS_LENGTH_64BIT + MEANINGFUL_XOR_BITS_LENGTH_64BIT + 2)
                & 0xFFF);
    storedLeadingZeros = header >>> MEANINGFUL_XOR_BITS_LENGTH_64BIT;
    int significantBits = (header & ((1 << MEANINGFUL_XOR_BITS_LENGTH_64BIT) - 1)) + 1;
    storedTrailingZeros = VALUE_BITS_LENGTH_64BIT - significantBits - storedLeadingZeros;
    long xor = reader.readBits(VALUE_BITS_LENGTH_64BIT - storedLeadingZeros - storedTrailingZeros);
    xor <<= storedTrailingZeros;
    storedValue ^= xor;
    return storedValue;
  }
}
