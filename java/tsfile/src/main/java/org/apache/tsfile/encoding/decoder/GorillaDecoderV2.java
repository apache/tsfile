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

import org.apache.tsfile.file.metadata.enums.TSEncoding;

import java.nio.ByteBuffer;

/**
 * This class includes code modified from Michael Burman's gorilla-tsc project.
 *
 * <p>Copyright: 2016-2018 Michael Burman and/or other contributors
 *
 * <p>Project page: https://github.com/burmanm/gorilla-tsc
 *
 * <p>License: http://www.apache.org/licenses/LICENSE-2.0
 */
public abstract class GorillaDecoderV2 extends Decoder {

  protected boolean firstValueWasRead = false;
  protected int storedLeadingZeros = Integer.MAX_VALUE;
  protected int storedTrailingZeros = 0;
  protected boolean hasNext = true;

  protected final FastBitReader reader = new FastBitReader();
  private ByteBuffer readerSource;

  protected GorillaDecoderV2() {
    super(TSEncoding.GORILLA);
  }

  @Override
  public final boolean hasNext(ByteBuffer in) {
    return hasNext;
  }

  @Override
  public void reset() {
    firstValueWasRead = false;
    storedLeadingZeros = Integer.MAX_VALUE;
    storedTrailingZeros = 0;
    hasNext = true;

    readerSource = null;
  }

  /**
   * Reads the next bit and returns a boolean representing it.
   *
   * @return true if the next bit is 1, otherwise 0.
   */
  protected boolean readBit(ByteBuffer in) {
    ensureReader(in);
    return reader.readBit() != 0;
  }

  /**
   * Reads a long from the next X bits that represent the least significant bits in the long value.
   *
   * @param bits How many next bits are read from the stream
   * @return long value that was read from the stream
   */
  protected long readLong(int bits, ByteBuffer in) {
    ensureReader(in);
    return reader.readBits(bits);
  }

  protected byte readNextClearBit(int maxBits, ByteBuffer in) {
    ensureReader(in);
    long bits = reader.peekBits(maxBits);
    int value = 0;
    int consumed = 0;
    for (int i = 0; i < maxBits; i++) {
      int bit = (int) ((bits >>> (maxBits - 1 - i)) & 1L);
      value = (value << 1) | bit;
      consumed++;
      if (bit == 0) {
        break;
      }
    }
    reader.consume(consumed);
    return (byte) value;
  }

  protected void flipByte(ByteBuffer in) {
    ensureReader(in);
  }

  protected final void ensureReader(ByteBuffer in) {
    if (readerSource != in) {
      // A duplicate/slice of the same stream may start at the last synced position while unread
      // bits of the previous byte still live in the reader. Preserve them for that case and only
      // reset for a genuinely new stream.
      if (readerSource == null || !reader.tryRetarget(in)) {
        reader.reset(in);
      }
      readerSource = in;
    }
  }

  protected final void syncReader(ByteBuffer in) {
    reader.syncEager(in);
  }
}
