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
import org.apache.tsfile.i18n.Messages;
import org.apache.tsfile.utils.ReadWriteForEncodingUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;

public class IntZigzagDecoder extends Decoder {
  private static final Logger logger = LoggerFactory.getLogger(IntZigzagDecoder.class);

  /** how many bytes for all encoded data in input stream. */
  private int length;

  /** number of encoded data. */
  private int number;

  /** number of data left for reading in current buffer. */
  private int currentCount;

  /**
   * Payload bytes of the current package. For heap buffers this is a view into the source array;
   * for other buffers the package is copied once when it starts.
   */
  private byte[] payload;

  private int payloadPos;
  private int payloadLimit;

  public IntZigzagDecoder() {
    super(TSEncoding.ZIGZAG);
    this.reset();
    logger.debug(Messages.get("log.encoding.int_zigzag_decoder_init"));
  }

  /** decoding */
  @Override
  public int readInt(ByteBuffer buffer) {
    if (currentCount == 0) {
      reset();
      this.length = ReadWriteForEncodingUtils.readUnsignedVarInt(buffer);
      this.number = ReadWriteForEncodingUtils.readUnsignedVarInt(buffer);
      currentCount = number;
      int start = buffer.position();
      if (buffer.hasArray()) {
        this.payload = buffer.array();
        this.payloadPos = buffer.arrayOffset() + start;
        this.payloadLimit = this.payloadPos + length;
        buffer.position(start + length);
      } else {
        byte[] copy = new byte[length];
        buffer.get(copy, 0, length);
        this.payload = copy;
        this.payloadPos = 0;
        this.payloadLimit = length;
      }
    }
    byte[] arr = this.payload;
    int pos = this.payloadPos;
    int limit = this.payloadLimit;
    if (pos >= limit) {
      throw new BufferUnderflowException();
    }
    int b = arr[pos++] & 0xFF;
    int n = b & 0x7F;
    int shift = 7;
    while ((b & 0x80) != 0) {
      if (pos >= limit) {
        throw new BufferUnderflowException();
      }
      b = arr[pos++] & 0xFF;
      n |= (b & 0x7F) << shift;
      shift += 7;
    }
    this.payloadPos = pos;
    currentCount--;
    return (n >>> 1) ^ -(n & 1); // back to two's-complement
  }

  @Override
  public boolean hasNext(ByteBuffer buffer) {
    if (currentCount > 0 || buffer.remaining() > 0) {
      return true;
    }
    return false;
  }

  @Override
  public void reset() {
    this.length = 0;
    this.number = 0;
    this.currentCount = 0;
    this.payload = null;
    this.payloadPos = 0;
    this.payloadLimit = 0;
  }
}
