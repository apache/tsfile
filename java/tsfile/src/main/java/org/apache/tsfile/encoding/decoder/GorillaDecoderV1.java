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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;

public abstract class GorillaDecoderV1 extends Decoder {

  protected static final int EOF = -1;
  private static final Logger logger = LoggerFactory.getLogger(GorillaDecoderV1.class);
  // flag to indicate whether the first value is read from stream
  protected boolean flag;
  protected int leadingZeroNum;
  protected int tailingZeroNum;
  protected boolean isEnd;
  // Retained for compatibility; the fast reader owns the actual bit buffer.
  protected int buffer;
  protected int numberLeftInBuffer;

  private final FastBitReader reader = new FastBitReader();
  private ByteBuffer readerSource;

  protected boolean nextFlag1;
  protected boolean nextFlag2;

  protected GorillaDecoderV1() {
    super(TSEncoding.GORILLA_V1);
    reset();
  }

  @Override
  public void reset() {
    this.flag = false;
    this.isEnd = false;
    this.numberLeftInBuffer = 0;
    this.readerSource = null;
  }

  @Override
  public boolean hasNext(ByteBuffer buffer) throws IOException {
    return buffer.remaining() > 0 || !isEnd;
  }

  protected boolean isEmpty() {
    return buffer == EOF;
  }

  protected boolean readBit(ByteBuffer buffer) throws IOException {
    ensureReader(buffer);
    try {
      return reader.readBit() != 0;
    } catch (BufferUnderflowException e) {
      throw new IOException(Messages.get("error.encoding.gorilla_empty_buffer"));
    }
  }

  /**
   * read one byte and save it in the buffer.
   *
   * @param buffer ByteBuffer to read
   */
  protected void fillBuffer(ByteBuffer buffer) {
    ensureReader(buffer);
  }

  /**
   * read some bits and convert them to an int value.
   *
   * @param buffer stream to read
   * @param len number of bit to read
   * @return converted int value
   * @throws IOException cannot read from stream
   */
  protected int readIntFromStream(ByteBuffer buffer, int len) throws IOException {
    ensureReader(buffer);
    try {
      return (int) reader.readBits(len);
    } catch (BufferUnderflowException e) {
      throw new IOException(Messages.get("error.encoding.gorilla_empty_buffer"));
    }
  }

  /**
   * read some bits and convert them to a long value.
   *
   * @param buffer stream to read
   * @param len number of bit to read
   * @return converted long value
   * @throws IOException cannot read from stream
   */
  protected long readLongFromStream(ByteBuffer buffer, int len) throws IOException {
    ensureReader(buffer);
    try {
      return reader.readBits(len);
    } catch (BufferUnderflowException e) {
      throw new IOException(Messages.get("error.encoding.gorilla_empty_buffer"));
    }
  }

  protected final void syncReader(ByteBuffer buffer) {
    reader.sync(buffer);
  }

  private void ensureReader(ByteBuffer buffer) {
    if (readerSource != buffer) {
      if (readerSource == null || !reader.tryRetarget(buffer)) {
        reader.reset(buffer);
      }
      readerSource = buffer;
    }
  }
}
