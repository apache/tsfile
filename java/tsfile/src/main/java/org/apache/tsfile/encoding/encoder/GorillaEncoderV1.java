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

package org.apache.tsfile.encoding.encoder;

import org.apache.tsfile.file.metadata.enums.TSEncoding;

import java.io.ByteArrayOutputStream;

/** Base Gorilla V1 encoder backed by a 64-bit bit accumulator and a 256-byte staging buffer. */
public abstract class GorillaEncoderV1 extends Encoder {

  protected boolean flag;
  protected int leadingZeroNum;
  protected int tailingZeroNum;

  private final BufferedBitWriter bitWriter = new BufferedBitWriter();

  protected GorillaEncoderV1() {
    super(TSEncoding.GORILLA_V1);
    this.flag = false;
  }

  @Override
  public int getPendingByteCount() {
    return bitWriter.pendingBytes();
  }

  protected final void writeFirstIntLE(int value) {
    bitWriter.writeFirstIntLE(value);
  }

  protected final void writeFirstLongLE(long value) {
    bitWriter.writeFirstLongLE(value);
  }

  protected final void writeBit(boolean b, ByteArrayOutputStream out) {
    bitWriter.writeBit(b, out);
  }

  /**
   * Appends the lowest {@code bits} (1..64) of {@code value}, MSB-first. Caller guarantees all bits
   * above {@code bits - 1} are zero.
   */
  protected final void writeCleanBits(long value, int bits, ByteArrayOutputStream out) {
    bitWriter.writeCleanBits(value, bits, out);
  }

  protected void writeBits(long value, int bits, ByteArrayOutputStream out) {
    bitWriter.writeBits(value, bits, out);
  }

  protected void writeBits(
      long value, int fromInclusive, int toInclusive, ByteArrayOutputStream out) {
    writeBits(value >>> toInclusive, fromInclusive - toInclusive + 1, out);
  }

  protected void writeBit(int i, ByteArrayOutputStream out) {
    writeBit(i != 0, out);
  }

  protected void writeBit(long i, ByteArrayOutputStream out) {
    writeBit(i != 0, out);
  }

  protected void clearBuffer(ByteArrayOutputStream out) {
    bitWriter.clearBuffer(out);
  }

  @Override
  public long getRetainedByteSize() {
    return bitWriter.retainedBytes();
  }

  protected void reset() {
    this.flag = false;
    bitWriter.reset();
  }
}
