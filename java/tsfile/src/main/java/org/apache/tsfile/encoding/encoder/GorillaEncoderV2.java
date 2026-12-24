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

/**
 * Base Gorilla V2 / Chimp bit-stream encoder backed by a 64-bit accumulator and 256-byte block
 * buffer.
 */
public abstract class GorillaEncoderV2 extends Encoder {

  protected boolean firstValueWasWritten = false;
  protected int storedLeadingZeros = Integer.MAX_VALUE;
  protected int storedTrailingZeros = 0;

  private final BufferedBitWriter bitWriter = new BufferedBitWriter();

  protected GorillaEncoderV2() {
    super(TSEncoding.GORILLA);
  }

  @Override
  public final long getMaxByteSize() {
    return 0;
  }

  @Override
  public int getPendingByteCount() {
    return bitWriter.pendingBytes();
  }

  @Override
  public long getRetainedByteSize() {
    return bitWriter.retainedBytes();
  }

  protected void reset() {
    firstValueWasWritten = false;
    storedLeadingZeros = Integer.MAX_VALUE;
    storedTrailingZeros = 0;
    bitWriter.reset();
  }

  /** Appends a 0 bit. */
  protected final void skipBit(ByteArrayOutputStream out) {
    bitWriter.skipBit(out);
  }

  /** Appends a 1 bit. */
  protected final void writeBit(ByteArrayOutputStream out) {
    bitWriter.writeBit(true, out);
  }

  /**
   * Appends the lowest {@code bits} (1..64) of {@code value}, MSB-first. Caller guarantees upper
   * bits above {@code bits - 1} are zero.
   */
  protected final void writeCleanBits(long value, int bits, ByteArrayOutputStream out) {
    bitWriter.writeCleanBits(value, bits, out);
  }

  /** Appends the lowest {@code bits} of {@code value}, masking any dirty high bits. */
  protected void writeBits(long value, int bits, ByteArrayOutputStream out) {
    bitWriter.writeBits(value, bits, out);
  }

  /**
   * Flushes staged bytes and remaining bits in a single stream write, always preserving the extra
   * trailing zero byte on byte-aligned boundaries expected by Gorilla V2 / Chimp decoders.
   */
  protected void flushRemainingBits(ByteArrayOutputStream out) {
    bitWriter.flushWithTrailingZeroByte(out);
  }
}
