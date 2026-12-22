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

package org.apache.tsfile.st.reference;

/**
 * RLE encoder for BOOLEAN values that writes in place. It uses only the bit-packed runs of the
 * RLE/bit-packing hybrid, bit width 1:
 *
 * <pre>
 * stream = length (uvarint3, filled in at finish) | bit width (01) | run...
 * run    = header ((groups &lt;&lt; 1) | 1, one byte, groups 1..63) | values in the last group (1..8)
 *          | groups bytes, 8 values each, first value in the most significant bit
 * </pre>
 *
 * Every run but the last has 63 full groups. A run's two header bytes are reserved when it starts
 * and written when it ends, so nothing ever moves. Cost: 1 bit per value plus 2 bytes per 504
 * values plus 4 bytes per stream.
 */
final class RleBoolean {

  static final int MAX_GROUPS = 63;
  static final int STREAM_HEADER = 4;

  private final byte[] buf;
  private final int start;
  private final int limit;

  private int write;
  private int runStart;
  private int groups;
  private int bitsInGroup;

  RleBoolean(byte[] buf, int start, int limit) {
    this.buf = buf;
    this.start = start;
    this.limit = limit;
    reset();
  }

  /** Writes the stream header (length placeholder and bit width) and empties the stream. */
  void reset() {
    ByteWriter.putUvarint3(buf, start, 0);
    buf[start + 3] = 1;
    write = start + STREAM_HEADER;
    runStart = -1;
    groups = 0;
    bitsInGroup = 0;
  }

  private boolean needsNewRun() {
    return runStart < 0 || (groups == MAX_GROUPS && bitsInGroup == 8);
  }

  boolean fits() {
    if (needsNewRun()) {
      return write + 3 <= limit;
    }
    if (bitsInGroup == 8) {
      return write + 1 <= limit;
    }
    return true;
  }

  void append(boolean value) {
    if (needsNewRun()) {
      if (runStart >= 0) {
        closeRun();
      }
      runStart = write;
      write += 2;
      groups = 0;
      bitsInGroup = 8;
    }
    if (bitsInGroup == 8) {
      buf[write++] = 0;
      groups++;
      bitsInGroup = 0;
    }
    ByteWriter.putBits(buf, (long) (write - 1) * 8 + bitsInGroup, value ? 1 : 0, 1);
    bitsInGroup++;
  }

  private void closeRun() {
    buf[runStart] = (byte) ((groups << 1) | 1);
    buf[runStart + 1] = (byte) bitsInGroup;
  }

  /** Closes the open run and fills in the stream length; returns the end of the stream. */
  int finish() {
    if (runStart >= 0) {
      closeRun();
    }
    ByteWriter.patchUvarint3(buf, start, write - (start + 3));
    return write;
  }

  int used() {
    return write;
  }
}
