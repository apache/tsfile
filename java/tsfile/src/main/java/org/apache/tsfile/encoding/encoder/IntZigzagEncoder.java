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

/** Zero-copy primitive int ZigZag + LEB128 encoder with single-write flush. */
public class IntZigzagEncoder extends Encoder {

  private static final int HEADER_RESERVE = 10;
  private static final int INITIAL_CAPACITY = 512;
  private static final int MAX_RETAINED_CAPACITY = 1 << 16;

  private byte[] dataBuf = new byte[INITIAL_CAPACITY];
  private final byte[] headerScratch = new byte[HEADER_RESERVE];
  private int pos = HEADER_RESERVE;
  private int valueCount;

  public IntZigzagEncoder() {
    super(TSEncoding.ZIGZAG);
  }

  @Override
  public void encode(int value, ByteArrayOutputStream out) {
    byte[] dst = dataBuf;
    int p = pos;
    if (p + 5 > dst.length) {
      dst = EncodingBitUtils.grow(dst, p + 5);
      dataBuf = dst;
    }
    pos = EncodingBitUtils.writeSignedVarInt(value, dst, p);
    valueCount++;
  }

  @Override
  public void flush(ByteArrayOutputStream out) {
    if (valueCount == 0) {
      return;
    }
    int dataLen = pos - HEADER_RESERVE;
    int hLen = EncodingBitUtils.writeUnsignedVarInt(dataLen, headerScratch, 0);
    hLen = EncodingBitUtils.writeUnsignedVarInt(valueCount, headerScratch, hLen);

    int start = HEADER_RESERVE - hLen;
    System.arraycopy(headerScratch, 0, dataBuf, start, hLen);
    out.write(dataBuf, start, hLen + dataLen);
    reset();
  }

  private void reset() {
    valueCount = 0;
    pos = HEADER_RESERVE;
    if (dataBuf.length > MAX_RETAINED_CAPACITY) {
      dataBuf = new byte[INITIAL_CAPACITY];
    }
  }

  @Override
  public long getMaxByteSize() {
    return 8L + (long) valueCount * 4L;
  }

  @Override
  public long getRetainedByteSize() {
    return dataBuf.length + headerScratch.length;
  }
}
