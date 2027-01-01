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

import org.apache.tsfile.exception.encoding.TsFileDecodingException;
import org.apache.tsfile.file.metadata.enums.TSEncoding;

import java.nio.ByteBuffer;

public class IntRLBEDecoder extends Decoder {

  private static final int MAX_BLOCK_SIZE = 10000;
  private static final int[] FIB = new int[47];

  static {
    FIB[0] = 1;
    FIB[1] = 1;
    for (int i = 2; i < FIB.length; i++) {
      FIB[i] = FIB[i - 1] + FIB[i - 2];
    }
  }

  private final FastBitReader reader = new FastBitReader();
  private ByteBuffer readerSource;

  private int blocksize;
  private int[] data;
  private int writeindex = -1;
  private int readindex = -1;

  public IntRLBEDecoder() {
    super(TSEncoding.RLBE);
  }

  private void ensureReader(ByteBuffer buffer) {
    if (readerSource != buffer) {
      if (readerSource == null || !reader.tryRetarget(buffer)) {
        reader.reset(buffer);
      }
      readerSource = buffer;
    }
  }

  private void readhead(ByteBuffer buffer) {
    ensureReader(buffer);
    reader.alignToByte();
    writeindex = -1;
    readindex = -1;
    blocksize = (int) reader.readBits(Integer.SIZE);
    if (blocksize <= 0 || blocksize > MAX_BLOCK_SIZE) {
      throw new TsFileDecodingException("Invalid RLBE block size: " + blocksize);
    }
    if (data == null || data.length < blocksize) {
      data = new int[blocksize];
    }
  }

  private void readT(ByteBuffer buffer) {
    readhead(buffer);
    while (writeindex < blocksize - 1) {
      int seglength = (int) reader.readBits(6);
      if (seglength < 1 || seglength > Integer.SIZE) {
        throw new TsFileDecodingException("Invalid RLBE segment length: " + seglength);
      }

      int runlength = 0;
      int now = reader.readBit();
      int next = reader.readBit();
      int j = 1;
      while (true) {
        if (j >= FIB.length) {
          throw new TsFileDecodingException("Invalid RLBE Fibonacci run length");
        }
        if (now == 1) {
          int candidate = runlength + FIB[j];
          if (candidate <= 0 || candidate > blocksize - writeindex - 1) {
            throw new TsFileDecodingException("Invalid RLBE run length: " + candidate);
          }
          runlength = candidate;
        }
        if (now == 1 && next == 1) {
          break;
        }
        j++;
        now = next;
        next = reader.readBit();
      }

      for (int i = 1; i <= runlength; i++) {
        int readinttemp = (int) reader.readBits(seglength);
        if (seglength == Integer.SIZE) {
          readinttemp -= (1 << 31);
        }
        if (writeindex == -1) {
          data[++writeindex] = readinttemp;
        } else {
          ++writeindex;
          data[writeindex] = data[writeindex - 1] + readinttemp;
        }
      }
    }
    reader.sync(buffer);
  }

  @Override
  public int readInt(ByteBuffer buffer) {
    if (readindex < writeindex) {
      return data[++readindex];
    }
    readT(buffer);
    return data[++readindex];
  }

  @Override
  public boolean hasNext(ByteBuffer buffer) {
    return buffer.remaining() > 0 || readindex < writeindex;
  }

  @Override
  public void reset() {
    data = null;
    writeindex = -1;
    readindex = -1;
    readerSource = null;
  }
}
