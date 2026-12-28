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

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.encoding.bitpacking.LongPacker;
import org.apache.tsfile.exception.encoding.TsFileDecodingException;
import org.apache.tsfile.i18n.Messages;
import org.apache.tsfile.utils.ReadWriteForEncodingUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;

/** Decoder for long value using rle or bit-packing. */
public class LongRleDecoder extends RleDecoder {

  private static final Logger logger = LoggerFactory.getLogger(LongRleDecoder.class);

  /** current value for rle repeated value. */
  private long currentValue;

  /** buffer to save all values in group using bit-packing. */
  private long[] currentBuffer;

  /** packer for unpacking long value. */
  private LongPacker packer;

  public LongRleDecoder() {
    super();
    currentValue = 0;
  }

  /**
   * read a long value from InputStream.
   *
   * @param buffer - InputStream
   * @return value - current valid value
   */
  @Override
  public long readLong(ByteBuffer buffer) {
    if (!isLengthAndBitWidthReaded) {
      // start to read a new rle+bit-packing pattern
      readLengthAndBitWidth(buffer);
    }

    if (currentCount == 0) {
      try {
        readNext();
      } catch (IOException e) {
        logger.error(Messages.get("log.encoding.long_rle_decoder_read_error"), length, bitWidth, e);
      }
    }
    --currentCount;
    long result;
    switch (mode) {
      case RLE:
        result = currentValue;
        break;
      case BIT_PACKED:
        result = currentBuffer[bitPackingNum - currentCount - 1];
        break;
      default:
        throw new TsFileDecodingException(
            Messages.format("error.encoding.rle_decoder_invalid_mode_long", mode));
    }

    if (!hasNextPackage()) {
      isLengthAndBitWidthReaded = false;
    }
    return result;
  }

  /**
   * Batch version of {@link #readLong(ByteBuffer)} mirroring the int RLE batch path. Stops at the
   * end of the encoded stream and returns the number of values actually decoded, which may be less
   * than {@code count}.
   */
  public int readLongs(ByteBuffer buffer, long[] values, int offset, int count) {
    int produced = 0;
    while (produced < count) {
      if (!isLengthAndBitWidthReaded) {
        if (buffer.remaining() == 0) {
          break;
        }
        readLengthAndBitWidth(buffer);
      }
      if (currentCount == 0) {
        try {
          readNext();
        } catch (IOException e) {
          logger.error(
              Messages.get("log.encoding.long_rle_decoder_read_error"), length, bitWidth, e);
        }
      }
      if (currentCount <= 0) {
        throw new TsFileDecodingException(
            Messages.format("error.encoding.rle_decoder_no_progress"));
      }
      int n = Math.min(currentCount, count - produced);
      if (mode == Mode.RLE) {
        Arrays.fill(values, offset + produced, offset + produced + n, currentValue);
      } else {
        for (int i = 0; i < n; i++) {
          values[offset + produced + i] = currentBuffer[bitPackingNum - currentCount + i];
        }
      }
      currentCount -= n;
      produced += n;
      if (!hasNextPackage()) {
        isLengthAndBitWidthReaded = false;
      }
    }
    return produced;
  }

  @Override
  protected void initPacker() {
    packer = new LongPacker(bitWidth);
  }

  @Override
  protected void readNumberInRle() throws IOException {
    currentValue =
        ReadWriteForEncodingUtils.readLongLittleEndianPaddedOnBitWidth(byteCache, bitWidth);
  }

  @Override
  protected void readBitPackingBuffer(int bitPackedGroupCount, int lastBitPackedNum) {
    int required = bitPackedGroupCount * TSFileConfig.RLE_MIN_REPEATED_NUM;
    if (currentBuffer == null || currentBuffer.length < required) {
      currentBuffer = new long[required];
    }
    int bytesNeeded = bitPackedGroupCount * bitWidth;
    int bytesToRead = Math.min(bytesNeeded, byteCache.remaining());
    if (byteCache.hasArray() && bytesToRead == bytesNeeded) {
      byte[] arr = byteCache.array();
      int base = byteCache.arrayOffset() + byteCache.position();
      int out = 0;
      for (int g = 0; g < bitPackedGroupCount; g++) {
        DecodingBitUtils.unpack8Longs(arr, base, currentBuffer, out, bitWidth);
        base += bitWidth;
        out += TSFileConfig.RLE_MIN_REPEATED_NUM;
      }
      byteCache.position(byteCache.position() + bytesToRead);
      return;
    }
    currentBuffer = new long[required];
    byte[] bytes = new byte[bytesNeeded];
    byteCache.get(bytes, 0, bytesToRead);
    if (packer == null) {
      packer = new LongPacker(bitWidth);
    } else {
      packer.setWidth(bitWidth);
    }
    packer.unpackAllValues(bytes, bytesToRead, currentBuffer);
  }

  @Override
  public boolean supportsBatch() {
    return true;
  }
}
