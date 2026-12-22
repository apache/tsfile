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

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.exception.encoding.TsFileEncodingException;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.file.metadata.statistics.Statistics;
import org.apache.tsfile.i18n.Messages;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.utils.BlockByteArrayOutputStream;

import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;

public class PlainEncoder extends Encoder {

  private static final int BATCH_BUF_SIZE = 4096;

  private final TSDataType dataType;
  private final int maxStringLength;
  private final int oneItemMaxSize;
  private final byte[] scratch = new byte[Long.BYTES];
  private byte[] batchScratch;

  public PlainEncoder(TSDataType dataType, int maxStringLength) {
    super(TSEncoding.PLAIN);
    this.dataType = dataType;
    this.maxStringLength = maxStringLength;
    this.oneItemMaxSize = Type.fromTsDataType(dataType).getOneItemMaxSize(maxStringLength);
  }

  @Override
  public void encode(boolean value, ByteArrayOutputStream out) {
    out.write(value ? 1 : 0);
  }

  @Override
  public void encode(short value, ByteArrayOutputStream out) {
    EncodingBitUtils.SHORT_BE.set(scratch, 0, value);
    out.write(scratch, 0, Short.BYTES);
  }

  @Override
  public void encode(int value, ByteArrayOutputStream out) {
    int uValue = (value << 1) ^ (value >> 31);
    if ((uValue & ~0x7F) == 0) {
      out.write(uValue);
      return;
    }
    int len = EncodingBitUtils.writeUnsignedVarInt(uValue, scratch, 0);
    out.write(scratch, 0, len);
  }

  @Override
  public void encode(long value, ByteArrayOutputStream out) {
    EncodingBitUtils.LONG_BE.set(scratch, 0, value);
    out.write(scratch, 0, Long.BYTES);
  }

  @Override
  public void encode(float value, ByteArrayOutputStream out) {
    EncodingBitUtils.INT_BE.set(scratch, 0, Float.floatToIntBits(value));
    out.write(scratch, 0, Float.BYTES);
  }

  @Override
  public void encode(double value, ByteArrayOutputStream out) {
    EncodingBitUtils.LONG_BE.set(scratch, 0, Double.doubleToLongBits(value));
    out.write(scratch, 0, Long.BYTES);
  }

  @Override
  public void encode(Binary value, ByteArrayOutputStream out) {
    byte[] bytes = value.getValues();
    int len = bytes.length;
    int uLen = len << 1;
    if ((uLen & ~0x7F) == 0) {
      out.write(uLen);
    } else {
      int headerLen = EncodingBitUtils.writeUnsignedVarInt(uLen, scratch, 0);
      out.write(scratch, 0, headerLen);
    }
    out.write(bytes, 0, len);
  }

  @Override
  public void encode(BigDecimal value, ByteArrayOutputStream out) {
    throw new TsFileEncodingException(
        Messages.get("error.encoding.plain_encoder_bigdecimal_unsupported"));
  }

  /** Batch-encodes ints using a 4 KiB staging buffer to amortize stream synchronization. */
  public void encodeBatch(int[] values, int offset, int length, ByteArrayOutputStream out) {
    byte[] buf = acquireBatchScratch();
    int pos = 0;
    int limit = BATCH_BUF_SIZE - 5;
    int end = offset + length;
    for (int i = offset; i < end; i++) {
      pos = EncodingBitUtils.writeSignedVarInt(values[i], buf, pos);
      if (pos >= limit) {
        out.write(buf, 0, pos);
        pos = 0;
      }
    }
    if (pos > 0) {
      out.write(buf, 0, pos);
    }
  }

  /** Batch-encodes longs using big-endian 64-bit word stores. */
  public void encodeBatch(long[] values, int offset, int length, ByteArrayOutputStream out) {
    byte[] buf = acquireBatchScratch();
    int pos = 0;
    int end = offset + length;
    for (int i = offset; i < end; i++) {
      EncodingBitUtils.LONG_BE.set(buf, pos, values[i]);
      pos += Long.BYTES;
      if (pos == BATCH_BUF_SIZE) {
        out.write(buf, 0, pos);
        pos = 0;
      }
    }
    if (pos > 0) {
      out.write(buf, 0, pos);
    }
  }

  /** Batch-encodes floats using big-endian 32-bit word stores. */
  public void encodeBatch(float[] values, int offset, int length, ByteArrayOutputStream out) {
    byte[] buf = acquireBatchScratch();
    int pos = 0;
    int end = offset + length;
    for (int i = offset; i < end; i++) {
      EncodingBitUtils.INT_BE.set(buf, pos, Float.floatToIntBits(values[i]));
      pos += Float.BYTES;
      if (pos == BATCH_BUF_SIZE) {
        out.write(buf, 0, pos);
        pos = 0;
      }
    }
    if (pos > 0) {
      out.write(buf, 0, pos);
    }
  }

  /** Batch-encodes doubles using big-endian 64-bit word stores. */
  public void encodeBatch(double[] values, int offset, int length, ByteArrayOutputStream out) {
    byte[] buf = acquireBatchScratch();
    int pos = 0;
    int end = offset + length;
    for (int i = offset; i < end; i++) {
      EncodingBitUtils.LONG_BE.set(buf, pos, Double.doubleToLongBits(values[i]));
      pos += Double.BYTES;
      if (pos == BATCH_BUF_SIZE) {
        out.write(buf, 0, pos);
        pos = 0;
      }
    }
    if (pos > 0) {
      out.write(buf, 0, pos);
    }
  }

  public void encodeBatch(
      Binary[] values,
      boolean[] isNull,
      int batchSize,
      int arrayOffset,
      ByteArrayOutputStream out) {
    int end = arrayOffset + batchSize;
    BlockByteArrayOutputStream blockOut =
        out instanceof BlockByteArrayOutputStream ? (BlockByteArrayOutputStream) out : null;
    for (int i = arrayOffset; i < end; i++) {
      if (isNull[i]) {
        continue;
      }
      byte[] bytes = values[i].getValues();
      int len = bytes.length;
      int uLen = len << 1;
      if (blockOut != null) {
        if ((uLen & ~0x7F) == 0) {
          if (blockOut.writePlainValue1(uLen, bytes)) {
            continue;
          }
        }
        blockOut.writePlainValue(uLen, bytes);
        continue;
      }
      if ((uLen & ~0x7F) == 0) {
        out.write(uLen);
      } else {
        int headerLen = EncodingBitUtils.writeUnsignedVarInt(uLen, scratch, 0);
        out.write(scratch, 0, headerLen);
      }
      out.write(bytes, 0, len);
    }
  }

  public void encodeBatchWithStats(
      Binary[] values,
      BitMap bitMap,
      int bitMapOffset,
      int batchSize,
      int arrayOffset,
      long[] timestamps,
      Statistics<?> statistics,
      ByteArrayOutputStream out) {
    int end = arrayOffset + batchSize;
    byte[] source = bitMap.getByteArray();
    int sourcePos = bitMapOffset;
    BlockByteArrayOutputStream blockOut =
        out instanceof BlockByteArrayOutputStream ? (BlockByteArrayOutputStream) out : null;
    for (int i = arrayOffset; i < end; i++) {
      boolean isNull = ((source[sourcePos >>> 3] >>> (sourcePos & 7)) & 1) != 0;
      sourcePos++;
      if (isNull) {
        continue;
      }
      Binary value = values[i];
      if (statistics != null) {
        statistics.update(timestamps[i], value);
      }
      byte[] bytes = value.getValues();
      int len = bytes.length;
      int uLen = len << 1;
      if (blockOut != null) {
        if ((uLen & ~0x7F) == 0) {
          if (blockOut.writePlainValue1(uLen, bytes)) {
            continue;
          }
        }
        blockOut.writePlainValue(uLen, bytes);
        continue;
      }
      if ((uLen & ~0x7F) == 0) {
        out.write(uLen);
      } else {
        int headerLen = EncodingBitUtils.writeUnsignedVarInt(uLen, scratch, 0);
        out.write(scratch, 0, headerLen);
      }
      out.write(bytes, 0, len);
    }
  }

  private byte[] acquireBatchScratch() {
    if (batchScratch == null) {
      batchScratch = new byte[BATCH_BUF_SIZE];
    }
    return batchScratch;
  }

  @Override
  public void flush(ByteArrayOutputStream out) {
    // PlainEncoder writes eagerly; nothing buffered.
  }

  @Override
  public int getOneItemMaxSize() {
    return oneItemMaxSize;
  }

  @Override
  public long getMaxByteSize() {
    return 0;
  }
}
