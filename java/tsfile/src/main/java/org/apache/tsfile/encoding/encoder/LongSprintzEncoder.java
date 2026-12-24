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

import org.apache.tsfile.encoding.bitpacking.LongPacker;
import org.apache.tsfile.encoding.fire.LongFire;
import org.apache.tsfile.exception.encoding.TsFileEncodingException;
import org.apache.tsfile.i18n.Messages;

import java.io.ByteArrayOutputStream;
import java.io.IOException;

/** High-throughput 64-bit long Sprintz encoder with fused prediction and direct word packing. */
public class LongSprintzEncoder extends SprintzEncoder {

  LongPacker packer;
  LongFire firePred;
  protected long[] values;

  private int valueCount;
  private final LongRleEncoder rleEncoder = new LongRleEncoder();

  public LongSprintzEncoder() {
    super();
    values = new long[Block_size + 1];
    firePred = new LongFire(3);
  }

  @Override
  protected void reset() {
    super.reset();
    valueCount = 0;
  }

  @Override
  public int getOneItemMaxSize() {
    return 1 + (1 + Block_size) * Long.BYTES;
  }

  @Override
  public long getMaxByteSize() {
    return 1 + (1L + valueCount) * Long.BYTES;
  }

  @Override
  public int getPendingByteCount() {
    return super.getPendingByteCount() + rleEncoder.getPendingByteCount();
  }

  @Override
  public long getRetainedByteSize() {
    return super.getRetainedByteSize() + rleEncoder.getRetainedByteSize();
  }

  protected Long predict(Long value, Long preValue) throws TsFileEncodingException {
    int scheme = resolvePredictScheme();
    long err = scheme == PREDICT_DELTA ? (value - preValue) : fireLong(value, preValue);
    return mapError(err);
  }

  private static long mapError(long err) {
    if (err == Long.MIN_VALUE) {
      return -1L;
    }
    return err <= 0L ? (-err << 1) : ((err << 1) - 1L);
  }

  protected Long delta(Long value, Long preValue) {
    return value - preValue;
  }

  protected Long fire(Long value, Long preValue) {
    return fireLong(value, preValue);
  }

  private long fireLong(long value, long preValue) {
    long pred = firePred.predict(preValue);
    long err = value - pred;
    firePred.train(preValue, value, err);
    return err;
  }

  @Override
  protected void bitPack() throws IOException {
    long orAll = 0L;
    long[] v = values;
    for (int i = 1; i <= Block_size; i++) {
      orAll |= v[i];
    }
    packPreparedBlock(v[0], orAll);
  }

  private void packPreparedBlock(long firstValue, long orAll) {
    int width = orAll == 0L ? 1 : Long.SIZE - Long.numberOfLeadingZeros(orAll);
    this.bitWidth = width;
    ensureRawCapacity(81);
    byte[] dst = rawBuf;
    int pos = rawPos;
    dst[pos++] = (byte) width;
    EncodingBitUtils.LONG_BE.set(dst, pos, firstValue);
    pos += Long.BYTES;
    EncodingBitUtils.pack8Longs(values, 1, dst, pos, width);
    rawPos = pos + width;
  }

  @Override
  public void flush(ByteArrayOutputStream out) throws IOException {
    if (rawPos > 0) {
      out.write(rawBuf, 0, rawPos);
    }
    if (valueCount > 0) {
      out.write(valueCount | (1 << 7));
      for (int i = 0; i < valueCount; i++) {
        rleEncoder.encode(values[i], out);
      }
      rleEncoder.flush(out);
    }
    reset();
  }

  @Override
  public void encode(long value, ByteArrayOutputStream out) {
    if (!isFirstCached) {
      values[0] = value;
      valueCount = 1;
      isFirstCached = true;
      return;
    }
    long[] v = values;
    v[valueCount++] = value;
    if (valueCount == Block_size + 1) {
      int scheme = resolvePredictScheme();
      long pre = v[0];
      long orAll = 0L;
      if (scheme == PREDICT_DELTA) {
        for (int i = 1; i <= Block_size; i++) {
          long cur = v[i];
          long mapped = mapError(cur - pre);
          v[i] = mapped;
          orAll |= mapped;
          pre = cur;
        }
      } else {
        LongFire fire = firePred;
        fire.reset();
        for (int i = 1; i <= Block_size; i++) {
          long cur = v[i];
          long err = cur - fire.predict(pre);
          fire.train(pre, cur, err);
          long mapped = mapError(err);
          v[i] = mapped;
          orAll |= mapped;
          pre = cur;
        }
      }
      packPreparedBlock(v[0], orAll);
      isFirstCached = false;
      valueCount = 0;
      if (++groupNum == groupMax) {
        try {
          flush(out);
        } catch (IOException e) {
          logger.error(Messages.get("log.encoding.sprintz_long_encode_error"), e);
        }
      }
    }
  }
}
