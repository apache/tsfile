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

import org.apache.tsfile.encoding.bitpacking.IntPacker;
import org.apache.tsfile.encoding.fire.IntFire;
import org.apache.tsfile.exception.encoding.TsFileEncodingException;
import org.apache.tsfile.i18n.Messages;

import java.io.ByteArrayOutputStream;
import java.io.IOException;

/** High-throughput 32-bit int Sprintz encoder with fused prediction, OR-width, and word packing. */
public class IntSprintzEncoder extends SprintzEncoder {

  IntPacker packer;
  IntFire firePred;
  protected int[] values;

  private int valueCount;
  private final IntRleEncoder rleEncoder = new IntRleEncoder();

  public IntSprintzEncoder() {
    super();
    values = new int[Block_size + 1];
    firePred = new IntFire(2);
  }

  @Override
  protected void reset() {
    super.reset();
    valueCount = 0;
  }

  @Override
  public int getOneItemMaxSize() {
    return 1 + (1 + Block_size) * Integer.BYTES;
  }

  @Override
  public long getMaxByteSize() {
    return 1 + (long) (valueCount + 1) * Integer.BYTES;
  }

  @Override
  public int getPendingByteCount() {
    return super.getPendingByteCount() + rleEncoder.getPendingByteCount();
  }

  @Override
  public long getRetainedByteSize() {
    return super.getRetainedByteSize() + rleEncoder.getRetainedByteSize();
  }

  protected Integer predict(Integer value, Integer preValue) throws TsFileEncodingException {
    int scheme = resolvePredictScheme();
    int err = scheme == PREDICT_DELTA ? (value - preValue) : fireInt(value, preValue);
    return mapError(err);
  }

  private static int mapError(int err) {
    if (err == Integer.MIN_VALUE) {
      return -1;
    }
    return err <= 0 ? (-err << 1) : ((err << 1) - 1);
  }

  protected Integer delta(Integer value, Integer preValue) {
    return value - preValue;
  }

  protected Integer fire(Integer value, Integer preValue) {
    return fireInt(value, preValue);
  }

  private int fireInt(int value, int preValue) {
    int pred = firePred.predict(preValue);
    int err = value - pred;
    firePred.train(preValue, value, err);
    return err;
  }

  @Override
  protected void bitPack() throws IOException {
    int orAll = 0;
    int[] v = values;
    for (int i = 1; i <= Block_size; i++) {
      orAll |= v[i];
    }
    packPreparedBlock(v[0], orAll);
  }

  private void packPreparedBlock(int firstValue, int orAll) {
    int width = orAll == 0 ? 1 : Integer.SIZE - Integer.numberOfLeadingZeros(orAll);
    this.bitWidth = width;
    ensureRawCapacity(46);
    byte[] dst = rawBuf;
    int pos = rawPos;
    dst[pos++] = (byte) width;
    pos = EncodingBitUtils.writeUnsignedVarInt(firstValue, dst, pos);
    EncodingBitUtils.pack8Ints(values, 1, dst, pos, width);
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
  public void encode(int value, ByteArrayOutputStream out) {
    if (!isFirstCached) {
      values[0] = value;
      valueCount = 1;
      isFirstCached = true;
      return;
    }
    int[] v = values;
    v[valueCount++] = value;
    if (valueCount == Block_size + 1) {
      int scheme = resolvePredictScheme();
      int pre = v[0];
      int orAll = 0;
      if (scheme == PREDICT_DELTA) {
        for (int i = 1; i <= Block_size; i++) {
          int cur = v[i];
          int mapped = mapError(cur - pre);
          v[i] = mapped;
          orAll |= mapped;
          pre = cur;
        }
      } else {
        IntFire fire = firePred;
        fire.reset();
        for (int i = 1; i <= Block_size; i++) {
          int cur = v[i];
          int err = cur - fire.predict(pre);
          fire.train(pre, cur, err);
          int mapped = mapError(err);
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
          logger.error(Messages.get("log.encoding.sprintz_int_encode_error"), e);
        }
      }
    }
  }
}
