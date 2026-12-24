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

/** High-throughput 32-bit float Sprintz encoder with single-conversion bit prediction. */
public class FloatSprintzEncoder extends SprintzEncoder {

  IntPacker packer;
  IntFire firePred;
  protected float[] values;
  int[] convertBuffer;

  private int valueCount;
  private final SinglePrecisionEncoderV2 rleEncoder = new SinglePrecisionEncoderV2();

  public FloatSprintzEncoder() {
    super();
    values = new float[Block_size + 1];
    firePred = new IntFire(2);
    convertBuffer = new int[Block_size];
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

  protected int predict(Float value, Float preValue) throws TsFileEncodingException {
    int scheme = resolvePredictScheme();
    int curBits = Float.floatToIntBits(value);
    int prevBits = Float.floatToIntBits(preValue);
    int err = scheme == PREDICT_DELTA ? (curBits - prevBits) : fireBits(curBits, prevBits);
    return mapError(err);
  }

  private static int mapError(int err) {
    if (err == Integer.MIN_VALUE) {
      return -1;
    }
    return err <= 0 ? (-err << 1) : ((err << 1) - 1);
  }

  protected int delta(Float value, Float preValue) {
    return Float.floatToIntBits(value) - Float.floatToIntBits(preValue);
  }

  protected int fire(Float value, Float preValue) {
    return fireBits(Float.floatToIntBits(value), Float.floatToIntBits(preValue));
  }

  private int fireBits(int valBits, int prevBits) {
    int pred = firePred.predict(prevBits);
    int err = valBits - pred;
    firePred.train(prevBits, valBits, err);
    return err;
  }

  @Override
  protected void bitPack() throws IOException {
    int orAll = 0;
    int[] cb = convertBuffer;
    for (int i = 0; i < Block_size; i++) {
      orAll |= cb[i];
    }
    packPreparedBlock(Float.floatToRawIntBits(values[0]), orAll);
  }

  private void packPreparedBlock(int firstBits, int orAll) {
    int width = orAll == 0 ? 1 : Integer.SIZE - Integer.numberOfLeadingZeros(orAll);
    this.bitWidth = width;
    ensureRawCapacity(45);
    byte[] dst = rawBuf;
    int pos = rawPos;
    dst[pos++] = (byte) width;
    EncodingBitUtils.INT_BE.set(dst, pos, firstBits);
    pos += Float.BYTES;
    EncodingBitUtils.pack8Ints(convertBuffer, 0, dst, pos, width);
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
  public void encode(float value, ByteArrayOutputStream out) {
    if (!isFirstCached) {
      values[0] = value;
      valueCount = 1;
      isFirstCached = true;
      return;
    }
    float[] v = values;
    v[valueCount++] = value;
    if (valueCount == Block_size + 1) {
      int scheme = resolvePredictScheme();
      int firstBits = Float.floatToRawIntBits(v[0]);
      int prevBits = Float.floatToIntBits(v[0]);
      int[] cb = convertBuffer;
      int orAll = 0;
      if (scheme == PREDICT_DELTA) {
        for (int i = 1; i <= Block_size; i++) {
          int curBits = Float.floatToIntBits(v[i]);
          int mapped = mapError(curBits - prevBits);
          cb[i - 1] = mapped;
          orAll |= mapped;
          prevBits = curBits;
        }
      } else {
        IntFire fire = firePred;
        fire.reset();
        for (int i = 1; i <= Block_size; i++) {
          int curBits = Float.floatToIntBits(v[i]);
          int err = curBits - fire.predict(prevBits);
          fire.train(prevBits, curBits, err);
          int mapped = mapError(err);
          cb[i - 1] = mapped;
          orAll |= mapped;
          prevBits = curBits;
        }
      }
      packPreparedBlock(firstBits, orAll);
      isFirstCached = false;
      valueCount = 0;
      if (++groupNum == groupMax) {
        try {
          flush(out);
        } catch (IOException e) {
          logger.error(Messages.get("log.encoding.sprintz_float_encode_error"), e);
        }
      }
    }
  }
}
