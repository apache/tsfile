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

/** High-throughput 64-bit double Sprintz encoder with single-conversion bit prediction. */
public class DoubleSprintzEncoder extends SprintzEncoder {

  LongPacker packer;
  LongFire firePred;
  protected double[] values;
  long[] convertBuffer;

  private int valueCount;
  private final DoublePrecisionEncoderV2 rleEncoder = new DoublePrecisionEncoderV2();

  public DoubleSprintzEncoder() {
    super();
    values = new double[Block_size + 1];
    firePred = new LongFire(3);
    convertBuffer = new long[Block_size];
  }

  @Override
  protected void reset() {
    super.reset();
    valueCount = 0;
  }

  @Override
  public int getOneItemMaxSize() {
    return 1 + (1 + Block_size) * Double.BYTES;
  }

  @Override
  public long getMaxByteSize() {
    return 1 + (long) (valueCount + 1) * Double.BYTES;
  }

  @Override
  public int getPendingByteCount() {
    return super.getPendingByteCount() + rleEncoder.getPendingByteCount();
  }

  @Override
  public long getRetainedByteSize() {
    return super.getRetainedByteSize() + rleEncoder.getRetainedByteSize();
  }

  protected long predict(Double value, Double preValue) throws TsFileEncodingException {
    int scheme = resolvePredictScheme();
    long curBits = Double.doubleToLongBits(value);
    long prevBits = Double.doubleToLongBits(preValue);
    long err = scheme == PREDICT_DELTA ? (curBits - prevBits) : fireBits(curBits, prevBits);
    return mapError(err);
  }

  private static long mapError(long err) {
    if (err == Long.MIN_VALUE) {
      return -1L;
    }
    return err <= 0L ? (-err << 1) : ((err << 1) - 1L);
  }

  protected long delta(Double value, Double preValue) {
    return Double.doubleToLongBits(value) - Double.doubleToLongBits(preValue);
  }

  protected long fire(Double value, Double preValue) {
    return fireBits(Double.doubleToLongBits(value), Double.doubleToLongBits(preValue));
  }

  private long fireBits(long valBits, long prevBits) {
    long pred = firePred.predict(prevBits);
    long err = valBits - pred;
    firePred.train(prevBits, valBits, err);
    return err;
  }

  @Override
  protected void bitPack() throws IOException {
    long orAll = 0L;
    long[] cb = convertBuffer;
    for (int i = 0; i < Block_size; i++) {
      orAll |= cb[i];
    }
    packPreparedBlock(Double.doubleToRawLongBits(values[0]), orAll);
  }

  private void packPreparedBlock(long firstBits, long orAll) {
    int width = orAll == 0L ? 1 : Long.SIZE - Long.numberOfLeadingZeros(orAll);
    this.bitWidth = width;
    ensureRawCapacity(81);
    byte[] dst = rawBuf;
    int pos = rawPos;
    dst[pos++] = (byte) width;
    EncodingBitUtils.LONG_BE.set(dst, pos, firstBits);
    pos += Double.BYTES;
    EncodingBitUtils.pack8Longs(convertBuffer, 0, dst, pos, width);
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
  public void encode(double value, ByteArrayOutputStream out) {
    if (!isFirstCached) {
      values[0] = value;
      valueCount = 1;
      isFirstCached = true;
      return;
    }
    double[] v = values;
    v[valueCount++] = value;
    if (valueCount == Block_size + 1) {
      int scheme = resolvePredictScheme();
      long firstBits = Double.doubleToRawLongBits(v[0]);
      long prevBits = Double.doubleToLongBits(v[0]);
      long[] cb = convertBuffer;
      long orAll = 0L;
      if (scheme == PREDICT_DELTA) {
        for (int i = 1; i <= Block_size; i++) {
          long curBits = Double.doubleToLongBits(v[i]);
          long mapped = mapError(curBits - prevBits);
          cb[i - 1] = mapped;
          orAll |= mapped;
          prevBits = curBits;
        }
      } else {
        LongFire fire = firePred;
        fire.reset();
        for (int i = 1; i <= Block_size; i++) {
          long curBits = Double.doubleToLongBits(v[i]);
          long err = curBits - fire.predict(prevBits);
          fire.train(prevBits, curBits, err);
          long mapped = mapError(err);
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
          logger.error(Messages.get("log.encoding.sprintz_double_encode_error"), e);
        }
      }
    }
  }
}
