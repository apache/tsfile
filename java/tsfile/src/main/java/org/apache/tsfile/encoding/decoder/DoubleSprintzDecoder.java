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

import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.encoding.bitpacking.LongPacker;
import org.apache.tsfile.encoding.fire.LongFire;
import org.apache.tsfile.i18n.Messages;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;

public class DoubleSprintzDecoder extends SprintzDecoder {
  LongPacker packer;
  LongFire firePred;
  private double preValue;
  private final double[] currentBuffer;
  private final long[] convertBuffer;
  private final DoublePrecisionDecoderV2 rleDecoder = new DoublePrecisionDecoderV2();
  private byte[] packScratch;
  private double currentValue;
  private final String predictScheme =
      TSFileDescriptor.getInstance().getConfig().getSprintzPredictScheme();

  public DoubleSprintzDecoder() {
    super();
    currentBuffer = new double[Block_size + 1];
    convertBuffer = new long[Block_size];
    firePred = new LongFire(3);
    reset();
  }

  @Override
  public boolean hasNext(ByteBuffer buffer) throws IOException {
    // int minLenth = Long.BYTES + 1;
    return (isBlockReaded && currentCount < Block_size) || buffer.remaining() > 0;
  }

  @Override
  public void reset() {
    super.reset();
    preValue = 0;
    currentValue = 0;
    currentCount = 0;
    Arrays.fill(currentBuffer, 0);
    Arrays.fill(convertBuffer, 0);
  }

  @Override
  protected void decodeBlock(ByteBuffer in) throws IOException {
    bitWidth = in.get() & 0xFF;
    if ((bitWidth & (1 << 7)) != 0) {
      decodeSize = bitWidth & ~(1 << 7);
      rleDecoder.reset();
      for (int i = 0; i < decodeSize; i++) {
        currentBuffer[i] = rleDecoder.readDouble(in);
      }
    } else {
      decodeSize = Block_size + 1;
      preValue = in.getDouble();
      currentBuffer[0] = preValue;
      if (in.hasArray() && in.remaining() >= bitWidth) {
        byte[] arr = in.array();
        int base = in.arrayOffset() + in.position();
        DecodingBitUtils.unpack8Longs(arr, base, convertBuffer, 0, bitWidth);
        in.position(in.position() + bitWidth);
      } else {
        if (packScratch == null || packScratch.length < bitWidth) {
          packScratch = new byte[bitWidth];
        }
        in.get(packScratch, 0, bitWidth);
        DecodingBitUtils.unpack8Longs(packScratch, 0, convertBuffer, 0, bitWidth);
      }
      recalculate();
    }
    isBlockReaded = true;
  }

  @Override
  protected void recalculate() {
    for (int i = 0; i < Block_size; i++) {
      convertBuffer[i] = decodeResidual(convertBuffer[i]);
    }
    if (predictScheme.equals("delta")) {
      convertBuffer[0] = convertBuffer[0] + Double.doubleToLongBits(preValue);
      currentBuffer[1] = Double.longBitsToDouble(convertBuffer[0]);
      for (int i = 1; i < Block_size; i++) {
        convertBuffer[i] += convertBuffer[i - 1];
        currentBuffer[i + 1] = Double.longBitsToDouble(convertBuffer[i]);
      }
    } else if (predictScheme.equals("fire")) {
      firePred.reset();
      long p = firePred.predict(Double.doubleToLongBits(preValue));
      long e = convertBuffer[0];
      convertBuffer[0] += p;
      currentBuffer[1] = Double.longBitsToDouble(convertBuffer[0]);
      firePred.train(Double.doubleToLongBits(preValue), convertBuffer[0], e);
      for (int i = 1; i < Block_size; i++) {
        long pred = firePred.predict(convertBuffer[i - 1]);
        long err = convertBuffer[i];
        convertBuffer[i] += pred;
        currentBuffer[i + 1] = Double.longBitsToDouble(convertBuffer[i]);
        firePred.train(convertBuffer[i - 1], convertBuffer[i], err);
      }
    } else {
      throw new UnsupportedOperationException(
          Messages.get("error.encoding.sprintz_unsupported_predict_method"));
    }
  }

  @Override
  public double readDouble(ByteBuffer buffer) {
    if (!isBlockReaded) {
      try {
        decodeBlock(buffer);
      } catch (IOException e) {
        logger.error(Messages.get("log.encoding.sprintz_decoder_read_error"), e);
      }
    }
    currentValue = currentBuffer[currentCount++];
    if (currentCount == decodeSize) {
      isBlockReaded = false;
      currentCount = 0;
    }
    return currentValue;
  }
}
