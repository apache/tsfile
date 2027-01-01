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
import org.apache.tsfile.encoding.bitpacking.IntPacker;
import org.apache.tsfile.encoding.fire.IntFire;
import org.apache.tsfile.i18n.Messages;
import org.apache.tsfile.utils.ReadWriteForEncodingUtils;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;

public class IntSprintzDecoder extends SprintzDecoder {

  IntPacker packer;
  IntFire firePred;
  private int preValue;
  private final int[] currentBuffer;
  private final IntRleDecoder rleDecoder = new IntRleDecoder();
  private byte[] packScratch;
  private int currentValue;
  private final String predictScheme =
      TSFileDescriptor.getInstance().getConfig().getSprintzPredictScheme();

  public IntSprintzDecoder() {
    super();
    currentBuffer = new int[Block_size + 1];
    firePred = new IntFire(2);
    reset();
  }

  @Override
  public boolean hasNext(ByteBuffer buffer) throws IOException {
    // The leading value is a varint. A complete block may be shorter than five bytes.
    return (isBlockReaded && currentCount < decodeSize) || buffer.hasRemaining();
  }

  @Override
  public void reset() {
    super.reset();
    currentValue = 0;
    preValue = 0;
    currentCount = 0;
    Arrays.fill(currentBuffer, 0);
  }

  @Override
  protected void decodeBlock(ByteBuffer in) throws IOException {
    bitWidth = in.get() & 0xFF;
    if ((bitWidth & (1 << 7)) != 0) {
      decodeSize = bitWidth & ~(1 << 7);
      rleDecoder.reset();
      for (int i = 0; i < decodeSize; i++) {
        currentBuffer[i] = rleDecoder.readInt(in);
      }
    } else {
      decodeSize = Block_size + 1;
      preValue = ReadWriteForEncodingUtils.readUnsignedVarInt(in);
      currentBuffer[0] = preValue;
      if (in.hasArray() && in.remaining() >= bitWidth) {
        byte[] arr = in.array();
        int base = in.arrayOffset() + in.position();
        DecodingBitUtils.unpack8Ints(arr, base, currentBuffer, 1, bitWidth);
        in.position(in.position() + bitWidth);
      } else {
        if (packScratch == null || packScratch.length < bitWidth) {
          packScratch = new byte[bitWidth];
        }
        in.get(packScratch, 0, bitWidth);
        DecodingBitUtils.unpack8Ints(packScratch, 0, currentBuffer, 1, bitWidth);
      }
      recalculate();
    }
    isBlockReaded = true;
  }

  @Override
  protected void recalculate() {
    for (int i = 1; i <= Block_size; i++) {
      currentBuffer[i] = decodeResidual(currentBuffer[i]);
    }
    if (predictScheme.equals("delta")) {
      for (int i = 1; i < currentBuffer.length; i++) {
        currentBuffer[i] += currentBuffer[i - 1];
      }
    } else if (predictScheme.equals("fire")) {
      firePred.reset();
      int pre = currentBuffer[0];
      for (int i = 1; i <= Block_size; i++) {
        int pred = firePred.predict(currentBuffer[i - 1]);
        int err = currentBuffer[i];
        currentBuffer[i] = pred + err;
        firePred.train(currentBuffer[i - 1], currentBuffer[i], err);
      }
    } else {
      throw new UnsupportedOperationException(
          Messages.get("error.encoding.sprintz_unsupported_predict_method"));
    }
  }

  @Override
  public int readInt(ByteBuffer buffer) {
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
