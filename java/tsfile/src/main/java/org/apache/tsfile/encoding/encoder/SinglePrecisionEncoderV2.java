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

import org.apache.tsfile.file.metadata.statistics.Statistics;
import org.apache.tsfile.utils.BitMap;

import java.io.ByteArrayOutputStream;

import static org.apache.tsfile.common.conf.TSFileConfig.GORILLA_ENCODING_ENDING_FLOAT;

/**
 * This class includes code modified from Michael Burman's gorilla-tsc project.
 *
 * <p>Copyright: 2016-2018 Michael Burman and/or other contributors
 *
 * <p>Project page: https://github.com/burmanm/gorilla-tsc
 *
 * <p>License: http://www.apache.org/licenses/LICENSE-2.0
 */
public class SinglePrecisionEncoderV2 extends IntGorillaEncoder {

  @Override
  public final void encode(float value, ByteArrayOutputStream out) {
    encode(Float.floatToRawIntBits(value), out);
  }

  public void encodeBatch(float[] values, int offset, int count, ByteArrayOutputStream out) {
    int end = offset + count;
    for (int i = offset; i < end; i++) {
      encode(values[i], out);
    }
  }

  public void encodeBatch(
      float[] values,
      BitMap bitMap,
      int bitMapOffset,
      int batchSize,
      int arrayOffset,
      ByteArrayOutputStream out) {
    int end = arrayOffset + batchSize;
    for (int i = arrayOffset; i < end; i++) {
      if (bitMap != null && bitMap.isMarked(bitMapOffset + i - arrayOffset)) {
        continue;
      }
      encode(values[i], out);
    }
  }

  public void encodeBatchWithStats(
      float[] values,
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
    for (int i = arrayOffset; i < end; i++) {
      boolean isNull = ((source[sourcePos >>> 3] >>> (sourcePos & 7)) & 1) != 0;
      sourcePos++;
      if (isNull) {
        continue;
      }
      float value = values[i];
      if (statistics != null) {
        statistics.update(timestamps[i], value);
      }
      encode(value, out);
    }
  }

  public void encodeBatchWithStats(
      float[] values,
      boolean[] isNullArray,
      int batchSize,
      int arrayOffset,
      long[] timestamps,
      Statistics<?> statistics,
      ByteArrayOutputStream out) {
    if (statistics != null) {
      statistics.updateBatch(timestamps, values, isNullArray, batchSize, arrayOffset);
    }
    int end = arrayOffset + batchSize;
    for (int i = arrayOffset; i < end; i++) {
      if (isNullArray[i]) {
        continue;
      }
      encode(Float.floatToRawIntBits(values[i]), out);
    }
  }

  @Override
  public void flush(ByteArrayOutputStream out) {
    // ending stream
    encode(GORILLA_ENCODING_ENDING_FLOAT, out);

    // flip the byte no matter it is empty or not
    // the empty ending byte is necessary when decoding
    flushRemainingBits(out);

    // the encoder may be reused, so let us reset it
    reset();
  }
}
