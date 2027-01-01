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

import java.nio.ByteBuffer;

/**
 * This class includes code modified from Panagiotis Liakos chimp project.
 *
 * <p>Copyright: 2022- Panagiotis Liakos, Katia Papakonstantinopoulou and Yannis Kotidis
 *
 * <p>Project page: https://github.com/panagiotisl/chimp
 *
 * <p>License: http://www.apache.org/licenses/LICENSE-2.0
 */
public class SinglePrecisionChimpDecoder extends IntChimpDecoder {

  private static final int CHIMP_ENCODING_ENDING = Float.floatToRawIntBits(Float.NaN);

  @Override
  public final float readFloat(ByteBuffer in) {
    return Float.intBitsToFloat(readInt(in));
  }

  @Override
  public int readFloats(ByteBuffer in, float[] values, int offset, int count) {
    // count is authoritative for batch decode; a real value may equal the Chimp ending marker.
    if (count <= 0) {
      return 0;
    }
    ensureReader(in);
    if (!firstValueWasRead) {
      storedValue = (int) reader.readBits(32);
      storedValues[current] = storedValue;
      firstValueWasRead = true;
    }
    int produced = 0;
    while (produced < count) {
      values[offset + produced++] = Float.intBitsToFloat(storedValue);
      storedValue = readNextDirect();
    }
    syncReader(in);
    return produced;
  }

  @Override
  protected boolean isEndingValue(int value) {
    return value == CHIMP_ENCODING_ENDING;
  }

  @Override
  protected boolean useWindowFastPath() {
    return true;
  }

  @Override
  protected int cacheNext(ByteBuffer in) {
    readNext(in);
    syncReader(in);
    return storedValues[current];
  }
}
