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

import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.Random;

import static org.junit.Assert.assertArrayEquals;

public class IntRleEncoderBooleanPathTest {

  @Test
  public void testBooleanBitStorageProducesSameBytesAsIntPath() throws IOException {
    Random random = new Random(0x5EED5EEDL);
    int[] sizes = {0, 1, 2, 7, 8, 9, 15, 16, 17, 31, 32, 33, 100, 257, 1000};
    for (int size : sizes) {
      for (int pattern = 0; pattern < 6; pattern++) {
        boolean[] values = new boolean[size];
        for (int i = 0; i < size; i++) {
          switch (pattern) {
            case 0 -> values[i] = false;
            case 1 -> values[i] = true;
            case 2 -> values[i] = (i & 1) == 0;
            case 3 -> values[i] = i < size / 2;
            case 4 -> values[i] = random.nextBoolean();
            default -> values[i] = (i / 9 & 1) == 0;
          }
        }
        byte[] booleanPath = encodeBooleans(values);
        byte[] intPath = encodeInts(values);
        assertArrayEquals("size=" + size + ", pattern=" + pattern, intPath, booleanPath);
      }
    }
  }

  @Test
  public void testMixedBooleanThenIntMaterializesTheBitBuffer() throws IOException {
    boolean[] prefix = {true, false, true, true, false, false, true, false, true};
    ByteArrayOutputStream booleanOut = new ByteArrayOutputStream();
    IntRleEncoder booleanEncoder = new IntRleEncoder();
    booleanEncoder.encodeBatch(prefix, 0, prefix.length, booleanOut);
    booleanEncoder.encode(7, booleanOut);
    booleanEncoder.encodeBatch(new int[] {2, 3, 4}, 0, 3, booleanOut);
    booleanEncoder.flush(booleanOut);

    ByteArrayOutputStream intOut = new ByteArrayOutputStream();
    IntRleEncoder intEncoder = new IntRleEncoder();
    for (boolean value : prefix) {
      intEncoder.encode(value ? 1 : 0, intOut);
    }
    intEncoder.encode(7, intOut);
    intEncoder.encodeBatch(new int[] {2, 3, 4}, 0, 3, intOut);
    intEncoder.flush(intOut);

    assertArrayEquals(intOut.toByteArray(), booleanOut.toByteArray());
  }

  private static byte[] encodeBooleans(boolean[] values) throws IOException {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    IntRleEncoder encoder = new IntRleEncoder();
    encoder.encodeBatch(values, 0, values.length, out);
    encoder.flush(out);
    return out.toByteArray();
  }

  private static byte[] encodeInts(boolean[] values) throws IOException {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    IntRleEncoder encoder = new IntRleEncoder();
    for (boolean value : values) {
      encoder.encode(value ? 1 : 0, out);
    }
    encoder.flush(out);
    return out.toByteArray();
  }
}
