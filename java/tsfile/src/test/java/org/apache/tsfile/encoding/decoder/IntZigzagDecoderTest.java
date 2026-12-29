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

import org.apache.tsfile.encoding.encoder.Encoder;
import org.apache.tsfile.encoding.encoder.IntZigzagEncoder;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

public class IntZigzagDecoderTest {

  private static final Logger logger = LoggerFactory.getLogger(IntZigzagDecoderTest.class);

  private List<Integer> intList;
  private List<Boolean> booleanList;
  private Random rand = new Random();

  private List<Integer> randomIntList;

  @Before
  public void setUp() {
    intList = new ArrayList<>();
    randomIntList = new ArrayList<>();
    int int_num = 100000;
    for (int i = 0; i < int_num; i++) {
      intList.add(i);
      intList.add(-i);
    }
    for (int i = 0; i < int_num; i++) {
      randomIntList.add(rand.nextInt(int_num));
    }
  }

  @After
  public void tearDown() {
    randomIntList.clear();
    intList.clear();
  }

  @Test
  public void testTruncatedPackageThrowsBufferUnderflow() throws Exception {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    Encoder encoder = new IntZigzagEncoder();
    encoder.encode(1, out);
    encoder.encode(2, out);
    encoder.flush(out);
    byte[] bytes = out.toByteArray();
    ByteBuffer buffer = ByteBuffer.wrap(bytes, 0, bytes.length - 1);
    assertThrows(BufferUnderflowException.class, () -> new IntZigzagDecoder().readInt(buffer));
  }

  @Test
  public void testZigzagReadInt() throws Exception {
    for (int i = 1; i < 10; i++) {
      testInt(intList, false, i);
      testInt(randomIntList, false, i);
    }
  }

  @Test
  public void testBufferPositionAdvancesPastFlushedPackage() throws Exception {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    Encoder encoder = new IntZigzagEncoder();
    encoder.encode(1, out);
    encoder.encode(2, out);
    encoder.encode(3, out);
    encoder.flush(out);
    int firstPackageLength = out.size();
    encoder.encode(9, out);
    encoder.flush(out);
    byte[] bytes = out.toByteArray();

    ByteBuffer buffer = ByteBuffer.wrap(bytes);
    Decoder decoder = new IntZigzagDecoder();
    assertEquals(1, decoder.readInt(buffer));
    assertEquals(firstPackageLength, buffer.position());
    decoder.reset();
    assertEquals(9, decoder.readInt(buffer));
    assertEquals(bytes.length, buffer.position());
  }

  private void testInt(List<Integer> list, boolean isDebug, int repeatCount) throws Exception {
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    Encoder encoder = new IntZigzagEncoder();
    for (int i = 0; i < repeatCount; i++) {
      for (int value : list) {
        encoder.encode(value, baos);
      }
      encoder.flush(baos);
    }

    ByteBuffer bais = ByteBuffer.wrap(baos.toByteArray());
    Decoder decoder = new IntZigzagDecoder();
    for (int i = 0; i < repeatCount; i++) {
      for (int value : list) {
        int value_ = decoder.readInt(bais);
        if (isDebug) {
          logger.debug("{} // {}", value_, value);
        }
        assertEquals(value, value_);
      }
    }
  }
}
