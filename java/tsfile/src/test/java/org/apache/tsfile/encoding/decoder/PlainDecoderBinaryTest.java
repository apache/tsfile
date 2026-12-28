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

import org.apache.tsfile.encoding.encoder.PlainEncoder;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.utils.Binary;

import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;

public class PlainDecoderBinaryTest {

  private static final Binary[] VALUES = {
    new Binary("alpha".getBytes(StandardCharsets.UTF_8)),
    new Binary("beta".getBytes(StandardCharsets.UTF_8)),
    new Binary("gamma".getBytes(StandardCharsets.UTF_8))
  };

  @Test
  public void testHeapBufferDecodesViewsWithCorrectPositions() throws Exception {
    byte[] bytes = encodeAll();
    ByteBuffer firstBuffer = ByteBuffer.wrap(encode(VALUES[0]));
    new PlainDecoder().readBinary(firstBuffer);
    int firstLength = firstBuffer.position();

    ByteBuffer buffer = ByteBuffer.wrap(bytes);
    PlainDecoder decoder = new PlainDecoder();
    Binary first = decoder.readBinary(buffer);
    assertEquals(VALUES[0], first);
    assertArrayEquals(VALUES[0].getValues(), first.getValues());
    assertEquals(firstLength, buffer.position());

    for (int i = 1; i < VALUES.length; i++) {
      assertEquals(VALUES[i], decoder.readBinary(buffer));
    }
    assertEquals(bytes.length, buffer.position());
  }

  @Test
  public void testHeapSliceWithNonZeroArrayOffset() throws Exception {
    byte[] bytes = encodeAll();
    byte[] padded = new byte[bytes.length + 2];
    System.arraycopy(bytes, 0, padded, 2, bytes.length);
    ByteBuffer slice = ByteBuffer.wrap(padded).position(2).slice();

    PlainDecoder decoder = new PlainDecoder();
    for (Binary expected : VALUES) {
      assertEquals(expected, decoder.readBinary(slice));
    }
    assertEquals(bytes.length, slice.position());
  }

  @Test
  public void testDirectBufferFallsBackToCopy() throws Exception {
    byte[] bytes = encodeAll();
    ByteBuffer buffer = ByteBuffer.allocateDirect(bytes.length);
    buffer.put(bytes).flip();

    PlainDecoder decoder = new PlainDecoder();
    for (Binary expected : VALUES) {
      assertEquals(expected, decoder.readBinary(buffer));
    }
    assertEquals(bytes.length, buffer.position());
  }

  private static byte[] encodeAll() throws Exception {
    PlainEncoder encoder = new PlainEncoder(TSDataType.TEXT, 64);
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    for (Binary value : VALUES) {
      encoder.encode(value, out);
    }
    encoder.flush(out);
    return out.toByteArray();
  }

  private static byte[] encode(Binary value) throws Exception {
    PlainEncoder encoder = new PlainEncoder(TSDataType.TEXT, 64);
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    encoder.encode(value, out);
    encoder.flush(out);
    return out.toByteArray();
  }
}
