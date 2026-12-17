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

package org.apache.tsfile.st.reference;

import org.junit.Test;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

public class ByteWriterTest {

  private static byte[] bytes(int... v) {
    byte[] b = new byte[v.length];
    for (int i = 0; i < v.length; i++) {
      b[i] = (byte) v[i];
    }
    return b;
  }

  private static byte[] uvarint(int v) {
    byte[] b = new byte[5];
    int end = ByteWriter.putUvarint(b, 0, v);
    return java.util.Arrays.copyOf(b, end);
  }

  @Test
  public void bigEndian() {
    byte[] b = new byte[8];
    ByteWriter.putInt(b, 0, 0x01020304);
    assertArrayEquals(bytes(1, 2, 3, 4, 0, 0, 0, 0), b);
    ByteWriter.putLong(b, 0, 0x0102030405060708L);
    assertArrayEquals(bytes(1, 2, 3, 4, 5, 6, 7, 8), b);
    ByteWriter.putDouble(b, 0, 1.0);
    assertArrayEquals(bytes(0x3f, 0xf0, 0, 0, 0, 0, 0, 0), b);
    ByteWriter.putFloat(b, 0, 1.0f);
    assertArrayEquals(bytes(0x3f, 0x80, 0, 0), java.util.Arrays.copyOf(b, 4));
  }

  @Test
  public void uvarintMinimal() {
    assertArrayEquals(bytes(0), uvarint(0));
    assertArrayEquals(bytes(0x7f), uvarint(127));
    assertArrayEquals(bytes(0x80, 0x01), uvarint(128));
    assertArrayEquals(bytes(0xff, 0xff, 0x7f), uvarint((1 << 21) - 1));
    assertEquals(3, ByteWriter.uvarintSize((1 << 21) - 1));
  }

  @Test
  public void uvarint3AlwaysThreeBytes() {
    byte[] b = new byte[3];
    assertEquals(3, ByteWriter.putUvarint3(b, 0, 5));
    assertArrayEquals(bytes(0x85, 0x80, 0x00), b);
    ByteWriter.putUvarint3(b, 0, (1 << 21) - 1);
    assertArrayEquals(bytes(0xff, 0xff, 0x7f), b);
    assertThrows(IllegalArgumentException.class, () -> ByteWriter.putUvarint3(b, 0, 1 << 21));
    assertThrows(IllegalArgumentException.class, () -> ByteWriter.putUvarint3(b, 0, -1));
  }

  @Test
  public void uvarint3ReadByStandardDecoder() {
    byte[] b = new byte[3];
    ByteWriter.putUvarint3(b, 0, 1234);
    assertEquals(
        1234,
        org.apache.tsfile.utils.ReadWriteForEncodingUtils.readUnsignedVarInt(
            java.nio.ByteBuffer.wrap(b)));
  }

  @Test
  public void sizeFieldShortestForm() {
    int[] values = {0, 127, 128, 16383, 16384, ByteWriter.UVARINT3_MAX};
    int[] lengths = {1, 1, 2, 2, 3, 3};
    for (int i = 0; i < values.length; i++) {
      byte[] b = new byte[4];
      int end = ByteWriter.putSize(b, 0, values[i]);
      assertEquals("length of " + values[i], lengths[i], end);
      assertEquals(lengths[i], ByteWriter.sizeFieldBytes(values[i]));
      byte[] expected = uvarint(values[i]);
      assertArrayEquals(expected, java.util.Arrays.copyOf(b, end));
    }
  }

  @Test
  public void sizeFieldOutOfRange() {
    byte[] b = new byte[4];
    assertThrows(IllegalArgumentException.class, () -> ByteWriter.putSize(b, 0, -1));
    assertThrows(
        IllegalArgumentException.class,
        () -> ByteWriter.putSize(b, 0, ByteWriter.UVARINT3_MAX + 1));
  }

  @Test
  public void zstr() {
    byte[] b = new byte[70];
    int end = ByteWriter.putZstr(b, 0, "d1");
    assertArrayEquals(bytes(0x04, 'd', '1'), java.util.Arrays.copyOf(b, end));
    end = ByteWriter.putZstr(b, 0, "x".repeat(63));
    assertEquals(64, end);
    assertEquals((byte) 126, b[0]);
    assertThrows(IllegalArgumentException.class, () -> ByteWriter.putZstr(b, 0, "x".repeat(64)));
  }

  @Test
  public void bits() {
    byte[] b = new byte[3];
    ByteWriter.putBits(b, 3, 0b10111, 5);
    ByteWriter.putBits(b, 8, 0xABC, 12);
    assertEquals(0b10111, ByteWriter.getBits(b, 3, 5));
    assertEquals(0xABC, ByteWriter.getBits(b, 8, 12));
    assertArrayEquals(bytes(0b00010111, 0xAB, 0xC0), b);
  }
}
