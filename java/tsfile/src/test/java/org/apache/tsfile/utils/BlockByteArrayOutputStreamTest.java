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
package org.apache.tsfile.utils;

import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.util.Arrays;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;

public class BlockByteArrayOutputStreamTest {

  @Test
  public void testInitialCapacityIsUsedAsTheFirstBlock() throws Exception {
    BlockByteArrayOutputStream out = new BlockByteArrayOutputStream(1024);
    byte[] data = new byte[100];
    for (int i = 0; i < data.length; i++) {
      data[i] = (byte) i;
    }

    out.write(data);

    assertEquals(1024, out.getBuf().length);
    assertEquals(1024, out.retainedBytes());
    assertEquals(data.length, out.size());
    assertArrayEquals(data, out.toByteArray());

    ByteArrayOutputStream output = new ByteArrayOutputStream();
    out.writeTo(output);
    assertArrayEquals(data, output.toByteArray());

    ByteBuffer buffer = ByteBuffer.allocate(data.length);
    out.copyTo(buffer);
    buffer.flip();
    byte[] copied = new byte[buffer.remaining()];
    buffer.get(copied);
    assertArrayEquals(data, copied);
  }

  @Test
  public void testDefaultBufferReusesItsSmallInheritedBlock() throws Exception {
    BlockByteArrayOutputStream out = new BlockByteArrayOutputStream();
    assertEquals(32, out.getBuf().length);

    out.write(new byte[10]);

    assertEquals(32, out.retainedBytes());
    assertEquals(10, out.size());
  }

  @Test
  public void testWritesAndReadsAcrossVariableSizedBlocks() throws Exception {
    BlockByteArrayOutputStream out = new BlockByteArrayOutputStream(40);
    byte[] data = new byte[5000];
    for (int i = 0; i < data.length; i++) {
      data[i] = (byte) (i * 31);
    }

    out.write(data);
    assertEquals(data.length, out.size());
    assertArrayEquals(data, out.toByteArray());

    ByteArrayOutputStream output = new ByteArrayOutputStream();
    out.writeTo(output);
    assertArrayEquals(data, output.toByteArray());

    out.reset();
    out.write(data, 0, 100);
    assertArrayEquals(Arrays.copyOf(data, 100), out.toByteArray());
  }
}
