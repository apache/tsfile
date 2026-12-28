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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

public class BinarySliceTest {

  @Test
  public void testViewOperations() {
    byte[] source = "abcdef".getBytes(StandardCharsets.UTF_8);
    Binary slice = Binary.slice(source, 1, 3);
    Binary normal = new Binary("bcd".getBytes(StandardCharsets.UTF_8));

    assertEquals(3, slice.getLength());
    assertArrayEquals("bcd".getBytes(StandardCharsets.UTF_8), slice.getValues());
    assertEquals("bcd", slice.getStringValue(StandardCharsets.UTF_8));
    assertEquals("bcd", slice.toString());

    assertEquals(normal, slice);
    assertEquals(slice, normal);
    assertEquals(normal.hashCode(), slice.hashCode());
    assertEquals(0, slice.compareTo(normal));
    assertEquals(0, normal.compareTo(slice));
    assertTrue(slice.compareTo(new Binary("bce".getBytes(StandardCharsets.UTF_8))) < 0);
    assertTrue(slice.compareTo(new Binary("abb".getBytes(StandardCharsets.UTF_8))) > 0);

    assertNotEquals(new Binary("bc".getBytes(StandardCharsets.UTF_8)), slice);
    assertEquals(Arrays.hashCode("bcd".getBytes(StandardCharsets.UTF_8)), slice.hashCode());
  }

  @Test
  public void testFullArraySliceAndSetValues() {
    byte[] source = "xyz".getBytes(StandardCharsets.UTF_8);
    Binary full = Binary.slice(source, 0, source.length);
    assertArrayEquals(source, full.getValues());

    Binary slice = Binary.slice(source, 1, 1);
    assertEquals("y", slice.toString());
    slice.setValues("new".getBytes(StandardCharsets.UTF_8));
    assertEquals("new", slice.toString());
    assertEquals(3, slice.getLength());
  }

  @Test
  public void testSliceUnchecked() {
    byte[] source = "abcdef".getBytes(StandardCharsets.UTF_8);
    Binary slice = Binary.sliceUnchecked(source, 1, 3);
    assertEquals("bcd", slice.toString());
    assertEquals(3, slice.getLength());

    Binary full = Binary.sliceUnchecked(source, 0, source.length);
    assertEquals("abcdef", full.toString());
  }

  @Test
  public void testSerializationUsesVisibleValue() throws Exception {
    byte[] source = "0123456789".getBytes(StandardCharsets.UTF_8);
    Binary slice = Binary.slice(source, 2, 3);
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
      out.writeObject(slice);
    }
    Object restored;
    try (ObjectInputStream in =
        new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
      restored = in.readObject();
    }
    assertNotNull(restored);
    assertEquals(new Binary("234".getBytes(StandardCharsets.UTF_8)), restored);
  }
}
