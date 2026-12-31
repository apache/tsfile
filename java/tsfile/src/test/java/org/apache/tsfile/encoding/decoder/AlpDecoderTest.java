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

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.exception.encoding.TsFileDecodingException;
import org.apache.tsfile.file.metadata.enums.TSEncoding;

import org.junit.Test;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class AlpDecoderTest {

  private static final int PAGE_HEADER_BYTES = 16;
  private static final int BLOCK_HEADER_BYTES = 28;
  private static final int PAYLOAD = PAGE_HEADER_BYTES + BLOCK_HEADER_BYTES;

  // For these two C++ constant blocks, combining the scale factors first changes each
  // decoded value by one ULP.
  @Test
  public void preservesFloatScalingOrder() throws Exception {
    ByteBuffer page = constantPage(0, 7, 10, 42125);
    Decoder decoder = Decoder.getDecoderByType(TSEncoding.ALP, TSDataType.FLOAT);
    assertEquals(
        Float.floatToRawIntBits(42.125f), Float.floatToRawIntBits(decoder.readFloat(page)));
  }

  @Test
  public void preservesDoubleScalingOrder() throws Exception {
    ByteBuffer page = constantPage(1, 15, 16, 35);
    Decoder decoder = Decoder.getDecoderByType(TSEncoding.ALP, TSDataType.DOUBLE);
    assertEquals(
        Double.doubleToRawLongBits(3.5), Double.doubleToRawLongBits(decoder.readDouble(page)));
  }

  @Test
  public void decodesWideDeltasAcrossWordBoundaries() throws Exception {
    Decoder decoder = Decoder.getDecoderByType(TSEncoding.ALP, TSDataType.DOUBLE);
    for (int width = 58; width <= Long.SIZE; width++) {
      // Eight values exercise every possible byte alignment for odd bit widths.
      // Their packed bytes plus the 16-byte guard round up to 96 bytes.
      long base = -(1L << (width - 1));
      ByteBuffer page = doubleBlock(width, base, 0, 96);
      // The first delta is zero. The others cancel the base and leave only i.
      // Pack one bit at a time independently of the decoder's word loads.
      for (int i = 1; i < 8; i++) {
        long delta = i - base;
        for (int bit = 0; bit < width; bit++) {
          if (((delta >>> bit) & 1) != 0) {
            int pos = i * width + bit;
            int offset = PAYLOAD + pos / 8;
            page.put(offset, (byte) (page.get(offset) | (1 << (pos % 8))));
          }
        }
      }

      decoder.reset();
      page.order(ByteOrder.BIG_ENDIAN);
      assertEquals((double) base, decoder.readDouble(page), 0.0);
      for (int i = 1; i < 8; i++) {
        assertTrue(decoder.hasNext(page));
        assertEquals("width " + width + ", index " + i, i, decoder.readDouble(page), 0.0);
      }
      assertFalse(decoder.hasNext(page));
      assertFalse(page.hasRemaining());
      assertEquals(ByteOrder.BIG_ENDIAN, page.order());
    }
  }

  @Test
  public void resetDiscardsPartiallyReadBlockAndExceptionCursor() throws Exception {
    Decoder decoder = Decoder.getDecoderByType(TSEncoding.ALP, TSDataType.DOUBLE);
    ByteBuffer first = blockWithException();
    assertEquals(-7.5, decoder.readDouble(first), 0.0);
    decoder.reset();
    ByteBuffer next = blockWithException();
    assertEquals(-7.5, decoder.readDouble(next), 0.0);
    for (int i = 1; i < 8; i++) {
      assertEquals(42.0, decoder.readDouble(next), 0.0);
    }
    assertFalse(decoder.hasNext(next));
    assertThrows(TsFileDecodingException.class, () -> decoder.readDouble(next));
  }

  @Test
  public void rejectsInvalidHeadersAndExceptionCounts() {
    assertMalformed(blockWithException().putInt(4, 9)); // Page and block value counts differ.
    assertMalformed(blockWithException().putInt(8, 2)); // Missing second block.
    assertMalformed(blockWithException().put(PAGE_HEADER_BYTES + 1, (byte) 1)); // factor > exponent
    assertMalformed(blockWithException().put(PAGE_HEADER_BYTES + 2, (byte) 19)); // exponent > 18
    assertMalformed(blockWithException().put(PAYLOAD, (byte) 3)); // Two marks for one exception.
    assertMalformed(doubleBlock(63, 0, 0, 64)); // Missing guard space.
  }

  @Test
  public void rejectsTruncatedHeadersAndPayloads() {
    assertMalformed(blockWithException().limit(PAGE_HEADER_BYTES - 1));
    assertMalformed(blockWithException().limit(PAYLOAD - 1));
    assertMalformed(blockWithException().limit(PAYLOAD + Double.BYTES));
    assertMalformed(doubleBlock(63, 0, 0, 96).limit(PAYLOAD + 95));
  }

  private static void assertMalformed(ByteBuffer page) {
    AlpDecoder decoder = new AlpDecoder(TSDataType.DOUBLE);
    assertThrows(TsFileDecodingException.class, () -> decoder.readDouble(page));
  }

  // One block of 1024 equal values, with zero bit width and no exceptions.
  private static ByteBuffer constantPage(int type, int factor, int exponent, long base) {
    ByteBuffer page = ByteBuffer.allocate(PAYLOAD).order(ByteOrder.LITTLE_ENDIAN);
    page.put((byte) 1).put((byte) type).putShort((short) 0).putInt(1024).putInt(1).putInt(0);
    page.put((byte) 0).put((byte) factor).put((byte) exponent).put((byte) 0);
    page.putInt(1024).putInt(0).putInt(0).putLong(base).putInt(0);
    return page.flip();
  }

  private static ByteBuffer blockWithException() {
    return doubleBlock(0, 42, 1, 0).put(PAYLOAD, (byte) 1).putDouble(PAYLOAD + 1, -7.5);
  }

  // ALP v1 DOUBLE page with one block of eight values and no decimal scaling.
  private static ByteBuffer doubleBlock(int width, long base, int exceptions, int bodyBytes) {
    int exceptionBytes = exceptions == 0 ? 0 : 1 + exceptions * Double.BYTES;
    ByteBuffer page =
        ByteBuffer.allocate(PAYLOAD + exceptionBytes + bodyBytes).order(ByteOrder.LITTLE_ENDIAN);
    page.put((byte) 1).put((byte) 1).putShort((short) 0).putInt(8).putInt(1).putInt(0);
    page.put((byte) 0).put((byte) 0).put((byte) 0).put((byte) (exceptions == 0 ? 0 : 1));
    page.putInt(8).putInt(exceptions).putInt(bodyBytes).putLong(base).put((byte) width);
    return page.rewind();
  }
}
