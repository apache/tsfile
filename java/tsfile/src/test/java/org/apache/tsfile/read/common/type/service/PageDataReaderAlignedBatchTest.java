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

package org.apache.tsfile.read.common.type.service;

import org.apache.tsfile.encoding.decoder.Decoder;
import org.apache.tsfile.encoding.decoder.IntRleDecoder;
import org.apache.tsfile.encoding.encoder.IntRleEncoder;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.utils.TsPrimitiveType;

import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

public class PageDataReaderAlignedBatchTest {

  @Test
  public void testBatchValuesAreBoundedByTimeBatch() throws IOException {
    IntRleEncoder encoder = new IntRleEncoder();
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    encoder.encode(11, out);
    encoder.encode(22, out);
    encoder.flush(out);

    TsPrimitiveType[] output = readValues(new IntRleDecoder(), ByteBuffer.wrap(out.toByteArray()));
    assertEquals(11, output[0].getValue());
    assertNull(output[1]);
  }

  @Test
  public void testScalarValuesAreBoundedByTimeBatch() {
    Decoder decoder =
        new Decoder(TSEncoding.PLAIN) {
          @Override
          public boolean hasNext(ByteBuffer buffer) {
            return buffer.hasRemaining();
          }

          @Override
          public void reset() {}

          @Override
          public int readInt(ByteBuffer buffer) {
            return buffer.getInt();
          }
        };
    ByteBuffer buffer = ByteBuffer.allocate(Integer.BYTES);
    buffer.putInt(33);
    buffer.flip();
    TsPrimitiveType[] output = readValues(decoder, buffer);
    assertEquals(33, output[0].getValue());
    assertNull(output[1]);
  }

  private static TsPrimitiveType[] readValues(Decoder decoder, ByteBuffer buffer) {
    long[] timestamps = {100L};
    byte[] bitmap = {(byte) 0xC0};
    TsPrimitiveType[] output = new TsPrimitiveType[2];
    IntPageDataReader.INSTANCE.readValues(
        timestamps, bitmap, decoder, buffer, output, time -> false);
    return output;
  }
}
