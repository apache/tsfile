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

import org.apache.tsfile.encoding.decoder.IntRleDecoder;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.write.UnSupportedDataTypeException;

import org.junit.Assert;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Set;
import java.util.stream.Collectors;

public class TSEncodingBuilderTest {

  private static final String ERROR_MSG = "Unsupported dataType: %s doesn't support data type: %s";

  @Test
  public void testTSEncodingBuilder() {
    Set<TSDataType> supportedDataTypes =
        Arrays.stream(TSDataType.values()).collect(Collectors.toSet());
    supportedDataTypes.remove(TSDataType.VECTOR);
    supportedDataTypes.remove(TSDataType.UNKNOWN);
    supportedDataTypes.remove(TSDataType.VARIANT);

    for (TSDataType dataType : supportedDataTypes) {
      for (TSEncoding encoding : TSEncoding.values()) {
        if (TSEncoding.isSupported(dataType, encoding)) {
          try {
            TSEncodingBuilder.getEncodingBuilder(encoding).getEncoder(dataType);
          } catch (UnSupportedDataTypeException e) {
            Assert.fail(e.getMessage());
          }
        } else {
          try {
            TSEncodingBuilder.getEncodingBuilder(encoding).getEncoder(dataType);
            Assert.fail(String.format(ERROR_MSG, encoding, dataType));
          } catch (UnsupportedOperationException e) {
            Assert.assertEquals("Unsupported encoding: " + encoding, e.getMessage());
          } catch (UnSupportedDataTypeException e) {
            Assert.assertEquals(String.format(ERROR_MSG, encoding, dataType), e.getMessage());
          }
        }
      }
    }
  }

  // Size-aware RLE factory calls preserve the selected encoder for integer and float data types.
  @Test
  public void testRleEncoderFactoryWithInitialValueCount() {
    int initialValueCount = 128;
    TSEncodingBuilder rleBuilder = TSEncodingBuilder.getEncodingBuilder(TSEncoding.RLE);

    Assert.assertTrue(
        rleBuilder.getEncoder(TSDataType.INT32, initialValueCount) instanceof IntRleEncoder);
    Assert.assertTrue(
        rleBuilder.getEncoder(TSDataType.INT64, initialValueCount) instanceof LongRleEncoder);
    Assert.assertTrue(
        rleBuilder.getEncoder(TSDataType.FLOAT, initialValueCount) instanceof FloatEncoder);
    Assert.assertTrue(
        rleBuilder.getEncoder(TSDataType.DOUBLE, initialValueCount) instanceof FloatEncoder);
  }

  // The size-aware factory preserves the requested integer codec and remains encodable.
  @Test
  public void testRleFactoryInitialCapacityEncoderCanFlush() throws Exception {
    int initialValueCount = 32;
    Encoder encoder =
        TSEncodingBuilder.getEncodingBuilder(TSEncoding.RLE)
            .getEncoder(TSDataType.INT32, initialValueCount);
    ByteArrayOutputStream output = new ByteArrayOutputStream();

    for (int value = 0; value < initialValueCount; value++) {
      encoder.encode(value, output);
    }
    encoder.flush(output);

    ByteBuffer encodedValues = ByteBuffer.wrap(output.toByteArray());
    IntRleDecoder decoder = new IntRleDecoder();
    for (int value = 0; value < initialValueCount; value++) {
      Assert.assertEquals(value, decoder.readInt(encodedValues));
    }
  }
}
