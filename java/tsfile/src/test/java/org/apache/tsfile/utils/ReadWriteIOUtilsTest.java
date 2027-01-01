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

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.i18n.Messages;
import org.apache.tsfile.read.reader.TsFileInput;

import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.io.BufferedInputStream;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.Assert.fail;

public class ReadWriteIOUtilsTest {

  protected static final int DEFAULT_BUFFER_SIZE = 4096;

  // Binary serialization through OutputStream and DataOutputStream must use the same format for
  // both null and non-null values.
  @Test
  public void testDataOutputStreamWritesMatchOutputStreamFormat() throws IOException {
    ByteArrayOutputStream reference = new ByteArrayOutputStream();
    ByteArrayOutputStream actual = new ByteArrayOutputStream();
    try (DataOutputStream stream = new DataOutputStream(actual)) {
      for (byte value : new byte[] {Byte.MIN_VALUE, -1, 0, Byte.MAX_VALUE}) {
        ReadWriteIOUtils.write(value, reference);
        Assert.assertEquals(Byte.BYTES, ReadWriteIOUtils.write(value, stream));
      }
      for (short value : new short[] {Short.MIN_VALUE, -1, 0, Short.MAX_VALUE}) {
        ReadWriteIOUtils.write(value, reference);
        Assert.assertEquals(Short.BYTES, ReadWriteIOUtils.write(value, stream));
      }
      for (int value : new int[] {Integer.MIN_VALUE, -1, 0, Integer.MAX_VALUE}) {
        ReadWriteIOUtils.write(value, reference);
        Assert.assertEquals(Integer.BYTES, ReadWriteIOUtils.write(value, stream));
      }
      for (long value : new long[] {Long.MIN_VALUE, -1, 0, Long.MAX_VALUE}) {
        ReadWriteIOUtils.write(value, reference);
        Assert.assertEquals(Long.BYTES, ReadWriteIOUtils.write(value, stream));
      }
      for (float value :
          new float[] {
            -0.0f,
            0.0f,
            Float.MIN_VALUE,
            Float.MAX_VALUE,
            Float.NEGATIVE_INFINITY,
            Float.POSITIVE_INFINITY,
            Float.intBitsToFloat(0x7fa12345)
          }) {
        ReadWriteIOUtils.write(value, reference);
        Assert.assertEquals(Float.BYTES, ReadWriteIOUtils.write(value, stream));
      }
      for (double value :
          new double[] {
            -0.0,
            0.0,
            Double.MIN_VALUE,
            Double.MAX_VALUE,
            Double.NEGATIVE_INFINITY,
            Double.POSITIVE_INFINITY,
            Double.longBitsToDouble(0x7ff123456789abcdL)
          }) {
        ReadWriteIOUtils.write(value, reference);
        Assert.assertEquals(Double.BYTES, ReadWriteIOUtils.write(value, stream));
      }
      for (Binary value :
          new Binary[] {null, Binary.EMPTY_VALUE, new Binary(new byte[] {0, -1, 1, 0})}) {
        ReadWriteIOUtils.write(value, reference);
        Assert.assertEquals(
            ReadWriteIOUtils.sizeToWrite(value), ReadWriteIOUtils.write(value, stream));
      }
      Assert.assertEquals(reference.size(), stream.size());
    }
    Assert.assertArrayEquals(reference.toByteArray(), actual.toByteArray());
  }

  // Standard DataOutputStream writes must stay byte-for-byte compatible for null and non-null
  // Binary values.
  @Test
  public void testOutputStreamOverloadsUseDataOutputStreamFastPath() throws IOException {
    ByteArrayOutputStream reference = new ByteArrayOutputStream();
    writeOutputStreamValues(reference);

    ByteArrayOutputStream actual = new ByteArrayOutputStream();
    OutputStream outputStream = new DataOutputStream(actual);
    writeOutputStreamValues(outputStream);

    Assert.assertArrayEquals(reference.toByteArray(), actual.toByteArray());
  }

  // A DataOutputStream subclass must retain its byte-array write behavior for the null marker.
  @Test
  public void testOutputStreamOverloadsPreserveDataOutputStreamSubclassBehavior()
      throws IOException {
    ByteArrayOutputStream reference = new ByteArrayOutputStream();
    writeOutputStreamValues(reference);

    ByteArrayOutputStream actual = new ByteArrayOutputStream();
    CountingDataOutputStream dataOutputStream = new CountingDataOutputStream(actual);
    writeOutputStreamValues(dataOutputStream);

    Assert.assertEquals(10, dataOutputStream.byteArrayWriteCount);
    Assert.assertArrayEquals(reference.toByteArray(), actual.toByteArray());
  }

  private static void writeOutputStreamValues(OutputStream outputStream) throws IOException {
    ReadWriteIOUtils.write((short) 0x1234, outputStream);
    ReadWriteIOUtils.write(0x12345678, outputStream);
    ReadWriteIOUtils.write(0x123456789ABCDEFL, outputStream);
    ReadWriteIOUtils.write(Float.intBitsToFloat(0x7fa12345), outputStream);
    ReadWriteIOUtils.write(Double.longBitsToDouble(0x7ff123456789abcdL), outputStream);
    ReadWriteIOUtils.write(new Binary(new byte[] {0, -1, 1, 0}), outputStream);
    ReadWriteIOUtils.write((Binary) null, outputStream);
    ReadWriteIOUtils.write(String.valueOf(42), outputStream);
  }

  private static final class CountingDataOutputStream extends DataOutputStream {
    private int byteArrayWriteCount;

    private CountingDataOutputStream(OutputStream outputStream) {
      super(outputStream);
    }

    @Override
    public void write(byte[] bytes) throws IOException {
      byteArrayWriteCount++;
      super.write(bytes);
    }
  }

  @Test
  public void testReadLongFromFragmentedStream() throws IOException {
    long expected = 0x8123456789ABCDEFL;
    byte[] encoded = ByteBuffer.allocate(Long.BYTES).putLong(expected).array();
    InputStream input =
        new ByteArrayInputStream(encoded) {
          private boolean zeroRead = true;

          @Override
          public synchronized int read(byte[] bytes, int offset, int length) {
            if (zeroRead) {
              zeroRead = false;
              return 0;
            }
            return super.read(bytes, offset, Math.min(length, 2));
          }
        };
    Assert.assertEquals(expected, ReadWriteIOUtils.readLong(input));
    Assert.assertEquals(-1, input.read());
  }

  @Test
  public void testReadLongRejectsEveryTruncatedLength() {
    for (int length = 0; length < Long.BYTES; length++) {
      InputStream input = new ByteArrayInputStream(new byte[length]);
      Assert.assertThrows(EOFException.class, () -> ReadWriteIOUtils.readLong(input));
    }
  }

  @Test
  public void testFixedWidthReadersFromFragmentedStream() throws IOException {
    byte[] shortBytes = ByteBuffer.allocate(Short.BYTES).putShort((short) 0x1234).array();
    Assert.assertEquals(
        (short) 0x1234, ReadWriteIOUtils.readShort(new FragmentedInputStream(shortBytes, 2)));

    byte[] intBytes = ByteBuffer.allocate(Integer.BYTES).putInt(0x12345678).array();
    Assert.assertEquals(
        0x12345678, ReadWriteIOUtils.readInt(new FragmentedInputStream(intBytes, 3)));

    byte[] floatBytes = ByteBuffer.allocate(Float.BYTES).putFloat(1.25F).array();
    Assert.assertEquals(
        1.25F, ReadWriteIOUtils.readFloat(new FragmentedInputStream(floatBytes, 3)), 0.0F);

    byte[] doubleBytes = ByteBuffer.allocate(Double.BYTES).putDouble(1.25D).array();
    Assert.assertEquals(
        1.25D, ReadWriteIOUtils.readDouble(new FragmentedInputStream(doubleBytes, 3)), 0.0D);
  }

  @Test
  public void testFixedWidthReadersFromDataInputStream() throws IOException {
    ByteBuffer encoded =
        ByteBuffer.allocate(Short.BYTES + Integer.BYTES + Long.BYTES + Float.BYTES + Double.BYTES);
    encoded.putShort((short) 0x1234);
    encoded.putInt(0x12345678);
    encoded.putLong(0x123456789ABCDEFL);
    encoded.putFloat(1.25F);
    encoded.putDouble(-2.5D);
    BulkReadTrackingInputStream underlying = new BulkReadTrackingInputStream(encoded.array());
    InputStream input = new DataInputStream(underlying);

    Assert.assertEquals((short) 0x1234, ReadWriteIOUtils.readShort(input));
    Assert.assertEquals(0x12345678, ReadWriteIOUtils.readInt(input));
    Assert.assertEquals(0x123456789ABCDEFL, ReadWriteIOUtils.readLong(input));
    Assert.assertEquals(1.25F, ReadWriteIOUtils.readFloat(input), 0.0F);
    Assert.assertEquals(-2.5D, ReadWriteIOUtils.readDouble(input), 0.0D);
    Assert.assertTrue(underlying.bulkReadCount > 0);
    Assert.assertEquals(0, underlying.singleByteReadCount);
    Assert.assertEquals(-1, input.read());
  }

  @Test
  public void testFixedWidthDataInputStreamReaderHandlesShortAndZeroReads() throws IOException {
    int expectedInt = 0x12345678;
    InputStream intInput =
        new DataInputStream(
            new FragmentedInputStream(
                ByteBuffer.allocate(Integer.BYTES).putInt(expectedInt).array(), 2));
    Assert.assertEquals(expectedInt, ReadWriteIOUtils.readInt(intInput));
    Assert.assertEquals(-1, intInput.read());

    long expectedLong = 0x123456789ABCDEFL;
    InputStream longInput =
        new DataInputStream(
            new FragmentedInputStream(
                ByteBuffer.allocate(Long.BYTES).putLong(expectedLong).array(), 3));
    Assert.assertEquals(expectedLong, BytesUtils.readLong(longInput));
    Assert.assertEquals(-1, longInput.read());
  }

  @Test
  public void testFixedWidthDataInputStreamReaderSupportsReentrancy() throws IOException {
    long expected = 0x123456789ABCDEFL;
    ReentrantInputStream underlying =
        new ReentrantInputStream(ByteBuffer.allocate(Long.BYTES).putLong(expected).array());

    Assert.assertEquals(expected, ReadWriteIOUtils.readLong(new DataInputStream(underlying)));
    Assert.assertEquals(0x76543210, underlying.nestedInt);
  }

  @Test
  public void testDataInputStreamTruncationMatchesInputStreamBehavior() {
    assertDataInputStreamTruncationMatches(input -> ReadWriteIOUtils.readShort(input), Short.BYTES);
    assertDataInputStreamTruncationMatches(input -> ReadWriteIOUtils.readInt(input), Integer.BYTES);
    assertDataInputStreamTruncationMatches(input -> ReadWriteIOUtils.readFloat(input), Float.BYTES);
    assertDataInputStreamTruncationMatches(
        input -> ReadWriteIOUtils.readDouble(input), Double.BYTES);
    assertDataInputStreamTruncationMatches(input -> ReadWriteIOUtils.readLong(input), Long.BYTES);
  }

  @Test
  public void testDataInputStreamSubclassSingleByteReadsArePreserved() throws IOException {
    int expected = 0x12345678;
    SingleByteReadTrackingDataInputStream input =
        new SingleByteReadTrackingDataInputStream(
            new FragmentedInputStream(
                ByteBuffer.allocate(Integer.BYTES).putInt(expected).array(), Integer.BYTES));

    Assert.assertEquals(expected, ReadWriteIOUtils.readInt(input));
    Assert.assertTrue(input.singleByteReadCount > 0);
    Assert.assertEquals(-1, input.read());
  }

  @Test
  public void testFloatingPointReadersPreserveBigEndianDecoding() {
    for (ByteOrder order : new ByteOrder[] {ByteOrder.BIG_ENDIAN, ByteOrder.LITTLE_ENDIAN}) {
      byte[] floatBytes = ByteBuffer.allocate(Float.BYTES).order(order).putFloat(-123.5F).array();
      ByteBuffer floatBuffer = ByteBuffer.wrap(floatBytes).order(order);
      Assert.assertEquals(
          BytesUtils.bytesToFloat(floatBytes), ReadWriteIOUtils.readFloat(floatBuffer), 0.0F);

      byte[] doubleBytes =
          ByteBuffer.allocate(Double.BYTES).order(order).putDouble(9876.125D).array();
      ByteBuffer doubleBuffer = ByteBuffer.wrap(doubleBytes).order(order);
      Assert.assertEquals(
          BytesUtils.bytesToDouble(doubleBytes), ReadWriteIOUtils.readDouble(doubleBuffer), 0.0D);
    }
  }

  @Test
  public void testFloatingPointReadersPreserveNaNBitsAndBufferPosition() {
    int floatNaNBits = 0x7fc12345;
    byte[] floatBytes = ByteBuffer.allocate(Float.BYTES).putInt(floatNaNBits).array();
    ByteBuffer floatBuffer = ByteBuffer.wrap(floatBytes);
    Assert.assertEquals(
        floatNaNBits, Float.floatToRawIntBits(ReadWriteIOUtils.readFloat(floatBuffer)));
    Assert.assertEquals(Float.BYTES, floatBuffer.position());

    long doubleNaNBits = 0x7ff8123456789abcL;
    byte[] doubleBytes = ByteBuffer.allocate(Double.BYTES).putLong(doubleNaNBits).array();
    ByteBuffer doubleBuffer = ByteBuffer.wrap(doubleBytes);
    Assert.assertEquals(
        doubleNaNBits, Double.doubleToRawLongBits(ReadWriteIOUtils.readDouble(doubleBuffer)));
    Assert.assertEquals(Double.BYTES, doubleBuffer.position());

    ByteBuffer truncatedFloat = ByteBuffer.allocate(Float.BYTES);
    truncatedFloat.position(1);
    Assert.assertThrows(
        BufferUnderflowException.class, () -> ReadWriteIOUtils.readFloat(truncatedFloat));
    Assert.assertEquals(1, truncatedFloat.position());

    ByteBuffer truncatedDouble = ByteBuffer.allocate(Double.BYTES);
    truncatedDouble.position(1);
    Assert.assertThrows(
        BufferUnderflowException.class, () -> ReadWriteIOUtils.readDouble(truncatedDouble));
    Assert.assertEquals(1, truncatedDouble.position());
  }

  @Test
  public void testStringReadersFromFragmentedStream() throws IOException {
    String expected = "fragmented-中文-value";

    ByteArrayOutputStream fixedLengthBytes = new ByteArrayOutputStream();
    ReadWriteIOUtils.write(expected, fixedLengthBytes);
    Assert.assertEquals(
        expected,
        ReadWriteIOUtils.readString(new FragmentedInputStream(fixedLengthBytes.toByteArray(), 2)));

    ByteArrayOutputStream varIntBytes = new ByteArrayOutputStream();
    ReadWriteIOUtils.writeVar(expected, varIntBytes);
    Assert.assertEquals(
        expected,
        ReadWriteIOUtils.readVarIntString(new FragmentedInputStream(varIntBytes.toByteArray(), 2)));
  }

  @Test
  public void testReadBytesFromFragmentedStream() throws IOException {
    byte[] expected = new byte[] {1, 2, 3, 4};
    Assert.assertArrayEquals(
        expected, ReadWriteIOUtils.readBytes(new FragmentedInputStream(expected, 2), 4));
  }

  @Test
  public void testReadBytesRejectsTruncatedStream() throws IOException {
    for (int actual = 0; actual < 4; actual++) {
      byte[] truncated = new byte[actual];
      String expectedMessage = Messages.format("error.utils.rwio_short_read", 4, actual);

      EOFException directError =
          Assert.assertThrows(
              EOFException.class,
              () -> ReadWriteIOUtils.readBytes(new ByteArrayInputStream(truncated), 4));
      Assert.assertEquals(expectedMessage, directError.getMessage());

      EOFException fragmentedError =
          Assert.assertThrows(
              EOFException.class,
              () -> ReadWriteIOUtils.readBytes(new FragmentedInputStream(truncated, 1), 4));
      Assert.assertEquals(expectedMessage, fragmentedError.getMessage());
    }

    Assert.assertArrayEquals(
        new byte[0], ReadWriteIOUtils.readBytes(new ByteArrayInputStream(new byte[0]), 0));
    Assert.assertThrows(
        NegativeArraySizeException.class,
        () -> ReadWriteIOUtils.readBytes(new ByteArrayInputStream(new byte[0]), -1));
  }

  @Test
  public void testReadBinaryAndSelfDescribedBytesFromStream() throws IOException {
    byte[] payload = new byte[] {65, 66, 67, 68};
    ByteArrayOutputStream encoded = new ByteArrayOutputStream();
    ReadWriteIOUtils.write(Binary.EMPTY_VALUE, encoded);
    ReadWriteIOUtils.write(new Binary(payload), encoded);
    byte[] encodedBytes = encoded.toByteArray();

    InputStream binaryInput = new FragmentedInputStream(encodedBytes, 1);
    Assert.assertArrayEquals(new byte[0], ReadWriteIOUtils.readBinary(binaryInput).getValues());
    Assert.assertArrayEquals(payload, ReadWriteIOUtils.readBinary(binaryInput).getValues());
    Assert.assertEquals(-1, binaryInput.read());

    InputStream selfDescribedInput = new FragmentedInputStream(encodedBytes, 1);
    Assert.assertArrayEquals(
        new byte[0], ReadWriteIOUtils.readBytesWithSelfDescriptionLength(selfDescribedInput));
    Assert.assertArrayEquals(
        payload, ReadWriteIOUtils.readBytesWithSelfDescriptionLength(selfDescribedInput));
    Assert.assertEquals(-1, selfDescribedInput.read());

    ByteArrayOutputStream single = new ByteArrayOutputStream();
    ReadWriteIOUtils.write(new Binary(payload), single);
    byte[] singleBytes = single.toByteArray();

    for (int actual = 0; actual < payload.length; actual++) {
      byte[] truncated = Arrays.copyOf(singleBytes, Integer.BYTES + actual);
      String expectedMessage =
          Messages.format("error.utils.rwio_short_read", payload.length, actual);

      EOFException binaryError =
          Assert.assertThrows(
              EOFException.class,
              () -> ReadWriteIOUtils.readBinary(new FragmentedInputStream(truncated, 1)));
      Assert.assertEquals(expectedMessage, binaryError.getMessage());

      EOFException selfDescribedError =
          Assert.assertThrows(
              EOFException.class,
              () ->
                  ReadWriteIOUtils.readBytesWithSelfDescriptionLength(
                      new FragmentedInputStream(truncated, 1)));
      Assert.assertEquals(expectedMessage, selfDescribedError.getMessage());
    }

    for (int prefixLen = 0; prefixLen < Integer.BYTES; prefixLen++) {
      byte[] truncatedPrefix = Arrays.copyOf(singleBytes, prefixLen);
      Assert.assertThrows(
          IOException.class,
          () -> ReadWriteIOUtils.readBinary(new ByteArrayInputStream(truncatedPrefix)));
      Assert.assertThrows(
          IOException.class,
          () ->
              ReadWriteIOUtils.readBytesWithSelfDescriptionLength(
                  new ByteArrayInputStream(truncatedPrefix)));
    }

    byte[] nullLength = ByteBuffer.allocate(Integer.BYTES).putInt(-1).array();
    Assert.assertNull(ReadWriteIOUtils.readBinary(new FragmentedInputStream(nullLength, 1)));
    Assert.assertThrows(
        NegativeArraySizeException.class,
        () ->
            ReadWriteIOUtils.readBytesWithSelfDescriptionLength(
                new ByteArrayInputStream(nullLength)));

    byte[] invalidNegativeLength = ByteBuffer.allocate(Integer.BYTES).putInt(-2).array();
    Assert.assertThrows(
        NegativeArraySizeException.class,
        () -> ReadWriteIOUtils.readBinary(new ByteArrayInputStream(invalidNegativeLength)));
    Assert.assertThrows(
        NegativeArraySizeException.class,
        () ->
            ReadWriteIOUtils.readBytesWithSelfDescriptionLength(
                new ByteArrayInputStream(invalidNegativeLength)));
  }

  @Test
  public void testReadAsPossibleDoesNotPerformExtraRead() throws IOException {
    TsFileInput input = Mockito.mock(TsFileInput.class);
    ByteBuffer buffer = ByteBuffer.allocate(Integer.BYTES);
    Mockito.when(input.read(buffer, 0L))
        .thenAnswer(
            invocation -> {
              buffer.put(new byte[] {1, 2, 3, 4});
              return Integer.BYTES;
            });

    Assert.assertEquals(Integer.BYTES, ReadWriteIOUtils.readAsPossible(input, 0L, buffer));
    Mockito.verify(input, Mockito.times(1)).read(buffer, 0L);
  }

  @Test
  public void testReadAsPossibleRetriesZeroAtPosition() throws IOException {
    TsFileInput input = Mockito.mock(TsFileInput.class);
    ByteBuffer buffer = ByteBuffer.allocate(Integer.BYTES);
    Mockito.when(input.read(buffer, 7L))
        .thenReturn(0)
        .thenAnswer(
            invocation -> {
              buffer.put(new byte[] {1, 2, 3, 4});
              return Integer.BYTES;
            });

    Assert.assertEquals(Integer.BYTES, ReadWriteIOUtils.readAsPossible(input, 7L, buffer));
    Mockito.verify(input, Mockito.times(2)).read(buffer, 7L);
  }

  @Test
  public void testReadAsPossibleRetriesZeroAtCurrentPosition() throws IOException {
    TsFileInput input = Mockito.mock(TsFileInput.class);
    ByteBuffer buffer = ByteBuffer.allocate(Integer.BYTES);
    Mockito.when(input.read(buffer))
        .thenReturn(0)
        .thenAnswer(
            invocation -> {
              buffer.put(new byte[] {1, 2, 3, 4});
              return Integer.BYTES;
            });

    Assert.assertEquals(Integer.BYTES, ReadWriteIOUtils.readAsPossible(input, buffer));
    Mockito.verify(input, Mockito.times(2)).read(buffer);
  }

  @Test
  public void testReadAsPossibleRetriesZeroForLimitedRead() throws IOException {
    TsFileInput input = Mockito.mock(TsFileInput.class);
    ByteBuffer buffer = ByteBuffer.allocate(2 * Integer.BYTES);
    Mockito.when(input.read(buffer, 11L))
        .thenReturn(0)
        .thenAnswer(
            invocation -> {
              buffer.put(new byte[] {1, 2, 3, 4});
              return Integer.BYTES;
            });

    Assert.assertEquals(Integer.BYTES, ReadWriteIOUtils.readAsPossible(input, buffer, 11L, 4));
    Assert.assertEquals(2 * Integer.BYTES, buffer.limit());
    Mockito.verify(input, Mockito.times(2)).read(buffer, 11L);
  }

  @Test
  public void testFixedWidthReadersRejectEveryTruncatedLength() {
    for (int length = 0; length < Integer.BYTES; length++) {
      final byte[] truncated = new byte[length];
      Assert.assertThrows(
          IOException.class, () -> ReadWriteIOUtils.readInt(new ByteArrayInputStream(truncated)));
    }
    for (int length = 0; length < Short.BYTES; length++) {
      final byte[] truncated = new byte[length];
      Assert.assertThrows(
          IOException.class, () -> ReadWriteIOUtils.readShort(new ByteArrayInputStream(truncated)));
    }
    for (int length = 0; length < Float.BYTES; length++) {
      final byte[] truncated = new byte[length];
      Assert.assertThrows(
          IOException.class, () -> ReadWriteIOUtils.readFloat(new ByteArrayInputStream(truncated)));
    }
    for (int length = 0; length < Double.BYTES; length++) {
      final byte[] truncated = new byte[length];
      Assert.assertThrows(
          IOException.class,
          () -> ReadWriteIOUtils.readDouble(new ByteArrayInputStream(truncated)));
    }
  }

  @Test
  public void testSingleByteReadersRejectEof() {
    InputStream input = new ByteArrayInputStream(new byte[0]);
    Assert.assertThrows(EOFException.class, () -> ReadWriteIOUtils.readByte(input));
    Assert.assertThrows(EOFException.class, () -> ReadWriteIOUtils.readBool(input));
    Assert.assertThrows(EOFException.class, () -> ReadWriteIOUtils.readBoolean(input));
  }

  private static void assertDataInputStreamTruncationMatches(
      InputStreamReadOperation readOperation, int width) {
    for (int length = 0; length < width; length++) {
      byte[] truncated = new byte[length];
      IOException expected =
          Assert.assertThrows(
              IOException.class, () -> readOperation.read(new ByteArrayInputStream(truncated)));
      IOException actual =
          Assert.assertThrows(
              IOException.class,
              () -> readOperation.read(new DataInputStream(new ByteArrayInputStream(truncated))));
      Assert.assertEquals(expected.getClass(), actual.getClass());
      Assert.assertEquals(expected.getMessage(), actual.getMessage());
    }
  }

  private interface InputStreamReadOperation {
    Object read(InputStream inputStream) throws IOException;
  }

  private static final class SingleByteReadTrackingDataInputStream extends DataInputStream {
    private int singleByteReadCount;

    private SingleByteReadTrackingDataInputStream(InputStream inputStream) {
      super(inputStream);
    }

    @Override
    public int read() throws IOException {
      singleByteReadCount++;
      return super.read();
    }
  }

  private static final class FragmentedInputStream extends ByteArrayInputStream {
    private final int maxReadLength;
    private boolean returnZeroOnce = true;

    private FragmentedInputStream(byte[] bytes, int maxReadLength) {
      super(bytes);
      this.maxReadLength = maxReadLength;
    }

    @Override
    public synchronized int read(byte[] bytes, int offset, int length) {
      if (returnZeroOnce) {
        returnZeroOnce = false;
        return 0;
      }
      return super.read(bytes, offset, Math.min(length, maxReadLength));
    }
  }

  private static final class BulkReadTrackingInputStream extends ByteArrayInputStream {
    private int bulkReadCount;
    private int singleByteReadCount;

    private BulkReadTrackingInputStream(byte[] bytes) {
      super(bytes);
    }

    @Override
    public synchronized int read(byte[] bytes, int offset, int length) {
      bulkReadCount++;
      return super.read(bytes, offset, length);
    }

    @Override
    public synchronized int read() {
      singleByteReadCount++;
      return super.read();
    }
  }

  private static final class ReentrantInputStream extends ByteArrayInputStream {
    private int nestedInt;
    private boolean reentered;

    private ReentrantInputStream(byte[] bytes) {
      super(bytes);
    }

    @Override
    public synchronized int read(byte[] bytes, int offset, int length) {
      if (!reentered) {
        reentered = true;
        byte[] nestedBytes = ByteBuffer.allocate(Integer.BYTES).putInt(0x76543210).array();
        try {
          nestedInt =
              ReadWriteIOUtils.readInt(new DataInputStream(new ByteArrayInputStream(nestedBytes)));
        } catch (IOException e) {
          throw new AssertionError(e);
        }
      }
      return super.read(bytes, offset, length);
    }
  }

  @Test
  public void testReadStringRejectsOversizedLength() {
    for (int length : new int[] {2, Integer.MAX_VALUE}) {
      ByteBuffer buffer = ByteBuffer.allocate(5).putInt(length).put((byte) 'a');
      buffer.flip();
      Assert.assertThrows(
          BufferUnderflowException.class, () -> ReadWriteIOUtils.readString(buffer));
    }
  }

  @Test
  public void testReadBinaryRejectsOversizedLength() {
    for (int length : new int[] {2, Integer.MAX_VALUE}) {
      ByteBuffer buffer = ByteBuffer.allocate(5).putInt(length).put((byte) 1);
      buffer.flip();
      Assert.assertThrows(
          BufferUnderflowException.class, () -> ReadWriteIOUtils.readBinary(buffer));
    }
  }

  @Test
  public void testLengthPrefixedValuesRejectTruncatedLength() {
    for (int size = 0; size < Integer.BYTES; size++) {
      ByteBuffer buffer = ByteBuffer.allocate(size);
      Assert.assertThrows(
          BufferUnderflowException.class, () -> ReadWriteIOUtils.readString(buffer.duplicate()));
      Assert.assertThrows(
          BufferUnderflowException.class, () -> ReadWriteIOUtils.readBinary(buffer.duplicate()));
    }
  }

  @Test
  public void testLengthPrefixedValuesRespectBufferLimit() {
    for (boolean direct : new boolean[] {false, true}) {
      ByteBuffer buffer = direct ? ByteBuffer.allocateDirect(32) : ByteBuffer.allocate(32);
      buffer.putInt(7).putInt(5).put((byte) 'a').flip();
      buffer.position(Integer.BYTES);
      for (ByteBuffer view : new ByteBuffer[] {buffer, buffer.asReadOnlyBuffer()}) {
        Assert.assertThrows(
            BufferUnderflowException.class, () -> ReadWriteIOUtils.readString(view.duplicate()));
        Assert.assertThrows(
            BufferUnderflowException.class, () -> ReadWriteIOUtils.readBinary(view.duplicate()));
        Assert.assertEquals(Integer.BYTES, view.position());
        Assert.assertEquals(9, view.limit());
      }
    }
  }

  @Test
  public void testExplicitLengthsRespectRemainingBytes() {
    ByteBuffer buffer = ByteBuffer.allocate(32);
    buffer.putInt(7).put((byte) 'a').flip();
    buffer.position(Integer.BYTES);
    for (int length : new int[] {2, Integer.MAX_VALUE}) {
      Assert.assertThrows(
          BufferUnderflowException.class, () -> ReadWriteIOUtils.readBytes(buffer, length));
      Assert.assertThrows(
          BufferUnderflowException.class,
          () -> ReadWriteIOUtils.readStringWithLength(buffer, length));
      Assert.assertEquals(Integer.BYTES, buffer.position());
    }
  }

  @Test
  public void testReadVarIntStringRejectsOversizedLength() {
    for (int length : new int[] {2, Integer.MAX_VALUE}) {
      ByteBuffer buffer = ByteBuffer.allocate(32);
      ReadWriteForEncodingUtils.writeVarInt(length, buffer);
      buffer.put((byte) 'a').flip();
      Assert.assertThrows(
          BufferUnderflowException.class, () -> ReadWriteIOUtils.readVarIntString(buffer));
    }
  }

  @Test
  public void testReadSelfDescribedBytesRejectsOversizedLength() {
    for (int length : new int[] {2, Integer.MAX_VALUE}) {
      ByteBuffer buffer = ByteBuffer.allocate(32);
      ReadWriteForEncodingUtils.writeUnsignedVarInt(length, buffer);
      buffer.put((byte) 1).flip();
      Assert.assertThrows(
          BufferUnderflowException.class,
          () -> ReadWriteIOUtils.readByteBufferWithSelfDescriptionLength(buffer));
    }
  }

  @Test
  public void testMapReadersRejectInvalidEntryCount() {
    for (int count : new int[] {-2, 2, Integer.MAX_VALUE}) {
      ByteBuffer buffer = ByteBuffer.allocate(12).putInt(count).putInt(-1).putInt(-1);
      buffer.flip();
      Assert.assertThrows(
          BufferUnderflowException.class, () -> ReadWriteIOUtils.readMap(buffer.duplicate()));
      Assert.assertThrows(
          BufferUnderflowException.class,
          () -> ReadWriteIOUtils.readLinkedHashMap(buffer.duplicate()));
    }
  }

  @Test
  public void testMapReadersRejectOversizedStrings() {
    for (ByteBuffer buffer :
        new ByteBuffer[] {
          ByteBuffer.allocate(12).putInt(1).putInt(Integer.MAX_VALUE).putInt(0),
          ByteBuffer.allocate(12).putInt(1).putInt(0).putInt(Integer.MAX_VALUE)
        }) {
      buffer.flip();
      Assert.assertThrows(
          BufferUnderflowException.class, () -> ReadWriteIOUtils.readMap(buffer.duplicate()));
      Assert.assertThrows(
          BufferUnderflowException.class,
          () -> ReadWriteIOUtils.readLinkedHashMap(buffer.duplicate()));
    }
  }

  @Test
  public void testStringBufferReadersPreserveValuesAndPositions() {
    for (boolean varInt : new boolean[] {false, true}) {
      for (boolean direct : new boolean[] {false, true}) {
        ByteBuffer buffer = direct ? ByteBuffer.allocateDirect(64) : ByteBuffer.allocate(64);
        buffer.putInt(7);
        for (String value : new String[] {null, "", "中文"}) {
          if (varInt) {
            ReadWriteIOUtils.writeVar(value, buffer);
          } else {
            ReadWriteIOUtils.write(value, buffer);
          }
        }
        int end = buffer.position();
        buffer.putInt(77).flip();
        buffer.position(Integer.BYTES);
        for (ByteBuffer view : new ByteBuffer[] {buffer.duplicate(), buffer.asReadOnlyBuffer()}) {
          for (String value : new String[] {null, "", "中文"}) {
            Assert.assertEquals(
                value,
                varInt
                    ? ReadWriteIOUtils.readVarIntString(view)
                    : ReadWriteIOUtils.readString(view));
          }
          Assert.assertEquals(end, view.position());
          Assert.assertEquals(77, view.getInt());
        }
      }
    }
  }

  @Test
  public void testReadStringWithLengthPreservesNullEmptyAndUnicode() {
    byte[] bytes = "中文".getBytes(TSFileConfig.STRING_CHARSET);
    ByteBuffer buffer = ByteBuffer.wrap(bytes).asReadOnlyBuffer();
    Assert.assertNull(ReadWriteIOUtils.readStringWithLength(buffer, -1));
    Assert.assertNull(ReadWriteIOUtils.readStringWithLength(buffer, -2));
    Assert.assertEquals("", ReadWriteIOUtils.readStringWithLength(buffer, 0));
    Assert.assertEquals(0, buffer.position());
    Assert.assertEquals("中文", ReadWriteIOUtils.readStringWithLength(buffer, bytes.length));
    Assert.assertFalse(buffer.hasRemaining());
  }

  @Test
  public void testBinaryBufferReaderPreservesValuesAndPositions() {
    for (boolean direct : new boolean[] {false, true}) {
      ByteBuffer buffer = direct ? ByteBuffer.allocateDirect(32) : ByteBuffer.allocate(32);
      buffer.putInt(7);
      ReadWriteIOUtils.write(new Binary(new byte[0]), buffer);
      ReadWriteIOUtils.write(new Binary(new byte[] {1, 2, 3}), buffer);
      int end = buffer.position();
      buffer.putInt(77).flip();
      buffer.position(Integer.BYTES);
      for (ByteBuffer view : new ByteBuffer[] {buffer.duplicate(), buffer.asReadOnlyBuffer()}) {
        Assert.assertArrayEquals(new byte[0], ReadWriteIOUtils.readBinary(view).getValues());
        Assert.assertArrayEquals(
            new byte[] {1, 2, 3}, ReadWriteIOUtils.readBinary(view).getValues());
        Assert.assertEquals(end, view.position());
        Assert.assertEquals(77, view.getInt());
      }
    }
  }

  // Null Binary references and Binary instances with null bytes use the -1 length marker in both
  // buffer and stream encodings, while empty binaries remain distinct.
  @Test
  public void testNullBinaryBufferAndStreamRoundTrip() throws IOException {
    for (Binary value : new Binary[] {null, new Binary((byte[]) null)}) {
      ByteBuffer buffer = ByteBuffer.allocate(Integer.BYTES);
      Assert.assertEquals(Integer.BYTES, ReadWriteIOUtils.write(value, buffer));
      Assert.assertEquals(Integer.BYTES, ReadWriteIOUtils.sizeToWrite(value));
      Assert.assertEquals(-1, buffer.getInt(0));
      buffer.flip();
      Assert.assertNull(ReadWriteIOUtils.readBinary(buffer));
      Assert.assertFalse(buffer.hasRemaining());

      ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
      Assert.assertEquals(Integer.BYTES, ReadWriteIOUtils.write(value, outputStream));
      Assert.assertEquals(-1, ByteBuffer.wrap(outputStream.toByteArray()).getInt());
      Assert.assertNull(
          ReadWriteIOUtils.readBinary(new ByteArrayInputStream(outputStream.toByteArray())));

      ByteArrayOutputStream dataOutputBytes = new ByteArrayOutputStream();
      try (DataOutputStream dataOutputStream = new DataOutputStream(dataOutputBytes)) {
        Assert.assertEquals(Integer.BYTES, ReadWriteIOUtils.write(value, dataOutputStream));
      }
      Assert.assertArrayEquals(outputStream.toByteArray(), dataOutputBytes.toByteArray());
    }

    ByteBuffer emptyBuffer = ByteBuffer.allocate(Integer.BYTES);
    ReadWriteIOUtils.write(Binary.EMPTY_VALUE, emptyBuffer);
    emptyBuffer.flip();
    Assert.assertEquals(0, ReadWriteIOUtils.readBinary(emptyBuffer).getLength());
  }

  @Test
  public void testReadSelfDescribedBytesPreservesValuesAndPositions() {
    ByteBuffer buffer = ByteBuffer.allocate(16);
    ReadWriteForEncodingUtils.writeUnsignedVarInt(0, buffer);
    ReadWriteForEncodingUtils.writeUnsignedVarInt(3, buffer);
    buffer.put(new byte[] {1, 2, 3});
    int end = buffer.position();
    buffer.putInt(77).flip();
    Assert.assertArrayEquals(
        new byte[0], ReadWriteIOUtils.readByteBufferWithSelfDescriptionLength(buffer));
    Assert.assertArrayEquals(
        new byte[] {1, 2, 3}, ReadWriteIOUtils.readByteBufferWithSelfDescriptionLength(buffer));
    Assert.assertEquals(end, buffer.position());
    Assert.assertEquals(77, buffer.getInt());
  }

  // The -1 Binary null marker is accepted, while other negative Binary lengths remain invalid.
  @Test
  public void testNullBinaryLengthAndOtherNegativeLengths() {
    Assert.assertNull(ReadWriteIOUtils.readBinary(ByteBuffer.allocate(4).putInt(0, -1)));
    Assert.assertThrows(
        NegativeArraySizeException.class,
        () -> ReadWriteIOUtils.readBinary(ByteBuffer.allocate(4).putInt(0, -2)));
    Assert.assertThrows(
        NegativeArraySizeException.class,
        () -> ReadWriteIOUtils.readBytes(ByteBuffer.allocate(0), -1));
  }

  @Test
  public void testMapReadersPreserveNullEmptyAndOrder() throws IOException {
    Map<String, String> map = new LinkedHashMap<>();
    map.put(null, null);
    map.put("", "");
    map.put("key", "中文");
    for (Map<String, String> value :
        Arrays.asList(null, Collections.<String, String>emptyMap(), map)) {
      ByteArrayOutputStream stream = new ByteArrayOutputStream();
      ReadWriteIOUtils.write(value, stream);
      byte[] bytes = stream.toByteArray();
      ByteBuffer buffer = ByteBuffer.allocateDirect(bytes.length + 8);
      buffer.putInt(7).put(bytes).putInt(77).flip();
      buffer.position(Integer.BYTES);
      for (ByteBuffer view : new ByteBuffer[] {buffer.duplicate(), buffer.asReadOnlyBuffer()}) {
        Assert.assertEquals(value, ReadWriteIOUtils.readMap(view.duplicate()));
        Map<String, String> linked = ReadWriteIOUtils.readLinkedHashMap(view);
        Assert.assertEquals(value, linked);
        if (value != null) {
          Assert.assertEquals(new ArrayList<>(value.keySet()), new ArrayList<>(linked.keySet()));
        }
        Assert.assertEquals(Integer.BYTES + bytes.length, view.position());
        Assert.assertEquals(77, view.getInt());
      }
    }
  }

  @Test
  public void stringSerdeTest() {
    // 1. not null value
    String str = "string";
    ByteArrayOutputStream byteArrayOutputStream = new ByteArrayOutputStream(DEFAULT_BUFFER_SIZE);
    DataOutputStream stream = new DataOutputStream(byteArrayOutputStream);
    try {
      ReadWriteIOUtils.write(str, stream);
    } catch (IOException e) {
      fail(e.toString());
    }

    String result =
        ReadWriteIOUtils.readString(ByteBuffer.wrap(byteArrayOutputStream.toByteArray()));
    Assert.assertNotNull(result);
    Assert.assertEquals(str, result);

    // 2. Chinese value
    str = "中文";
    byteArrayOutputStream = new ByteArrayOutputStream(DEFAULT_BUFFER_SIZE);
    stream = new DataOutputStream(byteArrayOutputStream);
    try {
      ReadWriteIOUtils.write(str, stream);
    } catch (IOException e) {
      fail(e.toString());
    }

    result = ReadWriteIOUtils.readString(ByteBuffer.wrap(byteArrayOutputStream.toByteArray()));
    Assert.assertNotNull(result);
    Assert.assertEquals(str, result);

    // 3. null value
    str = null;
    byteArrayOutputStream = new ByteArrayOutputStream(DEFAULT_BUFFER_SIZE);
    stream = new DataOutputStream(byteArrayOutputStream);
    try {
      ReadWriteIOUtils.write(str, stream);
    } catch (IOException e) {
      fail(e.toString());
    }

    result = ReadWriteIOUtils.readString(ByteBuffer.wrap(byteArrayOutputStream.toByteArray()));
    Assert.assertNull(result);
    Assert.assertEquals(str, result);
  }

  @Test
  public void mapSerdeTest() {
    // 1. key: not null; value: not null
    String key = "string";
    String value = "string";
    Map<String, String> map = new HashMap<>();
    map.put(key, value);
    ByteArrayOutputStream byteArrayOutputStream = new ByteArrayOutputStream(DEFAULT_BUFFER_SIZE);
    DataOutputStream stream = new DataOutputStream(byteArrayOutputStream);
    try {
      ReadWriteIOUtils.write(map, stream);
    } catch (IOException e) {
      fail(e.toString());
    }

    Map<String, String> result =
        ReadWriteIOUtils.readMap(ByteBuffer.wrap(byteArrayOutputStream.toByteArray()));
    Assert.assertNotNull(result);
    Assert.assertEquals(map, result);

    // 2. key: not null; value: null
    key = "string";
    value = null;
    map.clear();
    map.put(key, value);
    byteArrayOutputStream = new ByteArrayOutputStream(DEFAULT_BUFFER_SIZE);
    stream = new DataOutputStream(byteArrayOutputStream);
    try {
      ReadWriteIOUtils.write(map, stream);
    } catch (IOException e) {
      fail(e.toString());
    }

    result = ReadWriteIOUtils.readMap(ByteBuffer.wrap(byteArrayOutputStream.toByteArray()));
    Assert.assertNotNull(result);
    Assert.assertEquals(map, result);

    // 3. key: null; value: not null
    key = null;
    value = "string";
    map.clear();
    map.put(key, value);
    byteArrayOutputStream = new ByteArrayOutputStream(DEFAULT_BUFFER_SIZE);
    stream = new DataOutputStream(byteArrayOutputStream);
    try {
      ReadWriteIOUtils.write(map, stream);
    } catch (IOException e) {
      fail(e.toString());
    }

    result = ReadWriteIOUtils.readMap(ByteBuffer.wrap(byteArrayOutputStream.toByteArray()));
    Assert.assertNotNull(result);
    Assert.assertEquals(map, result);

    // 4. key: null; value: null
    key = null;
    value = null;
    map.clear();
    map.put(key, value);
    byteArrayOutputStream = new ByteArrayOutputStream(DEFAULT_BUFFER_SIZE);
    stream = new DataOutputStream(byteArrayOutputStream);
    try {
      ReadWriteIOUtils.write(map, stream);
    } catch (IOException e) {
      fail(e.toString());
    }

    result = ReadWriteIOUtils.readMap(ByteBuffer.wrap(byteArrayOutputStream.toByteArray()));
    Assert.assertNotNull(result);
    Assert.assertEquals(map, result);

    // 5. empty map
    map = Collections.emptyMap();
    byteArrayOutputStream = new ByteArrayOutputStream(DEFAULT_BUFFER_SIZE);
    stream = new DataOutputStream(byteArrayOutputStream);
    try {
      ReadWriteIOUtils.write(map, stream);
    } catch (IOException e) {
      fail(e.toString());
    }
    result = ReadWriteIOUtils.readMap(ByteBuffer.wrap(byteArrayOutputStream.toByteArray()));
    Assert.assertNotNull(result);
    Assert.assertTrue(result.isEmpty());

    // 6. key: chinese; value: chinese
    key = "中文";
    value = "中文";
    map = new HashMap<>();
    map.put(key, value);
    byteArrayOutputStream = new ByteArrayOutputStream(DEFAULT_BUFFER_SIZE);
    stream = new DataOutputStream(byteArrayOutputStream);
    try {
      ReadWriteIOUtils.write(map, stream);
    } catch (IOException e) {
      fail(e.toString());
    }

    result = ReadWriteIOUtils.readMap(ByteBuffer.wrap(byteArrayOutputStream.toByteArray()));
    Assert.assertNotNull(result);
    Assert.assertEquals(map, result);

    ByteBuffer buffer = ByteBuffer.allocate(DEFAULT_BUFFER_SIZE);
    ReadWriteIOUtils.write(map, buffer);
    buffer.flip();
    result = ReadWriteIOUtils.readMap(buffer);
    Assert.assertNotNull(result);
    Assert.assertEquals(map, result);

    // 7. null
    map = null;
    byteArrayOutputStream = new ByteArrayOutputStream(DEFAULT_BUFFER_SIZE);
    stream = new DataOutputStream(byteArrayOutputStream);
    try {
      ReadWriteIOUtils.write(map, stream);
    } catch (IOException e) {
      fail(e.toString());
    }
    result = ReadWriteIOUtils.readMap(ByteBuffer.wrap(byteArrayOutputStream.toByteArray()));
    Assert.assertNull(result);
  }

  @Test
  public void skipInputStreamTest() {
    int expectedSkipNum = 9000;
    int totalNum = 10000;
    try (BufferedInputStream inputStream =
        new BufferedInputStream(new ByteArrayInputStream(new byte[totalNum]))) {
      ReadWriteIOUtils.readByte(inputStream);
      long skipN = inputStream.skip(expectedSkipNum);
      Assert.assertNotEquals(expectedSkipNum, skipN);
      Assert.assertNotEquals(totalNum - expectedSkipNum - 1, inputStream.available());
    } catch (IOException e) {
      Assert.fail(e.getMessage());
    }
    try (BufferedInputStream inputStream =
        new BufferedInputStream(new ByteArrayInputStream(new byte[totalNum]))) {
      ReadWriteIOUtils.readByte(inputStream);
      ReadWriteIOUtils.skip(inputStream, expectedSkipNum);
      Assert.assertEquals(totalNum - expectedSkipNum - 1, inputStream.available());
    } catch (IOException e) {
      Assert.fail(e.getMessage());
    }
  }
}
