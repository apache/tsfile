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
package org.apache.tsfile.compress;

import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.utils.PublicBAOS;
import org.apache.tsfile.utils.ReadWriteIOUtils;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.tukaani.xz.XZInputStream;
import org.xerial.snappy.Snappy;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Random;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

public class CompressTest {

  private final String inputString =
      "Hello snappy-java! Snappy-java is a JNI-based wrapper of "
          + "Snappy, a fast compressor/decompressor.";

  @Before
  public void setUp() {}

  @After
  public void tearDown() {}

  @Test
  public void testSmallPageUsesSmallDictionary() throws IOException {
    byte[] page = new byte[65536];
    byte[] compressed = ICompressor.LZMA2Compress.compress(page);
    // A 64 KiB page should decode within 1 MiB, well below the default 8 MiB dictionary.
    try (XZInputStream in = new XZInputStream(new ByteArrayInputStream(compressed), 1024)) {
      assertArrayEquals(page, in.readAllBytes());
    }
  }

  @Test
  public void testStreamCodecSharedArray() throws IOException {
    for (CompressionType type :
        new CompressionType[] {CompressionType.GZIP, CompressionType.LZMA2}) {
      byte[] data = new byte[65536];
      Arrays.fill(data, (byte) 42);
      byte[] expected = data.clone();
      int size = ICompressor.getCompressor(type).compress(data, 0, data.length, data);
      assertEquals(
          data.length, IUnCompressor.getUnCompressor(type).uncompress(data, 0, size, data, 0));
      assertArrayEquals(expected, data);
    }
  }

  @Test
  public void testSharedArrayRetryAfterFailedDecode() throws IOException {
    byte[] plain = new byte[4096];
    Arrays.fill(plain, (byte) 42);
    for (CompressionType type :
        new CompressionType[] {CompressionType.GZIP, CompressionType.LZMA2}) {
      byte[] encoded = ICompressor.getCompressor(type).compress(plain);
      IUnCompressor decoder = IUnCompressor.getUnCompressor(type);
      byte[] shared = new byte[plain.length + 1];
      System.arraycopy(encoded, 0, shared, 3, encoded.length);
      byte[] original = shared.clone();

      assertThrows(
          IndexOutOfBoundsException.class,
          () -> decoder.uncompress(shared, 3, encoded.length, shared, 2));
      assertArrayEquals(original, shared);
      assertThrows(
          IOException.class, () -> decoder.uncompress(shared, 3, encoded.length - 1, shared, 1));
      assertArrayEquals(original, shared);

      byte[] retry = new byte[plain.length];
      assertEquals(plain.length, decoder.uncompress(shared, 3, encoded.length, retry, 0));
      assertArrayEquals(plain, retry);
      assertEquals(plain.length, decoder.uncompress(shared, 3, encoded.length, shared, 1));
      assertArrayEquals(plain, Arrays.copyOfRange(shared, 1, shared.length));
    }
  }

  @Test
  public void testGzipSmallPayloads() throws IOException {
    ICompressor encoder = ICompressor.getCompressor(CompressionType.GZIP);
    IUnCompressor decoder = IUnCompressor.getUnCompressor(CompressionType.GZIP);
    for (int length : new int[] {0, 803, 1023, 1024, 1025, 65536}) {
      byte[] plain = new byte[length];
      Arrays.fill(plain, (byte) 42);
      byte[] encoded = encoder.compress(plain);
      assertArrayEquals(plain, decoder.uncompress(encoded));
      ByteBuffer output = ByteBuffer.allocateDirect(length);
      assertEquals(length, decoder.uncompress(ByteBuffer.wrap(encoded), output));
      assertEquals(ByteBuffer.wrap(plain), output.flip());
      assertThrows(
          IOException.class, () -> decoder.uncompress(Arrays.copyOf(encoded, encoded.length - 1)));
    }
  }

  @Test
  public void testStreamCodecPageSlices() throws IOException {
    for (CompressionType type :
        new CompressionType[] {CompressionType.GZIP, CompressionType.LZMA2}) {
      ICompressor encoder = ICompressor.getCompressor(type);
      IUnCompressor decoder = IUnCompressor.getUnCompressor(type);
      for (int length : new int[] {0, 1, 4095, 4096, 4097, 8192, 65537}) {
        byte[] input = new byte[length + 7];
        new Random(42).nextBytes(input);
        byte[] page = encoder.compress(input, 3, length);
        byte[] target = new byte[page.length];
        assertEquals(page.length, encoder.compress(input, 3, length, target));
        assertArrayEquals(page, target);

        byte[] framed = new byte[page.length + 5];
        System.arraycopy(page, 0, framed, 2, page.length);
        byte[] output = new byte[length + 1];
        output[0] = 42;
        assertEquals(length, decoder.uncompress(framed, 2, page.length, output, 1));
        assertEquals(42, output[0]);
        assertArrayEquals(
            Arrays.copyOfRange(input, 3, length + 3), Arrays.copyOfRange(output, 1, output.length));
        assertThrows(
            IOException.class, () -> decoder.uncompress(framed, 2, page.length - 1, output, 1));
        if (length > 0) {
          assertThrows(
              IndexOutOfBoundsException.class,
              () -> decoder.uncompress(framed, 2, page.length, output, 2));
        }
      }
    }
  }

  @Test
  public void snappyCompressorTest1() throws IOException {
    PublicBAOS out = new PublicBAOS();
    out.write(inputString.getBytes(StandardCharsets.UTF_8));
    ICompressor.SnappyCompressor compressor = new ICompressor.SnappyCompressor();
    IUnCompressor.SnappyUnCompressor unCompressor = new IUnCompressor.SnappyUnCompressor();
    byte[] compressed = compressor.compress(out.getBuf());
    byte[] uncompressed = unCompressor.uncompress(compressed);
    String result = new String(uncompressed, StandardCharsets.UTF_8);
    assertEquals(inputString, result);
  }

  @Test
  public void snappyCompressorTest2() throws IOException {
    PublicBAOS out = new PublicBAOS();
    out.write(inputString.getBytes(StandardCharsets.UTF_8));
    ICompressor.SnappyCompressor compressor = new ICompressor.SnappyCompressor();
    IUnCompressor.SnappyUnCompressor unCompressor = new IUnCompressor.SnappyUnCompressor();
    byte[] compressed = new byte[compressor.getMaxBytesForCompression(out.size())];
    int size = compressor.compress(out.getBuf(), 0, out.size(), compressed);
    byte[] bytes = Arrays.copyOfRange(compressed, 0, size);
    byte[] uncompressed = unCompressor.uncompress(bytes);
    String result = new String(uncompressed, StandardCharsets.UTF_8);
    assertEquals(inputString, result);
  }

  @Test
  public void snappyTest() throws IOException {
    byte[] compressed = Snappy.compress(inputString.getBytes(StandardCharsets.UTF_8));
    byte[] uncompressed = Snappy.uncompress(compressed);

    String result = new String(uncompressed, StandardCharsets.UTF_8);
    assertEquals(inputString, result);
  }

  @Test
  public void lz4CompressorTest1() throws IOException {
    PublicBAOS out = new PublicBAOS();
    out.write(inputString.getBytes(StandardCharsets.UTF_8));
    ICompressor compressor = new ICompressor.LZ4Compressor();
    IUnCompressor unCompressor = new IUnCompressor.LZ4UnCompressor();
    byte[] compressed = compressor.compress(out.getBuf());
    byte[] uncompressed = unCompressor.uncompress(compressed);
    String result = new String(uncompressed, StandardCharsets.UTF_8);
    assertEquals(inputString, result);
  }

  @Test
  public void lz4CompressorTest2() throws IOException {
    PublicBAOS out = new PublicBAOS();
    out.write(inputString.getBytes(StandardCharsets.UTF_8));
    ICompressor compressor = new ICompressor.LZ4Compressor();
    IUnCompressor unCompressor = new IUnCompressor.LZ4UnCompressor();
    byte[] compressed = new byte[compressor.getMaxBytesForCompression(out.size())];
    int size = compressor.compress(out.getBuf(), 0, out.size(), compressed);
    byte[] bytes = Arrays.copyOfRange(compressed, 0, size);
    byte[] uncompressed = unCompressor.uncompress(bytes);
    String result = new String(uncompressed, StandardCharsets.UTF_8);
    assertEquals(inputString, result);
  }

  @Test
  public void zstdCompressorTest1() throws IOException {
    PublicBAOS out = new PublicBAOS();
    out.write(inputString.getBytes(StandardCharsets.UTF_8));
    ICompressor compressor = new ICompressor.ZstdCompressor();
    IUnCompressor unCompressor = new IUnCompressor.ZstdUnCompressor();
    byte[] compressed = compressor.compress(out.getBuf());
    byte[] uncompressed = new byte[out.size()];
    unCompressor.uncompress(compressed, 0, compressed.length, uncompressed, 0);
    String result = new String(uncompressed, StandardCharsets.UTF_8);
    assertEquals(inputString, result);
  }

  @Test
  public void zstdCompressorTest2() throws IOException {
    byte[] input = inputString.getBytes();
    ICompressor compressor = new ICompressor.ZstdCompressor();
    IUnCompressor unCompressor = new IUnCompressor.ZstdUnCompressor();
    ByteBuffer data = ByteBuffer.allocateDirect(input.length);
    data.put(input);
    data.position(0);
    ByteBuffer compressed =
        ByteBuffer.allocateDirect(compressor.getMaxBytesForCompression(input.length));
    int compressedSize = compressor.compress(data, compressed);
    byte[] compressedData = new byte[compressedSize];
    compressed.position(0);
    ByteBuffer compressedDataBuffer = ByteBuffer.allocateDirect(compressedSize);
    compressed.get(compressedData, 0, compressedSize);
    compressedDataBuffer.put(compressedData);
    compressedDataBuffer.position(0);

    ByteBuffer uncompressed = ByteBuffer.allocateDirect(input.length);
    int uncompressedSize = unCompressor.uncompress(compressedDataBuffer, uncompressed);
    uncompressed.position(0);
    assertEquals(inputString, ReadWriteIOUtils.readStringFromDirectByteBuffer(uncompressed));
  }
}
