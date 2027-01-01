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

import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.exception.compress.CompressionTypeNotSupportedException;
import org.apache.tsfile.exception.compress.GZIPCompressOverflowException;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.i18n.Messages;
import org.apache.tsfile.utils.BytesUtils;
import org.apache.tsfile.utils.PublicBAOS;

import com.github.luben.zstd.Zstd;
import net.jpountz.lz4.LZ4Factory;
import org.tukaani.xz.BasicArrayCache;
import org.tukaani.xz.LZMA2Options;
import org.tukaani.xz.XZInputStream;
import org.tukaani.xz.XZOutputStream;
import org.xerial.snappy.Snappy;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.Serializable;
import java.nio.ByteBuffer;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

import static org.apache.tsfile.file.metadata.enums.CompressionType.GZIP;
import static org.apache.tsfile.file.metadata.enums.CompressionType.LZ4;
import static org.apache.tsfile.file.metadata.enums.CompressionType.LZMA2;
import static org.apache.tsfile.file.metadata.enums.CompressionType.SNAPPY;
import static org.apache.tsfile.file.metadata.enums.CompressionType.ZSTD;

/** compress data according to type in schema. */
public interface ICompressor extends Serializable {

  static ICompressor getCompressor(String name) {
    return getCompressor(CompressionType.valueOf(name));
  }

  /**
   * get Compressor according to CompressionType.
   *
   * @param name CompressionType
   * @return the Compressor of specified CompressionType
   */
  static ICompressor getCompressor(CompressionType name) {
    if (name == null) {
      throw new CompressionTypeNotSupportedException(
          Messages.get("error.compress.type_not_supported_null"));
    }
    switch (name) {
      case UNCOMPRESSED:
        return new NoCompressor();
      case SNAPPY:
        return new SnappyCompressor();
      case LZ4:
        return new LZ4Compressor();
      case GZIP:
        return new GZIPCompressor();
      case ZSTD:
        return new ZstdCompressor();
      case LZMA2:
        return new LZMA2Compressor();
      default:
        throw new CompressionTypeNotSupportedException(
            Messages.format("error.compress.type_not_supported", name));
    }
  }

  byte[] compress(byte[] data) throws IOException;

  /**
   * abstract method of compress. this method has an important overhead due to the fact that it
   * needs to allocate a byte array to compress into, and then needs to resize this buffer to the
   * actual compressed length.
   *
   * @return byte array of compressed data.
   */
  byte[] compress(byte[] data, int offset, int length) throws IOException;

  /**
   * abstract method of compress.
   *
   * @return byte length of compressed data.
   */
  int compress(byte[] data, int offset, int length, byte[] compressed) throws IOException;

  /**
   * If the data is large, this function is better than byte[].
   *
   * @param data MUST be DirectByteBuffer for Snappy.
   * @param compressed MUST be DirectByteBuffer for Snappy.
   * @return byte length of compressed data.
   */
  int compress(ByteBuffer data, ByteBuffer compressed) throws IOException;

  /**
   * Get the maximum byte size needed for compressing data of the given byte size. For GZIP, this
   * method is insecure and may cause {@code GZIPCompressOverflowException}
   *
   * @param uncompressedDataSize byte size of the data to compress
   * @return maximum byte size of the compressed data
   */
  int getMaxBytesForCompression(int uncompressedDataSize);

  CompressionType getType();

  /** NoCompressor will do nothing for data and return the input data directly. */
  class NoCompressor implements ICompressor {

    @Override
    public byte[] compress(byte[] data) {
      return data;
    }

    @Override
    public byte[] compress(byte[] data, int offset, int length) throws IOException {
      throw new IOException(Messages.get("error.compress.no_compressor_not_supported"));
    }

    @Override
    public int compress(byte[] data, int offset, int length, byte[] compressed) throws IOException {
      throw new IOException(Messages.get("error.compress.no_compressor_not_supported"));
    }

    @Override
    public int compress(ByteBuffer data, ByteBuffer compressed) throws IOException {
      throw new IOException(Messages.get("error.compress.no_compressor_not_supported"));
    }

    @Override
    public int getMaxBytesForCompression(int uncompressedDataSize) {
      return uncompressedDataSize;
    }

    @Override
    public CompressionType getType() {
      return CompressionType.UNCOMPRESSED;
    }
  }

  class SnappyCompressor implements ICompressor {

    @Override
    public byte[] compress(byte[] data) throws IOException {
      if (data == null) {
        return new byte[0];
      }
      return Snappy.compress(data);
    }

    @Override
    public byte[] compress(byte[] data, int offset, int length) throws IOException {
      byte[] maxCompressed = new byte[getMaxBytesForCompression(length)];
      int compressedSize = Snappy.compress(data, offset, length, maxCompressed, 0);
      byte[] compressed = null;
      if (compressedSize < maxCompressed.length) {
        compressed = new byte[compressedSize];
        System.arraycopy(maxCompressed, 0, compressed, 0, compressedSize);
      } else {
        compressed = maxCompressed;
      }
      return compressed;
    }

    @Override
    public int compress(byte[] data, int offset, int length, byte[] compressed) throws IOException {
      return Snappy.compress(data, offset, length, compressed, 0);
    }

    @Override
    public int compress(ByteBuffer data, ByteBuffer compressed) throws IOException {
      return Snappy.compress(data, compressed);
    }

    @Override
    public int getMaxBytesForCompression(int uncompressedDataSize) {
      return Snappy.maxCompressedLength(uncompressedDataSize);
    }

    @Override
    public CompressionType getType() {
      return SNAPPY;
    }
  }

  class LZ4Compressor implements ICompressor {
    /**
     * This instance should be cached to avoid performance problem. See:
     * https://github.com/lz4/lz4-java/issues/152 and https://github.com/apache/spark/pull/24905
     */
    private static final LZ4Factory factory =
        TSFileDescriptor.getInstance().getConfig().isLz4UseJni()
            ? LZ4Factory.fastestInstance()
            : LZ4Factory.safeInstance();

    private static final net.jpountz.lz4.LZ4Compressor compressor = factory.fastCompressor();

    public static LZ4Factory getFactory() {
      return factory;
    }

    public LZ4Compressor() {
      super();
    }

    @Override
    public byte[] compress(byte[] data) {
      if (data == null) {
        return new byte[0];
      }
      return compressor.compress(data);
    }

    @Override
    public byte[] compress(byte[] data, int offset, int length) throws IOException {
      return compressor.compress(data, offset, length);
    }

    @Override
    public int compress(byte[] data, int offset, int length, byte[] compressed) {
      return compressor.compress(data, offset, length, compressed, 0);
    }

    @Override
    public int compress(ByteBuffer data, ByteBuffer compressed) {
      int startPosition = compressed.position();
      compressor.compress(data, compressed);
      return compressed.position() - startPosition;
    }

    @Override
    public int getMaxBytesForCompression(int uncompressedDataSize) {
      return compressor.maxCompressedLength(uncompressedDataSize);
    }

    @Override
    public CompressionType getType() {
      return LZ4;
    }
  }

  class GZIPCompress {
    private static final int SMALL_INPUT_SIZE = 1024;

    private static int bufferSize(int length) {
      return Math.max(512, Math.min(length, 8192));
    }

    public static byte[] compress(byte[] data) throws IOException {
      return compress(data, 0, data.length);
    }

    private static byte[] compress(byte[] data, int offset, int length) throws IOException {
      PublicBAOS out = new PublicBAOS();
      write(data, offset, length, out);
      return out.toByteArray();
    }

    private static void write(byte[] data, int offset, int length, PublicBAOS out)
        throws IOException {
      try (GZIPOutputStream encoder = new GZIPOutputStream(out, bufferSize(length))) {
        encoder.write(data, offset, length);
      }
    }

    static InputStream open(byte[] data, int offset, int length) throws IOException {
      return new GZIPInputStream(
          new ByteArrayInputStream(data, offset, length), bufferSize(length));
    }

    public static byte[] uncompress(byte[] data) throws IOException {
      try (InputStream in = open(data, 0, data.length)) {
        if (data.length > SMALL_INPUT_SIZE) {
          return in.readAllBytes();
        }
        // Avoid readAllBytes' large initial allocation for small payloads.
        byte[] first = in.readNBytes(SMALL_INPUT_SIZE);
        if (first.length < SMALL_INPUT_SIZE) {
          return first;
        }
        // Read through the trailer even if the first buffer filled exactly.
        return BytesUtils.concatByteArray(first, in.readAllBytes());
      }
    }
  }

  class GZIPCompressor implements ICompressor {
    @Override
    public byte[] compress(byte[] data) throws IOException {
      if (null == data) {
        return new byte[0];
      }

      return GZIPCompress.compress(data);
    }

    @Override
    public byte[] compress(byte[] data, int offset, int length) throws IOException {
      return GZIPCompress.compress(data, offset, length);
    }

    /**
     * @exception GZIPCompressOverflowException if compressed byte array is too small.
     */
    @Override
    public int compress(byte[] data, int offset, int length, byte[] compressed) throws IOException {
      PublicBAOS out = data == compressed ? new PublicBAOS() : new PublicBAOS(compressed);
      GZIPCompress.write(data, offset, length, out);
      if (out.size() > compressed.length) {
        throw new GZIPCompressOverflowException();
      }
      if (data == compressed) {
        System.arraycopy(out.getBuf(), 0, compressed, 0, out.size());
      }
      return out.size();
    }

    /**
     * @exception GZIPCompressOverflowException if compressed ByteBuffer is too small.
     */
    @Override
    public int compress(ByteBuffer data, ByteBuffer compressed) throws IOException {
      int length = data.remaining();
      byte[] dataBefore = new byte[length];
      data.get(dataBefore, 0, length);
      byte[] res = GZIPCompress.compress(dataBefore);
      if (res.length > compressed.capacity()) {
        throw new GZIPCompressOverflowException();
      }
      compressed.put(res);
      return res.length;
    }

    @Override
    public int getMaxBytesForCompression(int uncompressedDataSize) {
      // hard to estimate
      return Math.max(40 + uncompressedDataSize / 2, uncompressedDataSize);
    }

    @Override
    public CompressionType getType() {
      return GZIP;
    }
  }

  class ZstdCompressor implements ICompressor {

    private static int getCompressionLevel() {
      return TSFileDescriptor.getInstance().getConfig().getZstdCompressionLevel();
    }

    @Override
    public byte[] compress(byte[] data) throws IOException {
      return Zstd.compress(data, getCompressionLevel());
    }

    @Override
    public byte[] compress(byte[] data, int offset, int length) throws IOException {
      if (data == null) {
        return new byte[0];
      }
      byte[] compressedData = new byte[getMaxBytesForCompression(length)];
      int compressedSize = compress(data, offset, length, compressedData);
      byte[] result = new byte[compressedSize];
      System.arraycopy(compressedData, 0, result, 0, compressedSize);
      return result;
    }

    @Override
    public int compress(byte[] data, int offset, int length, byte[] compressed) throws IOException {
      return (int)
          Zstd.compressByteArray(
              compressed, 0, compressed.length, data, offset, length, getCompressionLevel());
    }

    /**
     * @param data MUST be DirectByteBuffer for Zstd.
     * @param compressed MUST be DirectByteBuffer for Zstd.
     * @return byte length of compressed data.
     */
    @Override
    public int compress(ByteBuffer data, ByteBuffer compressed) throws IOException {
      return Zstd.compress(compressed, data, getCompressionLevel());
    }

    @Override
    public int getMaxBytesForCompression(int uncompressedDataSize) {
      return (int) Zstd.compressBound(uncompressedDataSize);
    }

    @Override
    public CompressionType getType() {
      return ZSTD;
    }
  }

  class LZMA2Compress {
    public static byte[] compress(byte[] data) throws IOException {
      return compress(data, 0, data.length);
    }

    private static byte[] compress(byte[] data, int offset, int length) throws IOException {
      PublicBAOS out = new PublicBAOS();
      write(data, offset, length, out);
      return out.toByteArray();
    }

    private static void write(byte[] data, int offset, int length, PublicBAOS out)
        throws IOException {
      LZMA2Options options = new LZMA2Options();
      // Each page starts a fresh stream. Larger dictionaries cannot add matches.
      // Round up to powers of two so similar pages reuse cached arrays.
      if (length < options.getDictSize()) {
        options.setDictSize(
            Integer.highestOneBit(Math.max(LZMA2Options.DICT_SIZE_MIN, length) - 1) << 1);
      }

      try (XZOutputStream encoder =
          new XZOutputStream(out, options, BasicArrayCache.getInstance())) {
        encoder.write(data, offset, length);
      }
    }

    static InputStream open(byte[] data, int offset, int length) throws IOException {
      return new XZInputStream(
          new ByteArrayInputStream(data, offset, length), BasicArrayCache.getInstance());
    }

    public static byte[] uncompress(byte[] data) throws IOException {
      try (InputStream in = open(data, 0, data.length)) {
        return in.readAllBytes();
      }
    }
  }

  class LZMA2Compressor implements ICompressor {

    @Override
    public byte[] compress(byte[] data) throws IOException {
      if (null == data) {
        return new byte[0];
      }
      return LZMA2Compress.compress(data);
    }

    @Override
    public byte[] compress(byte[] data, int offset, int length) throws IOException {
      return LZMA2Compress.compress(data, offset, length);
    }

    @Override
    public int compress(byte[] data, int offset, int length, byte[] compressed) throws IOException {
      PublicBAOS out = data == compressed ? new PublicBAOS() : new PublicBAOS(compressed);
      LZMA2Compress.write(data, offset, length, out);
      if (out.size() > compressed.length) {
        throw new ArrayIndexOutOfBoundsException();
      }
      if (data == compressed) {
        System.arraycopy(out.getBuf(), 0, compressed, 0, out.size());
      }
      return out.size();
    }

    @Override
    public int compress(ByteBuffer data, ByteBuffer compressed) throws IOException {
      int length = data.remaining();
      byte[] dataBefore = new byte[length];
      data.get(dataBefore, 0, length);
      byte[] res = LZMA2Compress.compress(dataBefore);
      compressed.put(res);
      return res.length;
    }

    @Override
    public int getMaxBytesForCompression(int uncompressedDataSize) {
      // hard to estimate
      return 100 + uncompressedDataSize;
    }

    @Override
    public CompressionType getType() {
      return LZMA2;
    }
  }
}
