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

package org.apache.tsfile.encoding.numeric;

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.encoding.decoder.Decoder;
import org.apache.tsfile.encoding.encoder.Encoder;
import org.apache.tsfile.encoding.encoder.TSEncodingBuilder;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.exception.encoding.TsFileDecodingException;
import org.apache.tsfile.exception.encoding.TsFileEncodingException;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.write.UnSupportedDataTypeException;
import org.apache.tsfile.write.chunk.AlignedChunkWriterImpl;
import org.apache.tsfile.write.chunk.ChunkWriterImpl;
import org.apache.tsfile.write.chunk.TimeChunkWriter;
import org.apache.tsfile.write.page.PageWriter;
import org.apache.tsfile.write.page.TimePageWriter;
import org.apache.tsfile.write.schema.MeasurementSchema;

import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.Random;
import java.util.zip.CRC32;

import static org.apache.tsfile.enums.TSDataType.DATE;
import static org.apache.tsfile.enums.TSDataType.DOUBLE;
import static org.apache.tsfile.enums.TSDataType.FLOAT;
import static org.apache.tsfile.enums.TSDataType.INT32;
import static org.apache.tsfile.enums.TSDataType.INT64;
import static org.apache.tsfile.enums.TSDataType.TIMESTAMP;
import static org.apache.tsfile.file.metadata.enums.TSEncoding.BOS;
import static org.apache.tsfile.file.metadata.enums.TSEncoding.BUFF;
import static org.apache.tsfile.file.metadata.enums.TSEncoding.CORAD;
import static org.apache.tsfile.file.metadata.enums.TSEncoding.DBP;
import static org.apache.tsfile.file.metadata.enums.TSEncoding.ELF;
import static org.apache.tsfile.file.metadata.enums.TSEncoding.ELF_PLUS;
import static org.apache.tsfile.file.metadata.enums.TSEncoding.FASTPFOR;
import static org.apache.tsfile.file.metadata.enums.TSEncoding.FPC;
import static org.apache.tsfile.file.metadata.enums.TSEncoding.FPCMP_R;
import static org.apache.tsfile.file.metadata.enums.TSEncoding.FPCMP_S;
import static org.apache.tsfile.file.metadata.enums.TSEncoding.FPZIP;
import static org.apache.tsfile.file.metadata.enums.TSEncoding.LECO;
import static org.apache.tsfile.file.metadata.enums.TSEncoding.PFPC;
import static org.apache.tsfile.file.metadata.enums.TSEncoding.PONGO;
import static org.apache.tsfile.file.metadata.enums.TSEncoding.RANS8_NATIVE;
import static org.apache.tsfile.file.metadata.enums.TSEncoding.SIMPLE8B;
import static org.apache.tsfile.file.metadata.enums.TSEncoding.SPDP;
import static org.apache.tsfile.file.metadata.enums.TSEncoding.SVB;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class NumericBlockCodecTest {
  private static final TSEncoding[] CODECS = {
    DBP,
    FASTPFOR,
    LECO,
    SIMPLE8B,
    SVB,
    BUFF,
    CORAD,
    ELF,
    ELF_PLUS,
    FPC,
    PFPC,
    FPCMP_R,
    FPCMP_S,
    FPZIP,
    SPDP,
    PONGO,
    BOS,
    RANS8_NATIVE
  };
  // Fixed fingerprints of the wire bytes also checked by the native test.
  // The CRC is a test oracle only, it is not a field in the encoding.
  private static final long[] CRC = {
    0x0a14dbabL,
    0xd23c17ccL,
    0x8126ea4fL,
    0xabeb9366L,
    0x4efc50e4L,
    0xd26c60eaL,
    0xa18a0375L,
    0xc0d36bbbL,
    0xc2688c06L,
    0x94562fb7L,
    0x30b4bb0eL,
    0xd302a218L,
    0x74e009afL,
    0xe6565a25L,
    0x95f51a20L,
    0x30cf73c3L,
    0x0b684a30L,
    0x08decef3L
  };
  private static final long[] SPECIAL = {
    0,
    Long.MIN_VALUE,
    Long.MAX_VALUE,
    -1,
    1,
    0x7ff0000000000000L,
    0xfff0000000000000L,
    0x7ff8000000000000L,
    0x7ff8000000000001L,
    0xfff8000000000012L,
    0x3fecccccccccccccL,
    0x3feccccccccccccdL,
    0x7fefffffffffffffL,
    0x0010000000000000L,
    0x80000000L,
    0x7fffffffL,
    0x7f800000L,
    0xff800000L,
    0x7fc00001L,
    0x7f7fffffL
  };

  private static EnumSet<TSDataType> types(TSEncoding codec) {
    return switch (codec) {
      case DBP, FASTPFOR, LECO, SIMPLE8B, SVB -> EnumSet.of(INT32, DATE, INT64, TIMESTAMP);
      case BOS, RANS8_NATIVE -> EnumSet.of(INT32, DATE, INT64, TIMESTAMP, FLOAT, DOUBLE);
      case PONGO -> EnumSet.of(INT64, TIMESTAMP, DOUBLE);
      default -> EnumSet.of(DOUBLE);
    };
  }

  private static Encoder encoder(TSEncoding codec, TSDataType type) {
    return TSEncodingBuilder.getEncodingBuilder(codec).getEncoder(type);
  }

  @Test
  public void numericEncodingsCannotReplaceTheTimeAxis() {
    TSFileConfig config = new TSFileConfig();
    config.setTimeEncoder("PLAIN");
    for (TSEncoding encoding : CODECS) {
      assertThrows(IllegalArgumentException.class, () -> config.setTimeEncoder(encoding.name()));
      assertEquals("PLAIN", config.getTimeEncoder());
    }
    MeasurementSchema time = new MeasurementSchema("", INT64, DBP, CompressionType.UNCOMPRESSED);
    assertThrows(
        IllegalArgumentException.class,
        () -> new AlignedChunkWriterImpl(time, Collections.emptyList()));
    assertThrows(
        IllegalArgumentException.class,
        () -> new TimeChunkWriter("", CompressionType.UNCOMPRESSED, SVB, null));
    Encoder value = encoder(DBP, INT64);
    assertThrows(
        IllegalArgumentException.class,
        () -> new TimeChunkWriter("", CompressionType.UNCOMPRESSED, TSEncoding.PLAIN, value));
    assertThrows(IllegalArgumentException.class, () -> new PageWriter().setTimeEncoder(value));
    assertThrows(IllegalArgumentException.class, () -> new TimePageWriter(value, null));
    new TimeChunkWriter("", CompressionType.UNCOMPRESSED, TSEncoding.PLAIN, null);
    config.setTimeEncoder("TS_2DIFF");
    assertEquals("TS_2DIFF", config.getTimeEncoder());
  }

  @Test
  public void signedLimbMappingAndIllegalFlag() throws IOException {
    for (TSEncoding codec : new TSEncoding[] {FASTPFOR, SIMPLE8B}) {
      for (TSDataType type : new TSDataType[] {INT32, DATE, INT64, TIMESTAMP}) {
        long[] values = new long[1024];
        for (int i = 0; i < values.length; i++) {
          values[i] = i % 97 == 0 ? 1_000_000 : i % 11 - 5;
        }
        Encoder enc = encoder(codec, type);
        Decoder dec = Decoder.getDecoderByType(codec, type);
        byte[] mapped = encode(enc, type, values);
        assertEquals(0, mapped[1]);
        assertEquals(1, mapped[6]);
        assertTrue(mapped.length < 1024);
        check(dec, type, values, mapped);
        mapped[6] = 2;
        dec.reset();
        assertThrows(TsFileDecodingException.class, () -> read(dec, ByteBuffer.wrap(mapped), type));
        for (int i = 0; i < values.length; i++) {
          values[i] = i % 11;
        }
        byte[] direct = encode(enc, type, values);
        assertEquals(0, direct[1]);
        assertEquals(0, direct[6]);
        check(dec, type, values, direct);
        if (type == INT32 || type == DATE) {
          // INT32_MIN needs 32 bits with or without ZigZag. The two candidates tie.
          Arrays.fill(values, 0);
          values[121] = Integer.MIN_VALUE;
          byte[] tie = encode(enc, type, values);
          assertEquals(0, tie[1]);
          assertEquals(0, tie[6]);
          check(dec, type, values, tie);
        }
      }
    }
  }

  @Test
  public void signedInt32AdaptiveWordsCrossZero() throws IOException {
    for (TSEncoding codec : new TSEncoding[] {BOS, RANS8_NATIVE}) {
      for (TSDataType type : new TSDataType[] {INT32, DATE}) {
        long[] values = new long[1024];
        for (int i = 0; i < values.length; ++i) {
          values[i] = (i & 1) == 0 ? -i - 1 : i;
        }
        byte[] block = encode(encoder(codec, type), type, values);
        assertEquals(0, block[1]);
        assertEquals(0, block[6]);
        assertTrue(block.length < 2048);
        CRC32 crc = new CRC32();
        crc.update(block);
        assertEquals(codec == BOS ? 0xaae44d40L : 0x5dbaa296L, crc.getValue());
        Decoder dec = Decoder.getDecoderByType(codec, type);
        check(dec, type, values, block);
        // A non-canonical 64-bit representation of -1 must not be silently narrowed.
        Arrays.fill(values, 0xffff_ffffL);
        byte[] invalid = encode(encoder(codec, INT64), INT64, values);
        assertEquals(0, invalid[1]);
        dec.reset();
        assertThrows(
            TsFileDecodingException.class, () -> read(dec, ByteBuffer.wrap(invalid), type));
      }
    }
  }

  @Test
  public void wireIdsAndTypeContracts() {
    int pairs = 0;
    for (int id = 0; id < CODECS.length; id++) {
      TSEncoding codec = CODECS[id];
      assertEquals(id + 16, codec.serialize());
      assertEquals(codec, TSEncoding.deserialize((byte) (16 + id)));
      for (TSDataType type : TSEncoding.TYPE_SUPPORTED_ENCODINGS.keySet()) {
        boolean allowed = types(codec).contains(type);
        assertEquals(codec + " " + type, allowed, codec.isSupported(type));
        if (allowed) {
          pairs++;
          assertEquals(codec, encoder(codec, type).getType());
          assertEquals(codec, Decoder.getDecoderByType(codec, type).getType());
        } else {
          assertThrows(UnSupportedDataTypeException.class, () -> encoder(codec, type));
          assertThrows(TsFileDecodingException.class, () -> Decoder.getDecoderByType(codec, type));
        }
      }
    }
    assertEquals(45, pairs);
    assertThrows(IllegalArgumentException.class, () -> TSEncoding.deserialize((byte) 34));
    assertThrows(
        TsFileEncodingException.class,
        () -> encoder(DBP, INT64).encode(1.5, new ByteArrayOutputStream()));
    assertThrows(
        TsFileDecodingException.class,
        () -> Decoder.getDecoderByType(ELF, DOUBLE).readLong(ByteBuffer.allocate(0)));
  }

  private static long sample(TSDataType type, int i) {
    return switch (type) {
      case DOUBLE -> Double.doubleToRawLongBits((i % 40 - 20) / 100.0);
      case FLOAT -> Integer.toUnsignedLong(Float.floatToRawIntBits((i % 40 - 20) / 100.0f));
      default -> i % 40;
    };
  }

  private static long normalized(TSDataType type, long word) {
    return type == INT32 || type == FLOAT || type == DATE ? word & 0xffffffffL : word;
  }

  private static void add(Encoder enc, ByteArrayOutputStream out, TSDataType type, long word) {
    switch (type) {
      case INT32, DATE -> enc.encode((int) word, out);
      case INT64, TIMESTAMP -> enc.encode(word, out);
      case FLOAT -> enc.encode(Float.intBitsToFloat((int) word), out);
      case DOUBLE -> enc.encode(Double.longBitsToDouble(word), out);
      default -> throw new AssertionError(type);
    }
  }

  private static long read(Decoder dec, ByteBuffer in, TSDataType type) {
    return switch (type) {
      case INT32, DATE -> Integer.toUnsignedLong(dec.readInt(in));
      case INT64, TIMESTAMP -> dec.readLong(in);
      case FLOAT -> Integer.toUnsignedLong(Float.floatToRawIntBits(dec.readFloat(in)));
      case DOUBLE -> Double.doubleToRawLongBits(dec.readDouble(in));
      default -> throw new AssertionError(type);
    };
  }

  private static byte[] encode(Encoder enc, TSDataType type, long[] words) throws IOException {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    for (long word : words) {
      add(enc, out, type, word);
    }
    long upper = out.size() + enc.getMaxByteSize();
    enc.flush(out);
    assertTrue(out.size() <= upper);
    assertTrue(enc.getMaxByteSize() >= Math.min(words.length, 1024) * Long.BYTES);
    int size = out.size();
    enc.flush(out);
    assertEquals(size, out.size());
    return out.toByteArray();
  }

  private static void check(Decoder dec, TSDataType type, long[] words, byte[] bytes)
      throws IOException {
    // Unaligned, direct and read-only. The codec must leave byte order alone.
    ByteBuffer in =
        ByteBuffer.allocateDirect(bytes.length + 5)
            .position(3)
            .put(bytes)
            .flip()
            .position(3)
            .asReadOnlyBuffer();
    dec.reset();
    for (int i = 0; i < words.length; i++) {
      assertTrue(dec.hasNext(in));
      assertEquals(normalized(type, words[i]), read(dec, in, type));
    }
    assertFalse(dec.hasNext(in));
    assertFalse(in.hasRemaining());
    assertEquals(ByteOrder.BIG_ENDIAN, in.order());
    assertThrows(TsFileDecodingException.class, () -> read(dec, in, type));
  }

  @Test
  public void exactRoundTripsAtBlockBoundariesAndReuse() throws IOException {
    int[] counts = {
      0, 1, 2, 7, 8, 9, 31, 32, 39, 40, 41, 63, 64, 65, 127, 128, 129, 239, 240, 241, 255, 256, 257,
      511, 512, 513, 1023, 1024, 1025, 2049
    };
    for (TSEncoding codec : CODECS) {
      for (TSDataType type : types(codec)) {
        Encoder enc = encoder(codec, type);
        Decoder dec = Decoder.getDecoderByType(codec, type);
        for (int n : counts) {
          long[] words = new long[n];
          for (int i = 0; i < n; i++) {
            words[i] = i < SPECIAL.length ? SPECIAL[i] : sample(type, i);
          }
          byte[] bytes = encode(enc, type, words);
          check(dec, type, words, bytes);
          if (n == 0) {
            assertEquals(0, bytes.length);
          }
        }
        // Discard the rest of a partially consumed page and reuse the decoder.
        long[] first = {sample(type, 2), sample(type, 3)};
        ByteBuffer page = ByteBuffer.wrap(encode(enc, type, first));
        assertEquals(first[0], read(dec, page, type));
        long[] second = {sample(type, 4)};
        check(dec, type, second, encode(enc, type, second));
      }
    }
  }

  @Test
  public void wireFingerprintsAndRawFallback() throws IOException {
    Random noise = new Random(913);
    for (int k = 0; k < CODECS.length; k++) {
      TSEncoding codec = CODECS[k];
      TSDataType type = k < 5 ? INT64 : DOUBLE;
      long[] words = new long[1024];
      for (int i = 0; i < words.length; i++) {
        words[i] = sample(type, i);
      }
      Encoder enc = encoder(codec, type);
      byte[] bytes = encode(enc, type, words);
      assertEquals(codec.name(), 0, bytes[1]);
      CRC32 crc = new CRC32();
      crc.update(bytes);
      assertEquals(codec.name(), CRC[k], crc.getValue());
      for (int i = 0; i < words.length; i++) {
        words[i] = noise.nextLong();
      }
      bytes = encode(enc, type, words);
      assertEquals(codec.name(), 1, bytes[1]);
      assertEquals(6 + words.length * 8, bytes.length);
      check(Decoder.getDecoderByType(codec, type), type, words, bytes);
    }
  }

  @Test
  public void sparseExceptionsAndWidePredictions() throws IOException {
    for (TSEncoding codec : CODECS) {
      for (TSDataType type : types(codec)) {
        Encoder enc = encoder(codec, type);
        Decoder dec = Decoder.getDecoderByType(codec, type);
        long[] words = new long[1024];
        for (int i = 0; i < words.length; i++) {
          words[i] =
              switch (type) {
                case DOUBLE, FLOAT -> sample(type, i);
                default -> i + 1;
              };
        }
        words[117] = type == DOUBLE ? 0x7ff8000000000001L : 0x7fffffff;
        // Keep one complete 512-value LeCo group free of outliers. If both groups
        // need a full-width residual the correct size decision is raw storage.
        words[419] = type == DOUBLE ? 0x3fecccccccccccccL : 0x80000000L;
        byte[] data = encode(enc, type, words);
        assertEquals(codec + " " + type, 0, data[1]);
        check(dec, type, words, data);
      }
    }
  }

  @Test
  public void roundTripAfterRepeatedBlockCompilation() throws IOException {
    // Exercise the hot loops at a scale where JDK 17 can compile them with C2.
    // A combined reduction in FPCMP_S used to crash SuperWord during a large write.
    for (TSEncoding codec : CODECS) {
      for (TSDataType type : types(codec)) {
        int blocks = codec == FPCMP_S ? 5000 : 32;
        long[] words = new long[blocks * NumericBlock.CAPACITY + 1];
        for (int i = 0; i < words.length; i++) {
          words[i] = i % 509 == 0 ? SPECIAL[i % SPECIAL.length] : sample(type, i);
        }
        byte[] data = encode(encoder(codec, type), type, words);
        check(Decoder.getDecoderByType(codec, type), type, words, data);
      }
    }
  }

  @Test
  public void retainedBufferDoesNotSealTheNextPageOnItsFirstValue() {
    TSFileConfig config = TSFileDescriptor.getInstance().getConfig();
    int pageSize = config.getPageSizeInByte();
    try {
      config.setPageSizeInByte(4096);
      ChunkWriterImpl writer =
          new ChunkWriterImpl(
              new MeasurementSchema("counter", INT64, DBP, CompressionType.UNCOMPRESSED));
      for (int i = 0; i < NumericBlock.CAPACITY; i++) {
        writer.write(i, (long) i);
      }
      writer.sealCurrentPage();
      assertEquals(1, writer.getNumOfPages());
      writer.write(NumericBlock.CAPACITY, 42L);
      assertEquals(1, writer.getNumOfPages());
      assertEquals(1, writer.getPageWriter().getPointNumber());
      assertTrue(writer.getPageWriter().estimateMaxMemSize() >= NumericBlock.CAPACITY * Long.BYTES);
    } finally {
      config.setPageSizeInByte(pageSize);
    }
  }

  @Test
  public void exactDecimalLimitsAndByteBoundaries() {
    assertEquals(-1, Decimal.places(1_700_000_000_000L));
    assertEquals(-1, Decimal.places(Double.doubleToRawLongBits(Math.nextDown(1e-16))));
    assertEquals(16, Decimal.places(Double.doubleToRawLongBits(1e-16)));
    assertEquals(16, Decimal.places(Double.doubleToRawLongBits(-1e-16)));
    assertEquals(-1, Decimal.places(Double.doubleToRawLongBits(0x1.0p53)));
    for (int offset = 0; offset < 8; offset++) {
      BitOutput out = new BitOutput(1);
      out.put(0, offset);
      for (int i = 0; i < 256; i++) {
        out.octet(i);
      }
      BitInput in = new BitInput(out.bytes());
      assertEquals(0, in.get(offset));
      for (int i = 0; i < 256; i++) {
        assertEquals(i, in.octet());
      }
      in.finish();
      assertThrows(TsFileDecodingException.class, in::octet);
    }
  }

  @Test
  public void entropyBudgetNeverDiscardsAnEqualSizeCandidate() {
    Random random = new Random(8760);
    for (int count : new int[] {1, 8, 63, 64, 127, 128, 129, 511, 1024}) {
      for (int width : new int[] {0, 1, 5, 16, 32, 63, 64}) {
        long[] words = new long[count];
        for (int i = 0; i < count; i++) {
          words[i] = width == 0 ? 0 : random.nextLong() >>> (64 - width);
        }
        BitOutput reference = new BitOutput(1);
        assertTrue(Rans8.encode(words, reference, Integer.MAX_VALUE));
        BitOutput exact = new BitOutput(1);
        assertTrue(Rans8.encode(words, exact, reference.size()));
        assertArrayEquals(reference.bytes(), exact.bytes());
        assertFalse(Rans8.encode(words, new BitOutput(1), reference.size() - 1));
      }
    }
  }

  @Test
  public void nativeEntropyAndRationalPaths() throws IOException {
    long[] x = new long[1024];
    for (int i = 0; i < x.length; i++) {
      x[i] = i % 4 == 0 ? 0 : (i * 1021 + 1) % 7;
    }
    byte[] data = encode(encoder(RANS8_NATIVE, INT64), INT64, x);
    assertEquals(0, data[1]);
    assertEquals(128, Byte.toUnsignedInt(data[10]));
    check(Decoder.getDecoderByType(RANS8_NATIVE, INT64), INT64, x, data);
    for (int i = 0; i < x.length; i++) {
      x[i] = Double.doubleToRawLongBits((i % 40 - 20) / 7.0);
    }
    data = encode(encoder(RANS8_NATIVE, DOUBLE), DOUBLE, x);
    assertEquals(1, data[6]);
    assertEquals(7, data[7]);
    check(Decoder.getDecoderByType(RANS8_NATIVE, DOUBLE), DOUBLE, x, data);
  }

  @Test
  public void rejectTruncationInvalidCountsAndInvalidModes() throws IOException {
    for (TSEncoding codec : CODECS) {
      TSDataType type = types(codec).contains(DOUBLE) ? DOUBLE : INT64;
      Decoder dec = Decoder.getDecoderByType(codec, type);
      long[] words = new long[1024];
      for (int i = 0; i < words.length; i++) {
        words[i] = sample(type, i);
      }
      byte[] valid = encode(encoder(codec, type), type, words);
      for (int size : new int[] {0, 1, 5, 6, valid.length - 1}) {
        ByteBuffer truncated = ByteBuffer.wrap(valid, 0, size);
        assertThrows(TsFileDecodingException.class, () -> read(dec, truncated, type));
        assertEquals(0, truncated.position());
      }
      for (int index : new int[] {0, 1, 3, 5}) {
        byte[] invalid = valid.clone();
        invalid[index] = (byte) 255;
        assertThrows(
            TsFileDecodingException.class, () -> read(dec, ByteBuffer.wrap(invalid), type));
      }
      // A valid outer length must not let a short internal stream consume the next block.
      byte[] shortBody = Arrays.copyOf(valid, valid.length - 1);
      ByteBuffer.wrap(shortBody)
          .order(ByteOrder.LITTLE_ENDIAN)
          .putShort(4, (short) (shortBody.length - 6));
      assertThrows(
          TsFileDecodingException.class, () -> read(dec, ByteBuffer.wrap(shortBody), type));
      check(dec, type, words, valid);
    }
  }
}
