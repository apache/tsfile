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
package org.apache.tsfile.common.conf;

import org.apache.tsfile.common.constant.TsFileConstant;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.exception.encrypt.EncryptException;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;

import com.github.luben.zstd.Zstd;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.util.Properties;

public class TSFileDescriptorTest {

  @Rule public TemporaryFolder tempFolder = new TemporaryFolder();

  private TSFileConfig tsFileConfig1;
  private TSFileConfig tsFileConfig2;

  @BeforeClass
  public static void setUpClass() {
    // System.setProperty(TsFileConstant.TSFILE_CONF, configDirectory); in the setUp method may
    // cause the other tests getting a polluted TSFileDescriptor instance in a concurrent
    // environment.
    TSFileDescriptor.getInstance();
  }

  @Before
  public void setUp() throws IOException {
    File file = tempFolder.newFile(TSFileConfig.CONFIG_FILE_NAME);
    try (FileWriter writer = new FileWriter(file)) {
      writer.write("page_size_in_byte=1234\n");
      writer.write("max_string_length=bad\n");
      writer.write("float_precision=4\n");
      writer.write("zstd_compression_level=5\n");
      writer.write("batch_size=100\n");
      writer.write("encrypt_type=example.LegacyCipher\n");
    }
    String configDirectory = tempFolder.getRoot().getAbsolutePath();

    String originalProperty = System.getProperty(TsFileConstant.TSFILE_CONF);
    System.setProperty(TsFileConstant.TSFILE_CONF, configDirectory);
    this.tsFileConfig1 = new TSFileConfig();
    this.tsFileConfig2 = new TSFileDescriptor().getConfig();
    if (originalProperty == null) {
      System.clearProperty(TsFileConstant.TSFILE_CONF);
    } else {
      System.setProperty(TsFileConstant.TSFILE_CONF, originalProperty);
    }
  }

  @Test
  public void testGetInstanceOverWriteFromFile() {

    Assert.assertEquals(65536, tsFileConfig1.getPageSizeInByte());
    Assert.assertEquals(1234, tsFileConfig2.getPageSizeInByte());

    Assert.assertEquals(2, tsFileConfig1.getFloatPrecision());
    Assert.assertEquals(4, tsFileConfig2.getFloatPrecision());

    Assert.assertEquals(22, tsFileConfig1.getZstdCompressionLevel());
    Assert.assertEquals(5, tsFileConfig2.getZstdCompressionLevel());

    Assert.assertEquals(1000, tsFileConfig1.getBatchSize());
    Assert.assertEquals(100, tsFileConfig2.getBatchSize());

    Assert.assertEquals(tsFileConfig1.getMaxStringLength(), tsFileConfig2.getMaxStringLength());
  }

  @Test
  public void testZstdCompressionLevelValidation() {
    TSFileDescriptor descriptor = new TSFileDescriptor();
    TSFileConfig config = descriptor.getConfig();
    Properties properties = new Properties();
    for (int level : new int[] {Zstd.minCompressionLevel(), 0, Zstd.maxCompressionLevel()}) {
      properties.setProperty("zstd_compression_level", Integer.toString(level));
      descriptor.overwriteConfigByCustomSettings(properties);
      Assert.assertEquals(level, config.getZstdCompressionLevel());
    }

    config.setZstdCompressionLevel(3);
    for (int level : new int[] {Zstd.minCompressionLevel() - 1, Zstd.maxCompressionLevel() + 1}) {
      Assert.assertThrows(
          IllegalArgumentException.class, () -> config.setZstdCompressionLevel(level));
      properties.setProperty("zstd_compression_level", Integer.toString(level));
      descriptor.overwriteConfigByCustomSettings(properties);
      Assert.assertEquals(3, config.getZstdCompressionLevel());
    }
  }

  @Test
  public void testLegacyEncryptionIsNotLoaded() {
    Assert.assertEquals("UNENCRYPTED", tsFileConfig2.getEncryptType());
    Assert.assertNull(tsFileConfig2.getEncryptKey());
    Assert.assertNull(tsFileConfig2.getEncryptSalt());
    tsFileConfig2.setEncryptType("org.apache.tsfile.encrypt.UNENCRYPTED");
    tsFileConfig2.setEncryptKeyFromToken("ignored");
    Assert.assertNull(tsFileConfig2.getEncryptKey());
    Assert.assertThrows(
        EncryptException.class, () -> tsFileConfig2.setEncryptType("example.LegacyCipher"));
  }

  @Test
  public void testRetiredEncryptTypeIsIgnoredOnReload() {
    TSFileDescriptor descriptor = new TSFileDescriptor();
    Properties properties = new Properties();
    properties.setProperty("batch_size", "123");
    for (String value : new String[] {"", "UNENCRYPTED", "example.LegacyCipher"}) {
      properties.setProperty("encrypt_type", value);
      descriptor.overwriteConfigByCustomSettings(properties);
      Assert.assertEquals("UNENCRYPTED", descriptor.getConfig().getEncryptType());
      Assert.assertNull(descriptor.getConfig().getEncryptKey());
      Assert.assertEquals(123, descriptor.getConfig().getBatchSize());
    }
  }

  @Test
  public void testGetValueEncoder() {
    tsFileConfig1.setBooleanEncoding(TSEncoding.PLAIN.name());
    tsFileConfig1.setInt32Encoding(TSEncoding.RLE.name());
    tsFileConfig1.setInt64Encoding(TSEncoding.GORILLA.name());
    tsFileConfig1.setFloatEncoding(TSEncoding.TS_2DIFF.name());
    tsFileConfig1.setDoubleEncoding(TSEncoding.RLE.name());
    tsFileConfig1.setTextEncoding(TSEncoding.DICTIONARY.name());

    Assert.assertEquals(TSEncoding.PLAIN, tsFileConfig1.getValueEncoder(TSDataType.BOOLEAN));
    Assert.assertEquals(TSEncoding.RLE, tsFileConfig1.getValueEncoder(TSDataType.INT32));
    Assert.assertEquals(TSEncoding.RLE, tsFileConfig1.getValueEncoder(TSDataType.DATE));
    Assert.assertEquals(TSEncoding.GORILLA, tsFileConfig1.getValueEncoder(TSDataType.INT64));
    Assert.assertEquals(TSEncoding.GORILLA, tsFileConfig1.getValueEncoder(TSDataType.TIMESTAMP));
    Assert.assertEquals(TSEncoding.TS_2DIFF, tsFileConfig1.getValueEncoder(TSDataType.FLOAT));
    Assert.assertEquals(TSEncoding.RLE, tsFileConfig1.getValueEncoder(TSDataType.DOUBLE));
    Assert.assertEquals(TSEncoding.DICTIONARY, tsFileConfig1.getValueEncoder(TSDataType.TEXT));
    Assert.assertEquals(TSEncoding.DICTIONARY, tsFileConfig1.getValueEncoder(TSDataType.STRING));
    Assert.assertEquals(TSEncoding.DICTIONARY, tsFileConfig1.getValueEncoder(TSDataType.BLOB));
    Assert.assertEquals(TSEncoding.DICTIONARY, tsFileConfig1.getValueEncoder(TSDataType.OBJECT));
  }

  @Test
  public void testGetCompressor() {
    tsFileConfig1.setCompressor(CompressionType.ZSTD.name());
    Assert.assertEquals(CompressionType.ZSTD, tsFileConfig1.getCompressor(TSDataType.BOOLEAN));
    Assert.assertEquals(CompressionType.ZSTD, tsFileConfig1.getCompressor(TSDataType.INT32));
    Assert.assertEquals(CompressionType.ZSTD, tsFileConfig1.getCompressor(TSDataType.TEXT));

    tsFileConfig1.setBooleanCompression(CompressionType.UNCOMPRESSED.name());
    tsFileConfig1.setInt32Compression(CompressionType.SNAPPY.name());
    tsFileConfig1.setInt64Compression(CompressionType.GZIP.name());
    tsFileConfig1.setFloatCompression(CompressionType.LZ4.name());
    tsFileConfig1.setDoubleCompression(CompressionType.ZSTD.name());
    tsFileConfig1.setTextCompression(CompressionType.LZMA2.name());

    Assert.assertEquals(
        CompressionType.UNCOMPRESSED, tsFileConfig1.getCompressor(TSDataType.BOOLEAN));
    Assert.assertEquals(CompressionType.SNAPPY, tsFileConfig1.getCompressor(TSDataType.INT32));
    Assert.assertEquals(CompressionType.SNAPPY, tsFileConfig1.getCompressor(TSDataType.DATE));
    Assert.assertEquals(CompressionType.GZIP, tsFileConfig1.getCompressor(TSDataType.INT64));
    Assert.assertEquals(CompressionType.GZIP, tsFileConfig1.getCompressor(TSDataType.TIMESTAMP));
    Assert.assertEquals(CompressionType.LZ4, tsFileConfig1.getCompressor(TSDataType.FLOAT));
    Assert.assertEquals(CompressionType.ZSTD, tsFileConfig1.getCompressor(TSDataType.DOUBLE));
    Assert.assertEquals(CompressionType.LZMA2, tsFileConfig1.getCompressor(TSDataType.TEXT));
    Assert.assertEquals(CompressionType.LZMA2, tsFileConfig1.getCompressor(TSDataType.STRING));
    Assert.assertEquals(CompressionType.LZMA2, tsFileConfig1.getCompressor(TSDataType.BLOB));
    Assert.assertEquals(CompressionType.LZMA2, tsFileConfig1.getCompressor(TSDataType.OBJECT));

    tsFileConfig1.setInt32Compression(null);
    Assert.assertEquals(CompressionType.ZSTD, tsFileConfig1.getCompressor(TSDataType.INT32));
  }
}
