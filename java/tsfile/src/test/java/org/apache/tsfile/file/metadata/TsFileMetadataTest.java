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
package org.apache.tsfile.file.metadata;

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.compatibility.DeserializeConfig;
import org.apache.tsfile.constant.TestConstant;
import org.apache.tsfile.exception.encrypt.EncryptException;
import org.apache.tsfile.file.metadata.utils.TestHelper;
import org.apache.tsfile.file.metadata.utils.Utils;

import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;

public class TsFileMetadataTest {

  final String PATH = TestConstant.BASE_OUTPUT_PATH.concat("output1.tsfile");

  @Before
  public void setUp() {}

  @After
  public void tearDown() {
    File file = new File(PATH);
    if (file.exists()) {
      file.delete();
    }
  }

  @Test
  public void testWriteFileMetaData() {
    TsFileMetadata tsfMetaData = TestHelper.createSimpleFileMetaData();
    tsfMetaData.addProperty("encryptLevel", "0".getBytes(TSFileConfig.STRING_CHARSET));
    tsfMetaData.addProperty(
        "encryptType",
        "org.apache.tsfile.encrypt.UNENCRYPTED".getBytes(TSFileConfig.STRING_CHARSET));
    tsfMetaData.addProperty("encryptKey", "".getBytes(TSFileConfig.STRING_CHARSET));
    tsfMetaData.addProperty("d", new byte[] {0, 1, -1});
    serialized(tsfMetaData);
    TsFileMetadata readMetaData = deSerialized();
    Assert.assertTrue(Utils.isFileMetaDataEqual(tsfMetaData, readMetaData));
  }

  @Test
  public void testReadLegacyLevelOneMetadata() {
    TsFileMetadata metadata = TestHelper.createSimpleFileMetaData();
    metadata.addProperty("encryptLevel", "1".getBytes(TSFileConfig.STRING_CHARSET));
    metadata.addProperty("encryptType", "example.Legacy".getBytes(TSFileConfig.STRING_CHARSET));
    metadata.addProperty("encryptKey", "1,0,-1".getBytes(TSFileConfig.STRING_CHARSET));
    serialized(metadata);
    TsFileMetadata restored = deSerialized();
    Assert.assertEquals(1, restored.getEncryptLevel());
    Assert.assertEquals("example.Legacy", restored.getEncryptType());
    Assert.assertArrayEquals(new byte[] {1, 0, -1}, restored.getSecondKey());
  }

  @Test
  public void testRejectOversizedEncryptKeyDuringDeserialization() {
    TsFileMetadata tsfMetaData = TestHelper.createSimpleFileMetaData();
    tsfMetaData.addProperty("encryptLevel", "1".getBytes(TSFileConfig.STRING_CHARSET));
    tsfMetaData.addProperty(
        "encryptType",
        "org.apache.tsfile.encrypt.UNENCRYPTED".getBytes(TSFileConfig.STRING_CHARSET));
    tsfMetaData.addProperty("encryptKey", new byte[5121]);
    serialized(tsfMetaData);

    Assert.assertThrows(EncryptException.class, this::deSerialized);
  }

  private TsFileMetadata deSerialized() {
    FileInputStream fileInputStream = null;
    TsFileMetadata metaData = null;
    DeserializeConfig deserializeConfig = new DeserializeConfig();
    try {
      fileInputStream = new FileInputStream(new File(PATH));
      FileChannel channel = fileInputStream.getChannel();
      ByteBuffer buffer = ByteBuffer.allocate((int) channel.size());
      channel.read(buffer);
      buffer.rewind();
      metaData = TsFileMetadata.deserializeAndCacheTableSchemaMap(buffer, deserializeConfig);
      return metaData;
    } catch (IOException e) {
      e.printStackTrace();
    } finally {
      if (fileInputStream != null) {
        try {
          fileInputStream.close();
        } catch (IOException e) {
          e.printStackTrace();
        }
      }
    }
    return metaData;
  }

  private void serialized(TsFileMetadata metaData) {
    File file = new File(PATH);
    if (file.exists()) {
      file.delete();
    }
    FileOutputStream fos = null;
    try {
      fos = new FileOutputStream(file);
      metaData.serializeTo(fos);
    } catch (IOException e) {
      e.printStackTrace();
    } finally {
      if (fos != null) {
        try {
          fos.close();
        } catch (IOException e) {
          e.printStackTrace();
        }
      }
    }
  }
}
