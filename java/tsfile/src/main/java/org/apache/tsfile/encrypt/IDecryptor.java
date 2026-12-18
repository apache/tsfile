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

package org.apache.tsfile.encrypt;

import org.apache.tsfile.exception.encrypt.EncryptException;
import org.apache.tsfile.file.metadata.enums.EncryptionType;
import org.apache.tsfile.i18n.Messages;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.InvocationTargetException;

/** Decrypts page data for page AEAD providers and legacy readers. */
public interface IDecryptor {

  static final Logger logger = LoggerFactory.getLogger(IDecryptor.class);

  static IDecryptor getDecryptor(String type, byte[] key) {
    try {
      String className = EncryptUtils.getEncryptClass(type);
      if (IEncrypt.encryptMap.containsKey(className)) {
        return ((IEncrypt) IEncrypt.encryptMap.get(className).newInstance(key)).getDecryptor();
      }
      Class<? extends IEncrypt> encryptClass = EncryptUtils.loadEncryptClass(type);
      java.lang.reflect.Constructor<? extends IEncrypt> constructor =
          encryptClass.getDeclaredConstructor(byte[].class);
      IEncrypt.encryptMap.put(className, constructor);
      return constructor.newInstance(key).getDecryptor();
    } catch (ClassNotFoundException e) {
      throw new EncryptException(
          Messages.format("error.encrypt.decryptor_class_not_found", type), e);
    } catch (NoSuchMethodException e) {
      throw new EncryptException(
          Messages.format("error.encrypt.decryptor_no_constructor", type), e);
    } catch (InvocationTargetException | InstantiationException | IllegalAccessException e) {
      throw new EncryptException(
          Messages.format("error.encrypt.decryptor_instantiation_failed", type), e);
    }
  }

  static IDecryptor getDecryptor(EncryptParameter encryptParam) {
    if (encryptParam == null) {
      return getDecryptor("org.apache.tsfile.encrypt.UNENCRYPTED", null);
    }
    if (encryptParam.isTdePageAead()) {
      return EncryptUtils.getEncrypt(encryptParam).getDecryptor();
    }
    String type = encryptParam.getType();
    byte[] key = encryptParam.getKey();
    return getDecryptor(type, key);
  }

  byte[] decrypt(byte[] data);

  byte[] decrypt(byte[] data, int offset, int size);

  default byte[] decryptPage(
      byte[] data, int offset, int size, PageCryptoContext pageCryptoContext) {
    throw new EncryptException(
        Messages.format("error.encrypt.page_aead_decrypt_unsupported", getClass().getName()));
  }

  EncryptionType getEncryptionType();
}
