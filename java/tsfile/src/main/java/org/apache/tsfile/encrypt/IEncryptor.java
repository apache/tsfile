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

/** Encrypts page data for a file encryption provider. */
public interface IEncryptor {

  static final Logger logger = LoggerFactory.getLogger(IEncryptor.class);

  static IEncryptor getEncryptor(String type, byte[] key) {
    try {
      String className = EncryptUtils.getEncryptClass(type);
      if (IEncrypt.encryptMap.containsKey(className)) {
        return ((IEncrypt) IEncrypt.encryptMap.get(className).newInstance(key)).getEncryptor();
      }
      Class<? extends IEncrypt> encryptClass = EncryptUtils.loadEncryptClass(type);
      java.lang.reflect.Constructor<? extends IEncrypt> constructor =
          encryptClass.getDeclaredConstructor(byte[].class);
      IEncrypt.encryptMap.put(className, constructor);
      return constructor.newInstance(key).getEncryptor();
    } catch (ClassNotFoundException e) {
      throw new EncryptException(
          Messages.format("error.encrypt.encryptor_class_not_found", type), e);
    } catch (NoSuchMethodException e) {
      throw new EncryptException(
          Messages.format("error.encrypt.encryptor_no_constructor", type), e);
    } catch (InvocationTargetException | InstantiationException | IllegalAccessException e) {
      throw new EncryptException(
          Messages.format("error.encrypt.encryptor_instantiation_failed", type), e);
    }
  }

  static IEncryptor getEncryptor(EncryptParameter encryptParam) {
    if (encryptParam == null) {
      return getEncryptor("org.apache.tsfile.encrypt.UNENCRYPTED", null);
    }
    if (encryptParam.isTdePageAead()) {
      return EncryptUtils.getEncrypt(encryptParam).getEncryptor();
    }
    String type = encryptParam.getType();
    byte[] key = encryptParam.getKey();
    return getEncryptor(type, key);
  }

  byte[] encrypt(byte[] data);

  byte[] encrypt(byte[] data, int offset, int size);

  default byte[] encryptPage(
      byte[] data, int offset, int size, PageCryptoContext pageCryptoContext) {
    throw new EncryptException(
        Messages.format("error.encrypt.page_aead_encrypt_unsupported", getClass().getName()));
  }

  EncryptionType getEncryptionType();
}
