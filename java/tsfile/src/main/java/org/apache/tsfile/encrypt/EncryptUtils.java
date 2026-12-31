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

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.exception.encrypt.EncryptException;
import org.apache.tsfile.i18n.Messages;

import java.lang.reflect.InvocationTargetException;

public class EncryptUtils {

  private static final String encryptClassPrefix = "org.apache.tsfile.encrypt.";

  private static final int MAX_SECOND_KEY_LENGTH = 1024;

  private static final int MAX_SECOND_KEY_STRING_LENGTH = MAX_SECOND_KEY_LENGTH * 5;

  public static String getEncryptClass(String encryptType) {
    if (encryptType == null || encryptType.isEmpty()) {
      throw new EncryptException(
          Messages.format("error.encrypt.type_not_supported", String.valueOf(encryptType)));
    }
    // Fully qualified names also identify custom implementations outside the TsFile package.
    // loadEncryptClass validates the interface before any implementation is initialized.
    return IEncrypt.encryptTypeToClassMap.computeIfAbsent(
        encryptType, type -> type.contains(".") ? type : encryptClassPrefix + type);
  }

  static Class<? extends IEncrypt> loadEncryptClass(String encryptType)
      throws ClassNotFoundException {
    Class<?> encryptClass =
        Class.forName(getEncryptClass(encryptType), false, EncryptUtils.class.getClassLoader());
    if (!IEncrypt.class.isAssignableFrom(encryptClass)) {
      throw new EncryptException(Messages.format("error.encrypt.type_not_supported", encryptType));
    }
    return encryptClass.asSubclass(IEncrypt.class);
  }

  public static byte[] hexStringToByteArray(String hexString) {
    int len = hexString.length();
    byte[] byteArray = new byte[len / 2];

    for (int i = 0; i < len; i += 2) {
      byteArray[i / 2] =
          (byte)
              ((Character.digit(hexString.charAt(i), 16) << 4)
                  + Character.digit(hexString.charAt(i + 1), 16));
    }

    return byteArray;
  }

  public static String byteArrayToHexString(byte[] bytes) {
    StringBuilder sb = new StringBuilder();

    for (byte b : bytes) {
      sb.append(String.format("%02X", b));
    }

    return sb.toString();
  }

  /** Default context for readers and writers without an explicit file parameter. */
  public static EncryptParameter getEncryptParameter() {
    // Each owner may close its own descriptor.
    return new EncryptParameter(UNENCRYPTED.class.getName(), null);
  }

  /**
   * @deprecated Pass a page AEAD parameter directly to the writer.
   */
  @Deprecated
  public static EncryptParameter getEncryptParameter(EncryptParameter param) {
    EncryptParameter.requireWritable(param);
    return param != null && param.isTdePageAead() ? param : getEncryptParameter();
  }

  /**
   * @deprecated Global encryption settings are no longer used.
   */
  @Deprecated
  public static EncryptParameter getEncryptParameter(TSFileConfig conf) {
    return getEncryptParameter();
  }

  /**
   * @deprecated Global encryption settings are no longer used.
   */
  @Deprecated
  public static IEncrypt getEncrypt() {
    return new UNENCRYPTED(null);
  }

  public static IEncrypt getEncrypt(EncryptParameter encryptParameter) {
    if (encryptParameter == null) {
      return getEncrypt("org.apache.tsfile.encrypt.UNENCRYPTED", null);
    }
    if (encryptParameter.isTdePageAead()) {
      return encryptParameter.getOrCreateFileEncrypt();
    }
    return getEncrypt(encryptParameter.getType(), encryptParameter.getKey());
  }

  public static IEncrypt getEncrypt(String encryptType, byte[] dataEncryptKey) {
    try {
      String className = getEncryptClass(encryptType);
      if (IEncrypt.encryptMap.containsKey(className)) {
        return ((IEncrypt) IEncrypt.encryptMap.get(className).newInstance(dataEncryptKey));
      }
      Class<? extends IEncrypt> encryptTypeClass = loadEncryptClass(encryptType);
      java.lang.reflect.Constructor<? extends IEncrypt> constructor =
          encryptTypeClass.getDeclaredConstructor(byte[].class);
      IEncrypt.encryptMap.put(className, constructor);
      return constructor.newInstance(dataEncryptKey);
    } catch (ClassNotFoundException e) {
      throw new EncryptException(
          Messages.format("error.encrypt.encrypt_class_not_found", encryptType), e);
    } catch (NoSuchMethodException e) {
      throw new EncryptException(
          Messages.format("error.encrypt.encrypt_no_constructor", encryptType), e);
    } catch (InvocationTargetException | InstantiationException | IllegalAccessException e) {
      throw new EncryptException(
          Messages.format("error.encrypt.encrypt_instantiation_failed", encryptType), e);
    }
  }

  /**
   * @deprecated Global encryption settings are no longer used.
   */
  @Deprecated
  public static IEncrypt getEncrypt(TSFileConfig conf) {
    return getEncrypt();
  }

  public static byte[] getSecondKeyFromStr(String str) {
    if (str == null) {
      throw new EncryptException(Messages.get("error.encrypt.key_null"));
    }
    validateSecondKeyStringLength(str.length());
    String[] strArray = str.split(",", MAX_SECOND_KEY_LENGTH + 1);
    if (strArray.length > MAX_SECOND_KEY_LENGTH) {
      throw new EncryptException(
          Messages.format("error.encrypt.key_too_long", MAX_SECOND_KEY_LENGTH));
    }
    byte[] key = new byte[strArray.length];
    for (int i = 0; i < strArray.length; i++) {
      key[i] = Byte.parseByte(strArray[i]);
    }
    return key;
  }

  public static void validateSecondKeyStringLength(int length) {
    if (length < 0 || length > MAX_SECOND_KEY_STRING_LENGTH) {
      throw new EncryptException(
          Messages.format("error.encrypt.key_too_long", MAX_SECOND_KEY_LENGTH));
    }
  }
}
