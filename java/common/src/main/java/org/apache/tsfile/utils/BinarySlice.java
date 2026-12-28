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

import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/**
 * Zero-copy view over a slice of a larger byte array. Returned by {@link Binary#slice(byte[], int,
 * int)} so decoders can avoid copying every value out of a page.
 */
final class BinarySlice extends Binary {

  private static final long serialVersionUID = 1L;

  private byte[] array;
  private int offset;
  private int length;

  BinarySlice(byte[] array, int offset, int length) {
    super(array);
    this.array = array;
    this.offset = offset;
    this.length = length;
  }

  @Override
  public int getLength() {
    return length;
  }

  @Override
  public byte[] getValues() {
    if (array == null) {
      return null;
    }
    return Arrays.copyOfRange(array, offset, offset + length);
  }

  @Override
  public void setValues(byte[] values) {
    if (values == null) {
      this.array = null;
      this.offset = 0;
      this.length = -1;
    } else {
      this.array = values;
      this.offset = 0;
      this.length = values.length;
    }
  }

  @Override
  public String getStringValue(Charset charset) {
    return new String(array, offset, length, charset);
  }

  @Override
  public String toString() {
    if (array == null) {
      return null;
    }
    return new String(array, offset, length, StandardCharsets.UTF_8);
  }

  @Override
  public int compareTo(Binary other) {
    if (other == null) {
      return array == null ? 0 : 1;
    }
    if (other instanceof BinarySlice slice) {
      int len1 = length;
      int len2 = slice.length;
      if (len1 < 0 || len2 < 0) {
        return len1 - len2;
      }
      int lim = Math.min(len1, len2);
      for (int k = 0; k < lim; k++) {
        int left = array[offset + k] & 0xFF;
        int right = slice.array[slice.offset + k] & 0xFF;
        if (left != right) {
          return left - right;
        }
      }
      return len1 - len2;
    }
    byte[] otherValues = other.getValues();
    int len1 = length;
    int len2 = otherValues == null ? -1 : otherValues.length;
    if (len1 < 0 || len2 < 0) {
      return len1 - len2;
    }
    int lim = Math.min(len1, len2);
    for (int k = 0; k < lim; k++) {
      int left = array[offset + k] & 0xFF;
      int right = otherValues[k] & 0xFF;
      if (left != right) {
        return left - right;
      }
    }
    return len1 - len2;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof Binary other)) {
      return false;
    }
    int len = length;
    if (len != other.getLength()) {
      return false;
    }
    if (len < 0) {
      return true;
    }
    if (len == 0) {
      return true;
    }
    if (other instanceof BinarySlice slice) {
      return Arrays.equals(
          array, offset, offset + len, slice.array, slice.offset, slice.offset + len);
    }
    byte[] otherValues = other.getValues();
    return otherValues != null && Arrays.equals(array, offset, offset + len, otherValues, 0, len);
  }

  @Override
  public int hashCode() {
    if (array == null) {
      return 0;
    }
    int result = 1;
    for (int i = offset, end = offset + length; i < end; i++) {
      result = 31 * result + array[i];
    }
    return result;
  }

  @Override
  public long ramBytesUsed() {
    // The backing array may be shared by many views; account for this object plus its view span.
    return RamUsageEstimator.shallowSizeOfInstance(BinarySlice.class) + (length < 0 ? 0 : length);
  }

  private Object writeReplace() {
    // Never serialize the whole backing page; serialize the visible value instead.
    return new Binary(getValues());
  }
}
