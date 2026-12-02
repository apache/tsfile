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

import java.io.Serializable;
import java.lang.ref.WeakReference;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

import static org.apache.tsfile.utils.RamUsageEstimator.shallowSizeOfInstance;
import static org.apache.tsfile.utils.RamUsageEstimator.sizeOf;

/**
 * Override compareTo() and equals() function to Binary class. This class is used to accept Java
 * String type
 */
public class Binary implements Comparable<Binary>, Serializable, Accountable {

  private static final long INSTANCE_SIZE = shallowSizeOfInstance(Binary.class);
  private static final long serialVersionUID = 6394197743397020735L;
  private static final long WEAK_REFERENCE_INSTANCE_SIZE =
      shallowSizeOfInstance(WeakReference.class);
  public static final Binary EMPTY_VALUE = new Binary(new byte[0]);

  private byte[] values;
  private transient WeakReference<ValuesModificationListener>[] valuesModificationListeners;
  private transient int valuesModificationListenerCount;

  /** if the bytes v is modified, the modification is visible to this binary. */
  public Binary(byte[] v) {
    this.values = v;
  }

  public Binary(String s, Charset charset) {
    this.values = (s == null) ? null : s.getBytes(charset);
  }

  @Override
  public int compareTo(Binary other) {
    if (other == null) {
      if (this.values == null) {
        return 0;
      } else {
        return 1;
      }
    }

    // copied from StringLatin1.compareT0
    int len1 = getLength();
    int len2 = other.getLength();
    int lim = Math.min(len1, len2);
    for (int k = 0; k < lim; k++) {
      if (this.values[k] != other.values[k]) {
        return getChar(values, k) - getChar(other.values, k);
      }
    }
    return len1 - len2;
  }

  // avoid overflow
  private char getChar(byte[] val, int index) {
    return (char) (val[index] & 0xff);
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    Binary binary = (Binary) o;
    return Arrays.equals(values, binary.values);
  }

  @Override
  public int hashCode() {
    return Arrays.hashCode(values);
  }

  /**
   * get length.
   *
   * @return length
   */
  public int getLength() {
    if (this.values == null) {
      return -1;
    }
    return this.values.length;
  }

  public String getStringValue(Charset charset) {
    return new String(this.values, charset);
  }

  @Override
  public String toString() {
    if (values == null) {
      return null;
    }
    // use UTF_8 by default since toString do not provide parameter
    return getStringValue(StandardCharsets.UTF_8);
  }

  public byte[] getValues() {
    return values;
  }

  @SuppressWarnings("unchecked")
  public synchronized void addValuesModificationListener(ValuesModificationListener listener) {
    if (listener == null) {
      throw new NullPointerException("listener");
    }
    compactValuesModificationListeners();
    for (int i = 0; i < valuesModificationListenerCount; i++) {
      if (valuesModificationListeners[i].get() == listener) {
        return;
      }
    }
    if (valuesModificationListeners == null) {
      valuesModificationListeners = new WeakReference[1];
    } else if (valuesModificationListenerCount == valuesModificationListeners.length) {
      valuesModificationListeners =
          Arrays.copyOf(valuesModificationListeners, valuesModificationListeners.length * 2);
    }
    valuesModificationListeners[valuesModificationListenerCount++] = new WeakReference<>(listener);
  }

  private synchronized ValuesModificationListener[] getValuesModificationListeners() {
    if (valuesModificationListeners == null) {
      return null;
    }
    ValuesModificationListener[] activeListeners =
        new ValuesModificationListener[valuesModificationListenerCount];
    int activeCount = 0;
    for (int i = 0; i < valuesModificationListenerCount; i++) {
      WeakReference<ValuesModificationListener> reference = valuesModificationListeners[i];
      ValuesModificationListener listener = reference.get();
      if (listener != null) {
        valuesModificationListeners[activeCount] = reference;
        activeListeners[activeCount++] = listener;
      }
    }
    Arrays.fill(valuesModificationListeners, activeCount, valuesModificationListenerCount, null);
    valuesModificationListenerCount = activeCount;
    return activeCount == 0 ? null : Arrays.copyOf(activeListeners, activeCount);
  }

  private void compactValuesModificationListeners() {
    if (valuesModificationListeners == null) {
      return;
    }
    int activeCount = 0;
    for (int i = 0; i < valuesModificationListenerCount; i++) {
      WeakReference<ValuesModificationListener> reference = valuesModificationListeners[i];
      if (reference.get() != null) {
        valuesModificationListeners[activeCount++] = reference;
      }
    }
    Arrays.fill(valuesModificationListeners, activeCount, valuesModificationListenerCount, null);
    valuesModificationListenerCount = activeCount;
  }

  public void setValues(byte[] values) {
    if (this.values == values) {
      return;
    }
    this.values = values;
    ValuesModificationListener[] listeners = getValuesModificationListeners();
    if (listeners != null) {
      for (ValuesModificationListener listener : listeners) {
        listener.onValuesModified(this);
      }
    }
  }

  public interface ValuesModificationListener {
    void onValuesModified(Binary binary);
  }

  @Override
  public long ramBytesUsed() {
    synchronized (this) {
      long retainedSize = INSTANCE_SIZE + sizeOf(values);
      if (valuesModificationListeners != null) {
        retainedSize += RamUsageEstimator.shallowSizeOf(valuesModificationListeners);
        retainedSize += valuesModificationListenerCount * WEAK_REFERENCE_INSTANCE_SIZE;
      }
      return retainedSize;
    }
  }
}
