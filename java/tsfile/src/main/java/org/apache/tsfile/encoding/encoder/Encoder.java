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
package org.apache.tsfile.encoding.encoder;

import org.apache.tsfile.exception.encoding.TsFileEncodingException;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.i18n.Messages;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.math.BigDecimal;

/**
 * This class is the parent class of all Encoders. Every encoder has a specific {@code
 * <encoderType>} which represents the type of this encoder
 */
public abstract class Encoder {

  public static final String MAX_STRING_LENGTH = "max_string_length";
  public static final String MAX_POINT_NUMBER = "max_point_number";

  private TSEncoding type;

  public void setType(TSEncoding type) {
    this.type = type;
  }

  public TSEncoding getType() {
    return type;
  }

  public Encoder(TSEncoding type) {
    this.type = type;
  }

  public void encode(boolean value, ByteArrayOutputStream out) {
    throw new TsFileEncodingException(
        Messages.format("error.encoding.encoder_method_not_supported", "boolean"));
  }

  public void encode(short value, ByteArrayOutputStream out) {
    throw new TsFileEncodingException(
        Messages.format("error.encoding.encoder_method_not_supported", "short"));
  }

  public void encode(int value, ByteArrayOutputStream out) {
    throw new TsFileEncodingException(
        Messages.format("error.encoding.encoder_method_not_supported", "int"));
  }

  public void encode(long value, ByteArrayOutputStream out) {
    throw new TsFileEncodingException(
        Messages.format("error.encoding.encoder_method_not_supported", "long"));
  }

  public void encode(float value, ByteArrayOutputStream out) {
    throw new TsFileEncodingException(
        Messages.format("error.encoding.encoder_method_not_supported", "float"));
  }

  public void encode(double value, ByteArrayOutputStream out) {
    throw new TsFileEncodingException(
        Messages.format("error.encoding.encoder_method_not_supported", "double"));
  }

  public void encode(Binary value, ByteArrayOutputStream out) {
    throw new TsFileEncodingException(
        Messages.format("error.encoding.encoder_method_not_supported", "Binary"));
  }

  public void encode(BigDecimal value, ByteArrayOutputStream out) {
    throw new TsFileEncodingException(
        Messages.format("error.encoding.encoder_method_not_supported", "BigDecimal"));
  }

  /**
   * Default batch encoding: loops over the primitive array and delegates to {@link #encode}. An
   * encoder that has a faster primitive batch implementation overrides the corresponding overload,
   * so callers can always use a batch method without an {@code instanceof} dispatch.
   */
  public void encodeBatch(boolean[] values, int offset, int length, ByteArrayOutputStream out) {
    for (int i = offset, end = offset + length; i < end; i++) {
      encode(values[i], out);
    }
  }

  /** See {@link #encodeBatch(boolean[], int, int, ByteArrayOutputStream)}. */
  public void encodeBatch(int[] values, int offset, int length, ByteArrayOutputStream out) {
    for (int i = offset, end = offset + length; i < end; i++) {
      encode(values[i], out);
    }
  }

  /** See {@link #encodeBatch(boolean[], int, int, ByteArrayOutputStream)}. */
  public void encodeBatch(long[] values, int offset, int length, ByteArrayOutputStream out) {
    for (int i = offset, end = offset + length; i < end; i++) {
      encode(values[i], out);
    }
  }

  /** See {@link #encodeBatch(boolean[], int, int, ByteArrayOutputStream)}. */
  public void encodeBatch(float[] values, int offset, int length, ByteArrayOutputStream out) {
    for (int i = offset, end = offset + length; i < end; i++) {
      encode(values[i], out);
    }
  }

  /** See {@link #encodeBatch(boolean[], int, int, ByteArrayOutputStream)}. */
  public void encodeBatch(double[] values, int offset, int length, ByteArrayOutputStream out) {
    for (int i = offset, end = offset + length; i < end; i++) {
      encode(values[i], out);
    }
  }

  /** See {@link #encodeBatch(boolean[], int, int, ByteArrayOutputStream)}. */
  public void encodeBatch(Binary[] values, int offset, int length, ByteArrayOutputStream out) {
    for (int i = offset, end = offset + length; i < end; i++) {
      encode(values[i], out);
    }
  }

  /**
   * Batch encoding for arrays carrying a separate {@code isNull} flag per value. The default skips
   * null positions and delegates each valid value to {@link #encode}; encoders with a faster
   * primitive implementation override it. This lets page writers treat nulls without an {@code
   * instanceof} dispatch.
   */
  public void encodeBatch(
      boolean[] values,
      boolean[] isNull,
      int batchSize,
      int arrayOffset,
      ByteArrayOutputStream out) {
    for (int i = arrayOffset, end = arrayOffset + batchSize; i < end; i++) {
      if (!isNull[i]) {
        encode(values[i], out);
      }
    }
  }

  /** See {@link #encodeBatch(boolean[], boolean[], int, int, ByteArrayOutputStream)}. */
  public void encodeBatch(
      int[] values, boolean[] isNull, int batchSize, int arrayOffset, ByteArrayOutputStream out) {
    for (int i = arrayOffset, end = arrayOffset + batchSize; i < end; i++) {
      if (!isNull[i]) {
        encode(values[i], out);
      }
    }
  }

  /** See {@link #encodeBatch(boolean[], boolean[], int, int, ByteArrayOutputStream)}. */
  public void encodeBatch(
      long[] values, boolean[] isNull, int batchSize, int arrayOffset, ByteArrayOutputStream out) {
    for (int i = arrayOffset, end = arrayOffset + batchSize; i < end; i++) {
      if (!isNull[i]) {
        encode(values[i], out);
      }
    }
  }

  /** See {@link #encodeBatch(boolean[], boolean[], int, int, ByteArrayOutputStream)}. */
  public void encodeBatch(
      float[] values, boolean[] isNull, int batchSize, int arrayOffset, ByteArrayOutputStream out) {
    for (int i = arrayOffset, end = arrayOffset + batchSize; i < end; i++) {
      if (!isNull[i]) {
        encode(values[i], out);
      }
    }
  }

  /** See {@link #encodeBatch(boolean[], boolean[], int, int, ByteArrayOutputStream)}. */
  public void encodeBatch(
      double[] values,
      boolean[] isNull,
      int batchSize,
      int arrayOffset,
      ByteArrayOutputStream out) {
    for (int i = arrayOffset, end = arrayOffset + batchSize; i < end; i++) {
      if (!isNull[i]) {
        encode(values[i], out);
      }
    }
  }

  /** See {@link #encodeBatch(boolean[], boolean[], int, int, ByteArrayOutputStream)}. */
  public void encodeBatch(
      Binary[] values,
      boolean[] isNull,
      int batchSize,
      int arrayOffset,
      ByteArrayOutputStream out) {
    for (int i = arrayOffset, end = arrayOffset + batchSize; i < end; i++) {
      if (!isNull[i]) {
        encode(values[i], out);
      }
    }
  }

  /**
   * Batch encoding for arrays whose null positions are stored in a {@link BitMap}. A marked bit
   * means the corresponding value is null and must not be encoded. The default loops values and
   * delegates to {@link #encode}; encoders with a primitive fast path override it.
   */
  public void encodeBatch(
      boolean[] values,
      BitMap bitMap,
      int bitMapOffset,
      int batchSize,
      int arrayOffset,
      ByteArrayOutputStream out) {
    for (int i = arrayOffset, end = arrayOffset + batchSize; i < end; i++) {
      if (bitMap == null || !bitMap.isMarked(bitMapOffset + i - arrayOffset)) {
        encode(values[i], out);
      }
    }
  }

  /** See {@link #encodeBatch(boolean[], BitMap, int, int, int, ByteArrayOutputStream)}. */
  public void encodeBatch(
      int[] values,
      BitMap bitMap,
      int bitMapOffset,
      int batchSize,
      int arrayOffset,
      ByteArrayOutputStream out) {
    for (int i = arrayOffset, end = arrayOffset + batchSize; i < end; i++) {
      if (bitMap == null || !bitMap.isMarked(bitMapOffset + i - arrayOffset)) {
        encode(values[i], out);
      }
    }
  }

  /** See {@link #encodeBatch(boolean[], BitMap, int, int, int, ByteArrayOutputStream)}. */
  public void encodeBatch(
      long[] values,
      BitMap bitMap,
      int bitMapOffset,
      int batchSize,
      int arrayOffset,
      ByteArrayOutputStream out) {
    for (int i = arrayOffset, end = arrayOffset + batchSize; i < end; i++) {
      if (bitMap == null || !bitMap.isMarked(bitMapOffset + i - arrayOffset)) {
        encode(values[i], out);
      }
    }
  }

  /** See {@link #encodeBatch(boolean[], BitMap, int, int, int, ByteArrayOutputStream)}. */
  public void encodeBatch(
      float[] values,
      BitMap bitMap,
      int bitMapOffset,
      int batchSize,
      int arrayOffset,
      ByteArrayOutputStream out) {
    for (int i = arrayOffset, end = arrayOffset + batchSize; i < end; i++) {
      if (bitMap == null || !bitMap.isMarked(bitMapOffset + i - arrayOffset)) {
        encode(values[i], out);
      }
    }
  }

  /** See {@link #encodeBatch(boolean[], BitMap, int, int, int, ByteArrayOutputStream)}. */
  public void encodeBatch(
      double[] values,
      BitMap bitMap,
      int bitMapOffset,
      int batchSize,
      int arrayOffset,
      ByteArrayOutputStream out) {
    for (int i = arrayOffset, end = arrayOffset + batchSize; i < end; i++) {
      if (bitMap == null || !bitMap.isMarked(bitMapOffset + i - arrayOffset)) {
        encode(values[i], out);
      }
    }
  }

  /** See {@link #encodeBatch(boolean[], BitMap, int, int, int, ByteArrayOutputStream)}. */
  public void encodeBatch(
      Binary[] values,
      BitMap bitMap,
      int bitMapOffset,
      int batchSize,
      int arrayOffset,
      ByteArrayOutputStream out) {
    for (int i = arrayOffset, end = arrayOffset + batchSize; i < end; i++) {
      if (bitMap == null || !bitMap.isMarked(bitMapOffset + i - arrayOffset)) {
        encode(values[i], out);
      }
    }
  }

  /**
   * Write all values buffered in memory cache to OutputStream.
   *
   * @param out - ByteArrayOutputStream
   * @throws IOException cannot flush to OutputStream
   */
  public abstract void flush(ByteArrayOutputStream out) throws IOException;

  /**
   * When encoder accepts a new incoming data point, the maximal possible size in byte it takes to
   * store in memory.
   *
   * @return the maximal possible size of one data item encoded by this encoder
   */
  /**
   * Returns the number of whole bytes that are buffered inside the encoder and not written to the
   * output stream yet. Page sizing uses it so buffering bits does not change where pages are split.
   */
  public int getPendingByteCount() {
    return 0;
  }

  /**
   * Returns retained heap bytes owned by this encoder for the global flush threshold. The default
   * combines pending output bytes and the current worst-case working set; encoders with reusable
   * scratch arrays can override this to report the actual retained capacity.
   */
  public long getRetainedByteSize() {
    return (long) getPendingByteCount() + getMaxByteSize();
  }

  public int getOneItemMaxSize() {
    throw new UnsupportedOperationException();
  }

  /**
   * The maximal possible memory size occupied by current Encoder. This statistic value doesn't
   * involve OutputStream.
   *
   * @return the maximal size of possible memory occupied by current encoder
   */
  public long getMaxByteSize() {
    throw new UnsupportedOperationException();
  }
}
