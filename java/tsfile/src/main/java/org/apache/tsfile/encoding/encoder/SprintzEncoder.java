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

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.exception.encoding.TsFileEncodingException;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.i18n.Messages;
import org.apache.tsfile.utils.PublicBAOS;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;

/** Base Sprintz encoder with raw byte staging buffer and cached predictor scheme resolution. */
public abstract class SprintzEncoder extends Encoder {

  protected static final Logger logger = LoggerFactory.getLogger(SprintzEncoder.class);

  protected static final int PREDICT_DELTA = 0;
  protected static final int PREDICT_FIRE = 1;
  protected static final int PREDICT_UNSUPPORTED = -1;

  protected int Block_size = 8;
  protected int groupMax = 16;
  protected int groupNum;
  protected int bitWidth;

  /** Retained for subclass compatibility; concrete encoders stage directly into {@link #rawBuf}. */
  protected PublicBAOS byteCache;

  protected final byte[] headerScratch = new byte[Long.BYTES];

  protected String predictMethod =
      TSFileDescriptor.getInstance().getConfig().getSprintzPredictScheme();
  private String cachedPredictMethod;
  private int cachedPredictCode = PREDICT_UNSUPPORTED;

  protected boolean isFirstCached = false;
  protected TSFileConfig config = TSFileDescriptor.getInstance().getConfig();

  protected byte[] rawBuf = new byte[1280];
  protected int rawPos;

  protected SprintzEncoder() {
    super(TSEncoding.SPRINTZ);
    byteCache = new PublicBAOS();
  }

  protected void reset() {
    byteCache.reset();
    rawPos = 0;
    isFirstCached = false;
    groupNum = 0;
  }

  /**
   * Bytes staged in {@link #rawBuf} are not in the page output stream yet, so page sizing must
   * include them. Subclasses add the pending bytes of their nested RLE tail encoder.
   */
  @Override
  public int getPendingByteCount() {
    return rawPos;
  }

  /**
   * The full {@link #rawBuf} capacity is retained and reused across pages, so it must be counted
   * even when only part of it is currently filled. Subclasses add their nested encoder footprint.
   */
  @Override
  public long getRetainedByteSize() {
    return getMaxByteSize() + rawBuf.length + byteCache.getBuf().length;
  }

  /** Resolves {@link #predictMethod} with a fast identity-cache hit per 8-element block. */
  protected final int resolvePredictScheme() {
    String method = predictMethod;
    if (method != cachedPredictMethod) {
      cachedPredictMethod = method;
      if ("delta".equals(method)) {
        cachedPredictCode = PREDICT_DELTA;
      } else if ("fire".equals(method)) {
        cachedPredictCode = PREDICT_FIRE;
      } else {
        cachedPredictCode = PREDICT_UNSUPPORTED;
      }
    }
    if (cachedPredictCode == PREDICT_UNSUPPORTED) {
      throw new TsFileEncodingException(
          Messages.get("error.encoding.sprintz_encoder_unsupported_predict_method"));
    }
    return cachedPredictCode;
  }

  protected final void ensureRawCapacity(int extraBytes) {
    int required = rawPos + extraBytes;
    if (required > rawBuf.length) {
      rawBuf = EncodingBitUtils.grow(rawBuf, required);
    }
  }

  protected final void writeIntToCache(int value) {
    EncodingBitUtils.INT_BE.set(headerScratch, 0, value);
    byteCache.write(headerScratch, 0, Integer.BYTES);
  }

  protected final void writeLongToCache(long value) {
    EncodingBitUtils.LONG_BE.set(headerScratch, 0, value);
    byteCache.write(headerScratch, 0, Long.BYTES);
  }

  protected final void writeFloatToCache(float value) {
    writeIntToCache(Float.floatToIntBits(value));
  }

  protected final void writeDoubleToCache(double value) {
    writeLongToCache(Double.doubleToLongBits(value));
  }

  protected abstract void bitPack() throws IOException;
}
