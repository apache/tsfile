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

package org.apache.tsfile.encoding.decoder;

import org.apache.tsfile.encoding.encoder.DeltaBinaryEncoder;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.utils.ReadWriteIOUtils;

import java.io.IOException;
import java.nio.ByteBuffer;

/**
 * This class is a decoder for decoding the byte array that encoded by {@code
 * DeltaBinaryEncoder}.DeltaBinaryDecoder just supports integer and long values.<br>
 * .
 *
 * @see DeltaBinaryEncoder
 */
public abstract class DeltaBinaryDecoder extends Decoder {

  private static final int DEFAULT_REUSE_PACK_SIZE = 128;
  private static final int DEFAULT_REUSE_DELTA_BUFFER_SIZE = DEFAULT_REUSE_PACK_SIZE * Long.BYTES;

  protected long count = 0;
  protected byte[] deltaBuf;

  /** the first value in one pack. */
  protected int readIntTotalCount = 0;

  protected int nextReadIndex = 0;

  /** max bit length of all value in a pack. */
  protected int packWidth;

  /** data number in this pack. */
  protected int packNum;

  /** how many bytes data takes after encoding. */
  protected int encodingLength;

  public DeltaBinaryDecoder() {
    super(TSEncoding.TS_2DIFF);
  }

  @Override
  public void reset() {
    nextReadIndex = 0;
    readIntTotalCount = 0;
    count = 0;
    packNum = 0;
    packWidth = 0;
    encodingLength = 0;
  }

  protected abstract void readHeader(ByteBuffer buffer) throws IOException;

  protected abstract void allocateDataArray();

  /**
   * calculate the bytes length containing v bits.
   *
   * @param v - number of bits
   * @return number of bytes
   */
  protected int ceil(int v) {
    return (int) Math.ceil((double) (v) / 8.0);
  }

  protected void readDeltaBuffer(ByteBuffer buffer) {
    int currentCapacity = deltaBuf == null ? 0 : deltaBuf.length;
    int reusableCapacity =
        getReusableCapacity(currentCapacity, encodingLength, DEFAULT_REUSE_DELTA_BUFFER_SIZE);
    if (deltaBuf == null || deltaBuf.length != reusableCapacity) {
      deltaBuf = new byte[reusableCapacity];
    }
    buffer.get(deltaBuf, 0, encodingLength);
  }

  private static int getReusableCapacity(
      int currentCapacity, int requiredCapacity, int minimumCapacity) {
    if (currentCapacity == 0 || currentCapacity < requiredCapacity) {
      return requiredCapacity;
    }
    int targetCapacity = Math.max(requiredCapacity, minimumCapacity);
    return currentCapacity > 2L * targetCapacity ? targetCapacity : currentCapacity;
  }

  @Override
  public boolean hasNext(ByteBuffer buffer) throws IOException {
    return (nextReadIndex < readIntTotalCount) || buffer.remaining() > 0;
  }

  public static class IntDeltaDecoder extends DeltaBinaryDecoder {

    private int firstValue;
    private int[] data;

    /** minimum value for all difference. */
    private int minDeltaBase;

    public IntDeltaDecoder() {
      super();
    }

    /**
     * if there's no decoded data left, decode next pack into {@code data}.
     *
     * @param buffer ByteBuffer
     * @return int
     */
    protected int readT(ByteBuffer buffer) {
      if (nextReadIndex < readIntTotalCount) {
        return data[nextReadIndex++];
      }
      loadIntBatch(buffer);
      return data[nextReadIndex++];
    }

    public int readInts(ByteBuffer buffer, int[] values, int offset, int count) {
      int produced = 0;
      while (produced < count) {
        if (nextReadIndex >= readIntTotalCount) {
          loadIntBatch(buffer);
        }
        int n = Math.min(count - produced, readIntTotalCount - nextReadIndex);
        System.arraycopy(data, nextReadIndex, values, offset + produced, n);
        nextReadIndex += n;
        produced += n;
      }
      return produced;
    }

    @Override
    public int readInt(ByteBuffer buffer) {
      return readT(buffer);
    }

    /**
     * if remaining data has been run out, load next pack from InputStream.
     *
     * @param buffer ByteBuffer
     * @return int
     */
    protected int loadIntBatch(ByteBuffer buffer) {
      packNum = ReadWriteIOUtils.readInt(buffer);
      packWidth = ReadWriteIOUtils.readInt(buffer);
      count++;
      readHeader(buffer);

      encodingLength = ceil(packNum * packWidth);
      readDeltaBuffer(buffer);
      allocateDataArray();
      DecodingBitUtils.decodeDeltaInts(
          deltaBuf, 0, packNum, packWidth, minDeltaBase, firstValue, data);
      readIntTotalCount = packNum + 1;
      nextReadIndex = 0;
      return data[0];
    }

    @Override
    protected void readHeader(ByteBuffer buffer) {
      minDeltaBase = ReadWriteIOUtils.readInt(buffer);
      firstValue = ReadWriteIOUtils.readInt(buffer);
    }

    @Override
    protected void allocateDataArray() {
      int currentCapacity = data == null ? 0 : data.length;
      int reusableCapacity =
          getReusableCapacity(currentCapacity, packNum + 1, DEFAULT_REUSE_PACK_SIZE);
      if (data == null || data.length != reusableCapacity) {
        data = new int[reusableCapacity];
      }
    }

    @Override
    public void reset() {
      super.reset();
    }

    @Override
    public boolean supportsBatch() {
      return true;
    }
  }

  public static class LongDeltaDecoder extends DeltaBinaryDecoder {

    private long firstValue;
    private long[] data;

    /** minimum value for all difference. */
    private long minDeltaBase;

    public LongDeltaDecoder() {
      super();
    }

    /**
     * if there's no decoded data left, decode next pack into {@code data}.
     *
     * @param buffer ByteBuffer
     * @return long value
     */
    protected long readT(ByteBuffer buffer) {
      if (nextReadIndex < readIntTotalCount) {
        return data[nextReadIndex++];
      }
      loadIntBatch(buffer);
      return data[nextReadIndex++];
    }

    /**
     * if remaining data has been run out, load next pack from InputStream.
     *
     * @param buffer ByteBuffer
     * @return long value
     */
    protected long loadIntBatch(ByteBuffer buffer) {
      packNum = ReadWriteIOUtils.readInt(buffer);
      packWidth = ReadWriteIOUtils.readInt(buffer);
      count++;
      readHeader(buffer);

      encodingLength = ceil(packNum * packWidth);
      readDeltaBuffer(buffer);
      allocateDataArray();
      DecodingBitUtils.decodeDeltaLongs(
          deltaBuf, 0, packNum, packWidth, minDeltaBase, firstValue, data);
      readIntTotalCount = packNum + 1;
      nextReadIndex = 0;
      return data[0];
    }

    public int readLongs(ByteBuffer buffer, long[] values, int offset, int count) {
      int produced = 0;
      while (produced < count) {
        if (nextReadIndex >= readIntTotalCount) {
          loadIntBatch(buffer);
        }
        int n = Math.min(count - produced, readIntTotalCount - nextReadIndex);
        System.arraycopy(data, nextReadIndex, values, offset + produced, n);
        nextReadIndex += n;
        produced += n;
      }
      return produced;
    }

    @Override
    public long readLong(ByteBuffer buffer) {

      return readT(buffer);
    }

    @Override
    protected void readHeader(ByteBuffer buffer) {
      minDeltaBase = ReadWriteIOUtils.readLong(buffer);
      firstValue = ReadWriteIOUtils.readLong(buffer);
    }

    @Override
    protected void allocateDataArray() {
      int currentCapacity = data == null ? 0 : data.length;
      int reusableCapacity =
          getReusableCapacity(currentCapacity, packNum + 1, DEFAULT_REUSE_PACK_SIZE);
      if (data == null || data.length != reusableCapacity) {
        data = new long[reusableCapacity];
      }
    }

    @Override
    public void reset() {
      super.reset();
    }

    @Override
    public boolean supportsBatch() {
      return true;
    }
  }
}
