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

package org.apache.tsfile.st.reference;

/**
 * Running statistics of one series, updated with every accepted sample and written only into the
 * tail. Same update rules as the standard writer: min/max only change for strictly smaller/larger
 * values (so a NaN never becomes min or max after the first sample), the sum is accumulated in
 * sample order.
 */
final class Statistics {

  private final DataType type;

  private int count;
  private long startTime;
  private long endTime;

  // INT32, INT64 and BOOLEAN (0/1)
  private long minL;
  private long maxL;
  private long firstL;
  private long lastL;
  private long sumL;

  // FLOAT, DOUBLE (a FLOAT is held as double; widening is exact); INT64 sum
  private double minD;
  private double maxD;
  private double firstD;
  private double lastD;
  private double sumD;

  Statistics(DataType type) {
    this.type = type;
  }

  void reset() {
    count = 0;
    startTime = 0;
    endTime = 0;
    minL = maxL = firstL = lastL = sumL = 0;
    minD = maxD = firstD = lastD = sumD = 0;
  }

  int count() {
    return count;
  }

  long startTime() {
    return startTime;
  }

  long endTime() {
    return endTime;
  }

  private void updateTime(long t) {
    if (count == 0) {
      startTime = t;
    }
    endTime = t;
    count++;
  }

  void update(long t, boolean v) {
    long x = v ? 1 : 0;
    if (count == 0) {
      firstL = x;
    }
    lastL = x;
    sumL += x;
    updateTime(t);
  }

  void update(long t, int v) {
    updateLong(t, v);
  }

  void update(long t, long v) {
    updateLong(t, v);
  }

  private void updateLong(long t, long v) {
    if (count == 0) {
      minL = maxL = firstL = v;
    } else {
      if (v < minL) {
        minL = v;
      }
      if (v > maxL) {
        maxL = v;
      }
    }
    lastL = v;
    if (type == DataType.INT64) {
      sumD += v;
    } else {
      sumL += v;
    }
    updateTime(t);
  }

  void update(long t, float v) {
    updateDouble(t, v);
  }

  void update(long t, double v) {
    updateDouble(t, v);
  }

  private void updateDouble(long t, double v) {
    if (count == 0) {
      minD = maxD = firstD = v;
    } else {
      if (v < minD) {
        minD = v;
      }
      if (v > maxD) {
        maxD = v;
      }
    }
    lastD = v;
    sumD += v;
    updateTime(t);
  }

  /** Serialised size for the current count. */
  int size() {
    return ByteWriter.uvarintSize(count) + 16 + type.statisticsValueBytes();
  }

  /** Writes the statistics like {@code Statistics.serialize} of the standard writer. */
  int write(byte[] buf, int off) {
    off = ByteWriter.putUvarint(buf, off, count);
    off = ByteWriter.putLong(buf, off, startTime);
    off = ByteWriter.putLong(buf, off, endTime);
    switch (type) {
      case BOOLEAN:
        off = ByteWriter.putByte(buf, off, (int) firstL);
        off = ByteWriter.putByte(buf, off, (int) lastL);
        off = ByteWriter.putLong(buf, off, sumL);
        break;
      case INT32:
        off = ByteWriter.putInt(buf, off, (int) minL);
        off = ByteWriter.putInt(buf, off, (int) maxL);
        off = ByteWriter.putInt(buf, off, (int) firstL);
        off = ByteWriter.putInt(buf, off, (int) lastL);
        off = ByteWriter.putLong(buf, off, sumL);
        break;
      case INT64:
        off = ByteWriter.putLong(buf, off, minL);
        off = ByteWriter.putLong(buf, off, maxL);
        off = ByteWriter.putLong(buf, off, firstL);
        off = ByteWriter.putLong(buf, off, lastL);
        off = ByteWriter.putDouble(buf, off, sumD);
        break;
      case FLOAT:
        off = ByteWriter.putFloat(buf, off, (float) minD);
        off = ByteWriter.putFloat(buf, off, (float) maxD);
        off = ByteWriter.putFloat(buf, off, (float) firstD);
        off = ByteWriter.putFloat(buf, off, (float) lastD);
        off = ByteWriter.putDouble(buf, off, sumD);
        break;
      case DOUBLE:
        off = ByteWriter.putDouble(buf, off, minD);
        off = ByteWriter.putDouble(buf, off, maxD);
        off = ByteWriter.putDouble(buf, off, firstD);
        off = ByteWriter.putDouble(buf, off, lastD);
        off = ByteWriter.putDouble(buf, off, sumD);
        break;
      default:
        throw new IllegalStateException("Unknown data type " + type);
    }
    return off;
  }
}
