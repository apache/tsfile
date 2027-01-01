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

package org.apache.tsfile.file.metadata.statistics;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.exception.filter.StatisticsClassException;
import org.apache.tsfile.exception.write.UnknownColumnTypeException;
import org.apache.tsfile.i18n.Messages;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.read.filter.basic.Filter;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.utils.ReadWriteForEncodingUtils;
import org.apache.tsfile.utils.ReadWriteIOUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.Serializable;
import java.nio.ByteBuffer;
import java.util.HashSet;
import java.util.Objects;
import java.util.Set;

/**
 * This class is used for recording statistic information of each measurement in a delta file. While
 * writing processing, the processor records the statistics information. Statistics includes
 * maximum, minimum and null value count up to version 0.0.1.<br>
 * Each data type extends this Statistic as super class.<br>
 * <br>
 * For the statistics in the Unseq file TimeSeriesMetadata, only firstValue, lastValue, startTime
 * and endTime can be used.</br>
 */
public abstract class Statistics<T extends Serializable> {

  private static final Logger LOG = LoggerFactory.getLogger(Statistics.class);

  /**
   * isEmpty being false means this statistic has been initialized and the max and min is not null.
   */
  protected boolean isEmpty = true;

  /** number of time-value points. */
  private int count = 0;

  private long startTime = Long.MAX_VALUE;
  private long endTime = Long.MIN_VALUE;

  // Scoped to mergeStatisticsValue so value ordering can change without altering timestamp bounds.
  private boolean ignoreTimeForFirstLastValue;

  static final String STATS_UNSUPPORTED_MSG = "%s statistics does not support: %s";

  private static final Set<Pair<TSDataType, TSDataType>> CAN_NOT_MERGE_PAIRS;

  static {
    CAN_NOT_MERGE_PAIRS = new HashSet<>();

    // related pair about STRING
    addSymmetricPairs(CAN_NOT_MERGE_PAIRS, TSDataType.INT32, TSDataType.STRING);
    addSymmetricPairs(CAN_NOT_MERGE_PAIRS, TSDataType.INT64, TSDataType.STRING);
    addSymmetricPairs(CAN_NOT_MERGE_PAIRS, TSDataType.FLOAT, TSDataType.STRING);
    addSymmetricPairs(CAN_NOT_MERGE_PAIRS, TSDataType.DOUBLE, TSDataType.STRING);
    addSymmetricPairs(CAN_NOT_MERGE_PAIRS, TSDataType.BOOLEAN, TSDataType.STRING);
    addSymmetricPairs(CAN_NOT_MERGE_PAIRS, TSDataType.TIMESTAMP, TSDataType.STRING);
    addSymmetricPairs(CAN_NOT_MERGE_PAIRS, TSDataType.DATE, TSDataType.STRING);
    addSymmetricPairs(CAN_NOT_MERGE_PAIRS, TSDataType.BLOB, TSDataType.STRING);

    // related pair about TEXT
    addSymmetricPairs(CAN_NOT_MERGE_PAIRS, TSDataType.INT32, TSDataType.TEXT);
    addSymmetricPairs(CAN_NOT_MERGE_PAIRS, TSDataType.INT64, TSDataType.TEXT);
    addSymmetricPairs(CAN_NOT_MERGE_PAIRS, TSDataType.FLOAT, TSDataType.TEXT);
    addSymmetricPairs(CAN_NOT_MERGE_PAIRS, TSDataType.DOUBLE, TSDataType.TEXT);
    addSymmetricPairs(CAN_NOT_MERGE_PAIRS, TSDataType.BOOLEAN, TSDataType.TEXT);
    addSymmetricPairs(CAN_NOT_MERGE_PAIRS, TSDataType.TIMESTAMP, TSDataType.TEXT);
    addSymmetricPairs(CAN_NOT_MERGE_PAIRS, TSDataType.DATE, TSDataType.TEXT);
    addSymmetricPairs(CAN_NOT_MERGE_PAIRS, TSDataType.BLOB, TSDataType.TEXT);

    // related pari about TEXT and STRING
    addSymmetricPairs(CAN_NOT_MERGE_PAIRS, TSDataType.TEXT, TSDataType.STRING);
  }

  /**
   * static method providing statistic instance for respective data type.
   *
   * @param type - data type
   * @return Statistics
   * @throws UnknownColumnTypeException if the type is unknown
   */
  public static Statistics<? extends Serializable> getStatsByType(TSDataType type) {
    return Type.fromTsDataType(type).createStatistics();
  }

  public static long getSizeByType(TSDataType type) {
    return Type.fromTsDataType(type).getStatisticsInstanceSize();
  }

  public abstract TSDataType getType();

  public int getSerializedSize() {
    return ReadWriteForEncodingUtils.uVarIntSize(count) // count
        + 16 // startTime, endTime
        + getStatsSize();
  }

  public abstract int getStatsSize();

  public abstract long getRetainedSizeInBytes();

  public int serialize(OutputStream outputStream) throws IOException {
    int byteLen = 0;
    byteLen += ReadWriteForEncodingUtils.writeUnsignedVarInt(count, outputStream);
    byteLen += ReadWriteIOUtils.write(startTime, outputStream);
    byteLen += ReadWriteIOUtils.write(endTime, outputStream);
    // value statistics of different data type
    byteLen += serializeStats(outputStream);
    return byteLen;
  }

  abstract int serializeStats(OutputStream outputStream) throws IOException;

  /**
   * deserialize data from the inputStream.
   *
   * @param inputStream input stream
   * @throws IOException exception when operating stream
   */
  public abstract void deserialize(InputStream inputStream) throws IOException;

  public abstract void deserialize(ByteBuffer byteBuffer);

  public static Statistics<? extends Serializable> deserialize(
      InputStream inputStream, TSDataType dataType) throws IOException {
    Statistics<? extends Serializable> statistics = getStatsByType(dataType);
    int count = ReadWriteForEncodingUtils.readUnsignedVarInt(inputStream);
    // Time statistics reserve the negative count marker for the extended first/last layout.
    boolean hasTimeFirstAndLast =
        dataType == TSDataType.VECTOR && count == TimeStatistics.FIRST_LAST_MARKER;
    if (hasTimeFirstAndLast) {
      count = ReadWriteForEncodingUtils.readUnsignedVarInt(inputStream);
    }
    statistics.setCount(count);
    statistics.setStartTime(ReadWriteIOUtils.readLong(inputStream));
    statistics.setEndTime(ReadWriteIOUtils.readLong(inputStream));
    if (statistics instanceof TimeStatistics timeStatistics) {
      timeStatistics.deserialize(inputStream, hasTimeFirstAndLast);
    } else {
      statistics.deserialize(inputStream);
    }
    statistics.isEmpty = false;
    return statistics;
  }

  public static Statistics<? extends Serializable> deserialize(
      ByteBuffer buffer, TSDataType dataType) {
    Statistics<? extends Serializable> statistics = getStatsByType(dataType);
    int count = ReadWriteForEncodingUtils.readUnsignedVarInt(buffer);
    boolean hasTimeFirstAndLast =
        dataType == TSDataType.VECTOR && count == TimeStatistics.FIRST_LAST_MARKER;
    if (hasTimeFirstAndLast) {
      count = ReadWriteForEncodingUtils.readUnsignedVarInt(buffer);
    }
    statistics.setCount(count);
    statistics.setStartTime(ReadWriteIOUtils.readLong(buffer));
    statistics.setEndTime(ReadWriteIOUtils.readLong(buffer));
    if (statistics instanceof TimeStatistics timeStatistics) {
      timeStatistics.deserialize(buffer, hasTimeFirstAndLast);
    } else {
      statistics.deserialize(buffer);
    }
    statistics.isEmpty = false;
    return statistics;
  }

  public abstract T getMinValue();

  public abstract T getMaxValue();

  public abstract T getFirstValue();

  public abstract T getLastValue();

  public abstract double getSumDoubleValue();

  public abstract long getSumLongValue();

  /**
   * merge parameter to this statistic.
   *
   * @throws StatisticsClassException cannot merge statistics
   */
  @SuppressWarnings("unchecked")
  public void mergeStatistics(Statistics<? extends Serializable> stats) {
    mergeStatistics(stats, false);
  }

  /** Merges statistics while optionally selecting first and last values in write order. */
  @SuppressWarnings("unchecked")
  public void mergeStatistics(
      Statistics<? extends Serializable> stats, boolean ignoreTimeForFirstLastValue) {
    if (this.getClass() == stats.getClass() || canMerge(stats.getType(), this.getType())) {
      if (!stats.isEmpty) {
        if (stats.startTime < this.startTime) {
          this.startTime = stats.startTime;
        }
        if (stats.endTime > this.endTime) {
          this.endTime = stats.endTime;
        }
        // must be sure no overlap between two statistics
        this.count += stats.count;
        boolean previousIgnoreTimeForFirstLastValue = this.ignoreTimeForFirstLastValue;
        this.ignoreTimeForFirstLastValue = ignoreTimeForFirstLastValue;
        try {
          mergeStatisticsValue(stats);
        } finally {
          this.ignoreTimeForFirstLastValue = previousIgnoreTimeForFirstLastValue;
        }
        isEmpty = false;
      }
    } else {
      Class<?> thisClass = this.getClass();
      Class<?> statsClass = stats.getClass();
      LOG.warn(Messages.get("log.file.stats_classes_mismatched"), thisClass, statsClass);

      throw new StatisticsClassException(thisClass, statsClass);
    }
  }

  protected final boolean shouldUpdateFirstValue(long startTime) {
    return !ignoreTimeForFirstLastValue && startTime <= this.startTime;
  }

  protected final boolean shouldUpdateLastValue(long endTime) {
    return ignoreTimeForFirstLastValue || endTime >= this.endTime;
  }

  /**
   * Compares statistics fields that are independent of the first and last value ordering.
   *
   * <p>Readers use this to validate legacy time statistics, which did not retain the physical first
   * and last timestamps.
   */
  public boolean equalsIgnoringFirstLastValue(Statistics<?> other) {
    if (other == null
        || getClass() != other.getClass()
        || getCount() != other.getCount()
        || getStartTime() != other.getStartTime()
        || getEndTime() != other.getEndTime()) {
      return false;
    }

    return switch (getType()) {
      case BOOLEAN -> getSumLongValue() == other.getSumLongValue();
      case INT32, DATE ->
          equalStatisticValue(getMinValue(), other.getMinValue())
              && equalStatisticValue(getMaxValue(), other.getMaxValue())
              && getSumLongValue() == other.getSumLongValue();
      case INT64, TIMESTAMP ->
          equalStatisticValue(getMinValue(), other.getMinValue())
              && equalStatisticValue(getMaxValue(), other.getMaxValue())
              && Double.compare(getSumDoubleValue(), other.getSumDoubleValue()) == 0;
      case FLOAT, DOUBLE ->
          Math.abs(
                      ((Number) getMinValue()).doubleValue()
                          - ((Number) other.getMinValue()).doubleValue())
                  < 0.00001
              && Math.abs(
                      ((Number) getMaxValue()).doubleValue()
                          - ((Number) other.getMaxValue()).doubleValue())
                  < 0.00001
              && Math.abs(getSumDoubleValue() - other.getSumDoubleValue()) < 0.00001;
      case STRING ->
          equalStatisticValue(getMinValue(), other.getMinValue())
              && equalStatisticValue(getMaxValue(), other.getMaxValue());
      case TEXT, VECTOR, BLOB, OBJECT -> true;
      case UNKNOWN ->
          throw new IllegalStateException(
              Messages.format("error.file.stats_unsupported", getType(), "comparison"));
    };
  }

  private static boolean equalStatisticValue(Object left, Object right) {
    if (left instanceof Binary || right instanceof Binary) {
      boolean leftIsNull = left == null || ((Binary) left).getValues() == null;
      boolean rightIsNull = right == null || ((Binary) right).getValues() == null;
      return leftIsNull ? rightIsNull : !rightIsNull && left.equals(right);
    }
    return Objects.equals(left, right);
  }

  public static boolean canMerge(TSDataType from, TSDataType to) {
    return to.isCompatible(from)
        &&
        // cannot alter from TEXT to STRING because we cannot add statistic to the existing chunks
        isSatisfyMerge(from, to);
  }

  private static void addSymmetricPairs(
      Set<Pair<TSDataType, TSDataType>> set, TSDataType... dataTypes) {
    for (int i = 0; i < dataTypes.length; i++) {
      for (int j = i + 1; j < dataTypes.length; j++) {
        set.add(new Pair<>(dataTypes[i], dataTypes[j]));
        set.add(new Pair<>(dataTypes[j], dataTypes[i]));
      }
    }
  }

  public static boolean isSatisfyMerge(TSDataType from, TSDataType to) {
    if (from == to) {
      return true;
    }
    return !CAN_NOT_MERGE_PAIRS.contains(new Pair<>(from, to));
  }

  public void update(long time, boolean value) {
    update(time);
    updateStats(value);
  }

  public void update(long time, int value) {
    update(time);
    updateStats(value);
  }

  public void update(long time, long value) {
    update(time);
    updateStats(value);
  }

  public void update(long time, float value) {
    update(time);
    updateStats(value);
  }

  public void update(long time, double value) {
    update(time);
    updateStats(value);
  }

  public void update(long time, Binary value) {
    update(time);
    updateStats(value);
  }

  public void update(long time) {
    if (time < startTime) {
      startTime = time;
    }
    if (time > endTime) {
      endTime = time;
    }
    count++;
  }

  /**
   * Batch versions of {@link #update(long, java.io.Serializable)}. Subclasses that can update
   * statistics without one virtual call per value override these methods.
   */
  protected final void updateTimeBatch(
      long[] timestamps, boolean[] isNull, int batchSize, int arrayOffset) {
    long localStart = startTime;
    long localEnd = endTime;
    int localCount = count;
    int end = arrayOffset + batchSize;
    for (int i = arrayOffset; i < end; i++) {
      if (isNull[i]) {
        continue;
      }
      long time = timestamps[i];
      if (time < localStart) {
        localStart = time;
      }
      if (time > localEnd) {
        localEnd = time;
      }
      localCount++;
    }
    startTime = localStart;
    endTime = localEnd;
    count = localCount;
  }

  /**
   * Bitmap variant of {@link #updateTimeBatch(long[], boolean[], int, int)}. Keeps start/end/count
   * in local variables just like the {@code isNull} path so a page of values does not pay one field
   * access per timestamp.
   */
  protected final void updateTimeBatch(
      long[] timestamps, BitMap bitMap, int bitMapOffset, int batchSize, int arrayOffset) {
    long localStart = startTime;
    long localEnd = endTime;
    int localCount = count;
    int end = arrayOffset + batchSize;
    for (int i = arrayOffset; i < end; i++) {
      if (bitMap != null && bitMap.isMarked(bitMapOffset + i - arrayOffset)) {
        continue;
      }
      long time = timestamps[i];
      if (time < localStart) {
        localStart = time;
      }
      if (time > localEnd) {
        localEnd = time;
      }
      localCount++;
    }
    startTime = localStart;
    endTime = localEnd;
    count = localCount;
  }

  public void updateBatch(
      long[] timestamps, int[] values, boolean[] isNull, int batchSize, int arrayOffset) {
    int end = arrayOffset + batchSize;
    for (int i = arrayOffset; i < end; i++) {
      if (!isNull[i]) {
        update(timestamps[i], values[i]);
      }
    }
  }

  public void updateBatch(
      long[] timestamps, long[] values, boolean[] isNull, int batchSize, int arrayOffset) {
    int end = arrayOffset + batchSize;
    for (int i = arrayOffset; i < end; i++) {
      if (!isNull[i]) {
        update(timestamps[i], values[i]);
      }
    }
  }

  public void updateBatch(
      long[] timestamps, float[] values, boolean[] isNull, int batchSize, int arrayOffset) {
    int end = arrayOffset + batchSize;
    for (int i = arrayOffset; i < end; i++) {
      if (!isNull[i]) {
        update(timestamps[i], values[i]);
      }
    }
  }

  public void updateBatch(
      long[] timestamps, double[] values, boolean[] isNull, int batchSize, int arrayOffset) {
    int end = arrayOffset + batchSize;
    for (int i = arrayOffset; i < end; i++) {
      if (!isNull[i]) {
        update(timestamps[i], values[i]);
      }
    }
  }

  public void updateBatch(
      long[] timestamps, boolean[] values, boolean[] isNull, int batchSize, int arrayOffset) {
    int end = arrayOffset + batchSize;
    for (int i = arrayOffset; i < end; i++) {
      if (!isNull[i]) {
        update(timestamps[i], values[i]);
      }
    }
  }

  public void updateBatch(
      long[] timestamps, Binary[] values, boolean[] isNull, int batchSize, int arrayOffset) {
    int end = arrayOffset + batchSize;
    for (int i = arrayOffset; i < end; i++) {
      if (!isNull[i]) {
        update(timestamps[i], values[i]);
      }
    }
  }

  /**
   * Batch update where null positions are stored in a {@link BitMap}. A marked bit means the value
   * is null. The base implementation loops and calls {@link #update(long, java.io.Serializable)};
   * concrete statistics override it with a field-hoisted loop.
   */
  public void updateBatch(
      long[] timestamps,
      boolean[] values,
      BitMap bitMap,
      int bitMapOffset,
      int batchSize,
      int arrayOffset) {
    int end = arrayOffset + batchSize;
    for (int i = arrayOffset; i < end; i++) {
      if (bitMap == null || !bitMap.isMarked(bitMapOffset + i - arrayOffset)) {
        update(timestamps[i], values[i]);
      }
    }
  }

  /**
   * Batch update where null positions are stored in a {@link BitMap}. A marked bit means the value
   * is null. The base implementation loops and calls {@link #update(long, java.io.Serializable)};
   * concrete statistics override it with a field-hoisted loop.
   */
  public void updateBatch(
      long[] timestamps,
      int[] values,
      BitMap bitMap,
      int bitMapOffset,
      int batchSize,
      int arrayOffset) {
    int end = arrayOffset + batchSize;
    for (int i = arrayOffset; i < end; i++) {
      if (bitMap == null || !bitMap.isMarked(bitMapOffset + i - arrayOffset)) {
        update(timestamps[i], values[i]);
      }
    }
  }

  /**
   * Batch update where null positions are stored in a {@link BitMap}. A marked bit means the value
   * is null. The base implementation loops and calls {@link #update(long, java.io.Serializable)};
   * concrete statistics override it with a field-hoisted loop.
   */
  public void updateBatch(
      long[] timestamps,
      long[] values,
      BitMap bitMap,
      int bitMapOffset,
      int batchSize,
      int arrayOffset) {
    int end = arrayOffset + batchSize;
    for (int i = arrayOffset; i < end; i++) {
      if (bitMap == null || !bitMap.isMarked(bitMapOffset + i - arrayOffset)) {
        update(timestamps[i], values[i]);
      }
    }
  }

  /**
   * Batch update where null positions are stored in a {@link BitMap}. A marked bit means the value
   * is null. The base implementation loops and calls {@link #update(long, java.io.Serializable)};
   * concrete statistics override it with a field-hoisted loop.
   */
  public void updateBatch(
      long[] timestamps,
      float[] values,
      BitMap bitMap,
      int bitMapOffset,
      int batchSize,
      int arrayOffset) {
    int end = arrayOffset + batchSize;
    for (int i = arrayOffset; i < end; i++) {
      if (bitMap == null || !bitMap.isMarked(bitMapOffset + i - arrayOffset)) {
        update(timestamps[i], values[i]);
      }
    }
  }

  /**
   * Batch update where null positions are stored in a {@link BitMap}. A marked bit means the value
   * is null. The base implementation loops and calls {@link #update(long, java.io.Serializable)};
   * concrete statistics override it with a field-hoisted loop.
   */
  public void updateBatch(
      long[] timestamps,
      double[] values,
      BitMap bitMap,
      int bitMapOffset,
      int batchSize,
      int arrayOffset) {
    int end = arrayOffset + batchSize;
    for (int i = arrayOffset; i < end; i++) {
      if (bitMap == null || !bitMap.isMarked(bitMapOffset + i - arrayOffset)) {
        update(timestamps[i], values[i]);
      }
    }
  }

  /**
   * Batch update where null positions are stored in a {@link BitMap}. A marked bit means the value
   * is null. The base implementation loops and calls {@link #update(long, java.io.Serializable)};
   * concrete statistics override it with a field-hoisted loop.
   */
  public void updateBatch(
      long[] timestamps,
      Binary[] values,
      BitMap bitMap,
      int bitMapOffset,
      int batchSize,
      int arrayOffset) {
    int end = arrayOffset + batchSize;
    for (int i = arrayOffset; i < end; i++) {
      if (bitMap == null || !bitMap.isMarked(bitMapOffset + i - arrayOffset)) {
        update(timestamps[i], values[i]);
      }
    }
  }

  public void update(long[] time, boolean[] values, int batchSize) {
    update(time, batchSize);
    updateStats(values, batchSize);
  }

  public void update(long[] time, int[] values, int batchSize) {
    update(time, batchSize);
    updateStats(values, batchSize);
  }

  public void update(long[] time, long[] values, int batchSize) {
    update(time, batchSize);
    updateStats(values, batchSize);
  }

  public void update(long[] time, float[] values, int batchSize) {
    update(time, batchSize);
    updateStats(values, batchSize);
  }

  public void update(long[] time, double[] values, int batchSize) {
    update(time, batchSize);
    updateStats(values, batchSize);
  }

  public void update(long[] time, Binary[] values, int batchSize) {
    update(time, batchSize);
    updateStats(values, batchSize);
  }

  public void update(long[] time, int batchSize) {
    if (time[0] < startTime) {
      startTime = time[0];
    }
    if (time[batchSize - 1] > this.endTime) {
      endTime = time[batchSize - 1];
    }
    count += batchSize;
  }

  public void update(long[] time, int batchSize, int arrayOffset) {
    if (time[arrayOffset] < startTime) {
      startTime = time[arrayOffset];
    }
    if (time[arrayOffset + batchSize - 1] > this.endTime) {
      endTime = time[arrayOffset + batchSize - 1];
    }
    count += batchSize;
  }

  @SuppressWarnings("rawtypes")
  protected abstract void mergeStatisticsValue(Statistics stats);

  public boolean isEmpty() {
    return isEmpty;
  }

  public void setEmpty(boolean empty) {
    isEmpty = empty;
  }

  void updateStats(boolean value) {
    throw new UnsupportedOperationException();
  }

  void updateStats(int value) {
    throw new UnsupportedOperationException();
  }

  void updateStats(long value) {
    throw new UnsupportedOperationException();
  }

  void updateStats(float value) {
    throw new UnsupportedOperationException();
  }

  void updateStats(double value) {
    throw new UnsupportedOperationException();
  }

  void updateStats(Binary value) {
    throw new UnsupportedOperationException();
  }

  void updateStats(boolean[] values, int batchSize) {
    throw new UnsupportedOperationException();
  }

  void updateStats(int[] values, int batchSize) {
    throw new UnsupportedOperationException();
  }

  void updateStats(long[] values, int batchSize) {
    throw new UnsupportedOperationException();
  }

  void updateStats(float[] values, int batchSize) {
    throw new UnsupportedOperationException();
  }

  void updateStats(double[] values, int batchSize) {
    throw new UnsupportedOperationException();
  }

  void updateStats(Binary[] values, int batchSize) {
    throw new UnsupportedOperationException();
  }

  /**
   * This method with two parameters is only used by {@code unsequence} which
   * updates/inserts/deletes timestamp.
   *
   * @param min min timestamp
   * @param max max timestamp
   * @throws UnsupportedOperationException throw exception when executing this method
   */
  public void updateStats(long min, long max) {
    throw new UnsupportedOperationException();
  }

  public void updateStats(int min, int max) {
    throw new UnsupportedOperationException();
  }

  public void updateStats(float min, float max) {
    throw new UnsupportedOperationException();
  }

  public void updateStats(double min, double max) {
    throw new UnsupportedOperationException();
  }

  public long getStartTime() {
    return startTime;
  }

  public long getEndTime() {
    return endTime;
  }

  public int getCount() {
    return count;
  }

  public void setStartTime(long startTime) {
    this.startTime = startTime;
  }

  public void setEndTime(long endTime) {
    this.endTime = endTime;
  }

  public void setCount(int count) {
    this.count = count;
  }

  public boolean containedByTimeFilter(Filter timeFilter) {
    return timeFilter == null || timeFilter.containStartEndTime(getStartTime(), getEndTime());
  }

  public boolean hasNullValue(long timeRowCount) {
    return getCount() != timeRowCount;
  }

  @Override
  public String toString() {
    return "startTime: " + startTime + " endTime: " + endTime + " count: " + count;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    return o != null && getClass() == o.getClass();
  }

  @Override
  public int hashCode() {
    return Objects.hash(super.hashCode(), count, startTime, endTime);
  }
}
