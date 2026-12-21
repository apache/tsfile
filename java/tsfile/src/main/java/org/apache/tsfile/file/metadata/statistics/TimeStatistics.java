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
import org.apache.tsfile.i18n.Messages;
import org.apache.tsfile.utils.RamUsageEstimator;
import org.apache.tsfile.utils.ReadWriteForEncodingUtils;
import org.apache.tsfile.utils.ReadWriteIOUtils;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.util.Objects;

public class TimeStatistics extends Statistics<Long> {

  public static final long INSTANCE_SIZE =
      RamUsageEstimator.shallowSizeOfInstance(TimeStatistics.class);

  private static final String TIME = "Time";
  private static final String UPDATE_STATS = "update stats";

  private long firstValue = Long.MAX_VALUE;
  private long lastValue = Long.MIN_VALUE;

  @Override
  public TSDataType getType() {
    return TSDataType.VECTOR;
  }

  /** The output of this method should be identical to the method "serializeStats(outputStream)". */
  @Override
  public int getStatsSize() {
    return Long.BYTES * 2;
  }

  @Override
  public int getSerializedSize() {
    return super.getSerializedSize() + ReadWriteForEncodingUtils.uVarIntSize(-1);
  }

  @Override
  public long getRetainedSizeInBytes() {
    return INSTANCE_SIZE;
  }

  @Override
  public void update(long time) {
    if (getCount() == 0) {
      firstValue = time;
    }
    lastValue = time;
    super.update(time);
    setEmpty(false);
  }

  @Override
  public void update(long[] time, int batchSize) {
    if (batchSize == 0) {
      return;
    }
    if (getCount() == 0) {
      firstValue = time[0];
    }
    lastValue = time[batchSize - 1];
    super.update(time, batchSize);
    setEmpty(false);
  }

  @Override
  public void update(long[] time, int batchSize, int arrayOffset) {
    if (batchSize == 0) {
      return;
    }
    if (getCount() == 0) {
      firstValue = time[arrayOffset];
    }
    lastValue = time[arrayOffset + batchSize - 1];
    super.update(time, batchSize, arrayOffset);
    setEmpty(false);
  }

  @Override
  public Long getMinValue() {
    return getStartTime();
  }

  @Override
  public Long getMaxValue() {
    return getEndTime();
  }

  @Override
  public Long getFirstValue() {
    return firstValue;
  }

  @Override
  public Long getLastValue() {
    return lastValue;
  }

  @Override
  public double getSumDoubleValue() {
    throw new StatisticsClassException(
        Messages.format("error.file.stats_unsupported", TIME, "double sum"));
  }

  @Override
  public long getSumLongValue() {
    throw new StatisticsClassException(
        Messages.format("error.file.stats_unsupported", TIME, "long sum"));
  }

  @Override
  void updateStats(long value) {
    throw new StatisticsClassException(
        Messages.format("error.file.stats_unsupported", TIME, UPDATE_STATS));
  }

  @Override
  void updateStats(long[] values, int batchSize) {
    throw new StatisticsClassException(
        Messages.format("error.file.stats_unsupported", TIME, UPDATE_STATS));
  }

  @Override
  public void updateStats(long minValue, long maxValue) {
    throw new StatisticsClassException(
        Messages.format("error.file.stats_unsupported", TIME, UPDATE_STATS));
  }

  @SuppressWarnings("rawtypes")
  @Override
  protected void mergeStatisticsValue(Statistics stats) {
    TimeStatistics timeStatistics = (TimeStatistics) stats;
    if (isEmpty) {
      firstValue = timeStatistics.firstValue;
      lastValue = timeStatistics.lastValue;
      return;
    }
    // Time statistics describe the timestamp sequence, so merging pages must preserve their
    // write order even when their timestamp ranges overlap or are out of order.
    lastValue = timeStatistics.lastValue;
  }

  @Override
  public int serialize(OutputStream outputStream) throws IOException {
    // A negative count is impossible for legacy statistics and marks the extended time layout.
    int byteLen = ReadWriteForEncodingUtils.writeUnsignedVarInt(-1, outputStream);
    return byteLen + super.serialize(outputStream);
  }

  @Override
  public int serializeStats(OutputStream outputStream) throws IOException {
    return ReadWriteIOUtils.write(firstValue, outputStream)
        + ReadWriteIOUtils.write(lastValue, outputStream);
  }

  @Override
  public void deserialize(InputStream inputStream) throws IOException {
    firstValue = ReadWriteIOUtils.readLong(inputStream);
    lastValue = ReadWriteIOUtils.readLong(inputStream);
  }

  @Override
  public void deserialize(ByteBuffer byteBuffer) {
    firstValue = ReadWriteIOUtils.readLong(byteBuffer);
    lastValue = ReadWriteIOUtils.readLong(byteBuffer);
  }

  void deserialize(InputStream inputStream, boolean hasFirstAndLast) throws IOException {
    if (hasFirstAndLast) {
      deserialize(inputStream);
    } else {
      firstValue = getStartTime();
      lastValue = getEndTime();
    }
  }

  void deserialize(ByteBuffer byteBuffer, boolean hasFirstAndLast) {
    if (hasFirstAndLast) {
      deserialize(byteBuffer);
    } else {
      firstValue = getStartTime();
      lastValue = getEndTime();
    }
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    TimeStatistics that = (TimeStatistics) o;
    // First and last values preserve write order and may differ after metadata is merged by time.
    // Keep equality aligned with the timestamp bounds used by reader statistics checks.
    return getCount() == that.getCount()
        && getStartTime() == that.getStartTime()
        && getEndTime() == that.getEndTime();
  }

  @Override
  public int hashCode() {
    return Objects.hash(getCount(), getStartTime(), getEndTime());
  }
}
