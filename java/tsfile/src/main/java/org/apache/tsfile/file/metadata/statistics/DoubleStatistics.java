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
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.utils.RamUsageEstimator;
import org.apache.tsfile.utils.ReadWriteIOUtils;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.util.Objects;

public class DoubleStatistics extends Statistics<Double> {

  public static final long INSTANCE_SIZE =
      RamUsageEstimator.shallowSizeOfInstance(DoubleStatistics.class);

  private double minValue;
  private double maxValue;
  private double firstValue;
  private double lastValue;
  private double sumValue;

  @Override
  public TSDataType getType() {
    return TSDataType.DOUBLE;
  }

  /** The output of this method should be identical to the method "serializeStats(outputStream)". */
  @Override
  public int getStatsSize() {
    return 40;
  }

  @Override
  public long getRetainedSizeInBytes() {
    return INSTANCE_SIZE;
  }

  /**
   * initialize double statistics.
   *
   * @param min min value
   * @param max max value
   * @param first the first value
   * @param last the last value
   * @param sum sum value
   */
  public void initializeStats(double min, double max, double first, double last, double sum) {
    this.minValue = min;
    this.maxValue = max;
    this.firstValue = first;
    this.lastValue = last;
    this.sumValue = sum;
  }

  private void updateStats(double minValue, double maxValue, double lastValue, double sumValue) {
    if (minValue < this.minValue) {
      this.minValue = minValue;
    }
    if (maxValue > this.maxValue) {
      this.maxValue = maxValue;
    }
    this.sumValue += sumValue;
    this.lastValue = lastValue;
  }

  private void updateStats(
      double minValue,
      double maxValue,
      double firstValue,
      double lastValue,
      double sumValue,
      long startTime,
      long endTime) {
    if (minValue < this.minValue) {
      this.minValue = minValue;
    }
    if (maxValue > this.maxValue) {
      this.maxValue = maxValue;
    }
    this.sumValue += sumValue;
    // only if endTime greater or equals to the current endTime need we update the last value
    // only if startTime less or equals to the current startTime need we update the first value
    // otherwise, just ignore
    if (shouldUpdateFirstValue(startTime)) {
      this.firstValue = firstValue;
    }
    if (shouldUpdateLastValue(endTime)) {
      this.lastValue = lastValue;
    }
  }

  @Override
  void updateStats(double value) {
    if (this.isEmpty) {
      initializeStats(value, value, value, value, value);
      isEmpty = false;
    } else {
      updateStats(value, value, value, value);
    }
  }

  @Override
  public void updateBatch(
      long[] timestamps, double[] values, boolean[] isNull, int batchSize, int arrayOffset) {
    updateTimeBatch(timestamps, isNull, batchSize, arrayOffset);
    boolean localEmpty = isEmpty;
    double localMin = minValue;
    double localMax = maxValue;
    double localFirst = firstValue;
    double localLast = lastValue;
    double localSum = sumValue;
    int end = arrayOffset + batchSize;
    for (int i = arrayOffset; i < end; i++) {
      if (isNull[i]) {
        continue;
      }
      double value = values[i];
      if (localEmpty) {
        localMin = value;
        localMax = value;
        localFirst = value;
        localLast = value;
        localSum = value;
        localEmpty = false;
      } else {
        if (value < localMin) {
          localMin = value;
        }
        if (value > localMax) {
          localMax = value;
        }
        localSum += value;
        localLast = value;
      }
    }
    isEmpty = localEmpty;
    minValue = localMin;
    maxValue = localMax;
    firstValue = localFirst;
    lastValue = localLast;
    sumValue = localSum;
  }

  @Override
  public void updateBatch(
      long[] timestamps,
      double[] values,
      BitMap bitMap,
      int bitMapOffset,
      int batchSize,
      int arrayOffset) {
    updateTimeBatch(timestamps, bitMap, bitMapOffset, batchSize, arrayOffset);
    boolean localEmpty = isEmpty;
    double localMin = minValue;
    double localMax = maxValue;
    double localFirst = firstValue;
    double localLast = lastValue;
    double localSum = sumValue;
    int end = arrayOffset + batchSize;
    for (int i = arrayOffset; i < end; i++) {
      if (bitMap != null && bitMap.isMarked(bitMapOffset + i - arrayOffset)) {
        continue;
      }
      double value = values[i];
      if (localEmpty) {
        localMin = value;
        localMax = value;
        localFirst = value;
        localLast = value;
        localSum = value;
        localEmpty = false;
      } else {
        if (value < localMin) {
          localMin = value;
        }
        if (value > localMax) {
          localMax = value;
        }
        localSum += value;
        localLast = value;
      }
    }
    isEmpty = localEmpty;
    minValue = localMin;
    maxValue = localMax;
    firstValue = localFirst;
    lastValue = localLast;
    sumValue = localSum;
  }

  @Override
  void updateStats(double[] values, int batchSize) {
    boolean localEmpty = isEmpty;
    double localMin = minValue;
    double localMax = maxValue;
    double localFirst = firstValue;
    double localLast = lastValue;
    double localSum = sumValue;
    for (int i = 0; i < batchSize; i++) {
      double value = values[i];
      if (localEmpty) {
        localMin = value;
        localMax = value;
        localFirst = value;
        localLast = value;
        localSum = value;
        localEmpty = false;
      } else {
        if (value < localMin) {
          localMin = value;
        }
        if (value > localMax) {
          localMax = value;
        }
        localSum += value;
        localLast = value;
      }
    }
    isEmpty = localEmpty;
    minValue = localMin;
    maxValue = localMax;
    firstValue = localFirst;
    lastValue = localLast;
    sumValue = localSum;
  }

  @Override
  public void updateStats(double minValue, double maxValue) {
    if (minValue < this.minValue) {
      this.minValue = minValue;
    }
    if (maxValue > this.maxValue) {
      this.maxValue = maxValue;
    }
  }

  @Override
  public Double getMinValue() {
    return minValue;
  }

  @Override
  public Double getMaxValue() {
    return maxValue;
  }

  @Override
  public Double getFirstValue() {
    return firstValue;
  }

  @Override
  public Double getLastValue() {
    return lastValue;
  }

  @Override
  public double getSumDoubleValue() {
    return sumValue;
  }

  @Override
  public long getSumLongValue() {
    throw new StatisticsClassException(
        Messages.format("error.file.stats_unsupported", TSDataType.DOUBLE, "long sum"));
  }

  @SuppressWarnings("rawtypes")
  @Override
  protected void mergeStatisticsValue(Statistics stats) {
    if (stats instanceof DoubleStatistics
        || stats instanceof FloatStatistics
        || stats instanceof IntegerStatistics
        || stats instanceof LongStatistics) {
      if (this.isEmpty) {
        initializeStats(
            ((Number) stats.getMinValue()).doubleValue(),
            ((Number) stats.getMaxValue()).doubleValue(),
            ((Number) stats.getFirstValue()).doubleValue(),
            ((Number) stats.getLastValue()).doubleValue(),
            stats.getSumDoubleValue());
        isEmpty = false;
      } else {
        updateStats(
            ((Number) stats.getMinValue()).doubleValue(),
            ((Number) stats.getMaxValue()).doubleValue(),
            ((Number) stats.getFirstValue()).doubleValue(),
            ((Number) stats.getLastValue()).doubleValue(),
            stats.getSumDoubleValue(),
            stats.getStartTime(),
            stats.getEndTime());
      }
    } else {
      throw new StatisticsClassException(this.getClass(), stats.getClass());
    }
  }

  @Override
  public int serializeStats(OutputStream outputStream) throws IOException {
    int byteLen = 0;
    byteLen += ReadWriteIOUtils.write(minValue, outputStream);
    byteLen += ReadWriteIOUtils.write(maxValue, outputStream);
    byteLen += ReadWriteIOUtils.write(firstValue, outputStream);
    byteLen += ReadWriteIOUtils.write(lastValue, outputStream);
    byteLen += ReadWriteIOUtils.write(sumValue, outputStream);
    return byteLen;
  }

  @Override
  public void deserialize(InputStream inputStream) throws IOException {
    this.minValue = ReadWriteIOUtils.readDouble(inputStream);
    this.maxValue = ReadWriteIOUtils.readDouble(inputStream);
    this.firstValue = ReadWriteIOUtils.readDouble(inputStream);
    this.lastValue = ReadWriteIOUtils.readDouble(inputStream);
    this.sumValue = ReadWriteIOUtils.readDouble(inputStream);
  }

  @Override
  public void deserialize(ByteBuffer byteBuffer) {
    this.minValue = ReadWriteIOUtils.readDouble(byteBuffer);
    this.maxValue = ReadWriteIOUtils.readDouble(byteBuffer);
    this.firstValue = ReadWriteIOUtils.readDouble(byteBuffer);
    this.lastValue = ReadWriteIOUtils.readDouble(byteBuffer);
    this.sumValue = ReadWriteIOUtils.readDouble(byteBuffer);
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    if (!super.equals(o)) {
      return false;
    }
    double e = 0.00001;
    DoubleStatistics that = (DoubleStatistics) o;
    return Math.abs(that.minValue - minValue) < e
        && Math.abs(that.maxValue - maxValue) < e
        && Math.abs(that.firstValue - firstValue) < e
        && Math.abs(that.lastValue - lastValue) < e
        && Math.abs(that.sumValue - sumValue) < e;
  }

  @Override
  public int hashCode() {
    return Objects.hash(super.hashCode(), minValue, maxValue, firstValue, lastValue, sumValue);
  }

  @Override
  public String toString() {
    return super.toString()
        + " [minValue:"
        + minValue
        + ",maxValue:"
        + maxValue
        + ",firstValue:"
        + firstValue
        + ",lastValue:"
        + lastValue
        + ",sumValue:"
        + sumValue
        + "]";
  }
}
