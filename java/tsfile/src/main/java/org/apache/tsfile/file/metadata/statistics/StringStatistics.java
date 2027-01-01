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

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.exception.filter.StatisticsClassException;
import org.apache.tsfile.i18n.Messages;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.utils.RamUsageEstimator;
import org.apache.tsfile.utils.ReadWriteIOUtils;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.util.Objects;

import static org.apache.tsfile.utils.RamUsageEstimator.sizeOfCharArray;

public class StringStatistics extends Statistics<Binary> {
  public static final long INSTANCE_SIZE =
      RamUsageEstimator.shallowSizeOfInstance(StringStatistics.class)
          + 4 * RamUsageEstimator.shallowSizeOfInstance(Binary.class);

  private static final Binary EMPTY_VALUE = new Binary("", TSFileConfig.STRING_CHARSET);

  private Binary firstValue = EMPTY_VALUE;
  private Binary lastValue = EMPTY_VALUE;
  private Binary minValue = EMPTY_VALUE;
  private Binary maxValue = EMPTY_VALUE;

  @Override
  public TSDataType getType() {
    return TSDataType.STRING;
  }

  /** The output of this method should be identical to the method "serializeStats(outputStream)". */
  @Override
  public int getStatsSize() {
    return 4 * 4
        + getValueLength(firstValue)
        + getValueLength(lastValue)
        + getValueLength(minValue)
        + getValueLength(maxValue);
  }

  @Override
  public long getRetainedSizeInBytes() {
    return INSTANCE_SIZE
        + getValueRetainedSize(firstValue)
        + getValueRetainedSize(lastValue)
        + getValueRetainedSize(minValue)
        + getValueRetainedSize(maxValue);
  }

  private static int getValueLength(Binary value) {
    return value == null || value.getValues() == null ? 0 : value.getValues().length;
  }

  private static long getValueRetainedSize(Binary value) {
    return value == null || value.getLength() <= 0 ? 0 : sizeOfCharArray(value.getLength());
  }

  // Null values sort below every non-null string, including the empty string.
  private static int compareValues(Binary left, Binary right) {
    boolean leftIsNull = left == null || left.getValues() == null;
    boolean rightIsNull = right == null || right.getValues() == null;
    if (leftIsNull && rightIsNull) {
      return 0;
    }
    if (leftIsNull) {
      return -1;
    }
    if (rightIsNull) {
      return 1;
    }
    return left.compareTo(right);
  }

  private static int hashValue(Binary value) {
    return value == null || value.getValues() == null ? 0 : value.hashCode();
  }

  public void initializeStats(Binary first, Binary last, Binary min, Binary max) {
    this.firstValue = first;
    this.lastValue = last;
    this.minValue = min;
    this.maxValue = max;
  }

  private void updateStats(Binary minValue, Binary maxValue, Binary lastValue) {
    if (compareValues(this.minValue, minValue) > 0) {
      this.minValue = minValue;
    }
    if (compareValues(this.maxValue, maxValue) < 0) {
      this.maxValue = maxValue;
    }
    this.lastValue = lastValue;
  }

  private void updateStats(
      Binary firstValue,
      Binary lastValue,
      Binary minValue,
      Binary maxValue,
      long startTime,
      long endTime) {
    // only if endTime greater or equals to the current endTime need we update the last value
    // only if startTime less or equals to the current startTime need we update the first value
    // otherwise, just ignore
    if (compareValues(this.minValue, minValue) > 0) {
      this.minValue = minValue;
    }
    if (compareValues(this.maxValue, maxValue) < 0) {
      this.maxValue = maxValue;
    }
    if (shouldUpdateFirstValue(startTime)) {
      this.firstValue = firstValue;
    }
    if (shouldUpdateLastValue(endTime)) {
      this.lastValue = lastValue;
    }
  }

  @Override
  public Binary getMinValue() {
    return minValue;
  }

  @Override
  public Binary getMaxValue() {
    return maxValue;
  }

  @Override
  public Binary getFirstValue() {
    return firstValue;
  }

  @Override
  public Binary getLastValue() {
    return lastValue;
  }

  @Override
  public double getSumDoubleValue() {
    throw new StatisticsClassException(
        Messages.format("error.file.stats_unsupported", TSDataType.STRING, "double sum"));
  }

  @Override
  public long getSumLongValue() {
    throw new StatisticsClassException(
        Messages.format("error.file.stats_unsupported", TSDataType.STRING, "long sum"));
  }

  @SuppressWarnings("rawtypes")
  @Override
  protected void mergeStatisticsValue(Statistics stats) {
    if (stats instanceof StringStatistics) {
      if (isEmpty) {
        initializeStats(
            ((Binary) stats.getFirstValue()),
            ((Binary) stats.getLastValue()),
            ((Binary) stats.getMinValue()),
            ((Binary) stats.getMaxValue()));
        isEmpty = false;
      } else {
        updateStats(
            ((Binary) stats.getFirstValue()),
            ((Binary) stats.getLastValue()),
            ((Binary) stats.getMinValue()),
            ((Binary) stats.getMaxValue()),
            stats.getStartTime(),
            stats.getEndTime());
      }
    } else {
      throw new StatisticsClassException(this.getClass(), stats.getClass());
    }
  }

  @Override
  void updateStats(Binary value) {
    updateStringStats(value);
  }

  /**
   * Fast path for scalar writes. It avoids the generic {@code update(time, value)} dispatch and the
   * virtual {@code updateStats} call that the base implementation performs for every string value.
   */
  @Override
  public void update(long time, Binary value) {
    super.update(time);
    updateStringStats(value);
  }

  private void updateStringStats(Binary value) {
    if (isEmpty) {
      initializeStats(value, value, value, value);
      isEmpty = false;
    } else if (value != lastValue) {
      updateStats(value, value, value);
    }
  }

  @Override
  public void updateBatch(
      long[] timestamps, Binary[] values, boolean[] isNull, int batchSize, int arrayOffset) {
    updateTimeBatch(timestamps, isNull, batchSize, arrayOffset);
    updateValueBatch(values, isNull, null, 0, arrayOffset, batchSize);
  }

  @Override
  public void updateBatch(
      long[] timestamps,
      Binary[] values,
      BitMap bitMap,
      int bitMapOffset,
      int batchSize,
      int arrayOffset) {
    updateTimeBatch(timestamps, bitMap, bitMapOffset, batchSize, arrayOffset);
    updateValueBatch(values, null, bitMap, bitMapOffset, arrayOffset, batchSize);
  }

  @Override
  void updateStats(Binary[] values, int batchSize) {
    updateValueBatch(values, null, null, 0, 0, batchSize);
  }

  /**
   * Field-hoisted batch update shared by the array and BitMap paths. The scalar path dispatches
   * through {@link #updateStats(Binary)} for every value; this keeps min, max and last in local
   * variables and only performs the comparisons when the value object differs from the last one.
   */
  private void updateValueBatch(
      Binary[] values,
      boolean[] isNull,
      BitMap bitMap,
      int bitMapOffset,
      int arrayOffset,
      int batchSize) {
    boolean localEmpty = isEmpty;
    Binary localMin = minValue;
    Binary localMax = maxValue;
    Binary localFirst = firstValue;
    Binary localLast = lastValue;
    int end = arrayOffset + batchSize;
    for (int i = arrayOffset; i < end; i++) {
      if (isNull != null
          ? isNull[i]
          : bitMap != null && bitMap.isMarked(bitMapOffset + i - arrayOffset)) {
        continue;
      }
      Binary value = values[i];
      if (localEmpty) {
        localMin = value;
        localMax = value;
        localFirst = value;
        localLast = value;
        localEmpty = false;
      } else if (value != localLast) {
        if (localMin.compareTo(value) > 0) {
          localMin = value;
        }
        if (localMax.compareTo(value) < 0) {
          localMax = value;
        }
        localLast = value;
      }
    }
    isEmpty = localEmpty;
    minValue = localMin;
    maxValue = localMax;
    firstValue = localFirst;
    lastValue = localLast;
  }

  @Override
  public int serializeStats(OutputStream outputStream) throws IOException {
    int byteLen = 0;
    byteLen += ReadWriteIOUtils.write(firstValue, outputStream);
    byteLen += ReadWriteIOUtils.write(lastValue, outputStream);
    byteLen += ReadWriteIOUtils.write(minValue, outputStream);
    byteLen += ReadWriteIOUtils.write(maxValue, outputStream);
    return byteLen;
  }

  @Override
  public void deserialize(InputStream inputStream) throws IOException {
    this.firstValue = ReadWriteIOUtils.readBinary(inputStream);
    this.lastValue = ReadWriteIOUtils.readBinary(inputStream);
    this.minValue = ReadWriteIOUtils.readBinary(inputStream);
    this.maxValue = ReadWriteIOUtils.readBinary(inputStream);
  }

  @Override
  public void deserialize(ByteBuffer byteBuffer) {
    this.firstValue = ReadWriteIOUtils.readBinary(byteBuffer);
    this.lastValue = ReadWriteIOUtils.readBinary(byteBuffer);
    this.minValue = ReadWriteIOUtils.readBinary(byteBuffer);
    this.maxValue = ReadWriteIOUtils.readBinary(byteBuffer);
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
    StringStatistics that = (StringStatistics) o;
    return compareValues(firstValue, that.firstValue) == 0
        && compareValues(lastValue, that.lastValue) == 0
        && compareValues(minValue, that.minValue) == 0
        && compareValues(maxValue, that.maxValue) == 0;
  }

  @Override
  public int hashCode() {
    return Objects.hash(
        hashValue(firstValue), hashValue(lastValue), hashValue(minValue), hashValue(maxValue));
  }

  @Override
  public String toString() {
    return super.toString()
        + " [firstValue:"
        + firstValue
        + ", lastValue:"
        + lastValue
        + ", minValue:"
        + minValue
        + ", maxValue:"
        + maxValue
        + "]";
  }
}
