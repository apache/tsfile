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

package org.apache.tsfile.read.reader;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.AbstractAlignedChunkMetadata;
import org.apache.tsfile.file.metadata.AlignedTimeSeriesMetadata;
import org.apache.tsfile.file.metadata.ChunkMetadata;
import org.apache.tsfile.file.metadata.IChunkMetadata;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.TimeseriesMetadata;
import org.apache.tsfile.file.metadata.statistics.TimeStatistics;
import org.apache.tsfile.i18n.Messages;
import org.apache.tsfile.read.TimeValuePair;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.common.BatchData;
import org.apache.tsfile.read.common.Chunk;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.read.reader.chunk.AlignedChunkReader;
import org.apache.tsfile.read.reader.chunk.ChunkReader;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.utils.TsPrimitiveType;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.ForkJoinTask;

/** Conveniently retrieve last points of all timeseries from a TsFile. */
public class TsFileLastReader
    implements AutoCloseable, Iterator<Pair<IDeviceID, List<Pair<String, TimeValuePair>>>> {

  private static final Logger LOGGER = LoggerFactory.getLogger(TsFileLastReader.class);

  private final TsFileSequenceReader sequenceReader;
  private boolean asyncIO = true;
  // when true, series without last value statistics will return a null TimeValuePair
  private boolean ignoreTypesWithoutStatistics = false;
  private Iterator<Pair<IDeviceID, List<TimeseriesMetadata>>> timeseriesMetadataIter;
  private Pair<IDeviceID, List<Pair<String, TimeValuePair>>> nextValue;

  private BlockingQueue<Pair<IDeviceID, List<Pair<String, TimeValuePair>>>> lastValueQueue;
  private ForkJoinTask<Void> asyncTask;

  public TsFileLastReader(String filePath) throws IOException {
    sequenceReader = new TsFileSequenceReader(filePath);
  }

  /**
   * @param filePath path of the TsFile
   * @param asyncIO use asynchronous IO or not
   * @param ignoreTypesWithoutStatistics whether to ignore series with blob type or object type (the
   *     returned TimeValuePair will be null)
   */
  public TsFileLastReader(String filePath, boolean asyncIO, boolean ignoreTypesWithoutStatistics)
      throws IOException {
    this(filePath);
    this.asyncIO = asyncIO;
    this.ignoreTypesWithoutStatistics = ignoreTypesWithoutStatistics;
  }

  @Override
  public boolean hasNext() {
    if (timeseriesMetadataIter == null) {
      try {
        init();
      } catch (IOException e) {
        LOGGER.error(
            Messages.get("log.read.last_reader_tsm_error"), sequenceReader.getFileName(), e);
        return false;
      }
    }

    // already meet the terminator
    if (nextValue != null) {
      return nextValue.getLeft() != null;
    }

    if (asyncIO) {
      return hasNextAsync();
    } else {
      return hasNextSync();
    }
  }

  private boolean hasNextSync() {
    if (!timeseriesMetadataIter.hasNext()) {
      nextValue = new Pair<>(null, null);
    } else {
      Pair<IDeviceID, List<TimeseriesMetadata>> next = timeseriesMetadataIter.next();
      try {
        nextValue = new Pair<>(next.left, convertToLastPoints(next.left, next.right));
      } catch (IOException e) {
        LOGGER.error(
            Messages.get("log.read.last_reader_tsm_error"), sequenceReader.getFileName(), e);
        return false;
      }
    }
    return nextValue.left != null;
  }

  private boolean hasNextAsync() {
    try {
      nextValue = lastValueQueue.take();
      if (nextValue.getLeft() == null) {
        // the terminator
        return false;
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    }
    return nextValue.left != null;
  }

  /**
   * @return (deviceId, measurementId, lastPoint)
   */
  @Override
  public Pair<IDeviceID, List<Pair<String, TimeValuePair>>> next() {
    if (!hasNext()) {
      throw new NoSuchElementException();
    }
    Pair<IDeviceID, List<Pair<String, TimeValuePair>>> ret = nextValue;
    nextValue = null;
    return ret;
  }

  private List<Pair<String, TimeValuePair>> convertToLastPoints(
      IDeviceID deviceId, List<TimeseriesMetadata> timeseriesMetadataList) throws IOException {
    boolean isAligned = timeseriesMetadataList.get(0).getTsDataType() == TSDataType.VECTOR;
    TimeseriesMetadata timeSeriesMeta = isAligned ? timeseriesMetadataList.get(0) : null;
    long alignedLastTime = 0;
    long alignedTimeCount = 0;
    if (isAligned) {
      TimeStatistics timeStatistics =
          (TimeStatistics) timeseriesMetadataList.get(0).getStatistics();
      alignedLastTime = timeStatistics.getLastValue();
      alignedTimeCount = timeStatistics.getCount();
    }

    Map<String, TimeseriesMetadata> metadataWithChunkMetadata = Collections.emptyMap();
    if (isAligned) {
      Set<String> measurementsNeedingChunkMetadata = new HashSet<>();
      boolean needsAlignedRead = false;
      for (TimeseriesMetadata meta : timeseriesMetadataList) {
        if (meta == timeSeriesMeta) {
          continue;
        }
        if (meta.getTsDataType().hasNoValueInStatistics()) {
          if (!ignoreTypesWithoutStatistics) {
            needsAlignedRead = true;
          }
        } else if (meta.getStatistics().getCount() != alignedTimeCount) {
          measurementsNeedingChunkMetadata.add(meta.getMeasurementId());
          needsAlignedRead = true;
        }
      }
      if (needsAlignedRead) {
        measurementsNeedingChunkMetadata.add(timeSeriesMeta.getMeasurementId());
        metadataWithChunkMetadata =
            sequenceReader.readTimeseriesMetadataForMeasurements(
                deviceId, null, measurementsNeedingChunkMetadata, true, null);
        timeSeriesMeta =
            metadataWithChunkMetadata.getOrDefault(
                timeSeriesMeta.getMeasurementId(), timeSeriesMeta);
      }
    }

    List<Pair<String, TimeValuePair>> list = new ArrayList<>();
    for (TimeseriesMetadata meta : timeseriesMetadataList) {
      TimeseriesMetadata metadata =
          metadataWithChunkMetadata.getOrDefault(meta.getMeasurementId(), meta);
      long lastTime = isAligned ? alignedLastTime : meta.getStatistics().getEndTime();
      Pair<String, TimeValuePair> stringTimeValuePairPair =
          convertToLastPoint(metadata, timeSeriesMeta, alignedTimeCount, lastTime);
      list.add(stringTimeValuePairPair);
    }
    return list;
  }

  private TimeValuePair readNonAlignedLastPoint(Chunk chunk) throws IOException {
    ChunkReader chunkReader = new ChunkReader(chunk);
    BatchData batchData = null;
    while (chunkReader.hasNextSatisfiedPage()) {
      batchData = chunkReader.nextPageData();
    }
    if (batchData != null) {
      return batchData.getLastPairBeforeOrEqualTimestamp(Long.MAX_VALUE);
    } else {
      return null;
    }
  }

  private Pair<String, TimeValuePair> convertToLastPoint(
      TimeseriesMetadata seriesMeta,
      TimeseriesMetadata timeSeriesMeta,
      long alignedTimeCount,
      long lastTime)
      throws IOException {
    boolean alignedValueHasNulls =
        timeSeriesMeta != null
            && seriesMeta != timeSeriesMeta
            && seriesMeta.getStatistics().getCount() != alignedTimeCount;
    if (!seriesMeta.getTsDataType().hasNoValueInStatistics() && !alignedValueHasNulls) {
      return new Pair<>(
          seriesMeta.getMeasurementId(),
          new TimeValuePair(
              lastTime,
              Type.fromTsDataType(
                      seriesMeta.getTsDataType() == TSDataType.VECTOR
                          ? TSDataType.INT64
                          : seriesMeta.getTsDataType())
                  .getTsPrimitiveType(
                      seriesMeta.getTsDataType() == TSDataType.VECTOR
                          ? lastTime
                          : seriesMeta.getStatistics().getLastValue())));
    } else {
      return readLastPoint(seriesMeta, timeSeriesMeta);
    }
  }

  private Pair<String, TimeValuePair> readLastPoint(
      TimeseriesMetadata seriesMeta, TimeseriesMetadata timeSeriesMeta) throws IOException {
    if (seriesMeta.getChunkMetadataList() == null) {
      return new Pair<>(seriesMeta.getMeasurementId(), null);
    }

    if (timeSeriesMeta != null) {
      return new Pair<>(
          seriesMeta.getMeasurementId(), readAlignedLastPoint(timeSeriesMeta, seriesMeta));
    }

    ChunkMetadata lastNonEmptyChunkMetadata = null;
    for (int i = seriesMeta.getChunkMetadataList().size() - 1; i >= 0; i--) {
      ChunkMetadata chunkMetadata = (ChunkMetadata) seriesMeta.getChunkMetadataList().get(i);
      if (chunkMetadata.getStatistics() == null || chunkMetadata.getStatistics().getCount() > 0) {
        // the chunk of a single chunk series must not be empty
        lastNonEmptyChunkMetadata = chunkMetadata;
        break;
      }
    }

    if (lastNonEmptyChunkMetadata == null) {
      return new Pair<>(seriesMeta.getMeasurementId(), null);
    }

    try (Chunk chunk = sequenceReader.readMemChunk(lastNonEmptyChunkMetadata)) {
      if (!isAligned) {
        return new Pair<>(seriesMeta.getMeasurementId(), readNonAlignedLastPoint(chunk));
      } else {
        return new Pair<>(
            seriesMeta.getMeasurementId(),
            readAlignedLastPoint(
                chunk, lastNonEmptyChunkMetadata, seriesMeta.getStatistics().getEndTime()));
      }
    }
  }

  private void init() throws IOException {
    timeseriesMetadataIter =
        sequenceReader.iterAllTimeseriesMetadata(false, !ignoreTypesWithoutStatistics);
    if (asyncIO) {
      int queueCapacity = 1024;
      lastValueQueue = new ArrayBlockingQueue<>(queueCapacity);
      asyncTask =
          ForkJoinPool.commonPool()
              .submit(
                  () -> {
                    try {
                      while (timeseriesMetadataIter.hasNext()) {
                        Pair<IDeviceID, List<TimeseriesMetadata>> deviceSeriesMetadata =
                            timeseriesMetadataIter.next();
                        lastValueQueue.put(
                            new Pair<>(
                                deviceSeriesMetadata.left,
                                convertToLastPoints(deviceSeriesMetadata.right)));
                      }
                    } catch (InterruptedException e) {
                      Thread.currentThread().interrupt();
                    } catch (Exception e) {
                      LOGGER.error(Messages.get("log.read.last_reader_tsm_meta_error"), e);
                    } finally {
                      try {
                        lastValueQueue.put(new Pair<>(null, null));
                      } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                      }
                    }
                    return null;
                  });
    }
  }

  @Override
  public void close() throws Exception {
    if (asyncIO && asyncTask != null) {
      asyncTask.cancel(true);
    }
    sequenceReader.close();
  }
}
