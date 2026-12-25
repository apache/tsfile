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

import org.apache.tsfile.encoding.decoder.Decoder;
import org.apache.tsfile.encrypt.IDecryptor;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.header.PageHeader;
import org.apache.tsfile.file.metadata.ChunkMetadata;
import org.apache.tsfile.file.metadata.IChunkMetadata;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.TimeseriesMetadata;
import org.apache.tsfile.file.metadata.statistics.Statistics;
import org.apache.tsfile.file.metadata.statistics.TimeStatistics;
import org.apache.tsfile.i18n.Messages;
import org.apache.tsfile.read.TimeValuePair;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.common.BatchData;
import org.apache.tsfile.read.common.Chunk;
import org.apache.tsfile.read.common.TimeRange;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.read.reader.chunk.ChunkReader;
import org.apache.tsfile.read.reader.page.TimePageReader;
import org.apache.tsfile.read.reader.page.ValuePageReader;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.utils.TsPrimitiveType;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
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
    List<Pair<String, TimeValuePair>> points = new ArrayList<>(timeseriesMetadataList.size());
    TimeseriesMetadata first = timeseriesMetadataList.get(0);
    if (first.getTsDataType() == TSDataType.VECTOR) {
      return convertToAlignedLastPoints(deviceId, timeseriesMetadataList, first, points);
    }
    for (TimeseriesMetadata series : timeseriesMetadataList) {
      TimeValuePair point =
          series.getTsDataType().hasNoValueInStatistics()
              ? readNonAlignedLastPoint(series)
              : pointFromStatistics(series, series.getStatistics().getEndTime());
      points.add(new Pair<>(series.getMeasurementId(), point));
    }
    return points;
  }

  private List<Pair<String, TimeValuePair>> convertToAlignedLastPoints(
      IDeviceID deviceId,
      List<TimeseriesMetadata> measurements,
      TimeseriesMetadata timeSeries,
      List<Pair<String, TimeValuePair>> points)
      throws IOException {
    TimeStatistics timeStatistics = (TimeStatistics) timeSeries.getStatistics();
    long lastTime = timeStatistics.getLastValue();
    points.add(
        new Pair<>(
            timeSeries.getMeasurementId(),
            new TimeValuePair(
                lastTime, Type.fromTsDataType(TSDataType.INT64).getTsPrimitiveType(lastTime))));

    // A file can contain raw copied chunks with different value merge policies. When the
    // last row reaches the upper time bound, timestamp order and write order select that row.
    boolean lastValueMatchesLastTime = lastTime == timeStatistics.getEndTime();
    List<Integer> columnsToRead = new ArrayList<>();
    Set<String> measurementsNeedingChunkMetadata = new HashSet<>();
    for (int i = 1; i < measurements.size(); i++) {
      TimeseriesMetadata series = measurements.get(i);
      Statistics<?> statistics = series.getStatistics();
      TimeValuePair point = null;
      if (statistics.getCount() > 0) {
        if (series.getTsDataType().hasNoValueInStatistics()) {
          if (!ignoreTypesWithoutStatistics) {
            columnsToRead.add(i);
          }
        } else if (lastValueMatchesLastTime
            && statistics.getCount() == timeStatistics.getCount()
            && statistics.getLastValue() != null) {
          point = pointFromStatistics(series, lastTime);
        } else {
          columnsToRead.add(i);
          measurementsNeedingChunkMetadata.add(series.getMeasurementId());
        }
      }
      points.add(new Pair<>(series.getMeasurementId(), point));
    }
    if (columnsToRead.isEmpty()) {
      return points;
    }

    measurementsNeedingChunkMetadata.add(timeSeries.getMeasurementId());
    Map<String, TimeseriesMetadata> metadataWithChunks =
        sequenceReader.readTimeseriesMetadataForMeasurements(
            deviceId, null, measurementsNeedingChunkMetadata, true, null);
    List<IChunkMetadata> timeChunks =
        metadataWithChunks.get(timeSeries.getMeasurementId()).getChunkMetadataList();
    Map<Integer, List<Integer>> columnsByTimeChunk = new HashMap<>();
    Map<Integer, Integer> valueChunkIndexByColumn = new HashMap<>();
    for (int column : columnsToRead) {
      TimeseriesMetadata series = measurements.get(column);
      List<IChunkMetadata> valueChunks =
          metadataWithChunks.getOrDefault(series.getMeasurementId(), series).getChunkMetadataList();
      int lastChunkIndex = lastNonEmptyChunkIndex(valueChunks);
      if (lastChunkIndex >= 0) {
        IChunkMetadata valueChunk = valueChunks.get(lastChunkIndex);
        int timeChunkIndex = findAlignedTimeChunkIndex(timeChunks, valueChunk);
        if (timeChunkIndex < 0) {
          throw new IOException("Aligned time chunk is missing for the corresponding value chunk");
        }
        valueChunkIndexByColumn.put(column, lastChunkIndex);
        columnsByTimeChunk
            .computeIfAbsent(timeChunkIndex, ignored -> new ArrayList<>())
            .add(column);
      }
    }
    for (Map.Entry<Integer, List<Integer>> entry : columnsByTimeChunk.entrySet()) {
      ChunkMetadata timeChunkMetadata = (ChunkMetadata) timeChunks.get(entry.getKey());
      Map<Integer, long[]> timesByPage = new HashMap<>();
      for (int column : entry.getValue()) {
        TimeseriesMetadata series = measurements.get(column);
        ChunkMetadata valueChunkMetadata =
            (ChunkMetadata)
                metadataWithChunks
                    .getOrDefault(series.getMeasurementId(), series)
                    .getChunkMetadataList()
                    .get(valueChunkIndexByColumn.get(column));
        points.get(column).right =
            readAlignedLastPoint(valueChunkMetadata, timeChunkMetadata, timesByPage);
      }
    }
    return points;
  }

  private static int findAlignedTimeChunkIndex(
      List<IChunkMetadata> timeChunks, IChunkMetadata valueChunk) {
    int matchingTimeChunkIndex = -1;
    long matchingTimeChunkOffset = Long.MIN_VALUE;
    long valueChunkOffset = valueChunk.getOffsetOfChunkHeader();
    for (int i = 0; i < timeChunks.size(); i++) {
      long timeChunkOffset = timeChunks.get(i).getOffsetOfChunkHeader();
      if (timeChunkOffset < valueChunkOffset && timeChunkOffset > matchingTimeChunkOffset) {
        matchingTimeChunkIndex = i;
        matchingTimeChunkOffset = timeChunkOffset;
      }
    }
    return matchingTimeChunkIndex;
  }

  private static TimeValuePair pointFromStatistics(TimeseriesMetadata series, long time) {
    return new TimeValuePair(
        time,
        Type.fromTsDataType(series.getTsDataType())
            .getTsPrimitiveType(series.getStatistics().getLastValue()));
  }

  private static int lastNonEmptyChunkIndex(List<IChunkMetadata> chunks) {
    if (chunks != null) {
      for (int i = chunks.size() - 1; i >= 0; i--) {
        Statistics<?> statistics = chunks.get(i).getStatistics();
        if (statistics == null || statistics.getCount() > 0) {
          return i;
        }
      }
    }
    return -1;
  }

  private TimeValuePair readNonAlignedLastPoint(TimeseriesMetadata series) throws IOException {
    List<IChunkMetadata> chunks = series.getChunkMetadataList();
    int lastChunkIndex = lastNonEmptyChunkIndex(chunks);
    if (lastChunkIndex < 0) {
      return null;
    }
    Chunk chunk = sequenceReader.readMemChunk((ChunkMetadata) chunks.get(lastChunkIndex));
    try (ChunkReader reader = new ChunkReader(chunk)) {
      BatchData batch = null;
      while (reader.hasNextSatisfiedPage()) {
        batch = reader.nextPageData();
      }
      return batch == null ? null : batch.getLastPairBeforeOrEqualTimestamp(Long.MAX_VALUE);
    }
  }

  private record PageLocation(PageHeader header, int dataOffset, int pageIndex) {}

  private TimeValuePair readAlignedLastPoint(
      ChunkMetadata valueMetadata, ChunkMetadata timeMetadata, Map<Integer, long[]> timesByPage)
      throws IOException {
    try (Chunk chunk = sequenceReader.readMemChunk(valueMetadata)) {
      ByteBuffer chunkData = chunk.getData();
      List<PageLocation> pages = new ArrayList<>();
      // Page sizes are stored at the front of each page, so locate the last nonempty page
      // by walking headers without decrypting or decompressing earlier page bodies.
      for (int pageIndex = 0; chunkData.hasRemaining(); pageIndex++) {
        PageHeader header = readPageHeader(chunk);
        int dataOffset = chunkData.position();
        if (header.getUncompressedSize() > 0) {
          pages.add(new PageLocation(header, dataOffset, pageIndex));
        }
        chunkData.position(chunkData.position() + header.getCompressedSize());
      }
      TSDataType type = chunk.getHeader().getDataType();
      for (int pageIndex = pages.size() - 1; pageIndex >= 0; pageIndex--) {
        PageLocation page = pages.get(pageIndex);
        if (page.header().getStatistics() != null
            && page.header().getStatistics().getCount() == 0) {
          continue;
        }
        long[] timestamps = timesByPage.get(page.pageIndex());
        if (timestamps == null) {
          timestamps = readTimePageTimestamps(timeMetadata, page.pageIndex());
          timesByPage.put(page.pageIndex(), timestamps);
        }
        chunkData.position(page.dataOffset());
        ValuePageReader reader =
            new ValuePageReader(
                page.header(),
                readPageData(chunk, page.header(), page.pageIndex()),
                type,
                Decoder.getDecoderByType(chunk.getHeader().getEncodingType(), type));
        reader.setDeleteIntervalList(valueMetadata.getDeleteIntervalList());
        TimeValuePair lastPoint = null;
        for (int rowIndex = 0; rowIndex < reader.getSize(); rowIndex++) {
          long timestamp = timestamps[rowIndex];
          TsPrimitiveType value = reader.nextValue(timestamp, rowIndex);
          if (value != null && !isDeleted(timeMetadata.getDeleteIntervalList(), timestamp)) {
            lastPoint = new TimeValuePair(timestamp, value);
          }
        }
        if (lastPoint != null) {
          return lastPoint;
        }
      }
      return null;
    }
  }

  private static PageHeader readPageHeader(Chunk chunk) {
    return chunk.isSinglePageChunk()
        ? PageHeader.deserializeFrom(chunk.getData(), chunk.getChunkStatistic())
        : PageHeader.deserializeFrom(chunk.getData(), chunk.getHeader().getDataType());
  }

  private static ByteBuffer readPageData(Chunk chunk, PageHeader header, int pageIndex)
      throws IOException {
    return ChunkReader.deserializePageData(
        header,
        chunk.getData(),
        chunk.getHeader(),
        IDecryptor.getDecryptor(chunk.getEncryptParam()),
        chunk.getEncryptParam(),
        pageIndex);
  }

  private long[] readTimePageTimestamps(ChunkMetadata metadata, int requestedPageIndex)
      throws IOException {
    try (Chunk chunk = sequenceReader.readMemChunk(metadata)) {
      for (int pageIndex = 0; chunk.getData().hasRemaining(); pageIndex++) {
        PageHeader header = readPageHeader(chunk);
        if (pageIndex == requestedPageIndex) {
          TimePageReader reader =
              new TimePageReader(
                  header,
                  readPageData(chunk, header, pageIndex),
                  Decoder.getDecoderByType(chunk.getHeader().getEncodingType(), TSDataType.INT64));
          return reader.getNextTimeBatch();
        }
        chunk.getData().position(chunk.getData().position() + header.getCompressedSize());
      }
    }
    throw new IOException("Aligned time page is missing for the corresponding value page");
  }

  private static boolean isDeleted(List<TimeRange> intervals, long timestamp) {
    if (intervals != null) {
      for (TimeRange interval : intervals) {
        if (interval.contains(timestamp)) {
          return true;
        }
      }
    }
    return false;
  }

  private void init() throws IOException {
    timeseriesMetadataIter =
        sequenceReader.iterAllTimeseriesMetadata(!ignoreTypesWithoutStatistics, false);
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
                                convertToLastPoints(
                                    deviceSeriesMetadata.left, deviceSeriesMetadata.right)));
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
