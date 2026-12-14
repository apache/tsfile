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

package org.apache.tsfile.read.reader.block;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.AbstractAlignedChunkMetadata;
import org.apache.tsfile.file.metadata.IChunkMetadata;
import org.apache.tsfile.i18n.Messages;
import org.apache.tsfile.read.common.BatchData;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.common.block.column.VariantColumn;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.read.controller.IChunkLoader;
import org.apache.tsfile.read.controller.IMetadataQuerier;
import org.apache.tsfile.read.expression.ExpressionTree;
import org.apache.tsfile.read.filter.basic.Filter;
import org.apache.tsfile.read.query.executor.task.DeviceQueryTask;
import org.apache.tsfile.read.reader.series.AbstractFileSeriesReader;
import org.apache.tsfile.read.reader.series.FileSeriesReader;
import org.apache.tsfile.utils.TsPrimitiveType;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.NoSuchElementException;

public class SingleDeviceTsBlockReader implements TsBlockReader {

  private static final Logger LOGGER = LoggerFactory.getLogger(SingleDeviceTsBlockReader.class);
  private final DeviceQueryTask task;
  private final ExpressionTree measurementExpression;
  private final int blockSize;

  private final TsBlock currentBlock;
  private boolean lastBlockReturned = true;
  private final Map<String, MeasurementColumnContext> measureColumnContextMap;
  private final Map<String, IdColumnContext> idColumnContextMap;

  private Long nextTime;
  private boolean closed;

  public SingleDeviceTsBlockReader(
      DeviceQueryTask task,
      IMetadataQuerier metadataQuerier,
      IChunkLoader chunkLoader,
      int blockSize,
      ExpressionTree timeExpression,
      ExpressionTree measurementFilter)
      throws IOException {
    this.task = task;
    this.blockSize = blockSize;
    this.measurementExpression = measurementFilter;

    this.measureColumnContextMap = new HashMap<>();
    this.idColumnContextMap = new HashMap<>();

    try {
      final List<List<IChunkMetadata>> chunkMetadataLists =
          metadataQuerier.getChunkMetadataLists(
              task.getDeviceID(),
              task.getColumnMapping().getMeasurementColumns(),
              task.getIndexRoot());

      Map<String, TSDataType> types = Map.of();
      for (String name : task.getColumnNames()) {
        if (task.getTableSchema().findColumnSchema(name).getType() == TSDataType.VARIANT) {
          types = physicalTypes(chunkMetadataLists);
          break;
        }
      }
      this.currentBlock =
          TsBlock.buildTsBlock(task.getColumnNames(), task.getTableSchema(), blockSize, types);
      Filter timeFilter = timeExpression == null ? null : timeExpression.toFilter();
      for (List<IChunkMetadata> chunkMetadataList : chunkMetadataLists) {
        constructColumnContext(chunkMetadataList, chunkLoader, timeFilter);
      }

      for (String idColumn : task.getColumnMapping().getIdColumns()) {
        final List<Integer> columnPosInResult = task.getColumnMapping().getColumnPos(idColumn);
        // the first segment in DeviceId is the table name
        final int columnPosInId = task.getTableSchema().findIdColumnOrder(idColumn) + 1;
        idColumnContextMap.put(idColumn, new IdColumnContext(columnPosInResult, columnPosInId));
      }
    } catch (IOException | RuntimeException | Error e) {
      closeAfterFailure(e);
      throw e;
    }
  }

  private static Map<String, TSDataType> physicalTypes(List<List<IChunkMetadata>> lists) {
    Map<String, TSDataType> types = new HashMap<>();
    for (List<IChunkMetadata> chunks : lists) {
      if (chunks.isEmpty()) {
        continue;
      }
      IChunkMetadata first = chunks.get(0);
      if (first instanceof AbstractAlignedChunkMetadata aligned) {
        for (int i = 0; i < aligned.getValueChunkMetadataList().size(); i++) {
          IChunkMetadata value = firstValueChunk(chunks, i);
          if (value != null) {
            types.put(value.getMeasurementUid(), value.getDataType());
          }
        }
      } else {
        types.put(first.getMeasurementUid(), first.getDataType());
      }
    }
    return types;
  }

  private static IChunkMetadata firstValueChunk(List<IChunkMetadata> chunks, int column) {
    for (IChunkMetadata chunk : chunks) {
      IChunkMetadata value =
          ((AbstractAlignedChunkMetadata) chunk).getValueChunkMetadataList().get(column);
      if (value != null) {
        return value;
      }
    }
    return null;
  }

  private void constructColumnContext(
      List<IChunkMetadata> chunkMetadataList, IChunkLoader chunkLoader, Filter timeFilter)
      throws IOException {
    if (chunkMetadataList.isEmpty()) {
      return;
    }
    final IChunkMetadata chunkMetadata = chunkMetadataList.get(0);
    AbstractFileSeriesReader seriesReader =
        new FileSeriesReader(chunkLoader, chunkMetadataList, timeFilter, false);
    try {
      if (seriesReader.hasNextBatch()) {
        if (chunkMetadata instanceof AbstractAlignedChunkMetadata) {
          final List<String> currentChunkMeasurementNames =
              seriesReader.getCurrentChunkMeasurementNames();
          List<List<Integer>> posInResult = new ArrayList<>();
          for (int i = 0; i < currentChunkMeasurementNames.size(); i++) {
            String name = currentChunkMeasurementNames.get(i);
            if (name == null) {
              IChunkMetadata value = firstValueChunk(chunkMetadataList, i);
              name = value == null ? null : value.getMeasurementUid();
            }
            posInResult.add(task.getColumnMapping().getColumnPos(name));
          }
          measureColumnContextMap.put(
              "",
              new VectorMeasurementColumnContext(
                  posInResult, seriesReader.nextBatch(), seriesReader));
        } else {
          final String measurementUid = chunkMetadata.getMeasurementUid();
          measureColumnContextMap.put(
              measurementUid,
              new SingleMeasurementColumnContext(
                  measurementUid,
                  task.getColumnMapping().getColumnPos(measurementUid),
                  seriesReader.nextBatch(),
                  seriesReader));
        }
      } else {
        seriesReader.closeChunkReader();
      }
    } catch (IOException | RuntimeException | Error e) {
      try {
        seriesReader.closeChunkReader();
      } catch (IOException | RuntimeException | Error closeError) {
        e.addSuppressed(closeError);
      }
      throw e;
    }
  }

  @Override
  public boolean hasNext() {
    if (closed) {
      return false;
    }
    try {
      return prepareNextBlock();
    } catch (IOException e) {
      closeAfterFailure(e);
      if (org.apache.tsfile.exception.encrypt.EncryptException.isEncryptionFailure(e)) {
        throw new UncheckedIOException(e);
      }
      LOGGER.error(Messages.get("log.read.block_reader_fill_measurements_error"), e);
      return false;
    } catch (RuntimeException | Error e) {
      closeAfterFailure(e);
      throw e;
    }
  }

  private boolean prepareNextBlock() throws IOException {
    if (!lastBlockReturned) {
      return true;
    }

    if (measureColumnContextMap.isEmpty()) {
      return false;
    }

    currentBlock.reset();
    nextTime = null;
    List<MeasurementColumnContext> minTimeColumns = new ArrayList<>();

    while (currentBlock.getPositionCount() < blockSize) {
      // find the minimum time among the batches and the associated columns
      for (Entry<String, MeasurementColumnContext> entry : measureColumnContextMap.entrySet()) {
        final BatchData batchData = entry.getValue().currentBatch;
        final long currentTime = batchData.currentTime();
        if (nextTime == null || nextTime > currentTime) {
          nextTime = currentTime;
          minTimeColumns.clear();
          minTimeColumns.add(entry.getValue());
        } else if (nextTime == currentTime) {
          minTimeColumns.add(entry.getValue());
        }
      }

      fillMeasurements(minTimeColumns);
      nextTime = null;

      // all columns have exhausted
      if (measureColumnContextMap.isEmpty()) {
        break;
      }
    }

    if (currentBlock.getPositionCount() > 0) {
      fillIds();
      currentBlock.fillTrailingNulls();
      lastBlockReturned = false;
      return true;
    }

    return false;
  }

  private void fillIds() {
    for (Entry<String, IdColumnContext> entry : idColumnContextMap.entrySet()) {
      final IdColumnContext idColumnContext = entry.getValue();
      for (Integer pos : idColumnContext.posInResult) {
        final Column column = currentBlock.getColumn(pos);
        fillIdColumn(
            column,
            task.getDeviceID().segment(idColumnContext.posInDeviceId),
            0,
            currentBlock.getPositionCount());
      }
    }
  }

  private void fillMeasurements(List<MeasurementColumnContext> minTimeColumns) throws IOException {
    if (measurementExpression == null || measurementExpression.satisfy(this)) {
      // use the time to fill the block
      final int positionCount = currentBlock.getPositionCount();
      currentBlock.getTimeColumn().getLongs()[positionCount] = nextTime;
      // project the value columns to the result
      for (final MeasurementColumnContext columnContext : minTimeColumns) {
        columnContext.fillInto(currentBlock, positionCount);
        advanceColumn(columnContext.currentBatch, columnContext);
      }
      currentBlock.setPositionCount(positionCount + 1);
    } else {
      for (final MeasurementColumnContext columnContext : minTimeColumns) {
        final BatchData batchData = columnContext.currentBatch;
        advanceColumn(batchData, columnContext);
      }
    }
  }

  private void advanceColumn(BatchData batchData, MeasurementColumnContext columnContext)
      throws IOException {
    batchData.next();
    if (!batchData.hasCurrent()) {
      // get next batch of the column
      if (columnContext.seriesReader.hasNextBatch()) {
        columnContext.currentBatch = columnContext.seriesReader.nextBatch();
      } else {
        // no more data in this column
        columnContext.removeFrom(measureColumnContextMap);
      }
    }
  }

  private void fillIdColumn(Column column, Object val, int startPos, int endPos) {
    Type.fromTsDataType(column.getDataType()).setTo(val, column, startPos, endPos);
    column.setPositionCount(endPos);
  }

  private static void fillSingleMeasurementColumn(
      Column column, BatchData batchData, Type type, int pos) {
    int filled = column.getPositionCount();
    if (filled < pos) {
      column.setNull(filled, pos);
    }
    type.setTo(batchData, VariantColumn.unwrap(column), pos);
    column.setPositionCount(pos + 1);
  }

  @Override
  public TsBlock next() throws IOException {
    if (!hasNext()) {
      throw new NoSuchElementException();
    }
    lastBlockReturned = true;
    return currentBlock;
  }

  @Override
  public void close() throws Exception {
    closeColumnReaders();
  }

  private void closeAfterFailure(Throwable failure) {
    try {
      closeColumnReaders();
    } catch (IOException | RuntimeException | Error closeError) {
      failure.addSuppressed(closeError);
    }
  }

  private void closeColumnReaders() throws IOException {
    if (closed) {
      return;
    }
    closed = true;
    Throwable failure = null;
    for (MeasurementColumnContext context : measureColumnContextMap.values()) {
      try {
        context.seriesReader.closeChunkReader();
      } catch (IOException | RuntimeException | Error e) {
        if (failure == null) {
          failure = e;
        } else {
          failure.addSuppressed(e);
        }
      }
    }
    measureColumnContextMap.clear();
    idColumnContextMap.clear();
    nextTime = null;
    if (failure instanceof IOException) {
      throw (IOException) failure;
    }
    if (failure instanceof RuntimeException) {
      throw (RuntimeException) failure;
    }
    if (failure instanceof Error) {
      throw (Error) failure;
    }
  }

  public abstract static class MeasurementColumnContext {

    protected BatchData currentBatch;
    protected final AbstractFileSeriesReader seriesReader;

    protected MeasurementColumnContext(
        AbstractFileSeriesReader seriesReader, BatchData currentBatch) {
      this.seriesReader = seriesReader;
      this.currentBatch = currentBatch;
    }

    abstract void removeFrom(Map<String, MeasurementColumnContext> columnContextMap);

    abstract void fillInto(TsBlock block, int position);
  }

  // gather necessary fields in this class to avoid redundant map access
  public static class SingleMeasurementColumnContext extends MeasurementColumnContext {

    private final String columnName;
    private final List<Integer> posInResult;
    // A measurement context keeps one data type across all batches, so bind its Type once.
    private final Type type;

    public SingleMeasurementColumnContext(
        String columnName,
        List<Integer> posInResult,
        BatchData currentBatch,
        AbstractFileSeriesReader seriesReader) {
      super(seriesReader, currentBatch);
      this.columnName = columnName;
      this.posInResult = posInResult;
      this.type = Type.fromTsDataType(currentBatch.getDataType());
    }

    @Override
    void removeFrom(Map<String, MeasurementColumnContext> columnContextMap) {
      columnContextMap.remove(columnName);
    }

    @Override
    void fillInto(TsBlock block, int position) {
      for (Integer pos : posInResult) {
        final Column column = block.getColumn(pos);
        fillSingleMeasurementColumn(column, currentBatch, type, position);
      }
    }
  }

  public static class VectorMeasurementColumnContext extends MeasurementColumnContext {

    private final List<List<Integer>> posInResult;

    public VectorMeasurementColumnContext(
        List<List<Integer>> posInResult,
        BatchData currentBatch,
        AbstractFileSeriesReader seriesReader) {
      super(seriesReader, currentBatch);
      this.posInResult = posInResult;
    }

    @Override
    void removeFrom(Map<String, MeasurementColumnContext> columnContextMap) {
      columnContextMap.remove("");
    }

    @Override
    void fillInto(TsBlock block, int blockRowNum) {
      final TsPrimitiveType[] vector = currentBatch.getVector();
      for (int i = 0; i < vector.length; i++) {
        final TsPrimitiveType value = vector[i];
        final List<Integer> columnPositions = posInResult.get(i);
        final Type type = value == null ? null : Type.fromTsDataType(value.getDataType());
        for (Integer pos : columnPositions) {
          if (value != null) {
            type.setTo(value, VariantColumn.unwrap(block.getColumn(pos)), blockRowNum);
          } else {
            block.getColumn(pos).setNull(blockRowNum, blockRowNum + 1);
          }
          block.getColumn(pos).setPositionCount(blockRowNum + 1);
        }
      }
    }
  }

  public static class IdColumnContext {

    private final List<Integer> posInResult;
    private final int posInDeviceId;

    public IdColumnContext(List<Integer> posInResult, int posInDeviceId) {
      this.posInResult = posInResult;
      this.posInDeviceId = posInDeviceId;
    }
  }
}
