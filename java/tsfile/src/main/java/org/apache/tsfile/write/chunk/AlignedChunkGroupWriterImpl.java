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
package org.apache.tsfile.write.chunk;

import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.common.constant.TsFileConstant;
import org.apache.tsfile.encoding.encoder.Encoder;
import org.apache.tsfile.encoding.encoder.TSEncodingBuilder;
import org.apache.tsfile.encrypt.EncryptParameter;
import org.apache.tsfile.encrypt.EncryptUtils;
import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.exception.write.WriteProcessException;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.i18n.Messages;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.record.datapoint.DataPoint;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.writer.TsFileIOWriter;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

public class AlignedChunkGroupWriterImpl implements IChunkGroupWriter {
  protected static final Logger LOG = LoggerFactory.getLogger(AlignedChunkGroupWriterImpl.class);

  protected final IDeviceID deviceId;

  // measurementID -> ValueChunkWriter
  protected final Map<String, ValueChunkWriter> valueChunkWriterMap = new LinkedHashMap<>();

  protected final TimeChunkWriter timeChunkWriter;

  protected final EncryptParameter encryprParam;

  protected long lastTime = Long.MIN_VALUE;
  protected boolean isInitLastTime = false;
  protected boolean convertColumnNameToLowerCase = false;

  public AlignedChunkGroupWriterImpl(IDeviceID deviceId) {
    this.deviceId = deviceId;
    String timeMeasurementId = "";
    CompressionType compressionType = TSFileDescriptor.getInstance().getConfig().getCompressor();
    TSEncoding tsEncoding =
        TSEncoding.valueOf(TSFileDescriptor.getInstance().getConfig().getTimeEncoder());
    TSDataType timeType = TSFileDescriptor.getInstance().getConfig().getTimeSeriesDataType();
    Encoder encoder = TSEncodingBuilder.getEncodingBuilder(tsEncoding).getEncoder(timeType);
    this.encryprParam = EncryptUtils.getEncryptParameter();
    timeChunkWriter =
        new TimeChunkWriter(
            timeMeasurementId, compressionType, tsEncoding, encoder, this.encryprParam);
  }

  public AlignedChunkGroupWriterImpl(IDeviceID deviceId, EncryptParameter encryptParam) {
    this.deviceId = deviceId;
    String timeMeasurementId = "";
    CompressionType compressionType = TSFileDescriptor.getInstance().getConfig().getCompressor();
    TSEncoding tsEncoding =
        TSEncoding.valueOf(TSFileDescriptor.getInstance().getConfig().getTimeEncoder());
    TSDataType timeType = TSFileDescriptor.getInstance().getConfig().getTimeSeriesDataType();
    Encoder encoder = TSEncodingBuilder.getEncodingBuilder(tsEncoding).getEncoder(timeType);
    this.encryprParam = encryptParam;
    timeChunkWriter =
        new TimeChunkWriter(
            timeMeasurementId, compressionType, tsEncoding, encoder, this.encryprParam);
  }

  public boolean hasSeriesWriter(String name) {
    return valueChunkWriterMap.containsKey(name);
  }

  public IDeviceID getDeviceId() {
    return deviceId;
  }

  @Override
  public void tryToAddSeriesWriter(IMeasurementSchema measurementSchema) throws IOException {
    tryToAddSeriesWriterInternal(measurementSchema);
  }

  public ValueChunkWriter tryToAddSeriesWriterInternal(IMeasurementSchema measurementSchema)
      throws IOException {
    String measurementName =
        convertColumnNameToLowerCase
            ? measurementSchema.getMeasurementName().toLowerCase()
            : measurementSchema.getMeasurementName();
    ValueChunkWriter valueChunkWriter = valueChunkWriterMap.get(measurementName);
    if (valueChunkWriter == null) {
      valueChunkWriter =
          new ValueChunkWriter(
              measurementName,
              measurementSchema.getCompressor(),
              measurementSchema.getType(),
              measurementSchema.getEncodingType(),
              measurementSchema.getValueEncoder(),
              this.encryprParam);
      valueChunkWriterMap.put(measurementName, valueChunkWriter);
      tryToAddEmptyPageAndData(valueChunkWriter);
    }
    return valueChunkWriter;
  }

  @Override
  public void tryToAddSeriesWriter(List<IMeasurementSchema> measurementSchemas) throws IOException {
    for (IMeasurementSchema schema : measurementSchemas) {
      String measurementName =
          convertColumnNameToLowerCase
              ? schema.getMeasurementName().toLowerCase()
              : schema.getMeasurementName();
      if (!valueChunkWriterMap.containsKey(measurementName)) {
        ValueChunkWriter valueChunkWriter =
            new ValueChunkWriter(
                measurementName,
                schema.getCompressor(),
                schema.getType(),
                schema.getEncodingType(),
                schema.getValueEncoder(),
                this.encryprParam);
        valueChunkWriterMap.put(measurementName, valueChunkWriter);
        tryToAddEmptyPageAndData(valueChunkWriter);
      }
    }
  }

  @Override
  public int write(long time, List<DataPoint> data) throws WriteProcessException, IOException {
    checkIsHistoryData(time);
    List<ValueChunkWriter> emptyValueChunkWriters = new ArrayList<>();
    Set<String> existingMeasurements =
        data.stream()
            .map(
                dataPoint ->
                    convertColumnNameToLowerCase
                        ? dataPoint.getMeasurementId().toLowerCase()
                        : dataPoint.getMeasurementId())
            .collect(Collectors.toSet());
    for (Map.Entry<String, ValueChunkWriter> entry : valueChunkWriterMap.entrySet()) {
      if (!existingMeasurements.contains(entry.getKey())) {
        emptyValueChunkWriters.add(entry.getValue());
      }
    }
    for (DataPoint point : data) {
      boolean isNull = point.getValue() == null;
      String measurementId =
          convertColumnNameToLowerCase
              ? point.getMeasurementId().toLowerCase()
              : point.getMeasurementId();
      ValueChunkWriter valueChunkWriter = valueChunkWriterMap.get(measurementId);
      if (valueChunkWriter == null) {
        valueChunkWriter = tryToAddSeriesWriterInternal(point.getMeasurementSchema());
      }
      Type.fromTsDataType(point.getType()).write(valueChunkWriter, time, point.getValue(), isNull);
    }
    if (!emptyValueChunkWriters.isEmpty()) {
      writeEmptyDataInOneRow(emptyValueChunkWriters);
    }
    timeChunkWriter.write(time);
    lastTime = time;
    isInitLastTime = true;
    if (checkPageSizeAndMayOpenANewPage()) {
      writePageToPageBuffer();
    }
    return 1;
  }

  @Override
  public int write(Tablet tablet) throws IOException, WriteProcessException {
    return write(tablet, 0, tablet.getRowSize());
  }

  @Override
  public int write(Tablet tablet, int startRowIndex, int endRowIndex)
      throws WriteProcessException, IOException {
    int pointCount = 0;
    List<IMeasurementSchema> measurementSchemas = tablet.getSchemas();
    List<ValueChunkWriter> emptyValueChunkWriters = new ArrayList<>();
    // TODO: should we allow duplicated measurements in a Tablet?
    Set<String> existingMeasurements =
        measurementSchemas.stream()
            .map(
                schema ->
                    convertColumnNameToLowerCase
                        ? schema.getMeasurementName().toLowerCase()
                        : schema.getMeasurementName())
            .collect(Collectors.toSet());
    for (Map.Entry<String, ValueChunkWriter> entry : valueChunkWriterMap.entrySet()) {
      if (!existingMeasurements.contains(entry.getKey())) {
        emptyValueChunkWriters.add(entry.getValue());
      }
    }
    // Resolve lazily on the first row to preserve timestamp validation and late-column catch-up.
    ValueChunkWriter[] writers = new ValueChunkWriter[measurementSchemas.size()];
    Type[] types = new Type[measurementSchemas.size()];
    // TODO: changing to a column-first style by calculating the remaining page space of each
    // column firsts
    for (int row = startRowIndex; row < endRowIndex; row++) {
      long time = tablet.getTimestamps()[row];
      checkIsHistoryData(time);
      for (int columnIndex = 0; columnIndex < tablet.getSchemas().size(); columnIndex++) {
        if (tablet.getColumnTypes() != null
            && tablet.getColumnTypes().get(columnIndex) != ColumnCategory.FIELD) {
          continue;
        }

        boolean isNull =
            tablet.getBitMaps() != null
                && tablet.getBitMaps()[columnIndex] != null
                && tablet.getBitMaps()[columnIndex].isMarked(row);
        // check isNull by bitMap in tablet
        ValueChunkWriter valueChunkWriter = writers[columnIndex];
        if (isNull && this instanceof TableChunkGroupWriterImpl) {
          // A missing writer catches up from the time column on the first non-null value.
          // An existing writer must not read a differently typed all-null input array.
          if (valueChunkWriter == null) {
            valueChunkWriter =
                valueChunkWriterMap.get(
                    measurementSchemas.get(columnIndex).getMeasurementName().toLowerCase());
          }
          if (valueChunkWriter != null) {
            valueChunkWriter.writeNull(1);
          }
          continue;
        }
        if (valueChunkWriter == null) {
          valueChunkWriter = tryToAddSeriesWriterInternal(measurementSchemas.get(columnIndex));
          writers[columnIndex] = valueChunkWriter;
          types[columnIndex] = Type.fromTsDataType(measurementSchemas.get(columnIndex).getType());
        }
        types[columnIndex].write(
            valueChunkWriter, time, tablet.getValues()[columnIndex], row, isNull);
      }
      // TODO: we can write the null columns after whole insertion, according to the point number
      //  in the time chunk before and after, no need to do it in a row-by-row manner
      if (!emptyValueChunkWriters.isEmpty()) {
        writeEmptyDataInOneRow(emptyValueChunkWriters);
      }
      timeChunkWriter.write(time);
      lastTime = time;
      isInitLastTime = true;
      if (checkPageSizeAndMayOpenANewPage()) {
        writePageToPageBuffer();
      }
      pointCount++;
    }
    return pointCount;
  }

  @Override
  public long flushToFileWriter(TsFileIOWriter tsfileWriter) throws IOException {
    LOG.debug(Messages.get("log.write.flush_device"), deviceId);
    // make sure all the pages have been compressed into buffers, so that we can get correct
    // groupWriter.getCurrentChunkGroupSize().
    sealAllChunks();
    long currentChunkGroupSize = getCurrentChunkGroupSize();
    timeChunkWriter.writeToFileWriter(tsfileWriter);
    for (ValueChunkWriter valueChunkWriter : valueChunkWriterMap.values()) {
      valueChunkWriter.writeToFileWriter(tsfileWriter);
    }
    return currentChunkGroupSize;
  }

  @Override
  public long updateMaxGroupMemSize() {
    long bufferSize = timeChunkWriter.estimateMaxSeriesMemSize();
    for (ValueChunkWriter valueChunkWriter : valueChunkWriterMap.values()) {
      bufferSize += valueChunkWriter.estimateMaxSeriesMemSize();
    }
    return bufferSize;
  }

  @Override
  public long getCurrentChunkGroupSize() {
    long size = timeChunkWriter.getCurrentChunkSize();
    for (ValueChunkWriter valueChunkWriter : valueChunkWriterMap.values()) {
      size += valueChunkWriter.getCurrentChunkSize();
    }
    return size;
  }

  public void tryToAddEmptyPageAndData(ValueChunkWriter valueChunkWriter) throws IOException {
    // add empty page
    for (int i = 0; i < timeChunkWriter.getNumOfPages(); i++) {
      valueChunkWriter.writeEmptyPageToPageBuffer();
    }

    // add empty data of currentPage
    valueChunkWriter.writeNull(timeChunkWriter.getPageWriter().getStatistics().getCount());
  }

  private void writeEmptyDataInOneRow(List<ValueChunkWriter> valueChunkWriterList) {
    for (ValueChunkWriter valueChunkWriter : valueChunkWriterList) {
      // Keep row-wise page-size checks and synchronized page boundaries across all columns.
      valueChunkWriter.writeNull(1);
    }
  }

  /**
   * check occupied memory size, if it exceeds the PageSize threshold, construct a page and put it
   * to pageBuffer
   */
  protected boolean checkPageSizeAndMayOpenANewPage() {
    if (timeChunkWriter.checkPageSizeAndMayOpenANewPage()) {
      return true;
    }
    for (ValueChunkWriter writer : valueChunkWriterMap.values()) {
      if (writer.checkPageSizeAndMayOpenANewPage()) {
        return true;
      }
    }
    return false;
  }

  protected void writePageToPageBuffer() {
    timeChunkWriter.writePageToPageBuffer();
    for (ValueChunkWriter valueChunkWriter : valueChunkWriterMap.values()) {
      valueChunkWriter.writePageToPageBuffer();
    }
  }

  protected void sealAllChunks() {
    timeChunkWriter.sealCurrentPage();
    for (ValueChunkWriter valueChunkWriter : valueChunkWriterMap.values()) {
      valueChunkWriter.sealCurrentPage();
    }
  }

  protected void checkIsHistoryData(long time) throws WriteProcessException {
    final boolean outOfOrder =
        isInitLastTime
            && (TSFileDescriptor.getInstance().getConfig().isAllowNonDecreasingTimestamps()
                ? time < lastTime
                : time <= lastTime);
    if (outOfOrder) {
      throw new WriteProcessException(
          Messages.format(
              "error.write.chunk_group_aligned_out_of_order",
              deviceId,
              TsFileConstant.PATH_SEPARATOR,
              "",
              lastTime));
    }
  }

  public List<String> getMeasurements() {
    return new ArrayList<>(valueChunkWriterMap.keySet());
  }

  public Long getLastTime() {
    return this.lastTime;
  }

  public void setLastTime(Long lastTime) {
    if (lastTime != null) {
      this.lastTime = lastTime;
      isInitLastTime = true;
    }
  }

  public void setConvertColumnNameToLowerCase(boolean convertColumnNameToLowerCase) {
    this.convertColumnNameToLowerCase = convertColumnNameToLowerCase;
  }
}
