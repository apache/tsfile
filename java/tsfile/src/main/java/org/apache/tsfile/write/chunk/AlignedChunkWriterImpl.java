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

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.encoding.encoder.Encoder;
import org.apache.tsfile.encoding.encoder.TSEncodingBuilder;
import org.apache.tsfile.encrypt.EncryptParameter;
import org.apache.tsfile.encrypt.EncryptUtils;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.exception.write.PageException;
import org.apache.tsfile.file.header.PageHeader;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.i18n.Messages;
import org.apache.tsfile.read.common.block.column.TimeColumn;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.VectorMeasurementSchema;
import org.apache.tsfile.write.writer.TsFileIOWriter;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.Function;

public class AlignedChunkWriterImpl implements IChunkWriter {

  protected TimeChunkWriter timeChunkWriter;
  protected List<ValueChunkWriter> valueChunkWriterList;
  private Type[] valueTypes;
  protected int valueIndex;

  protected EncryptParameter encryptParam;

  // Used for batch writing
  protected long remainingPointsNumber;

  protected AlignedChunkWriterImpl() {}

  // TestOnly
  public AlignedChunkWriterImpl(VectorMeasurementSchema schema) {
    this(schema, false);
  }

  public AlignedChunkWriterImpl(
      VectorMeasurementSchema schema, boolean ignoreTimeForFirstLastValue) {
    this.encryptParam = EncryptUtils.getEncryptParameter();
    timeChunkWriter =
        new TimeChunkWriter(
            schema.getMeasurementName(),
            schema.getTimeCompressor(),
            schema.getTimeTSEncoding(),
            schema.getTimeEncoder(),
            this.encryptParam,
            ignoreTimeForFirstLastValue);

    List<String> valueMeasurementIdList = schema.getSubMeasurementsList();
    List<TSDataType> valueTSDataTypeList = schema.getSubMeasurementsTSDataTypeList();
    List<TSEncoding> valueTSEncodingList = schema.getSubMeasurementsTSEncodingList();
    List<Encoder> valueEncoderList = schema.getSubMeasurementsEncoderList();

    valueChunkWriterList = new ArrayList<>(valueMeasurementIdList.size());
    for (int i = 0; i < valueMeasurementIdList.size(); i++) {
      valueChunkWriterList.add(
          new ValueChunkWriter(
              valueMeasurementIdList.get(i),
              schema.getValueCompressor(i),
              valueTSDataTypeList.get(i),
              valueTSEncodingList.get(i),
              valueEncoderList.get(i),
              this.encryptParam,
              0,
              ignoreTimeForFirstLastValue));
    }

    this.valueIndex = 0;
    this.remainingPointsNumber = timeChunkWriter.getRemainingPointNumberForCurrentPage();
  }

  public AlignedChunkWriterImpl(VectorMeasurementSchema schema, EncryptParameter encryptParam) {
    this(schema, encryptParam, false);
  }

  public AlignedChunkWriterImpl(
      VectorMeasurementSchema schema,
      EncryptParameter encryptParam,
      boolean ignoreTimeForFirstLastValue) {
    this.encryptParam = encryptParam;
    timeChunkWriter =
        new TimeChunkWriter(
            schema.getMeasurementName(),
            schema.getTimeCompressor(),
            schema.getTimeTSEncoding(),
            schema.getTimeEncoder(),
            this.encryptParam,
            ignoreTimeForFirstLastValue);

    List<String> valueMeasurementIdList = schema.getSubMeasurementsList();
    List<TSDataType> valueTSDataTypeList = schema.getSubMeasurementsTSDataTypeList();
    List<TSEncoding> valueTSEncodingList = schema.getSubMeasurementsTSEncodingList();
    List<Encoder> valueEncoderList = schema.getSubMeasurementsEncoderList();

    valueChunkWriterList = new ArrayList<>(valueMeasurementIdList.size());
    for (int i = 0; i < valueMeasurementIdList.size(); i++) {
      valueChunkWriterList.add(
          new ValueChunkWriter(
              valueMeasurementIdList.get(i),
              schema.getValueCompressor(i),
              valueTSDataTypeList.get(i),
              valueTSEncodingList.get(i),
              valueEncoderList.get(i),
              this.encryptParam,
              0,
              ignoreTimeForFirstLastValue));
    }

    this.valueIndex = 0;
    this.remainingPointsNumber = timeChunkWriter.getRemainingPointNumberForCurrentPage();
  }

  /**
   * This is used to rewrite file. The encoding and compression of the time column should be the
   * same as the source file.
   *
   * @param timeSchema time schema
   * @param valueSchemaList value schema list
   */
  public AlignedChunkWriterImpl(
      IMeasurementSchema timeSchema, List<IMeasurementSchema> valueSchemaList) {
    this(timeSchema, valueSchemaList, false);
  }

  public AlignedChunkWriterImpl(
      IMeasurementSchema timeSchema,
      List<IMeasurementSchema> valueSchemaList,
      boolean ignoreTimeForFirstLastValue) {
    this.encryptParam = EncryptUtils.getEncryptParameter();
    timeChunkWriter =
        new TimeChunkWriter(
            timeSchema.getMeasurementName(),
            timeSchema.getCompressor(),
            timeSchema.getEncodingType(),
            timeSchema.getTimeEncoder(),
            this.encryptParam,
            ignoreTimeForFirstLastValue);

    valueChunkWriterList = new ArrayList<>(valueSchemaList.size());
    for (int i = 0; i < valueSchemaList.size(); i++) {
      valueChunkWriterList.add(
          new ValueChunkWriter(
              valueSchemaList.get(i).getMeasurementName(),
              valueSchemaList.get(i).getCompressor(),
              valueSchemaList.get(i).getType(),
              valueSchemaList.get(i).getEncodingType(),
              valueSchemaList.get(i).getValueEncoder(),
              this.encryptParam,
              0,
              ignoreTimeForFirstLastValue));
    }

    this.valueIndex = 0;
    this.remainingPointsNumber = timeChunkWriter.getRemainingPointNumberForCurrentPage();
  }

  public AlignedChunkWriterImpl(
      IMeasurementSchema timeSchema,
      List<IMeasurementSchema> valueSchemaList,
      EncryptParameter encryptParam) {
    this(timeSchema, valueSchemaList, encryptParam, false);
  }

  public AlignedChunkWriterImpl(
      IMeasurementSchema timeSchema,
      List<IMeasurementSchema> valueSchemaList,
      EncryptParameter encryptParam,
      boolean ignoreTimeForFirstLastValue) {
    this.encryptParam = encryptParam;
    timeChunkWriter =
        new TimeChunkWriter(
            timeSchema.getMeasurementName(),
            timeSchema.getCompressor(),
            timeSchema.getEncodingType(),
            timeSchema.getTimeEncoder(),
            this.encryptParam,
            ignoreTimeForFirstLastValue);

    valueChunkWriterList = new ArrayList<>(valueSchemaList.size());
    for (int i = 0; i < valueSchemaList.size(); i++) {
      valueChunkWriterList.add(
          new ValueChunkWriter(
              valueSchemaList.get(i).getMeasurementName(),
              valueSchemaList.get(i).getCompressor(),
              valueSchemaList.get(i).getType(),
              valueSchemaList.get(i).getEncodingType(),
              valueSchemaList.get(i).getValueEncoder(),
              this.encryptParam,
              0,
              ignoreTimeForFirstLastValue));
    }

    this.valueIndex = 0;
    this.remainingPointsNumber = timeChunkWriter.getRemainingPointNumberForCurrentPage();
  }

  /**
   * This is used to write 0-level file. The compression of the time column is 'LZ4' in the
   * configuration by default. The encoding of the time column is 'TS_2DIFF' in the configuration by
   * default.
   *
   * @param schemaList value schema list
   */
  public AlignedChunkWriterImpl(List<IMeasurementSchema> schemaList) {
    this(schemaList, false);
  }

  public AlignedChunkWriterImpl(
      List<IMeasurementSchema> schemaList, boolean ignoreTimeForFirstLastValue) {
    this.encryptParam = EncryptUtils.getEncryptParameter();
    TSEncoding timeEncoding =
        TSEncoding.valueOf(TSFileDescriptor.getInstance().getConfig().getTimeEncoder());
    TSDataType timeType = TSFileDescriptor.getInstance().getConfig().getTimeSeriesDataType();
    CompressionType timeCompression =
        TSFileDescriptor.getInstance().getConfig().getCompressor(TSDataType.INT64);
    timeChunkWriter =
        new TimeChunkWriter(
            "",
            timeCompression,
            timeEncoding,
            TSEncodingBuilder.getEncodingBuilder(timeEncoding).getEncoder(timeType),
            this.encryptParam,
            ignoreTimeForFirstLastValue);

    valueChunkWriterList = new ArrayList<>(schemaList.size());
    for (int i = 0; i < schemaList.size(); i++) {
      valueChunkWriterList.add(
          new ValueChunkWriter(
              schemaList.get(i).getMeasurementName(),
              schemaList.get(i).getCompressor(),
              schemaList.get(i).getType(),
              schemaList.get(i).getEncodingType(),
              schemaList.get(i).getValueEncoder(),
              this.encryptParam,
              0,
              ignoreTimeForFirstLastValue));
    }

    this.valueIndex = 0;

    this.remainingPointsNumber = timeChunkWriter.getRemainingPointNumberForCurrentPage();
  }

  public AlignedChunkWriterImpl(
      List<IMeasurementSchema> schemaList, EncryptParameter encryptParam) {
    this(schemaList, encryptParam, false);
  }

  public AlignedChunkWriterImpl(
      List<IMeasurementSchema> schemaList,
      EncryptParameter encryptParam,
      boolean ignoreTimeForFirstLastValue) {
    this(schemaList, encryptParam, 0, 0, ignoreTimeForFirstLastValue);
  }

  public AlignedChunkWriterImpl(
      List<IMeasurementSchema> schemaList,
      EncryptParameter encryptParam,
      int valueOutInitialCapacity) {
    this(schemaList, encryptParam, valueOutInitialCapacity, false);
  }

  public AlignedChunkWriterImpl(
      List<IMeasurementSchema> schemaList,
      EncryptParameter encryptParam,
      int valueOutInitialCapacity,
      boolean ignoreTimeForFirstLastValue) {
    this(
        schemaList,
        encryptParam,
        valueOutInitialCapacity,
        createEncoderInitialValueCounts(schemaList.size(), 0),
        ignoreTimeForFirstLastValue);
  }

  /**
   * Creates an aligned chunk writer with preallocated value output and encoder buffers.
   *
   * @param schemaList value measurement schemas
   * @param encryptParam encryption parameters
   * @param valueOutInitialCapacity initial output buffer capacity in bytes
   * @param encoderInitialValueCount expected number of values in a page
   */
  public AlignedChunkWriterImpl(
      List<IMeasurementSchema> schemaList,
      EncryptParameter encryptParam,
      int valueOutInitialCapacity,
      int encoderInitialValueCount) {
    this(schemaList, encryptParam, valueOutInitialCapacity, encoderInitialValueCount, false);
  }

  public AlignedChunkWriterImpl(
      List<IMeasurementSchema> schemaList,
      EncryptParameter encryptParam,
      int valueOutInitialCapacity,
      int encoderInitialValueCount,
      boolean ignoreTimeForFirstLastValue) {
    this(
        schemaList,
        encryptParam,
        valueOutInitialCapacity,
        createEncoderInitialValueCounts(schemaList.size(), encoderInitialValueCount),
        ignoreTimeForFirstLastValue);
  }

  /**
   * Creates an aligned chunk writer with per-column encoder buffer reservations.
   *
   * @param schemaList value measurement schemas
   * @param encryptParam encryption parameters
   * @param valueOutInitialCapacity initial output buffer capacity in bytes
   * @param encoderInitialValueCounts expected value counts for the corresponding schema columns
   */
  public AlignedChunkWriterImpl(
      List<IMeasurementSchema> schemaList,
      EncryptParameter encryptParam,
      int valueOutInitialCapacity,
      int[] encoderInitialValueCounts) {
    this(schemaList, encryptParam, valueOutInitialCapacity, encoderInitialValueCounts, false);
  }

  public AlignedChunkWriterImpl(
      List<IMeasurementSchema> schemaList,
      EncryptParameter encryptParam,
      int valueOutInitialCapacity,
      int[] encoderInitialValueCounts,
      boolean ignoreTimeForFirstLastValue) {
    this(
        schemaList,
        encryptParam,
        createValueOutInitialCapacities(schemaList.size(), valueOutInitialCapacity),
        encoderInitialValueCounts,
        ignoreTimeForFirstLastValue);
  }

  /**
   * Creates an aligned chunk writer with per-column value-buffer and encoder reservations.
   *
   * @param schemaList value measurement schemas
   * @param encryptParam encryption parameters
   * @param valueOutInitialCapacities initial encoded-value buffer capacities by schema column
   * @param encoderInitialValueCounts expected value counts by schema column
   */
  public AlignedChunkWriterImpl(
      List<IMeasurementSchema> schemaList,
      EncryptParameter encryptParam,
      int[] valueOutInitialCapacities,
      int[] encoderInitialValueCounts) {
    this(schemaList, encryptParam, valueOutInitialCapacities, encoderInitialValueCounts, false);
  }

  /**
   * Creates an aligned chunk writer with per-column buffer reservations and write-order statistics.
   *
   * @param schemaList value measurement schemas
   * @param encryptParam encryption parameters
   * @param valueOutInitialCapacities initial encoded-value buffer capacities by schema column
   * @param encoderInitialValueCounts expected value counts by schema column
   * @param ignoreTimeForFirstLastValue whether page merge order determines first/last values
   */
  public AlignedChunkWriterImpl(
      List<IMeasurementSchema> schemaList,
      EncryptParameter encryptParam,
      int[] valueOutInitialCapacities,
      int[] encoderInitialValueCounts,
      boolean ignoreTimeForFirstLastValue) {
    if (valueOutInitialCapacities.length != schemaList.size()
        || encoderInitialValueCounts.length != schemaList.size()) {
      throw new IllegalArgumentException(
          Messages.get("error.write.aligned_chunk_encoder_initial_value_count_mismatch"));
    }

    this.encryptParam = encryptParam;
    TSEncoding timeEncoding =
        TSEncoding.valueOf(TSFileDescriptor.getInstance().getConfig().getTimeEncoder());
    TSDataType timeType = TSFileDescriptor.getInstance().getConfig().getTimeSeriesDataType();
    CompressionType timeCompression = TSFileDescriptor.getInstance().getConfig().getCompressor();
    timeChunkWriter =
        new TimeChunkWriter(
            "",
            timeCompression,
            timeEncoding,
            TSEncodingBuilder.getEncodingBuilder(timeEncoding).getEncoder(timeType),
            this.encryptParam,
            ignoreTimeForFirstLastValue);

    valueChunkWriterList = new ArrayList<>(schemaList.size());
    for (int i = 0; i < schemaList.size(); i++) {
      valueChunkWriterList.add(
          new ValueChunkWriter(
              schemaList.get(i).getMeasurementName(),
              schemaList.get(i).getCompressor(),
              schemaList.get(i).getType(),
              schemaList.get(i).getEncodingType(),
              schemaList.get(i).getValueEncoder(encoderInitialValueCounts[i]),
              this.encryptParam,
              valueOutInitialCapacities[i],
              ignoreTimeForFirstLastValue));
    }

    this.valueIndex = 0;

    this.remainingPointsNumber = timeChunkWriter.getRemainingPointNumberForCurrentPage();
  }

  private static int[] createValueOutInitialCapacities(int schemaCount, int initialCapacity) {
    int[] initialCapacities = new int[schemaCount];
    Arrays.fill(initialCapacities, initialCapacity);
    return initialCapacities;
  }

  private static int[] createEncoderInitialValueCounts(int schemaCount, int initialValueCount) {
    int[] initialValueCounts = new int[schemaCount];
    Arrays.fill(initialValueCounts, initialValueCount);
    return initialValueCounts;
  }

  public void write(long time, int value, boolean isNull) {
    valueChunkWriterList.get(valueIndex++).write(time, value, isNull);
  }

  public void write(long time, long value, boolean isNull) {
    valueChunkWriterList.get(valueIndex++).write(time, value, isNull);
  }

  public void write(long time, boolean value, boolean isNull) {
    valueChunkWriterList.get(valueIndex++).write(time, value, isNull);
  }

  public void write(long time, float value, boolean isNull) {
    valueChunkWriterList.get(valueIndex++).write(time, value, isNull);
  }

  public void write(long time, double value, boolean isNull) {
    valueChunkWriterList.get(valueIndex++).write(time, value, isNull);
  }

  public void write(long time, Binary value, boolean isNull) {
    valueChunkWriterList.get(valueIndex++).write(time, value, isNull);
  }

  public void write(long time, int value, boolean isNull, int valueIndex) {
    valueChunkWriterList.get(valueIndex).write(time, value, isNull);
  }

  public void write(long time, long value, boolean isNull, int valueIndex) {
    valueChunkWriterList.get(valueIndex).write(time, value, isNull);
  }

  public void write(long time, boolean value, boolean isNull, int valueIndex) {
    valueChunkWriterList.get(valueIndex).write(time, value, isNull);
  }

  public void write(long time, float value, boolean isNull, int valueIndex) {
    valueChunkWriterList.get(valueIndex).write(time, value, isNull);
  }

  public void write(long time, double value, boolean isNull, int valueIndex) {
    valueChunkWriterList.get(valueIndex).write(time, value, isNull);
  }

  public void write(long time, Binary value, boolean isNull, int valueIndex) {
    valueChunkWriterList.get(valueIndex).write(time, value, isNull);
  }

  public void write(long time, TsPrimitiveType[] points) {
    if (valueTypes == null) {
      initValueTypes();
    }
    valueIndex = 0;
    for (TsPrimitiveType point : points) {
      ValueChunkWriter writer = valueChunkWriterList.get(valueIndex++);
      valueTypes[valueIndex - 1].write(writer, time, point);
    }
    write(time);
  }

  private void initValueTypes() {
    valueTypes = new Type[valueChunkWriterList.size()];
    for (int i = 0; i < valueChunkWriterList.size(); i++) {
      valueTypes[i] = Type.fromTsDataType(valueChunkWriterList.get(i).getDataType());
    }
  }

  public void write(long time) {
    valueIndex = 0;
    timeChunkWriter.write(time);
    if (checkPageSizeAndMayOpenANewPage()) {
      writePageToPageBuffer();
    }
  }

  public void writeTime(long time) {
    timeChunkWriter.write(time);
  }

  public void write(TimeColumn timeColumn, Column[] valueColumns, int batchSize) {
    if (valueTypes == null) {
      initValueTypes();
    }
    if (remainingPointsNumber < batchSize) {
      int pointsHasWritten = (int) remainingPointsNumber;
      batchWrite(timeColumn, valueColumns, pointsHasWritten, 0);
      batchWrite(timeColumn, valueColumns, batchSize - pointsHasWritten, pointsHasWritten);
    } else {
      batchWrite(timeColumn, valueColumns, batchSize, 0);
    }
  }

  private void batchWrite(
      TimeColumn timeColumn, Column[] valueColumns, int batchSize, int arrayOffset) {
    valueIndex = 0;
    long[] times = timeColumn.getTimes();

    for (Column column : valueColumns) {
      ValueChunkWriter chunkWriter = valueChunkWriterList.get(valueIndex++);
      valueTypes[valueIndex - 1].write(chunkWriter, times, column, batchSize, arrayOffset);
    }

    write(times, batchSize, arrayOffset);
  }

  public void write(long[] time, int batchSize, int arrayOffset) {
    valueIndex = 0;
    timeChunkWriter.write(time, batchSize, arrayOffset);
    if (checkPageSizeAndMayOpenANewPage()) {
      writePageToPageBuffer();
    }

    remainingPointsNumber = timeChunkWriter.getRemainingPointNumberForCurrentPage();
  }

  public void writeByColumn(long time, int value, boolean isNull) {
    valueChunkWriterList.get(valueIndex).write(time, value, isNull);
  }

  public void writeByColumn(long time, long value, boolean isNull) {
    valueChunkWriterList.get(valueIndex).write(time, value, isNull);
  }

  public void writeByColumn(long time, boolean value, boolean isNull) {
    valueChunkWriterList.get(valueIndex).write(time, value, isNull);
  }

  public void writeByColumn(long time, float value, boolean isNull) {
    valueChunkWriterList.get(valueIndex).write(time, value, isNull);
  }

  public void writeByColumn(long time, double value, boolean isNull) {
    valueChunkWriterList.get(valueIndex).write(time, value, isNull);
  }

  public void writeByColumn(long time, Binary value, boolean isNull) {
    valueChunkWriterList.get(valueIndex).write(time, value, isNull);
  }

  public void nextColumn() {
    valueIndex++;
  }

  /**
   * check occupied memory size, if it exceeds the PageSize threshold, construct a page and put it
   * to pageBuffer
   */
  protected boolean checkPageSizeAndMayOpenANewPage() {
    if (timeChunkWriter.checkPageSizeAndMayOpenANewPage()) {
      return true;
    }
    for (ValueChunkWriter writer : valueChunkWriterList) {
      if (writer.checkPageSizeAndMayOpenANewPage()) {
        return true;
      }
    }
    return false;
  }

  protected void writePageToPageBuffer() {
    timeChunkWriter.writePageToPageBuffer();
    for (ValueChunkWriter valueChunkWriter : valueChunkWriterList) {
      valueChunkWriter.writePageToPageBuffer();
    }
  }

  public void writePageHeaderAndDataIntoTimeBuff(ByteBuffer data, PageHeader header)
      throws PageException {
    timeChunkWriter.writePageHeaderAndDataIntoBuff(data, header);
  }

  public void writePageHeaderAndDataIntoValueBuff(
      ByteBuffer data, PageHeader header, int valueIndex) throws PageException {
    valueChunkWriterList.get(valueIndex).writePageHeaderAndDataIntoBuff(data, header);
  }

  public void writePlaintextPageHeaderAndDataIntoTimeBuff(
      ByteBuffer compressedPlaintextPageData, PageHeader plaintextPageHeader) throws PageException {
    timeChunkWriter.writePlaintextPageHeaderAndDataIntoBuff(
        compressedPlaintextPageData, plaintextPageHeader);
  }

  public void writePlaintextPageHeaderAndDataIntoValueBuff(
      ByteBuffer compressedPlaintextPageData, PageHeader plaintextPageHeader, int valueIndex)
      throws PageException {
    valueChunkWriterList
        .get(valueIndex)
        .writePlaintextPageHeaderAndDataIntoBuff(compressedPlaintextPageData, plaintextPageHeader);
  }

  @Override
  public void writeToFileWriter(TsFileIOWriter tsfileWriter) throws IOException {
    timeChunkWriter.writeToFileWriter(tsfileWriter);
    for (ValueChunkWriter valueChunkWriter : valueChunkWriterList) {
      valueChunkWriter.writeToFileWriter(tsfileWriter);
    }
  }

  @Override
  public void writeToFileWriter(
      TsFileIOWriter tsfileWriter, Function<String, String> measurementNameRemapper)
      throws IOException {
    timeChunkWriter.writeToFileWriter(tsfileWriter);
    for (ValueChunkWriter valueChunkWriter : valueChunkWriterList) {
      valueChunkWriter.writeToFileWriter(tsfileWriter, measurementNameRemapper);
    }
  }

  @Override
  public long estimateMaxSeriesMemSize() {
    long estimateMaxSeriesMemSize = timeChunkWriter.estimateMaxSeriesMemSize();
    for (ValueChunkWriter valueChunkWriter : valueChunkWriterList) {
      estimateMaxSeriesMemSize += valueChunkWriter.estimateMaxSeriesMemSize();
    }
    return estimateMaxSeriesMemSize;
  }

  public long getSerializedChunkSize() {
    long currentChunkSize = timeChunkWriter.getCurrentChunkSize();
    for (ValueChunkWriter valueChunkWriter : valueChunkWriterList) {
      currentChunkSize += valueChunkWriter.getCurrentChunkSize();
    }
    return currentChunkSize;
  }

  @Override
  public void sealCurrentPage() {
    timeChunkWriter.sealCurrentPage();
    for (ValueChunkWriter valueChunkWriter : valueChunkWriterList) {
      valueChunkWriter.sealCurrentPage();
    }
  }

  public void sealCurrentTimePage() {
    timeChunkWriter.sealCurrentPage();
  }

  public void sealCurrentValuePage(int valueIndex) {
    valueChunkWriterList.get(valueIndex).sealCurrentPage();
  }

  @Override
  public void clearPageWriter() {
    timeChunkWriter.clearPageWriter();
    for (ValueChunkWriter valueChunkWriter : valueChunkWriterList) {
      valueChunkWriter.clearPageWriter();
    }
  }

  @Override
  public boolean checkIsChunkSizeOverThreshold(
      long size, long pointNum, boolean returnTrueIfChunkEmpty) {
    if ((returnTrueIfChunkEmpty && timeChunkWriter.getPointNum() == 0)
        || (timeChunkWriter.getPointNum() >= pointNum
            || timeChunkWriter.estimateMaxSeriesMemSize() >= size)) {
      return true;
    }
    for (ValueChunkWriter valueChunkWriter : valueChunkWriterList) {
      if (valueChunkWriter.estimateMaxSeriesMemSize() >= size) {
        return true;
      }
    }
    return false;
  }

  @Override
  public boolean isEmpty() {
    return timeChunkWriter.getPointNum() + timeChunkWriter.getPageWriter().getPointNumber() == 0;
  }

  @Override
  public boolean checkIsUnsealedPageOverThreshold(
      long size, long pointNum, boolean returnTrueIfPageEmpty) {
    if ((returnTrueIfPageEmpty && timeChunkWriter.getPageWriter().getPointNumber() == 0)
        || timeChunkWriter.checkIsUnsealedPageOverThreshold(size, pointNum)) {
      return true;
    }
    for (ValueChunkWriter valueChunkWriter : valueChunkWriterList) {
      if (valueChunkWriter.checkIsUnsealedPageOverThreshold(size)) {
        return true;
      }
    }
    return false;
  }

  public ValueChunkWriter getValueChunkWriterByIndex(int valueIndex) {
    return valueChunkWriterList.get(valueIndex);
  }

  /** Test only */
  public TimeChunkWriter getTimeChunkWriter() {
    return timeChunkWriter;
  }

  /** Test only */
  public List<ValueChunkWriter> getValueChunkWriterList() {
    return valueChunkWriterList;
  }
}
