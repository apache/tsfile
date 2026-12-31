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

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.common.constant.TsFileConstant;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.exception.write.WriteProcessException;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.IDeviceID.Factory;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.file.metadata.statistics.TimeStatistics;
import org.apache.tsfile.read.TimeValuePair;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.common.block.column.LongColumn;
import org.apache.tsfile.read.common.block.column.TimeColumn;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.read.common.type.service.TypeService;
import org.apache.tsfile.read.filter.factory.TimeFilterApi;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.utils.PublicBAOS;
import org.apache.tsfile.utils.ReadWriteForEncodingUtils;
import org.apache.tsfile.utils.ReadWriteIOUtils;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.apache.tsfile.utils.WriteUtils.TabletAddValueFunction;
import org.apache.tsfile.write.TsFileWriter;
import org.apache.tsfile.write.chunk.AlignedChunkWriterImpl;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.apache.tsfile.write.writer.RestorableTsFileIOWriter;
import org.apache.tsfile.write.writer.TsFileIOWriter;

import org.junit.Ignore;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

@SuppressWarnings({"ResultOfMethodCallIgnored", "SameParameterValue"})
public class TsFileLastReaderTest {

  private static final List<TSDataType> dataTypes =
      Arrays.asList(TSDataType.INT64, TSDataType.BLOB);
  private static final Map<TSDataType, TabletAddValueFunction> typeAddValueFunctions =
      new HashMap<>();
  private static final TypeService<OffsetTabletAddValueFunction> ADD_OFFSET_VALUE_SERVICE =
      type ->
          switch (type.getTypeEnum()) {
            case INT64 ->
                (tablet, row, column, offset) -> tablet.addValue(row, column, (long) row + offset);
            case BLOB ->
                (tablet, row, column, offset) ->
                    tablet.addValue(
                        row,
                        column,
                        Long.toBinaryString(row + offset).getBytes(StandardCharsets.UTF_8));
            case BOOLEAN,
                DATE,
                DOUBLE,
                FLOAT,
                INT32,
                OBJECT,
                ROW,
                STRING,
                TEXT,
                TIMESTAMP,
                UNKNOWN,
                VECTOR ->
                (tablet, row, column, offset) -> {
                  throw new IllegalArgumentException(
                      "Unsupported TSDataType " + type.getTypeEnum());
                };
          };

  static {
    typeAddValueFunctions.put(
        TSDataType.INT64, ((tablet, row, column) -> tablet.addValue(row, column, (long) row)));
    typeAddValueFunctions.put(
        TSDataType.BLOB,
        ((tablet, row, column) ->
            tablet.addValue(
                row, column, Long.toBinaryString(row).getBytes(StandardCharsets.UTF_8))));
    ADD_OFFSET_VALUE_SERVICE.check();
  }

  private final String filePath = "target/test.tsfile";
  private final File file = new File(filePath);

  private void createFile(int deviceNum, int measurementNum, int seriesPointNum)
      throws IOException, WriteProcessException {
    try (TsFileWriter writer = new TsFileWriter(file)) {
      List<IMeasurementSchema> measurementSchemaList = new ArrayList<>();
      for (int j = 0; j < measurementNum; j++) {
        TSDataType tsDataType = dataTypes.get(j % dataTypes.size());
        measurementSchemaList.add(new MeasurementSchema("s" + j, tsDataType));
      }
      for (int i = 0; i < deviceNum; i++) {
        writer.registerAlignedTimeseries("device" + i, measurementSchemaList);
      }

      for (int i = 0; i < deviceNum; i++) {
        Tablet tablet = new Tablet("device" + i, measurementSchemaList, seriesPointNum);
        for (int k = 0; k < seriesPointNum; k++) {
          tablet.addTimestamp(k, k);
        }
        for (int j = 0; j < measurementNum; j++) {
          TSDataType tsDataType = dataTypes.get(j % dataTypes.size());
          for (int k = 0; k < seriesPointNum; k++) {
            typeAddValueFunctions.get(tsDataType).addValue(tablet, k, j);
          }
        }
        writer.writeTree(tablet);
      }
    }
  }

  // the second half measurements will have an empty last chunk each
  private void createFileWithLastEmptyChunks(int deviceNum, int measurementNum, int seriesPointNum)
      throws IOException, WriteProcessException {
    try (TsFileWriter writer = new TsFileWriter(file)) {
      List<IMeasurementSchema> measurementSchemaList = new ArrayList<>();
      for (int j = 0; j < measurementNum; j++) {
        TSDataType tsDataType = dataTypes.get(j % dataTypes.size());
        measurementSchemaList.add(new MeasurementSchema("s" + j, tsDataType));
      }
      for (int i = 0; i < deviceNum; i++) {
        writer.registerAlignedTimeseries("device" + i, measurementSchemaList);
      }

      // the first half seriesPointNum points are not null for all series
      int batchPointNum = seriesPointNum / 2;
      for (int i = 0; i < deviceNum; i++) {
        Tablet tablet = new Tablet("device" + i, measurementSchemaList, batchPointNum);
        for (int k = 0; k < batchPointNum; k++) {
          tablet.addTimestamp(k, k);
        }
        for (int j = 0; j < measurementNum; j++) {
          TSDataType tsDataType = dataTypes.get(j % dataTypes.size());
          for (int k = 0; k < batchPointNum; k++) {
            typeAddValueFunctions.get(tsDataType).addValue(tablet, k, j);
          }
        }
        writer.writeTree(tablet);
      }
      writer.flush();

      // the second half series have no value for the remaining points
      batchPointNum = seriesPointNum - batchPointNum;
      for (int i = 0; i < deviceNum; i++) {
        Tablet tablet = new Tablet("device" + i, measurementSchemaList, seriesPointNum);
        for (int k = 0; k < batchPointNum; k++) {
          tablet.addTimestamp(k, k + seriesPointNum / 2);
        }
        for (int j = 0; j < measurementNum / 2; j++) {
          TSDataType tsDataType = dataTypes.get(j % dataTypes.size());
          OffsetTabletAddValueFunction addValueFunction =
              ADD_OFFSET_VALUE_SERVICE.call(Type.fromTsDataType(tsDataType));
          for (int k = 0; k < seriesPointNum; k++) {
            addValueFunction.addValue(tablet, k, j, seriesPointNum / 2);
          }
        }
        writer.writeTree(tablet);
      }
    }
  }

  @FunctionalInterface
  private interface OffsetTabletAddValueFunction {

    void addValue(Tablet tablet, int row, int column, int offset);
  }

  private void createAlignedFileWithObject(int seriesPointNum)
      throws IOException, WriteProcessException {
    try (TsFileWriter writer = new TsFileWriter(file)) {
      List<IMeasurementSchema> measurementSchemaList =
          Arrays.asList(
              new MeasurementSchema("s0", TSDataType.INT64),
              new MeasurementSchema("s1", TSDataType.OBJECT));
      writer.registerAlignedTimeseries("device0", measurementSchemaList);

      Tablet tablet = new Tablet("device0", measurementSchemaList, seriesPointNum);
      for (int i = 0; i < seriesPointNum; i++) {
        tablet.addTimestamp(i, i);
        tablet.addValue(i, 0, (long) i);
        tablet.addObjectPathValue(i, 1, "object-" + i);
      }
      writer.writeTree(tablet);
    }
  }

  private void doReadLastWithEmpty(int deviceNum, int measurementNum, int seriesPointNum)
      throws Exception {
    long startTime = System.currentTimeMillis();
    Set<IDeviceID> devices = new HashSet<>();
    try (TsFileLastReader lastReader = new TsFileLastReader(filePath, true, false)) {
      while (lastReader.hasNext()) {
        Set<String> measurements = new HashSet<>();
        Pair<IDeviceID, List<Pair<String, TimeValuePair>>> next = lastReader.next();
        assertFalse(devices.contains(next.left));
        devices.add(next.left);

        // time column included
        assertEquals(measurementNum + 1, next.getRight().size());
        next.right.forEach(
            pair -> {
              measurements.add(pair.getLeft());
              // the time column is regarded as the first half
              int measurementIndex =
                  pair.left.isEmpty() ? -1 : Integer.parseInt(pair.getLeft().substring(1));

              if (measurementIndex < measurementNum / 2) {
                assertEquals(seriesPointNum - 1, pair.getRight().getTimestamp());
                TsPrimitiveType value = pair.getRight().getValue();
                if (value.getDataType() == TSDataType.INT64) {
                  assertEquals(seriesPointNum - 1, value.getLong());
                } else {
                  assertEquals(
                      new Binary(Long.toBinaryString(seriesPointNum - 1), StandardCharsets.UTF_8),
                      value.getBinary());
                }
              } else {
                assertEquals(seriesPointNum / 2 - 1, pair.getRight().getTimestamp());
                TsPrimitiveType value = pair.getRight().getValue();
                if (value.getDataType() == TSDataType.INT64) {
                  assertEquals(seriesPointNum / 2 - 1, value.getLong());
                } else {
                  assertEquals(
                      new Binary(
                          Long.toBinaryString(seriesPointNum / 2 - 1), StandardCharsets.UTF_8),
                      value.getBinary());
                }
              }
            });
        assertEquals(measurementNum + 1, measurements.size());
      }
    }
    assertEquals(deviceNum, devices.size());
    System.out.printf("Last point iteration takes %dms%n", System.currentTimeMillis() - startTime);
  }

  private void doReadLast(int deviceNum, int measurementNum, int seriesPointNum, boolean ignoreBlob)
      throws Exception {
    long startTime = System.currentTimeMillis();
    Set<IDeviceID> devices = new HashSet<>();
    try (TsFileLastReader lastReader = new TsFileLastReader(filePath, true, ignoreBlob)) {
      while (lastReader.hasNext()) {
        Set<String> measurements = new HashSet<>();
        Pair<IDeviceID, List<Pair<String, TimeValuePair>>> next = lastReader.next();
        assertFalse(devices.contains(next.left));
        devices.add(next.left);

        // time column included
        assertEquals(measurementNum + 1, next.getRight().size());
        next.right.forEach(
            pair -> {
              measurements.add(pair.getLeft());
              // the time column is regarded as the first half
              int measurementIndex =
                  pair.left.isEmpty() ? -1 : Integer.parseInt(pair.getLeft().substring(1));
              TSDataType tsDataType =
                  measurementIndex == -1
                      ? TSDataType.INT64
                      : dataTypes.get(measurementIndex % dataTypes.size());

              if (tsDataType == TSDataType.BLOB && ignoreBlob) {
                assertNull(pair.getRight());
                return;
              }

              assertEquals(seriesPointNum - 1, pair.getRight().getTimestamp());
              if (pair.getRight() == null) {
                assertTrue(ignoreBlob);
              } else {
                TsPrimitiveType value = pair.getRight().getValue();
                if (value.getDataType() == TSDataType.INT64) {
                  assertEquals(seriesPointNum - 1, value.getLong());
                } else {
                  assertEquals(
                      new Binary(Long.toBinaryString(seriesPointNum - 1), StandardCharsets.UTF_8),
                      value.getBinary());
                }
              }
            });
        assertEquals(measurementNum + 1, measurements.size());
      }
    }
    assertEquals(deviceNum, devices.size());
    System.out.printf("Last point iteration takes %dms%n", System.currentTimeMillis() - startTime);
  }

  private void testReadLast(int deviceNum, int measurementNum, int seriesPointNum)
      throws Exception {
    createFile(deviceNum, measurementNum, seriesPointNum);
    doReadLast(deviceNum, measurementNum, seriesPointNum, false);
    file.delete();
  }

  @Test
  public void testSmall() throws Exception {
    testReadLast(10, 10, 10);
  }

  @Test
  public void testManyDevices() throws Exception {
    testReadLast(10000, 10, 10);
  }

  @Test
  public void testManyMeasurement() throws Exception {
    testReadLast(10, 10000, 10);
  }

  @Test
  public void testManyPoints() throws Exception {
    testReadLast(100, 10, 10000);
  }

  @Test
  public void testManyMany() throws Exception {
    testReadLast(100, 100, 100);
  }

  @Test
  public void testLastEmptyChunks() throws Exception {
    createFileWithLastEmptyChunks(100, 100, 100);
    doReadLastWithEmpty(100, 100, 100);
  }

  @Test
  public void testLastEmptyPage() throws Exception {
    try (TsFileIOWriter ioWriter = new TsFileIOWriter(file)) {
      ioWriter.startChunkGroup(Factory.DEFAULT_FACTORY.create("root.db1.d1"));
      List<IMeasurementSchema> measurementSchemaList =
          Arrays.asList(
              new MeasurementSchema("s1", TSDataType.INT64),
              new MeasurementSchema("s2", TSDataType.BLOB));
      AlignedChunkWriterImpl alignedChunkWriter = new AlignedChunkWriterImpl(measurementSchemaList);
      alignedChunkWriter.write(
          0,
          new TsPrimitiveType[] {
            Type.fromTsDataType(TSDataType.INT64).getTsPrimitiveType(0L),
            Type.fromTsDataType(TSDataType.BLOB)
                .getTsPrimitiveType(new Binary("0".getBytes(StandardCharsets.UTF_8)))
          });
      alignedChunkWriter.sealCurrentPage();
      alignedChunkWriter.write(
          1,
          new TsPrimitiveType[] {
            Type.fromTsDataType(TSDataType.INT64).getTsPrimitiveType(1L), null
          });
      alignedChunkWriter.writeToFileWriter(ioWriter);
      ioWriter.endChunkGroup();

      ioWriter.endFile();
    }

    try (TsFileLastReader lastReader = new TsFileLastReader(filePath)) {
      Pair<IDeviceID, List<Pair<String, TimeValuePair>>> next = lastReader.next();
      assertEquals(Factory.DEFAULT_FACTORY.create("root.db1.d1"), next.getLeft());
      assertEquals(3, next.getRight().size());
      assertEquals("s1", next.getRight().get(1).left);
      assertEquals("s2", next.getRight().get(2).left);
      assertEquals(1, next.getRight().get(1).right.getTimestamp());
      assertEquals(1, next.getRight().get(1).right.getValue().getLong());
      assertEquals(0, next.getRight().get(2).right.getTimestamp());
      assertEquals("0", next.getRight().get(2).right.getValue().getStringValue());
    }
  }

  // A dense descending page retains its physical last timestamp and matching value.
  @Test
  public void testWriteOrderStatisticsUseLastTimeForAlignedLastPoint() throws Exception {
    try (TsFileIOWriter ioWriter = new TsFileIOWriter(file)) {
      ioWriter.startChunkGroup(Factory.DEFAULT_FACTORY.create("root.db1.d1"));
      List<IMeasurementSchema> measurementSchemaList =
          Arrays.asList(new MeasurementSchema("s1", TSDataType.INT64));
      AlignedChunkWriterImpl alignedChunkWriter =
          new AlignedChunkWriterImpl(measurementSchemaList, true);
      for (long time : new long[] {30, 20, 10}) {
        alignedChunkWriter.write(
            time,
            new TsPrimitiveType[] {Type.fromTsDataType(TSDataType.INT64).getTsPrimitiveType(time)});
      }
      alignedChunkWriter.writeToFileWriter(ioWriter);
      ioWriter.endChunkGroup();
      ioWriter.endFile();
    }

    try (TsFileLastReader lastReader = new TsFileLastReader(filePath, false, false)) {
      Pair<IDeviceID, List<Pair<String, TimeValuePair>>> next = lastReader.next();
      assertEquals(10, next.getRight().get(0).right.getTimestamp());
      assertEquals(10, next.getRight().get(0).right.getValue().getLong());
      assertEquals(10, next.getRight().get(1).right.getTimestamp());
      assertEquals(10, next.getRight().get(1).right.getValue().getLong());
    }
    file.delete();
  }

  // A value column first written in a later chunk group must use that group's time chunk.
  @Test
  public void testAlignedLastPointMatchesTimeChunkByChunkGroup() throws Exception {
    IDeviceID device = Factory.DEFAULT_FACTORY.create("root.db1.d1");
    Type type = Type.fromTsDataType(TSDataType.INT64);
    try (TsFileIOWriter ioWriter = new TsFileIOWriter(file)) {
      ioWriter.startChunkGroup(device);
      AlignedChunkWriterImpl firstGroup =
          new AlignedChunkWriterImpl(List.of(new MeasurementSchema("s1", TSDataType.INT64)), true);
      firstGroup.write(10, new TsPrimitiveType[] {type.getTsPrimitiveType(10L)});
      firstGroup.writeToFileWriter(ioWriter);
      ioWriter.endChunkGroup();

      ioWriter.startChunkGroup(device);
      AlignedChunkWriterImpl secondGroup =
          new AlignedChunkWriterImpl(List.of(new MeasurementSchema("s2", TSDataType.INT64)), true);
      secondGroup.write(20, new TsPrimitiveType[] {type.getTsPrimitiveType(20L)});
      secondGroup.writeToFileWriter(ioWriter);
      ioWriter.endChunkGroup();
      ioWriter.endFile();
    }

    try (TsFileLastReader lastReader = new TsFileLastReader(filePath, false, false)) {
      Pair<IDeviceID, List<Pair<String, TimeValuePair>>> next = lastReader.next();
      assertEquals(20, next.getRight().get(0).right.getTimestamp());
      assertEquals(20, next.getRight().get(2).right.getTimestamp());
      assertEquals(20, next.getRight().get(2).right.getValue().getLong());
    } finally {
      file.delete();
    }
  }

  // Different columns fall back to different rows and pages of the same time chunk.
  @Test
  public void testWriteOrderStatisticsReadAlignedLastPointWhenLastValueIsNull() throws Exception {
    try (TsFileIOWriter ioWriter = new TsFileIOWriter(file)) {
      ioWriter.startChunkGroup(Factory.DEFAULT_FACTORY.create("root.db1.d1"));
      List<IMeasurementSchema> measurementSchemaList =
          Arrays.asList(
              new MeasurementSchema("s1", TSDataType.INT64),
              new MeasurementSchema("s2", TSDataType.INT64),
              new MeasurementSchema("s3", TSDataType.INT64));
      AlignedChunkWriterImpl alignedChunkWriter =
          new AlignedChunkWriterImpl(measurementSchemaList, true);
      Type type = Type.fromTsDataType(TSDataType.INT64);
      TsPrimitiveType thirty = type.getTsPrimitiveType(30L);
      TsPrimitiveType twenty = type.getTsPrimitiveType(20L);
      TsPrimitiveType fifteen = type.getTsPrimitiveType(15L);
      alignedChunkWriter.write(30, new TsPrimitiveType[] {thirty, null, null});
      alignedChunkWriter.sealCurrentPage();
      alignedChunkWriter.write(20, new TsPrimitiveType[] {null, twenty, null});
      alignedChunkWriter.write(15, new TsPrimitiveType[] {null, null, fifteen});
      alignedChunkWriter.write(10, new TsPrimitiveType[] {null, null, null});
      alignedChunkWriter.writeToFileWriter(ioWriter);
      ioWriter.endChunkGroup();
      ioWriter.endFile();
    }

    try (TsFileLastReader lastReader = new TsFileLastReader(filePath, false, false)) {
      Pair<IDeviceID, List<Pair<String, TimeValuePair>>> next = lastReader.next();
      assertEquals(10, next.getRight().get(0).right.getTimestamp());
      long[] expected = {10, 30, 20, 15};
      assertEquals(expected.length, next.right.size());
      for (int i = 1; i < expected.length; i++) {
        assertEquals(expected[i], next.right.get(i).right.getTimestamp());
        assertEquals(expected[i], next.right.get(i).right.getValue().getLong());
      }
    }
    file.delete();
  }

  // Default timestamp-based statistics and recovered write-order statistics both yield real rows.
  @Test
  public void testLastPointAndWriteOrderStatisticsAfterRecovery() throws Exception {
    IDeviceID device = Factory.DEFAULT_FACTORY.create("root.db1.d1");
    List<IMeasurementSchema> schemas = List.of(new MeasurementSchema("s1", TSDataType.INT64));
    Type type = Type.fromTsDataType(TSDataType.INT64);
    try {
      for (boolean writeOrder : new boolean[] {false, true}) {
        try (TsFileIOWriter writer = new TsFileIOWriter(file)) {
          writer.startChunkGroup(device);
          AlignedChunkWriterImpl chunk = new AlignedChunkWriterImpl(schemas, writeOrder);
          chunk.write(30, new TsPrimitiveType[] {type.getTsPrimitiveType(30L)});
          chunk.sealCurrentPage();
          chunk.write(20, new TsPrimitiveType[] {type.getTsPrimitiveType(20L)});
          chunk.writeToFileWriter(writer);
          chunk.write(10, new TsPrimitiveType[] {type.getTsPrimitiveType(10L)});
          chunk.writeToFileWriter(writer);
          writer.endChunkGroup();
          if (writeOrder) {
            writer.writePlanIndices();
          } else {
            writer.endFile();
          }
        }
        if (writeOrder) {
          try (RestorableTsFileIOWriter writer = new RestorableTsFileIOWriter(file)) {
            writer.endFile();
          }
          try (TsFileSequenceReader reader = new TsFileSequenceReader(filePath)) {
            assertEquals(
                Long.valueOf(10),
                reader.readTimeseriesMetadata(device, "s1", false).getStatistics().getLastValue());
          }
        }
        try (TsFileLastReader reader = new TsFileLastReader(filePath, false, false)) {
          TimeValuePair point = reader.next().right.get(1).right;
          assertEquals(10, point.getTimestamp());
          assertEquals(10, point.getValue().getLong());
        }
        file.delete();
      }
    } finally {
      file.delete();
    }
  }

  // The recovery scan must reach the plan-index marker after several small legacy time pages.
  @Test
  public void testRecoversCompleteChunkGroupWithLegacyTimeStatistics() throws Exception {
    IDeviceID device = Factory.DEFAULT_FACTORY.create("root.db1.d1");
    PublicBAOS pages = new PublicBAOS();
    TimeStatistics statistics = new TimeStatistics();
    int pageCount = 5;
    for (long time = 1; time <= pageCount; time++) {
      ReadWriteForEncodingUtils.writeUnsignedVarInt(Long.BYTES, pages);
      ReadWriteForEncodingUtils.writeUnsignedVarInt(Long.BYTES, pages);
      ReadWriteForEncodingUtils.writeUnsignedVarInt(1, pages);
      ReadWriteIOUtils.write(time, pages);
      ReadWriteIOUtils.write(time, pages);
      ReadWriteIOUtils.write(time, pages);
      statistics.update(time);
    }
    try {
      try (TsFileIOWriter writer = new TsFileIOWriter(file)) {
        writer.startChunkGroup(device);
        writer.startFlushChunk(
            "",
            CompressionType.UNCOMPRESSED,
            TSDataType.VECTOR,
            TSEncoding.PLAIN,
            statistics,
            pages.size(),
            pageCount,
            TsFileConstant.TIME_COLUMN_MASK);
        writer.writeBytesToStream(pages);
        writer.endCurrentChunk();
        writer.endChunkGroup();
        writer.writePlanIndices();
      }
      long sizeBeforeRecovery = file.length();
      try (RestorableTsFileIOWriter writer = new RestorableTsFileIOWriter(file)) {
        assertEquals(sizeBeforeRecovery, file.length());
        writer.endFile();
      }
      try (TsFileLastReader reader = new TsFileLastReader(filePath, false, false)) {
        assertEquals(pageCount, reader.next().right.get(0).right.getTimestamp());
      }
    } finally {
      file.delete();
    }
  }

  // A descending batch has chronological bounds even though its last timestamp is the minimum.
  @Test
  public void testDescendingBatchKeepsTimeFilterBounds() throws Exception {
    IDeviceID device = Factory.DEFAULT_FACTORY.create("root.db1.d1");
    List<IMeasurementSchema> schemas = List.of(new MeasurementSchema("s1", TSDataType.INT64));
    long[] timestamps = {30, 20, 10};
    try {
      try (TsFileIOWriter writer = new TsFileIOWriter(file)) {
        writer.startChunkGroup(device);
        AlignedChunkWriterImpl chunk = new AlignedChunkWriterImpl(schemas, true);
        chunk.write(
            new TimeColumn(3, timestamps),
            new Column[] {new LongColumn(3, Optional.empty(), timestamps)},
            3);
        chunk.writeToFileWriter(writer);
        writer.endChunkGroup();
        writer.endFile();
      }
      try (TsFileSequenceReader reader = new TsFileSequenceReader(filePath)) {
        assertFalse(
            TimeFilterApi.eq(20).canSkip(reader.getDeviceTimeseriesMetadata(device).get(0)));
      }
    } finally {
      file.delete();
    }
  }

  @Test
  public void testIgnoreBlob() throws Exception {
    createFile(10, 10, 10);
    doReadLast(10, 10, 10, true);
    file.delete();
  }

  @Test
  public void testReadObjectLastPoint() throws Exception {
    createAlignedFileWithObject(10);

    try (TsFileLastReader lastReader = new TsFileLastReader(filePath, true, false)) {
      assertTrue(lastReader.hasNext());
      Pair<IDeviceID, List<Pair<String, TimeValuePair>>> next = lastReader.next();
      assertEquals(Factory.DEFAULT_FACTORY.create("device0"), next.getLeft());
      assertEquals(3, next.getRight().size());
      assertEquals("", next.getRight().get(0).left);
      assertEquals("s0", next.getRight().get(1).left);
      assertEquals("s1", next.getRight().get(2).left);
      assertEquals(9, next.getRight().get(2).right.getTimestamp());
      assertEquals(
          new Binary("object-9", StandardCharsets.UTF_8),
          next.getRight().get(2).right.getValue().getBinary());
    }

    file.delete();
  }

  @Test
  public void testIgnoreObject() throws Exception {
    createAlignedFileWithObject(10);

    try (TsFileLastReader lastReader = new TsFileLastReader(filePath, true, true)) {
      assertTrue(lastReader.hasNext());
      Pair<IDeviceID, List<Pair<String, TimeValuePair>>> next = lastReader.next();
      assertEquals(Factory.DEFAULT_FACTORY.create("device0"), next.getLeft());
      assertEquals(3, next.getRight().size());
      assertEquals(9, next.getRight().get(1).right.getTimestamp());
      assertNull(next.getRight().get(2).right);
    }

    file.delete();
  }

  @Ignore("Performance")
  @Test
  public void testManyRead() throws Exception {
    int deviceNum = 10000;
    int measurementNum = 1000;
    int seriesPointNum = 1;
    createFile(deviceNum, measurementNum, seriesPointNum);
    for (int i = 0; i < 10; i++) {
      doReadLast(deviceNum, measurementNum, seriesPointNum, false);
    }
    file.delete();
  }

  @Test
  public void testCreateButNotRead() throws Exception {
    createFile(10, 10, 10);
    try (TsFileLastReader ignored = new TsFileLastReader(filePath)) {}
  }
}
