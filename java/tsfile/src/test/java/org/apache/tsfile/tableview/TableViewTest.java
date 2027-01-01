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

package org.apache.tsfile.tableview;

import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.exception.write.WriteProcessException;
import org.apache.tsfile.external.commons.io.FileUtils;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.IDeviceID.Factory;
import org.apache.tsfile.file.metadata.TableSchema;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.common.Path;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.read.common.type.service.TypeService;
import org.apache.tsfile.read.controller.CachedChunkLoaderImpl;
import org.apache.tsfile.read.controller.MetadataQuerierByFileImpl;
import org.apache.tsfile.read.expression.QueryExpression;
import org.apache.tsfile.read.query.dataset.QueryDataSet;
import org.apache.tsfile.read.query.dataset.ResultSet;
import org.apache.tsfile.read.query.dataset.ResultSetMetadata;
import org.apache.tsfile.read.query.executor.QueryExecutor;
import org.apache.tsfile.read.query.executor.TableQueryExecutor;
import org.apache.tsfile.read.query.executor.TableQueryExecutor.ColumnMapping;
import org.apache.tsfile.read.query.executor.TableQueryExecutor.TableQueryOrdering;
import org.apache.tsfile.read.query.executor.TsFileExecutor;
import org.apache.tsfile.read.query.executor.task.DeviceQueryTask;
import org.apache.tsfile.read.reader.block.SingleDeviceTsBlockReader;
import org.apache.tsfile.read.reader.block.TsBlockReader;
import org.apache.tsfile.read.v4.ITsFileReader;
import org.apache.tsfile.read.v4.TsFileReaderBuilder;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.TsFileSketchTool;
import org.apache.tsfile.write.TsFileWriter;
import org.apache.tsfile.write.record.TSRecord;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.record.datapoint.LongDataPoint;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;

import org.junit.After;
import org.junit.Before;
import org.junit.Ignore;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.IntFunction;
import java.util.stream.Collectors;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class TableViewTest {

  public static final String testDir = "target" + File.separator + "tableViewTest";
  private static final int idSchemaNum = 5;
  private static final int measurementSchemaNum = 5;
  private static TableSchema testTableSchema;
  private static int numTimestampPerDevice = 10;
  private static final TypeService<IntFunction<Object>> GET_VALUE_SERVICE =
      type ->
          switch (type.getTypeEnum()) {
            case INT64 -> i -> (long) i;
            case TEXT -> i -> new Binary(String.valueOf(i), StandardCharsets.UTF_8);
            case BLOB,
                BOOLEAN,
                DATE,
                DOUBLE,
                FLOAT,
                INT32,
                OBJECT,
                ROW,
                STRING,
                TIMESTAMP,
                UNKNOWN,
                VECTOR ->
                i -> i;
          };

  static {
    GET_VALUE_SERVICE.check();
  }

  @Before
  public void setUp() throws Exception {
    new File(testDir).mkdirs();
    testTableSchema = genTableSchema(0);
  }

  @After
  public void tearDown() throws Exception {
    FileUtils.deleteDirectory(new File(testDir));
  }

  @Test
  public void tabletSerializationTest() throws IOException {
    final Tablet tablet = genTablet(testTableSchema, 0, 100);
    ByteBuffer buffer = tablet.serialize();
    Tablet deserialized = Tablet.deserialize(buffer);
    assertEquals(tablet, deserialized);
  }

  @Test
  public void testWriterWithIDOrderUnfixed() throws Exception {
    TableSchema tableSchema = genMixedTableSchema(0);
    testWrite(tableSchema);
  }

  @Test
  public void testWriteOneTable() throws Exception {
    testWrite(testTableSchema);
  }

  public static void writeTsFile(TableSchema tableSchema, File file)
      throws IOException, WriteProcessException {
    try (TsFileWriter writer = new TsFileWriter(file)) {
      writer.setGenerateTableSchema(true);
      writer.registerTableSchema(tableSchema);

      writer.writeTable(genTablet(tableSchema, 0, 100));
    }
  }

  public static void testWrite(TableSchema tableSchema) throws Exception {
    final File testFile = new File(testDir, "testFile");
    writeTsFile(tableSchema, testFile);

    TsFileSequenceReader sequenceReader = new TsFileSequenceReader(testFile.getAbsolutePath());
    TableQueryExecutor tableQueryExecutor =
        new TableQueryExecutor(
            new MetadataQuerierByFileImpl(sequenceReader),
            new CachedChunkLoaderImpl(sequenceReader),
            TableQueryOrdering.DEVICE);

    final List<String> columns =
        tableSchema.getColumnSchemas().stream()
            .map(IMeasurementSchema::getMeasurementName)
            .collect(Collectors.toList());
    int cnt;
    try (TsBlockReader reader =
        tableQueryExecutor.query(tableSchema.getTableName(), columns, null, null, null)) {
      assertTrue(reader.hasNext());
      cnt = 0;
      while (reader.hasNext()) {
        final TsBlock result = reader.next();
        for (int i = 0; i < result.getPositionCount(); i++) {
          String col = result.getColumn(0).getObject(i).toString();
          for (int j = 1; j < tableSchema.getColumnSchemas().size(); j++) {
            assertEquals(col, result.getColumn(j).getObject(i).toString());
            assertFalse(result.getColumn(j).isNull(i));
          }
        }
        cnt += result.getPositionCount();
      }
    }
    assertEquals(1000, cnt);
  }

  @Test
  public void testReadCaseSensitivity() throws Exception {
    final File testFile = new File(testDir, "testFile");
    writeTsFile(testTableSchema, testFile);

    ArrayList<String> columns = new ArrayList<>(Arrays.asList("ID1", "ID2", "S1", "S2"));
    try (ITsFileReader reader = new TsFileReaderBuilder().file(testFile).build();
        ResultSet resultSet = reader.query(testTableSchema.getTableName(), columns, 2, 8)) {
      // first column is Time
      ResultSetMetadata metadata = resultSet.getMetadata();
      for (int column = 2; column <= 5; column++) {
        assertEquals(metadata.getColumnName(column), columns.get(column - 2));
      }
      assertTrue(resultSet.next());
      do {
        assertFalse(resultSet.isNull(1));
        assertFalse(resultSet.isNull("Time"));
        assertFalse(resultSet.isNull("ID1"));
        assertFalse(resultSet.isNull("id2"));
        assertFalse(resultSet.isNull("s1"));
        assertFalse(resultSet.isNull("S2"));
      } while (resultSet.next());
    }
  }

  @Test
  public void testDeviceIdWithNull() throws Exception {
    final File testFile = new File(testDir, "testFile");
    TableSchema tableSchema;
    String[][] ids;
    try (TsFileWriter writer = new TsFileWriter(testFile)) {
      tableSchema =
          new TableSchema(
              "table1",
              Arrays.asList(
                  new MeasurementSchema("id1", TSDataType.STRING),
                  new MeasurementSchema("id2", TSDataType.STRING),
                  new MeasurementSchema("id3", TSDataType.STRING),
                  new MeasurementSchema("s1", TSDataType.INT32)),
              Arrays.asList(
                  ColumnCategory.TAG,
                  ColumnCategory.TAG,
                  ColumnCategory.TAG,
                  ColumnCategory.FIELD));
      writer.registerTableSchema(tableSchema);
      Tablet tablet =
          new Tablet(
              tableSchema.getTableName(),
              IMeasurementSchema.getMeasurementNameList(tableSchema.getColumnSchemas()),
              IMeasurementSchema.getDataTypeList(tableSchema.getColumnSchemas()),
              tableSchema.getColumnTypes());

      ids =
          new String[][] {
            {null, null, null},
            {null, null, "id3-4"},
            {null, "id2-1", "id3-1"},
            {null, "id2-5", null},
            {"id1-2", null, "id3-2"},
            {"id1-3", "id2-3", null},
            {"id1-6", null, null},
          };
      for (int i = 0; i < ids.length; i++) {
        tablet.addTimestamp(i, i);
        tablet.addValue("id1", i, ids[i][0]);
        tablet.addValue("id2", i, ids[i][1]);
        tablet.addValue("id3", i, ids[i][2]);
        tablet.addValue("s1", i, i);
      }
      tablet.setRowSize(ids.length);
      writer.writeTable(tablet);
    }

    TsFileSequenceReader sequenceReader = new TsFileSequenceReader(testFile.getAbsolutePath());
    TableQueryExecutor tableQueryExecutor =
        new TableQueryExecutor(
            new MetadataQuerierByFileImpl(sequenceReader),
            new CachedChunkLoaderImpl(sequenceReader),
            TableQueryOrdering.DEVICE);
    final List<String> columns =
        tableSchema.getColumnSchemas().stream()
            .map(IMeasurementSchema::getMeasurementName)
            .collect(Collectors.toList());
    int cnt;
    try (TsBlockReader reader =
        tableQueryExecutor.query(tableSchema.getTableName(), columns, null, null, null)) {
      assertTrue(reader.hasNext());
      cnt = 0;
      while (reader.hasNext()) {
        final TsBlock result = reader.next();
        for (int i = 0; i < result.getPositionCount(); i++) {
          for (int colIndex = 0; colIndex < 3; colIndex++) {
            Object val = result.getColumn(colIndex).getObject(i);
            assertEquals(ids[cnt + i][colIndex], val != null ? val.toString() : null);
          }
        }
        cnt += result.getPositionCount();
      }
    }
    assertEquals(7, cnt);
  }

  @Test
  public void testWriteMultipleTables() throws Exception {
    final File testFile = new File(testDir, "testFile");
    List<TableSchema> tableSchemas;
    int tableNum;
    try (TsFileWriter writer = new TsFileWriter(testFile)) {
      tableSchemas = new ArrayList<>();

      tableNum = 10;
      for (int i = 0; i < tableNum; i++) {
        final TableSchema tableSchema = genTableSchema(i);
        tableSchemas.add(tableSchema);
        writer.registerTableSchema(tableSchema);
      }

      for (int i = 0; i < tableNum; i++) {
        writer.writeTable(genTablet(tableSchemas.get(i), 0, 100));
      }
    }

    TsFileSequenceReader sequenceReader = new TsFileSequenceReader(testFile.getAbsolutePath());
    TableQueryExecutor tableQueryExecutor =
        new TableQueryExecutor(
            new MetadataQuerierByFileImpl(sequenceReader),
            new CachedChunkLoaderImpl(sequenceReader),
            TableQueryOrdering.DEVICE);

    final List<String> columns =
        testTableSchema.getColumnSchemas().stream()
            .map(IMeasurementSchema::getMeasurementName)
            .collect(Collectors.toList());

    for (int i = 0; i < tableNum; i++) {
      int cnt;
      try (TsBlockReader reader =
          tableQueryExecutor.query(tableSchemas.get(i).getTableName(), columns, null, null, null)) {
        assertTrue(reader.hasNext());
        cnt = 0;
        while (reader.hasNext()) {
          final TsBlock result = reader.next();
          cnt += result.getPositionCount();
        }
      }
      assertEquals(1000, cnt);
    }
  }

  @Ignore
  @Test
  public void testSketch() throws Exception {
    final File testFile = new File(testDir, "testFile");
    TsFileWriter writer = new TsFileWriter(testFile);
    writer.setGenerateTableSchema(true);
    // table-view registration
    writer.registerTableSchema(testTableSchema);
    // tree-view registration
    IDeviceID deviceID = Factory.DEFAULT_FACTORY.create("root.a.b.c.d1");
    List<IMeasurementSchema> treeSchemas = new ArrayList<>();
    for (int i = 0; i < measurementSchemaNum; i++) {
      final MeasurementSchema measurementSchema =
          new MeasurementSchema(
              "s" + i, TSDataType.INT64, TSEncoding.PLAIN, CompressionType.UNCOMPRESSED);
      treeSchemas.add(measurementSchema);
      writer.registerTimeseries(deviceID, measurementSchema);
    }
    IDeviceID deviceIDAligned = Factory.DEFAULT_FACTORY.create("root.a.b.c.d2");
    writer.registerAlignedTimeseries(deviceIDAligned, treeSchemas);

    // table-view write
    final Tablet tablet = genTablet(testTableSchema, 0, 5);
    writer.writeTable(tablet);
    // tree-view write
    for (int i = 0; i < 50; i++) {
      final TSRecord tsRecord = new TSRecord(deviceID, i);
      for (int j = 0; j < measurementSchemaNum; j++) {
        tsRecord.addTuple(new LongDataPoint("s" + j, i));
      }
      writer.writeRecord(tsRecord);
      tsRecord.deviceId = deviceIDAligned;
      writer.writeRecord(tsRecord);
    }
    writer.close();

    File sketchOutputFile = new File(testDir, "testFile.sketch");
    TsFileSketchTool sketchTool =
        new TsFileSketchTool(testFile.getPath(), sketchOutputFile.getPath());
    sketchTool.run();
  }

  @Test
  public void testHybridWrite() throws Exception {
    final File testFile = new File(testDir, "testFile");
    TsFileWriter writer = new TsFileWriter(testFile);
    writer.setGenerateTableSchema(true);
    // table-view registration
    writer.registerTableSchema(testTableSchema);
    // tree-view registration
    final IDeviceID deviceID = Factory.DEFAULT_FACTORY.create("root.a.b.c.d1");
    List<IMeasurementSchema> treeSchemas = new ArrayList<>();
    for (int i = 0; i < measurementSchemaNum; i++) {
      final MeasurementSchema measurementSchema =
          new MeasurementSchema(
              "s" + i, TSDataType.INT64, TSEncoding.PLAIN, CompressionType.UNCOMPRESSED);
      treeSchemas.add(measurementSchema);
      writer.registerTimeseries(deviceID, measurementSchema);
    }

    // table-view write
    final Tablet tablet = genTablet(testTableSchema, 0, 100);
    writer.writeTable(tablet);
    // tree-view write
    for (int i = 0; i < 50; i++) {
      final TSRecord tsRecord = new TSRecord(deviceID, i);
      for (int j = 0; j < measurementSchemaNum; j++) {
        tsRecord.addTuple(new LongDataPoint("s" + j, i));
      }
      writer.writeRecord(tsRecord);
    }
    writer.close();

    // table-view read table-view
    int cnt;
    try (TsFileSequenceReader sequenceReader =
        new TsFileSequenceReader(testFile.getAbsolutePath())) {
      TableQueryExecutor tableQueryExecutor =
          new TableQueryExecutor(
              new MetadataQuerierByFileImpl(sequenceReader),
              new CachedChunkLoaderImpl(sequenceReader),
              TableQueryOrdering.DEVICE);

      List<String> columns =
          testTableSchema.getColumnSchemas().stream()
              .map(IMeasurementSchema::getMeasurementName)
              .collect(Collectors.toList());
      TsBlockReader reader =
          tableQueryExecutor.query(testTableSchema.getTableName(), columns, null, null, null);
      assertTrue(reader.hasNext());
      cnt = 0;
      while (reader.hasNext()) {
        final TsBlock result = reader.next();
        cnt += result.getPositionCount();
      }
      assertEquals(1000, cnt);
    }

    // tree-view read tree-view
    try (TsFileSequenceReader sequenceReader =
        new TsFileSequenceReader(testFile.getAbsolutePath())) {
      QueryExecutor queryExecutor =
          new TsFileExecutor(
              new MetadataQuerierByFileImpl(sequenceReader),
              new CachedChunkLoaderImpl(sequenceReader));

      List<Path> selectedSeries = new ArrayList<>();
      for (int i = 0; i < measurementSchemaNum; i++) {
        selectedSeries.add(new Path(deviceID, "s" + i, false));
      }
      final QueryExpression queryExpression = QueryExpression.create(selectedSeries, null);
      final QueryDataSet queryDataSet = queryExecutor.execute(queryExpression);
      cnt = 0;
      while (queryDataSet.hasNext()) {
        queryDataSet.next();
        cnt++;
      }
      assertEquals(50, cnt);
    }

    // table-view read tree-view
    try (TsFileSequenceReader sequenceReader =
        new TsFileSequenceReader(testFile.getAbsolutePath())) {
      TableQueryExecutor tableQueryExecutor =
          new TableQueryExecutor(
              new MetadataQuerierByFileImpl(sequenceReader),
              new CachedChunkLoaderImpl(sequenceReader),
              TableQueryOrdering.DEVICE);

      List<String> columns =
          treeSchemas.stream()
              .map(IMeasurementSchema::getMeasurementName)
              .collect(Collectors.toList());
      TsBlockReader reader =
          tableQueryExecutor.query(deviceID.getTableName(), columns, null, null, null);
      assertTrue(reader.hasNext());
      cnt = 0;
      while (reader.hasNext()) {
        final TsBlock result = reader.next();
        cnt += result.getPositionCount();
      }
      assertEquals(50, cnt);
    }

    // tree-view read table-view
    try (TsFileSequenceReader sequenceReader =
        new TsFileSequenceReader(testFile.getAbsolutePath())) {
      QueryExecutor queryExecutor =
          new TsFileExecutor(
              new MetadataQuerierByFileImpl(sequenceReader),
              new CachedChunkLoaderImpl(sequenceReader));

      List<Path> selectedSeries = new ArrayList<>();
      Set<IDeviceID> deviceIDS = new HashSet<>();
      for (int i = 0; i < tablet.getRowSize(); i++) {
        final IDeviceID tabletDeviceID = tablet.getDeviceID(i);
        if (!deviceIDS.contains(tabletDeviceID)) {
          deviceIDS.add(tabletDeviceID);
          for (int j = 0; j < measurementSchemaNum; j++) {
            selectedSeries.add(new Path(tabletDeviceID, "s" + j, false));
          }
        }
      }

      final QueryExpression queryExpression = QueryExpression.create(selectedSeries, null);
      final QueryDataSet queryDataSet = queryExecutor.execute(queryExpression);
      cnt = 0;
      while (queryDataSet.hasNext()) {
        queryDataSet.next();
        cnt++;
      }
      assertEquals(10, cnt);
    }
  }

  public static Tablet genTablet(TableSchema tableSchema, int offset, int deviceNum) {
    Tablet tablet =
        new Tablet(
            tableSchema.getTableName(),
            IMeasurementSchema.getMeasurementNameList(tableSchema.getColumnSchemas()),
            IMeasurementSchema.getDataTypeList(tableSchema.getColumnSchemas()),
            tableSchema.getColumnTypes());

    for (int i = 0; i < deviceNum; i++) {
      for (int l = 0; l < numTimestampPerDevice; l++) {
        int rowIndex = i * numTimestampPerDevice + l;
        tablet.addTimestamp(rowIndex, offset + l);
        List<IMeasurementSchema> columnSchemas = tableSchema.getColumnSchemas();
        for (int j = 0; j < columnSchemas.size(); j++) {
          IMeasurementSchema columnSchema = columnSchemas.get(j);
          tablet.addValue(
              columnSchema.getMeasurementName(), rowIndex, getValue(columnSchema.getType(), i));
        }
      }
    }
    tablet.setRowSize(deviceNum * numTimestampPerDevice);
    return tablet;
  }

  public static Object getValue(TSDataType dataType, int i) {
    return GET_VALUE_SERVICE.call(Type.fromTsDataType(dataType)).apply(i);
  }

  public static TableSchema genTableSchema(int tableNum) {
    List<IMeasurementSchema> measurementSchemas = new ArrayList<>();
    List<ColumnCategory> columnCategories = new ArrayList<>();

    for (int i = 0; i < idSchemaNum; i++) {
      measurementSchemas.add(
          new MeasurementSchema(
              "id" + i, TSDataType.TEXT, TSEncoding.PLAIN, CompressionType.UNCOMPRESSED));
      columnCategories.add(ColumnCategory.TAG);
    }
    for (int i = 0; i < measurementSchemaNum; i++) {
      measurementSchemas.add(
          new MeasurementSchema(
              "s" + i, TSDataType.INT64, TSEncoding.PLAIN, CompressionType.UNCOMPRESSED));
      columnCategories.add(ColumnCategory.FIELD);
    }
    return new TableSchema("testTable" + tableNum, measurementSchemas, columnCategories);
  }

  private TableSchema genMixedTableSchema(int tableNum) {
    List<IMeasurementSchema> measurementSchemas = new ArrayList<>();
    List<ColumnCategory> columnCategories = new ArrayList<>();

    int idIndex = 0;
    int measurementIndex = 0;

    while (idIndex < idSchemaNum || measurementIndex < measurementSchemaNum) {
      if (idIndex < idSchemaNum) {
        measurementSchemas.add(
            new MeasurementSchema(
                "id" + idIndex, TSDataType.TEXT, TSEncoding.PLAIN, CompressionType.UNCOMPRESSED));
        columnCategories.add(ColumnCategory.TAG);
        idIndex++;
      }

      if (measurementIndex < measurementSchemaNum) {
        measurementSchemas.add(
            new MeasurementSchema(
                "s" + measurementIndex,
                TSDataType.INT64,
                TSEncoding.PLAIN,
                CompressionType.UNCOMPRESSED));
        columnCategories.add(ColumnCategory.FIELD);
        measurementIndex++;
      }
    }

    return new TableSchema("testTable" + tableNum, measurementSchemas, columnCategories);
  }

  @Test
  public void testValueAfterAllNullChunk() throws Exception {
    File file = new File(testDir, "all-null-first-chunk.tsfile");
    List<String> names = List.of("w");
    List<TSDataType> types = List.of(TSDataType.INT64);
    List<ColumnCategory> categories = List.of(ColumnCategory.FIELD);
    try (TsFileWriter writer = new TsFileWriter(file)) {
      writer.registerTableSchema(new TableSchema("t", names, types, categories));
      Tablet tablet = new Tablet("t", names, types, categories, 2);
      tablet.addTimestamp(0, 1); // w is NULL
      writer.writeTable(tablet);
      writer.flush();

      tablet.reset();
      tablet.addTimestamp(0, 2); // w is NULL at start of second chunk
      tablet.addTimestamp(1, 3);
      tablet.addValue(1, "w", 202L);
      writer.writeTable(tablet);
    }

    for (long start : new long[] {3, 2, 1}) {
      try (ITsFileReader reader = new TsFileReaderBuilder().file(file).build();
          ResultSet rows = reader.query("t", names, start, 3)) {
        if (start <= 1) {
          assertTrue(rows.next());
          assertEquals(1L, rows.getLong("Time"));
          assertTrue(rows.isNull("w"));
        }
        if (start <= 2) {
          assertTrue(rows.next());
          assertEquals(2L, rows.getLong("Time"));
          assertTrue(rows.isNull("w"));
        }
        assertTrue(rows.next());
        assertEquals(3L, rows.getLong("Time"));
        assertFalse("w is NULL at time 3 for start=" + start, rows.isNull("w"));
        assertEquals(202L, rows.getLong("w"));
        assertFalse(rows.next());
      }
    }
  }

  @Test
  public void testAlternatingAllNullChunksAcrossColumnsAndBlocks() throws Exception {
    File file = new File(testDir, "alternating-null-chunks.tsfile");
    List<String> names = List.of("id", "a", "b");
    List<TSDataType> types = List.of(TSDataType.STRING, TSDataType.INT64, TSDataType.STRING);
    List<ColumnCategory> categories =
        List.of(ColumnCategory.TAG, ColumnCategory.FIELD, ColumnCategory.FIELD);
    TableSchema schema = new TableSchema("t", names, types, categories);
    try (TsFileWriter writer = new TsFileWriter(file)) {
      writer.registerTableSchema(schema);
      Tablet tablet = new Tablet("t", names, types, categories, 1);

      // Chunk 0: a is all NULL, b has a value
      tablet.addTimestamp(0, 1);
      tablet.addValue(0, "id", "d1");
      tablet.addValue(0, "b", "b1");
      writer.writeTable(tablet);
      writer.flush();

      // Chunk 1: a has a value, b is all NULL
      tablet.reset();
      tablet.addTimestamp(0, 2);
      tablet.addValue(0, "id", "d1");
      tablet.addValue(0, "a", 20L);
      writer.writeTable(tablet);
      writer.flush();

      // Chunk 2: both fields are all NULL
      tablet.reset();
      tablet.addTimestamp(0, 3);
      tablet.addValue(0, "id", "d1");
      writer.writeTable(tablet);
      writer.flush();

      // Chunk 3: both fields have values
      tablet.reset();
      tablet.addTimestamp(0, 4);
      tablet.addValue(0, "id", "d1");
      tablet.addValue(0, "a", 40L);
      tablet.addValue(0, "b", "b4");
      writer.writeTable(tablet);
      writer.flush();

      // Chunk 4: trailing all-NULL chunk for a, b has a value
      tablet.reset();
      tablet.addTimestamp(0, 5);
      tablet.addValue(0, "id", "d1");
      tablet.addValue(0, "b", "b5");
      writer.writeTable(tablet);
    }

    long[] expectedTimes = {1L, 2L, 3L, 4L, 5L};
    Long[] expectedA = {null, 20L, null, 40L, null};
    String[] expectedB = {"b1", null, null, "b4", "b5"};
    List<String> queryColumns = List.of("id", "a", "b", "a");

    // Verify all chunks read into a single TsBlock through the table ResultSet API
    try (ITsFileReader reader = new TsFileReaderBuilder().file(file).build();
        ResultSet rows = reader.query("t", queryColumns, 1, 5)) {
      for (int i = 0; i < expectedTimes.length; i++) {
        assertTrue(rows.next());
        assertEquals(expectedTimes[i], rows.getLong(1));
        assertFalse(rows.isNull(2));
        assertEquals("d1", rows.getString(2));
        if (expectedA[i] == null) {
          assertTrue(rows.isNull(3));
          assertTrue(rows.isNull(5));
        } else {
          assertFalse(rows.isNull(3));
          assertEquals(expectedA[i].longValue(), rows.getLong(3));
          assertFalse(rows.isNull(5));
          assertEquals(expectedA[i].longValue(), rows.getLong(5));
        }
        if (expectedB[i] == null) {
          assertTrue(rows.isNull(4));
        } else {
          assertFalse(rows.isNull(4));
          assertEquals(expectedB[i], rows.getString(4));
        }
      }
      assertFalse(rows.next());
    }

    // Verify repeated TsBlock reuse across small blocks (blockSize = 2) and column position counts
    try (TsFileSequenceReader sequenceReader = new TsFileSequenceReader(file.getAbsolutePath())) {
      MetadataQuerierByFileImpl metadataQuerier = new MetadataQuerierByFileImpl(sequenceReader);
      CachedChunkLoaderImpl chunkLoader = new CachedChunkLoaderImpl(sequenceReader);
      TableQueryExecutor executor =
          new TableQueryExecutor(metadataQuerier, chunkLoader, TableQueryOrdering.DEVICE);
      TableSchema fileSchema = metadataQuerier.getTableSchemaMap().get("t");
      ColumnMapping columnMapping = executor.new ColumnMapping();
      for (int i = 0; i < queryColumns.size(); i++) {
        columnMapping.add(queryColumns.get(i), i, fileSchema);
      }
      DeviceQueryTask task =
          new DeviceQueryTask(
              Factory.DEFAULT_FACTORY.create(new String[] {"t", "d1"}),
              queryColumns,
              columnMapping,
              metadataQuerier.getWholeFileMetadata().getTableMetadataIndexNode("t"),
              fileSchema);

      int rowIndex = 0;
      try (SingleDeviceTsBlockReader blockReader =
          new SingleDeviceTsBlockReader(task, metadataQuerier, chunkLoader, 2, null, null)) {
        while (blockReader.hasNext()) {
          TsBlock block = blockReader.next();
          assertEquals(block.getPositionCount(), block.getTimeColumn().getPositionCount());
          TsBlock slicedBlock = block.getRegion(0, block.getPositionCount());
          assertEquals(block.getPositionCount(), slicedBlock.getPositionCount());
          assertEquals(block.getPositionCount(), slicedBlock.getTimeColumn().getPositionCount());
          for (int c = 0; c < block.getValueColumnCount(); c++) {
            assertEquals(block.getPositionCount(), block.getColumn(c).getPositionCount());
            assertEquals(block.getPositionCount(), slicedBlock.getColumn(c).getPositionCount());
          }
          for (int r = 0; r < block.getPositionCount(); r++, rowIndex++) {
            assertEquals(expectedTimes[rowIndex], block.getTimeByIndex(r));
            assertEquals("d1", block.getColumn(0).getBinary(r).toString());
            if (expectedA[rowIndex] == null) {
              assertTrue(block.getColumn(1).isNull(r));
              assertTrue(block.getColumn(3).isNull(r));
            } else {
              assertFalse(block.getColumn(1).isNull(r));
              assertEquals(expectedA[rowIndex].longValue(), block.getColumn(1).getLong(r));
              assertFalse(block.getColumn(3).isNull(r));
              assertEquals(expectedA[rowIndex].longValue(), block.getColumn(3).getLong(r));
            }
            if (expectedB[rowIndex] == null) {
              assertTrue(block.getColumn(2).isNull(r));
            } else {
              assertFalse(block.getColumn(2).isNull(r));
              assertEquals(expectedB[rowIndex], block.getColumn(2).getBinary(r).toString());
            }
          }
        }
      }
      assertEquals(expectedTimes.length, rowIndex);
    }
  }
}
