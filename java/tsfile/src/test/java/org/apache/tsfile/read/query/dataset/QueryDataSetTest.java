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

package org.apache.tsfile.read.query.dataset;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.TsFileReader;
import org.apache.tsfile.read.common.Path;
import org.apache.tsfile.read.common.RowRecord;
import org.apache.tsfile.read.expression.IExpression;
import org.apache.tsfile.read.expression.QueryExpression;
import org.apache.tsfile.read.expression.impl.SingleSeriesExpression;
import org.apache.tsfile.read.filter.factory.ValueFilterApi;
import org.apache.tsfile.write.TsFileWriter;
import org.apache.tsfile.write.record.TSRecord;
import org.apache.tsfile.write.schema.MeasurementSchema;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class QueryDataSetTest {

  @Rule public final TemporaryFolder temporaryFolder = new TemporaryFolder();

  @Test
  public void testWithoutAnyNullWithOffsetAndLimit() throws Exception {
    File file = writeSparseTwoColumnFile();
    List<Path> paths = Arrays.asList(new Path("d1", "a", true), new Path("d1", "b", true));
    IExpression valuePredicate =
        new SingleSeriesExpression(
            new Path("d1", "a", true), ValueFilterApi.gt(0, 0, TSDataType.INT32));

    for (IExpression expression : Arrays.asList(null, valuePredicate)) {
      assertEquals(
          Arrays.asList(2L, 4L), queryTimestamps(file, paths, expression, true, false, null, 0, 0));
      assertEquals(
          Collections.singletonList(2L),
          queryTimestamps(file, paths, expression, true, false, null, 0, 1));
      assertEquals(
          Collections.singletonList(4L),
          queryTimestamps(file, paths, expression, true, false, null, 1, 0));
      assertEquals(
          Collections.singletonList(4L),
          queryTimestamps(file, paths, expression, true, false, null, 1, 1));
      assertEquals(
          Collections.emptyList(),
          queryTimestamps(file, paths, expression, true, false, null, 2, 0));
      assertEquals(
          Collections.emptyList(),
          queryTimestamps(file, paths, expression, true, false, null, 2, 1));
    }

    try (TsFileReader reader = new TsFileReader(file);
        QueryDataSet rows = reader.query(QueryExpression.create(paths, null))) {
      rows.setWithoutAnyNull(true);
      rows.setRowLimit(1);
      assertTrue(rows.hasNext());
      RowRecord first = rows.next();
      assertEquals(2L, first.getTimestamp());
      assertFalse(first.isNull(1));
      assertEquals(0, first.getField(1).getIntV());
      assertFalse(rows.withoutNullFilter(first));
      assertFalse(rows.hasNext());
      assertTrue(rows.isClosed());
    }
  }

  @Test
  public void testWithoutAllNullWithValuePredicateAndPagination() throws Exception {
    File file = writeSparseTwoColumnFile();
    List<Path> paths = Collections.singletonList(new Path("d1", "b", true));
    IExpression valuePredicate =
        new SingleSeriesExpression(
            new Path("d1", "a", true), ValueFilterApi.gt(0, 0, TSDataType.INT32));

    assertEquals(
        Arrays.asList(2L, 4L),
        queryTimestamps(file, paths, valuePredicate, false, true, null, 0, 0));
    assertEquals(
        Collections.singletonList(2L),
        queryTimestamps(file, paths, valuePredicate, false, true, null, 0, 1));
    assertEquals(
        Collections.singletonList(4L),
        queryTimestamps(file, paths, valuePredicate, false, true, null, 1, 0));
    assertEquals(
        Collections.singletonList(4L),
        queryTimestamps(file, paths, valuePredicate, false, true, null, 1, 1));
  }

  @Test
  public void testWithoutNullColumnsIndexAndCombinedFlags() throws Exception {
    File file = new File(temporaryFolder.getRoot(), "three-columns.tsfile");
    try (TsFileWriter writer = new TsFileWriter(file)) {
      writer.registerTimeseries("d1", new MeasurementSchema("a", TSDataType.INT32));
      writer.registerTimeseries("d1", new MeasurementSchema("b", TSDataType.INT32));
      writer.registerTimeseries("d1", new MeasurementSchema("c", TSDataType.INT32));
      writer.writeRecord(new TSRecord("d1", 1).addPoint("a", 10));
      writer.writeRecord(new TSRecord("d1", 2).addPoint("a", 20).addPoint("b", 0));
      writer.writeRecord(new TSRecord("d1", 3).addPoint("b", 1).addPoint("c", 2));
    }

    List<Path> paths =
        Arrays.asList(
            new Path("d1", "a", true), new Path("d1", "b", true), new Path("d1", "c", true));
    Set<Integer> columnsIndex = new LinkedHashSet<>(Arrays.asList(1, 2));

    assertEquals(
        Arrays.asList(2L, 3L), queryTimestamps(file, paths, null, false, true, columnsIndex, 0, 0));
    assertEquals(
        Collections.singletonList(2L),
        queryTimestamps(file, paths, null, false, true, columnsIndex, 0, 1));
    assertEquals(
        Collections.singletonList(3L),
        queryTimestamps(file, paths, null, true, false, columnsIndex, 0, 0));
    assertEquals(
        Collections.singletonList(3L),
        queryTimestamps(file, paths, null, true, true, columnsIndex, 0, 0));
    assertEquals(
        Arrays.asList(1L, 2L, 3L),
        queryTimestamps(file, paths, null, false, false, columnsIndex, 0, 0));
    assertEquals(
        Arrays.asList(2L, 3L),
        queryTimestamps(file, paths, null, false, false, columnsIndex, 1, 0));
    assertEquals(
        Collections.emptyList(),
        queryTimestamps(file, paths, null, true, false, Collections.emptySet(), 0, 0));
  }

  @Test
  public void testIdempotentHasNextDirectNextAndLifecycleWithNullFilter() throws Exception {
    File file = writeSparseTwoColumnFile();
    List<Path> paths = Arrays.asList(new Path("d1", "a", true), new Path("d1", "b", true));

    try (TsFileReader reader = new TsFileReader(file);
        QueryDataSet rows = reader.query(QueryExpression.create(paths, null))) {
      rows.setWithoutAnyNull(true);
      assertTrue(rows.hasNext());
      assertTrue(rows.hasNext());
      assertEquals(2L, rows.next().getTimestamp());
      assertTrue(rows.hasNext());
      assertEquals(4L, rows.next().getTimestamp());
      assertFalse(rows.hasNext());
      assertTrue(rows.isClosed());
    }

    try (TsFileReader reader = new TsFileReader(file);
        QueryDataSet rows = reader.query(QueryExpression.create(paths, null))) {
      rows.setWithoutAnyNull(true);
      rows.setRowOffset(1);
      rows.setRowLimit(1);
      assertEquals(4L, rows.next().getTimestamp());
      assertThrows(NoSuchElementException.class, rows::next);
      assertTrue(rows.isClosed());
    }

    try (TsFileReader reader = new TsFileReader(file)) {
      QueryDataSet rows = reader.query(QueryExpression.create(paths, null));
      rows.setWithoutAnyNull(true);
      assertTrue(rows.hasNext());
      rows.close();
      assertTrue(rows.isClosed());
      assertFalse(rows.hasNext());
      assertThrows(NoSuchElementException.class, rows::next);
    }
  }

  @Test
  public void testLazyUnfilteredIterationAndMidStreamConstraintChanges() throws Exception {
    RowRecord row1 = row(1L, 10, null);
    RowRecord row2 = row(2L, 20, 0);
    RowRecord row3 = row(3L, 30, 1);

    InMemoryQueryDataSet unfiltered = new InMemoryQueryDataSet(row1, row2);
    assertTrue(unfiltered.hasNext());
    assertEquals(0, unfiltered.nextWithoutConstraintCalls);
    assertEquals(1L, unfiltered.next().getTimestamp());
    assertEquals(1, unfiltered.nextWithoutConstraintCalls);
    assertEquals(2L, unfiltered.next().getTimestamp());
    assertFalse(unfiltered.hasNext());
    assertTrue(unfiltered.isClosed());

    InMemoryQueryDataSet trailingRejected = new InMemoryQueryDataSet(row2, row1);
    trailingRejected.setWithoutAnyNull(true);
    assertTrue(trailingRejected.hasNext());
    assertEquals(2L, trailingRejected.next().getTimestamp());
    assertFalse(trailingRejected.hasNext());
    assertTrue(trailingRejected.isClosed());

    InMemoryQueryDataSet relaxed = new InMemoryQueryDataSet(row1, row2);
    relaxed.setWithoutAllNull(true);
    assertTrue(relaxed.hasNext());
    assertEquals(1, relaxed.nextWithoutConstraintCalls);
    relaxed.setWithoutAllNull(false);
    assertTrue(relaxed.hasNext());
    assertEquals(1L, relaxed.next().getTimestamp());
    assertEquals(2L, relaxed.next().getTimestamp());
    assertFalse(relaxed.hasNext());

    InMemoryQueryDataSet tightened = new InMemoryQueryDataSet(row1, row2, row3);
    tightened.setWithoutAllNull(true);
    tightened.setRowLimit(1);
    assertTrue(tightened.hasNext());
    assertEquals(1, tightened.nextWithoutConstraintCalls);
    tightened.setWithoutAnyNull(true);
    assertEquals(2L, tightened.next().getTimestamp());
    assertFalse(tightened.hasNext());
    assertEquals(2, tightened.nextWithoutConstraintCalls);
    assertTrue(tightened.isClosed());

    InMemoryQueryDataSet offsetAfterPeek = new InMemoryQueryDataSet(row2, row3);
    offsetAfterPeek.setWithoutAnyNull(true);
    assertTrue(offsetAfterPeek.hasNext());
    assertEquals(1, offsetAfterPeek.nextWithoutConstraintCalls);
    offsetAfterPeek.setRowOffset(1);
    assertEquals(3L, offsetAfterPeek.next().getTimestamp());
    assertFalse(offsetAfterPeek.hasNext());
    assertTrue(offsetAfterPeek.isClosed());
  }

  private File writeSparseTwoColumnFile() throws Exception {
    File file = new File(temporaryFolder.getRoot(), "sparse.tsfile");
    try (TsFileWriter writer = new TsFileWriter(file)) {
      writer.registerTimeseries("d1", new MeasurementSchema("a", TSDataType.INT32));
      writer.registerTimeseries("d1", new MeasurementSchema("b", TSDataType.INT32));
      writer.writeRecord(new TSRecord("d1", 1).addPoint("a", 10));
      writer.writeRecord(new TSRecord("d1", 2).addPoint("a", 20).addPoint("b", 0));
      writer.writeRecord(new TSRecord("d1", 3).addPoint("a", 30));
      writer.writeRecord(new TSRecord("d1", 4).addPoint("a", 40).addPoint("b", 1));
    }
    return file;
  }

  private List<Long> queryTimestamps(
      File file,
      List<Path> paths,
      IExpression expression,
      boolean withoutAnyNull,
      boolean withoutAllNull,
      Set<Integer> withoutNullColumnsIndex,
      int rowOffset,
      int rowLimit)
      throws IOException {
    List<Long> timestamps = new ArrayList<>();
    try (TsFileReader reader = new TsFileReader(file);
        QueryDataSet rows = reader.query(QueryExpression.create(paths, expression))) {
      rows.setWithoutAnyNull(withoutAnyNull);
      rows.setWithoutAllNull(withoutAllNull);
      if (withoutNullColumnsIndex != null) {
        rows.setWithoutNullColumnsIndex(withoutNullColumnsIndex);
      }
      if (rowOffset > 0) {
        rows.setRowOffset(rowOffset);
      }
      if (rowLimit > 0) {
        rows.setRowLimit(rowLimit);
      }
      while (rows.hasNext()) {
        RowRecord row = rows.next();
        assertFalse(rows.withoutNullFilter(row));
        timestamps.add(row.getTimestamp());
      }
      assertTrue(rows.isClosed());
    }
    return timestamps;
  }

  private static RowRecord row(long timestamp, Integer a, Integer b) {
    RowRecord record = new RowRecord(timestamp);
    record.addField(a, TSDataType.INT32);
    record.addField(b, TSDataType.INT32);
    return record;
  }

  private static final class InMemoryQueryDataSet extends QueryDataSet {
    private final List<RowRecord> rows;
    private int cursor;
    private int nextWithoutConstraintCalls;

    private InMemoryQueryDataSet(RowRecord... rows) {
      super(
          Arrays.asList(new Path("d1", "a", true), new Path("d1", "b", true)),
          Arrays.asList(TSDataType.INT32, TSDataType.INT32));
      this.rows = Arrays.asList(rows);
    }

    @Override
    public boolean hasNextWithoutConstraint() {
      return cursor < rows.size();
    }

    @Override
    public RowRecord nextWithoutConstraint() {
      nextWithoutConstraintCalls++;
      return rows.get(cursor++);
    }
  }
}
