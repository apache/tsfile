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

package org.apache.tsfile.read;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.Path;
import org.apache.tsfile.read.common.RowRecord;
import org.apache.tsfile.read.expression.QueryExpression;
import org.apache.tsfile.read.expression.impl.SingleSeriesExpression;
import org.apache.tsfile.read.filter.factory.ValueFilterApi;
import org.apache.tsfile.read.query.dataset.QueryDataSet;
import org.apache.tsfile.read.query.dataset.ResultSet;
import org.apache.tsfile.read.v4.TsFileTreeReader;
import org.apache.tsfile.write.TsFileWriter;
import org.apache.tsfile.write.record.TSRecord;
import org.apache.tsfile.write.schema.MeasurementSchema;

import org.junit.Assert;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.util.Iterator;
import java.util.List;

import static org.apache.tsfile.read.filter.factory.ValueFilterApi.DEFAULT_MEASUREMENT_INDEX;

public class SparseMeasurementQueryTest {
  @Rule public final TemporaryFolder temporaryFolder = new TemporaryFolder();
  private File file;

  @Before
  public void writeSparseMeasurements() throws Exception {
    file = temporaryFolder.newFile("sparse.tsfile");
    try (TsFileWriter writer = new TsFileWriter(file)) {
      writer.registerAlignedTimeseries(
          "d1",
          List.of(
              new MeasurementSchema("s1", TSDataType.INT32),
              new MeasurementSchema("s2", TSDataType.INT32)));
      writer.writeRecord(new TSRecord("d1", 1).addPoint("s1", 10));
      writer.writeRecord(new TSRecord("d1", 2).addPoint("s1", 20).addPoint("s2", 22));
    }
  }

  @Test
  public void treeIteratorPreservesMeasurementPositions() throws Exception {
    try (TsFileTreeReader reader = new TsFileTreeReader(file);
        ResultSet rows = reader.query(List.of("d1"), List.of("s2", "s1"), 1, 2)) {
      Iterator<TSRecord> records = rows.iterator();
      TSRecord first = records.next();
      Assert.assertEquals(1, first.time);
      Assert.assertNull(first.dataPointList.get(1));
      Assert.assertEquals(10, first.dataPointList.get(2).getValue());

      TSRecord second = records.next();
      Assert.assertEquals(2, second.time);
      Assert.assertEquals(22, second.dataPointList.get(1).getValue());
      Assert.assertEquals(20, second.dataPointList.get(2).getValue());
      Assert.assertFalse(records.hasNext());
    }
  }

  @Test
  public void valueFilterPreservesMissingAlignedValues() throws Exception {
    Path s1 = new Path("d1", "s1", true);
    Path s2 = new Path("d1", "s2", true);
    SingleSeriesExpression filter =
        new SingleSeriesExpression(
            s1, ValueFilterApi.gt(DEFAULT_MEASUREMENT_INDEX, 0, TSDataType.INT32));
    try (TsFileReader reader = new TsFileReader(file);
        QueryDataSet rows = reader.query(QueryExpression.create(List.of(s2, s1), filter))) {
      Assert.assertTrue(rows.hasNext());
      RowRecord first = rows.next();
      Assert.assertEquals(1, first.getTimestamp());
      Assert.assertTrue(first.isNull(0));
      Assert.assertEquals(10, first.getField(1).getIntV());

      Assert.assertTrue(rows.hasNext());
      RowRecord second = rows.next();
      Assert.assertEquals(2, second.getTimestamp());
      Assert.assertEquals(22, second.getField(0).getIntV());
      Assert.assertEquals(20, second.getField(1).getIntV());
      Assert.assertFalse(rows.hasNext());
    }
  }
}
