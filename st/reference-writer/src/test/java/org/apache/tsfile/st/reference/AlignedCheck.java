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
package org.apache.tsfile.st.reference;

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.encoding.decoder.Decoder;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.MetaMarker;
import org.apache.tsfile.file.header.ChunkHeader;
import org.apache.tsfile.file.header.PageHeader;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.TimeseriesMetadata;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.file.metadata.statistics.Statistics;
import org.apache.tsfile.read.TsFileCheckStatus;
import org.apache.tsfile.read.TsFileDeviceIterator;
import org.apache.tsfile.read.TsFileReader;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.common.Field;
import org.apache.tsfile.read.common.Path;
import org.apache.tsfile.read.common.RowRecord;
import org.apache.tsfile.read.expression.QueryExpression;
import org.apache.tsfile.read.query.dataset.QueryDataSet;
import org.apache.tsfile.read.reader.page.TimePageReader;
import org.apache.tsfile.read.reader.page.ValuePageReader;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.apache.tsfile.write.TsFileWriter;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/** Reads an aligned file with the standard readers and compares it with the rows written. */
final class AlignedCheck {

  private AlignedCheck() {}

  /**
   * All checks: sequential scan, query reader, self-check, aligned flag, metadata order and the
   * statistics of every column and of the time column.
   */
  static void verify(File file, Rows expected) throws IOException {
    assertSameRows("sequential reader", expected, readSequential(file, expected));
    assertSameRows("query reader", expected, readQuery(file, expected));
    assertEquals("selfCheck", TsFileCheckStatus.COMPLETE_FILE, TsFileCheck.selfCheck(file));
    assertAligned(file, expected.device);
    assertMetadataOrder(file, expected);
    assertStatistics(file, expected);
  }

  static void assertSameRows(String reader, Rows expected, Rows actual) {
    assertEquals(reader + ": number of rows", expected.size(), actual.size());
    for (int r = 0; r < expected.size(); r++) {
      assertEquals(reader + ": time " + r, expected.times.get(r), actual.times.get(r));
      for (int c = 1; c <= expected.columnCount(); c++) {
        Object e = expected.value(r, c);
        Object a = actual.value(r, c);
        String what = reader + ": row " + r + " column " + expected.name(c);
        if (e == null) {
          assertNull(what + " should be missing", a);
        } else if (e instanceof Float) {
          assertNotNull(what, a);
          assertEquals(
              what, Float.floatToRawIntBits((Float) e), Float.floatToRawIntBits((Float) a));
        } else if (e instanceof Double) {
          assertNotNull(what, a);
          assertEquals(
              what, Double.doubleToRawLongBits((Double) e), Double.doubleToRawLongBits((Double) a));
        } else {
          assertEquals(what, e, a);
        }
      }
    }
  }

  private static int columnOf(Rows schema, String name) {
    for (int c = 1; c <= schema.columnCount(); c++) {
      if (schema.name(c).equals(name)) {
        return c;
      }
    }
    throw new AssertionError("Unknown measurement '" + name + "'");
  }

  /**
   * Sequential scan from the file header through the time chunk and every value chunk, page by page
   * (a merged file has chunks of several pages; value page i belongs to time page i).
   */
  static Rows readSequential(File file, Rows schema) throws IOException {
    long[] times = null;
    List<long[]> timePages = null;
    Object[][] columns = new Object[schema.columnCount()][];
    try (TsFileSequenceReader reader = new TsFileSequenceReader(file.getPath())) {
      reader.position((long) TSFileConfig.MAGIC_STRING.getBytes().length + 1);
      byte marker;
      while ((marker = reader.readMarker()) != MetaMarker.SEPARATOR) {
        switch (marker) {
          case MetaMarker.CHUNK_GROUP_HEADER:
            reader.readChunkGroupHeader();
            break;
          case MetaMarker.ONLY_ONE_PAGE_TIME_CHUNK_HEADER:
          case MetaMarker.TIME_CHUNK_HEADER:
            {
              ChunkHeader header = reader.readChunkHeader(marker);
              assertEquals(TSDataType.VECTOR, header.getDataType());
              assertEquals("", header.getMeasurementID());
              assertTrue("time chunk before the value chunks", times == null);
              boolean pageStatistics = marker == MetaMarker.TIME_CHUNK_HEADER;
              timePages = new ArrayList<>();
              int count = 0;
              long end = reader.position() + header.getDataSize();
              while (reader.position() < end) {
                PageHeader pageHeader = reader.readPageHeader(header.getDataType(), pageStatistics);
                ByteBuffer data = reader.readPage(pageHeader, header.getCompressionType());
                Decoder decoder =
                    Decoder.getDecoderByType(header.getEncodingType(), TSDataType.INT64);
                long[] page = new TimePageReader(pageHeader, data, decoder).getNextTimeBatch();
                timePages.add(page);
                count += page.length;
              }
              times = new long[count];
              int at = 0;
              for (long[] page : timePages) {
                System.arraycopy(page, 0, times, at, page.length);
                at += page.length;
              }
              break;
            }
          case MetaMarker.ONLY_ONE_PAGE_VALUE_CHUNK_HEADER:
          case MetaMarker.VALUE_CHUNK_HEADER:
            {
              ChunkHeader header = reader.readChunkHeader(marker);
              assertNotNull("value chunk after the time chunk", times);
              int c = columnOf(schema, header.getMeasurementID());
              assertEquals(TsFileCheck.tsType(schema.type(c)), header.getDataType());
              boolean pageStatistics = marker == MetaMarker.VALUE_CHUNK_HEADER;
              Object[] values = new Object[times.length];
              long end = reader.position() + header.getDataSize();
              int page = 0;
              int at = 0;
              while (reader.position() < end) {
                assertTrue("value page without a time page", page < timePages.size());
                long[] pageTimes = timePages.get(page);
                PageHeader pageHeader = reader.readPageHeader(header.getDataType(), pageStatistics);
                ByteBuffer data = reader.readPage(pageHeader, header.getCompressionType());
                Decoder decoder =
                    Decoder.getDecoderByType(header.getEncodingType(), header.getDataType());
                TsPrimitiveType[] read =
                    new ValuePageReader(pageHeader, data, header.getDataType(), decoder)
                        .nextValueBatch(pageTimes);
                for (int r = 0; r < pageTimes.length; r++) {
                  values[at + r] = r < read.length && read[r] != null ? read[r].getValue() : null;
                }
                at += pageTimes.length;
                page++;
              }
              columns[c - 1] = values;
              break;
            }
          default:
            fail("Unexpected marker " + marker + " at " + reader.position());
        }
      }
    }
    assertNotNull("time chunk", times);
    Rows result = new Rows(schema.device, schema.columns);
    for (int r = 0; r < times.length; r++) {
      Object[] row = new Object[schema.columnCount()];
      for (int c = 0; c < row.length; c++) {
        assertNotNull("value chunk of " + schema.name(c + 1), columns[c]);
        row[c] = columns[c][r];
      }
      result.add(times[r], row);
    }
    return result;
  }

  /** Query of all columns through the metadata index with {@link TsFileReader}. */
  static Rows readQuery(File file, Rows schema) throws IOException {
    Rows result = new Rows(schema.device, schema.columns);
    List<Path> paths = new ArrayList<>();
    for (int c = 1; c <= schema.columnCount(); c++) {
      paths.add(new Path(schema.device, schema.name(c), true));
    }
    try (TsFileSequenceReader seq = new TsFileSequenceReader(file.getPath());
        TsFileReader reader = new TsFileReader(seq)) {
      QueryDataSet ds = reader.query(QueryExpression.create(paths, null));
      while (ds.hasNext()) {
        RowRecord record = ds.next();
        Object[] row = new Object[schema.columnCount()];
        for (int c = 0; c < row.length; c++) {
          Field f = record.getFields().get(c);
          row[c] = f == null || f.getDataType() == null ? null : f.getObjectValue(f.getDataType());
        }
        result.add(record.getTimestamp(), row);
      }
    }
    return result;
  }

  static void assertAligned(File file, String device) throws IOException {
    try (TsFileSequenceReader reader = new TsFileSequenceReader(file.getPath())) {
      TsFileDeviceIterator it = reader.getAllDevicesIteratorWithIsAligned();
      assertTrue("one device", it.hasNext());
      Pair<IDeviceID, Boolean> d = it.next();
      assertEquals(IDeviceID.Factory.DEFAULT_FACTORY.create(device), d.left);
      assertTrue("device is aligned", d.right);
    }
  }

  /** The file metadata lists the time column first, then the columns by name. */
  static void assertMetadataOrder(File file, Rows expected) throws IOException {
    List<String> want = new ArrayList<>();
    for (int c : expected.definition().nameOrder()) {
      want.add(expected.name(c));
    }
    want.add(0, "");
    try (TsFileSequenceReader reader = new TsFileSequenceReader(file.getPath())) {
      List<String> actual = new ArrayList<>();
      for (TimeseriesMetadata tm :
          reader.getDeviceTimeseriesMetadataWithoutChunkMetadata(
              IDeviceID.Factory.DEFAULT_FACTORY.create(expected.device))) {
        actual.add(tm.getMeasurementId());
      }
      assertEquals("metadata order", want, actual);
    }
  }

  /** Statistics of every column (present values only) and of the time column. */
  static void assertStatistics(File file, Rows expected) throws IOException {
    try (TsFileSequenceReader reader = new TsFileSequenceReader(file.getPath())) {
      Map<String, TimeseriesMetadata> meta =
          reader.readDeviceMetadata(IDeviceID.Factory.DEFAULT_FACTORY.create(expected.device));
      for (int c = 1; c <= expected.columnCount(); c++) {
        Statistics<?> want = Statistics.getStatsByType(TsFileCheck.tsType(expected.type(c)));
        Samples present = expected.column(c);
        for (int i = 0; i < present.size(); i++) {
          TsFileCheck.update(want, present.times.get(i), present.values.get(i));
        }
        TimeseriesMetadata tm = meta.get(expected.name(c));
        assertNotNull("metadata of " + expected.name(c), tm);
        assertArrayEquals(
            "statistics of " + expected.name(c),
            TsFileCheck.serialize(want),
            TsFileCheck.serialize(tm.getStatistics()));
      }
      TimeseriesMetadata time = meta.get("");
      assertNotNull("time column metadata", time);
      assertEquals("time column count", expected.size(), time.getStatistics().getCount());
      assertEquals(
          "time column start", (long) expected.times.get(0), time.getStatistics().getStartTime());
      assertEquals(
          "time column end",
          (long) expected.times.get(expected.size() - 1),
          time.getStatistics().getEndTime());
    }
  }

  /** Writes the rows with the standard writer, as a comparison file. */
  static File writeStandard(String name, Rows rows) throws Exception {
    File f = new File(TestFiles.DIR, name + "-standard.tsfile");
    f.getParentFile().mkdirs();
    if (f.exists() && !f.delete()) {
      throw new IOException("Cannot delete " + f);
    }
    List<IMeasurementSchema> schemas = new ArrayList<>();
    for (int c = 1; c <= rows.columnCount(); c++) {
      DataType t = rows.type(c);
      schemas.add(
          new MeasurementSchema(
              rows.name(c),
              TsFileCheck.tsType(t),
              TSEncoding.valueOf(t.encoding().name()),
              CompressionType.UNCOMPRESSED));
    }
    try (TsFileWriter w = new TsFileWriter(f)) {
      w.registerAlignedTimeseries(new Path(rows.device), schemas);
      Tablet tablet = new Tablet(rows.device, schemas, Math.max(1, rows.size()));
      for (int r = 0; r < rows.size(); r++) {
        tablet.addTimestamp(r, rows.times.get(r));
        for (int c = 1; c <= rows.columnCount(); c++) {
          Object v = rows.value(r, c);
          if (v != null) {
            tablet.addValue(rows.name(c), r, v);
          }
        }
      }
      w.writeAligned(tablet);
    }
    return f;
  }
}
