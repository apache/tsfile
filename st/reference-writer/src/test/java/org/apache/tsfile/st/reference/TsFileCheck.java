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
import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.encoding.decoder.Decoder;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.MetaMarker;
import org.apache.tsfile.file.header.ChunkHeader;
import org.apache.tsfile.file.header.PageHeader;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.TimeseriesMetadata;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.file.metadata.statistics.Statistics;
import org.apache.tsfile.read.TsFileCheckStatus;
import org.apache.tsfile.read.TsFileReader;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.common.BatchData;
import org.apache.tsfile.read.common.Field;
import org.apache.tsfile.read.common.Path;
import org.apache.tsfile.read.common.RowRecord;
import org.apache.tsfile.read.expression.QueryExpression;
import org.apache.tsfile.read.query.dataset.QueryDataSet;
import org.apache.tsfile.read.reader.page.PageReader;
import org.apache.tsfile.write.schema.Schema;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Locale;
import java.util.Map;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;

/** Reads a file with the standard readers and compares it with the samples written. */
final class TsFileCheck {

  private TsFileCheck() {}

  static TSDataType tsType(DataType type) {
    return TSDataType.valueOf(type.name());
  }

  /** All checks: sequential scan, query reader, self-check, statistics. */
  static void verify(File file, String device, String measurement, Samples expected)
      throws IOException {
    Samples sequential = readSequential(file, expected.type);
    assertSame("sequential reader", expected, sequential);
    Samples query = readQuery(file, device, measurement, expected.type);
    assertSame("query reader", expected, query);
    assertEquals("selfCheck", TsFileCheckStatus.COMPLETE_FILE, selfCheck(file));
    assertStatistics(file, device, measurement, expected);
  }

  static void assertSame(String reader, Samples expected, Samples actual) {
    assertEquals(reader + ": number of samples", expected.size(), actual.size());
    for (int i = 0; i < expected.size(); i++) {
      assertEquals(reader + ": time " + i, expected.times.get(i), actual.times.get(i));
      Object e = expected.values.get(i);
      Object a = actual.values.get(i);
      if (e instanceof Float) {
        assertEquals(
            reader + ": value " + i,
            Float.floatToRawIntBits((Float) e),
            Float.floatToRawIntBits((Float) a));
      } else if (e instanceof Double) {
        assertEquals(
            reader + ": value " + i,
            Double.doubleToRawLongBits((Double) e),
            Double.doubleToRawLongBits((Double) a));
      } else {
        assertEquals(reader + ": value " + i, e, a);
      }
    }
  }

  /** Sequential scan from the file header, like the TsFileSequenceRead example. */
  static Samples readSequential(File file, DataType type) throws IOException {
    Samples result = new Samples(type);
    try (TsFileSequenceReader reader = new TsFileSequenceReader(file.getPath())) {
      reader.position((long) TSFileConfig.MAGIC_STRING.getBytes().length + 1);
      byte marker;
      while ((marker = reader.readMarker()) != MetaMarker.SEPARATOR) {
        switch (marker) {
          case MetaMarker.CHUNK_GROUP_HEADER:
            reader.readChunkGroupHeader();
            break;
          case MetaMarker.ONLY_ONE_PAGE_CHUNK_HEADER:
            ChunkHeader header = reader.readChunkHeader(marker);
            assertEquals(tsType(type), header.getDataType());
            Decoder timeDecoder =
                Decoder.getDecoderByType(
                    TSEncoding.valueOf(TSFileDescriptor.getInstance().getConfig().getTimeEncoder()),
                    TSDataType.INT64);
            Decoder valueDecoder =
                Decoder.getDecoderByType(header.getEncodingType(), header.getDataType());
            PageHeader pageHeader = reader.readPageHeader(header.getDataType(), false);
            // one-page chunk: no page statistics, sizes are the padded uvarint3 fields
            ByteBuffer pageData = reader.readPage(pageHeader, header.getCompressionType());
            BatchData batch =
                new PageReader(pageData, header.getDataType(), valueDecoder, timeDecoder)
                    .getAllSatisfiedPageData();
            while (batch.hasCurrent()) {
              result.add(batch.currentTime(), batch.currentValue());
              batch.next();
            }
            break;
          default:
            throw new AssertionError("Unexpected marker " + marker + " at " + reader.position());
        }
      }
    }
    return result;
  }

  /** Query through the metadata index with {@link TsFileReader}. */
  static Samples readQuery(File file, String device, String measurement, DataType type)
      throws IOException {
    Samples result = new Samples(type);
    try (TsFileSequenceReader seq = new TsFileSequenceReader(file.getPath());
        TsFileReader reader = new TsFileReader(seq)) {
      QueryExpression q =
          QueryExpression.create(
              Collections.singletonList(new Path(device, measurement, true)), null);
      QueryDataSet ds = reader.query(q);
      while (ds.hasNext()) {
        RowRecord row = ds.next();
        Field f = row.getFields().get(0);
        result.add(row.getTimestamp(), f.getObjectValue(f.getDataType()));
      }
    }
    return result;
  }

  static long selfCheck(File file) throws IOException {
    try (TsFileSequenceReader reader = new TsFileSequenceReader(file.getPath())) {
      return reader.selfCheck(new Schema(), new ArrayList<>(), false);
    }
  }

  /** The tail's statistics equal those the standard writer computes for the same samples. */
  static void assertStatistics(File file, String device, String measurement, Samples expected)
      throws IOException {
    Statistics<?> want = Statistics.getStatsByType(tsType(expected.type));
    for (int i = 0; i < expected.size(); i++) {
      update(want, expected.times.get(i), expected.values.get(i));
    }
    try (TsFileSequenceReader reader = new TsFileSequenceReader(file.getPath())) {
      IDeviceID id = IDeviceID.Factory.DEFAULT_FACTORY.create(device);
      Map<String, TimeseriesMetadata> meta = reader.readDeviceMetadata(id);
      TimeseriesMetadata tm = meta.get(measurement);
      assertNotNull("timeseries metadata of " + device + "." + measurement, tm);
      assertArrayEquals("statistics", serialize(want), serialize(tm.getStatistics()));
    }
  }

  static void update(Statistics<?> s, long t, Object v) {
    if (v instanceof Boolean) {
      s.update(t, (boolean) (Boolean) v);
    } else if (v instanceof Integer) {
      s.update(t, (int) (Integer) v);
    } else if (v instanceof Long) {
      s.update(t, (long) (Long) v);
    } else if (v instanceof Float) {
      s.update(t, (float) (Float) v);
    } else {
      s.update(t, (double) (Double) v);
    }
  }

  static byte[] serialize(Statistics<?> s) throws IOException {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    s.serialize(out);
    return out.toByteArray();
  }

  static String hex(byte[] b) {
    StringBuilder sb = new StringBuilder();
    for (byte x : b) {
      sb.append(String.format(Locale.ROOT, "%02x ", x));
    }
    return sb.toString().trim();
  }

  static String hex(byte[] b, int from, int to) {
    return hex(Arrays.copyOfRange(b, from, to));
  }
}
