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

import org.apache.tsfile.file.metadata.statistics.Statistics;

import org.junit.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * The FLOAT and DOUBLE statistics bytes in a message are exactly those the standard writer
 * serialises for the same samples, also for negative zero and NaNs with any bit pattern. The bytes
 * are taken from the message as written, not after reading and serialising them again.
 */
public class StatisticsBytesTest {

  private static final String DEVICE = "root.plc.d1";

  private static List<Object[]> cases(DataType type) {
    List<Object[]> list = new ArrayList<>();
    if (type == DataType.DOUBLE) {
      list.add(new Object[] {-0.0});
      list.add(new Object[] {-0.0, -0.0});
      list.add(new Object[] {0.0, -0.0});
      list.add(new Object[] {-0.0, 0.0});
      list.add(new Object[] {Double.longBitsToDouble(0x7FF0000000000001L)});
      list.add(new Object[] {1.5, Double.longBitsToDouble(0xFFF8000000000123L), 2.5});
    } else {
      list.add(new Object[] {-0.0f});
      list.add(new Object[] {-0.0f, -0.0f});
      list.add(new Object[] {0.0f, -0.0f});
      list.add(new Object[] {-0.0f, 0.0f});
      list.add(new Object[] {Float.intBitsToFloat(0x7F800001)});
      list.add(new Object[] {1.5f, Float.intBitsToFloat(0xFFC00123), 2.5f});
    }
    return list;
  }

  /** The standard writer's statistics bytes for the samples at 1000, 1001, ... */
  private static byte[] standard(DataType type, Object[] values) throws IOException {
    Statistics<?> s = Statistics.getStatsByType(TsFileCheck.tsType(type));
    for (int i = 0; i < values.length; i++) {
      TsFileCheck.update(s, 1000L + i, values[i]);
    }
    return TsFileCheck.serialize(s);
  }

  private static int indexOf(byte[] haystack, byte[] needle) {
    outer:
    for (int i = 0; i + needle.length <= haystack.length; i++) {
      for (int j = 0; j < needle.length; j++) {
        if (haystack[i + j] != needle[j]) {
          continue outer;
        }
      }
      return i;
    }
    return -1;
  }

  @Test
  public void singleSeries() throws IOException {
    for (DataType type : new DataType[] {DataType.FLOAT, DataType.DOUBLE}) {
      for (Object[] values : cases(type)) {
        byte[] block = new byte[2048];
        SeriesBlock series = new SeriesBlock(block, new SeriesDefinition(DEVICE, "temp", type));
        for (int i = 0; i < values.length; i++) {
          assertEquals(AppendResult.OK, Samples.append(series, 1000L + i, values[i]));
        }
        assertEquals(PrepareResult.READY, series.prepare());
        byte[] want = standard(type, values);
        byte[] message = TestFiles.message(block, series);
        assertTrue(
            type + " " + describe(values) + ": statistics " + TsFileCheck.hex(want),
            indexOf(message, want) >= 0);
      }
    }
  }

  @Test
  public void alignedColumns() throws IOException {
    List<AlignedDefinition.Column> columns = new ArrayList<>();
    columns.add(new AlignedDefinition.Column("f", DataType.FLOAT));
    columns.add(new AlignedDefinition.Column("d", DataType.DOUBLE));
    List<Object[]> floats = cases(DataType.FLOAT);
    List<Object[]> doubles = cases(DataType.DOUBLE);
    for (int k = 0; k < floats.size(); k++) {
      Object[] f = floats.get(k);
      Object[] d = doubles.get(k);
      Rows rows = new Rows(DEVICE, columns);
      for (int i = 0; i < f.length; i++) {
        rows.add(1000L + i, f[i], d[i]);
      }
      byte[] block = new byte[4096];
      AlignedBlock aligned = new AlignedBlock(block, rows.definition());
      rows.appendTo(aligned);
      assertEquals(PrepareResult.READY, aligned.prepare());
      byte[] message = TestFiles.message(block, aligned);
      byte[] wantF = standard(DataType.FLOAT, f);
      byte[] wantD = standard(DataType.DOUBLE, d);
      assertTrue("FLOAT column " + describe(f), indexOf(message, wantF) >= 0);
      assertTrue("DOUBLE column " + describe(d), indexOf(message, wantD) >= 0);
    }
  }

  private static String describe(Object[] values) {
    StringBuilder b = new StringBuilder("[");
    for (Object v : values) {
      if (v instanceof Float) {
        b.append(String.format(Locale.ROOT, "0x%08X ", Float.floatToRawIntBits((Float) v)));
      } else {
        b.append(String.format(Locale.ROOT, "0x%016X ", Double.doubleToRawLongBits((Double) v)));
      }
    }
    return b.append(']').toString();
  }
}
