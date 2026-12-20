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
import org.apache.tsfile.common.constant.TsFileConstant;
import org.apache.tsfile.file.MetaMarker;
import org.apache.tsfile.file.header.ChunkHeader;
import org.apache.tsfile.file.metadata.ChunkMetadata;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.TimeseriesMetadata;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.file.metadata.statistics.Statistics;
import org.apache.tsfile.read.TsFileCheckStatus;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.common.Chunk;
import org.apache.tsfile.read.common.Path;
import org.apache.tsfile.write.TsFileWriter;
import org.apache.tsfile.write.record.TSRecord;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.apache.tsfile.write.writer.TsFileIOWriter;

import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;

/**
 * Files from the writer survive the page-append merge that TsFile and databases use to combine
 * chunks of the same series: the merged file passes the self-check and the chunk and page
 * statistics check, and holds the samples of both files.
 */
public class MergeCompatibilityTest {

  private static final String DEVICE = "root.plc.d1";

  @Test
  public void singleSeriesPerType() throws Exception {
    for (DataType type : DataType.values()) {
      Samples first = series(type, 0, 40);
      Samples second = series(type, 40, 40);
      File a = singleFile("merge-" + type + "-a", type, first);
      File b = singleFile("merge-" + type + "-b", type, second);
      File merged = new File(TestFiles.DIR, "merge-" + type + "-merged.tsfile");
      merge(a, b, merged, List.of("temp"));
      checkMerged(merged, List.of("temp"));
      Samples expected = series(type, 0, 80);
      TsFileCheck.assertSame(
          "merged " + type, expected, TsFileCheck.readQuery(merged, DEVICE, "temp", type));
    }
  }

  @Test
  public void alignedColumns() throws Exception {
    List<AlignedDefinition.Column> columns = new ArrayList<>();
    for (DataType t : DataType.values()) {
      columns.add(new AlignedDefinition.Column("v_" + StPatterns.lower(t), t));
    }
    Rows first = rows(columns, 0, 30);
    Rows second = rows(columns, 30, 30);
    File a = alignedFile("merge-aligned-a", first);
    File b = alignedFile("merge-aligned-b", second);
    File merged = new File(TestFiles.DIR, "merge-aligned-merged.tsfile");
    List<String> names = new ArrayList<>();
    names.add("");
    for (AlignedDefinition.Column c : columns) {
      names.add(c.name());
    }
    merge(a, b, merged, names);
    checkMerged(merged, names);
    checkAligned(merged, rows(columns, 0, 60));
  }

  /** The merge procedure itself is sound: files of the standard writer pass it. */
  @Test
  public void standardWriterFilesPassTheSameMerge() throws Exception {
    for (DataType type : DataType.values()) {
      File a = standardFile("merge-" + type + "-a-standard", type, series(type, 0, 40));
      File b = standardFile("merge-" + type + "-b-standard", type, series(type, 40, 40));
      File merged = new File(TestFiles.DIR, "merge-" + type + "-merged-standard.tsfile");
      merge(a, b, merged, List.of("temp"));
      checkMerged(merged, List.of("temp"));
    }
    List<AlignedDefinition.Column> columns = new ArrayList<>();
    List<String> names = new ArrayList<>();
    names.add("");
    for (DataType t : DataType.values()) {
      columns.add(new AlignedDefinition.Column("v_" + StPatterns.lower(t), t));
      names.add("v_" + StPatterns.lower(t));
    }
    File a = AlignedCheck.writeStandard("merge-aligned-a", rows(columns, 0, 30));
    File b = AlignedCheck.writeStandard("merge-aligned-b", rows(columns, 30, 30));
    File merged = new File(TestFiles.DIR, "merge-aligned-merged-standard.tsfile");
    merge(a, b, merged, names);
    checkMerged(merged, names);
    checkAligned(merged, rows(columns, 0, 60));
  }

  private static File standardFile(String name, DataType type, Samples samples) throws Exception {
    File f = new File(TestFiles.DIR, name + ".tsfile");
    f.getParentFile().mkdirs();
    if (f.exists() && !f.delete()) {
      throw new IOException("Cannot delete " + f);
    }
    try (TsFileWriter w = new TsFileWriter(f)) {
      w.registerTimeseries(
          new Path(DEVICE),
          new MeasurementSchema(
              "temp",
              TsFileCheck.tsType(type),
              TSEncoding.valueOf(type.encoding().name()),
              CompressionType.UNCOMPRESSED));
      for (int i = 0; i < samples.size(); i++) {
        TSRecord r = new TSRecord(DEVICE, samples.times.get(i));
        Object v = samples.values.get(i);
        if (v instanceof Boolean) {
          r.addPoint("temp", (boolean) (Boolean) v);
        } else if (v instanceof Integer) {
          r.addPoint("temp", (int) (Integer) v);
        } else if (v instanceof Long) {
          r.addPoint("temp", (long) (Long) v);
        } else if (v instanceof Float) {
          r.addPoint("temp", (float) (Float) v);
        } else {
          r.addPoint("temp", (double) (Double) v);
        }
        w.writeRecord(r);
      }
    }
    return f;
  }

  private static Samples series(DataType type, int from, int n) {
    Samples s = new Samples(type);
    for (int i = from; i < from + n; i++) {
      s.add(1000L + 100L * i, Samples.value(type, Math.sin(i * 0.3) * 50));
    }
    return s;
  }

  private static Rows rows(List<AlignedDefinition.Column> columns, int from, int n) {
    Rows rows = new Rows(DEVICE, columns);
    for (int i = from; i < from + n; i++) {
      Object[] v = new Object[columns.size()];
      for (int c = 0; c < v.length; c++) {
        // every third value of every other column missing
        v[c] =
            (c % 2 == 1 && i % 3 == 0)
                ? null
                : Samples.value(columns.get(c).dataType(), Math.cos(i * 0.2 + c) * 40);
      }
      rows.add(1000L + 100L * i, v);
    }
    return rows;
  }

  private static File singleFile(String name, DataType type, Samples samples) throws IOException {
    byte[] block = new byte[16384];
    SeriesBlock series = new SeriesBlock(block, new SeriesDefinition(DEVICE, "temp", type));
    for (int i = 0; i < samples.size(); i++) {
      assertEquals(
          AppendResult.OK, Samples.append(series, samples.times.get(i), samples.values.get(i)));
    }
    assertEquals(PrepareResult.READY, series.prepare());
    return TestFiles.write(name, block, series);
  }

  private static File alignedFile(String name, Rows rows) throws IOException {
    byte[] block = new byte[32768];
    AlignedBlock aligned = new AlignedBlock(block, rows.definition());
    rows.appendTo(aligned);
    assertEquals(PrepareResult.READY, aligned.prepare());
    return TestFiles.write(name, TestFiles.message(block, aligned));
  }

  /** Merges the chunks of {@code b} after those of {@code a}, measurement by measurement. */
  @SuppressWarnings({"rawtypes", "unchecked"})
  private static void merge(File a, File b, File merged, List<String> measurements)
      throws IOException {
    try (TsFileSequenceReader ra = new TsFileSequenceReader(a.getPath());
        TsFileSequenceReader rb = new TsFileSequenceReader(b.getPath());
        TsFileIOWriter writer = new TsFileIOWriter(merged)) {
      IDeviceID device = ra.getAllDevices().get(0);
      writer.startChunkGroup(device);
      for (String m : measurements) {
        ChunkMetadata ma = ra.getChunkMetadataList(device, m, false).get(0);
        ChunkMetadata mb = rb.getChunkMetadataList(device, m, false).get(0);
        Chunk ca = ra.readMemChunk(ma);
        Chunk cb = rb.readMemChunk(mb);
        // the merge rewrites the header type to CHUNK_HEADER and drops the aligned marks
        byte mask = (byte) (ca.getHeader().getChunkType() & 0xC0);
        ca.mergeChunkByAppendPage(cb);
        ca.getHeader().setChunkType((byte) (MetaMarker.CHUNK_HEADER | mask));
        Statistics stats = Statistics.getStatsByType(ma.getDataType());
        stats.mergeStatistics(ma.getStatistics());
        stats.mergeStatistics(mb.getStatistics());
        ChunkMetadata meta =
            new ChunkMetadata(
                m,
                ma.getDataType(),
                ca.getHeader().getEncodingType(),
                ca.getHeader().getCompressionType(),
                0,
                stats);
        meta.setMask(mask);
        writer.writeChunk(ca, meta);
      }
      writer.endChunkGroup();
      writer.endFile();
    }
  }

  /**
   * A merged aligned file: every chunk keeps its aligned mark (time {@code 0x80}, values {@code
   * 0x40}) in its header, walked marker by marker as the {@code TsFileSequenceRead} example does,
   * and in the timeseries metadata after reopening; all rows, including the missing values, are
   * read back by the sequential and the query reader.
   */
  private static void checkAligned(File merged, Rows expected) throws IOException {
    try (TsFileSequenceReader reader = new TsFileSequenceReader(merged.getPath())) {
      reader.position((long) TSFileConfig.MAGIC_STRING.getBytes().length + 1);
      int chunks = 0;
      byte marker;
      while ((marker = reader.readMarker()) != MetaMarker.SEPARATOR) {
        if (marker == MetaMarker.CHUNK_GROUP_HEADER) {
          reader.readChunkGroupHeader();
          continue;
        }
        ChunkHeader header = reader.readChunkHeader(marker);
        int expectedMask =
            header.getMeasurementID().isEmpty()
                ? (TsFileConstant.TIME_COLUMN_MASK & 0xFF)
                : (TsFileConstant.VALUE_COLUMN_MASK & 0xFF);
        assertEquals(
            "aligned mark of chunk '" + header.getMeasurementID() + "' in " + merged.getName(),
            expectedMask,
            header.getChunkType() & 0xC0);
        reader.position(reader.position() + header.getDataSize());
        chunks++;
      }
      assertEquals("chunks in " + merged.getName(), expected.columns.size() + 1, chunks);
      IDeviceID device = reader.getAllDevices().get(0);
      int seen = 0;
      for (TimeseriesMetadata tm : reader.getDeviceTimeseriesMetadata(device)) {
        String m = tm.getMeasurementId();
        assertEquals(
            "metadata mark of '" + m + "' in " + merged.getName(),
            m.isEmpty()
                ? (TsFileConstant.TIME_COLUMN_MASK & 0xFF)
                : (TsFileConstant.VALUE_COLUMN_MASK & 0xFF),
            tm.getTimeSeriesMetadataType() & 0xC0);
        seen++;
      }
      assertEquals("timeseries metadata in " + merged.getName(), expected.columns.size() + 1, seen);
    }
    // rows only: the statistics of a merged chunk are the sums of both inputs' statistics, which
    // can differ in the last bit from a sum over all rows; checkMerged checks them against the
    // pages
    AlignedCheck.assertSameRows(
        "sequential reader", expected, AlignedCheck.readSequential(merged, expected));
    AlignedCheck.assertSameRows("query reader", expected, AlignedCheck.readQuery(merged, expected));
  }

  private static void checkMerged(File merged, List<String> measurements) throws IOException {
    assertEquals(
        "selfCheck of " + merged.getName(),
        TsFileCheckStatus.COMPLETE_FILE,
        TsFileCheck.selfCheck(merged));
    try (TsFileSequenceReader reader = new TsFileSequenceReader(merged.getPath())) {
      IDeviceID device = reader.getAllDevices().get(0);
      for (String m : measurements) {
        for (ChunkMetadata cm : reader.getChunkMetadataList(device, m, false)) {
          assertEquals(
              "chunk and page statistics of '" + m + "' in " + merged.getName(),
              TsFileCheckStatus.COMPLETE_FILE,
              reader.checkChunkAndPagesStatistics(cm));
        }
      }
    }
  }
}
