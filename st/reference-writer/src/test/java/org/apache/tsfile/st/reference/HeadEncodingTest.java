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

import org.apache.tsfile.read.TsFileCheckStatus;

import org.junit.Test;

import java.io.File;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * The size fields of every head are in the shortest varint form, as the standard writer writes
 * them, and the head ends where the recorded data starts: the message starts later by the bytes the
 * shorter fields save.
 */
public class HeadEncodingTest {

  private static final String DEVICE = "root.plc.d1";

  /** Reads a message and checks its varints; collects the size fields' savings. */
  private static final class Parser {
    final byte[] m;
    int pos;
    int saving;

    Parser(byte[] message) {
      this.m = message;
    }

    int sizeField(String what) {
      int value = 0;
      int shift = 0;
      int start = pos;
      int b;
      do {
        b = m[pos++] & 0xFF;
        value |= (b & 0x7F) << shift;
        shift += 7;
      } while ((b & 0x80) != 0);
      int used = pos - start;
      assertEquals(what + " " + value + " in shortest form", ByteWriter.uvarintSize(value), used);
      saving += 3 - used;
      return value;
    }

    void skip(int n) {
      pos += n;
    }

    void zstr() {
      pos += 1 + ((m[pos] & 0xFF) >>> 1);
    }

    /** Magic, version, chunk group marker, device id. */
    void fileStart() {
      assertArrayEquals(Layout.MAGIC, Arrays.copyOf(m, 6));
      pos = 8;
      int segments = m[pos++];
      for (int i = 0; i < segments; i++) {
        zstr();
      }
    }
  }

  /** Single-series: fields 7, 10, 11, 12; returns the head length in the message. */
  private static int checkSingle(byte[] block, SeriesBlock series) {
    byte[] message = TestFiles.message(block, series);
    Parser p = new Parser(message);
    p.fileStart();
    p.skip(1); // chunk header marker
    p.zstr();
    int chunkData = p.sizeField("chunk data size");
    p.skip(3); // type, compression, encoding
    int dataStart = p.pos;
    int pageU = p.sizeField("page uncompressed size");
    int pageC = p.sizeField("page compressed size");
    assertEquals(pageU, pageC);
    int pageStart = p.pos;
    int timeLength = p.sizeField("time stream length");
    int head = p.pos;
    assertEquals("chunk data size", pageStart - dataStart + pageU, chunkData);
    assertTrue("time stream inside the page", p.pos - pageStart + timeLength <= pageU);
    Segment first = series.messageSegments()[0];
    assertEquals("message starts after the saving", p.saving, first.start());
    assertEquals(
        "head ends where the time stream starts", series.headerSize(), first.start() + head);
    return head;
  }

  /** Aligned: time chunk and every value chunk, walking the chunks by their data sizes. */
  private static void checkAligned(byte[] block, AlignedBlock aligned, int columns) {
    byte[] message = TestFiles.message(block, aligned);
    Parser p = new Parser(message);
    p.fileStart();
    assertEquals(0x85, message[p.pos++] & 0xFF);
    p.zstr();
    int chunkData = p.sizeField("time chunk data size");
    p.skip(3);
    int dataStart = p.pos;
    int pageU = p.sizeField("time page uncompressed size");
    assertEquals(pageU, p.sizeField("time page compressed size"));
    assertEquals("time chunk data size", p.pos - dataStart + pageU, chunkData);
    Segment[] segments = aligned.messageSegments();
    assertEquals("message starts after the saving", p.saving, segments[0].start());
    assertEquals(
        "time chunk head ends where the time stream starts",
        aligned.areas().headerEnd(),
        segments[0].start() + p.pos);
    p.skip(pageU);
    for (int c = 1; c <= columns; c++) {
      int headPos = p.pos;
      p.saving = 0;
      assertEquals(0x45, message[p.pos++] & 0xFF);
      p.zstr();
      int data = p.sizeField("value chunk data size of column " + c);
      p.skip(3);
      if (data > 0) {
        int ds = p.pos;
        int u = p.sizeField("value page uncompressed size of column " + c);
        assertEquals(u, p.sizeField("value page compressed size of column " + c));
        assertEquals("value chunk data size of column " + c, p.pos - ds + u, data);
        p.skip(u);
      }
      assertTrue(
          "column " + c + " head segment found", headSegment(segments, aligned, c, p.saving));
      assertTrue(headPos < p.pos);
    }
  }

  private static boolean headSegment(Segment[] segments, AlignedBlock aligned, int c, int saving) {
    int start = aligned.areas().headStart(c) + saving;
    for (Segment s : segments) {
      if (s.start() == start) {
        return true;
      }
    }
    return false;
  }

  private static SeriesBlock record(byte[] block, DataType type, int n) {
    SeriesBlock series = new SeriesBlock(block, new SeriesDefinition(DEVICE, "temp", type));
    for (int i = 0; i < n; i++) {
      AppendResult r =
          Samples.append(series, 1000L + 7L * i * i, Samples.value(type, Math.sin(i) * 1e6));
      if (r != AppendResult.OK) {
        return null;
      }
    }
    assertEquals(PrepareResult.READY, series.prepare());
    return series;
  }

  @Test
  public void singleSeriesAllTypes() {
    for (DataType type : DataType.values()) {
      byte[] block = new byte[4096];
      checkSingle(block, record(block, type, 3));
    }
  }

  /** Page sizes across 127/128 and 16383/16384: the field length changes, the head follows. */
  @Test
  public void singleSeriesAcrossLengthBoundaries() throws Exception {
    byte[] block = new byte[65536];
    boolean below128 = false;
    boolean from128 = false;
    boolean below16384 = false;
    boolean from16384 = false;
    for (int n = 1; n < 6000 && !from16384; n++) {
      SeriesBlock series = record(block, DataType.INT64, n);
      if (series == null) {
        break;
      }
      checkSingle(block, series);
      int pageU = series.messageLength(); // upper bound of the page size
      int page = pageSize(TestFiles.message(block, series));
      below128 |= page < 128;
      from128 |= page >= 128 && page < 256;
      below16384 |= page >= 16000 && page < 16384;
      from16384 |= page >= 16384;
      assertTrue(page < pageU);
      if (n == 3 || page == 128 || page == 16384) {
        File f = TestFiles.write("head-int64-" + n, block, series);
        assertEquals(TsFileCheckStatus.COMPLETE_FILE, TsFileCheck.selfCheck(f));
      }
    }
    assertTrue("page sizes below 128 seen", below128);
    assertTrue("page sizes from 128 seen", from128);
    assertTrue("page sizes just below 16384 seen", below16384);
    assertTrue("page sizes from 16384 seen", from16384);
  }

  private static int pageSize(byte[] message) {
    Parser p = new Parser(message);
    p.fileStart();
    p.skip(1);
    p.zstr();
    p.sizeField("chunk data size");
    p.skip(3);
    return p.sizeField("page size");
  }

  @Test
  public void alignedWithGapsAndEmptyColumn() {
    List<AlignedDefinition.Column> columns = new ArrayList<>();
    for (DataType t : DataType.values()) {
      columns.add(new AlignedDefinition.Column("v_" + t.name().toLowerCase(), t));
    }
    columns.add(new AlignedDefinition.Column("never", DataType.DOUBLE));
    for (int n : new int[] {1, 3, 20, 200}) {
      Rows rows = new Rows(DEVICE, columns);
      for (int i = 0; i < n; i++) {
        Object[] v = new Object[columns.size()];
        for (int c = 0; c < columns.size() - 1; c++) {
          v[c] = (c == 1 && i % 2 == 0) ? null : Samples.value(columns.get(c).dataType(), i * 1.5);
        }
        rows.add(1000L + 10L * i, v);
      }
      byte[] block = new byte[65536];
      AlignedBlock aligned = new AlignedBlock(block, rows.definition());
      rows.appendTo(aligned);
      assertEquals(PrepareResult.READY, aligned.prepare());
      checkAligned(block, aligned, columns.size());
    }
  }

  /** A failed delivery keeps the bytes and segments; preparing is not repeated. */
  @Test
  public void unlockKeepsBytesAndSegments() {
    byte[] block = new byte[4096];
    SeriesBlock series = record(block, DataType.DOUBLE, 50);
    byte[] before = TestFiles.message(block, series);
    String segmentsBefore = Arrays.toString(series.messageSegments());
    series.lock();
    series.unlock();
    assertArrayEquals(before, TestFiles.message(block, series));
    assertEquals(segmentsBefore, Arrays.toString(series.messageSegments()));
    series.lock();
    assertArrayEquals(before, TestFiles.message(block, series));
  }

  /** After release a second, differently sized recording gets its own correct head. */
  @Test
  public void secondRecordingAfterRelease() throws Exception {
    byte[] block = new byte[65536];
    SeriesBlock series = record(block, DataType.INT64, 2000);
    checkSingle(block, series);
    series.lock();
    series.release();
    Samples small = new Samples(DataType.INT64);
    for (int i = 0; i < 3; i++) {
      small.add(5000L + i, (long) i);
      assertEquals(AppendResult.OK, Samples.append(series, 5000L + i, (long) i));
    }
    assertEquals(PrepareResult.READY, series.prepare());
    checkSingle(block, series);
    File f = TestFiles.write("head-second-recording", block, series);
    TsFileCheck.verify(f, DEVICE, "temp", small);
  }
}
