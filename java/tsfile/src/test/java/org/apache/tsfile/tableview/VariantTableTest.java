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

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.exception.write.ConflictDataTypeException;
import org.apache.tsfile.exception.write.WriteProcessException;
import org.apache.tsfile.file.metadata.TableSchema;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.v4.TsFileReaderBuilder;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.write.TsFileWriter;
import org.apache.tsfile.write.record.TSRecord;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.record.datapoint.DataPoint;
import org.apache.tsfile.write.v4.TsFileWriterBuilder;
import org.apache.tsfile.write.writer.RestorableTsFileIOWriter;

import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.StandardOpenOption;
import java.time.LocalDate;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

import static java.util.Map.entry;
import static org.apache.tsfile.enums.ColumnCategory.FIELD;
import static org.apache.tsfile.enums.ColumnCategory.TAG;
import static org.junit.Assert.assertEquals;

public class VariantTableTest {

  @Rule public TemporaryFolder folder = new TemporaryFolder();

  private record Reading(TSDataType type, Object value) {}

  private static final Map<String, Reading> DEVICE_READINGS =
      Map.ofEntries(
          entry("door_switch", new Reading(TSDataType.BOOLEAN, true)),
          entry("freezer_probe", new Reading(TSDataType.INT32, -31)),
          entry("pulse_counter", new Reading(TSDataType.INT64, 1L << 42)),
          entry("tilt_sensor", new Reading(TSDataType.FLOAT, -2.25f)),
          entry("thermometer", new Reading(TSDataType.DOUBLE, 12.5d)),
          entry("date_display", new Reading(TSDataType.DATE, LocalDate.of(2024, 2, 29))),
          entry("station_clock", new Reading(TSDataType.TIMESTAMP, 1709164800123L)),
          entry(
              "label_reader",
              new Reading(TSDataType.STRING, new Binary("传感器", StandardCharsets.UTF_8))),
          entry(
              "serial_reader",
              new Reading(TSDataType.TEXT, new Binary(new byte[] {(byte) 0xff, 0x21}))),
          entry(
              "packet_recorder",
              new Reading(TSDataType.BLOB, new Binary(new byte[] {0, (byte) 0xfe}))),
          // EOF flag, offset, and payload of an OBJECT fragment.
          entry(
              "camera",
              new Reading(
                  TSDataType.OBJECT,
                  new Binary(
                      ByteBuffer.allocate(10).put((byte) 1).putLong(0).put((byte) 42).array()))));

  @Test
  public void testDeclaredVariantAcrossDevices() throws Exception {
    File file = folder.newFile("aligned.tsfile");
    TableSchema schema = variantSchema();
    schema.setUpdatable(true);
    try (var writer = new TsFileWriterBuilder().file(file).tableSchema(schema).build()) {
      for (var device : DEVICE_READINGS.entrySet()) {
        writer.write(
            singleField(
                device.getKey(), 1, "s1", device.getValue().type(), device.getValue().value()));
      }
      Tablet conflict = singleField("thermometer", 2, "s1", TSDataType.BOOLEAN, true);
      Assert.assertThrows(ConflictDataTypeException.class, () -> writer.write(conflict));
    }
    assertAllTypes(file);
  }

  @Test
  public void testNonAlignedVariantAcrossDevices() throws Exception {
    File file = folder.newFile("nonaligned.tsfile");
    try (TsFileWriter writer = new TsFileWriter(file)) {
      writer.registerTableSchema(variantSchema());
      writer.setTableWriteAligned(false);
      for (var device : DEVICE_READINGS.entrySet()) {
        writer.writeTable(
            singleField(
                device.getKey(), 1, "S1", device.getValue().type(), device.getValue().value()));
      }
    }
    assertAllTypes(file);
  }

  @Test
  public void testSparseVariantAfterFlush() throws Exception {
    File file = folder.newFile("sparse.tsfile");
    try (TsFileWriter writer = new TsFileWriter(file)) {
      writer.registerTableSchema(variantSchema());
      writer.writeTable(singleField("a", 1, "s1", TSDataType.DOUBLE, null));
      writer.flush();
      Tablet late = singleField("a", 2, "later", TSDataType.INT32, 7);
      Assert.assertThrows(WriteProcessException.class, () -> writer.writeTable(late));
      writer.writeTable(singleField("a", 2, "s1", TSDataType.DOUBLE, 12.5d));
    }
    try (var reader = new TsFileReaderBuilder().file(file).build();
        var result = reader.query("t1", List.of("s1", "later"), 0, 10)) {
      var records = result.iterator();
      var first = records.next();
      assertEquals(1L, first.time);
      Assert.assertNull(first.dataPointList.get(0));
      var second = records.next();
      assertEquals(2L, second.time);
      assertEquals(TSDataType.DOUBLE, second.dataPointList.get(0).getType());
      assertEquals(12.5, second.dataPointList.get(0).getValue());
      Assert.assertNull(second.dataPointList.get(1));
      Assert.assertFalse(records.hasNext());
    }
    try (var reader = new TsFileReaderBuilder().file(file).build();
        var result = reader.query("t1", List.of("later"), 0, 10)) {
      for (long time : List.of(1L, 2L)) {
        Assert.assertTrue(result.next());
        assertEquals(time, result.getLong(1));
        Assert.assertTrue(result.isNull("later"));
      }
      Assert.assertFalse(result.next());
    }
  }

  @Test
  public void testResumeFieldAfterFlushingOnlyItsSibling() throws Exception {
    for (boolean aligned : List.of(true, false)) {
      File file = folder.newFile("resume-field-" + aligned + ".tsfile");
      try (TsFileWriter writer = new TsFileWriter(file)) {
        writer.registerTableSchema(variantSchema());
        writer.setTableWriteAligned(aligned);
        writer.writeTable(singleField("a", 1, "s1", TSDataType.INT32, 10));
        writer.writeTable(singleField("a", 2, "later", TSDataType.DOUBLE, 2.5d));
        writer.flush();
        writer.writeTable(singleField("a", 3, "later", TSDataType.DOUBLE, 3.5d));
        writer.flush();
        Tablet conflict = singleField("a", 4, "s1", TSDataType.BOOLEAN, false);
        Assert.assertThrows(ConflictDataTypeException.class, () -> writer.writeTable(conflict));
        writer.writeTable(singleField("a", 4, "s1", TSDataType.INT32, 40));
      }
      try (var reader = new TsFileReaderBuilder().file(file).build();
          var rows = reader.query("t1", List.of("id", "s1", "later"), 0, 10)) {
        var records = rows.iterator();
        assertRow(records, "a", 1, 10, null);
        assertRow(records, "a", 2, null, 2.5);
        assertRow(records, "a", 3, null, 3.5);
        assertRow(records, "a", 4, 40, null);
        Assert.assertFalse(records.hasNext());
      }
    }
  }

  @Test
  public void testRecoverAlignedVariant() throws Exception {
    assertRecoveredWrites(true);
  }

  @Test
  public void testRecoverNonAlignedVariant() throws Exception {
    assertRecoveredWrites(false);
  }

  private void assertRecoveredWrites(boolean aligned) throws Exception {
    File file = folder.newFile("recover-" + aligned + ".tsfile");
    long lastCompleteGroup;
    try (TsFileWriter writer = new TsFileWriter(file)) {
      writer.registerTableSchema(variantSchema());
      writer.setTableWriteAligned(aligned);
      writer.writeTable(singleField("a", 1, "s1", TSDataType.INT32, 17));
      writer.flush();
      lastCompleteGroup = writer.getIOWriter().getPos();
      writer.writeTable(singleField("discarded", 9, "s1", TSDataType.FLOAT, -1f));
    }
    // Simulate interruption while writing the next group header, before the file footer.
    try (FileChannel channel = FileChannel.open(file.toPath(), StandardOpenOption.WRITE)) {
      channel.truncate(lastCompleteGroup + 1);
    }
    try (var writer = new TsFileWriter(new RestorableTsFileIOWriter(file))) {
      writer.setTableWriteAligned(aligned);
      // The logical table declaration normally lives in the lost footer.
      writer.registerTableSchema(variantSchema());
      Tablet conflict = singleField("a", 2, "s1", TSDataType.BOOLEAN, true);
      Assert.assertThrows(ConflictDataTypeException.class, () -> writer.writeTable(conflict));
      writer.writeTable(singleField("a", 2, "s1", TSDataType.INT32, 23));
      Tablet late = singleField("a", 3, "later", TSDataType.DOUBLE, 4.5d);
      if (aligned) {
        Assert.assertThrows(WriteProcessException.class, () -> writer.writeTable(late));
      } else {
        writer.writeTable(late);
      }
      writer.writeTable(singleField("b", 1, "s1", TSDataType.BOOLEAN, true));
    }
    try (var reader = new TsFileReaderBuilder().file(file).build();
        var rows = reader.query("t1", List.of("id", "s1", "later"), 0, 10)) {
      var records = rows.iterator();
      assertRow(records, "a", 1, 17, null);
      assertRow(records, "a", 2, 23, null);
      if (!aligned) {
        assertRow(records, "a", 3, null, 4.5);
      }
      assertRow(records, "b", 1, true, null);
      Assert.assertFalse(records.hasNext());
    }
  }

  private static void assertAllTypes(File file) throws Exception {
    try (TsFileSequenceReader reader = new TsFileSequenceReader(file.getPath())) {
      assertEquals(
          TSDataType.VARIANT,
          reader.getTableSchemaMap().get("t1").findColumnSchema("s1").getType());
    }
    Map<String, Reading> remaining = new HashMap<>(DEVICE_READINGS);
    try (var reader = new TsFileReaderBuilder().file(file).build();
        var rows = reader.query("t1", List.of("id", "s1"), 0, 10)) {
      var records = rows.iterator();
      while (records.hasNext()) {
        var record = records.next();
        assertEquals(1, record.time);
        String device = record.dataPointList.get(0).getValue().toString();
        Reading expected = remaining.remove(device);
        Assert.assertNotNull("Unexpected or duplicate device: " + device, expected);
        var point = record.dataPointList.get(1);
        assertEquals(device, expected.type(), point.getType());
        // DateDataPoint exposes YYYYMMDD, while Tablet accepts LocalDate.
        assertEquals(
            device,
            expected.type() == TSDataType.DATE ? 20240229 : expected.value(),
            point.getValue());
      }
    }
    Assert.assertTrue("Missing devices: " + remaining.keySet(), remaining.isEmpty());
  }

  private static TableSchema variantSchema() {
    return new TableSchema(
        "t1",
        List.of("id", "s1", "later"),
        List.of(TSDataType.STRING, TSDataType.VARIANT, TSDataType.VARIANT),
        List.of(TAG, FIELD, FIELD));
  }

  private static Tablet singleField(
      String device, long time, String name, TSDataType type, Object value) {
    Tablet tablet =
        new Tablet(
            "t1", List.of("id", name), List.of(TSDataType.STRING, type), List.of(TAG, FIELD), 1);
    tablet.addTimestamp(0, time);
    tablet.addValue(0, 0, device);
    tablet.addValue(name, 0, value);
    return tablet;
  }

  private static void assertRow(
      Iterator<TSRecord> records, String device, long time, Object s1, Double later) {
    Assert.assertTrue("Missing row for " + device + " at " + time, records.hasNext());
    TSRecord row = records.next();
    assertEquals(time, row.time);
    assertEquals(device, row.dataPointList.get(0).getValue().toString());
    assertEquals("s1 at " + time, s1, valueOf(row.dataPointList.get(1)));
    assertEquals("later at " + time, later, valueOf(row.dataPointList.get(2)));
  }

  private static Object valueOf(DataPoint point) {
    return point == null ? null : point.getValue();
  }
}
