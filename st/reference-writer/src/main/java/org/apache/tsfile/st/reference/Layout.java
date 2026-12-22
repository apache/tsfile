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

/**
 * Header and tail of the subset file for one series.
 *
 * <p>The head is reserved at initialisation with three bytes per size field and written again at
 * flush with the sizes in the shortest varint form, ending where the time stream starts; the
 * message then starts after the bytes the shorter fields save. The tail is written at flush into
 * the tail reserve at the end of the block; all offsets in it are logical file offsets (positions
 * in the concatenated message segments).
 */
final class Layout {

  static final byte[] MAGIC = {'T', 's', 'F', 'i', 'l', 'e'};
  static final int VERSION = 4;
  static final int CHUNK_GROUP_HEADER = 0x00;
  static final int ONLY_ONE_PAGE_CHUNK_HEADER = 0x05;
  static final int SEPARATOR = 0x02;
  static final int LEAF_MEASUREMENT = 0x03;
  static final int LEAF_DEVICE = 0x01;
  static final int UNCOMPRESSED = 0x00;

  /** Largest statistics count the tail reserve allows for (uvarint of 4 bytes). */
  static final int MAX_COUNT_UVARINT_BYTES = 4;

  private final SeriesDefinition def;
  private final byte[][] deviceSegments;
  private final byte[] measurement;
  private final int deviceIdSize;

  private final int chunkHeaderOffset;
  private final int headerEnd;

  Layout(SeriesDefinition def) {
    this.def = def;
    this.deviceSegments = def.deviceSegments();
    this.measurement = def.measurementBytes();
    int size = ByteWriter.uvarintSize(deviceSegments.length);
    for (byte[] segment : deviceSegments) {
      size += 1 + segment.length;
    }
    this.deviceIdSize = size;
    int off = MAGIC.length + 1 + 1 + deviceIdSize;
    this.chunkHeaderOffset = off;
    // marker, name, chunk data size (3 reserved), type, compression, encoding, 3 x 3 reserved
    this.headerEnd = off + 1 + 1 + measurement.length + 3 + 3 + 9;
  }

  /** Bytes of the fixed header (fields 1-11): 26 + S + D + M. */
  int headerSize() {
    return headerEnd;
  }

  int chunkHeaderOffset() {
    return chunkHeaderOffset;
  }

  /** Bytes of the serialised device id (field 4): segment count + length bytes + names. */
  int deviceIdSize() {
    return deviceIdSize;
  }

  /**
   * Reserves the head at initialisation: fields 1-12 with three bytes per size field; returns
   * {@code headerEnd}. The head is written again with the actual sizes at flush ({@link
   * #writeHead}).
   */
  int writeHeader(byte[] buf) {
    int off = writeStart(buf, 0);
    off = ByteWriter.putUvarint3(buf, off, 0);
    off = writeTypes(buf, off);
    off = ByteWriter.putUvarint3(buf, off, 0);
    off = ByteWriter.putUvarint3(buf, off, 0);
    return ByteWriter.putUvarint3(buf, off, 0);
  }

  /**
   * Writes fields 1-12 with the actual sizes in the shortest varint form, as the standard writer
   * does, so that the head ends at {@code headerEnd}, directly before the time stream.
   *
   * @param timeLength bytes of the time stream (field 12)
   * @param valueLength bytes of the value stream (field 13)
   * @return the block position where the head (and the message) starts: the bytes the shortest size
   *     fields save against the reserved head
   */
  int writeHead(byte[] buf, int timeLength, int valueLength) {
    int page = ByteWriter.sizeFieldBytes(timeLength) + timeLength + valueLength;
    int chunkData = 2 * ByteWriter.sizeFieldBytes(page) + page;
    int saving =
        12
            - ByteWriter.sizeFieldBytes(chunkData)
            - 2 * ByteWriter.sizeFieldBytes(page)
            - ByteWriter.sizeFieldBytes(timeLength);
    int off = writeStart(buf, saving);
    off = ByteWriter.putSize(buf, off, chunkData);
    off = writeTypes(buf, off);
    off = ByteWriter.putSize(buf, off, page);
    off = ByteWriter.putSize(buf, off, page);
    off = ByteWriter.putSize(buf, off, timeLength);
    if (off != headerEnd) {
      throw new IllegalStateException("Head ends at " + off + ", expected " + headerEnd);
    }
    return saving;
  }

  /** Fields 1-6: magic, version, chunk group header, device id, chunk header marker, name. */
  private int writeStart(byte[] buf, int off) {
    off = ByteWriter.putBytes(buf, off, MAGIC);
    off = ByteWriter.putByte(buf, off, VERSION);
    off = ByteWriter.putByte(buf, off, CHUNK_GROUP_HEADER);
    off = writeDeviceId(buf, off);
    off = ByteWriter.putByte(buf, off, ONLY_ONE_PAGE_CHUNK_HEADER);
    return ByteWriter.putZstr(buf, off, measurement);
  }

  /** Fields 8-9 and the encoding: data type, compression, encoding. */
  private int writeTypes(byte[] buf, int off) {
    off = ByteWriter.putByte(buf, off, def.dataType().code());
    off = ByteWriter.putByte(buf, off, UNCOMPRESSED);
    return ByteWriter.putByte(buf, off, def.dataType().encoding().code());
  }

  private int writeDeviceId(byte[] buf, int off) {
    off = ByteWriter.putUvarint(buf, off, deviceSegments.length);
    for (byte[] segment : deviceSegments) {
      off = ByteWriter.putZstr(buf, off, segment);
    }
    return off;
  }

  /** Bytes of the tail for the given statistics size. */
  int tailSize(int statisticsSize) {
    int m = 1 + measurement.length;
    int tableName = 1 + deviceSegments[0].length;
    return 1 // separator
        + (1 + m + 1 + 1 + statisticsSize) // timeseries metadata
        + 8 // chunk metadata: chunk header offset
        + (1 + m + 8 + 8 + 1) // measurement index node
        + (1 + tableName + 1 + deviceIdSize + 8 + 8 + 1) // table index + device node
        + 1 // table schema count
        + 8 // metaOffset
        + 4 // file metadata size
        + MAGIC.length;
  }

  /** Space reserved for the tail: its size with the largest statistics count. */
  int tailReserve() {
    return tailSize(MAX_COUNT_UVARINT_BYTES + 16 + def.dataType().statisticsValueBytes());
  }

  /**
   * Writes fields 14-22 at {@code tailStart}.
   *
   * @param metaOffset logical file offset of the tail (segment 1 + segment 2 lengths)
   * @return the block position after the tail
   */
  int writeTail(byte[] buf, int tailStart, int metaOffset, Statistics stats) {
    int off = tailStart;
    off = ByteWriter.putByte(buf, off, SEPARATOR);
    // field 15: timeseries metadata
    long timeseriesOffset = metaOffset + (off - tailStart);
    off = ByteWriter.putByte(buf, off, 0x00);
    off = ByteWriter.putZstr(buf, off, measurement);
    off = ByteWriter.putByte(buf, off, def.dataType().code());
    off = ByteWriter.putUvarint(buf, off, 8);
    off = stats.write(buf, off);
    // field 16: chunk metadata (segment 1 starts at file offset 0)
    off = ByteWriter.putLong(buf, off, chunkHeaderOffset);
    // field 17: measurement index node
    long measurementNodeOffset = metaOffset + (off - tailStart);
    off = ByteWriter.putUvarint(buf, off, 1);
    off = ByteWriter.putZstr(buf, off, measurement);
    off = ByteWriter.putLong(buf, off, timeseriesOffset);
    // end offset = end of the timeseries metadata = start of this node
    off = ByteWriter.putLong(buf, off, measurementNodeOffset);
    off = ByteWriter.putByte(buf, off, LEAF_MEASUREMENT);
    // field 18: file metadata, table index with one device node
    int fileMetadataStart = off;
    long fileMetadataOffset = metaOffset + (off - tailStart);
    off = ByteWriter.putUvarint(buf, off, 1);
    off = ByteWriter.putZstr(buf, off, deviceSegments[0]);
    off = ByteWriter.putUvarint(buf, off, 1);
    off = writeDeviceId(buf, off);
    off = ByteWriter.putLong(buf, off, measurementNodeOffset);
    // end offset = end of the measurement node = start of the file metadata
    off = ByteWriter.putLong(buf, off, fileMetadataOffset);
    off = ByteWriter.putByte(buf, off, LEAF_DEVICE);
    // field 19: no table schemas (tree model)
    off = ByteWriter.putUvarint(buf, off, 0);
    // field 20
    off = ByteWriter.putLong(buf, off, metaOffset);
    // field 21: size of fields 18-20 (no bloom filter, no properties)
    off = ByteWriter.putInt(buf, off, off - fileMetadataStart);
    // field 22
    return ByteWriter.putBytes(buf, off, MAGIC);
  }
}
