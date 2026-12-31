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
 * File start, column heads and file end of an aligned device.
 *
 * <p>The file start (with the time chunk header) and the column heads are reserved at
 * initialisation with three bytes per size field and written again at flush with the sizes in the
 * shortest varint form, each ending where it ended before; the head segments start after the bytes
 * the shorter fields save. The file end is written at flush into the reserve at the end of the
 * block; all offsets in it are logical file offsets (positions in the concatenated message
 * segments).
 */
final class AlignedLayout {

  static final int ONLY_ONE_PAGE_TIME_CHUNK_HEADER = 0x85;
  static final int ONLY_ONE_PAGE_VALUE_CHUNK_HEADER = 0x45;
  static final int VECTOR = 0x06;
  static final int TIME_COLUMN_MASK = 0x80;
  static final int VALUE_COLUMN_MASK = 0x40;

  private static final byte[] EMPTY_NAME = new byte[0];

  private final AlignedDefinition def;
  private final AlignedSizing.Areas areas;
  private final byte[][] deviceSegments;
  private final int timeChunkOffset;

  AlignedLayout(AlignedDefinition def, AlignedSizing.Areas areas) {
    this.def = def;
    this.areas = areas;
    this.deviceSegments = def.deviceSegments();
    this.timeChunkOffset = Layout.MAGIC.length + 1 + 1 + AlignedSizing.deviceIdSize(def);
  }

  /** Offset of the time chunk header (T1) in the block and in the file. */
  int timeChunkOffset() {
    return timeChunkOffset;
  }

  /**
   * Reserves the file start and the time chunk header with three bytes per size field; returns its
   * end. Written again with the sizes at flush ({@link #writeTimeHead}).
   */
  int writeFileStart(byte[] buf) {
    int off = writeTimeStart(buf, 0);
    off = ByteWriter.putUvarint3(buf, off, 0);
    off = writeTimeTypes(buf, off);
    off = ByteWriter.putUvarint3(buf, off, 0);
    return ByteWriter.putUvarint3(buf, off, 0);
  }

  /**
   * Writes the file start and the time chunk header with the sizes in the shortest varint form so
   * that it ends where the time stream starts.
   *
   * @return the block position where the message starts (the bytes saved against the reserve)
   */
  int writeTimeHead(byte[] buf, int timeLength) {
    int chunkData = 2 * ByteWriter.sizeFieldBytes(timeLength) + timeLength;
    int saving =
        9 - ByteWriter.sizeFieldBytes(chunkData) - 2 * ByteWriter.sizeFieldBytes(timeLength);
    int off = writeTimeStart(buf, saving);
    off = ByteWriter.putSize(buf, off, chunkData);
    off = writeTimeTypes(buf, off);
    off = ByteWriter.putSize(buf, off, timeLength);
    off = ByteWriter.putSize(buf, off, timeLength);
    checkEnd(off, areas.headerEnd(), "time chunk header");
    return saving;
  }

  private int writeTimeStart(byte[] buf, int off) {
    off = ByteWriter.putBytes(buf, off, Layout.MAGIC);
    off = ByteWriter.putByte(buf, off, Layout.VERSION);
    off = ByteWriter.putByte(buf, off, Layout.CHUNK_GROUP_HEADER);
    off = writeDeviceId(buf, off);
    off = ByteWriter.putByte(buf, off, ONLY_ONE_PAGE_TIME_CHUNK_HEADER);
    return ByteWriter.putZstr(buf, off, EMPTY_NAME);
  }

  private int writeTimeTypes(byte[] buf, int off) {
    off = ByteWriter.putByte(buf, off, VECTOR);
    off = ByteWriter.putByte(buf, off, Layout.UNCOMPRESSED);
    return ByteWriter.putByte(buf, off, DataType.Encoding.TS_2DIFF.code());
  }

  /**
   * Reserves the head of column {@code c} (V1-V8) with three bytes per size field and a zero row
   * count; returns its end. Written again with the sizes at flush ({@link #writeColumnHead}).
   */
  int writeHead(byte[] buf, int c) {
    int off = writeColumnStart(buf, areas.headStart(c), c);
    off = ByteWriter.putUvarint3(buf, off, 0);
    off = writeColumnTypes(buf, off, c);
    off = ByteWriter.putUvarint3(buf, off, 0);
    off = ByteWriter.putUvarint3(buf, off, 0);
    return ByteWriter.putInt(buf, off, 0);
  }

  /**
   * Writes the head of column {@code c} with the sizes in the shortest varint form and the row
   * count, ending where its bitmap starts; a column without values in the message is written as a
   * chunk header with data size 0, ending where the reserved chunk header ended.
   *
   * @param valueLength bytes of its value stream; 0 for a column without values
   * @return the column's head segment (head and bitmap, or the chunk header alone)
   */
  Segment writeColumnHead(byte[] buf, int c, int rows, int valueLength) {
    int headStart = areas.headStart(c);
    if (valueLength == 0) {
      int end = headStart + AlignedSizing.emptyColumnHeadSize(def, c);
      int start = headStart + 3 - ByteWriter.sizeFieldBytes(0);
      int off = writeColumnStart(buf, start, c);
      off = ByteWriter.putSize(buf, off, 0);
      checkEnd(writeColumnTypes(buf, off, c), end, "empty chunk header of column " + c);
      return new Segment(start, end - start);
    }
    int bitmap = AlignedSizing.bitmapBytes(rows);
    int page = 4 + bitmap + valueLength;
    int chunkData = 2 * ByteWriter.sizeFieldBytes(page) + page;
    int start =
        headStart + 9 - ByteWriter.sizeFieldBytes(chunkData) - 2 * ByteWriter.sizeFieldBytes(page);
    int off = writeColumnStart(buf, start, c);
    off = ByteWriter.putSize(buf, off, chunkData);
    off = writeColumnTypes(buf, off, c);
    off = ByteWriter.putSize(buf, off, page);
    off = ByteWriter.putSize(buf, off, page);
    off = ByteWriter.putInt(buf, off, rows);
    checkEnd(off, areas.bitmapStart(c), "head of column " + c);
    return new Segment(start, areas.bitmapStart(c) + bitmap - start);
  }

  private int writeColumnStart(byte[] buf, int off, int c) {
    off = ByteWriter.putByte(buf, off, ONLY_ONE_PAGE_VALUE_CHUNK_HEADER);
    return ByteWriter.putZstr(buf, off, def.nameBytes(c));
  }

  private int writeColumnTypes(byte[] buf, int off, int c) {
    DataType type = def.column(c).dataType();
    off = ByteWriter.putByte(buf, off, type.code());
    off = ByteWriter.putByte(buf, off, Layout.UNCOMPRESSED);
    return ByteWriter.putByte(buf, off, type.encoding().code());
  }

  private static void checkEnd(int off, int expected, String what) {
    if (off != expected) {
      throw new IllegalStateException(what + " ends at " + off + ", expected " + expected);
    }
  }

  private int writeDeviceId(byte[] buf, int off) {
    off = ByteWriter.putUvarint(buf, off, deviceSegments.length);
    for (byte[] segment : deviceSegments) {
      off = ByteWriter.putZstr(buf, off, segment);
    }
    return off;
  }

  /**
   * Writes the file end (E1-E9) at {@code tailStart}.
   *
   * @param metaOffset logical file offset of the file end (sum of all segments before it)
   * @param chunkOffsets logical file offset of each column's chunk header, index = column
   * @return the block position after the file end
   */
  int writeTail(
      byte[] buf,
      int tailStart,
      long metaOffset,
      int rows,
      long firstTime,
      long lastTime,
      Statistics[] stats,
      long[] chunkOffsets) {
    int off = ByteWriter.putByte(buf, tailStart, Layout.SEPARATOR);
    // E2: time column
    long timeEntryOffset = metaOffset + (off - tailStart);
    off = ByteWriter.putByte(buf, off, TIME_COLUMN_MASK);
    off = ByteWriter.putZstr(buf, off, EMPTY_NAME);
    off = ByteWriter.putByte(buf, off, VECTOR);
    off = ByteWriter.putUvarint(buf, off, 8);
    off = ByteWriter.putUvarint(buf, off, rows);
    off = ByteWriter.putLong(buf, off, firstTime);
    off = ByteWriter.putLong(buf, off, lastTime);
    off = ByteWriter.putLong(buf, off, timeChunkOffset);
    // E3: value columns by name
    for (int c : def.nameOrder()) {
      DataType type = def.column(c).dataType();
      off = ByteWriter.putByte(buf, off, VALUE_COLUMN_MASK);
      off = ByteWriter.putZstr(buf, off, def.nameBytes(c));
      off = ByteWriter.putByte(buf, off, type.code());
      off = ByteWriter.putUvarint(buf, off, 8);
      off = stats[c].count() > 0 ? stats[c].write(buf, off) : writeEmptyStatistics(buf, off, type);
      off = ByteWriter.putLong(buf, off, chunkOffsets[c]);
    }
    // E4: measurement index node
    long nodeOffset = metaOffset + (off - tailStart);
    off = ByteWriter.putUvarint(buf, off, 1);
    off = ByteWriter.putZstr(buf, off, EMPTY_NAME);
    off = ByteWriter.putLong(buf, off, timeEntryOffset);
    off = ByteWriter.putLong(buf, off, nodeOffset);
    off = ByteWriter.putByte(buf, off, Layout.LEAF_MEASUREMENT);
    // E5: file metadata, table index with one device node
    int fileMetadataStart = off;
    long fileMetadataOffset = metaOffset + (off - tailStart);
    off = ByteWriter.putUvarint(buf, off, 1);
    off = ByteWriter.putZstr(buf, off, deviceSegments[0]);
    off = ByteWriter.putUvarint(buf, off, 1);
    off = writeDeviceId(buf, off);
    off = ByteWriter.putLong(buf, off, nodeOffset);
    off = ByteWriter.putLong(buf, off, fileMetadataOffset);
    off = ByteWriter.putByte(buf, off, Layout.LEAF_DEVICE);
    // E6-E9
    off = ByteWriter.putUvarint(buf, off, 0);
    off = ByteWriter.putLong(buf, off, metaOffset);
    off = ByteWriter.putInt(buf, off, off - fileMetadataStart);
    return ByteWriter.putBytes(buf, off, Layout.MAGIC);
  }

  /** Statistics of a column without values, as the standard writer writes them. */
  static int writeEmptyStatistics(byte[] buf, int off, DataType type) {
    off = ByteWriter.putUvarint(buf, off, 0);
    off = ByteWriter.putLong(buf, off, Long.MAX_VALUE);
    off = ByteWriter.putLong(buf, off, Long.MIN_VALUE);
    for (int i = 0; i < type.statisticsValueBytes(); i++) {
      off = ByteWriter.putByte(buf, off, 0);
    }
    return off;
  }
}
