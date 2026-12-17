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

import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/**
 * One series, fixed at initialisation.
 *
 * <p>The device path is a tree path with at least three levels ({@code root.<a>.<b>...}). It is
 * serialised like the standard writer's device id: three levels become the table name {@code
 * root.<a>} plus {@code <b>}; four or more levels become the table name of the first three levels
 * plus one segment per remaining level. Each serialised segment and the measurement must fit into
 * 63 bytes.
 *
 * <p>Path levels and the measurement may only contain ASCII letters, digits and {@code _}: the
 * standard path parser rejects other characters (including non-ASCII letters) in unquoted path
 * nodes, and quoted nodes are not supported.
 */
public final class SeriesDefinition {

  /** Time block size setting meaning "chosen from the usable block size" (see below). */
  public static final int AUTO_TIME_BLOCK_SIZE = 0;

  public static final int MAX_TIME_BLOCK_SIZE = 128;

  /** Usable block sizes from which the automatic time block size is 64 and 128. */
  static final int AUTO_64_FROM = 3072;

  static final int AUTO_128_FROM = 8192;

  private final String devicePath;
  private final String measurement;
  private final DataType dataType;
  private final int timeBlockSize;
  private final int timeAreaShare;
  private final int maxMessageSize;

  private final byte[][] deviceSegments;
  private final byte[] measurementBytes;

  /** Series with automatic time block size, default time-area share and no message size limit. */
  public SeriesDefinition(String devicePath, String measurement, DataType dataType) {
    this(devicePath, measurement, dataType, AUTO_TIME_BLOCK_SIZE, 0, 0);
  }

  /**
   * @param timeBlockSize TS_2DIFF block size (deltas per block), 1-128, or 0 to choose it from the
   *     usable block size ({@link #timeBlockSizeFor})
   * @param timeAreaShare percent of the data space for the time stream, 1-99, or 0 for the data
   *     type's default
   * @param maxMessageSize largest allowed message in bytes, or 0 for no limit
   */
  public SeriesDefinition(
      String devicePath,
      String measurement,
      DataType dataType,
      int timeBlockSize,
      int timeAreaShare,
      int maxMessageSize) {
    if (devicePath == null || measurement == null || dataType == null) {
      throw new IllegalArgumentException("Device path, measurement and data type are required");
    }
    if (timeBlockSize < 0 || timeBlockSize > MAX_TIME_BLOCK_SIZE) {
      throw new IllegalArgumentException(
          "Time block size must be 1.."
              + MAX_TIME_BLOCK_SIZE
              + " (or 0 for automatic): "
              + timeBlockSize);
    }
    if (timeAreaShare != 0 && (timeAreaShare < 1 || timeAreaShare > 99)) {
      throw new IllegalArgumentException(
          "Time area share must be 1..99 percent (or 0 for the default): " + timeAreaShare);
    }
    if (maxMessageSize < 0) {
      throw new IllegalArgumentException("Maximum message size must not be negative");
    }
    this.devicePath = devicePath;
    this.measurement = measurement;
    this.dataType = dataType;
    this.timeBlockSize = timeBlockSize;
    this.timeAreaShare = timeAreaShare == 0 ? dataType.defaultTimeAreaShare() : timeAreaShare;
    this.maxMessageSize = maxMessageSize;
    this.deviceSegments = splitDevicePath(devicePath);
    checkIdentifier("Measurement", measurement);
    this.measurementBytes = checkName("Measurement", measurement);
  }

  /** Splits the device path into the serialised device id segments. */
  static byte[][] splitDevicePath(String devicePath) {
    if (devicePath.indexOf('`') >= 0) {
      throw new IllegalArgumentException("Quoted path levels are not supported: " + devicePath);
    }
    String[] levels = devicePath.split("\\.", -1);
    if (levels.length < 3 || !"root".equals(levels[0])) {
      throw new IllegalArgumentException(
          "Device path needs at least three levels starting with 'root': " + devicePath);
    }
    for (int i = 1; i < levels.length; i++) {
      checkIdentifier("Device path level", levels[i]);
    }
    String[] segments;
    if (levels.length == 3) {
      segments = new String[] {levels[0] + "." + levels[1], levels[2]};
    } else {
      segments = new String[levels.length - 2];
      segments[0] = levels[0] + "." + levels[1] + "." + levels[2];
      System.arraycopy(levels, 3, segments, 1, levels.length - 3);
    }
    byte[][] result = new byte[segments.length][];
    for (int i = 0; i < segments.length; i++) {
      result[i] = checkName("Device segment", segments[i]);
    }
    return result;
  }

  private static void checkCharacters(String what, String name) {
    if (name.isEmpty()) {
      throw new IllegalArgumentException(what + " must not be empty");
    }
    for (int i = 0; i < name.length(); i++) {
      char c = name.charAt(i);
      boolean ok =
          (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_';
      if (!ok) {
        throw new IllegalArgumentException(
            what + " may only contain ASCII letters, digits and '_': '" + name + "'");
      }
    }
  }

  /**
   * Characters as {@link #checkCharacters}, and a name the standard path parser reads as an
   * identifier: not digits only (an integer), not digits-e-digits (an exponent number), and not one
   * of the keywords {@code root}, {@code time}, {@code timestamp} in any letter case.
   */
  static void checkIdentifier(String what, String name) {
    checkCharacters(what, name);
    if (name.matches("[0-9]+")) {
      throw new IllegalArgumentException(what + " must not be a number: '" + name + "'");
    }
    if (name.matches("[0-9]+[eE][0-9]+")) {
      throw new IllegalArgumentException(
          what + " must not read as an exponent number: '" + name + "'");
    }
    for (String keyword : new String[] {"root", "time", "timestamp"}) {
      if (name.equalsIgnoreCase(keyword)) {
        throw new IllegalArgumentException(what + " must not be the keyword '" + name + "'");
      }
    }
  }

  private static byte[] checkName(String what, String name) {
    byte[] utf8 = name.getBytes(StandardCharsets.UTF_8);
    if (utf8.length == 0 || utf8.length > ByteWriter.ZSTR_MAX_BYTES) {
      throw new IllegalArgumentException(
          what + " must have 1.." + ByteWriter.ZSTR_MAX_BYTES + " UTF-8 bytes: '" + name + "'");
    }
    return utf8;
  }

  public String devicePath() {
    return devicePath;
  }

  public String measurement() {
    return measurement;
  }

  public DataType dataType() {
    return dataType;
  }

  /** TS_2DIFF block size as set, 0 = automatic (see {@link #timeBlockSizeFor}). */
  public int timeBlockSize() {
    return timeBlockSize;
  }

  /**
   * Bytes of a block of {@code blockLength} bytes that the series uses: the block length, or the
   * maximum message size if that is smaller.
   */
  public int usableSize(int blockLength) {
    return maxMessageSize > 0 ? Math.min(blockLength, maxMessageSize) : blockLength;
  }

  /**
   * Effective TS_2DIFF block size in a block of {@code blockLength} bytes. Automatic: 32 below 3 KB
   * usable size, 64 below 8 KB, 128 from 8 KB. A larger block size costs fewer block headers
   * (regular timestamps: 24 bytes per block), but the open block needs headroom (8 bytes per
   * pending delta), which small blocks cannot spare, and closing a block packs more deltas in one
   * append.
   */
  public int timeBlockSizeFor(int blockLength) {
    if (timeBlockSize != AUTO_TIME_BLOCK_SIZE) {
      return timeBlockSize;
    }
    int usable = usableSize(blockLength);
    return usable >= AUTO_128_FROM ? 128 : usable >= AUTO_64_FROM ? 64 : 32;
  }

  /**
   * This definition with the time block size fixed for a block of {@code blockLength} bytes (the
   * sizing formulas need a concrete block size).
   */
  public SeriesDefinition resolvedFor(int blockLength) {
    if (timeBlockSize != AUTO_TIME_BLOCK_SIZE) {
      return this;
    }
    return new SeriesDefinition(
        devicePath,
        measurement,
        dataType,
        timeBlockSizeFor(blockLength),
        timeAreaShare,
        maxMessageSize);
  }

  /** Effective time-area share in percent (the data type's default if 0 was given). */
  public int timeAreaShare() {
    return timeAreaShare;
  }

  /** Largest allowed message in bytes, 0 = no limit. */
  public int maxMessageSize() {
    return maxMessageSize;
  }

  /** Serialised device id segments (UTF-8); segment 0 is the table name. */
  byte[][] deviceSegments() {
    byte[][] copy = new byte[deviceSegments.length][];
    for (int i = 0; i < copy.length; i++) {
      copy[i] = Arrays.copyOf(deviceSegments[i], deviceSegments[i].length);
    }
    return copy;
  }

  byte[] measurementBytes() {
    return Arrays.copyOf(measurementBytes, measurementBytes.length);
  }
}
