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
 * Memory sizing rules: fixed sizes, worst-case cost per sample, and the number of samples a block
 * is guaranteed to take.
 */
public final class Sizing {

  private Sizing() {}

  /** Bytes of the fixed header: 26 + S + D + M. */
  public static int headerSize(SeriesDefinition def) {
    return new Layout(def).headerSize();
  }

  /** Bytes reserved for the tail. */
  public static int tailReserve(SeriesDefinition def) {
    return new Layout(def).tailReserve();
  }

  /** Exact tail size for a message of {@code samples} samples. */
  public static int tailSize(SeriesDefinition def, int samples) {
    return new Layout(def)
        .tailSize(ByteWriter.uvarintSize(samples) + 16 + def.dataType().statisticsValueBytes());
  }

  /** Worst-case bytes of a TS_2DIFF stream of {@code n} values (header + raw width deltas). */
  static long worstCaseTs2Diff(int n, int blockSize, boolean int32) {
    if (n == 0) {
      return 0;
    }
    long blocks = (n + blockSize) / (blockSize + 1);
    long deltas = n - blocks;
    return blocks * (int32 ? 16 : 24) + deltas * (int32 ? 4 : 8);
  }

  /** Time block size of a definition the sizing formulas can use (it must not be automatic). */
  private static int blockSizeOf(SeriesDefinition def) {
    if (def.timeBlockSize() == SeriesDefinition.AUTO_TIME_BLOCK_SIZE) {
      throw new IllegalArgumentException(
          "Automatic time block size: use def.resolvedFor(blockLength) for this formula");
    }
    return def.timeBlockSize();
  }

  /** Worst-case bytes of the time stream for {@code n} samples. */
  public static long worstCaseTimeBytes(SeriesDefinition def, int n) {
    return worstCaseTs2Diff(n, blockSizeOf(def), false);
  }

  /** Worst-case bytes of the value stream for {@code n} samples, including end marker/headers. */
  public static long worstCaseValueBytes(SeriesDefinition def, int n) {
    switch (def.dataType()) {
      case BOOLEAN:
        return RleBoolean.STREAM_HEADER + 2L * ((n + 503) / 504) + (n + 7) / 8;
      case INT32:
        return worstCaseTs2Diff(n, blockSizeOf(def), true);
      case INT64:
        return worstCaseTs2Diff(n, blockSizeOf(def), false);
      case FLOAT:
        return (n == 0 ? 0 : (32 + (n - 1) * 44L) + 44 + 8 + 7) / 8;
      case DOUBLE:
        return (n == 0 ? 0 : (64 + (n - 1) * 78L) + 78 + 8 + 7) / 8;
      default:
        throw new IllegalStateException("Unknown data type " + def.dataType());
    }
  }

  /** Worst-case bytes per sample (time + value), for large sample counts. */
  public static double worstCaseBytesPerSample(SeriesDefinition def) {
    int n = 100_000;
    return (double) (worstCaseTimeBytes(def, n) + worstCaseValueBytes(def, n)) / n;
  }

  /** Upper bound of the message length for {@code n} samples. */
  public static long worstCaseMessageLength(SeriesDefinition def, int n) {
    return headerSize(def)
        + worstCaseTimeBytes(def, n)
        + worstCaseValueBytes(def, n)
        + tailSize(def, n);
  }

  /**
   * Samples a block of {@code blockSize} bytes is guaranteed to accept, whatever the timestamps and
   * values (all samples in one message).
   *
   * @throws IllegalArgumentException if the writer refuses a block of that size (too small for one
   *     sample, or a data space above {@link SeriesBlock#MAX_DATA_SPACE})
   */
  public static int samplesFor(int blockSize, SeriesDefinition definition) {
    SeriesDefinition def = definition.resolvedFor(blockSize);
    int dataSpace = SeriesBlock.checkBlock(def, blockSize);
    long timeArea = (long) dataSpace * def.timeAreaShare() / 100;
    long valueArea = dataSpace - timeArea;
    int lo = 0;
    int hi = dataSpace * 8 + 1;
    while (lo < hi) {
      int mid = (lo + hi + 1) >>> 1;
      if (worstCaseTimeBytes(def, mid) <= timeArea && worstCaseValueBytes(def, mid) <= valueArea) {
        lo = mid;
      } else {
        hi = mid - 1;
      }
    }
    return lo;
  }

  /**
   * Smallest block size that guarantees {@code samples} samples (see {@link #samplesFor}); the
   * writer accepts every size it returns.
   *
   * @throws IllegalArgumentException if {@code samples} is not positive, or no block within the
   *     maximum message size and {@link SeriesBlock#MAX_DATA_SPACE} holds that many samples
   */
  public static int blockSizeFor(int samples, SeriesDefinition def) {
    if (samples <= 0) {
      throw new IllegalArgumentException("Number of samples must be positive: " + samples);
    }
    if (def.timeBlockSize() != SeriesDefinition.AUTO_TIME_BLOCK_SIZE) {
      return blockSizeForFixed(samples, def);
    }
    // automatic: the time block size depends on the result; take the smallest size whose
    // automatic block size is the one it was computed with, else search up from the smallest
    int smallest = Integer.MAX_VALUE;
    int best = Integer.MAX_VALUE;
    for (int blockSize : new int[] {32, 64, 128}) {
      SeriesDefinition fixed =
          new SeriesDefinition(
              def.devicePath(),
              def.measurement(),
              def.dataType(),
              blockSize,
              def.timeAreaShare(),
              def.maxMessageSize());
      int size;
      try {
        size = blockSizeForFixed(samples, fixed);
      } catch (IllegalArgumentException e) {
        continue; // not reachable with this block size
      }
      smallest = Math.min(smallest, size);
      if (def.timeBlockSizeFor(size) == blockSize) {
        best = Math.min(best, size);
      }
    }
    if (best != Integer.MAX_VALUE) {
      return best;
    }
    int largest = largestBlock(def);
    for (int size = Math.min(smallest, largest); size <= largest; size++) {
      if (capacity(size, def) >= samples) {
        return size;
      }
    }
    throw unreachable(samples, def, largest);
  }

  /**
   * Largest block size the writer accepts whose whole space can be used: capped by the maximum
   * message size, if set, and by {@link SeriesBlock#MAX_DATA_SPACE}.
   */
  static int largestBlock(SeriesDefinition def) {
    int largest = headerSize(def) + tailReserve(def) + SeriesBlock.MAX_DATA_SPACE;
    return def.maxMessageSize() > 0 ? Math.min(def.maxMessageSize(), largest) : largest;
  }

  private static IllegalArgumentException unreachable(
      int samples, SeriesDefinition def, int largest) {
    return new IllegalArgumentException(
        "No block of at most "
            + largest
            + " bytes holds "
            + samples
            + " samples"
            + (def.maxMessageSize() > 0
                ? " (maximum message size " + def.maxMessageSize() + " bytes)"
                : ""));
  }

  /** Fixed time block size: {@link #samplesFor} grows with the size, so search it binary. */
  private static int blockSizeForFixed(int samples, SeriesDefinition def) {
    int largest = largestBlock(def);
    if (capacity(largest, def) < samples) {
      throw unreachable(samples, def, largest);
    }
    int lo =
        headerSize(def)
            + tailReserve(def)
            + Math.max(SeriesBlock.minTimeArea(), SeriesBlock.minValueArea(def.dataType()));
    int hi = largest;
    while (lo < hi) {
      int mid = (lo + hi) >>> 1;
      if (capacity(mid, def) >= samples) {
        hi = mid;
      } else {
        lo = mid + 1;
      }
    }
    return lo;
  }

  /** {@link #samplesFor}, with 0 for a block the writer refuses (for the searches above). */
  private static int capacity(int blockSize, SeriesDefinition def) {
    try {
      return samplesFor(blockSize, def);
    } catch (IllegalArgumentException e) {
      return 0;
    }
  }
}
