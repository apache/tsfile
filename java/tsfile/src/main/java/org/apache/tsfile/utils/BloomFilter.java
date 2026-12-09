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
package org.apache.tsfile.utils;

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.common.constant.TsFileConstant;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.read.common.Path;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.BitSet;
import java.util.Collection;
import java.util.Iterator;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiConsumer;

import static org.apache.tsfile.utils.RamUsageEstimator.sizeOfLongArray;

public class BloomFilter {

  private static final int INSTANCE_SIZE =
      (int)
          (RamUsageEstimator.shallowSizeOfInstance(BloomFilter.class)
              + RamUsageEstimator.shallowSizeOfInstance(BitSet.class));

  private static final int MINIMAL_SIZE = 256;
  private static final int MAXIMAL_HASH_FUNCTION_SIZE = 8;
  private static final int[] SEEDS = new int[] {5, 7, 11, 19, 31, 37, 43, 59};

  private final int size;
  private final int hashFunctionSize;
  private final BitSet bits;

  // do not try to initialize the filter by construction method
  private BloomFilter(byte[] bytes, int size, int hashFunctionSize) {
    this.size = size;
    this.hashFunctionSize = hashFunctionSize;
    bits = BitSet.valueOf(bytes);
  }

  private BloomFilter(int size, int hashFunctionSize) {
    this.size = size;
    this.hashFunctionSize = hashFunctionSize;
    bits = new BitSet(size);
  }

  /**
   * get empty bloom filter
   *
   * @param errorPercent the tolerant percent of error of the bloom filter
   * @param numOfString the number of string want to store in the bloom filter
   * @return empty bloom
   */
  public static BloomFilter getEmptyBloomFilter(double errorPercent, int numOfString) {
    errorPercent = Math.max(errorPercent, TSFileConfig.MIN_BLOOM_FILTER_ERROR_RATE);
    errorPercent = Math.min(errorPercent, TSFileConfig.MAX_BLOOM_FILTER_ERROR_RATE);

    double ln2 = Math.log(2);
    int size = (int) (-numOfString * Math.log(errorPercent) / ln2 / ln2) + 1;
    int hashFunctionSize = (int) (-Math.log(errorPercent) / ln2) + 1;
    return new BloomFilter(
        Math.max(MINIMAL_SIZE, size), Math.min(MAXIMAL_HASH_FUNCTION_SIZE, hashFunctionSize));
  }

  /**
   * build bloom filter by bytes
   *
   * @param bytes bytes of bits
   * @return bloom filter
   */
  public static BloomFilter buildBloomFilter(byte[] bytes, int size, int hashFunctionSize) {
    return new BloomFilter(bytes, size, Math.min(MAXIMAL_HASH_FUNCTION_SIZE, hashFunctionSize));
  }

  public int getHashFunctionSize() {
    return hashFunctionSize;
  }

  public int getSize() {
    return size;
  }

  public void add(Path path) {
    for (int i = 0; i < hashFunctionSize; i++) {
      bits.set(hash(path.getFullPath(), size, SEEDS[i]), true);
    }
  }

  public void add(String value) {
    for (int i = 0; i < hashFunctionSize; i++) {
      bits.set(hash(value, size, SEEDS[i]), true);
    }
  }

  public boolean contains(Path value) {
    if (value == null) {
      return false;
    }
    boolean ret = true;
    int index = 0;
    while (ret && index < hashFunctionSize) {
      ret = bits.get(hash(value.getFullPath(), size, SEEDS[index++]));
    }

    return ret;
  }

  public boolean contains(String value) {
    if (value == null) {
      return false;
    }
    boolean ret = true;
    int index = 0;
    while (ret && index < hashFunctionSize) {
      ret = bits.get(hash(value, size, SEEDS[index++]));
    }

    return ret;
  }

  /**
   * Tests measurements of one device against this filter. Bit i in the result corresponds to the
   * ith measurement in iteration order. A null measurement has a clear bit. An empty measurement
   * tests the device's time-column path. For an empty device, both path forms (with and without the
   * leading separator) are checked.
   *
   * @throws NullPointerException if the device or the measurement collection is null
   */
  public BitSet mightContainBatch(IDeviceID device, Collection<String> measurements) {
    Objects.requireNonNull(device);
    Objects.requireNonNull(measurements);
    BitSet matches = new BitSet(measurements.size());
    if (measurements.isEmpty()) {
      return matches;
    }
    String prefix = device.toString() + TsFileConstant.PATH_SEPARATOR;
    Murmur128Hash.PrefixHasher hasher = createPrefixHasher(prefix);
    int index = 0;
    for (String measurement : measurements) {
      if (mightContainMeasurement(prefix, hasher, measurement)) {
        matches.set(index);
      }
      index++;
    }
    return matches;
  }

  /**
   * Removes measurements that this filter rules out, using the same path rules as {@link
   * #mightContainBatch}. Calls {@code onAbsent} with the device and each removed measurement
   * immediately after removal. Measurements left in the set may still be absent from the file.
   *
   * <p>If the set contains {@code null}, this method treats it as absent, removes it, and calls
   * {@code onAbsent.accept(device, null)}.
   *
   * @param measurements a mutable set whose iterator supports removal
   * @param onAbsent receives each removal and must not modify the set
   * @throws NullPointerException if any argument is null
   */
  public void removeNotExistingMeasurements(
      IDeviceID device, Set<String> measurements, BiConsumer<IDeviceID, String> onAbsent) {
    Objects.requireNonNull(device);
    Objects.requireNonNull(measurements);
    Objects.requireNonNull(onAbsent);
    if (measurements.isEmpty()) {
      return;
    }
    String prefix = device.toString() + TsFileConstant.PATH_SEPARATOR;
    Murmur128Hash.PrefixHasher hasher = createPrefixHasher(prefix);
    Iterator<String> iterator = measurements.iterator();
    while (iterator.hasNext()) {
      String measurement = iterator.next();
      if (!mightContainMeasurement(prefix, hasher, measurement)) {
        iterator.remove();
        onAbsent.accept(device, measurement);
      }
    }
  }

  private Murmur128Hash.PrefixHasher createPrefixHasher(String prefix) {
    // The file's existing hashes use the default charset. Stateful encodings and byte-order marks
    // can make encoding the prefix and suffix separately differ from encoding the full path.
    if (!StandardCharsets.UTF_8.equals(Charset.defaultCharset())) {
      return null;
    }
    return new Murmur128Hash.PrefixHasher(
        prefix.getBytes(StandardCharsets.UTF_8), SEEDS, hashFunctionSize);
  }

  private boolean mightContainMeasurement(
      String prefix, Murmur128Hash.PrefixHasher hasher, String measurement) {
    if (measurement == null) {
      return false;
    }
    boolean matchesFullPath =
        hasher == null ? contains(prefix + measurement) : mightContain(hasher, measurement);
    // For an empty device the prefix is just the separator. Also check the bare measurement.
    return matchesFullPath
        || (TsFileConstant.PATH_SEPARATOR.equals(prefix) && contains(measurement));
  }

  private boolean mightContain(Murmur128Hash.PrefixHasher hasher, String measurement) {
    hasher.setSuffix(measurement.getBytes(StandardCharsets.UTF_8));
    for (int i = 0; i < hashFunctionSize; i++) {
      if (!bits.get(bitIndex(hasher.hash(i), size))) {
        return false;
      }
    }
    return true;
  }

  public byte[] serialize() {
    return bits.toByteArray();
  }

  public long getRetainedSizeInBytes() {
    // calculated according to the implementation of BitSet, bits.size() returns words.length *
    // BITS_PER_WORD and BITS_PER_WORD = (1 << 6) which is 64
    return INSTANCE_SIZE + sizeOfLongArray(bits.size() / 64);
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    BloomFilter that = (BloomFilter) o;
    return size == that.size
        && hashFunctionSize == that.hashFunctionSize
        && Objects.equals(bits, that.bits);
  }

  @Override
  public int hashCode() {
    return Objects.hash(size, hashFunctionSize, bits);
  }

  private static int hash(String value, int cap, int seed) {
    return bitIndex(Murmur128Hash.hash(value, seed), cap);
  }

  private static int bitIndex(int res, int cap) {
    if (res == Integer.MIN_VALUE) {
      res = 0;
    }

    return Math.abs(res) % cap;
  }

  public int serialize(OutputStream outputStream) throws IOException {
    int byteLen = 0;
    byte[] bytes = serialize();
    byteLen += ReadWriteForEncodingUtils.writeUnsignedVarInt(bytes.length, outputStream);
    if (bytes.length > 0) {
      outputStream.write(bytes);
      byteLen += bytes.length;
      byteLen += ReadWriteForEncodingUtils.writeUnsignedVarInt(getSize(), outputStream);
      byteLen += ReadWriteForEncodingUtils.writeUnsignedVarInt(getHashFunctionSize(), outputStream);
    }
    return byteLen;
  }

  public static BloomFilter deserialize(ByteBuffer buffer) {
    byte[] bytes = ReadWriteIOUtils.readByteBufferWithSelfDescriptionLength(buffer);
    if (bytes.length != 0) {
      int filterSize = ReadWriteForEncodingUtils.readUnsignedVarInt(buffer);
      int hashFunctionSize = ReadWriteForEncodingUtils.readUnsignedVarInt(buffer);
      return BloomFilter.buildBloomFilter(bytes, filterSize, hashFunctionSize);
    }
    return null;
  }
}
