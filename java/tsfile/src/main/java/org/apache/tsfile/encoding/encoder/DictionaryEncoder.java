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

package org.apache.tsfile.encoding.encoder;

import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.i18n.Messages;
import org.apache.tsfile.utils.Binary;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.Arrays;
import java.util.HashMap;

/**
 * Dictionary encoder with a primitive open-addressing hash table (zero Integer boxing / Node
 * allocation) and adjacent-duplicate fast path.
 */
public class DictionaryEncoder extends Encoder {

  private static final Logger logger = LoggerFactory.getLogger(DictionaryEncoder.class);

  private static final int INITIAL_TABLE_CAPACITY = 256;
  private static final int MAX_RETAINED_TABLE_CAPACITY = 1 << 16;
  private static final int OPEN_ADDRESS_LIMIT = 1 << 10;
  private static final int MAP_STAGING_SIZE = 4096;

  private Binary[] tableKeys;
  private int[] tableHashes;
  private int[] tableIds;
  private int tableMask;
  private int resizeThreshold;

  private Binary[] indexEntry;
  private int[] idToSlot;
  private int dictSize;

  private Binary lastValue;
  private int lastId;
  private int lastHash;
  private HashMap<Binary, Integer> fallback;

  private final IntRleEncoder valuesEncoder;
  private final byte[] mapStaging = new byte[MAP_STAGING_SIZE];
  private long mapSize;

  public DictionaryEncoder() {
    super(TSEncoding.DICTIONARY);
    initTable(INITIAL_TABLE_CAPACITY);
    this.indexEntry = new Binary[INITIAL_TABLE_CAPACITY >>> 1];
    this.idToSlot = new int[INITIAL_TABLE_CAPACITY >>> 1];
    this.valuesEncoder = new IntRleEncoder();
    this.mapSize = 0;
  }

  private void initTable(int capacity) {
    this.tableKeys = new Binary[capacity];
    this.tableHashes = new int[capacity];
    this.tableIds = new int[capacity];
    this.tableMask = capacity - 1;
    this.resizeThreshold = capacity >>> 1;
  }

  @Override
  public void encode(Binary value, ByteArrayOutputStream out) {
    if (fallback != null) {
      valuesEncoder.encode(lookupOrInsertFallback(value), out);
      return;
    }
    int h = value.hashCode();
    h ^= (h >>> 16);
    if (lastValue != null && h == lastHash && (value == lastValue || value.equals(lastValue))) {
      valuesEncoder.encode(lastId, out);
      return;
    }
    int id = lookupOrInsert(value, h);
    lastValue = value;
    lastId = id;
    lastHash = h;
    valuesEncoder.encode(id, out);
  }

  private int lookupOrInsertFallback(Binary value) {
    Integer existing = fallback.get(value);
    if (existing != null) {
      return existing;
    }
    int newId = dictSize;
    appendEntry(value, -1);
    mapSize += value.getLength();
    fallback.put(value, newId);
    return newId;
  }

  private int lookupOrInsert(Binary value, int h) {

    Binary[] keys = tableKeys;
    int[] hashes = tableHashes;
    int mask = tableMask;
    int slot = h & mask;

    while (true) {
      Binary existing = keys[slot];
      if (existing == null) {
        int newId = dictSize;
        keys[slot] = value;
        hashes[slot] = h;
        tableIds[slot] = newId;
        appendEntry(value, slot);
        mapSize += value.getLength();
        if (dictSize >= resizeThreshold) {
          rehash();
        }
        if (dictSize >= OPEN_ADDRESS_LIMIT) {
          switchToFallback();
        }
        return newId;
      }
      if (hashes[slot] == h && (existing == value || existing.equals(value))) {
        return tableIds[slot];
      }
      slot = (slot + 1) & mask;
    }
  }

  private void appendEntry(Binary value, int slot) {
    if (dictSize == indexEntry.length) {
      indexEntry = Arrays.copyOf(indexEntry, indexEntry.length << 1);
      if (idToSlot != null) {
        idToSlot = Arrays.copyOf(idToSlot, idToSlot.length << 1);
      }
    }
    indexEntry[dictSize] = value;
    if (idToSlot != null) {
      idToSlot[dictSize] = slot;
    }
    dictSize++;
  }

  private void switchToFallback() {
    HashMap<Binary, Integer> map = new HashMap<>(dictSize);
    for (int i = 0; i < dictSize; i++) {
      map.put(indexEntry[i], i);
    }
    fallback = map;
    tableKeys = null;
    tableHashes = null;
    tableIds = null;
    idToSlot = null;
    tableMask = 0;
    resizeThreshold = 0;
  }

  private void rehash() {
    int newCap = tableKeys.length << 1;
    Binary[] oldKeys = tableKeys;
    int[] oldHashes = tableHashes;
    int[] oldIds = tableIds;

    Binary[] newKeys = new Binary[newCap];
    int[] newHashes = new int[newCap];
    int[] newIds = new int[newCap];
    int newMask = newCap - 1;

    for (int i = 0; i < oldKeys.length; i++) {
      Binary k = oldKeys[i];
      if (k != null) {
        int h = oldHashes[i];
        int id = oldIds[i];
        int slot = h & newMask;
        while (newKeys[slot] != null) {
          slot = (slot + 1) & newMask;
        }
        newKeys[slot] = k;
        newHashes[slot] = h;
        newIds[slot] = id;
        idToSlot[id] = slot;
      }
    }
    tableKeys = newKeys;
    tableHashes = newHashes;
    tableIds = newIds;
    tableMask = newMask;
    resizeThreshold = newCap >>> 1;
  }

  @Override
  public void flush(ByteArrayOutputStream out) {
    writeMap(out);
    try {
      valuesEncoder.flush(out);
    } catch (IOException e) {
      logger.error(Messages.get("log.encoding.dictionary_encoder_flush_error"), e);
    }
    reset();
  }

  @Override
  public int getOneItemMaxSize() {
    return 12;
  }

  @Override
  public long getMaxByteSize() {
    return 4 + mapSize + valuesEncoder.getMaxByteSize();
  }

  @Override
  public long getRetainedByteSize() {
    long retained = mapStaging.length + valuesEncoder.getRetainedByteSize();
    if (tableKeys != null) {
      retained += (long) tableKeys.length * Long.BYTES;
    }
    if (tableHashes != null) {
      retained += (long) tableHashes.length * Integer.BYTES;
    }
    if (tableIds != null) {
      retained += (long) tableIds.length * Integer.BYTES;
    }
    if (indexEntry != null) {
      retained += (long) indexEntry.length * Long.BYTES;
    }
    if (idToSlot != null) {
      retained += (long) idToSlot.length * Integer.BYTES;
    }
    if (fallback != null) {
      retained += (long) fallback.size() * 64L;
    }
    return retained;
  }

  private void writeMap(ByteArrayOutputStream out) {
    byte[] buf = mapStaging;
    int pos = EncodingBitUtils.writeSignedVarInt(dictSize, buf, 0);
    Binary[] entries = indexEntry;

    for (int i = 0; i < dictSize; i++) {
      byte[] bytes = entries[i].getValues();
      int len = bytes.length;
      if (pos + 5 + len <= MAP_STAGING_SIZE) {
        pos = EncodingBitUtils.writeSignedVarInt(len, buf, pos);
        System.arraycopy(bytes, 0, buf, pos, len);
        pos += len;
      } else {
        if (pos + 5 > MAP_STAGING_SIZE) {
          out.write(buf, 0, pos);
          pos = 0;
        }
        pos = EncodingBitUtils.writeSignedVarInt(len, buf, pos);
        out.write(buf, 0, pos);
        pos = 0;
        out.write(bytes, 0, len);
      }
    }
    if (pos > 0) {
      out.write(buf, 0, pos);
    }
  }

  private void reset() {
    if (fallback != null) {
      fallback.clear();
      fallback = null;
      initTable(INITIAL_TABLE_CAPACITY);
      indexEntry = new Binary[INITIAL_TABLE_CAPACITY >>> 1];
      idToSlot = new int[INITIAL_TABLE_CAPACITY >>> 1];
    } else if (tableKeys.length > MAX_RETAINED_TABLE_CAPACITY) {
      initTable(INITIAL_TABLE_CAPACITY);
      indexEntry = new Binary[INITIAL_TABLE_CAPACITY >>> 1];
      idToSlot = new int[INITIAL_TABLE_CAPACITY >>> 1];
    } else {
      for (int i = 0; i < dictSize; i++) {
        tableKeys[idToSlot[i]] = null;
        indexEntry[i] = null;
      }
    }
    dictSize = 0;
    lastValue = null;
    lastId = 0;
    lastHash = 0;
    valuesEncoder.reset();
    mapSize = 0;
  }
}
