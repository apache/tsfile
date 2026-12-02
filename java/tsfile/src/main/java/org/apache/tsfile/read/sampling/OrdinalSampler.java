/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.tsfile.read.sampling;

import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.TimeseriesMetadata;
import org.apache.tsfile.read.TsFileSequenceReader;

import java.io.DataOutput;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

/** Series ordinals reference compact chunk locations; selected chunks supply page headers. */
public class OrdinalSampler extends WindowSampler {
  static final boolean NAMED = "1".equals(System.getenv("SAMPLING_NAME_TREE"));
  final Map<String, Catalog> files = new ConcurrentHashMap<>();

  record TableRun(int first, String name) {}

  record NamedKey(String table, String key) implements Comparable<NamedKey> {
    public int compareTo(NamedKey v) {
      int t = table.compareTo(v.table);
      return t != 0 ? t : key.compareTo(v.key);
    }
  }

  static class Catalog {
    long[] ends = new long[32], time = new long[32], value = new long[32];
    int size;
    long total;
    final Map<Integer, long[]> multichunk = new HashMap<>();
    final List<TableRun> tables = new ArrayList<>();
    final ArrayList<NamedKey> names = NAMED ? new ArrayList<>() : null;
    final TreeMap<NamedKey, Integer> byName = NAMED ? new TreeMap<>() : null;

    void add(IDeviceID id, TimeseriesMetadata t, TimeseriesMetadata v) throws IOException {
      if (size == ends.length) {
        int cap = Math.multiplyExact(size, 2);
        ends = Arrays.copyOf(ends, cap);
        time = Arrays.copyOf(time, cap);
        value = Arrays.copyOf(value, cap);
      }
      if (tables.isEmpty() || !tables.get(tables.size() - 1).name().equals(id.getTableName()))
        tables.add(new TableRun(size, id.getTableName()));
      String table = tables.get(tables.size() - 1).name();
      var ts = t.getChunkMetadataList();
      var vs = v.getChunkMetadataList();
      if (ts.isEmpty() || ts.size() != vs.size())
        throw new IOException("Unpaired chunks for " + id);
      long len = t.getStatistics().getCount();
      total = Math.addExact(total, len);
      ends[size] = total;
      time[size] = ts.get(0).getOffsetOfChunkHeader();
      value[size] = vs.get(0).getOffsetOfChunkHeader();
      if (ts.size() > 1) {
        long[] chunks = new long[3 * ts.size()];
        for (int j = 0; j < ts.size(); j++) {
          chunks[3 * j] = ts.get(j).getOffsetOfChunkHeader();
          chunks[3 * j + 1] = vs.get(j).getOffsetOfChunkHeader();
          chunks[3 * j + 2] = ts.get(j).getStatistics().getCount();
        }
        multichunk.put(size, chunks);
      }
      if (NAMED) {
        var key = new NamedKey(table, seriesKey(id));
        if (byName.put(key, size) != null)
          throw new IOException("Duplicate key within a file: " + key);
        names.add(key);
      }
      size++;
    }

    void trim() {
      ends = Arrays.copyOf(ends, size);
      time = Arrays.copyOf(time, size);
      value = Arrays.copyOf(value, size);
      if (NAMED) names.trimToSize();
    }

    int select(long rank) {
      int idx = Arrays.binarySearch(ends, rank + 1);
      if (idx < 0) idx = -idx - 1;
      if (idx >= size) throw new IllegalArgumentException("Sampling ticket outside directory");
      return NAMED ? byName.get(names.get(idx)) : idx;
    }

    String table(int idx) {
      for (int k = tables.size() - 1; k >= 0; k--)
        if (idx >= tables.get(k).first()) return tables.get(k).name();
      throw new IllegalArgumentException("No table for ordinal");
    }

    // Actual binary snapshot format. The implicit ordinal is the row in each array.
    static void string(DataOutput out, String s) throws IOException {
      byte[] data = s.getBytes(StandardCharsets.UTF_8);
      out.writeInt(data.length);
      out.write(data);
    }

    void write(DataOutput out) throws IOException {
      out.writeInt(size);
      for (int i = 0; i < size; i++) {
        out.writeLong(ends[i]);
        out.writeLong(time[i]);
        out.writeLong(value[i]);
      }
      out.writeInt(tables.size());
      for (var table : tables) {
        out.writeInt(table.first());
        string(out, table.name());
      }
      out.writeInt(multichunk.size());
      for (var item : multichunk.entrySet()) {
        out.writeInt(item.getKey());
        out.writeInt(item.getValue().length);
        for (long n : item.getValue()) out.writeLong(n);
      }
      out.writeBoolean(NAMED);
      if (NAMED) for (var key : names) string(out, key.key());
    }
  }

  static class CountBytes extends OutputStream {
    long count;

    public void write(int ignored) {
      count++;
    }

    public void write(byte[] b, int off, int len) {
      count += len;
    }
  }

  long[] summary(String path) throws IOException {
    Catalog c = new Catalog();
    long[] count = {0};
    try (var r = metadataReader(path)) {
      if (!r.isComplete()) return new long[] {-1, 0};
      scan(
          r,
          true,
          (id, t, v) -> {
            count[0]++;
            if (t.getStatistics().getCount() > input) c.add(id, t, v);
            return true;
          });
    }
    c.trim();
    files.put(path, c);
    return new long[] {count[0], c.total};
  }

  void resolveTickets(
      String path, Ticket[] tickets, TsFileSequenceReader r, Map<ChunkPair, List<Hit>> groups)
      throws IOException {
    Catalog c = files.get(path);
    if (c == null) throw new IOException("Missing shard directory: " + path);
    for (Ticket q : tickets) {
      int i = c.select(q.rank());
      long len = c.ends[i] - (i == 0 ? 0 : c.ends[i - 1]);
      // The physical time chunk identifies this file-local series even without storing its name.
      var w = assign(path, c.table(i), Long.toString(c.time[i]), len, q);
      long[] more = c.multichunk.get(i);
      if (more == null) hit(groups, w, q.slot(), 0, c.time[i], c.value[i], Math.toIntExact(len));
      else {
        long pos = 0;
        for (int j = 0; j < more.length && pos < w.start() + w.width(); j += 3) {
          int rows = Math.toIntExact(more[j + 2]);
          hit(groups, w, q.slot(), pos, more[j], more[j + 1], rows);
          pos += rows;
        }
        if (pos < w.start() + w.width()) throw new IOException("Window exceeds chunks");
      }
    }
  }

  long directoryBytes() throws IOException {
    var sink = new CountBytes();
    var out = new DataOutputStream(sink);
    out.writeInt(files.size());
    for (var entry : files.entrySet()) {
      Catalog.string(out, entry.getKey());
      entry.getValue().write(out);
    }
    out.flush();
    return sink.count;
  }

  public static void main(String[] args) throws Exception {
    try (var sampler = new OrdinalSampler()) {
      sampler.serve();
    }
  }
}
