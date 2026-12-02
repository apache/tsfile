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

import org.apache.tsfile.encoding.decoder.Decoder;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.header.ChunkHeader;
import org.apache.tsfile.file.header.PageHeader;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.TimeseriesMetadata;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.EncryptionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.TsFileSequenceReaderTimeseriesMetadataIterator;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutput;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.FloatBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

/** TimeBench aligned FLOAT values. File summaries contain no sequence keys or offsets. */
public class WindowSampler implements AutoCloseable {
  final DataInputStream in = new DataInputStream(new BufferedInputStream(System.in));
  final DataOutputStream out = new DataOutputStream(new BufferedOutputStream(System.out));
  final List<Part> parts = new ArrayList<>();
  Window[] windows;
  int input, context, output, mtp;
  long resolveNanos, headerNanos;
  static final boolean PROFILE = "1".equals(System.getenv("SAMPLING_READ_PROFILE"));
  final ReadProfile profile = PROFILE ? new ReadProfile() : null;

  static final class ReadProfile {
    final List<java.lang.management.GarbageCollectorMXBean> beans =
        java.lang.management.ManagementFactory.getGarbageCollectorMXBeans();
    long started, io, decode, emit, elapsed, gcCount, gcMs, heap, gorillaRows;

    long collections(boolean time) {
      long sum = 0;
      for (var bean : beans) sum += time ? bean.getCollectionTime() : bean.getCollectionCount();
      return sum;
    }

    void begin() {
      io = decode = emit = gorillaRows = 0;
      gcCount = collections(false);
      gcMs = collections(true);
      heap = Runtime.getRuntime().totalMemory();
      started = System.nanoTime();
    }

    void finish(long emitStarted) {
      long end = System.nanoTime();
      elapsed = end - started;
      emit = end - emitStarted;
      gcCount = collections(false) - gcCount;
      gcMs = collections(true) - gcMs;
    }

    void write(DataOutput out) throws IOException {
      for (long n : new long[] {io, decode, emit, elapsed, gcCount, gcMs, heap, gorillaRows})
        out.writeLong(n);
    }
  }

  record Ticket(long rank, int slot, long seed) {}

  record Window(
      String path, String table, String key, String field, long length, long start, int width) {}

  record Hit(int slot, int dest, int lo, int hi) {}

  record ChunkPair(long time, long value, int rows) {}

  record Page(
      String path, long headerStart, long offset, PageHeader header, ChunkHeader chunk, int rows) {}

  record Part(Page page, Hit region) {}

  interface Visit {
    boolean series(IDeviceID device, TimeseriesMetadata time, TimeseriesMetadata value)
        throws IOException;
  }

  // A bounded byte cache scoped to the open file's metadata scan.
  static final class BufferedMetadataInput implements org.apache.tsfile.read.reader.TsFileInput {
    static final int BLOCK = 64 * 1024;
    static final int SLOTS = 4;
    final String path;
    final java.nio.channels.FileChannel channel;
    final long size;
    final byte[][] cache = new byte[SLOTS][BLOCK];
    final long[] tags = new long[SLOTS];
    final int[] valid = new int[SLOTS];
    long cursor;

    BufferedMetadataInput(String path) throws IOException {
      this.path = path;
      channel = java.nio.channels.FileChannel.open(java.nio.file.Path.of(path));
      size = channel.size();
      Arrays.fill(tags, -1);
    }

    public long size() {
      return size;
    }

    public long position() {
      return cursor;
    }

    public BufferedMetadataInput position(long offset) {
      if (offset < 0) throw new IllegalArgumentException("Negative file offset");
      cursor = offset;
      return this;
    }

    public String getFilePath() {
      return path;
    }

    public void close() throws IOException {
      channel.close();
    }

    private int slot(long offset) throws IOException {
      long block = offset / BLOCK;
      int slot = (int) (block % SLOTS);
      if (tags[slot] != block) {
        ByteBuffer dest = ByteBuffer.wrap(cache[slot]);
        long start = block * BLOCK;
        int length = (int) Math.min(BLOCK, size - start);
        dest.limit(length);
        while (dest.hasRemaining()) {
          int n = channel.read(dest, start + dest.position());
          if (n <= 0) throw new EOFException("Metadata file changed: " + path);
        }
        valid[slot] = length;
        tags[slot] = block;
      }
      return slot;
    }

    public int read(ByteBuffer dest, long offset) throws IOException {
      if (!dest.hasRemaining()) return 0;
      if (offset < 0) throw new IllegalArgumentException("Negative file offset");
      if (offset >= size) return -1;
      if (dest.remaining() >= BLOCK) return channel.read(dest, offset);
      int copied = 0;
      while (dest.hasRemaining() && offset < size) {
        int s = slot(offset);
        int within = (int) (offset % BLOCK);
        int n = Math.min(dest.remaining(), valid[s] - within);
        dest.put(cache[s], within, n);
        copied += n;
        offset += n;
      }
      return copied;
    }

    public int read(ByteBuffer dest) throws IOException {
      int n = read(dest, cursor);
      if (n > 0) cursor += n;
      return n;
    }

    public InputStream wrapAsInputStream() {
      return new InputStream() {
        public int read() throws IOException {
          if (cursor >= size) return -1;
          int s = slot(cursor);
          int octet = Byte.toUnsignedInt(cache[s][(int) (cursor % BLOCK)]);
          cursor++;
          return octet;
        }

        public int read(byte[] bytes, int off, int len) throws IOException {
          return BufferedMetadataInput.this.read(ByteBuffer.wrap(bytes, off, len));
        }

        public long skip(long n) {
          long step = Math.min(Math.max(n, 0), Math.max(0, size - cursor));
          cursor += step;
          return step;
        }

        public int available() {
          return (int) Math.min(Integer.MAX_VALUE, Math.max(0, size - cursor));
        }

        public void close() throws IOException {
          BufferedMetadataInput.this.close();
        }
      };
    }
  }

  static final boolean BUFFER_METADATA = "1".equals(System.getenv("INDEX_FREE_BUFFERED_METADATA"));

  static TsFileSequenceReader metadataReader(String path) throws IOException {
    if (!BUFFER_METADATA) return new TsFileSequenceReader(path);
    return new TsFileSequenceReader(new BufferedMetadataInput(path));
  }

  static final String FIELD = System.getenv().getOrDefault("SAMPLING_FIELD", "");

  static String seriesKey(IDeviceID id) {
    if (FIELD.isEmpty()) return id.segment(1).toString();
    StringBuilder key = new StringBuilder(FIELD);
    for (int i = 1; i < id.segmentNum(); i++) {
      Object tag = id.segment(i);
      if (tag == null) key.append(":-1:");
      else {
        String s = tag.toString();
        key.append(':').append(s.length()).append(':').append(s);
      }
    }
    return key.toString();
  }

  static void scan(TsFileSequenceReader r, boolean chunks, Visit visitor) throws IOException {
    var it = new TsFileSequenceReaderTimeseriesMetadataIterator(r, chunks, 1024);
    IDeviceID current = null;
    TimeseriesMetadata time = null;
    while (it.hasNext()) {
      for (var entry : it.next().entrySet()) {
        var id = entry.getKey();
        if (!id.equals(current)) {
          current = id;
          time = null;
        }
        for (var m : entry.getValue()) {
          if (m.getMeasurementId().isEmpty()) {
            time = m;
            continue;
          }
          if (m.getStatistics().getCount() == 0) continue;
          if (!FIELD.isEmpty()) {
            if (!FIELD.equals(m.getMeasurementId())) continue;
            if (time == null
                || (m.getTsDataType() != TSDataType.DOUBLE
                    && m.getTsDataType() != TSDataType.FLOAT))
              throw new IOException(
                  "Selected field requires an aligned FLOAT/DOUBLE: " + id + "/" + FIELD);
          } else if (time == null
              || m.getTsDataType() != TSDataType.FLOAT
              || !m.getMeasurementId().equals("value")
              || id.segmentNum() != 2)
            throw new IOException(
                "Outside supported aligned TimeBench schema: " + id + "/" + m.getMeasurementId());
          if (!visitor.series(id, time, m)) return;
        }
      }
    }
  }

  long[] summary(String path) throws IOException {
    long[] a = {0, 0};
    try (var r = metadataReader(path)) {
      if (!r.isComplete()) return new long[] {-1, 0};
      scan(
          r,
          false,
          (id, t, v) -> {
            long n = t.getStatistics().getCount();
            a[0]++;
            if (n > input) a[1] = Math.addExact(a[1], n);
            return true;
          });
    }
    return a;
  }

  String string() throws IOException {
    int n = in.readInt();
    return new String(in.readNBytes(n), StandardCharsets.UTF_8);
  }

  void string(String s) throws IOException {
    byte[] b = s.getBytes(StandardCharsets.UTF_8);
    out.writeInt(b.length);
    out.write(b);
  }

  void summaries() throws Exception {
    int count = in.readInt();
    var pool = Executors.newFixedThreadPool(4);
    try {
      List<Future<long[]>> results = new ArrayList<>();
      for (int i = 0; i < count; i++) {
        String p = string();
        results.add(pool.submit(() -> summary(p)));
      }
      for (var f : results) for (long x : f.get()) out.writeLong(x);
    } finally {
      pool.shutdownNow();
    }
  }

  Window assign(String path, String table, String key, long len, Ticket ticket) {
    long tail = output + (long) mtp * input;
    long width = len < tail ? len : Math.min((len - tail) / input, context / input) * input + tail;
    long start = new SplittableRandom(ticket.seed()).nextLong(len - width + 1);
    Window w =
        new Window(
            path,
            table,
            key,
            FIELD.isEmpty() ? "value" : FIELD,
            len,
            start,
            Math.toIntExact(width));
    windows[ticket.slot()] = w;
    return w;
  }

  static void hit(
      Map<ChunkPair, List<Hit>> groups,
      Window w,
      int slot,
      long pos,
      long timeOffset,
      long valueOffset,
      int rows) {
    long lo = Math.max(w.start(), pos), hi = Math.min(w.start() + w.width(), pos + rows);
    if (hi > lo) {
      var chunk = new ChunkPair(timeOffset, valueOffset, rows);
      groups
          .computeIfAbsent(chunk, k -> new ArrayList<>())
          .add(
              new Hit(
                  slot,
                  Math.toIntExact(lo - w.start()),
                  Math.toIntExact(lo - pos),
                  Math.toIntExact(hi - pos)));
    }
  }

  void fromMetadata(
      String path,
      IDeviceID id,
      TimeseriesMetadata time,
      TimeseriesMetadata value,
      Ticket ticket,
      Map<ChunkPair, List<Hit>> groups)
      throws IOException {
    var w = assign(path, id.getTableName(), seriesKey(id), time.getStatistics().getCount(), ticket);
    var ts = time.getChunkMetadataList();
    var vs = value.getChunkMetadataList();
    if (ts.size() != vs.size()) throw new IOException("Unpaired time/value chunks: " + path);
    long pos = 0;
    for (int i = 0; i < ts.size() && pos < w.start() + w.width(); ++i) {
      int rows = Math.toIntExact(ts.get(i).getStatistics().getCount());
      hit(
          groups,
          w,
          ticket.slot(),
          pos,
          ts.get(i).getOffsetOfChunkHeader(),
          vs.get(i).getOffsetOfChunkHeader(),
          rows);
      pos += rows;
    }
    if (pos < w.start() + w.width()) throw new IOException("Window exceeds physical chunks");
  }

  void resolveTickets(
      String path, Ticket[] tickets, TsFileSequenceReader r, Map<ChunkPair, List<Hit>> byChunk)
      throws IOException {
    int[] next = {0};
    long[] base = {0};
    scan(
        r,
        true,
        (id, t, v) -> {
          long len = t.getStatistics().getCount();
          if (len <= input) return true;
          long end = Math.addExact(base[0], len);
          while (next[0] < tickets.length && tickets[next[0]].rank() < end)
            fromMetadata(path, id, t, v, tickets[next[0]++], byChunk);
          base[0] = end;
          return next[0] < tickets.length;
        });
    if (next[0] != tickets.length) throw new IOException("Invalid sampling mass for " + path);
  }

  void planFile() throws IOException {
    String path = string();
    int n = in.readInt();
    Ticket[] tickets = new Ticket[n];
    for (int i = 0; i < n; i++) tickets[i] = new Ticket(in.readLong(), in.readInt(), in.readLong());
    Arrays.sort(tickets, Comparator.comparingLong(Ticket::rank));
    Map<ChunkPair, List<Hit>> byChunk = new LinkedHashMap<>();
    try (var r = metadataReader(path)) {
      long before = System.nanoTime();
      resolveTickets(path, tickets, r, byChunk);
      resolveNanos += System.nanoTime() - before;
      if (!BUFFER_METADATA) {
        locateGroup(path, r, byChunk);
        return;
      }
    }
    // Data-area chunk and page headers keep their original reader and access pattern.
    try (var r = new TsFileSequenceReader(path)) {
      locateGroup(path, r, byChunk);
    }
  }

  void locateGroup(String path, TsFileSequenceReader r, Map<ChunkPair, List<Hit>> groups)
      throws IOException {
    long before = System.nanoTime();
    for (var e : groups.entrySet()) locatePages(path, r, e.getKey(), e.getValue());
    headerNanos += System.nanoTime() - before;
  }

  static ChunkHeader chunk(TsFileSequenceReader r, long offset) throws IOException {
    r.position(offset);
    return r.readChunkHeader(r.readMarker());
  }

  static boolean many(ChunkHeader h) {
    return (h.getChunkType() & 63) == 1;
  }

  void locatePages(String path, TsFileSequenceReader r, ChunkPair pair, List<Hit> hits)
      throws IOException {
    int needed = 0;
    for (Hit hit : hits) needed = Math.max(needed, hit.hi());
    var vh = chunk(r, pair.value());
    long valueStart = r.position(), vend = valueStart + vh.getDataSize();
    List<Integer> counts = new ArrayList<>();
    if (vh.getDataSize() > 0 && !many(vh)) {
      // A single aligned value page uses the timeline length already in the catalog.
      counts.add(pair.rows());
    } else {
      var th = chunk(r, pair.time());
      long tend = r.position() + th.getDataSize();
      int covered = 0;
      while (covered < needed && r.position() < tend) {
        var ph = r.readPageHeader(th.getDataType(), many(th));
        int nrows = many(th) ? Math.toIntExact(ph.getNumOfValues()) : pair.rows();
        counts.add(nrows);
        covered = Math.addExact(covered, nrows);
        r.skipPageData(ph);
      }
      if (covered < needed || covered > pair.rows())
        throw new IOException("Invalid aligned time pages: " + path);
      r.position(valueStart);
    }
    int row = 0;
    for (int rows : counts) {
      boolean emptyChunk = vh.getDataSize() == 0;
      if (!emptyChunk && r.position() >= vend) throw new IOException("Missing aligned value page");
      long headerStart = r.position();
      var ph = emptyChunk ? null : r.readPageHeader(vh.getDataType(), many(vh));
      Page p = new Page(path, headerStart, r.position(), ph, vh, rows);
      for (Hit h : hits) {
        int lo = Math.max(h.lo(), row), hi = Math.min(h.hi(), row + rows);
        if (hi > lo)
          parts.add(new Part(p, new Hit(h.slot(), h.dest() + lo - h.lo(), lo - row, hi - row)));
      }
      if (!emptyChunk) r.skipPageData(ph);
      row += rows;
    }
    if (row < needed || r.position() > vend || (row == pair.rows() && r.position() != vend))
      throw new IOException("Time/value page boundaries disagree: " + path);
  }

  // Gorilla FLOAT fields are MSB first. Keep up to 63 pending bits so that most
  // fields can be consumed without the stock per-byte unpack loop.
  static final class GorillaFloatReader {
    final ByteBuffer bytes;
    long bits;
    int available, previous, width = 32, trailing;
    boolean first = true;

    GorillaFloatReader(ByteBuffer bytes) {
      this.bytes = bytes.order(ByteOrder.BIG_ENDIAN);
    }

    int take(int n) {
      if (available < n && bytes.remaining() >= 4) {
        bits = (bits << 32) | Integer.toUnsignedLong(bytes.getInt());
        available += 32;
      }
      while (available < n) {
        bits = (bits << 8) | Byte.toUnsignedInt(bytes.get());
        available += 8;
      }
      available -= n;
      return (int) (bits >>> available) & (-1 >>> (32 - n));
    }

    float next() throws IOException {
      if (first) {
        previous = take(32);
        first = false;
      } else if (take(1) != 0) {
        if (take(1) != 0) {
          int field = take(10);
          width = (field & 31) + 1;
          trailing = 32 - (field >>> 5) - width;
          if (trailing < 0) throw new IOException("Invalid Gorilla FLOAT bit window");
        }
        previous ^= take(width) << trailing;
      }
      return Float.intBitsToFloat(previous);
    }
  }

  static void decodeGorilla(ByteBuffer data, int bitmap, int endRow, float[] values)
      throws IOException {
    GorillaFloatReader reader = new GorillaFloatReader(data);
    for (int row = 0; row < endRow; ) {
      int mask = Byte.toUnsignedInt(data.get(bitmap + (row >>> 3)));
      int end = Math.min(endRow, row + 8);
      if (mask == 255) {
        while (row < end) values[row++] = reader.next();
      } else {
        while (row < end) {
          values[row++] = (mask & 128) != 0 ? reader.next() : Float.NaN;
          mask <<= 1;
        }
      }
    }
  }

  float[] decode(TsFileSequenceReader r, Page p, int endRow, float[] values) throws IOException {
    if (values == null || values.length < endRow) values = new float[endRow];
    if (p.header() == null || p.header().getUncompressedSize() == 0) {
      Arrays.fill(values, 0, endRow, Float.NaN);
      return values;
    }
    long ioStart = PROFILE ? System.nanoTime() : 0;
    r.position(p.offset());
    ByteBuffer data = r.readPage(p.header(), p.chunk().getCompressionType());
    long decodeStart = PROFILE ? System.nanoTime() : 0;
    if (PROFILE) profile.io += decodeStart - ioStart;
    int rows = data.getInt();
    if (rows != p.rows()) throw new IOException("Bitmap/timeline mismatch");
    int bitmap = data.position();
    data.position(bitmap + (rows + 7) / 8);
    if (p.chunk().getDataType() == TSDataType.FLOAT
        && p.chunk().getEncodingType() == TSEncoding.GORILLA) {
      decodeGorilla(data, bitmap, endRow, values);
    } else {
      Decoder decoder =
          Decoder.getDecoderByType(p.chunk().getEncodingType(), p.chunk().getDataType());
      boolean doubles = p.chunk().getDataType() == TSDataType.DOUBLE;
      for (int i = 0; i < endRow; i++) {
        if ((data.get(bitmap + i / 8) & (128 >>> (i % 8))) == 0) values[i] = Float.NaN;
        else values[i] = doubles ? (float) decoder.readDouble(data) : decoder.readFloat(data);
      }
    }
    if (PROFILE) {
      profile.decode += System.nanoTime() - decodeStart;
      if (p.chunk().getEncodingType() == org.apache.tsfile.file.metadata.enums.TSEncoding.GORILLA)
        profile.gorillaRows += endRow;
    }
    return values;
  }

  static final class RangeInput implements org.apache.tsfile.read.reader.TsFileInput {
    final org.apache.tsfile.read.reader.LocalTsFileInput base;
    ByteBuffer data;
    long start, served;

    RangeInput(String file) throws IOException {
      base = new org.apache.tsfile.read.reader.LocalTsFileInput(java.nio.file.Path.of(file));
    }

    void load(long lo, long hi) throws IOException {
      start = lo;
      data = ByteBuffer.allocate(Math.toIntExact(hi - lo));
      while (data.hasRemaining())
        if (base.read(data, lo + data.position()) <= 0) throw new EOFException();
      data.flip();
    }

    boolean contains(long pos, int length) {
      return data != null && pos >= start && pos + length <= start + data.limit();
    }

    public int read(ByteBuffer dest, long pos) throws IOException {
      if (!contains(pos, dest.remaining())) return base.read(dest, pos);
      int n = dest.remaining();
      dest.put(data.array(), Math.toIntExact(pos - start), n);
      served += n;
      return n;
    }

    public int read(ByteBuffer dest) throws IOException {
      long pos = base.position();
      if (!contains(pos, dest.remaining())) return base.read(dest);
      int n = read(dest, pos);
      base.position(pos + n);
      return n;
    }

    public long size() throws IOException {
      return base.size();
    }

    public long position() throws IOException {
      return base.position();
    }

    public RangeInput position(long pos) throws IOException {
      base.position(pos);
      return this;
    }

    public String getFilePath() {
      return base.getFilePath();
    }

    public InputStream wrapAsInputStream() throws IOException {
      return base.wrapAsInputStream();
    }

    public void close() throws IOException {
      base.close();
    }
  }

  // One pair of temporary buffers per batch. Decoding is sequential, so readers
  // for different files can share storage without retaining any decoded page.
  static final class PageBuffers {
    byte[] compressed = new byte[0], plain = new byte[0];
    final org.apache.tsfile.compress.IUnCompressor lz4 =
        org.apache.tsfile.compress.IUnCompressor.getUnCompressor(CompressionType.LZ4);
  }

  static final class RangeReader extends TsFileSequenceReader {
    final RangeInput input;
    final PageBuffers buffers;
    Boolean cleartext;

    RangeReader(RangeInput input, PageBuffers buffers) throws IOException {
      super(input);
      this.input = input;
      this.buffers = buffers;
    }

    @Override
    public ByteBuffer readPage(PageHeader header, CompressionType type) throws IOException {
      if (type != CompressionType.LZ4 || header.getUncompressedSize() == 0)
        return super.readPage(header, type);
      long offset = position();
      if (cleartext == null) {
        var decryptor = org.apache.tsfile.encrypt.IDecryptor.getDecryptor(getEncryptParam());
        cleartext =
            decryptor == null || decryptor.getEncryptionType() == EncryptionType.UNENCRYPTED;
        position(offset);
      }
      if (!cleartext) return super.readPage(header, type);
      int packed = header.getCompressedSize(), raw = header.getUncompressedSize();
      if (buffers.compressed.length < packed) buffers.compressed = new byte[packed];
      if (buffers.plain.length < raw) buffers.plain = new byte[raw];
      ByteBuffer dest = ByteBuffer.wrap(buffers.compressed, 0, packed);
      while (dest.hasRemaining()) {
        if (input.read(dest) <= 0) throw new EOFException("Incomplete compressed value page");
      }
      int restored = buffers.lz4.uncompress(buffers.compressed, 0, packed, buffers.plain, 0);
      if (restored != raw) throw new IOException("LZ4 page length mismatch");
      return ByteBuffer.wrap(buffers.plain, 0, raw);
    }
  }

  static long adjacentEnd(List<Part> order, int i, Page first) {
    long end = first.offset() + first.header().getCompressedSize();
    for (int j = i + 1; j < order.size(); j++) {
      Page next = order.get(j).page();
      if (!next.path().equals(first.path()) || next.header() == null || next.headerStart() > end)
        break;
      long extended = Math.max(end, next.offset() + next.header().getCompressedSize());
      if (extended - first.offset() > 16L * 1024 * 1024) break;
      end = extended;
    }
    return end;
  }

  void readBatch(boolean sequential, int first, int count, boolean coalesce) throws IOException {
    if (first < 0 || count < 0 || count > windows.length - first)
      throw new IOException("Invalid batch range");
    if (PROFILE) profile.begin();
    var order = new ArrayList<Part>();
    for (var p : parts)
      if (p.region().slot() >= first && p.region().slot() < first + count) order.add(p);
    if (sequential)
      order.sort(
          Comparator.comparing((Part p) -> p.page().path())
              .thenComparingLong(p -> p.page().offset()));
    else
      order.sort(
          Comparator.comparingInt((Part p) -> p.region().slot())
              .thenComparingInt(p -> p.region().dest()));
    float[][] batch = new float[count][];
    int[] filled = new int[count];
    for (int i = 0; i < count; i++) batch[i] = new float[windows[first + i].width()];
    // Identical eight-reader LRU and one decoded page in both schedules.
    LinkedHashMap<String, TsFileSequenceReader> readers = new LinkedHashMap<>(16, .75f, true);
    Page last = null;
    float[] values = null;
    long pages = 0, rows = 0, bytes = 0, switches = 0, backtracks = 0;
    long requests = 0, transferBytes = 0;
    RangeInput active = null;
    PageBuffers buffers = coalesce ? new PageBuffers() : null;
    try {
      for (int partIndex = 0; partIndex < order.size(); partIndex++) {
        Part part = order.get(partIndex);
        Page p = part.page();
        Hit h = part.region();
        if (last == null
            || !last.path().equals(p.path())
            || last.offset() != p.offset()
            || last.header() != p.header()) {
          if (last != null && !last.path().equals(p.path())) switches++;
          if (last != null && last.path().equals(p.path()) && last.offset() > p.offset())
            backtracks++;
          var r = readers.get(p.path());
          if (r == null) {
            if (readers.size() == 8) {
              String eldest = readers.keySet().iterator().next();
              readers.remove(eldest).close();
            }
            r =
                coalesce
                    ? new RangeReader(new RangeInput(p.path()), buffers)
                    : new TsFileSequenceReader(p.path());
            readers.put(p.path(), r);
          }
          if (p.header() != null && p.header().getCompressedSize() > 0) {
            int size = p.header().getCompressedSize();
            if (coalesce) {
              RangeInput input = ((RangeReader) r).input;
              if (active != null && active != input) active.data = null;
              active = input;
              if (!input.contains(p.offset(), size)) {
                input.data = null;
                long end = adjacentEnd(order, partIndex, p);
                if (end > p.offset() + size) {
                  long ioStart = PROFILE ? System.nanoTime() : 0;
                  input.load(p.offset(), end);
                  if (PROFILE) profile.io += System.nanoTime() - ioStart;
                }
                requests++;
                transferBytes += end - p.offset();
              }
            } else {
              requests++;
              transferBytes += size;
            }
          }
          boolean inRange =
              coalesce
                  && p.header() != null
                  && p.header().getCompressedSize() > 0
                  && active.contains(p.offset(), p.header().getCompressedSize());
          long delivered = inRange ? active.served : 0;
          int endRow = h.hi();
          for (int j = partIndex + 1; j < order.size(); j++) {
            Page next = order.get(j).page();
            if (next.header() != p.header()
                || next.offset() != p.offset()
                || !next.path().equals(p.path())) break;
            endRow = Math.max(endRow, order.get(j).region().hi());
          }
          values = decode(r, p, endRow, values);
          last = p;
          if (inRange && active.served - delivered != p.header().getCompressedSize())
            throw new IOException("Range bypassed by page decoder");
          if (p.header() != null && p.header().getCompressedSize() > 0) {
            pages++;
            rows += endRow;
            bytes += p.header().getCompressedSize();
          }
        }
        System.arraycopy(values, h.lo(), batch[h.slot() - first], h.dest(), h.hi() - h.lo());
        filled[h.slot() - first] += h.hi() - h.lo();
      }
    } finally {
      for (var r : readers.values()) r.close();
    }
    long emitStart = PROFILE ? System.nanoTime() : 0;
    for (long x : new long[] {pages, rows, bytes, switches, backtracks}) out.writeLong(x);
    if (coalesce) {
      out.writeLong(requests);
      out.writeLong(transferBytes);
    }
    ByteBuffer wire = ByteBuffer.allocate(64 * 1024).order(ByteOrder.LITTLE_ENDIAN);
    FloatBuffer packed = wire.asFloatBuffer();
    for (int i = 0; i < batch.length; i++) {
      if (filled[i] != batch[i].length) throw new IOException("Incomplete window");
      for (int pos = 0; pos < batch[i].length; ) {
        int n = Math.min(packed.remaining(), batch[i].length - pos);
        packed.put(batch[i], pos, n);
        pos += n;
        if (!packed.hasRemaining()) {
          out.write(wire.array());
          packed.clear();
        }
      }
    }
    out.write(wire.array(), 0, packed.position() * Float.BYTES);
    if (PROFILE) {
      out.flush();
      profile.finish(emitStart);
    }
  }

  long directoryBytes() throws IOException {
    return 0;
  }

  void serve() throws Exception {
    out.writeInt(0x57494e31);
    out.flush();
    while (true) {
      int op = in.read();
      if (op < 0 || op == 0) return;
      switch (op) {
        case 1 -> {
          input = in.readInt();
          context = in.readInt();
          output = in.readInt();
          mtp = in.readInt();
          summaries();
        }
        case 2 -> {
          resolveNanos = 0;
          headerNanos = 0;
          windows = new Window[in.readInt()];
          parts.clear();
          int files = in.readInt();
          for (int i = 0; i < files; i++) planFile();
          for (var w : windows) {
            string(w.path());
            string(w.table());
            string(w.key());
            string(w.field());
            out.writeLong(w.length());
            out.writeLong(w.start());
            out.writeInt(w.width());
          }
        }
        case 3, 4 -> readBatch(op == 4, 0, windows.length, false);
        case 5, 6 -> readBatch(op == 6, in.readInt(), in.readInt(), false);
        case 8 -> readBatch(true, in.readInt(), in.readInt(), true);
        case 10 -> {
          if (!PROFILE) throw new IOException("Read profiling disabled");
          profile.write(out);
        }
        case 9 -> {
          out.writeLong(resolveNanos);
          out.writeLong(headerNanos);
        }
        case 7 -> out.writeLong(directoryBytes());
        default -> throw new IOException("Unknown command " + op);
      }
      out.flush();
    }
  }

  public void close() throws IOException {
    out.flush();
  }

  public static void main(String[] args) throws Exception {
    try (var s = new WindowSampler()) {
      s.serve();
    }
  }
}
