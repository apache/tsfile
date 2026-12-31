<!--
    Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

        http://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.
-->

# Current Advanced APIs

Load only the section matching the task and verify exact constructors against
the listed current source.

## Row-window Queries

- C++ exposes `TsFileReader::queryByRow` for Tree paths and for Table columns,
  with `offset` and `limit`. The Table overload also accepts optional
  `tag_filter` and `field_filter` expressions followed by `batch_size`.
  `TsFileTreeReader::queryByRow` accepts device and measurement lists.
- Python exposes `query_tree_by_row` and `query_table_by_row`; Table queries
  accept `tag_filter`, `batch_size`, then `field_filter`. Use `col()` to build
  expressions for either filter. Row offsets count matching rows.
- Treat `limit < 0` as unlimited and reject negative offsets. Close or destroy
  every result set through the binding that created it.
- Table `TsFileReader::query` also has an overload combining start/end times,
  offset/limit, TAG and FIELD expressions, and batch size. Use `queryByRow`
  for a row window without time bounds. See the
  [C++ table query examples](properties-filters.md#c-table-queries).

## Timestamp Ordering

Strict order is default; equal timestamps can be preserved as separate rows.
Before writer creation, use Java config `setAllowNonDecreasingTimestamps(true)`,
C++ `common::set_allow_non_decreasing_timestamps(true)` (C: without `common::`),
or Python writer argument `allow_non_decreasing_timestamps=True` (default `False`).
This is process-wide, including Python constructor defaults; avoid conflicting
writers. Decreases remain invalid. See `properties-filters.md` for the persisted
policy; CLI `write` has no opt-in.

C++ non-aligned tree tablets require ordered timestamps across all rows,
including all-null rows. Each measurement's first non-null timestamp must
follow its own last written point, including across flushes and recovery.
An out-of-order tree record or tablet returns `E_OUT_OF_ORDER` before writing
any measurement. Python reports `OutOfOrderError`.

C++ tree records require unique measurement names. A duplicate returns
`E_INVALID_ARG` before any points are written under either timestamp policy.
Python reports `InvalidArgumentError`. Keep Tablet column names unique when
renaming columns.

C++ aligned table writes check each device's first timestamp against its last
accepted timestamp, including `INT64_MIN`, across tablets and chunk-group flushes.
Later rows for that device follow the configured order even when other devices'
rows appear in between. An out-of-order tablet
returns `E_OUT_OF_ORDER` before writing any of its rows. The writer can then
accept an ordered tablet and flush or close normally.

When reusing a C++ tablet, keep the row count passed to `Tablet::reset`
within its allocated capacity. Debug builds assert this limit at reset.
In release builds, a table write returns `E_OUT_OF_RANGE` for an oversized
tablet before reading its rows. Reset and refill the tablet to retry.

## Timeseries Metadata

- C++ `TsFileReader::get_timeseries_metadata()` returns metadata for all
  devices; its device-list overload restricts the request.
- Python `get_timeseries_metadata(device_ids=None)` keys the mapping by the
  device segments stored in the file. `None` selects all devices and `[]`
  returns an empty map. The current table writer omits trailing null TAGs.
  Stored nulls appear as `None` and the literal `"null"` stays a string.
  Older files may include trailing `None` segments. For selected devices,
  pass `DeviceID` objects from that file's `get_all_devices()`.
- C callers must use the all-devices or selected-devices declarations and the
  matching free routine in `tsfile_cwrapper.h`.

## Java TsBlock Write

Use `TableTsBlock2TsFileWriter` when the input is already a Table-model
`TsBlock`. Its constructor maps time, TAG, and FIELD column indexes and can
generate a monotonically increasing time column per device. Feed complete
blocks through `write(TsBlock)`, then close the writer. Build the mapping from
the current `TableSchema`; do not infer constructor positions from memory.

## Java Tablet Object and Size APIs

- Use `Tablet.addObjectPathValue` only for an `OBJECT` column; overloads accept
  a measurement name or column index and a `String` or `byte[]` path.
- Use `Tablet.serializedSize()` to allocate or validate the serialized Tablet
  payload. Do not replace it with a RAM-size estimate.

## Custom and Buffered Input

`TsFileSequenceReader` accepts a `TsFileInput`, enabling custom storage/input
implementations. For local buffered reads, construct `BufferedTsFileInput(Path,
bufferSize)` and pass it to the reader. Buffer size must be positive, and the
reader owns and closes the supplied input if initialization fails or when the
reader is closed.

C++ `TsFileReader::open(unique_ptr<RandomAccessReadFile>)` owns its source;
custom sources must handle short/concurrent reads. Writers borrow an open
`RandomAccessWriteFile*` through closure. For in-memory readback, move the closed
`MemoryRandomAccessWriteFile::release_data()` into `MemoryRandomAccessReadFile`.
`common::set_file_read_backend(common::FileReadBackend::MMAP)` affects new local
opens: PREAD is default, MMAP requires mapping, AUTO allows PREAD fallback.
Do not mutate mapped files; Python file objects (`python.md`) bypass this setting.

When the library is built with `ENABLE_S3=ON` and libcurl 7.42 or newer is found,
`open_s3_read_file(S3Options, &error)` returns an object-storage source that
issues HTTP range GETs with SigV4 signing (also used by the Python `s3://`
support). Leave both credential fields empty for anonymous access; an
incomplete key pair is rejected. Region inference recognizes regional AWS S3 and Alibaba OSS service hosts.
Set the bucket region explicitly when signing requests to S3 Transfer Acceleration or custom endpoints. For Alibaba OSS, use `https://s3.oss-<region>.aliyuncs.com` and
set `path_style = false`. Virtual-hosted bucket names must consist of DNS
labels. Object keys retain literal path segments.
The opening HEAD request and all range GETs use HTTP or HTTPS.
Opening requires a strong ETag, and each GET uses that ETag with `If-Match`.
The reader checks the offsets and total size in each 206 response. For a 200
response it consumes the prefix through the requested range. If the object
changes, reopen the reader to query the replacement. Wrap it in `make_cached_read_file` for block
caching: `ReadCacheOptions.prefetch_threads > 0` moves read-ahead onto
background workers (one contiguous block group per request) so several range
GETs are in flight at once. Cached and in-flight payloads share one per-reader byte budget.
A miss waits when that budget is exhausted. HEAD and GET retry HTTP 408, 429, and transient
failures; other 4xx responses return immediately. With `ENABLE_THREADS=OFF`, reads and read-ahead run synchronously. `s3_support_available()` reports whether the build
includes the backend.

## C++ Recovery and Append

Use `storage::RestorableTsFileIOWriter` to inspect and optionally truncate an
incomplete file before continuing a write. After `open(path, true)`, require
`has_crashed()` and `can_write()` before constructing `TsFileTreeWriter` or
`TsFileTableWriter` with the restorable writer. The recovered schema is used;
do not register a replacement schema. A complete file reports
`can_write() == false`. Keep the restorable writer alive longer than the facade
writer and preserve increasing timestamps beyond the recovered last values.
For table writes, recovery counts all stored TAG positions when inferring the
schema. Omitting trailing null TAGs or supplying them as null addresses the
same device, including in files from older writers. An append earlier than
that device's last timestamp returns `E_OUT_OF_ORDER`.

Tree recovery restores alignment per device, including when aligned and
non-aligned devices share a path prefix. The recovered timestamp boundary is per
device for aligned writes and per measurement for non-aligned writes.

## Java BitMap Ranges

Use `markRange(start, length)` and `unmarkRange(start, length)` for mutations,
and `isRangeAnyMarked`, `isRangeAllMarked`, or `isRangeNoneMarked` for range
tests. Ranges are `(start, length)`, not `(start, end)`; empty ranges return
`false`, `true`, and `true`, respectively. Out-of-bounds ranges throw.

## Java Aligned-Chunk Statistics

The `AlignedChunkWriterImpl` constructors that accept
`ignoreTimeForFirstLastValue` can select each value measurement's first and
last statistics by page merge order. Set it to `true` when timestamp order
differs from write order. Timestamp bounds remain chronological. The default
`false` preserves timestamp-based first/last selection for the writer.
Recovery merges aligned value statistics in write order, which gives the same
endpoints for legacy writes with sorted timestamps.

## Source Anchors

- Row queries: `cpp/src/reader/tsfile_reader.h`,
  `cpp/src/reader/tsfile_tree_reader.h`, and `python/tsfile/tsfile_reader.pyx`
- Metadata: those readers, `cpp/src/cwrapper/tsfile_cwrapper.h`,
  `python/tsfile/schema.py`, and `python/tests/test_reader_metadata.py`
- TsBlock: `java/tsfile/src/main/java/org/apache/tsfile/write/v4/TableTsBlock2TsFileWriter.java`
- Tablet: `java/tsfile/src/main/java/org/apache/tsfile/write/record/Tablet.java`
- Input: `TsFileSequenceReader.java`, `TsFileInput.java`, and
  `BufferedTsFileInput.java` under
  `java/tsfile/src/main/java/org/apache/tsfile/read/reader/`
- Recovery: `cpp/src/file/restorable_tsfile_io_writer.h` and the current C++
  Tree/Table writer headers and recovery tests
- Timestamp/backend config: `cpp/src/common/global.h`, Java `TSFileConfig.java`,
  and the Python writer bindings
- Random access: `cpp/src/file/random_access_*_file.h` and `memory_random_access_*_file.h`
- BitMap: `java/common/src/main/java/org/apache/tsfile/utils/BitMap.java` and
  `java/tsfile/src/test/java/org/apache/tsfile/utils/BitMapTest.java`
