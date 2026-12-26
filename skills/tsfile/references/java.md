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

# Java SDK

Use this reference only for Java SDK work. Resolve the dependency version from
the target project or current checkout before using an API.

## Tree-Model Write

```java
try (TsFileTreeWriter writer =
    new TsFileTreeWriterBuilder().file(new File("data.tsfile")).build()) {
  writer.registerTimeseries(
      "device1", new MeasurementSchema("temperature", TSDataType.FLOAT));
  TSRecord record =
      new TSRecord("device1", 1L).addPoint("temperature", 20.5f);
  writer.write(record);
}
```

For the current v4 API, the constructor order is
`TSRecord(deviceId, timestamp)` and the tree writer method is `write`. Avoid
deprecated `TsFileWriter.registerTimeseries(Path, ...)` examples from older
source lines.

## Table-Model Read

After a table query's `ResultSet.next()` returns `true`, the timestamp is
available at column 1, and `isNull(1)` returns `false` for that row.
The requested columns start at index 2. Column names are case-insensitive:
if the query includes a field named `time`, `isNull("Time")` checks that field.

## Tree-Model Read

```java
try (ITsFileTreeReader reader =
        new TsFileTreeReaderBuilder().file(new File("data.tsfile")).build();
    ResultSet rows =
        reader.query(
            List.of("device1"),
            List.of("temperature"),
            Long.MIN_VALUE,
            Long.MAX_VALUE)) {
  while (rows.next()) {
    Float value =
        rows.isNull("device1.temperature")
            ? null
            : rows.getFloat("device1.temperature");
  }
}
```

When using `rows.iterator()`, check each `TSRecord.dataPointList` entry for
`null` before reading it. Index 0 holds the device ID. Measurements start at
index 1 in request order and keep their slots when a value is missing. For
`TsFileReader` queries that return a `RowRecord`, use `row.isNull(i)` before
reading `row.getField(i)`. Field indexes start at 0.

## Checking multiple measurements of one device

Use `TsFileSequenceReader.readBloomFilter()` to obtain the file's
`org.apache.tsfile.utils.BloomFilter`. If it returns `null`, check the file's
metadata for all requested measurements. Otherwise, pass a non-null `IDeviceID`
and a non-null collection to `filter.mightContainBatch(device, measurements)`.
An individual `null` name has a clear bit. Bit positions in the returned
`BitSet` follow the collection's iteration order. A clear bit rules out the
corresponding measurement. A set bit requires checking the file's metadata.
Use an ordered collection when matching positions back to measurement names.
An empty measurement name probes the time column. For an empty device ID, the
lookup checks both supported path forms, for example `s1` and `.s1`.

For a mutable set of candidates, call
`filter.removeNotExistingMeasurements(device, pending, onAbsent)`.
It removes each name that the filter rules out and calls `onAbsent` with the
device and removed name. Pass the remaining set directly to the metadata reader.

## Guidance

- Prefer `Tablet` for batch writes and `TSRecord` for genuinely record-oriented
  flows.
- Use try-with-resources for writers, readers, and result sets.
- Use `java/examples/` from the target checkout as executable API documentation.
- For external projects, use an available release instead of assuming the
  checkout snapshot is publicly deployed.
- Confirm Tree versus Table examples before adapting a class with a similar
  name.
