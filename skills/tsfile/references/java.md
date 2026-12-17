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

## VARIANT fields in a Java Tablet

Use `TSDataType.VARIANT` for a table FIELD when the same column holds different
types across devices. For a tablet with the timestamps and tags already filled:

```java
tablet.addValue(0, "value", 100);                       // INT32
tablet.addValue(1, "value", 36.5);                      // DOUBLE
tablet.addValue(2, "value", TSDataType.TIMESTAMP, 1L);
tablet.addValue(3, 1, TSDataType.TEXT, "hello");       // column index 1
```

The explicit type must match an ordinary column's schema. For example, an
integer can be written as DOUBLE. For OBJECT use the chunk or path APIs.
Use the name-first Object overload to write null without a Java cast.
For a VARIANT field, `tablet.getValue(row, column)` returns a
`TsPrimitiveType` or null. Pass this value to `tablet.addValue("value", row, value)`
to preserve its logical type, including TIMESTAMP and DATE.

The tablet preserves per-row types across serialization. Device type checks
and writing physical TsFile chunks are separate from this batch API.
