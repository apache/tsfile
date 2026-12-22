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

[English](./README.md) | [中文](./README-zh.md)
# TsFile Java Document
<p align="center">
  <img src="https://www.apache.org/logos/originals/tsfile.svg"
       alt="TsFile Logo"
       width="400"/>
</p>

## Use TsFile

### Add TsFile as a dependency in Maven

The current version is `2.5.0`

```xml  
<dependencies>
    <dependency>
      <groupId>org.apache.tsfile</groupId>
      <artifactId>tsfile</artifactId>
      <version>2.5.0</version>
    </dependency>
</dependencies>
```

### OSGi and Eclipse RCP

For builds from this branch, install `tsfile-<version>-jar-with-dependencies.jar` as the
`org.apache.tsfile` bundle. If you used the standard JAR as a bundle, replace it in your
target platform. The bundle includes `common` and the runtime dependencies. Applications
using Maven on a regular classpath can keep the dependency above.

To build the bundle from the repository root, run
`./mvnw -P with-java,get-jar-with-dependencies -pl java/tsfile -am package`.
The bundle is written to `java/tsfile/target/`.

### TsFile Java API

#### Write Data

Data written is through TsFileWriter.

1. Construct TsFileWriter

 
    ```java
    File f = new File("test.tsfile");
    TsFileWriter tsFileWriter = new TsFileWriter(f);
    ```

2. Register timeseries
  
    ```java
    List<IMeasurementSchema> schema1 = new ArrayList<>();
    schema1.add(new MeasurementSchema("voltage", TSDataType.FLOAT));
    schema1.add(new MeasurementSchema("electricity", TSDataType.FLOAT));
    tsFileWriter.registerTimeseries(new Path("solarpanel1"), schema1);
   
     List<IMeasurementSchema> schema2 = new ArrayList<>();
    schema2.add(new MeasurementSchema("voltage", TSDataType.FLOAT));
    schema2.add(new MeasurementSchema("electricity", TSDataType.FLOAT));
    schema2.add(new MeasurementSchema("windspeed", TSDataType.FLOAT));
    tsFileWriter.registerTimeseries(new Path("turbine1"), schema2);
    ```

3. Write data

    ```java
    TSRecord tsRecord = new TSRecord("solarpanel1", 1);
    tsRecord.addTuple(DataPoint.getDataPoint(TSDataType.FLOAT, "voltage", "1.1"));
    tsRecord.addTuple(DataPoint.getDataPoint(TSDataType.FLOAT, "electricity", "2.2"));
    tsFileWriter.writeRecord(tsRecord);
    ```

4. Close TsFileWriter, only closed TsFile could be queried.

    ```java
    tsFileWriter.close();
    ```

Write TsFile Example

[Write Data By TSRecord](../examples/src/main/java/org/apache/tsfile/TsFileWriteAlignedWithTSRecord.java)。

[Write Data By Tablet](../examples/src/main/java/org/apache/tsfile/TsFileWriteAlignedWithTablet.java)。


#### ZSTD compression level

In builds from this branch, ZSTD uses level `22` by default. To start at level `3`,
set `zstd_compression_level=3` in `iotdb-system.properties` and point the JVM
property `-DTSFILE_CONF` to the directory containing the file. Select `ZSTD`
separately in the measurement schema or with `compressor=ZSTD`.

To change the level at runtime for all Java writers that share the configuration, call

```java
TSFileDescriptor.getInstance().getConfig().setZstdCompressionLevel(3);
```

The next compression operation uses the new level, including in an open writer.
Existing pages remain readable. The supported range comes from zstd-jni.
Negative levels favor speed and `0` selects the library default (currently `3`).

#### Read TsFile

Data query is through TsFileReader.

1. Construct TsFileReader

   ```java
   TsFileSequenceReader reader = new TsFileSequenceReader(path);
   TsFileReader tsFileReader = new TsFileReader(reader);
   ```

2. Construct query expression, including predicate and filter

      ```java
      ArrayList<Path> paths = new ArrayList<>();
      paths.add(new Path("solarpanel1", "voltage", true));
      paths.add(new Path("solarpanel1", "electricity", true));
   
      IExpression timeFilter = BinaryExpression.and(
      new GlobalTimeExpression(TimeFilterApi.gtEq(1L)),
      new GlobalTimeExpression(TimeFilterApi.ltEq(10L)));
   
      QueryExpression queryExpression = QueryExpression.create(paths, timeFilter);
      ```

3. Query data

   ```java
   QueryDataSet queryDataSet = tsFileReader.query(queryExpression);
   while (queryDataSet.hasNext()) {
        queryDataSet.next();
   }
   ```

4. Close TsFileReader

   ```java
   tsFileReader.close();
   ```



Read TsFile Example

[Query Data](../examples/src/main/java/org/apache/tsfile/TsFileRead.java)

[Scan whole TsFile](../examples/src/main/java/org/apache/tsfile/TsFileSequenceRead.java)


#### File encryption

Writers default to plaintext. The SDK ignores the retired `encrypt_type`
property and warns if its value differs from the plaintext default. It no
longer reads the `user_encrypt_token` environment variable. To write an encrypted
file, register an `IEncryptProvider` and pass a fresh `EncryptParameter.pageAeadBuilder()`
result to the writer for each file. Use `TsFileSequenceReader.hasFileEncryptionHeader()`
to check for page AEAD.

New files omit the reserved footer properties `encryptLevel`, `encryptType` and
`encryptKey`. A reader can still open a complete legacy file with its original
cipher implementation on the classpath. For level 2, pass
`new EncryptParameter(originalType, originalKey)` to `TsFileSequenceReader`.
Lazy readers load the footer when resolving the encryption parameters, even
with cached chunk metadata. To migrate, read the data and write a new file.
Call `Chunk.decryptToPlaintext()` on encrypted chunks before merging pages.
Writers reject explicit legacy encryption parameters and appends to legacy
encrypted files.

## Building With Java

### Prerequisites

To build TsFile with Java, you need to have:

1. Java >= 17. Please make sure the environment path has been set accordingly.
2. Maven >= 3.6.3 (If you want to compile TsFile from source code).


### Build TsFile with Maven

```
mvn clean package -P with-java -DskipTests
```

### Install to local machine

```
mvn install -P with-java -DskipTests
```
