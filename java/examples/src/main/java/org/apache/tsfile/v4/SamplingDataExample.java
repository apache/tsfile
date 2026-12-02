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

package org.apache.tsfile.v4;

import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.ColumnSchemaBuilder;
import org.apache.tsfile.file.metadata.TableSchema;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.v4.TsFileWriterBuilder;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

/** Write three aligned FLOAT series of different lengths for the sampling example. */
public class SamplingDataExample {
  public static void main(String[] args) throws Exception {
    if (args.length != 1) throw new IllegalArgumentException("Pass the output TsFile path");
    Path path = Path.of(args[0]).toAbsolutePath();
    Files.createDirectories(path.getParent());
    if (Files.exists(path)) throw new IllegalArgumentException("Output already exists: " + path);

    var names = List.of("item_id", "value");
    var types = List.of(TSDataType.STRING, TSDataType.FLOAT);
    var schema =
        new TableSchema(
            "example",
            List.of(
                new ColumnSchemaBuilder()
                    .name(names.get(0))
                    .dataType(types.get(0))
                    .category(ColumnCategory.TAG)
                    .build(),
                new ColumnSchemaBuilder()
                    .name(names.get(1))
                    .dataType(types.get(1))
                    .category(ColumnCategory.FIELD)
                    .build()));
    int[] lengths = {85, 800, 1700};
    try (var writer = new TsFileWriterBuilder().file(path.toFile()).tableSchema(schema).build()) {
      for (int series = 0; series < lengths.length; series++) {
        var tablet = new Tablet(names, types, lengths[series]);
        for (int row = 0; row < lengths[series]; row++) {
          tablet.addTimestamp(row, row);
          tablet.addValue(row, "item_id", "sensor" + series);
          tablet.addValue(row, "value", (float) (series * 10000 + row));
        }
        writer.write(tablet);
      }
    }
  }
}
