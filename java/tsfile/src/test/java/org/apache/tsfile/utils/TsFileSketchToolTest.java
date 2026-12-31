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

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.statistics.Statistics;
import org.apache.tsfile.file.metadata.statistics.TimeStatistics;

import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

public class TsFileSketchToolTest {

  // A legacy statistic occupies 21 fewer bytes on disk than its current serialization.
  @Test
  public void testLegacyTimeStatisticsSizeMatchesOnDiskLayout() throws IOException {
    ByteArrayOutputStream serializedStatistics = new ByteArrayOutputStream();
    ReadWriteForEncodingUtils.writeUnsignedVarInt(1, serializedStatistics);
    ReadWriteIOUtils.write(10L, serializedStatistics);
    ReadWriteIOUtils.write(20L, serializedStatistics);
    TimeStatistics statistics =
        (TimeStatistics)
            Statistics.deserialize(
                new ByteArrayInputStream(serializedStatistics.toByteArray()), TSDataType.VECTOR);

    assertFalse(statistics.hasExplicitFirstLast());
    assertEquals(
        serializedStatistics.size(),
        TsFileSketchTool.getSerializedStatisticsSizeOnDisk(statistics));
    assertEquals(21, statistics.getSerializedSize() - serializedStatistics.size());
  }

  // A current statistic's serialized size is also its on-disk size.
  @Test
  public void testCurrentTimeStatisticsSizeMatchesOnDiskLayout() {
    TimeStatistics statistics = new TimeStatistics();
    statistics.update(10);
    statistics.update(20);

    assertEquals(
        statistics.getSerializedSize(),
        TsFileSketchTool.getSerializedStatisticsSizeOnDisk(statistics));
  }
}
