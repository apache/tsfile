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
package org.apache.tsfile.write.chunk;

import org.apache.tsfile.file.metadata.statistics.Statistics;
import org.apache.tsfile.utils.PublicBAOS;

import java.io.IOException;

/** Shared helpers for the aligned and non-aligned chunk writers. */
final class ChunkWriterUtils {

  private ChunkWriterUtils() {}

  /**
   * Inserts the serialized first-page statistics after the page header, before the page body. The
   * caller owns the page buffer and the statistics lifecycle.
   */
  static void insertFirstPageStatistics(
      ChunkPageBuffer pageBuffer, Statistics<?> firstPageStatistics, int sizeWithoutStatistic)
      throws IOException {
    byte[] firstPage = pageBuffer.getFirstPage();
    PublicBAOS statisticsBuffer = new PublicBAOS();
    firstPageStatistics.serialize(statisticsBuffer);
    byte[] statisticsBytes = statisticsBuffer.toByteArray();
    byte[] newPage = new byte[firstPage.length + statisticsBytes.length];
    System.arraycopy(firstPage, 0, newPage, 0, sizeWithoutStatistic);
    System.arraycopy(statisticsBytes, 0, newPage, sizeWithoutStatistic, statisticsBytes.length);
    System.arraycopy(
        firstPage,
        sizeWithoutStatistic,
        newPage,
        sizeWithoutStatistic + statisticsBytes.length,
        firstPage.length - sizeWithoutStatistic);
    pageBuffer.replaceFirstPage(newPage);
  }

  /**
   * Returns the page-buffer size that would actually be serialized. A single-page chunk must not
   * contain the first-page statistics, even when they were written up front for a multi-page hint.
   */
  static int getSerializedPageBufferSize(
      ChunkPageBuffer pageBuffer, boolean prewrittenFirstPageStatistics, int statisticsSize) {
    int size = pageBuffer.size();
    return prewrittenFirstPageStatistics ? size - statisticsSize : size;
  }

  /**
   * Returns a snapshot of the page-buffer bytes that would actually be serialized. The internal
   * buffer is left untouched so a caller can inspect a single-page chunk without preventing a later
   * page from turning it into a multi-page chunk.
   */
  static byte[] getSerializedPageBufferBytes(
      ChunkPageBuffer pageBuffer,
      boolean prewrittenFirstPageStatistics,
      int statisticsSize,
      int sizeWithoutStatistic) {
    byte[] bytes = pageBuffer.toByteArray();
    if (!prewrittenFirstPageStatistics) {
      return bytes;
    }
    int dataStart = sizeWithoutStatistic + statisticsSize;
    byte[] compacted = new byte[bytes.length - statisticsSize];
    System.arraycopy(bytes, 0, compacted, 0, sizeWithoutStatistic);
    System.arraycopy(bytes, dataStart, compacted, sizeWithoutStatistic, bytes.length - dataStart);
    return compacted;
  }
}
