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

import java.io.IOException;

/**
 * First-page statistics layout state shared by the aligned, time, and value chunk writers.
 *
 * <p>A multi-page chunk may write the first page's statistics in front of its data on the first
 * page. That relies on a page-count hint known before the chunk ends. If the chunk turns out to
 * have only one page, the prewritten statistics block must be removed again. All three writers
 * previously carried their own copy of these fields and the compact/size/insert operations; this
 * class keeps the state transitions in one place so the three paths cannot drift apart.
 */
final class FirstPageLayoutState {

  private static final int MAX_PAGE_HINT = 16;

  private int expectedPageCount;

  /** True when the first page statistics were written up front (multi-page chunk). */
  private boolean statisticsWritten;

  private int statisticsSize;

  private int sizeWithoutStatistic;

  private Statistics<?> pendingStatistics;

  void setExpectedPageCount(int expectedPageCount) {
    this.expectedPageCount = Math.max(0, Math.min(expectedPageCount, MAX_PAGE_HINT));
  }

  /** Whether the current page-count hint says the chunk will have more than one page. */
  boolean includeStatisticsInFirstPage() {
    return expectedPageCount > 1;
  }

  Statistics<?> getPendingStatistics() {
    return pendingStatistics;
  }

  void setPendingStatistics(Statistics<?> pendingStatistics) {
    this.pendingStatistics = pendingStatistics;
  }

  void clearPendingStatistics() {
    this.pendingStatistics = null;
  }

  int getStatisticsSize() {
    return statisticsSize;
  }

  void setStatisticsSize(int statisticsSize) {
    this.statisticsSize = statisticsSize;
  }

  boolean isStatisticsWritten() {
    return statisticsWritten;
  }

  void setStatisticsWritten(boolean statisticsWritten) {
    this.statisticsWritten = statisticsWritten;
  }

  int getSizeWithoutStatistic() {
    return sizeWithoutStatistic;
  }

  void setSizeWithoutStatistic(int sizeWithoutStatistic) {
    this.sizeWithoutStatistic = sizeWithoutStatistic;
  }

  void addSizeWithoutStatistic(int size) {
    this.sizeWithoutStatistic += size;
  }

  /** Removes the prewritten first page statistics when the chunk ended up with one page. */
  void compactIfSinglePage(ChunkPageBuffer pageBuffer, int numOfPages) {
    if (!statisticsWritten || numOfPages != 1) {
      return;
    }
    pageBuffer.removeFirstPageRange(sizeWithoutStatistic, statisticsSize);
    statisticsWritten = false;
  }

  boolean isPrewrittenOnSinglePage(int numOfPages) {
    return statisticsWritten && numOfPages == 1;
  }

  int serializedPageBufferSize(ChunkPageBuffer pageBuffer, int numOfPages) {
    return ChunkWriterUtils.getSerializedPageBufferSize(
        pageBuffer, isPrewrittenOnSinglePage(numOfPages), statisticsSize);
  }

  byte[] serializedPageBufferBytes(ChunkPageBuffer pageBuffer, int numOfPages) {
    return ChunkWriterUtils.getSerializedPageBufferBytes(
        pageBuffer, isPrewrittenOnSinglePage(numOfPages), statisticsSize, sizeWithoutStatistic);
  }

  /** Inserts the first page statistics between the first page header and its data. */
  void insertFirstPageStatistics(ChunkPageBuffer pageBuffer) throws IOException {
    pageBuffer.insertFirstPageStatistics(pendingStatistics, sizeWithoutStatistic);
  }

  void reset() {
    statisticsWritten = false;
    statisticsSize = 0;
    sizeWithoutStatistic = 0;
    pendingStatistics = null;
  }
}
