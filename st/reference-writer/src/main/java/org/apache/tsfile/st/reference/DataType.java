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

package org.apache.tsfile.st.reference;

/**
 * Data types of the subset with their type code and value encoding.
 *
 * <p>The default time-area shares balance regular sampling of slowly changing values (which wants a
 * large time share) against noisy values (which want a small one), together with the automatic time
 * block size: each share gives the best worst-case ratio to the optimum over block sizes of 2-64 KB
 * and both kinds of values.
 */
public enum DataType {
  //       type, encoding, statistics bytes after count/start/end, default time-area share (%)
  BOOLEAN(0x00, Encoding.RLE, 1 + 1 + 8, 75),
  INT32(0x01, Encoding.TS_2DIFF, 4 * 4 + 8, 50),
  INT64(0x02, Encoding.TS_2DIFF, 4 * 8 + 8, 40),
  FLOAT(0x03, Encoding.GORILLA, 4 * 4 + 8, 60),
  DOUBLE(0x04, Encoding.GORILLA, 4 * 8 + 8, 60);

  /** Value encodings with their codes in the chunk header. */
  public enum Encoding {
    PLAIN(0x00),
    RLE(0x02),
    TS_2DIFF(0x04),
    GORILLA(0x08);

    private final int code;

    Encoding(int code) {
      this.code = code;
    }

    public int code() {
      return code;
    }
  }

  private final int code;
  private final Encoding encoding;
  private final int statisticsValueBytes;
  private final int defaultTimeAreaShare;

  DataType(int code, Encoding encoding, int statisticsValueBytes, int defaultTimeAreaShare) {
    this.code = code;
    this.encoding = encoding;
    this.statisticsValueBytes = statisticsValueBytes;
    this.defaultTimeAreaShare = defaultTimeAreaShare;
  }

  public int code() {
    return code;
  }

  public Encoding encoding() {
    return encoding;
  }

  /** Bytes of the type-specific statistics fields (after count, start and end time). */
  public int statisticsValueBytes() {
    return statisticsValueBytes;
  }

  /** Percent of the data space given to the time stream if the series does not set it. */
  public int defaultTimeAreaShare() {
    return defaultTimeAreaShare;
  }
}
