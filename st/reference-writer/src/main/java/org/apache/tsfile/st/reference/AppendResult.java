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

/** Outcome of {@code SeriesBlock.append} and {@code AlignedBlock.appendRow}. */
public enum AppendResult {
  /** Sample encoded into the block. */
  OK,
  /** The block is prepared or being sent; the sample is counted as rejected. */
  REJECTED_BUSY,
  /** No room for the sample (time or value area, or the maximum message size); sets full. */
  REJECTED_FULL,
  /** Timestamp not greater than the previous one. */
  REJECTED_TIME_ORDER,
  /** Value type does not match the series' data type. */
  REJECTED_TYPE,
  /** Aligned row without any value set; the row is counted as rejected. */
  REJECTED_EMPTY_ROW
}
