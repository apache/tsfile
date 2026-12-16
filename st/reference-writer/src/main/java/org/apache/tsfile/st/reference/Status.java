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

/** Snapshot of a series block's status outputs. */
public final class Status {

  private final State state;
  private final boolean done;
  private final boolean error;
  private final String errorReason;
  private final int fillLevel;
  private final boolean full;
  private final long rejectedCount;
  private final int sampleCount;

  Status(
      State state,
      boolean done,
      boolean error,
      String errorReason,
      int fillLevel,
      boolean full,
      long rejectedCount,
      int sampleCount) {
    this.state = state;
    this.done = done;
    this.error = error;
    this.errorReason = errorReason;
    this.fillLevel = fillLevel;
    this.full = full;
    this.rejectedCount = rejectedCount;
    this.sampleCount = sampleCount;
  }

  public State state() {
    return state;
  }

  /** A message is prepared or being sent; samples are rejected. */
  public boolean busy() {
    return state != State.RECORDING;
  }

  /** The last send was confirmed. */
  public boolean done() {
    return done;
  }

  /** The last send failed (see {@link #errorReason()}); the message is kept for a retry. */
  public boolean error() {
    return error;
  }

  public String errorReason() {
    return errorReason;
  }

  /** Percent of the data space in use. */
  public int fillLevel() {
    return fillLevel;
  }

  /** A sample was rejected for lack of space since the last reset. */
  public boolean full() {
    return full;
  }

  /** Samples rejected since initialisation (busy, full, time order, type). */
  public long rejectedCount() {
    return rejectedCount;
  }

  /** Samples recorded since the last reset. */
  public int sampleCount() {
    return sampleCount;
  }

  @Override
  public String toString() {
    return "Status{state="
        + state
        + ", done="
        + done
        + ", error="
        + error
        + (errorReason != null ? " (" + errorReason + ")" : "")
        + ", fillLevel="
        + fillLevel
        + "%, full="
        + full
        + ", rejected="
        + rejectedCount
        + ", samples="
        + sampleCount
        + "}";
  }
}
