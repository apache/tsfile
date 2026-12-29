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
  private final int fillLevel;
  private final boolean full;
  private final long rejectedCount;
  private final long timeOrderCount;
  private final int sampleCount;

  Status(
      State state,
      boolean done,
      int fillLevel,
      boolean full,
      long rejectedCount,
      long timeOrderCount,
      int sampleCount) {
    this.state = state;
    this.done = done;
    this.fillLevel = fillLevel;
    this.full = full;
    this.rejectedCount = rejectedCount;
    this.timeOrderCount = timeOrderCount;
    this.sampleCount = sampleCount;
  }

  public State state() {
    return state;
  }

  /** The file is prepared or locked; samples are rejected. */
  public boolean busy() {
    return state != State.RECORDING;
  }

  /** The block was released after its last file. */
  public boolean done() {
    return done;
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

  /**
   * Samples rejected since initialisation because their time was not after the last recorded one
   * (also counted in {@link #rejectedCount()}).
   */
  public long timeOrderCount() {
    return timeOrderCount;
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
        + ", fillLevel="
        + fillLevel
        + "%, full="
        + full
        + ", rejected="
        + rejectedCount
        + ", timeOrder="
        + timeOrderCount
        + ", samples="
        + sampleCount
        + "}";
  }
}
