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
 * A continuous range of the block that is part of the message. Sent in order, the segments form one
 * TsFile.
 */
public final class Segment {

  private final int start;
  private final int length;

  public Segment(int start, int length) {
    this.start = start;
    this.length = length;
  }

  public int start() {
    return start;
  }

  public int length() {
    return length;
  }

  @Override
  public String toString() {
    return "[" + start + ", " + (start + length) + ")";
  }
}
