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

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStream;

/** Writes a prepared block's message (its segments concatenated) to a file for the readers. */
final class TestFiles {

  static final File DIR = new File("target/reference-writer-files");

  private TestFiles() {}

  /**
   * The message: segments concatenated in order (the file as the application stores or sends it).
   */
  static byte[] message(byte[] block, SeriesBlock series) {
    byte[] out = new byte[series.messageLength()];
    int off = 0;
    for (Segment s : series.messageSegments()) {
      System.arraycopy(block, s.start(), out, off, s.length());
      off += s.length();
    }
    return out;
  }

  /** The message of a prepared aligned block. */
  static byte[] message(byte[] block, AlignedBlock aligned) {
    byte[] out = new byte[aligned.messageLength()];
    int off = 0;
    for (Segment s : aligned.messageSegments()) {
      System.arraycopy(block, s.start(), out, off, s.length());
      off += s.length();
    }
    return out;
  }

  static File write(String name, byte[] bytes) throws IOException {
    if (!DIR.isDirectory() && !DIR.mkdirs()) {
      throw new IOException("Cannot create " + DIR);
    }
    File f = new File(DIR, name + ".tsfile");
    try (OutputStream out = new FileOutputStream(f)) {
      out.write(bytes);
    }
    return f;
  }

  static File write(String name, byte[] block, SeriesBlock series) throws IOException {
    return write(name, message(block, series));
  }
}
