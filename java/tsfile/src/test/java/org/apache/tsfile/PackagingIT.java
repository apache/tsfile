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

package org.apache.tsfile;

import org.junit.Assume;
import org.junit.Test;

import java.io.IOException;
import java.util.jar.Attributes;
import java.util.jar.JarFile;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class PackagingIT {
  private static final String COMMON_CLASS = "org/apache/tsfile/enums/TSDataType.class";
  private static final String READER = "org/apache/tsfile/read/TsFileReader.class";

  @Test
  public void testStandardJar() throws IOException {
    try (JarFile jar = new JarFile(System.getProperty("tsfile.jar"))) {
      assertNotNull(jar.getEntry(READER));
      assertNull(jar.getEntry(COMMON_CLASS));
    }
  }

  @Test
  public void testBundleWithDependencies() throws IOException {
    String bundle = System.getProperty("tsfile.bundle");
    Assume.assumeNotNull(bundle);
    try (JarFile jar = new JarFile(bundle)) {
      assertNotNull(jar.getEntry(READER));
      assertNotNull(jar.getEntry(COMMON_CLASS));
      assertNotNull(jar.getEntry("org/antlr/v4/runtime/Parser.class"));
      assertNotNull(jar.getEntry("net/jpountz/lz4/LZ4Factory.class"));
      Attributes headers = jar.getManifest().getMainAttributes();
      assertEquals("org.apache.tsfile", headers.getValue("Bundle-SymbolicName"));
      String imports = headers.getValue("Import-Package");
      assertTrue(
          imports.contains("org.antlr.v4.runtime;version=\"[4.13.2,5)\";resolution:=optional"));
      assertTrue(imports.contains("net.jpountz.lz4;version=\"[1.11.4,2)\";resolution:=optional"));
      String exports = headers.getValue("Export-Package");
      assertTrue(exports.contains("org.apache.tsfile.enums;"));
      assertTrue(exports.contains("org.apache.tsfile.block;"));
      assertTrue(exports.contains("org.apache.tsfile.block.column;"));
      assertTrue(exports.contains("org.apache.tsfile.read.expression.impl;"));
    }
  }
}
