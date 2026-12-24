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
package org.apache.tsfile.write.page;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.utils.PublicBAOS;
import org.apache.tsfile.write.schema.MeasurementSchema;

import org.junit.Assert;
import org.junit.Test;

public class PageWriterRetainedMemoryTest {

  @Test
  public void testRetainedBufferBytesIncludesPageBodyScratch() throws Exception {
    MeasurementSchema schema =
        new MeasurementSchema(
            "s", TSDataType.INT32, TSEncoding.PLAIN, CompressionType.UNCOMPRESSED);
    PageWriter pageWriter = new PageWriter(schema);
    pageWriter.write(1L, 1);
    long retainedBeforePageBody = pageWriter.retainedBufferBytes();

    pageWriter.writePageHeaderAndDataIntoBuff(new PublicBAOS(), true);

    long retainedAfterPageBody = pageWriter.retainedBufferBytes();
    Assert.assertTrue(retainedAfterPageBody > retainedBeforePageBody);
    Assert.assertTrue(retainedAfterPageBody >= pageWriter.estimateMaxMemSize());

    pageWriter.reset(schema);
    Assert.assertTrue(pageWriter.retainedBufferBytes() >= retainedAfterPageBody);
  }
}
