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
package org.apache.tsfile.utils;

import org.junit.Assert;
import org.junit.Test;

public class BinaryTest {

  @Test
  public void testCompareToFastPathsMatchUnsignedLexicographicOrder() {
    Binary first = new Binary(new byte[] {0x01, 0x02});
    Binary second = new Binary(new byte[] {0x02, 0x01});

    Assert.assertEquals(0, first.compareTo(first));
    Assert.assertTrue(first.compareTo(second) < 0);
    Assert.assertTrue(second.compareTo(first) > 0);

    Binary prefix = new Binary(new byte[] {0x01, 0x02});
    Binary longer = new Binary(new byte[] {0x01, 0x02, 0x03});
    Assert.assertTrue(prefix.compareTo(longer) < 0);
    Assert.assertTrue(longer.compareTo(prefix) > 0);

    Binary highByte = new Binary(new byte[] {(byte) 0xFF});
    Binary lowByte = new Binary(new byte[] {0x01});
    Assert.assertTrue(highByte.compareTo(lowByte) > 0);
    Assert.assertTrue(lowByte.compareTo(highByte) < 0);
  }

  @Test
  public void testCompareToNullValues() {
    Binary nullValue = new Binary((byte[]) null);
    Binary empty = Binary.EMPTY_VALUE;
    Binary one = new Binary(new byte[] {1});

    // null byte[] sorts before every non-null byte[], including the empty array.
    Assert.assertTrue(nullValue.compareTo(empty) < 0);
    Assert.assertTrue(empty.compareTo(nullValue) > 0);
    Assert.assertTrue(nullValue.compareTo(one) < 0);
    Assert.assertTrue(one.compareTo(nullValue) > 0);
    Assert.assertEquals(0, nullValue.compareTo(new Binary((byte[]) null)));

    // The explicit null argument keeps its original contract.
    Assert.assertEquals(0, nullValue.compareTo(null));
    Assert.assertEquals(1, one.compareTo(null));
  }

  @Test
  public void testCompareToIdentityAndEqualContent() {
    byte[] shared = {1, 2};
    Binary first = new Binary(shared);
    Binary sameArray = new Binary(shared);
    Binary equalContent = new Binary(new byte[] {1, 2});

    Assert.assertEquals(0, first.compareTo(first));
    Assert.assertEquals(0, first.compareTo(sameArray));
    Assert.assertEquals(0, first.compareTo(equalContent));
    Assert.assertEquals(0, first.compareTo(equalContent) + equalContent.compareTo(first));
  }
}
