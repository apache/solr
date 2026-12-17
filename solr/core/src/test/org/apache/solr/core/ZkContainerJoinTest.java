/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.solr.core;

import org.apache.solr.SolrTestCase;
import org.junit.Test;

/** Tests how a node joining an embedded ZK quorum reads the ensemble's current config. */
public class ZkContainerJoinTest extends SolrTestCase {

  private static final String CONFIG =
      """
      server.1=localhost:29993:30003:participant;0.0.0.0:29983
      server.2=localhost:30093:30103:participant;0.0.0.0:30083
      version=10000001b
      """;

  @Test
  public void testFreeIdHasNoHolder() {
    assertNull(
        ZkContainer.joinIdHolder(CONFIG, "server.3=localhost:30193:30203:participant;30183"));
  }

  @Test
  public void testIdHeldByAnotherNode() {
    String joining = "server.2=otherhost:30093:30103:participant;30083";
    String holder = ZkContainer.joinIdHolder(CONFIG, joining);
    assertEquals("server.2=localhost:30093:30103:participant;0.0.0.0:30083", holder);
    assertFalse(ZkContainer.sameServer(holder, joining));
  }

  @Test
  public void testIdAlreadyHeldByThisNode() {
    String joining = "server.2=localhost:30093:30103:participant;30083";
    String holder = ZkContainer.joinIdHolder(CONFIG, joining);
    assertTrue(ZkContainer.sameServer(holder, joining));
  }

  @Test
  public void testIdPrefixDoesNotMatchLongerId() {
    String config = "server.12=localhost:30093:30103:participant;0.0.0.0:30083\n";
    assertNull(
        ZkContainer.joinIdHolder(config, "server.1=localhost:29993:30003:participant;29983"));
  }

  @Test
  public void testConfigVersion() {
    assertEquals(0x10000001bL, ZkContainer.configVersion(CONFIG));
    assertEquals(-1L, ZkContainer.configVersion("server.1=localhost:1:2:participant;3\n"));
  }
}
