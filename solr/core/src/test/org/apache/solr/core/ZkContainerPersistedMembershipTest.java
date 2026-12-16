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

import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.apache.solr.SolrTestCase;
import org.junit.Test;

/** Tests how an embedded ZK quorum node handles the ZooKeeper state left by a previous run. */
// ExtrasFS adds stray files to new directories, so an empty version-2 would not stay empty.
@LuceneTestCase.SuppressFileSystems("ExtrasFS")
public class ZkContainerPersistedMembershipTest extends SolrTestCase {

  private static final String PREFIX = "zookeeper.configuration123.properties.dynamic.";
  private static final String THREE_SERVERS =
      """
      server.1=localhost:29993:30003:participant;0.0.0.0:29983
      server.2=localhost:30093:30103:participant;0.0.0.0:30083
      server.3=localhost:30193:30203:participant;0.0.0.0:30183
      """;

  @Test
  public void testFirstStartHasNoMembership() throws Exception {
    Path confDir = createTempDir();
    Path dataDir = Files.createDirectories(confDir.resolve("zoo_data"));
    assertNull(ZkContainer.readPersistedMembership(confDir, dataDir, 29983));
  }

  @Test
  public void testRejoinsLatestCommittedMembership() throws Exception {
    Path confDir = createTempDir();
    Path dataDir = Files.createDirectories(confDir.resolve("zoo_data"));
    Files.writeString(dataDir.resolve("myid"), "1");
    Files.writeString(
        confDir.resolve(PREFIX + "d00000000"),
        "server.1=localhost:29993:30003:participant;0.0.0.0:29983\n");
    Files.writeString(confDir.resolve(PREFIX + "d0000001b"), THREE_SERVERS);
    Files.writeString(confDir.resolve(PREFIX + "next"), "server.1=bogus:1:2:participant;3\n");

    ZkContainer.PersistedMembership membership =
        ZkContainer.readPersistedMembership(confDir, dataDir, 29983);

    assertNotNull(membership);
    assertEquals(1, membership.myId());
    assertEquals(THREE_SERVERS, membership.serverLines());
    assertEquals(confDir.resolve(PREFIX + "d0000001b"), membership.source());
  }

  @Test
  public void testFallsBackToServersOfPreviousStaticConfig() throws Exception {
    Path confDir = createTempDir();
    Path dataDir = Files.createDirectories(confDir.resolve("zoo_data"));
    Files.writeString(dataDir.resolve("myid"), "1");
    Path staticConfig = confDir.resolve("zookeeper.configuration123.properties");
    Files.writeString(
        staticConfig,
        """
        clientPort=29983
        server.1=localhost\\:29993\\:30003\\:participant;0.0.0.0\\:29983
        server.2=localhost\\:30093\\:30103\\:participant;0.0.0.0\\:30083
        server.3=localhost\\:30193\\:30203\\:participant;0.0.0.0\\:30183
        """);

    ZkContainer.PersistedMembership membership =
        ZkContainer.readPersistedMembership(confDir, dataDir, 29983);

    assertNotNull(membership);
    assertEquals(1, membership.myId());
    assertEquals(THREE_SERVERS, membership.serverLines());
    assertEquals(staticConfig, membership.source());
  }

  @Test
  public void testIgnoresMembershipThisNodeWasRemovedFrom() throws Exception {
    Path confDir = createTempDir();
    Path dataDir = Files.createDirectories(confDir.resolve("zoo_data"));
    Files.writeString(dataDir.resolve("myid"), "4");
    Files.writeString(confDir.resolve(PREFIX + "d0000001b"), THREE_SERVERS);

    assertNull(ZkContainer.readPersistedMembership(confDir, dataDir, 30283));
  }

  @Test
  public void testMovesAsideDataFromAnEarlierCluster() throws Exception {
    Path dataDir = createTempDir();
    Path data = Files.createDirectories(dataDir.resolve("version-2"));
    Files.writeString(data.resolve("log.b00000002"), "old");
    Files.writeString(dataDir.resolve("myid"), "4");

    Path movedTo = ZkContainer.moveAsideZkData(dataDir);

    assertNotNull(movedTo);
    assertFalse(Files.exists(data));
    assertTrue(Files.exists(movedTo.resolve("log.b00000002")));
    assertTrue(Files.exists(dataDir.resolve("myid")));
  }

  @Test
  public void testNothingToMoveAsideOnFirstStart() throws Exception {
    Path dataDir = createTempDir();
    assertNull(ZkContainer.moveAsideZkData(dataDir));
    Files.createDirectories(dataDir.resolve("version-2"));
    assertNull(ZkContainer.moveAsideZkData(dataDir));
  }
}
