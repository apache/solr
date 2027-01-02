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
package org.apache.solr.cloud;

import static org.apache.solr.common.params.CommonParams.ID;

import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.solr.SolrTestCase;
import org.apache.solr.common.cloud.SolrZkClient;
import org.apache.solr.common.cloud.ZkNodeProps;
import org.apache.solr.common.cloud.ZkStateReader;
import org.apache.solr.common.util.IOUtils;
import org.apache.solr.common.util.Utils;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.KeeperException;
import org.junit.Test;

/**
 * Leader election against a ZooKeeper server whose server ID ({@code myid}) is 128 or more.
 * ZooKeeper puts the server ID into the top 8 bits of every session ID, so such a server hands out
 * session IDs that are negative as a Java {@code long}. The session ID is part of each election
 * node name; the node name and sequence parsed from it must not be affected.
 */
public class LeaderElectionHighZkServerIdTest extends SolrTestCase {

  private static final int TIMEOUT = 30000;
  private static final int HIGH_ZK_SERVER_ID = 200;

  private ZkTestServer server;
  private SolrZkClient zkClient;
  private ZkStateReader zkStateReader;

  @Override
  public void setUp() throws Exception {
    super.setUp();
    Path zkDir = createTempDir("zkData");
    server = new ZkTestServer(zkDir);
    server.setTheTickTime(1000);
    server.setSessionTrackerServerId(HIGH_ZK_SERVER_ID);
    server.run();

    zkClient =
        new SolrZkClient.Builder()
            .withUrl(server.getZkAddress())
            .withTimeout(TIMEOUT, TimeUnit.MILLISECONDS)
            .build();
    zkStateReader = new ZkStateReader(zkClient);
    zkClient.makePath("/collections/collection1", true);

    assertTrue(
        "the test setup must produce a negative session ID, got " + zkClient.getZkSessionId(),
        zkClient.getZkSessionId() < 0);
  }

  @Override
  public void tearDown() throws Exception {
    IOUtils.closeQuietly(zkStateReader);
    IOUtils.closeQuietly(zkClient);
    if (server != null) {
      server.shutdown();
    }
    super.tearDown();
  }

  @Test
  public void testShardElectionNodeName() throws Exception {
    LeaderElector elector = new LeaderElector(zkClient);
    ZkController zkController = MockSolrSource.makeSimpleMock(null, null, zkClient);
    String nodeName = "127.0.0.1:80_solr";
    ZkNodeProps props =
        new ZkNodeProps(
            ZkStateReader.NODE_NAME_PROP,
            nodeName,
            ZkStateReader.BASE_URL_PROP,
            zkStateReader.getBaseUrlForNodeName(nodeName),
            ZkStateReader.CORE_NAME_PROP,
            "");
    ElectionContext context =
        new ShardLeaderElectionContextBase(
            elector, "shard1", "collection1", "core_node1", props, zkController);
    elector.setup(context);
    elector.joinElection(context, false);

    List<String> electionNodes =
        zkClient.getChildren(
            "/collections/collection1/leader_elect/shard1" + LeaderElector.ELECTION_NODE, null);
    assertEquals(electionNodes.toString(), 1, electionNodes.size());
    String electionNode = electionNodes.get(0);
    assertFalse(electionNode, electionNode.startsWith("-"));
    assertEquals("core_node1", LeaderElector.getNodeName(electionNode));
  }

  @Test
  public void testOverseerElectionNodeName() throws Exception {
    LeaderElector elector = new LeaderElector(zkClient);
    String nodeName = "solr-1.example.com:8983_solr";
    ElectionContext context = new OverseerLikeElectionContext(nodeName, zkClient);
    // LeaderElector.setup creates the full path only for an OverseerElectionContext
    zkClient.makePath(Overseer.OVERSEER_ELECT + LeaderElector.ELECTION_NODE, true);
    elector.setup(context);
    elector.joinElection(context, false);

    assertEquals(List.of(nodeName), OverseerTaskProcessor.getSortedOverseerNodeNames(zkClient));
    // what OVERSEERSTATUS reports as "leader"
    assertEquals(nodeName, OverseerTaskProcessor.getLeaderNode(zkClient));
  }

  /** Older versions write the session ID signed; such names must parse during a rolling upgrade. */
  @Test
  public void testSignedSessionIdFromOlderVersions() throws Exception {
    String nodeName = "solr-2.example.com:8983_solr";
    String electionPath = Overseer.OVERSEER_ELECT + LeaderElector.ELECTION_NODE;
    zkClient.makePath(electionPath, true);
    String path =
        zkClient.create(
            electionPath + "/" + zkClient.getZkSessionId() + "-" + nodeName + "-n_",
            null,
            CreateMode.EPHEMERAL_SEQUENTIAL);
    String electionNode = path.substring(path.lastIndexOf('/') + 1);
    assertTrue(electionNode, electionNode.startsWith("-"));
    zkClient.makePath(
        Overseer.OVERSEER_ELECT + "/leader",
        Utils.toJSON(new ZkNodeProps(ID, electionNode)),
        CreateMode.EPHEMERAL);

    assertEquals(List.of(nodeName), OverseerTaskProcessor.getSortedOverseerNodeNames(zkClient));
    assertEquals(nodeName, OverseerTaskProcessor.getLeaderNode(zkClient));
  }

  @Test
  public void testLegacyNegativeSessionIdNodeName() {
    String nodeName = "solr-1.example.com:8983_solr";
    String electionNode = "-72057594037927935-" + nodeName + "-n_0000000003";
    assertEquals(nodeName, LeaderElector.getNodeName(electionNode));
    assertEquals(3, LeaderElector.getSeq(electionNode));
    assertEquals(
        "core_node1", LeaderElector.getNodeName("-72057594037927935-core_node1-n_0000000001"));
    assertEquals(
        nodeName,
        LeaderElector.getNodeName(
            Overseer.OVERSEER_ELECT + LeaderElector.ELECTION_NODE + "/" + electionNode));
  }

  /** Writes the leader node like {@link OverseerElectionContext}, without starting an Overseer. */
  private static class OverseerLikeElectionContext extends ElectionContext {
    private final SolrZkClient zkClient;

    OverseerLikeElectionContext(String nodeName, SolrZkClient zkClient) {
      super(
          nodeName,
          Overseer.OVERSEER_ELECT,
          Overseer.OVERSEER_ELECT + "/leader",
          new ZkNodeProps(),
          zkClient);
      this.zkClient = zkClient;
    }

    @Override
    void runLeaderProcess(boolean weAreReplacement) throws KeeperException, InterruptedException {
      String id = leaderSeqPath.substring(leaderSeqPath.lastIndexOf('/') + 1);
      zkClient.makePath(leaderPath, Utils.toJSON(new ZkNodeProps(ID, id)), CreateMode.EPHEMERAL);
    }
  }
}
