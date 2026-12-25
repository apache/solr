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

package org.apache.solr.handler.admin.api;

import java.time.Duration;
import java.util.concurrent.TimeUnit;
import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.CoresApi;
import org.apache.solr.client.solrj.request.GenericSolrRequest;
import org.apache.solr.client.solrj.request.NodeApi;
import org.apache.solr.client.solrj.request.V2Request;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.common.util.TimeSource;
import org.apache.solr.update.DefaultSolrCoreState;
import org.apache.solr.util.LogListener;
import org.apache.solr.util.TimeOut;
import org.junit.BeforeClass;
import org.junit.Test;

/** Exercises the migrated core command routes. */
public class CoreRecoveryV2IntegrationTest extends SolrCloudTestCase {

  @BeforeClass
  public static void setupCluster() throws Exception {
    configureCluster(2).addConfig("conf", configset("cloud-minimal")).configure();
  }

  @Test
  public void testPrepareCoreRecoveryIsRouted() throws Exception {
    assertFailure(
        "/cores/missingCore/prep-recovery",
        "{\"coreNodeName\": \"core_node1\", \"state\": \"recovering\"}",
        "core not found");
  }

  @Test
  public void testRequestCoreRecoveryIsRouted() throws Exception {
    assertFailure("/cores/missingCore/request-recovery", "{}", "Unable to locate core");
    final var legacy =
        new GenericSolrRequest(
            SolrRequest.METHOD.GET,
            "/admin/cores",
            SolrRequest.SolrRequestType.ADMIN,
            params("action", "REQUESTRECOVERY", "core", "missingCore"));
    assertEquals(
        400,
        expectThrows(RemoteSolrException.class, () -> legacy.process(cluster.getSolrClient()))
            .code());
  }

  @Test
  public void testMissingCoreIsRejectedBeforeAsyncSubmission() throws Exception {
    final var client = cluster.getJettySolrRunners().getFirst().getSolrClient();
    final String prepareId = "missing-prep-" + random().nextLong();
    final var prepare = new CoresApi.PrepareCoreRecovery("missingCore");
    prepare.setCoreNodeName("core_node1");
    prepare.setState("recovering");
    prepare.setAsync(prepareId);
    assertEquals(
        404, expectThrows(RemoteSolrException.class, () -> prepare.process(client)).code());
    assertEquals("notfound", new NodeApi.GetCommandStatus(prepareId).process(client).status);

    final String recoveryId = "missing-recovery-" + random().nextLong();
    final var recovery = new CoresApi.RequestCoreRecovery("missingCore");
    recovery.setAsync(recoveryId);
    assertEquals(
        404, expectThrows(RemoteSolrException.class, () -> recovery.process(client)).code());
    assertEquals("notfound", new NodeApi.GetCommandStatus(recoveryId).process(client).status);
  }

  @Test
  public void testPrepareRecoveryRequiresValidStateAndReplica() throws Exception {
    final String collection = "v2RecoveryValidation";
    CollectionAdminRequest.createCollection(collection, "conf", 1, 1)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(collection, 1, 1);
    final var replica = getCollectionState(collection).getSlice("shard1").getLeader();
    final String path = "/cores/" + replica.getCoreName() + "/prep-recovery";
    for (String payload :
        new String[] {
          "{}",
          "{\"coreNodeName\":\"" + replica.getName() + "\"}",
          "{\"coreNodeName\":\"" + replica.getName() + "\",\"state\":\"invalid\"}",
          "{\"coreNodeName\":\"" + replica.getName() + "\",\"state\":\"active\",\"checkLive\":true}"
        }) {
      final var error =
          expectThrows(
              RemoteSolrException.class,
              () -> request(path, payload).process(cluster.getSolrClient()));
      assertEquals(payload, 400, error.code());
    }
  }

  @Test
  public void testPrepareRecoveryRejectsNodeThatDoesNotHostReplica() throws Exception {
    final String collection = "v2RecoveryWrongNode";
    CollectionAdminRequest.createCollection(collection, "conf", 1, 1)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(collection, 1, 1);
    final var replica = getCollectionState(collection).getSlice("shard1").getLeader();
    final var replicaJetty = cluster.getReplicaJetty(replica);
    final String otherLiveNode =
        cluster.getJettySolrRunners().stream()
            .filter(jetty -> jetty != replicaJetty)
            .findFirst()
            .orElseThrow()
            .getNodeName();
    final var prepare = new CoresApi.PrepareCoreRecovery(replica.getCoreName());
    prepare.setCoreNodeName(replica.getName());
    prepare.setNodeName(otherLiveNode);
    prepare.setState("active");
    prepare.setCheckLive(true);
    final var error =
        expectThrows(
            RemoteSolrException.class, () -> prepare.process(replicaJetty.getSolrClient()));
    assertEquals(400, error.code());
    assertTrue(error.getMessage(), error.getMessage().contains("nodeName must identify"));

    final var legacy =
        new GenericSolrRequest(
            SolrRequest.METHOD.GET,
            "/admin/cores",
            SolrRequest.SolrRequestType.ADMIN,
            params(
                "action",
                "PREPRECOVERY",
                "core",
                replica.getCoreName(),
                "coreNodeName",
                replica.getName(),
                "nodeName",
                otherLiveNode,
                "state",
                "active",
                "checkLive",
                "true"));
    assertNotNull(legacy.process(replicaJetty.getSolrClient()));
  }

  @Test
  public void testGeneratedRecoveryRoutesOnExistingCore() throws Exception {
    final String collection = "v2RecoverySuccess";
    CollectionAdminRequest.createCollection(collection, "conf", 1, 1)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(collection, 1, 1);
    final var replica = getCollectionState(collection).getSlice("shard1").getLeader();
    final var client = cluster.getReplicaJetty(replica).getSolrClient();
    final var prepare = new CoresApi.PrepareCoreRecovery(replica.getCoreName());
    prepare.setCoreNodeName(replica.getName());
    prepare.setState("active");
    prepare.setOnlyIfLeader(true);
    assertNotNull(prepare.process(client));
    prepare.setNodeName(replica.getNodeName());
    prepare.setCheckLive(true);
    assertNotNull(prepare.process(client));
    assertNotNull(
        request(
                "/cores/" + replica.getCoreName(),
                "{\"prep-recovery\":{\"coreNodeName\":\""
                    + replica.getName()
                    + "\",\"nodeName\":\""
                    + replica.getNodeName()
                    + "\",\"state\":\"active\"}}")
            .process(client));

    final String prepId = "prep-" + random().nextLong();
    prepare.setAsync(prepId);
    assertEquals(prepId, prepare.process(client).requestId);
    waitForTask(client, prepId);

    final String legacyPrepId = "legacy-prep-" + random().nextLong();
    final var legacyPrepare =
        new GenericSolrRequest(
            SolrRequest.METHOD.GET,
            "/admin/cores",
            SolrRequest.SolrRequestType.ADMIN,
            params(
                "action",
                "PREPRECOVERY",
                "core",
                replica.getCoreName(),
                "coreNodeName",
                replica.getName(),
                "state",
                "active",
                "async",
                legacyPrepId));
    legacyPrepare.process(client);
    waitForTask(client, legacyPrepId);

    final var recovery = new CoresApi.RequestCoreRecovery(replica.getCoreName());
    try (var recoveryLog =
        LogListener.info(DefaultSolrCoreState.class).substring("Running recovery")) {
      assertNull(recovery.process(client).requestId);
      assertNotNull("Recovery worker did not start", recoveryLog.pollMessage(30, TimeUnit.SECONDS));
    }
    final String recoveryId = "recovery-" + random().nextLong();
    recovery.setAsync(recoveryId);
    assertEquals(recoveryId, recovery.process(client).requestId);
    waitForTask(client, recoveryId);
    // The command tracker acknowledges dispatch. Recovery itself runs on another executor.
  }

  private static void waitForTask(SolrClient client, String id) throws Exception {
    new TimeOut(Duration.ofSeconds(60), TimeSource.NANO_TIME)
        .waitFor(
            "Task did not complete",
            () -> {
              try {
                final var status = new NodeApi.GetCommandStatus(id).process(client);
                assertNotEquals("failed", status.status);
                return "completed".equals(status.status);
              } catch (Exception e) {
                throw new AssertionError(e);
              }
            });
  }

  private static V2Request request(String path, String payload) {
    return new V2Request.Builder(path)
        .withMethod(SolrRequest.METHOD.POST)
        .withPayload(payload)
        .build();
  }

  private static void assertFailure(String path, String payload, String expected) {
    final var error =
        expectThrows(
            RemoteSolrException.class,
            () -> request(path, payload).process(cluster.getSolrClient()));
    assertEquals(404, error.code());
    assertTrue(error.getMessage(), error.getMessage().contains(expected));
  }
}
