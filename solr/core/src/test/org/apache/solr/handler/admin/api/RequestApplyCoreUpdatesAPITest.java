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
import java.util.EnumSet;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.solr.SolrTestCaseJ4.SuppressSSL;
import org.apache.solr.client.api.model.GetNodeCommandStatusResponse;
import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.CoresApi;
import org.apache.solr.client.solrj.request.GenericSolrRequest;
import org.apache.solr.client.solrj.request.NodeApi;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.common.cloud.Replica;
import org.apache.solr.common.util.TimeSource;
import org.apache.solr.request.SolrQueryRequestBase;
import org.apache.solr.update.AddUpdateCommand;
import org.apache.solr.update.UpdateCommand;
import org.apache.solr.update.UpdateLog;
import org.apache.solr.util.TimeOut;
import org.junit.BeforeClass;
import org.junit.Test;

/** Tests for {@link RequestApplyCoreUpdates} */
@SuppressSSL
public class RequestApplyCoreUpdatesAPITest extends SolrCloudTestCase {

  @BeforeClass
  public static void setupCluster() throws Exception {
    configureCluster(1).addConfig("conf", configset("cloud-minimal")).configure();
  }

  @Test
  public void testApplyEmptyBuffer() throws Exception {
    final String coreName = createCollection("applyEmpty").getCoreName();
    new CoresApi.RequestBufferUpdates(coreName).process(cluster.getSolrClient());

    final var response =
        new CoresApi.RequestApplyCoreUpdates(coreName).process(cluster.getSolrClient());
    assertEquals(coreName, response.core);
    assertEquals("EMPTY_BUFFER", response.status);
  }

  @Test
  public void testAsyncApplyReplaysBufferedUpdateAndPublishesActive() throws Exception {
    final String collection = "applyAsync";
    final Replica replica = createCollection(collection);
    final String coreName = replica.getCoreName();
    final var client = cluster.getReplicaJetty(replica).getSolrClient();
    new CoresApi.RequestBufferUpdates(coreName).process(client);
    bufferDocument(replica);
    assertBufferedDocumentCount(collection, 0);
    final var descriptor =
        cluster
            .getReplicaJetty(replica)
            .getCoreContainer()
            .getCoreDescriptor(coreName)
            .getCloudDescriptor();
    descriptor.setLastPublished(Replica.State.RECOVERING);

    final String requestId = "apply-" + random().nextLong();
    final var request = new CoresApi.RequestApplyCoreUpdates(coreName);
    request.setAsync(requestId);
    final var acknowledgement = request.process(client);
    assertEquals(requestId, acknowledgement.requestId);
    assertNull(acknowledgement.status);

    final var result = waitForCompletedTask(requestId);
    assertEquals("BUFFER_APPLIED", result.get("status"));
    assertEquals(coreName, result.get("core"));
    assertBufferedDocumentCount(collection, 1);
    assertEquals(Replica.State.ACTIVE, descriptor.getLastPublished());
  }

  @Test
  public void testMissingCoreIsRejectedBeforeQueueing() throws Exception {
    for (String asyncId : new String[] {null, "missing-apply-" + random().nextLong()}) {
      final var request = new CoresApi.RequestApplyCoreUpdates("missingCore");
      request.setAsync(asyncId);
      final var error =
          expectThrows(RemoteSolrException.class, () -> request.process(cluster.getSolrClient()));
      assertEquals(404, error.code());
      assertTrue(error.getMessage(), error.getMessage().contains("not found"));
    }
  }

  @Test
  public void testCoreWithoutUpdateLogIsRejected() throws Exception {
    final String collection = "applyPullReplica";
    CollectionAdminRequest.createCollection(collection, "conf", 1, 1, 0, 1)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(collection, 1, 2);
    final var replica =
        getCollectionState(collection)
            .getSlice("shard1")
            .getReplicas(EnumSet.of(Replica.Type.PULL))
            .getFirst();

    final var error =
        expectThrows(
            RemoteSolrException.class,
            () ->
                new CoresApi.RequestApplyCoreUpdates(replica.getCoreName())
                    .process(cluster.getReplicaJetty(replica).getSolrClient()));
    assertEquals(400, error.code());
    assertTrue(error.getMessage(), error.getMessage().contains("has no update log"));
  }

  @Test
  public void testV1ApplyReplaysBufferedUpdate() throws Exception {
    final String collection = "applyV1";
    final Replica replica = createCollection(collection);
    final String coreName = replica.getCoreName();
    final var client = cluster.getReplicaJetty(replica).getSolrClient();
    new CoresApi.RequestBufferUpdates(coreName).process(client);
    bufferDocument(replica);

    final var response = v1Apply(coreName).process(client).getResponse();
    assertEquals("BUFFER_APPLIED", response.get("status"));
    assertEquals(coreName, response.get("core"));
    assertBufferedDocumentCount(collection, 1);

    final var error =
        expectThrows(RemoteSolrException.class, () -> v1Apply("missingCore").process(client));
    assertEquals(400, error.code());
    assertTrue(error.getMessage(), error.getMessage().contains("not found"));
  }

  private static Replica createCollection(String collection) throws Exception {
    CollectionAdminRequest.createCollection(collection, "conf", 1, 1)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(collection, 1, 1);
    return getCollectionState(collection).getSlice("shard1").getLeader();
  }

  private static GenericSolrRequest v1Apply(String coreName) {
    return new GenericSolrRequest(
        SolrRequest.METHOD.GET,
        "/admin/cores",
        SolrRequest.SolrRequestType.ADMIN,
        params("action", "REQUESTAPPLYUPDATES", "name", coreName));
  }

  /** Adds a document to the update log's buffer, as an update received during recovery would. */
  private static void bufferDocument(Replica replica) throws Exception {
    try (var core =
            cluster.getReplicaJetty(replica).getCoreContainer().getCore(replica.getCoreName());
        var request = new SolrQueryRequestBase(core, params())) {
      final UpdateLog updateLog = core.getUpdateHandler().getUpdateLog();
      assertEquals(UpdateLog.State.BUFFERING, updateLog.getState());
      final var add = new AddUpdateCommand(request);
      add.solrDoc = sdoc("id", "buffered-doc", "_version_", 1L);
      add.setVersion(1L);
      add.setFlags(UpdateCommand.BUFFERING);
      updateLog.add(add);
    }
  }

  private static void assertBufferedDocumentCount(String collection, long expected)
      throws Exception {
    assertEquals(
        expected,
        cluster
            .getSolrClient()
            .query(collection, params("q", "id:buffered-doc"))
            .getResults()
            .getNumFound());
  }

  private static Map<?, ?> waitForCompletedTask(String requestId) throws Exception {
    final var status = new AtomicReference<GetNodeCommandStatusResponse>();
    new TimeOut(Duration.ofSeconds(60), TimeSource.NANO_TIME)
        .waitFor(
            "Task " + requestId + " did not complete",
            () -> {
              try {
                status.set(
                    new NodeApi.GetCommandStatus(requestId).process(cluster.getSolrClient()));
              } catch (Exception e) {
                throw new AssertionError(e);
              }
              assertNotEquals("failed", status.get().status);
              return "completed".equals(status.get().status);
            });
    final var result = (Map<?, ?>) status.get().response;
    assertNotNull("Completed task must include its response", result);
    return result;
  }
}
