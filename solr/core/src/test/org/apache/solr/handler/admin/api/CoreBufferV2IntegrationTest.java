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

import java.net.HttpURLConnection;
import java.net.URI;
import java.time.Duration;
import java.util.EnumSet;
import java.util.List;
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
import org.apache.solr.client.solrj.request.V2Request;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.common.cloud.Replica;
import org.apache.solr.common.util.JavaBinCodec;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.common.util.TimeSource;
import org.apache.solr.request.SolrQueryRequestBase;
import org.apache.solr.update.AddUpdateCommand;
import org.apache.solr.update.UpdateCommand;
import org.apache.solr.update.UpdateLog;
import org.apache.solr.util.TimeOut;
import org.junit.BeforeClass;
import org.junit.Test;

/** Exercises the migrated core command routes. */
@SuppressSSL
public class CoreBufferV2IntegrationTest extends SolrCloudTestCase {

  @BeforeClass
  public static void setupCluster() throws Exception {
    configureCluster(1).addConfig("conf", configset("cloud-minimal")).configure();
  }

  @Test
  public void testRequestBufferUpdatesIsRouted() throws Exception {
    assertFailure("/cores/missingCore/request-buffer-updates", "{}", "does not exist");
  }

  @Test
  public void testRequestApplyCoreUpdatesIsRouted() throws Exception {
    assertFailure("/cores/missingCore/request-apply-updates", "{}", "not found");
  }

  @Test
  public void testUpdateBufferResponses() throws Exception {
    final String collection = "v2CoreUpdateBuffer";
    CollectionAdminRequest.createCollection(collection, "conf", 1, 1)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(collection, 1, 1);
    final String coreName =
        getCollectionState(collection).getSlice("shard1").getLeader().getCoreName();

    final var buffer = new CoresApi.RequestBufferUpdates(coreName).process(cluster.getSolrClient());
    assertEquals(coreName, buffer.core);
    assertEquals("BUFFERING", buffer.status);

    final var apply =
        new CoresApi.RequestApplyCoreUpdates(coreName).process(cluster.getSolrClient());
    assertEquals(coreName, apply.core);
    assertEquals("EMPTY_BUFFER", apply.status);
  }

  @Test
  public void testAsyncApplyReplaysBufferedUpdate() throws Exception {
    final String collection = "asyncApplyReplay";
    final Replica replica = createCollection(collection);
    final String coreName = replica.getCoreName();
    final var client = cluster.getReplicaJetty(replica).getSolrClient();
    assertEquals("BUFFERING", new CoresApi.RequestBufferUpdates(coreName).process(client).status);
    bufferDocument(replica);
    assertReplayDocumentCount(collection, 0);
    final var descriptor =
        cluster
            .getReplicaJetty(replica)
            .getCoreContainer()
            .getCoreDescriptor(coreName)
            .getCloudDescriptor();
    // Track the ACTIVE publish separately from replay without changing request routing.
    descriptor.setLastPublished(Replica.State.RECOVERING);
    assertEquals(Replica.State.RECOVERING, descriptor.getLastPublished());

    final String id = "apply-" + random().nextLong();
    final var apply = new CoresApi.RequestApplyCoreUpdates(coreName);
    apply.setAsync(id);
    final var acknowledgement = apply.process(client);
    assertEquals(id, acknowledgement.requestId);
    assertNull(acknowledgement.status);
    final var status = new AtomicReference<GetNodeCommandStatusResponse>();
    new TimeOut(Duration.ofSeconds(60), TimeSource.NANO_TIME)
        .waitFor(
            "Apply task did not complete",
            () -> {
              try {
                status.set(new NodeApi.GetCommandStatus(id).process(client));
                assertNotEquals("failed", status.get().status);
                return "completed".equals(status.get().status);
              } catch (Exception e) {
                throw new AssertionError(e);
              }
            });
    final var result = (Map<?, ?>) status.get().response;
    assertNotNull("Completed apply task must include its response", result);
    assertEquals("BUFFER_APPLIED", result.get("status"));
    assertEquals(coreName, result.get("core"));
    assertReplayDocumentCount(collection, 1);
    assertEquals(Replica.State.ACTIVE, descriptor.getLastPublished());
  }

  @Test
  public void testBufferCommandsRejectCoreWithoutUpdateLog() throws Exception {
    final String collection = "bufferPullReplica";
    CollectionAdminRequest.createCollection(collection, "conf", 1, 1, 0, 1)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(collection, 1, 2);
    final var replica =
        getCollectionState(collection)
            .getSlice("shard1")
            .getReplicas(EnumSet.of(Replica.Type.PULL))
            .getFirst();
    final var client = cluster.getReplicaJetty(replica).getSolrClient();
    final String coreName = replica.getCoreName();
    for (var request :
        List.of(
            new CoresApi.RequestBufferUpdates(coreName),
            new CoresApi.RequestApplyCoreUpdates(coreName))) {
      final var error = expectThrows(RemoteSolrException.class, () -> request.process(client));
      assertEquals(400, error.code());
      assertTrue(error.getMessage(), error.getMessage().contains("has no update log"));
    }
  }

  @Test
  public void testV1ApplyReplaysBufferedUpdate() throws Exception {
    final String collection = "v1ApplyReplay";
    final Replica replica = createCollection(collection);
    final String coreName = replica.getCoreName();
    final var client = cluster.getReplicaJetty(replica).getSolrClient();
    assertEquals(
        "BUFFERING",
        v1Command("REQUESTBUFFERUPDATES", coreName).process(client).getResponse().get("status"));
    bufferDocument(replica);
    assertReplayDocumentCount(collection, 0);
    final var result = v1Command("REQUESTAPPLYUPDATES", coreName).process(client).getResponse();
    assertEquals("BUFFER_APPLIED", result.get("status"));
    assertEquals(coreName, result.get("core"));
    assertReplayDocumentCount(collection, 1);

    for (String action : new String[] {"REQUESTBUFFERUPDATES", "REQUESTAPPLYUPDATES"}) {
      assertEquals(
          400,
          expectThrows(
                  RemoteSolrException.class, () -> v1Command(action, "missingCore").process(client))
              .code());
    }
  }

  private static GenericSolrRequest v1Command(String action, String coreName) {
    return new GenericSolrRequest(
        SolrRequest.METHOD.GET,
        "/admin/cores",
        SolrRequest.SolrRequestType.ADMIN,
        params("action", action, "name", coreName));
  }

  private static Replica createCollection(String collection) throws Exception {
    CollectionAdminRequest.createCollection(collection, "conf", 1, 1)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(collection, 1, 1);
    return getCollectionState(collection).getSlice("shard1").getLeader();
  }

  private static void bufferDocument(Replica replica) throws Exception {
    try (var core =
            cluster.getReplicaJetty(replica).getCoreContainer().getCore(replica.getCoreName());
        var request = new SolrQueryRequestBase(core, params())) {
      final UpdateLog updateLog = core.getUpdateHandler().getUpdateLog();
      assertEquals(UpdateLog.State.BUFFERING, updateLog.getState());
      // Seed the real buffer as an update received during recovery would.
      final var add = new AddUpdateCommand(request);
      add.solrDoc = sdoc("id", "buffered-doc", "_version_", 1L);
      add.setVersion(1L);
      add.setFlags(UpdateCommand.BUFFERING);
      updateLog.add(add);
    }
  }

  private static void assertReplayDocumentCount(String collection, long expected) throws Exception {
    assertEquals(
        expected,
        cluster
            .getSolrClient()
            .query(collection, params("q", "id:buffered-doc"))
            .getResults()
            .getNumFound());
  }

  @Test
  public void testBufferResponseFieldsAreNotDuplicated() throws Exception {
    final String collection = "bufferFormats";
    CollectionAdminRequest.createCollection(collection, "conf", 1, 1)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(collection, 1, 1);
    final String coreName =
        getCollectionState(collection).getSlice("shard1").getLeader().getCoreName();
    for (String format : new String[] {"xml", "javabin"}) {
      assertBufferResponse(coreName, "request-buffer-updates", format, "BUFFERING");
      assertBufferResponse(coreName, "request-apply-updates", format, "EMPTY_BUFFER");
    }
  }

  private static void assertBufferResponse(
      String core, String command, String format, String status) throws Exception {
    final URI base = cluster.getJettySolrRunner(0).getBaseUrl().toURI();
    final var connection =
        (HttpURLConnection)
            base.resolve("/api/cores/" + core + "/" + command + "?wt=" + format)
                .toURL()
                .openConnection();
    try {
      connection.setRequestMethod("POST");
      connection.setRequestProperty("Content-Type", "application/json");
      connection.setDoOutput(true);
      try (var output = connection.getOutputStream()) {
        output.write("{}".getBytes(java.nio.charset.StandardCharsets.UTF_8));
      }
      assertEquals(200, connection.getResponseCode());
      if ("xml".equals(format)) {
        final String xml =
            new String(
                connection.getInputStream().readAllBytes(),
                java.nio.charset.StandardCharsets.UTF_8);
        assertEquals(xml, 1, xml.split("name=\"core\"", -1).length - 1);
        assertEquals(xml, 1, xml.split("<str name=\"status\"", -1).length - 1);
        assertTrue(xml, xml.contains(status));
      } else {
        try (var codec = new JavaBinCodec()) {
          final var values = (NamedList<?>) codec.unmarshal(connection.getInputStream());
          assertEquals(1, values.getAll("core").size());
          assertEquals(1, values.getAll("status").size());
          assertEquals(status, values.get("status"));
        }
      }
    } finally {
      connection.disconnect();
    }
  }

  @Test
  public void testXmlErrorFormatIsPreserved() throws Exception {
    final URI base = cluster.getJettySolrRunner(0).getBaseUrl().toURI();
    final var connection =
        (HttpURLConnection)
            base.resolve("/api/cores/missingCore/request-buffer-updates?wt=xml")
                .toURL()
                .openConnection();
    try {
      connection.setRequestMethod("POST");
      connection.setRequestProperty("Content-Type", "application/json");
      connection.setDoOutput(true);
      try (var output = connection.getOutputStream()) {
        output.write("{}".getBytes(java.nio.charset.StandardCharsets.UTF_8));
      }
      assertEquals(404, connection.getResponseCode());
      assertTrue(connection.getContentType(), connection.getContentType().contains("xml"));
    } finally {
      connection.disconnect();
    }
  }

  @Test
  public void testLegacyCoreCommandStillRuns() throws Exception {
    final String collection = "legacyCoreBuffer";
    CollectionAdminRequest.createCollection(collection, "conf", 1, 1)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(collection, 1, 1);
    final String coreName =
        getCollectionState(collection).getSlice("shard1").getLeader().getCoreName();
    final var request =
        new V2Request.Builder("/cores/" + coreName)
            .withMethod(SolrRequest.METHOD.POST)
            .withPayload("{\"request-buffer-updates\":{}}")
            .build();
    final var response = request.process(cluster.getSolrClient()).getResponse();
    assertEquals("BUFFERING", response.get("status"));
    new CoresApi.RequestApplyCoreUpdates(coreName).process(cluster.getSolrClient());
  }

  @Test
  public void testAsyncBufferCommandReturnsStatus() throws Exception {
    final String collection = "asyncCoreBuffer";
    CollectionAdminRequest.createCollection(collection, "conf", 1, 1)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(collection, 1, 1);
    final String coreName =
        getCollectionState(collection).getSlice("shard1").getLeader().getCoreName();
    final String requestId = "buffer-" + random().nextLong();
    final var request = new CoresApi.RequestBufferUpdates(coreName);
    request.setAsync(requestId);
    final var acknowledgement = request.process(cluster.getSolrClient());
    assertEquals(requestId, acknowledgement.requestId);
    assertNull(acknowledgement.core);
    assertNull(acknowledgement.status);
    final var status = new AtomicReference<GetNodeCommandStatusResponse>();
    new TimeOut(Duration.ofSeconds(60), TimeSource.NANO_TIME)
        .waitFor(
            "Buffer task did not complete",
            () -> {
              try {
                status.set(
                    new NodeApi.GetCommandStatus(requestId).process(cluster.getSolrClient()));
                assertNotEquals("failed", status.get().status);
                return "completed".equals(status.get().status);
              } catch (Exception e) {
                throw new AssertionError(e);
              }
            });
    final var result = (Map<?, ?>) status.get().response;
    assertNotNull("Completed buffer task must include its response", result);
    assertEquals("BUFFERING", result.get("status"));
    assertEquals(coreName, result.get("core"));
    new CoresApi.RequestApplyCoreUpdates(coreName).process(cluster.getSolrClient());
  }

  @Test
  public void testAsyncMissingCoreFails() throws Exception {
    final String requestId = "missing-buffer-" + random().nextLong();
    final var request = new CoresApi.RequestBufferUpdates("missingCore");
    request.setAsync(requestId);
    assertEquals(requestId, request.process(cluster.getSolrClient()).requestId);
    final var status = new AtomicReference<GetNodeCommandStatusResponse>();
    new TimeOut(Duration.ofSeconds(60), TimeSource.NANO_TIME)
        .waitFor(
            "Missing core task did not fail",
            () -> {
              try {
                status.set(
                    new NodeApi.GetCommandStatus(requestId).process(cluster.getSolrClient()));
                assertNotEquals("completed", status.get().status);
                return "failed".equals(status.get().status);
              } catch (Exception e) {
                throw new AssertionError(e);
              }
            });
    assertTrue(String.valueOf(status.get().response).contains("does not exist"));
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
