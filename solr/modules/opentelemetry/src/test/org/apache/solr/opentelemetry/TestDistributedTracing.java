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

package org.apache.solr.opentelemetry;

import com.carrotsearch.randomizedtesting.annotations.Seed;
import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.TracerProvider;
import io.opentelemetry.sdk.testing.junit4.OpenTelemetryRule;
import io.opentelemetry.sdk.trace.data.SpanData;
import java.io.InputStream;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.MetricsRequest;
import org.apache.solr.client.solrj.request.QueryRequest;
import org.apache.solr.client.solrj.request.SolrQuery;
import org.apache.solr.client.solrj.request.UpdateRequest;
import org.apache.solr.client.solrj.request.V2Request;
import org.apache.solr.client.solrj.response.CollectionAdminResponse;
import org.apache.solr.client.solrj.response.InputStreamResponseParser;
import org.apache.solr.client.solrj.response.QueryResponse;
import org.apache.solr.client.solrj.response.V2Response;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.cloud.api.collections.CollApiCmds;
import org.apache.solr.common.SolrDocumentList;
import org.apache.solr.common.cloud.Replica;
import org.apache.solr.common.cloud.ZkNodeProps;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.util.stats.MetricUtils;
import org.apache.solr.util.tracing.TraceUtils;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;

@Seed("0") // don't want randomization when testing observability
public class TestDistributedTracing extends SolrCloudTestCase {

  private static final String COLLECTION = "collection1";
  private static final String TLOG_COLLECTION = "tlogCollection";

  @ClassRule public static OpenTelemetryRule otelRule = OpenTelemetryRule.create();

  @BeforeClass
  public static void setupCluster() throws Exception {
    // HTTP 2 clients can do things more asynchronously, leading to less determinism in what we test
    System.setProperty("solr.http1", "true");

    configureCluster(4)
        .addConfig("config", TEST_PATH().resolve("collection1").resolve("conf"))
        .withSolrXml(TEST_PATH().resolve("solr.xml"))
        .withOverseer(true) // some assertions assume overseer
        .configure();

    assertNotEquals(
        "Expecting active otel, not noop impl",
        TracerProvider.noop(),
        GlobalOpenTelemetry.get().getTracerProvider());

    // Create collection with explicit replica placement for deterministic leader assignment.
    // First replica on each shard becomes the leader.
    String node0 = cluster.getJettySolrRunner(0).getNodeName();
    String node1 = cluster.getJettySolrRunner(1).getNodeName();
    String node2 = cluster.getJettySolrRunner(2).getNodeName();
    String node3 = cluster.getJettySolrRunner(3).getNodeName();
    CollectionAdminRequest.createCollection(COLLECTION, "config", 2, 1)
        .setCreateNodeSet("EMPTY")
        .process(cluster.getSolrClient());
    // shard1: node0 = leader, node1 = follower
    CollectionAdminRequest.addReplicaToShard(COLLECTION, "shard1")
        .setNode(node0)
        .process(cluster.getSolrClient());
    CollectionAdminRequest.addReplicaToShard(COLLECTION, "shard1")
        .setNode(node1)
        .process(cluster.getSolrClient());
    // shard2: node2 = leader, node3 = follower
    CollectionAdminRequest.addReplicaToShard(COLLECTION, "shard2")
        .setNode(node2)
        .process(cluster.getSolrClient());
    CollectionAdminRequest.addReplicaToShard(COLLECTION, "shard2")
        .setNode(node3)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(COLLECTION, 2, 4);

    // A single-shard, single-TLOG-replica collection for testing real-time GET routing. A lone
    // replica is the leader, so there's no follower replication polling to add nondeterministic
    // spans. Its leader lives on node0.
    CollectionAdminRequest.createCollection(TLOG_COLLECTION, "config", 1, 0, 1, 0)
        .setCreateNodeSet("EMPTY")
        .process(cluster.getSolrClient());
    CollectionAdminRequest.addReplicaToShard(TLOG_COLLECTION, "shard1")
        .setType(Replica.Type.TLOG)
        .setNode(node0)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(TLOG_COLLECTION, 1, 1);
  }

  @Before
  private void resetSpanData() {
    getAndClearSpans();
  }

  @Test
  public void test() throws Exception {
    var verifier = new GoldFileTraceVerifier(otelRule, getClass(), "test");
    // TODO use a CloudSolrClient.  However it's not yet deterministic due to use of random not
    //   aligned to the test seed.
    var client = cluster.getJettySolrRunner(0).getSolrClient();

    // Indexing
    new UpdateRequest()
        .add(List.of(sdoc("id", "1"), sdoc("id", "2"), sdoc("id", "3"), sdoc("id", "4")))
        .commit(client, COLLECTION);
    verifier.verifyPhase();

    // Searching
    client.query(COLLECTION, new SolrQuery("*:*"));
    verifier.verifyPhase();

    verifier.done();
  }

  /**
   * A realtime-get against a TLOG collection must be served by the shard leader. When the request
   * lands on the leader (as here), it is served locally with no self-hop to itself; the gold file
   * therefore has a single span. Were the leader not short-circuited, a child {@code /{core}/get}
   * span would appear.
   */
  @Test
  public void testRealTimeGetTlogLeaderShortCircuit() throws Exception {
    var verifier =
        new GoldFileTraceVerifier(otelRule, getClass(), "testRealTimeGetTlogLeaderShortCircuit");
    var leaderClient = cluster.getJettySolrRunner(0).getSolrClient();

    new UpdateRequest().add(sdoc("id", "1")).commit(leaderClient, TLOG_COLLECTION);
    getAndClearSpans(); // ignore indexing spans

    var req = new QueryRequest(params("ids", "1"));
    req.setPath("/get");
    QueryResponse rsp = req.process(leaderClient, TLOG_COLLECTION);
    assertEquals(1, rsp.getResults().size());
    assertEquals("1", rsp.getResults().get(0).getFieldValue("id"));

    verifier.verifyPhase();
    verifier.done();
  }

  @Test
  public void testAdminApi() throws Exception {
    var verifier = new GoldFileTraceVerifier(otelRule, getClass(), "testAdminApi");
    // TODO use a CloudSolrClient.  However it's not yet deterministic due to use of random not
    //   aligned to the test seed.
    var client = cluster.getJettySolrRunner(0).getSolrClient();

    MetricsRequest request = new MetricsRequest();
    request.setResponseParser(new InputStreamResponseParser(MetricUtils.PROMETHEUS_METRICS_WT));
    NamedList<Object> rsp = client.request(request);
    ((InputStream) rsp.get("stream")).close();
    verifier.verifyPhase();

    CollectionAdminRequest.listCollections(client);
    verifier.verifyPhase();

    verifier.done();
  }

  @Test
  public void testV2Api() throws Exception {
    var verifier = new GoldFileTraceVerifier(otelRule, getClass(), "testV2Api");
    // TODO use a CloudSolrClient.  However it's not yet deterministic due to use of random not
    //   aligned to the test seed.
    var client = cluster.getJettySolrRunner(0).getSolrClient();

    new V2Request.Builder("/collections/" + COLLECTION + "/reload")
        .withMethod(SolrRequest.METHOD.POST)
        .withPayload("{}")
        .build()
        .process(client);
    verifier.verifyPhase();

    new V2Request.Builder("/c/" + COLLECTION + "/update/json")
        .withMethod(SolrRequest.METHOD.POST)
        .withPayload("{\"id\":\"9\"}")
        .withParams(params("commit", "true"))
        .build()
        .process(client);
    verifier.verifyPhase();

    final V2Response v2Response =
        new V2Request.Builder("/c/" + COLLECTION + "/select")
            .withMethod(SolrRequest.METHOD.GET)
            .withParams(params("q", "id:9"))
            .build()
            .process(client);
    verifier.verifyPhase();
    assertEquals(1, ((SolrDocumentList) v2Response.getResponse().get("response")).getNumFound());

    verifier.done();
  }

  @Test
  public void testInternalCollectionApiCommands() throws Exception {
    String collecton = "testInternalCollectionApiCommands";
    verifyCollectionCreation(collecton);
    verifyCollectionModification(collecton);
    verifyCollectionDeletion(collecton);
  }

  @Test
  public void testUnsampledCallerSkipsOverseerCommand() throws Exception {
    var reload = CollectionAdminRequest.reloadCollection(COLLECTION);
    reload.addHeader("traceparent", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-00");
    assertEquals(0, reload.process(cluster.getSolrClient()).getStatus());
    assertEquals(List.of(), getAndClearSpans());
  }

  @Test
  public void testMessageWithoutTraceContext() {
    var message = new ZkNodeProps(Map.of("operation", "reload", "name", "collection1"));
    var context = CollApiCmds.TraceAwareCommand.extractTraceContext(message);
    assertFalse(Span.fromContext(context).getSpanContext().isValid());
  }

  @Test
  public void testRoutedAliasDoesNotStoreTraceContext() throws Exception {
    String traceId = "0af7651916cd43dd8448eb211c80319c";
    String alias = "testRoutedAliasDoesNotStoreTraceContext";
    var create =
        CollectionAdminRequest.createCategoryRoutedAlias(
            alias, "cat", 20, CollectionAdminRequest.createCollection("_unused_", "config", 1, 1));
    create.addHeader("traceparent", "00-" + traceId + "-b7ad6b7169203331-01");
    assertEquals(0, create.process(cluster.getSolrClient()).getStatus());

    var aliasesManager = cluster.getZkStateReader().getAliasesManager();
    aliasesManager.update();
    var props = aliasesManager.getAliases().getCollectionAliasProperties(alias);
    assertFalse(props.toString(), props.values().stream().anyMatch(v -> v.contains(traceId)));
  }

  private void verifyCollectionCreation(String collection) throws Exception {
    var a1 = CollectionAdminRequest.createCollection(collection, 2, 2);
    CollectionAdminResponse r1 = a1.process(cluster.getSolrClient());
    assertEquals(0, r1.getStatus());

    // Expecting 8 spans:
    // 1. api call "name=post:/admin/collections". db.instance=testInternalCollectionApiCommands
    // - root span, all following spans will have the same traceId
    // 2. internal CollectionApiCommand "name=CreateCollectionCmd"
    // db.instance=testInternalCollectionApiCommands
    // - child of the api call span, parent of the core admin spans
    //
    // 3..6 (4 times) name=create:/admin/cores
    // db.instance=testInternalCollectionApiCommands_shard1_replica_n2
    // db.instance=testInternalCollectionApiCommands_shard2_replica_n4
    // db.instance=testInternalCollectionApiCommands_shard2_replica_n1
    // db.instance=testInternalCollectionApiCommands_shard1_replica_n6
    //
    // 7..8 (2 times) name=post:/{core}/get (FingerPrinting to get versions from non-leaders)
    // db.instance=testInternalCollectionApiCommands_shard2_replica_n1
    // db.instance=testInternalCollectionApiCommands_shard1_replica_n6
    //
    // 9..10 (2 times) name=post:/{core}/get (PeerSync request to non-leaders)
    // db.instance=testInternalCollectionApiCommands_shard2_replica_n1
    // db.instance=testInternalCollectionApiCommands_shard1_replica_n6
    //
    // 11..12 (2 times) name=post:/{core}/get (FingerPrinting to get versions from leaders PeerSync)
    // db.instance=testInternalCollectionApiCommands_shard2_replica_n4
    // db.instance=testInternalCollectionApiCommands_shard1_replica_n2

    var finishedSpans = getAndClearSpans(1);
    var s0 = finishedSpans.remove(0);
    assertCollectionName(s0, collection);
    assertEquals("create:/admin/collections", s0.getName());

    Map<String, Integer> ops = new HashMap<>();
    assertEquals(11, finishedSpans.size());
    for (var span : finishedSpans) {
      if (span.getName().equals("CreateCollectionCmd")) {
        assertEquals(s0.getSpanId(), span.getParentSpanId());
        assertCollectionName(span, collection);
      } else {
        assertCoreName(span, collection);
      }
      assertEquals(s0.getTraceId(), span.getTraceId());
      ops.put(span.getName(), ops.getOrDefault(span.getName(), 0) + 1);
    }
    var expectedOps =
        Map.of("CreateCollectionCmd", 1, "create:/admin/cores", 4, "post:/{core}/get", 6);
    assertEquals(expectedOps, ops);
  }

  private void verifyCollectionModification(String collection) throws Exception {
    var request =
        CollectionAdminRequest.modifyCollection(collection, Map.of("replicationFactor", 3));
    assertEquals(0, request.process(cluster.getSolrClient()).getStatus());
    getAndClearSpans(1);
  }

  private void verifyCollectionDeletion(String collection) throws Exception {
    var a1 = CollectionAdminRequest.deleteCollection(collection);
    CollectionAdminResponse r1 = a1.process(cluster.getSolrClient());
    assertEquals(0, r1.getStatus());

    // Expecting 6 spans:
    // 1. api call "name=delete:/admin/collections". db.instance=testInternalCollectionApiCommands
    // - root span, all following spans will have the same traceId
    // 2. internal CollectionApiCommand "name=DeleteCollectionCmd"
    // db.instance=testInternalCollectionApiCommands
    // - child of the api call span, parent of the core admin spans
    //
    // 3..6 (4 times) name=unload:/admin/cores
    // db.instance=testInternalCollectionApiCommands_shard2_replica_n1
    // db.instance=testInternalCollectionApiCommands_shard1_replica_n2
    // db.instance=testInternalCollectionApiCommands_shard2_replica_n4
    // db.instance=testInternalCollectionApiCommands_shard1_replica_n6

    var finishedSpans = getAndClearSpans(1);
    var s0 = finishedSpans.remove(0);
    assertCollectionName(s0, collection);
    assertEquals("delete:/admin/collections", s0.getName());

    Map<String, Integer> ops = new HashMap<>();
    assertEquals(5, finishedSpans.size());
    for (var span : finishedSpans) {
      if (span.getName().equals("DeleteCollectionCmd")) {
        assertEquals(s0.getSpanId(), span.getParentSpanId());
        assertCollectionName(span, collection);
      } else {
        assertCoreName(span, collection);
      }
      assertEquals(s0.getTraceId(), span.getTraceId());
      ops.put(span.getName(), ops.getOrDefault(span.getName(), 0) + 1);
    }
    var expectedOps = Map.of("DeleteCollectionCmd", 1, "unload:/admin/cores", 4);
    assertEquals(expectedOps, ops);
  }

  private static void assertCollectionName(SpanData span, String collection) {
    assertEquals(collection, span.getAttributes().get(TraceUtils.TAG_DB));
  }

  private static void assertCoreName(SpanData span, String collection) {
    assertTrue(span.getAttributes().get(TraceUtils.TAG_DB).startsWith(collection + "_"));
  }

  private static List<SpanData> getAndClearSpans() {
    return TracingTestUtil.getAndClearSpans(otelRule);
  }

  private static List<SpanData> getAndClearSpans(int minExpected) {
    return TracingTestUtil.getAndClearSpans(otelRule, minExpected);
  }
}
