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
package org.apache.solr.crossdc.update.processor;

import static org.apache.solr.update.processor.DistributingUpdateProcessorFactory.DISTRIB_UPDATE_PARAM;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.SolrQuery;
import org.apache.solr.client.solrj.request.UpdateRequest;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.common.cloud.Replica;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.core.CloseHook;
import org.apache.solr.core.SolrCore;
import org.apache.solr.crossdc.common.CrossDcConf;
import org.apache.solr.embedded.JettySolrRunner;
import org.apache.solr.metrics.SolrMetricsContext;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.solr.update.processor.DistributedUpdateProcessor.DistribPhase;
import org.apache.solr.update.processor.DistributedUpdateProcessorFactory;
import org.apache.solr.update.processor.UpdateRequestProcessor;
import org.apache.solr.update.processor.UpdateRequestProcessorFactory;
import org.apache.solr.util.plugin.SolrCoreAware;
import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * Runs the expanding delete-by-query path of {@link MirroringUpdateProcessor} against a real
 * multi-node cluster, so the searcher snapshot it takes and the way the distributed update
 * processor applies the command are not mocked.
 */
public class MirroringDbqExpansionCloudTest extends SolrCloudTestCase {

  private static final String COLLECTION = "dbqExpansion";

  @BeforeClass
  public static void setupCluster() throws Exception {
    System.setProperty(
        "solr.crossdc.processorFactory", RecordingMirroringProcessorFactory.class.getName());
    configureCluster(3)
        .addConfig("conf", getFile("configs/cloud-minimal/conf").toAbsolutePath())
        .configure();
  }

  @After
  public void cleanup() throws Exception {
    cluster.deleteAllCollections();
    RecordingMirroringProcessorFactory.MIRRORED.clear();
    RecordingMirroringProcessorFactory.FAIL_DELETES.set(false);
  }

  @Test
  public void testExpand() throws Exception {
    System.setProperty(CrossDcConf.EXPAND_DBQ, CrossDcConf.ExpandDbq.EXPAND.name());
    assertDbqExpanded();
  }

  @Test
  public void testDefaultIsExpand() throws Exception {
    System.clearProperty(CrossDcConf.EXPAND_DBQ);
    assertDbqExpanded();
  }

  @Test
  public void testNone() throws Exception {
    System.setProperty(CrossDcConf.EXPAND_DBQ, CrossDcConf.ExpandDbq.NONE.name());
    indexDocs();

    deleteByQuery("text:remove");

    assertEquals(2, numDocs());
    assertTrue("no delete-by-id expected", mirroredDeleteIds().isEmpty());
    assertEquals(List.of("text:remove"), mirroredDeleteQueries());
  }

  @Test
  public void testMatchAllQueryIsNeverExpanded() throws Exception {
    System.setProperty(CrossDcConf.EXPAND_DBQ, CrossDcConf.ExpandDbq.EXPAND.name());
    indexDocs();

    deleteByQuery("*:*");

    assertEquals(0, numDocs());
    assertTrue("no delete-by-id expected", mirroredDeleteIds().isEmpty());
    assertEquals(List.of("*:*"), mirroredDeleteQueries());
  }

  @Test
  public void testExpandPagesThroughMatches() throws Exception {
    System.setProperty(CrossDcConf.EXPAND_DBQ, "expand");
    int matching = 10;
    indexDocs(matching, 2);

    // 10 matches with at most 3 ids per request: more requests are needed than the 3 shards
    System.setProperty("solr.crossdc.dbq_rows", "3");
    deleteByQuery("text:remove");

    assertEquals(2, numDocs());
    List<String> expectedIds = new ArrayList<>();
    for (int i = 0; i < matching; i++) {
      expectedIds.add(String.format(Locale.ROOT, "doc%02d", i));
    }
    assertEquals(expectedIds, mirroredDeleteIds());
    List<UpdateRequest> pages = mirroredDeleteRequests();
    pages.forEach(r -> assertTrue("page size exceeded", r.getDeleteById().size() <= 3));
    assertTrue("10 ids in pages of 3 take at least 4 requests", pages.size() >= 4);
    assertTrue("DBQ must not be mirrored as-is", mirroredDeleteQueries().isEmpty());
  }

  @Test
  public void testPageSizeBelowOneIsOne() throws Exception {
    System.setProperty(CrossDcConf.EXPAND_DBQ, CrossDcConf.ExpandDbq.EXPAND.name());
    indexDocs();

    System.setProperty("solr.crossdc.dbq_rows", "0");
    deleteByQuery("text:remove");

    assertEquals(2, numDocs());
    assertEquals(List.of("doc00", "doc01", "doc02"), mirroredDeleteIds());
    assertEquals(3, mirroredDeleteRequests().size());
  }

  @Test
  public void testDocsAreNotDeletedWhenTheyCannotBeMirrored() throws Exception {
    System.setProperty(CrossDcConf.EXPAND_DBQ, CrossDcConf.ExpandDbq.EXPAND.name());
    indexDocs();
    System.setProperty("solr.crossdc.dbq_rows", "1");
    Replica leader = getCollectionState(COLLECTION).getSlice("shard1").getLeader();

    // the command as the shard leader gets it when the receiving node forwards it
    RecordingMirroringProcessorFactory.FAIL_DELETES.set(true);
    expectThrows(Exception.class, () -> deleteByQueryOnLeader(leader, "text:remove"));
    assertEquals("nothing may be deleted that was not mirrored", 5, numDocs());
    assertTrue(mirroredDeleteIds().isEmpty());

    // after the failure is gone the same request completes the delete
    RecordingMirroringProcessorFactory.FAIL_DELETES.set(false);
    deleteByQueryOnLeader(leader, "text:remove");
    cluster.getSolrClient().commit(COLLECTION);
    List<String> mirrored = mirroredDeleteIds();
    assertFalse("shard1 should have had matching docs", mirrored.isEmpty());
    assertEquals(5 - mirrored.size(), numDocs());
    for (String id : mirrored) {
      assertEquals(
          id,
          0,
          cluster
              .getSolrClient()
              .query(COLLECTION, new SolrQuery("id:" + id))
              .getResults()
              .getNumFound());
    }
  }

  @Test
  public void testExpandMirrorsDocsThatAreNotCommitted() throws Exception {
    System.setProperty(CrossDcConf.EXPAND_DBQ, CrossDcConf.ExpandDbq.EXPAND.name());
    indexDocs(3, 2, false);

    deleteByQuery("text:remove");

    assertEquals(2, numDocs());
    assertEquals(List.of("doc00", "doc01", "doc02"), mirroredDeleteIds());
    assertTrue("DBQ must not be mirrored as-is", mirroredDeleteQueries().isEmpty());
  }

  private void assertDbqExpanded() throws Exception {
    indexDocs();

    // more matches than the page size, so that they are mirrored in several requests
    System.setProperty("solr.crossdc.dbq_rows", "2");
    deleteByQuery("text:remove");

    assertEquals(2, numDocs());
    assertEquals(List.of("doc00", "doc01", "doc02"), mirroredDeleteIds());
    assertTrue("DBQ must not be mirrored as-is", mirroredDeleteQueries().isEmpty());
    mirroredDeleteRequests().forEach(r -> assertTrue(r.getDeleteById().size() <= 2));
  }

  /** Sends the delete to a shard leader in the phase of a command that another node forwarded. */
  private void deleteByQueryOnLeader(Replica leader, String query) throws Exception {
    try (SolrClient client = cluster.getReplicaJetty(leader).newSolrClient(leader.getCoreName())) {
      UpdateRequest request = new UpdateRequest().deleteByQuery(query);
      request.setParam(DISTRIB_UPDATE_PARAM, DistribPhase.TOLEADER.toString());
      request.process(client);
    }
  }

  /** Sends the delete to a random node, which may not host the matching documents. */
  private void deleteByQuery(String query) throws Exception {
    JettySolrRunner node =
        cluster.getJettySolrRunner(random().nextInt(cluster.getJettySolrRunners().size()));
    try (SolrClient client = node.newSolrClient(COLLECTION)) {
      new UpdateRequest().deleteByQuery(query).commit(client, COLLECTION);
    }
  }

  private void indexDocs() throws Exception {
    indexDocs(3, 2);
  }

  /** Indexes docs matching {@code text:remove}, followed by docs that do not. */
  private void indexDocs(int matching, int others) throws Exception {
    indexDocs(matching, others, true);
  }

  private void indexDocs(int matching, int others, boolean commit) throws Exception {
    CollectionAdminRequest.createCollection(COLLECTION, "conf", 3, 2)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(COLLECTION, 3, 6);

    UpdateRequest add = new UpdateRequest();
    for (int i = 0; i < matching + others; i++) {
      add.add(
          "id",
          String.format(Locale.ROOT, "doc%02d", i),
          "text",
          i < matching ? "remove me" : "keep me");
    }
    if (commit) {
      add.commit(cluster.getSolrClient(), COLLECTION);
    } else {
      add.process(cluster.getSolrClient(), COLLECTION);
    }
    RecordingMirroringProcessorFactory.MIRRORED.clear();
  }

  private long numDocs() throws Exception {
    return cluster.getSolrClient().query(COLLECTION, new SolrQuery("*:*")).getResults().size();
  }

  private static List<String> mirroredDeleteIds() {
    return RecordingMirroringProcessorFactory.MIRRORED.stream()
        .filter(r -> r.getDeleteById() != null)
        .flatMap(r -> r.getDeleteById().stream())
        .sorted()
        .collect(Collectors.toList());
  }

  private static List<UpdateRequest> mirroredDeleteRequests() {
    return RecordingMirroringProcessorFactory.MIRRORED.stream()
        .filter(r -> r.getDeleteById() != null)
        .collect(Collectors.toList());
  }

  private static List<String> mirroredDeleteQueries() {
    return RecordingMirroringProcessorFactory.MIRRORED.stream()
        .filter(r -> r.getDeleteQuery() != null)
        .flatMap(r -> r.getDeleteQuery().stream())
        .sorted()
        .collect(Collectors.toList());
  }

  /**
   * Test factory that builds a real {@link MirroringUpdateProcessor} the same way as {@link
   * MirroringUpdateRequestProcessorFactory}, with the DBQ expansion mode taken from {@link
   * CrossDcConf#EXPAND_DBQ}, but records mirrored requests in memory instead of sending them to
   * Kafka.
   */
  public static class RecordingMirroringProcessorFactory extends UpdateRequestProcessorFactory
      implements SolrCoreAware, UpdateRequestProcessorFactory.RunAlways {

    /** Requests passed to the mirroring handler. */
    public static final List<UpdateRequest> MIRRORED = new CopyOnWriteArrayList<>();

    /** Makes the handler fail the mirroring of delete-by-id requests. */
    public static final AtomicBoolean FAIL_DELETES = new AtomicBoolean();

    private volatile ProducerMetrics producerMetrics;

    @Override
    public void inform(SolrCore core) {
      SolrMetricsContext metricsContext = core.getSolrMetricsContext().getChildContext(this);
      producerMetrics = new ProducerMetrics(metricsContext, core);
      core.addCloseHook(
          new CloseHook() {
            @Override
            public void postClose(SolrCore core) {
              metricsContext.close();
            }
          });
    }

    @Override
    public UpdateRequestProcessor getInstance(
        SolrQueryRequest req, SolrQueryResponse rsp, UpdateRequestProcessor next) {
      DistributedUpdateProcessorFactory.addParamToDistributedRequestWhitelist(
          req, MirroringUpdateRequestProcessorFactory.SERVER_SHOULD_MIRROR);
      boolean doMirroring =
          req.getParams()
              .getBool(MirroringUpdateRequestProcessorFactory.SERVER_SHOULD_MIRROR, true);
      ModifiableSolrParams mirrorParams =
          doMirroring ? MirroringUpdateRequestProcessorFactory.createMirroredParams(req) : null;
      return new MirroringUpdateProcessor(
          next,
          doMirroring,
          false,
          true,
          CrossDcConf.ExpandDbq.getOrDefault(
              System.getProperty(CrossDcConf.EXPAND_DBQ), CrossDcConf.ExpandDbq.EXPAND),
          Long.MAX_VALUE,
          mirrorParams,
          DistribPhase.parseParam(req.getParams().get(DISTRIB_UPDATE_PARAM)),
          doMirroring
              ? request -> {
                if (FAIL_DELETES.get() && request.getDeleteById() != null) {
                  throw new IOException("injected mirroring failure");
                }
                MIRRORED.add(request);
              }
              : null,
          producerMetrics);
    }
  }
}
