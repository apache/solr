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

import com.carrotsearch.randomizedtesting.annotations.TimeoutSuite;
import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.lucene.tests.util.TimeUnits;
import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.SolrServerException;
import org.apache.solr.client.solrj.impl.CloudSolrClient;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.CollectionsApi;
import org.apache.solr.client.solrj.request.SolrQuery;
import org.apache.solr.client.solrj.response.QueryResponse;
import org.apache.solr.client.solrj.response.RequestStatusState;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.cloud.DocCollection;
import org.apache.solr.common.cloud.Replica;
import org.apache.solr.common.cloud.RoutingRule;
import org.apache.solr.common.cloud.Slice;
import org.apache.solr.common.util.TimeSource;
import org.apache.solr.core.SolrCore;
import org.apache.solr.update.UpdateLog;
import org.apache.solr.util.TimeOut;
import org.apache.zookeeper.KeeperException;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// Slow in nightly runs.
@TimeoutSuite(millis = 15 * TimeUnits.MINUTE)
public class MigrateRouteKeyTest extends SolrCloudTestCase {

  @BeforeClass
  public static void setupCluster() throws Exception {
    configureCluster(2).addConfig("conf", configset("cloud-minimal")).configure();
  }

  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  private boolean waitForRuleToExpire(
      String collection, String shard, String splitKey, long finishTime)
      throws KeeperException, InterruptedException, SolrServerException, IOException {
    DocCollection state;
    Slice slice;
    boolean ruleRemoved = false;
    long expiryTime = finishTime + TimeUnit.NANOSECONDS.convert(60, TimeUnit.SECONDS);
    while (System.nanoTime() < expiryTime) {
      cluster.getZkStateReader().forceUpdateCollection(collection);
      state = getCollectionState(collection);
      slice = state.getSlice(shard);
      Map<String, RoutingRule> routingRules = slice.getRoutingRules();
      if (routingRules == null || routingRules.isEmpty() || !routingRules.containsKey(splitKey)) {
        ruleRemoved = true;
        break;
      }
      SolrInputDocument doc = new SolrInputDocument();
      doc.addField("id", splitKey + random().nextInt());
      cluster.getSolrClient().add(collection, doc);
      Thread.sleep(1000);
    }
    return ruleRemoved;
  }

  protected void invokeCollectionMigration(
      CollectionAdminRequest.AsyncCollectionAdminRequest request)
      throws IOException, SolrServerException, InterruptedException {
    request.processAndWait(cluster.getSolrClient(), 60000);
  }

  @Test
  public void testMissingSplitKey() throws Exception {
    String sourceCollection = "testMissingSplitKey-source";
    CollectionAdminRequest.createCollection(sourceCollection, "conf", 1, 1)
        .process(cluster.getSolrClient());
    String targetCollection = "testMissingSplitKey-target";
    CollectionAdminRequest.createCollection(targetCollection, "conf", 1, 1)
        .process(cluster.getSolrClient());

    RemoteSolrException remoteSolrException =
        expectThrows(
            RemoteSolrException.class,
            "Expected an exception in case split.key is not specified",
            () -> {
              CollectionAdminRequest.migrateData(sourceCollection, targetCollection, "")
                  .setForwardTimeout(45)
                  .process(cluster.getSolrClient());
            });
    assertTrue(remoteSolrException.getMessage().contains("split.key cannot be null or empty"));
  }

  @Test
  public void updateSucceedsAfterMigrateTargetIsDeleted() throws Exception {
    String sourceCollection = "deletedMigrateTarget-source";
    CollectionAdminRequest.createCollection(sourceCollection, "conf", 1, 2)
        .process(cluster.getSolrClient());
    String targetCollection = "deletedMigrateTarget-target";
    CollectionAdminRequest.createCollection(targetCollection, "conf", 1, 1)
        .process(cluster.getSolrClient());

    cluster.getSolrClient().add(sourceCollection, new SolrInputDocument("id", "a!1"));
    cluster.getSolrClient().commit(sourceCollection);

    invokeCollectionMigration(
        CollectionAdminRequest.migrateData(sourceCollection, targetCollection, "a!")
            .setForwardTimeout(45));
    waitForState(
        "Expected to find routing rule for split key a",
        sourceCollection,
        c -> {
          if (c == null) return false;
          Map<String, RoutingRule> routingRules = c.getSlice("shard1").getRoutingRules();
          return routingRules != null && routingRules.containsKey("a!");
        });

    CollectionAdminRequest.deleteCollection(targetCollection).process(cluster.getSolrClient());
    waitForState("Expected target collection deletion", targetCollection, c -> c == null);

    cluster.getSolrClient().add(sourceCollection, new SolrInputDocument("id", "a!2"));
    cluster.getSolrClient().commit(sourceCollection);

    DocCollection sourceState = getCollectionState(sourceCollection);
    assertEquals(2, sourceState.getSlice("shard1").getReplicas().size());
    for (Replica replica : sourceState.getSlice("shard1")) {
      var replicaClient = cluster.getSolrClient(replica);
      SolrQuery query = new SolrQuery("id:\"a!2\"");
      query.set("distrib", false);
      assertEquals(
          "Document missing from replica " + replica.getName(),
          1,
          replicaClient.query(query).getResults().getNumFound());
    }

    waitForState(
        "Expected dangling routing rule removal",
        sourceCollection,
        c -> {
          if (c == null) return false;
          Map<String, RoutingRule> routingRules = c.getSlice("shard1").getRoutingRules();
          return routingRules == null || !routingRules.containsKey("a!");
        });
  }

  @Test
  public void testRetryAfterFailedMigrate() throws Exception {
    String sourceCollection = "failedMigrate-source";
    CollectionAdminRequest.createCollection(sourceCollection, "conf", 1, 1)
        .process(cluster.getSolrClient());
    String targetCollection = "failedMigrate-target";
    CollectionAdminRequest.createCollection(targetCollection, "conf", 1, 1)
        .process(cluster.getSolrClient());

    cluster.getSolrClient().add(sourceCollection, new SolrInputDocument("id", "a!1"));
    cluster.getSolrClient().add(sourceCollection, new SolrInputDocument("id", "a!2"));
    cluster.getSolrClient().add(sourceCollection, new SolrInputDocument("id", "b!3"));
    cluster.getSolrClient().commit(sourceCollection);

    // MIGRATE deletes a leftover temporary collection before it starts, but can't delete one that
    // an alias refers to. Creating the temporary collection then fails, after the target leader
    // has started buffering updates.
    String tempCollection = "split_shard1_temp_shard1";
    CollectionAdminRequest.createCollection(tempCollection, "conf", 1, 1)
        .process(cluster.getSolrClient());
    CollectionAdminRequest.createAlias("failedMigrate-blocker", tempCollection)
        .process(cluster.getSolrClient());
    RemoteSolrException e =
        expectThrows(
            RemoteSolrException.class,
            () ->
                CollectionAdminRequest.migrateData(sourceCollection, targetCollection, "a!")
                    .setForwardTimeout(45)
                    .process(cluster.getSolrClient()));
    assertTrue(e.getMessage(), e.getMessage().contains("collection already exists"));
    assertFailedMigrateUndone(sourceCollection, targetCollection);

    assertEquals(
        RequestStatusState.FAILED,
        CollectionAdminRequest.migrateData(sourceCollection, targetCollection, "a!")
            .setForwardTimeout(45)
            .processAndWait(cluster.getSolrClient(), 60));
    assertFailedMigrateUndone(sourceCollection, targetCollection);

    CollectionAdminRequest.deleteAlias("failedMigrate-blocker").process(cluster.getSolrClient());
    CollectionAdminRequest.migrateData(sourceCollection, targetCollection, "a!")
        .setForwardTimeout(45)
        .process(cluster.getSolrClient());
    cluster.getSolrClient().commit(targetCollection);
    assertEquals(
        2,
        cluster
            .getSolrClient()
            .query(targetCollection, new SolrQuery("*:*"))
            .getResults()
            .getNumFound());
  }

  /** Checks that the target leader isn't buffering updates and the routing rule is gone. */
  private void assertFailedMigrateUndone(String sourceCollection, String targetCollection)
      throws Exception {
    Replica targetLeader = getCollectionState(targetCollection).getLeader("shard1");
    try (SolrCore core =
        cluster
            .getReplicaJetty(targetLeader)
            .getCoreContainer()
            .getCore(targetLeader.getCoreName())) {
      assertEquals(UpdateLog.State.ACTIVE, core.getUpdateHandler().getUpdateLog().getState());
    }
    waitForState(
        "Expected the routing rule of the failed MIGRATE to be removed",
        sourceCollection,
        c -> {
          Map<String, RoutingRule> routingRules = c.getSlice("shard1").getRoutingRules();
          return routingRules == null || !routingRules.containsKey("a!");
        });
  }

  @Test
  public void multipleShardMigrateTest() throws Exception {

    String sourceCollection = "sourceCollection";
    CollectionAdminRequest.createCollection(sourceCollection, "conf", 2, 1)
        .process(cluster.getSolrClient());

    final String splitKey = "a";
    final int BIT_SEP = 1;
    int splitKeyCount = 0;
    for (int id = 0; id < 26 * 3; id++) {
      String shardKey =
          "" + (char) ('a' + (id % 26)); // See comment in ShardRoutingTest for hash distribution
      String key = shardKey;
      if (splitKey.equals(shardKey)) {
        key += "/" + BIT_SEP; // spread it over half the collection
      }
      SolrInputDocument doc = new SolrInputDocument();
      doc.addField("id", key + "!" + id);
      doc.addField("n_ti", id);
      cluster.getSolrClient().add(sourceCollection, doc);
      if (splitKey.equals(shardKey)) splitKeyCount++;
    }
    assertTrue(splitKeyCount > 0);

    String targetCollection = "migrate_multipleshardtest_targetCollection";
    CollectionAdminRequest.createCollection(targetCollection, "conf", 1, 1)
        .process(cluster.getSolrClient());

    Indexer indexer = new Indexer(cluster.getSolrClient(), sourceCollection, splitKey, 1, 30);
    indexer.start();

    DocCollection state = getCollectionState(targetCollection);
    Replica replica = state.replicaStream().findFirst().orElseThrow();
    SolrClient collectionClient = cluster.getSolrClient(replica);
    SolrQuery solrQuery = new SolrQuery("*:*");
    assertEquals(
        "DocCount on target collection does not match",
        0,
        collectionClient.query(solrQuery).getResults().getNumFound());

    invokeCollectionMigration(
        CollectionAdminRequest.migrateData(
                sourceCollection, targetCollection, splitKey + "/" + BIT_SEP + "!")
            .setForwardTimeout(45));

    long finishTime = System.nanoTime();

    indexer.join();
    splitKeyCount += indexer.getSplitKeyCount();

    try {
      cluster.getSolrClient().deleteById(sourceCollection, "a/" + BIT_SEP + "!104");
      splitKeyCount--;
    } catch (Exception e) {
      log.warn("Error deleting document a/{}!104", BIT_SEP, e);
    }
    cluster.getSolrClient().commit(sourceCollection);
    collectionClient.commit();

    solrQuery = new SolrQuery("*:*").setRows(1000);
    QueryResponse response = collectionClient.query(solrQuery);
    log.info("Response from target collection: {}", response);
    assertEquals(
        "DocCount on target collection does not match",
        splitKeyCount,
        response.getResults().getNumFound());

    waitForState(
        "Expected to find routing rule for split key " + splitKey,
        sourceCollection,
        c -> {
          if (c == null) return false;
          Slice shard = c.getSlice("shard2");
          if (shard == null) return false;
          if (shard.getRoutingRules() == null || shard.getRoutingRules().isEmpty()) return false;
          if (shard.getRoutingRules().get(splitKey + "!") == null) return false;
          return true;
        });

    boolean ruleRemoved = waitForRuleToExpire(sourceCollection, "shard2", splitKey, finishTime);
    assertTrue("Routing rule was not expired", ruleRemoved);
  }

  @Test
  public void testMigrateDocs() throws Exception {
    final String source = "v2MigrateSource";
    final String target = "v2MigrateTarget";
    createMigrationCollections(source, target);

    final var request = new CollectionsApi.MigrateDocs(source);
    request.setTarget(target);
    request.setSplitKey("a!");
    request.setForwardTimeout(45);
    final var response = request.process(cluster.getSolrClient());
    assertEquals(0, response.responseHeader.status);

    assertMigrationResult(source, target);
  }

  @Test
  public void testMigrateDocsAsyncWithAliases() throws Exception {
    final String source = "v2MigrateAsyncSource";
    final String target = "v2MigrateAsyncTarget";
    final String sourceAlias = "v2MigrateSourceAlias";
    final String targetAlias = "v2MigrateTargetAlias";
    final String asyncId = "v2MigrateAsyncId";
    createMigrationCollections(source, target);
    CollectionAdminRequest.createAlias(sourceAlias, source).process(cluster.getSolrClient());
    CollectionAdminRequest.createAlias(targetAlias, target).process(cluster.getSolrClient());

    final var request = new CollectionsApi.MigrateDocs(sourceAlias);
    request.setTarget(targetAlias);
    request.setSplitKey("a!");
    request.setForwardTimeout(45);
    request.setFollowAliases(true);
    request.setAsync(asyncId);
    final var response = request.process(cluster.getSolrClient());
    assertEquals(0, response.responseHeader.status);

    assertEquals(asyncId, response.requestId);
    assertEquals(
        RequestStatusState.COMPLETED,
        CollectionAdminRequest.requestStatus(asyncId).waitFor(cluster.getSolrClient(), 120));
    assertMigrationResult(source, target);
  }

  private void createMigrationCollections(String source, String target) throws Exception {
    CollectionAdminRequest.createCollection(source, "conf", 1, 1).process(cluster.getSolrClient());
    CollectionAdminRequest.createCollection(target, "conf", 1, 1).process(cluster.getSolrClient());
    cluster.waitForActiveCollection(source, 1, 1);
    cluster.waitForActiveCollection(target, 1, 1);
    cluster.getSolrClient().add(source, new SolrInputDocument("id", "a!1"));
    cluster.getSolrClient().add(source, new SolrInputDocument("id", "b!1"));
    cluster.getSolrClient().add(target, new SolrInputDocument("id", "existing!1"));
    cluster.getSolrClient().commit(source);
    cluster.getSolrClient().commit(target);
  }

  private void assertMigrationResult(String source, String target) throws Exception {
    waitForState(
        "Expected a routing rule for split key a!",
        source,
        c -> {
          if (c == null) {
            return false;
          }
          Map<String, RoutingRule> rules = c.getSlice("shard1").getRoutingRules();
          return rules != null && rules.containsKey("a!");
        });

    assertEquals(
        target,
        getCollectionState(source)
            .getSlice("shard1")
            .getRoutingRules()
            .get("a!")
            .getTargetCollectionName());
    cluster.getSolrClient().commit(target);
    final var documents =
        cluster.getSolrClient().query(target, new SolrQuery("*:*").setFields("id")).getResults();
    assertEquals(2, documents.getNumFound());
    assertEquals(
        Set.of("a!1", "existing!1"),
        documents.stream()
            .map(document -> document.getFieldValue("id"))
            .collect(Collectors.toSet()));
  }

  static class Indexer extends Thread {
    final int seconds;
    final CloudSolrClient cloudClient;
    final String splitKey;
    private final String collection;
    int splitKeyCount = 0;
    final int bitSep;

    public Indexer(
        CloudSolrClient cloudClient, String collection, String splitKey, int bitSep, int seconds) {
      this.cloudClient = cloudClient;
      this.collection = collection;
      this.splitKey = splitKey;
      this.bitSep = bitSep;
      this.seconds = seconds;
    }

    @Override
    public void run() {
      TimeOut timeout = new TimeOut(seconds, TimeUnit.SECONDS, TimeSource.NANO_TIME);
      for (int id = 26 * 3; id < 500 && !timeout.hasTimedOut(); id++) {
        String shardKey =
            "" + (char) ('a' + (id % 26)); // See comment in ShardRoutingTest for hash distribution
        SolrInputDocument doc = new SolrInputDocument();
        doc.addField("id", shardKey + (bitSep != -1 ? "/" + bitSep : "") + "!" + id);
        doc.addField("n_ti", id);
        try {
          cloudClient.add(collection, doc);
          if (splitKey.equals(shardKey)) splitKeyCount++;
        } catch (Exception e) {
          log.error("Exception while adding document id: {}", doc.getField("id"), e);
        }
        try {
          Thread.sleep(50);
        } catch (InterruptedException e) {
          return;
        }
      }
    }

    public int getSplitKeyCount() {
      return splitKeyCount;
    }
  }
}
