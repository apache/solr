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

import com.carrotsearch.randomizedtesting.annotations.Name;
import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;
import jakarta.servlet.Filter;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletRequest;
import jakarta.servlet.ServletResponse;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.file.Files;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.IntConsumer;
import org.apache.lucene.tests.util.TestRuleRestoreSystemProperties;
import org.apache.solr.client.solrj.impl.HttpSolrClient;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.CoreAdminRequest;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.cloud.Replica;
import org.apache.solr.common.cloud.Slice;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.common.util.ExecutorUtil;
import org.apache.solr.common.util.SolrNamedThreadFactory;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.embedded.JettySolrRunner;
import org.apache.solr.handler.admin.CoreAdminHandler;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.request.SolrRequestInfo;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.solr.update.UpdateLog;
import org.apache.solr.util.TestInjection;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TestRule;

/** A newly elected leader can still be replaying its log when its peer asks to recover. */
public class LeaderReplayReadinessTest extends SolrCloudTestCase {
  private static final String COLLECTION = "leader_replay";
  private static final String SHARD = "shard1";
  private static final String OBSERVATION = LeaderReplayReadinessTest.class.getName();

  @ParametersFactory
  public static Iterable<Object[]> parameters() {
    return List.of(new Object[] {false}, new Object[] {true});
  }

  private final boolean perReplicaState;
  private final Runnable previousReplay = UpdateLog.testing_logReplayHook;
  private final Runnable previousFinish = UpdateLog.testing_logReplayFinishHook;
  private final boolean previousSkipCommit = TestInjection.skipIndexWriterCommitOnClose;

  public LeaderReplayReadinessTest(@Name("perReplicaState") boolean perReplicaState) {
    this.perReplicaState = perReplicaState;
  }

  @Rule
  public final TestRule restoreProperties =
      new TestRuleRestoreSystemProperties(
          "solr.directoryFactory",
          "solr.ulog.numRecordsToKeep",
          "leaderVoteWait",
          "leaderConflictResolveWait",
          "solr.cloud.prep.recovery.read.timeout.additional.ms",
          "solr.cloud.prs.enabled");

  @Before
  public void setupCluster() throws Exception {
    System.setProperty("solr.directoryFactory", "solr.StandardDirectoryFactory");
    System.setProperty("solr.ulog.numRecordsToKeep", "1000");
    System.setProperty("leaderVoteWait", "3000");
    System.setProperty("leaderConflictResolveWait", "5000");
    System.setProperty("solr.cloud.prep.recovery.read.timeout.additional.ms", "30000");
    System.setProperty("solr.cloud.prs.enabled", Boolean.toString(perReplicaState));

    String solrXml =
        Files.readString(TEST_PATH().resolve("solr.xml"))
            .replace(
                "<solr>",
                "<solr><str name=\"adminHandler\">" + ObservingHandler.class.getName() + "</str>");
    configureCluster(2)
        .withJettyConfig(b -> b.withFilter(StatusFilter.class, "/*"))
        .withSolrXml(solrXml)
        .addConfig("conf", configset("cloud-minimal"))
        .configure();
  }

  @After
  public void tearDownCluster() throws Exception {
    try {
      shutdownCluster();
    } finally {
      UpdateLog.testing_logReplayHook = previousReplay;
      UpdateLog.testing_logReplayFinishHook = previousFinish;
      TestInjection.skipIndexWriterCommitOnClose = previousSkipCommit;
    }
  }

  @Test
  public void testGuardedPreRecoveryWhileLeaderReplayHeld() throws Exception {
    restartReplicas(true);
  }

  @Test
  public void testHealthyControlAfterLeaderReplayFinished() throws Exception {
    restartReplicas(false);
  }

  private void restartReplicas(boolean holdReplay) throws Exception {
    CollectionAdminRequest.createCollection(COLLECTION, "conf", 1, 2, 0, 0)
        .setPerReplicaState(perReplicaState)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(COLLECTION, 1, 2);
    var collection = getCollectionState(COLLECTION);
    assertEquals(perReplicaState, collection.isPerReplicaState());
    Slice slice = collection.getSlice(SHARD);
    Replica leader = slice.getLeader();
    assertNotNull(leader);
    Replica follower = slice.getReplicas(r -> !r.getName().equals(leader.getName())).getFirst();
    var leaderJetty = cluster.getReplicaJetty(leader);
    var followerJetty = cluster.getReplicaJetty(follower);

    var client = cluster.getSolrClient();
    client.add(COLLECTION, List.of(document(0), document(1)));
    client.commit(COLLECTION);
    client.add(COLLECTION, List.of(document(2), document(3), document(4), document(5)));
    var versions = readVersions(leader);
    assertEquals(versions, readVersions(follower));

    TestInjection.skipIndexWriterCommitOnClose = true;
    stop(followerJetty, follower);
    stop(leaderJetty, leader);

    var entered = new CountDownLatch(1);
    var release = new CountDownLatch(holdReplay ? 1 : 0);
    var finished = new CountDownLatch(1);
    var holding = new AtomicBoolean();
    UpdateLog.testing_logReplayHook =
        () -> {
          if (previousReplay != null) previousReplay.run();
          if (entered.getCount() == 0 || !replaying(leader)) return;
          holding.set(holdReplay);
          entered.countDown();
          try {
            if (!release.await(180, TimeUnit.SECONDS))
              throw new AssertionError("Replay was never released");
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
          } finally {
            holding.set(false);
          }
        };
    UpdateLog.testing_logReplayFinishHook =
        () -> {
          if (previousFinish != null) previousFinish.run();
          if (replaying(leader)) finished.countDown();
        };

    Response response;
    boolean heldAtCompletion;
    var startup = ExecutorUtil.newMDCAwareFixedThreadPool(2, new SolrNamedThreadFactory("restart"));
    try {
      var leaderStart =
          startup.submit(
              () -> {
                leaderJetty.start();
                return null;
              });
      Future<?> followerStart;
      try {
        assertTrue("Leader did not replay", entered.await(60, TimeUnit.SECONDS));
        if (holdReplay) {
          assertTrue(holding.get());
          waitForState(
              "Leader not elected during replay",
              COLLECTION,
              c -> {
                var current = c.getLeader(SHARD);
                return current != null && leader.getName().equals(current.getName());
              });
          assertPeerStillOffline(leaderJetty, leader, follower);
        } else {
          assertTrue("Leader replay did not finish", finished.await(60, TimeUnit.SECONDS));
          leaderStart.get(60, TimeUnit.SECONDS);
          waitForState(
              "Leader not active",
              COLLECTION,
              (live, c) -> {
                var current = c.getLeader(SHARD);
                return current != null
                    && leader.getName().equals(current.getName())
                    && current.isActive(live);
              });
        }

        // Arm the handler only after the explicit offline probe. The next request comes from
        // RecoveryStrategy on the restarting follower, using its real SolrJ client.
        var handler = (ObservingHandler) leaderJetty.getCoreContainer().getMultiCoreHandler();
        var result = new CompletableFuture<Response>();
        handler.nextRequest = result;
        followerStart =
            startup.submit(
                () -> {
                  followerJetty.start();
                  return null;
                });
        response = result.get(45, TimeUnit.SECONDS);
        heldAtCompletion = holding.get() && finished.getCount() != 0;
      } finally {
        release.countDown();
      }
      leaderStart.get(60, TimeUnit.SECONDS);
      followerStart.get(60, TimeUnit.SECONDS);
    } finally {
      startup.shutdownNow();
      assertTrue(startup.awaitTermination(30, TimeUnit.SECONDS));
    }

    // Let startup finish even when testing a broken implementation that returned early.
    cluster.waitForActiveCollection(COLLECTION, 60, TimeUnit.SECONDS, 1, 2);
    assertTrue("Leader replay did not finish", finished.await(60, TimeUnit.SECONDS));
    var p = response.params();
    assertEquals(leader.getCoreName(), p.get("core"));
    assertEquals(follower.getName(), p.get("coreNodeName"));
    assertEquals(follower.getNodeName(), p.get("nodeName"));
    assertEquals("recovering", p.get("state"));
    assertTrue(p.getBool("onlyIfLeader", false));
    assertTrue(p.getBool("onlyIfLeaderActive", false));
    assertTrue(p.getBool("checkLive", false));
    assertEquals(leader.getName(), response.leader());
    assertTrue(response.elected());
    assertEquals(Replica.State.ACTIVE, response.local());
    if (holdReplay) {
      assertTrue("Replay ended before PREPRECOVERY completed", heldAtCompletion);
      assertFalse(response.registered());
      assertEquals(Replica.State.DOWN, response.visible());
      assertEquals(Replica.State.RECOVERING, response.peer());
      assertNotEquals(
          "guarded request succeeded while leader replay was held", 200, response.status());
      assertEquals(500, response.status());
      assertNotNull(response.error());
      assertEquals("Timeout waiting for collection state.", response.error().getMessage());
    } else {
      assertEquals(Replica.State.ACTIVE, response.visible());
      assertEquals(200, response.status());
      assertNull(response.error());
    }
    client.commit(COLLECTION);
    assertEquals(versions, readVersions(leader));
    assertEquals(versions, readVersions(follower));
  }

  private static boolean replaying(Replica leader) {
    var info = SolrRequestInfo.getRequestInfo();
    return info != null
        && info.getReq() != null
        && info.getReq().getCore() != null
        && leader.getCoreName().equals(info.getReq().getCore().getName());
  }

  private static void stop(JettySolrRunner jetty, Replica replica) throws Exception {
    jetty.stop();
    cluster
        .getZkStateReader()
        .waitForLiveNodes(
            30, TimeUnit.SECONDS, (oldNodes, live) -> !live.contains(replica.getNodeName()));
  }

  private static SolrInputDocument document(int i) {
    return sdoc("id", "doc-" + i, "fieldName_s", "value-" + i);
  }

  private static Map<String, Object> readVersions(Replica replica) throws Exception {
    var versions = new LinkedHashMap<String, Object>();
    var client = cluster.getSolrClient(replica);
    for (int i = 0; i < 6; i++) {
      String id = "doc-" + i;
      var doc = client.getById(id, params("distrib", "false", "fl", "id,_version_,fieldName_s"));
      assertNotNull("Missing document " + id + " on " + replica.getName(), doc);
      assertEquals(id, doc.getFieldValue("id"));
      assertEquals("value-" + i, doc.getFieldValue("fieldName_s"));
      assertNotNull(doc.getFieldValue("_version_"));
      versions.put(id, doc.getFieldValue("_version_"));
    }
    return versions;
  }

  private static void assertPeerStillOffline(JettySolrRunner jetty, Replica leader, Replica peer)
      throws Exception {
    var probe = new CoreAdminRequest.WaitForState();
    probe.setCoreName(leader.getCoreName());
    probe.setNodeName(peer.getNodeName());
    probe.setCoreNodeName(peer.getName());
    probe.setState(Replica.State.RECOVERING);
    probe.setCheckLive(true);
    probe.setOnlyIfLeader(true);
    probe.setOnlyIfLeaderActive(true);
    try (var client = HttpSolrClient.builder(jetty.getBaseUrl().toString()).build()) {
      var error = expectThrows(SolrException.class, () -> probe.process(client));
      assertEquals(500, error.code());
      assertTrue(
          error.getMessage(), error.getMessage().contains("Timeout waiting for collection state"));
    }
  }

  private record Response(
      SolrParams params,
      String leader,
      boolean elected,
      boolean registered,
      Replica.State local,
      Replica.State visible,
      Replica.State peer,
      int status,
      Exception error) {}

  /** Capture the two states on arrival and delegate to the normal CoreAdmin request path. */
  public static class ObservingHandler extends CoreAdminHandler {
    private volatile CompletableFuture<Response> nextRequest;

    public ObservingHandler(CoreContainer cores) {
      super(cores);
    }

    @Override
    public void handleRequest(SolrQueryRequest req, SolrQueryResponse rsp) {
      var result = nextRequest;
      var p = req.getParams();
      if (result == null || !"PREPRECOVERY".equalsIgnoreCase(p.get("action"))) {
        super.handleRequest(req, rsp);
        return;
      }
      nextRequest = null;
      try {
        var local = coreContainer.getCoreDescriptor(p.get("core")).getCloudDescriptor();
        boolean elected = local.isLeader();
        boolean registered = local.hasRegistered();
        var published = local.getLastPublished();
        var reader = cluster.getZkStateReader();
        // The follower publishes RECOVERING before sending PREPRECOVERY, but the
        // collection-state watcher can still be processing that publication here.
        // Wait before delegating so the test exercises the leader-readiness guard
        // with the follower actually visible and live, not an unrelated stale state.
        reader.waitForState(
            COLLECTION,
            20,
            TimeUnit.SECONDS,
            (live, collection) -> {
              if (collection == null) return false;
              var replica = collection.getReplica(p.get("coreNodeName"));
              return replica != null
                  && replica.getState() == Replica.State.RECOVERING
                  && live.contains(replica.getNodeName());
            });
        reader.forceUpdateCollection(COLLECTION);
        var state = reader.getClusterState().getCollection(COLLECTION);
        var leader = state.getLeader(SHARD);
        var visible = leader.getState();
        var peer = state.getReplica(p.get("coreNodeName")).getState();
        IntConsumer observe =
            status ->
                result.complete(
                    new Response(
                        p,
                        leader.getName(),
                        elected,
                        registered,
                        published,
                        visible,
                        peer,
                        status,
                        rsp.getException()));
        req.getHttpSolrCall().getReq().setAttribute(OBSERVATION, observe);
      } catch (Exception e) {
        result.completeExceptionally(e);
      }
      super.handleRequest(req, rsp);
    }
  }

  /** Observe the final server status after Solr has written the response. */
  public static class StatusFilter implements Filter {
    @Override
    public void doFilter(ServletRequest req, ServletResponse rsp, FilterChain chain)
        throws IOException, ServletException {
      chain.doFilter(req, rsp);
      if (req.getAttribute(OBSERVATION) instanceof IntConsumer observe) {
        observe.accept(((HttpServletResponse) rsp).getStatus());
      }
    }
  }
}
