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
import jakarta.servlet.ReadListener;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletInputStream;
import jakarta.servlet.ServletOutputStream;
import jakarta.servlet.ServletRequest;
import jakarta.servlet.ServletResponse;
import jakarta.servlet.WriteListener;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletRequestWrapper;
import jakarta.servlet.http.HttpServletResponse;
import jakarta.servlet.http.HttpServletResponseWrapper;
import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.PrintWriter;
import java.lang.invoke.MethodHandles;
import java.net.URLDecoder;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.impl.HttpSolrClient;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.CoreAdminRequest;
import org.apache.solr.common.SolrDocument;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.cloud.ClusterState;
import org.apache.solr.common.cloud.DocCollection;
import org.apache.solr.common.cloud.Replica;
import org.apache.solr.common.cloud.Slice;
import org.apache.solr.common.util.ExecutorUtil;
import org.apache.solr.common.util.Utils;
import org.apache.solr.core.SolrCore;
import org.apache.solr.embedded.JettySolrRunner;
import org.apache.solr.request.SolrRequestInfo;
import org.apache.solr.update.UpdateLog;
import org.apache.solr.util.TestInjection;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Bounded, test-only diagnostic for SOLR-18787 leader readiness. It restarts an NRT leader with
 * tlog replay genuinely held, then restarts its peer and observes the peer's real guarded
 * PREPRECOVERY request through a Jetty filter installed ahead of SolrServlet.
 *
 * <p>The filter only observes and snapshots state; it does not alter production request handling.
 * The replay hook is a test-only UpdateLog static hook and is always released in a finally block.
 * Every diagnostic conclusion is recorded as a structured DIAGNOSTIC_EVENT log line so a run can be
 * audited without reading raw logs.
 */
public class LeaderReplayReadinessTest extends SolrCloudTestCase {

  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  private static final String COLLECTION = "leader_replay_diag";
  private static final String SHARD = "shard1";
  private static final String CONFIG = "conf";
  private static final String PROBE_HEADER = "X-Diagnostic-Probe";
  private static final int BASELINE_DOCS = 2;
  private static final int UNCOMMITTED_DOCS = 4;
  private static final long DIAGNOSTIC_TIMEOUT_MS = 60_000;
  private static final long REQUEST_TIMEOUT_MS = 45_000;

  static final AtomicReference<PrepRecoveryObserver> OBSERVER = new AtomicReference<>();

  @ParametersFactory
  public static Iterable<Object[]> parameters() {
    return List.of(new Object[] {false}, new Object[] {true});
  }

  private final boolean perReplicaState;
  private Runnable previousReplayHook;
  private Runnable previousReplayFinishHook;
  private boolean previousSkipCommitOnClose;
  private String previousLeaderVoteWait;
  private String previousLeaderConflictResolveWait;
  private String previousPrepRecoveryAdditionalTimeout;
  private String previousDirectoryFactory;
  private String previousUlogNumRecords;
  private String previousPrsEnabled;
  private JettySolrRunner leaderJetty;
  private JettySolrRunner followerJetty;
  private Replica leaderReplica;
  private Replica followerReplica;
  private ReplayMonitor replayMonitor;
  private PrepRecoveryObserver observer;
  private ExecutorService startupExecutor;
  private Future<?> leaderStart;
  private Future<?> followerStart;

  public LeaderReplayReadinessTest(@Name("perReplicaState") boolean perReplicaState) {
    this.perReplicaState = perReplicaState;
  }

  @Before
  public void setupCluster() throws Exception {
    previousReplayHook = UpdateLog.testing_logReplayHook;
    previousReplayFinishHook = UpdateLog.testing_logReplayFinishHook;
    previousSkipCommitOnClose = TestInjection.skipIndexWriterCommitOnClose;
    previousLeaderVoteWait = System.getProperty("leaderVoteWait");
    previousLeaderConflictResolveWait = System.getProperty("leaderConflictResolveWait");
    previousPrepRecoveryAdditionalTimeout =
        System.getProperty("solr.cloud.prep.recovery.read.timeout.additional.ms");
    previousDirectoryFactory = System.getProperty("solr.directoryFactory");
    previousUlogNumRecords = System.getProperty("solr.ulog.numRecordsToKeep");
    previousPrsEnabled = System.getProperty("solr.cloud.prs.enabled");

    System.setProperty("solr.directoryFactory", "solr.StandardDirectoryFactory");
    System.setProperty("solr.ulog.numRecordsToKeep", "1000");
    System.setProperty("leaderVoteWait", "3000");
    System.setProperty("leaderConflictResolveWait", "5000");
    System.setProperty("solr.cloud.prep.recovery.read.timeout.additional.ms", "1000");
    System.setProperty("solr.cloud.prs.enabled", Boolean.toString(perReplicaState));

    configureCluster(2)
        .withJettyConfig(b -> b.withFilter(PrepRecoveryObserverFilter.class, "/*"))
        .withSolrXml(TEST_PATH().resolve("solr.xml"))
        .addConfig(CONFIG, configset("cloud-minimal"))
        .configure();

    logEvent(
        "DIAGNOSTIC_CONFIG",
        mapOf(
            "mode",
            perReplicaState ? "PRS" : "CONVENTIONAL",
            "collection",
            COLLECTION,
            "leaderVoteWaitMs",
            3000,
            "leaderConflictResolveWaitMs",
            5000,
            "prepRecoveryAdditionalTimeoutMs",
            1000,
            "prsEnabledProperty",
            System.getProperty("solr.cloud.prs.enabled")));
  }

  @After
  public void tearDownCluster() throws Exception {
    if (replayMonitor != null) {
      replayMonitor.release();
    }
    OBSERVER.set(null);
    observer = null;
    if (startupExecutor != null) {
      startupExecutor.shutdownNow();
      if (!startupExecutor.awaitTermination(10, TimeUnit.SECONDS)) {
        log.warn("Diagnostic startup executor did not terminate within 10s");
      }
      startupExecutor = null;
    }
    shutdownCluster();

    UpdateLog.testing_logReplayHook = previousReplayHook;
    UpdateLog.testing_logReplayFinishHook = previousReplayFinishHook;
    TestInjection.skipIndexWriterCommitOnClose = previousSkipCommitOnClose;
    restoreProperty("leaderVoteWait", previousLeaderVoteWait);
    restoreProperty("leaderConflictResolveWait", previousLeaderConflictResolveWait);
    restoreProperty(
        "solr.cloud.prep.recovery.read.timeout.additional.ms",
        previousPrepRecoveryAdditionalTimeout);
    restoreProperty("solr.directoryFactory", previousDirectoryFactory);
    restoreProperty("solr.ulog.numRecordsToKeep", previousUlogNumRecords);
    restoreProperty("solr.cloud.prs.enabled", previousPrsEnabled);
  }

  @Test
  public void testGuardedPreRecoveryWhileLeaderReplayHeld() throws Exception {
    runDiagnostic(true);
  }

  @Test
  public void testHealthyControlAfterLeaderReplayFinished() throws Exception {
    runDiagnostic(false);
  }

  private void runDiagnostic(boolean holdReplay) throws Exception {
    String mode = perReplicaState ? "PRS" : "CONVENTIONAL";
    logEvent(
        "DIAGNOSTIC_START",
        mapOf("mode", mode, "scenario", holdReplay ? "REPLAY_HELD" : "HEALTHY_CONTROL"));

    System.setProperty("solr.cloud.prs.enabled", Boolean.toString(perReplicaState));
    CollectionAdminRequest.createCollection(COLLECTION, CONFIG, 1, 2, 0, 0)
        .setPerReplicaState(perReplicaState)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(COLLECTION, 1, 2);
    DocCollection createdCollection = getCollectionState(COLLECTION);
    assertEquals(
        "collection PRS mode did not match requested scenario",
        perReplicaState,
        createdCollection.isPerReplicaState());
    logEvent(
        "DIAGNOSTIC_COLLECTION_MODE",
        mapOf(
            "mode", mode,
            "requestedPerReplicaState", perReplicaState,
            "actualPerReplicaState", createdCollection.isPerReplicaState()));

    Slice slice = createdCollection.getSlice(SHARD);
    leaderReplica = slice.getLeader();
    assertNotNull("collection should have an elected leader", leaderReplica);
    followerReplica =
        slice.getReplicas().stream()
            .filter(r -> !r.getName().equals(leaderReplica.getName()))
            .findFirst()
            .orElseThrow();
    leaderJetty = cluster.getReplicaJetty(leaderReplica);
    followerJetty = cluster.getReplicaJetty(followerReplica);

    Map<String, String> baselineVersions = addCommittedBaseline();
    Map<String, String> uncommittedVersions = addUncommittedUpdates();
    logEvent(
        "DIAGNOSTIC_DOCS_PRE_STOP",
        mapOf(
            "mode", mode,
            "leaderCore", leaderReplica.getCoreName(),
            "leaderNode", leaderReplica.getNodeName(),
            "leaderCoreNodeName", leaderReplica.getName(),
            "followerCore", followerReplica.getCoreName(),
            "followerNode", followerReplica.getNodeName(),
            "followerCoreNodeName", followerReplica.getName(),
            "baselineVersions", baselineVersions,
            "uncommittedVersions", uncommittedVersions));

    TestInjection.skipIndexWriterCommitOnClose = true;
    stopNode(followerJetty, followerReplica.getNodeName());
    waitForNodeNotLive(followerReplica.getNodeName(), 30_000);
    stopNode(leaderJetty, leaderReplica.getNodeName());
    waitForNodeNotLive(leaderReplica.getNodeName(), 30_000);
    logEvent(
        "DIAGNOSTIC_AFTER_STOPS",
        mapOf(
            "mode",
            mode,
            "leaderLive",
            isNodeLive(leaderReplica.getNodeName()),
            "followerLive",
            isNodeLive(followerReplica.getNodeName()),
            "skipIndexWriterCommitOnClose",
            TestInjection.skipIndexWriterCommitOnClose));

    replayMonitor =
        new ReplayMonitor(leaderReplica.getCoreName(), holdReplay, holdReplay ? 180 : 120);
    observer = new PrepRecoveryObserver(mode, cluster, leaderJetty, leaderReplica, followerReplica);
    assertTrue("observer already armed", OBSERVER.compareAndSet(null, observer));
    installReplayHooks(replayMonitor);

    PrepRecoveryEvent realEvent = null;
    boolean realHandlerSuccess = false;
    boolean realGateHeldAtArrival = false;
    boolean realGateHeldAtCompletion = false;
    boolean realReplayFinishedBeforeRequest = false;
    startupExecutor =
        ExecutorUtil.newMDCAwareFixedThreadPool(
            2,
            r -> {
              Thread t = new Thread(r, "leader-replay-diagnostic-startup");
              t.setDaemon(true);
              return t;
            });

    try {
      leaderStart =
          startupExecutor.submit(
              () -> {
                leaderJetty.start();
                return null;
              });
      assertTrue(
          "leader replay hook did not engage within "
              + DIAGNOSTIC_TIMEOUT_MS
              + "ms; leaderStartDone="
              + leaderStart.isDone(),
          replayMonitor.awaitEntered(DIAGNOSTIC_TIMEOUT_MS));
      if (holdReplay) {
        assertTrue(
            "leader replay hook entered but is not holding replay", replayMonitor.isHolding());
      }

      Map<String, Object> stateAtGate = observer.snapshot("after-leader-replay-entry");
      logEvent(
          "DIAGNOSTIC_STATE_AT_REPLAY_HOOK",
          mapOf(
              "mode",
              mode,
              "scenario",
              holdReplay ? "REPLAY_HELD" : "HEALTHY_CONTROL",
              "snapshot",
              stateAtGate));

      if (holdReplay) {
        Map<String, Object> gateSnapshot = observer.snapshot("probe-precondition");
        assertTrue(
            "diagnostic precondition not reached: leader replay is not held after hook entry",
            replayMonitor.isHolding());
        assertTrue(
            "diagnostic precondition not reached: leader core is not elected leader in cluster"
                + " state at gate",
            leaderReplica.getCoreName().equals(leaderOfShardName()));
        logEvent(
            "DIAGNOSTIC_GATE_HELD",
            mapOf(
                "mode", mode,
                "leaderCore", leaderReplica.getCoreName(),
                "leaderIsClusterLeader", leaderReplica.getCoreName().equals(leaderOfShardName()),
                "clusterStateSliceState", String.valueOf(sliceState()),
                "gateHolding", replayMonitor.isHolding(),
                "snapshot", gateSnapshot));

        PrepRecoveryEvent probeEvent = runNonSuccessProbe();
        logEvent(
            "DIAGNOSTIC_NEGATIVE_CONTROL",
            mapOf(
                "mode", mode,
                "probeEvent", probeEvent.toMap(),
                "probeSuccess", probeEvent.isSuccess(),
                "gateStillHolding", replayMonitor.isHolding(),
                "replayTiming", replayTiming(probeEvent),
                "snapshot", probeEvent.snapshot));
        assertFalse(
            "negative control unexpectedly returned success while leader replay was held",
            probeEvent.isSuccess());

        followerStart =
            startupExecutor.submit(
                () -> {
                  followerJetty.start();
                  return null;
                });
        realEvent = observer.awaitRealCompletion(REQUEST_TIMEOUT_MS);
        realHandlerSuccess = realEvent.isSuccess();
        realGateHeldAtArrival =
            replayMonitor.enteredNanos() > 0
                && replayMonitor.finishedNanos() == 0
                && realEvent.arrivalNanos >= replayMonitor.enteredNanos();
        realGateHeldAtCompletion = replayMonitor.isHolding() && replayMonitor.finishedNanos() == 0;
        realReplayFinishedBeforeRequest =
            replayMonitor.finishedNanos() > 0
                && realEvent.arrivalNanos >= replayMonitor.finishedNanos();
        assertHeldReplayRequest(realEvent);
        assertTrue("replay must be held when the request arrives", realGateHeldAtArrival);
        assertTrue("replay must be held when the request completes", realGateHeldAtCompletion);
        Map<String, Object> afterReal = observer.snapshot("after-real-request");
        logEvent(
            "DIAGNOSTIC_REAL_PREPRECOVERY",
            mapOf(
                "mode", mode,
                "handlerEvent", realEvent.toMap(),
                "handlerSuccess", realEvent.isSuccess(),
                "clientReceiptObserved", false,
                "clientReceiptNote",
                    "Jetty filter observes handler completion/server response only; real follower"
                        + " client receipt is not independently observed",
                "gateHoldingAtCompletion", replayMonitor.isHolding(),
                "replayFinishedAtCompletion", replayMonitor.isFinished(),
                "replayTiming", replayTiming(realEvent),
                "snapshot", afterReal));
      } else {
        assertTrue(
            "healthy control replay did not finish within " + DIAGNOSTIC_TIMEOUT_MS + "ms",
            replayMonitor.awaitFinished(DIAGNOSTIC_TIMEOUT_MS));
        awaitLeaderStartupLeaderVisible(mode);
        logEvent(
            "DIAGNOSTIC_HEALTHY_REPLAY_FINISHED",
            mapOf(
                "mode", mode,
                "replayEntered", replayMonitor.wasEntered(),
                "replayFinished", replayMonitor.isFinished(),
                "snapshot", observer.snapshot("healthy-after-replay-finished")));

        followerStart =
            startupExecutor.submit(
                () -> {
                  followerJetty.start();
                  return null;
                });
        realEvent = observer.awaitRealCompletion(REQUEST_TIMEOUT_MS);
        realHandlerSuccess = realEvent.isSuccess();
        realGateHeldAtArrival =
            replayMonitor.enteredNanos() > 0
                && replayMonitor.finishedNanos() == 0
                && realEvent.arrivalNanos >= replayMonitor.enteredNanos();
        realGateHeldAtCompletion = replayMonitor.isHolding() && replayMonitor.finishedNanos() == 0;
        realReplayFinishedBeforeRequest =
            replayMonitor.finishedNanos() > 0
                && realEvent.arrivalNanos >= replayMonitor.finishedNanos();
        assertTrue("healthy leader must accept the guarded request", realHandlerSuccess);
        assertTrue("healthy control must arrive after replay", realReplayFinishedBeforeRequest);
        Map<String, Object> afterReal = observer.snapshot("healthy-after-real-request");
        logEvent(
            "DIAGNOSTIC_REAL_PREPRECOVERY",
            mapOf(
                "mode", mode,
                "handlerEvent", realEvent.toMap(),
                "handlerSuccess", realEvent.isSuccess(),
                "clientReceiptObserved", false,
                "clientReceiptNote",
                    "Jetty filter observes handler completion/server response only; real follower"
                        + " client receipt is not independently observed",
                "gateHoldingAtCompletion", replayMonitor.isHolding(),
                "replayFinishedAtCompletion", replayMonitor.isFinished(),
                "replayTiming", replayTiming(realEvent),
                "snapshot", afterReal));
      }
    } finally {
      replayMonitor.release();
    }

    awaitStartup(leaderStart, "leader", DIAGNOSTIC_TIMEOUT_MS);
    awaitStartup(followerStart, "follower", DIAGNOSTIC_TIMEOUT_MS);
    waitForRecoveryActive(mode);
    if (holdReplay) {
      // Let both cores finish starting before asserting, so failure also cleans up their resources.
      assertFalse("guarded request succeeded while leader replay was held", realHandlerSuccess);
      assertEquals("unready leader must time out", 500, realEvent.status);
      assertTrue(realEvent.body, realEvent.body.contains("Timeout waiting for collection state"));
    }
    logEvent(
        "DIAGNOSTIC_RECOVERY_ACTIVE",
        mapOf(
            "mode", mode,
            "replayEntered", replayMonitor.wasEntered(),
            "replayFinished", replayMonitor.isFinished(),
            "snapshot", observer.snapshot("recovery-active")));

    cluster.getSolrClient().commit(COLLECTION);
    Map<String, String> leaderAfter = readAllVersions(leaderReplica);
    Map<String, String> followerAfter = readAllVersions(followerReplica);
    assertTrue(
        "leader must contain the expected documents",
        leaderAfter.keySet().containsAll(expectedIds()));
    assertTrue(
        "follower must contain the expected documents",
        followerAfter.keySet().containsAll(expectedIds()));
    assertEquals("replicas must agree after recovery", leaderAfter, followerAfter);
    logEvent(
        "DIAGNOSTIC_POST_RECOVERY_DOCS",
        mapOf(
            "mode", mode,
            "leaderVersions", leaderAfter,
            "followerVersions", followerAfter,
            "versionsEqual", leaderAfter.equals(followerAfter),
            "expectedIds", expectedIds(),
            "leaderHasAllExpected", leaderAfter.keySet().containsAll(expectedIds()),
            "followerHasAllExpected", followerAfter.keySet().containsAll(expectedIds())));

    PrepRecoveryEvent observedReal = realEvent;
    boolean realArrived = observedReal != null;
    boolean reproducedAtHandler =
        holdReplay
            && realArrived
            && realHandlerSuccess
            && realGateHeldAtArrival
            && realGateHeldAtCompletion;
    logEvent(
        "DIAGNOSTIC_DECISION",
        mapOf(
            "mode",
            mode,
            "scenario",
            holdReplay ? "REPLAY_HELD" : "HEALTHY_CONTROL",
            "realHandlerSuccess",
            realArrived && realHandlerSuccess,
            "realHandlerStatus",
            realArrived ? observedReal.status : null,
            "handlerCompletionObserved",
            realArrived,
            "clientReceiptObserved",
            false,
            "decisionNote",
            "Server-side handler completion is observed; the follower client receipt is not"
                + " directly observed because RecoveryStrategy runs the request in a FutureTask"
                + " without get()",
            "replayHeldAtRealArrival",
            realGateHeldAtArrival,
            "replayHeldAtRealCompletion",
            realGateHeldAtCompletion,
            "replayFinishedBeforeHealthyRequest",
            realReplayFinishedBeforeRequest,
            "reproducedReadinessBehaviorAtHandlerLayer",
            reproducedAtHandler,
            "healthyControlSucceeded",
            !holdReplay && realArrived && realHandlerSuccess && realReplayFinishedBeforeRequest,
            "docVersionsEqualAfterRecovery",
            leaderAfter.equals(followerAfter),
            "allExpectedDocsPresent",
            leaderAfter.keySet().containsAll(expectedIds())
                && followerAfter.keySet().containsAll(expectedIds())));
    logEvent(
        "DIAGNOSTIC_SUMMARY",
        mapOf(
            "mode", mode,
            "scenario", holdReplay ? "REPLAY_HELD" : "HEALTHY_CONTROL",
            "eventsObserved", observer.eventCount(),
            "realArrivals", observer.realArrivalCount(),
            "realCompletions", observer.realCompletionCount(),
            "probeCompletions", observer.probeCompletionCount(),
            "versionsEqual", leaderAfter.equals(followerAfter)));
  }

  @SuppressWarnings("unchecked")
  private void assertHeldReplayRequest(PrepRecoveryEvent event) {
    assertEquals("true", event.params.get("onlyIfLeader"));
    assertEquals("true", event.params.get("onlyIfLeaderActive"));
    assertEquals("true", event.params.get("checkLive"));
    assertEquals("recovering", event.params.get("state"));
    assertEquals(followerReplica.getName(), event.params.get("coreNodeName"));
    Map<String, Object> local = (Map<String, Object>) event.snapshot.get("leaderLocal");
    assertEquals(Boolean.TRUE, local.get("isLeader"));
    assertEquals(Boolean.FALSE, local.get("hasRegistered"));
    assertEquals(String.valueOf(Replica.State.ACTIVE), local.get("lastPublished"));
    Map<String, Object> clusterState = (Map<String, Object>) event.snapshot.get("clusterState");
    Map<String, Object> leader = (Map<String, Object>) clusterState.get("leader");
    assertNotNull("leader must be visible", leader);
    assertEquals(leaderReplica.getName(), leader.get("name"));
    assertEquals(String.valueOf(Replica.State.DOWN), leader.get("state"));
    List<Map<String, Object>> replicas = (List<Map<String, Object>>) clusterState.get("replicas");
    assertNotNull("replicas must be visible", replicas);
    Map<String, Object> follower =
        replicas.stream()
            .filter(replica -> followerReplica.getName().equals(replica.get("name")))
            .findFirst()
            .orElseThrow();
    assertEquals(String.valueOf(Replica.State.RECOVERING), follower.get("state"));
  }

  private Map<String, String> addCommittedBaseline() throws Exception {
    List<SolrInputDocument> docs = new ArrayList<>();
    for (int i = 0; i < BASELINE_DOCS; i++) {
      SolrInputDocument doc = new SolrInputDocument();
      doc.addField("id", "committed-" + i);
      doc.addField("fieldName_s", "committed-value-" + i);
      docs.add(doc);
    }
    cluster.getSolrClient().add(COLLECTION, docs);
    cluster.getSolrClient().commit(COLLECTION);

    Map<String, String> versions = new LinkedHashMap<>();
    for (int i = 0; i < BASELINE_DOCS; i++) {
      String id = "committed-" + i;
      String leaderVersion = awaitDocVersion(leaderReplica, id);
      String followerVersion = awaitDocVersion(followerReplica, id);
      versions.put(id, "leader=" + leaderVersion + ",follower=" + followerVersion);
    }
    return versions;
  }

  private Map<String, String> addUncommittedUpdates() throws Exception {
    List<SolrInputDocument> docs = new ArrayList<>();
    for (int i = 0; i < UNCOMMITTED_DOCS; i++) {
      SolrInputDocument doc = new SolrInputDocument();
      doc.addField("id", "uncommitted-" + i);
      doc.addField("fieldName_s", "uncommitted-value-" + i);
      docs.add(doc);
    }
    cluster.getSolrClient().add(COLLECTION, docs);

    Map<String, String> versions = new LinkedHashMap<>();
    for (int i = 0; i < UNCOMMITTED_DOCS; i++) {
      String id = "uncommitted-" + i;
      String leaderVersion = awaitDocVersion(leaderReplica, id);
      String followerVersion = awaitDocVersion(followerReplica, id);
      versions.put(id, "leader=" + leaderVersion + ",follower=" + followerVersion);
    }
    return versions;
  }

  private String awaitDocVersion(Replica replica, String id) throws Exception {
    long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(30_000);
    Throwable last = null;
    while (System.nanoTime() < deadline) {
      try {
        SolrDocument doc =
            cluster.getSolrClient(replica).getById(id, params("fl", "id,_version_,fieldName_s"));
        if (doc != null && doc.getFieldValue("id") != null) {
          Object version = doc.getFieldValue("_version_");
          return String.valueOf(version);
        }
      } catch (Exception e) {
        last = e;
      }
      Thread.sleep(100);
    }
    throw new AssertionError("replica " + replica.getName() + " did not return doc " + id, last);
  }

  private Map<String, String> readAllVersions(Replica replica) throws Exception {
    Map<String, String> result = new LinkedHashMap<>();
    for (String id : expectedIds()) {
      try (SolrClient client = directReplicaClient(replica)) {
        SolrDocument doc = client.getById(id, params("fl", "id,_version_,fieldName_s"));
        if (doc != null && doc.getFieldValue("id") != null) {
          result.put(id, doc.getFieldValue("_version_") + "|" + doc.getFieldValue("fieldName_s"));
        }
      }
    }
    return result;
  }

  private SolrClient directReplicaClient(Replica replica) {
    JettySolrRunner jetty =
        replica.getCoreName().equals(leaderReplica.getCoreName()) ? leaderJetty : followerJetty;
    return HttpSolrClient.builder(jetty.getBaseUrl().toString())
        .withDefaultCollection(replica.getCoreName())
        .build();
  }

  private List<String> expectedIds() {
    List<String> ids = new ArrayList<>();
    for (int i = 0; i < BASELINE_DOCS; i++) {
      ids.add("committed-" + i);
    }
    for (int i = 0; i < UNCOMMITTED_DOCS; i++) {
      ids.add("uncommitted-" + i);
    }
    return ids;
  }

  private void stopNode(JettySolrRunner jetty, String nodeName) throws Exception {
    if (log.isInfoEnabled()) {
      log.info("Stopping node {} at {}", nodeName, jetty.getBaseUrl());
    }
    jetty.stop();
    cluster.waitForJettyToStop(jetty);
  }

  private boolean isNodeLive(String nodeName) {
    try {
      cluster.getZkStateReader().forceUpdateCollection(COLLECTION);
    } catch (Exception e) {
      log.warn("forceUpdateCollection failed while checking live node {}", nodeName, e);
    }
    return cluster.getZkStateReader().getClusterState().getLiveNodes().contains(nodeName);
  }

  private void waitForNodeNotLive(String nodeName, long timeoutMs) throws Exception {
    long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
    while (System.nanoTime() < deadline) {
      if (!isNodeLive(nodeName)) {
        return;
      }
      Thread.sleep(100);
    }
    fail("node " + nodeName + " remained live after " + timeoutMs + "ms");
  }

  private String leaderOfShardName() {
    try {
      cluster.getZkStateReader().forceUpdateCollection(COLLECTION);
    } catch (Exception e) {
      log.warn("forceUpdateCollection failed while reading leader", e);
    }
    Slice slice = getCollectionState(COLLECTION).getSlice(SHARD);
    Replica leader = slice == null ? null : slice.getLeader();
    return leader == null ? null : leader.getCoreName();
  }

  private Slice.State sliceState() {
    Slice slice = getCollectionState(COLLECTION).getSlice(SHARD);
    return slice == null ? null : slice.getState();
  }

  private void awaitLeaderStartupLeaderVisible(String mode) throws Exception {
    long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(DIAGNOSTIC_TIMEOUT_MS);
    while (System.nanoTime() < deadline) {
      if (leaderStart.isDone()
          && leaderOfShardName() != null
          && leaderReplica.getCoreName().equals(leaderOfShardName())
          && isNodeLive(leaderReplica.getNodeName())) {
        return;
      }
      Thread.sleep(100);
    }
    throw new AssertionError(
        "healthy control leader did not become visible after replay finished, mode=" + mode);
  }

  private void waitForRecoveryActive(String mode) throws Exception {
    long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(DIAGNOSTIC_TIMEOUT_MS);
    while (System.nanoTime() < deadline) {
      try {
        cluster.getZkStateReader().forceUpdateCollection(COLLECTION);
        DocCollection docs =
            cluster.getZkStateReader().getClusterState().getCollectionOrNull(COLLECTION);
        if (docs != null) {
          Slice slice = docs.getSlice(SHARD);
          if (slice != null && slice.getState() == Slice.State.ACTIVE) {
            Replica leader = slice.getLeader();
            Replica follower =
                slice.getReplicas().stream()
                    .filter(r -> !r.getName().equals(leader == null ? "" : leader.getName()))
                    .findFirst()
                    .orElse(null);
            if (leader != null
                && follower != null
                && leader.getState() == Replica.State.ACTIVE
                && follower.getState() == Replica.State.ACTIVE
                && isNodeLive(leader.getNodeName())
                && isNodeLive(follower.getNodeName())) {
              return;
            }
          }
        }
      } catch (Exception e) {
        log.debug("waitForRecoveryActive retry", e);
      }
      Thread.sleep(200);
    }
    throw new AssertionError(
        "recovery did not reach ACTIVE for both replicas, mode="
            + mode
            + ", snapshot="
            + Utils.toJSONString(observer.snapshot("recovery-active-timeout")));
  }

  private void awaitStartup(Future<?> startup, String label, long timeoutMs) throws Exception {
    if (startup == null) {
      return;
    }
    try {
      startup.get(timeoutMs, TimeUnit.MILLISECONDS);
    } catch (ExecutionException e) {
      throw new AssertionError(label + " startup failed: " + e.getCause(), e.getCause());
    } catch (TimeoutException e) {
      startup.cancel(true);
      throw new AssertionError(label + " startup did not complete within " + timeoutMs + "ms", e);
    }
  }

  private void installReplayHooks(ReplayMonitor monitor) {
    final Runnable priorHook = previousReplayHook;
    final Runnable priorFinishHook = previousReplayFinishHook;
    UpdateLog.testing_logReplayHook =
        () -> {
          if (priorHook != null) {
            priorHook.run();
          }
          monitor.onReplayHook(currentReplayCoreName());
        };
    UpdateLog.testing_logReplayFinishHook =
        () -> {
          if (priorFinishHook != null) {
            priorFinishHook.run();
          }
          monitor.onReplayFinished(currentReplayCoreName());
        };
  }

  private static String currentReplayCoreName() {
    SolrRequestInfo info = SolrRequestInfo.getRequestInfo();
    if (info == null || info.getReq() == null || info.getReq().getCore() == null) {
      return null;
    }
    return info.getReq().getCore().getName();
  }

  private PrepRecoveryEvent runNonSuccessProbe() throws Exception {
    HttpSolrClient probeClient =
        HttpSolrClient.builder(leaderJetty.getBaseUrl().toString()).build();
    CoreAdminRequest.WaitForState probe = new CoreAdminRequest.WaitForState();
    probe.setCoreName(leaderReplica.getCoreName());
    probe.setNodeName(followerReplica.getNodeName());
    probe.setCoreNodeName(followerReplica.getName());
    probe.setState(Replica.State.RECOVERING);
    probe.setCheckLive(true);
    probe.setOnlyIfLeader(true);
    probe.setOnlyIfLeaderActive(true);
    probe.addHeader(PROBE_HEADER, "non-success-control");
    String clientFailure = null;
    try {
      probe.process(probeClient);
    } catch (Exception e) {
      clientFailure = e.getClass().getName() + ": " + e.getMessage();
    } finally {
      probeClient.close();
    }
    PrepRecoveryEvent event = observer.awaitProbeCompletion(REQUEST_TIMEOUT_MS);
    event.clientFailure = clientFailure;
    return event;
  }

  static boolean isObservedCoreAdminRequest(HttpServletRequest request) {
    String uri = request.getRequestURI();
    return uri != null && uri.endsWith("/admin/cores");
  }

  static Map<String, String> parseRequestParams(String query, String body) {
    Map<String, String> params = new LinkedHashMap<>();
    parseFormInto(params, query);
    parseFormInto(params, body);
    return Collections.unmodifiableMap(params);
  }

  private static void parseFormInto(Map<String, String> params, String form) {
    if (form == null || form.isEmpty()) {
      return;
    }
    for (String pair : form.split("&")) {
      if (pair.isEmpty()) {
        continue;
      }
      int eq = pair.indexOf('=');
      String key = eq < 0 ? pair : pair.substring(0, eq);
      String value = eq < 0 ? "" : pair.substring(eq + 1);
      try {
        key = URLDecoder.decode(key, StandardCharsets.UTF_8);
        value = URLDecoder.decode(value, StandardCharsets.UTF_8);
      } catch (IllegalArgumentException e) {
        // leave raw value
      }
      params.merge(key, value, (a, b) -> a + "," + b);
    }
  }

  static String sanitizeText(String value) {
    if (value == null) {
      return null;
    }
    String sanitized = value.replace("\r", "\\r").replace("\n", "\\n").replace("\t", "\\t");
    if (sanitized.length() > 4000) {
      sanitized = sanitized.substring(0, 4000) + "...[truncated]";
    }
    return sanitized;
  }

  public static class PrepRecoveryObserverFilter implements Filter {
    @Override
    public void doFilter(ServletRequest request, ServletResponse response, FilterChain chain)
        throws IOException, ServletException {
      PrepRecoveryObserver observer = OBSERVER.get();
      if (observer == null
          || !(request instanceof HttpServletRequest httpRequest)
          || !isObservedCoreAdminRequest(httpRequest)) {
        chain.doFilter(request, response);
        return;
      }
      String probeHeader = httpRequest.getHeader(PROBE_HEADER);
      CapturingResponse capturing = new CapturingResponse((HttpServletResponse) response);
      TeeRequest tee = new TeeRequest(httpRequest);
      Throwable failure = null;
      try {
        observer.arriving(httpRequest, probeHeader);
        chain.doFilter(tee, capturing);
      } catch (IOException | ServletException | RuntimeException | Error e) {
        failure = e;
        throw e;
      } finally {
        observer.completed(httpRequest, probeHeader, capturing, tee.capturedBody(), failure);
      }
    }
  }

  private static final class TeeRequest extends HttpServletRequestWrapper {
    private final ByteArrayOutputStream captured = new ByteArrayOutputStream();
    private ServletInputStream stream;
    private BufferedReader reader;

    TeeRequest(HttpServletRequest request) {
      super(request);
    }

    @Override
    public ServletInputStream getInputStream() throws IOException {
      if (stream == null) {
        if (reader != null) {
          throw new IllegalStateException("getReader() already called");
        }
        final ServletInputStream delegate = super.getInputStream();
        stream =
            new ServletInputStream() {
              @Override
              public boolean isFinished() {
                return delegate.isFinished();
              }

              @Override
              public boolean isReady() {
                return delegate.isReady();
              }

              @Override
              public void setReadListener(ReadListener listener) {
                delegate.setReadListener(listener);
              }

              @Override
              public int read() throws IOException {
                int b = delegate.read();
                if (b >= 0) {
                  captured.write(b);
                }
                return b;
              }

              @Override
              public int read(byte[] b, int off, int len) throws IOException {
                int n = delegate.read(b, off, len);
                if (n > 0) {
                  captured.write(b, off, n);
                }
                return n;
              }

              @Override
              public int available() throws IOException {
                return delegate.available();
              }
            };
      }
      return stream;
    }

    @Override
    public BufferedReader getReader() throws IOException {
      if (reader == null) {
        if (stream != null) {
          throw new IllegalStateException("getInputStream() already called");
        }
        Charset encoding =
            getCharacterEncoding() == null
                ? StandardCharsets.UTF_8
                : Charset.forName(getCharacterEncoding());
        reader = new BufferedReader(new InputStreamReader(getInputStream(), encoding));
      }
      return reader;
    }

    String capturedBody() {
      return captured.toString(StandardCharsets.UTF_8);
    }
  }

  private static final class CapturingResponse extends HttpServletResponseWrapper {
    private final ByteArrayOutputStream captured = new ByteArrayOutputStream();
    private ServletOutputStream stream;
    private PrintWriter writer;
    private int status;

    CapturingResponse(HttpServletResponse response) {
      super(response);
      this.status = response.getStatus();
    }

    @Override
    public ServletOutputStream getOutputStream() throws IOException {
      if (stream == null) {
        if (writer != null) {
          throw new IllegalStateException("getWriter() already called");
        }
        ServletOutputStream delegate = super.getOutputStream();
        stream =
            new ServletOutputStream() {
              @Override
              public boolean isReady() {
                return delegate.isReady();
              }

              @Override
              public void setWriteListener(WriteListener listener) {
                delegate.setWriteListener(listener);
              }

              @Override
              public void write(int b) throws IOException {
                captured.write(b);
                delegate.write(b);
              }

              @Override
              public void write(byte[] b, int off, int len) throws IOException {
                captured.write(b, off, len);
                delegate.write(b, off, len);
              }

              @Override
              public void flush() throws IOException {
                delegate.flush();
              }

              @Override
              public void close() throws IOException {
                delegate.close();
              }
            };
      }
      return stream;
    }

    @Override
    public PrintWriter getWriter() throws IOException {
      if (writer == null) {
        if (stream != null) {
          throw new IllegalStateException("getOutputStream() already called");
        }
        Charset encoding =
            getCharacterEncoding() == null
                ? StandardCharsets.UTF_8
                : Charset.forName(getCharacterEncoding());
        writer = new PrintWriter(new OutputStreamWriter(getOutputStream(), encoding), true);
      }
      return writer;
    }

    @Override
    public void setStatus(int sc) {
      status = sc;
      super.setStatus(sc);
    }

    @Override
    public void sendError(int sc, String msg) throws IOException {
      status = sc;
      super.sendError(sc, msg);
    }

    @Override
    public void sendError(int sc) throws IOException {
      status = sc;
      super.sendError(sc);
    }

    String bodyText() {
      if (writer != null) {
        writer.flush();
      }
      return captured.toString(StandardCharsets.UTF_8);
    }

    int capturedStatus() {
      return status;
    }
  }

  static final class PrepRecoveryEvent {
    final long sequence;
    final boolean probe;
    final long arrivalNanos;
    final long completionNanos;
    final String probeHeader;
    final Map<String, String> params;
    final String requestUri;
    final String remoteAddr;
    final String remoteHost;
    final String method;
    final Map<String, Object> snapshot;
    final int status;
    final String body;
    final String exception;
    volatile String clientFailure;

    PrepRecoveryEvent(
        long sequence,
        boolean probe,
        long arrivalNanos,
        long completionNanos,
        String probeHeader,
        Map<String, String> params,
        String requestUri,
        String remoteAddr,
        String remoteHost,
        String method,
        Map<String, Object> snapshot,
        int status,
        String body,
        String exception) {
      this.sequence = sequence;
      this.probe = probe;
      this.arrivalNanos = arrivalNanos;
      this.completionNanos = completionNanos;
      this.probeHeader = probeHeader;
      this.params = params;
      this.requestUri = requestUri;
      this.remoteAddr = remoteAddr;
      this.remoteHost = remoteHost;
      this.method = method;
      this.snapshot = snapshot;
      this.status = status;
      this.body = body;
      this.exception = exception;
    }

    boolean isSuccess() {
      return exception == null && status >= 200 && status < 300;
    }

    Map<String, Object> toMap() {
      Map<String, Object> m = new LinkedHashMap<>();
      m.put("sequence", sequence);
      m.put("probe", probe);
      m.put("probeHeader", probeHeader);
      m.put("arrivalNanos", arrivalNanos);
      m.put("completionNanos", completionNanos);
      m.put("durationMs", TimeUnit.NANOSECONDS.toMillis(completionNanos - arrivalNanos));
      m.put("params", params);
      m.put("requestUri", requestUri);
      m.put("method", method);
      m.put("remoteAddr", remoteAddr);
      m.put("remoteHost", remoteHost);
      m.put("status", status);
      m.put("body", body);
      m.put("exception", exception);
      m.put("clientFailure", clientFailure);
      m.put("success", isSuccess());
      m.put("snapshot", snapshot);
      return m;
    }
  }

  static final class PrepRecoveryObserver {
    private static final String PENDING_EVENT_ATTRIBUTE = "leaderReplayDiag.pendingEvent";
    private final String mode;
    private final MiniSolrCloudCluster cluster;
    private final JettySolrRunner leaderJetty;
    private final Replica leaderReplica;
    private final Replica followerReplica;
    private final AtomicInteger sequence = new AtomicInteger();
    private final AtomicInteger realArrivals = new AtomicInteger();
    private final AtomicInteger realCompletions = new AtomicInteger();
    private final AtomicInteger probeCompletions = new AtomicInteger();
    private final ConcurrentLinkedQueue<PrepRecoveryEvent> events = new ConcurrentLinkedQueue<>();
    private final CompletableFuture<PrepRecoveryEvent> realCompletion = new CompletableFuture<>();
    private final CompletableFuture<PrepRecoveryEvent> probeCompletion = new CompletableFuture<>();
    private final Map<Integer, PendingEvent> pending = new ConcurrentHashMap<>();

    PrepRecoveryObserver(
        String mode,
        MiniSolrCloudCluster cluster,
        JettySolrRunner leaderJetty,
        Replica leaderReplica,
        Replica followerReplica) {
      this.mode = mode;
      this.cluster = cluster;
      this.leaderJetty = leaderJetty;
      this.leaderReplica = leaderReplica;
      this.followerReplica = followerReplica;
    }

    void arriving(HttpServletRequest request, String probeHeader) {
      int seq = sequence.incrementAndGet();
      long now = System.nanoTime();
      Map<String, String> params = Map.of();
      boolean probe = probeHeader != null && !probeHeader.isEmpty();
      Map<String, Object> snapshot = snapshot(probe ? "probe-arrival" : "real-arrival");
      PendingEvent pendingEvent =
          new PendingEvent(
              seq,
              probe,
              now,
              probeHeader,
              Collections.unmodifiableMap(params),
              request.getRequestURI(),
              request.getRemoteAddr(),
              request.getRemoteHost(),
              request.getMethod(),
              snapshot);
      request.setAttribute(PENDING_EVENT_ATTRIBUTE, pendingEvent);
      pending.put(seq, pendingEvent);
    }

    void completed(
        HttpServletRequest request,
        String probeHeader,
        CapturingResponse response,
        String requestBody,
        Throwable failure) {
      Map<String, String> params = parseRequestParams(request.getQueryString(), requestBody);
      boolean probe = probeHeader != null && !probeHeader.isEmpty();
      if (!probe && !"preprecovery".equalsIgnoreCase(params.get("action"))) {
        return;
      }
      PendingEvent pendingEvent = (PendingEvent) request.getAttribute(PENDING_EVENT_ATTRIBUTE);
      if (pendingEvent == null) {
        int seq = sequence.get();
        pendingEvent =
            new PendingEvent(
                seq,
                probe,
                System.nanoTime(),
                probeHeader,
                params,
                request.getRequestURI(),
                request.getRemoteAddr(),
                request.getRemoteHost(),
                request.getMethod(),
                snapshot("completion-without-arrival"));
      } else {
        pending.remove(pendingEvent.sequence);
        pendingEvent.params = params;
      }
      PrepRecoveryEvent event =
          pendingEvent.toEvent(
              response == null ? -1 : response.capturedStatus(),
              sanitizeText(response == null ? "" : response.bodyText()),
              failure == null ? null : failure.getClass().getName() + ": " + failure.getMessage());
      events.add(event);
      boolean expectedPeer =
          leaderReplica.getCoreName().equals(event.params.get("core"))
              && followerReplica.getNodeName().equals(event.params.get("nodeName"))
              && followerReplica.getName().equals(event.params.get("coreNodeName"));
      logEvent(
          "DIAGNOSTIC_PREPRECOVERY_ARRIVAL",
          mapOf(
              "mode", mode,
              "sequence", event.sequence,
              "probe", event.probe,
              "expectedPeer", expectedPeer,
              "params", event.params,
              "requestUri", event.requestUri,
              "method", event.method,
              "remoteAddr", event.remoteAddr,
              "remoteHost", event.remoteHost,
              "arrivalNanos", event.arrivalNanos,
              "snapshot", event.snapshot));
      logEvent(
          "DIAGNOSTIC_PREPRECOVERY_COMPLETION",
          mapOf(
              "mode",
              mode,
              "sequence",
              event.sequence,
              "probe",
              event.probe,
              "expectedPeer",
              expectedPeer,
              "handlerSuccess",
              event.isSuccess(),
              "status",
              event.status,
              "body",
              event.body,
              "exception",
              event.exception,
              "durationMs",
              TimeUnit.NANOSECONDS.toMillis(event.completionNanos - event.arrivalNanos),
              "snapshot",
              snapshot("completion")));
      if (event.probe) {
        probeCompletions.incrementAndGet();
        probeCompletion.complete(event);
      } else if (expectedPeer) {
        realArrivals.incrementAndGet();
        realCompletions.incrementAndGet();
        realCompletion.complete(event);
      }
    }

    PrepRecoveryEvent awaitRealCompletion(long timeoutMs) throws Exception {
      try {
        return realCompletion.get(timeoutMs, TimeUnit.MILLISECONDS);
      } catch (TimeoutException e) {
        throw new AssertionError(
            "timed out waiting for real follower PREPRECOVERY request after "
                + timeoutMs
                + "ms; realArrivals="
                + realArrivals.get()
                + ", events="
                + Utils.toJSONString(snapshot("real-request-timeout")),
            e);
      }
    }

    PrepRecoveryEvent awaitProbeCompletion(long timeoutMs) throws Exception {
      try {
        return probeCompletion.get(timeoutMs, TimeUnit.MILLISECONDS);
      } catch (TimeoutException e) {
        throw new AssertionError(
            "timed out waiting for probe PREPRECOVERY completion after " + timeoutMs + "ms", e);
      }
    }

    int eventCount() {
      return events.size();
    }

    int realArrivalCount() {
      return realArrivals.get();
    }

    int realCompletionCount() {
      return realCompletions.get();
    }

    int probeCompletionCount() {
      return probeCompletions.get();
    }

    Map<String, Object> snapshot(String label) {
      Map<String, Object> result = new LinkedHashMap<>();
      result.put("label", label);
      result.put("snapshotNanos", System.nanoTime());
      result.put("leaderCore", leaderReplica.getCoreName());
      result.put("leaderNode", leaderReplica.getNodeName());
      result.put("leaderCoreNodeName", leaderReplica.getName());
      result.put("followerCore", followerReplica.getCoreName());
      result.put("followerNode", followerReplica.getNodeName());
      result.put("followerCoreNodeName", followerReplica.getName());

      Map<String, Object> local = new LinkedHashMap<>();
      try {
        if (leaderJetty.getCoreContainer() == null) {
          local.put("coreContainer", "null");
        } else {
          try (SolrCore core =
              leaderJetty.getCoreContainer().getCore(leaderReplica.getCoreName())) {
            if (core == null) {
              local.put("coreLoaded", false);
            } else {
              local.put("coreLoaded", true);
              CloudDescriptor cd = core.getCoreDescriptor().getCloudDescriptor();
              if (cd == null) {
                local.put("cloudDescriptor", "null");
              } else {
                local.put("isLeader", cd.isLeader());
                local.put("lastPublished", String.valueOf(cd.getLastPublished()));
                local.put("hasRegistered", cd.hasRegistered());
              }
            }
          }
        }
      } catch (Throwable t) {
        local.put("error", t.getClass().getName() + ": " + t.getMessage());
      }
      result.put("leaderLocal", local);

      Map<String, Object> clusterState = new LinkedHashMap<>();
      try {
        cluster.getZkStateReader().forceUpdateCollection(COLLECTION);
        ClusterState cs = cluster.getZkStateReader().getClusterState();
        DocCollection dc = cs.getCollectionOrNull(COLLECTION);
        clusterState.put("liveNodes", new ArrayList<>(cs.getLiveNodes()));
        if (dc == null) {
          clusterState.put("collection", "null");
        } else {
          Slice slice = dc.getSlice(SHARD);
          if (slice == null) {
            clusterState.put("slice", "null");
          } else {
            clusterState.put("sliceState", String.valueOf(slice.getState()));
            Replica leader = slice.getLeader();
            clusterState.put(
                "leader",
                leader == null
                    ? "null"
                    : mapOf(
                        "name", leader.getName(),
                        "core", leader.getCoreName(),
                        "coreNodeName", leader.getName(),
                        "nodeName", leader.getNodeName(),
                        "state", String.valueOf(leader.getState())));
            List<Map<String, Object>> replicas = new ArrayList<>();
            for (Replica replica : slice.getReplicas()) {
              replicas.add(
                  mapOf(
                      "name", replica.getName(),
                      "core", replica.getCoreName(),
                      "coreNodeName", replica.getName(),
                      "nodeName", replica.getNodeName(),
                      "state", String.valueOf(replica.getState()),
                      "leader", replica.isLeader()));
            }
            clusterState.put("replicas", replicas);
          }
        }
      } catch (Throwable t) {
        clusterState.put("error", t.getClass().getName() + ": " + t.getMessage());
      }
      result.put("clusterState", clusterState);

      Map<String, Object> terms = new LinkedHashMap<>();
      try {
        ZkController zkController = leaderJetty.getCoreContainer().getZkController();
        if (zkController == null) {
          terms.put("zkController", "null");
        } else {
          ZkShardTerms shardTerms = zkController.getShardTerms(COLLECTION, SHARD);
          if (shardTerms == null) {
            terms.put("shardTerms", "null");
          } else {
            terms.put("leaderTerm", shardTerms.getTerm(leaderReplica.getName()));
            terms.put("followerTerm", shardTerms.getTerm(followerReplica.getName()));
            terms.put("highestTerm", shardTerms.getHighestTerm());
            terms.put("leaderRegistered", shardTerms.registered(leaderReplica.getName()));
            terms.put("followerRegistered", shardTerms.registered(followerReplica.getName()));
          }
        }
      } catch (Throwable t) {
        terms.put("error", t.getClass().getName() + ": " + t.getMessage());
      }
      result.put("shardTerms", terms);
      return result;
    }

    private static final class PendingEvent {
      final int sequence;
      final boolean probe;
      final long arrivalNanos;
      final String probeHeader;
      Map<String, String> params;
      final String requestUri;
      final String remoteAddr;
      final String remoteHost;
      final String method;
      final Map<String, Object> snapshot;

      PendingEvent(
          int sequence,
          boolean probe,
          long arrivalNanos,
          String probeHeader,
          Map<String, String> params,
          String requestUri,
          String remoteAddr,
          String remoteHost,
          String method,
          Map<String, Object> snapshot) {
        this.sequence = sequence;
        this.probe = probe;
        this.arrivalNanos = arrivalNanos;
        this.probeHeader = probeHeader;
        this.params = params;
        this.requestUri = requestUri;
        this.remoteAddr = remoteAddr;
        this.remoteHost = remoteHost;
        this.method = method;
        this.snapshot = snapshot;
      }

      PrepRecoveryEvent toEvent(int status, String body, String exception) {
        return new PrepRecoveryEvent(
            sequence,
            probe,
            arrivalNanos,
            System.nanoTime(),
            probeHeader,
            params,
            requestUri,
            remoteAddr,
            remoteHost,
            method,
            snapshot,
            status,
            body,
            exception);
      }
    }
  }

  static final class ReplayMonitor {
    private final String targetCoreName;
    private final boolean holdOnEntry;
    private final CountDownLatch enteredLatch = new CountDownLatch(1);
    private final CountDownLatch releaseLatch = new CountDownLatch(1);
    private final CountDownLatch finishedLatch = new CountDownLatch(1);
    private final AtomicBoolean entered = new AtomicBoolean();
    private final AtomicBoolean holding = new AtomicBoolean();
    private final AtomicBoolean finished = new AtomicBoolean();
    private final long hookWaitSeconds;
    private volatile long enteredNanos;
    private volatile long releasedNanos;
    private volatile long finishedNanos;
    private final AtomicInteger hookReads = new AtomicInteger();

    ReplayMonitor(String targetCoreName, boolean holdOnEntry, long hookWaitSeconds) {
      this.targetCoreName = targetCoreName;
      this.holdOnEntry = holdOnEntry;
      this.hookWaitSeconds = hookWaitSeconds;
    }

    void onReplayHook(String coreName) {
      if (!targetCoreName.equals(coreName)) {
        return;
      }
      hookReads.incrementAndGet();
      if (entered.compareAndSet(false, true)) {
        enteredNanos = System.nanoTime();
        enteredLatch.countDown();
        if (holdOnEntry) {
          holding.set(true);
          try {
            if (!releaseLatch.await(hookWaitSeconds, TimeUnit.SECONDS)) {
              log.warn("Replay hold timed out after {}s; releasing", hookWaitSeconds);
            }
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          } finally {
            holding.set(false);
          }
        }
      }
    }

    void onReplayFinished(String coreName) {
      if (!targetCoreName.equals(coreName)) {
        return;
      }
      finished.set(true);
      finishedNanos = System.nanoTime();
      finishedLatch.countDown();
    }

    boolean awaitEntered(long timeoutMs) throws InterruptedException {
      return enteredLatch.await(timeoutMs, TimeUnit.MILLISECONDS);
    }

    boolean awaitFinished(long timeoutMs) throws InterruptedException {
      return finishedLatch.await(timeoutMs, TimeUnit.MILLISECONDS);
    }

    boolean wasEntered() {
      return entered.get();
    }

    boolean isHolding() {
      return holding.get();
    }

    boolean isFinished() {
      return finished.get();
    }

    int hookReads() {
      return hookReads.get();
    }

    long enteredNanos() {
      return enteredNanos;
    }

    long releasedNanos() {
      return releasedNanos;
    }

    long finishedNanos() {
      return finishedNanos;
    }

    void release() {
      if (releasedNanos == 0L) {
        releasedNanos = System.nanoTime();
      }
      releaseLatch.countDown();
    }
  }

  private Map<String, Object> replayTiming(PrepRecoveryEvent event) {
    Map<String, Object> timing = new LinkedHashMap<>();
    timing.put("replayEnteredNanos", replayMonitor.enteredNanos());
    timing.put("replayReleaseRequestedNanos", replayMonitor.releasedNanos());
    timing.put("replayFinishedNanos", replayMonitor.finishedNanos());
    timing.put("eventArrivalNanos", event.arrivalNanos);
    timing.put("eventCompletionNanos", event.completionNanos);
    timing.put(
        "arrivalOffsetFromReplayEntryMs",
        TimeUnit.NANOSECONDS.toMillis(event.arrivalNanos - replayMonitor.enteredNanos()));
    timing.put(
        "completionOffsetFromReplayEntryMs",
        TimeUnit.NANOSECONDS.toMillis(event.completionNanos - replayMonitor.enteredNanos()));
    if (replayMonitor.releasedNanos() != 0L) {
      timing.put(
          "arrivalOffsetFromReleaseRequestMs",
          TimeUnit.NANOSECONDS.toMillis(event.arrivalNanos - replayMonitor.releasedNanos()));
      timing.put(
          "completionOffsetFromReleaseRequestMs",
          TimeUnit.NANOSECONDS.toMillis(event.completionNanos - replayMonitor.releasedNanos()));
    }
    if (replayMonitor.finishedNanos() != 0L) {
      timing.put(
          "arrivalOffsetFromReplayFinishMs",
          TimeUnit.NANOSECONDS.toMillis(event.arrivalNanos - replayMonitor.finishedNanos()));
      timing.put(
          "completionOffsetFromReplayFinishMs",
          TimeUnit.NANOSECONDS.toMillis(event.completionNanos - replayMonitor.finishedNanos()));
    }
    timing.put("hookReads", replayMonitor.hookReads());
    return timing;
  }

  private static void logEvent(String type, Map<String, Object> fields) {
    Map<String, Object> event = new LinkedHashMap<>();
    event.put("event", type);
    event.put("timeNanos", System.nanoTime());
    event.put("thread", Thread.currentThread().getName());
    event.putAll(fields);
    if (log.isInfoEnabled()) {
      log.info("DIAGNOSTIC_EVENT {}", Utils.toJSONString(event));
    }
  }

  private static Map<String, Object> mapOf(Object... keyValues) {
    Map<String, Object> map = new LinkedHashMap<>();
    for (int i = 0; i < keyValues.length; i += 2) {
      map.put(String.valueOf(keyValues[i]), keyValues[i + 1]);
    }
    return map;
  }

  private static void restoreProperty(String key, String value) {
    if (value == null) {
      System.clearProperty(key);
    } else {
      System.setProperty(key, value);
    }
  }
}
