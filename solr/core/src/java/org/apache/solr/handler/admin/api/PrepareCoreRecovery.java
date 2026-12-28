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

import static org.apache.solr.common.params.CoreAdminParams.CORE;
import static org.apache.solr.security.PermissionNameProvider.Name.CORE_EDIT_PERM;

import jakarta.inject.Inject;
import java.lang.invoke.MethodHandles;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.solr.client.api.endpoint.PrepareCoreRecoveryApi;
import org.apache.solr.client.api.model.AsyncJerseyResponse;
import org.apache.solr.client.api.model.PrepareCoreRecoveryRequestBody;
import org.apache.solr.cloud.CloudDescriptor;
import org.apache.solr.cloud.ZkController.NotInClusterStateException;
import org.apache.solr.cloud.ZkShardTerms;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.SolrException.ErrorCode;
import org.apache.solr.common.cloud.CollectionStatePredicate;
import org.apache.solr.common.cloud.PerReplicaStates;
import org.apache.solr.common.cloud.Replica;
import org.apache.solr.common.cloud.Slice;
import org.apache.solr.common.cloud.ZkStateReader;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.core.SolrCore;
import org.apache.solr.handler.admin.CoreAdminHandler;
import org.apache.solr.jersey.PermissionName;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.solr.util.TestInjection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * V2 API for waiting for a replica to reach a requested recovery state.
 *
 * <p>Also handles the v1 PREPRECOVERY action with its original validation and error codes.
 */
public class PrepareCoreRecovery extends CoreAdminAPIBase implements PrepareCoreRecoveryApi {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  @Inject
  public PrepareCoreRecovery(
      SolrQueryRequest solrQueryRequest,
      SolrQueryResponse solrQueryResponse,
      CoreContainer coreContainer,
      CoreAdminHandler.CoreAdminAsyncTracker coreAdminAsyncTracker) {
    super(coreContainer, coreAdminAsyncTracker, solrQueryRequest, solrQueryResponse);
  }

  @Override
  @PermissionName(CORE_EDIT_PERM)
  public AsyncJerseyResponse prepareCoreRecovery(
      String coreName, String asyncId, PrepareCoreRecoveryRequestBody requestBody)
      throws Exception {
    ensureRequiredParameterProvided(CORE, coreName);
    ensureRequiredRequestBodyProvided(requestBody);
    ensureRequiredParameterProvided("coreNodeName", requestBody.coreNodeName);
    ensureRequiredParameterProvided("state", requestBody.state);
    if (requestBody.coreNodeName.isBlank()) {
      throw new SolrException(ErrorCode.BAD_REQUEST, "coreNodeName must not be blank");
    }
    final Replica.State state;
    try {
      state = Replica.State.getState(requestBody.state);
    } catch (IllegalArgumentException e) {
      throw new SolrException(
          ErrorCode.BAD_REQUEST, "Invalid replica state: " + requestBody.state, e);
    }
    requireSolrCloud(coreContainer);
    final var options =
        new Options(
            false,
            null,
            requestBody.coreNodeName,
            state,
            requestBody.checkLive,
            requestBody.onlyIfLeader,
            requestBody.onlyIfLeaderActive);
    final CoreContainer cc = coreContainer;
    final Boolean onlyIfLeader = options.onlyIfLeader();
    if (asyncId != null) {
      // Reject invalid targets before registering a task. Check again when the task starts.
      validateTarget(cc, coreName, onlyIfLeader);
    }
    final var response = instantiateJerseyResponse(AsyncJerseyResponse.class);
    response.requestId = asyncId;
    return runCoreTask(
        response,
        coreName,
        asyncId,
        "preprecovery",
        () -> {
          assert TestInjection.injectPrepRecoveryOpPauseForever();
          final var receiver = validateTarget(cc, coreName, onlyIfLeader);
          prepare(cc, coreName, receiver, options).requireSuccess(coreName);
          return new AsyncJerseyResponse();
        });
  }

  /**
   * Wait parameters. v1 reports errors from inside the watcher with its own codes, and checks
   * liveness against the caller's {@code nodeName}; v2 uses the replica's node from cluster state.
   */
  private record Options(
      boolean v1,
      String nodeName,
      String coreNodeName,
      Replica.State state,
      Boolean checkLive,
      Boolean onlyIfLeader,
      Boolean onlyIfLeaderActive) {}

  /** Handles the v1 action after its outer handler has processed async submission. */
  public static void invokeWithV1Params(CoreContainer coreContainer, SolrQueryRequest req)
      throws Exception {
    assert TestInjection.injectPrepRecoveryOpPauseForever();
    final var params = req.getParams();
    final String coreName = params.get(CORE, "");
    final String nodeName = params.get("nodeName");
    if (nodeName == null || nodeName.isBlank()) {
      throw new SolrException(ErrorCode.BAD_REQUEST, "nodeName must not be blank");
    }
    final var options =
        new Options(
            true,
            nodeName,
            params.get("coreNodeName"),
            Replica.State.getState(params.get("state")),
            params.getBool("checkLive"),
            params.getBool("onlyIfLeader"),
            params.getBool("onlyIfLeaderActive"));
    final CloudDescriptor descriptor;
    try (SolrCore core = coreContainer.getCore(coreName)) {
      requireV1Target(core, coreName, false);
      descriptor = core.getCoreDescriptor().getCloudDescriptor();
    }
    prepare(coreContainer, coreName, descriptor, options).requireSuccess(coreName);
  }

  private static WaitResult requireV1Target(SolrCore core, String coreName, Boolean onlyIfLeader) {
    // Throws from inside the watcher, including on its first call with the cached state.
    final var target = checkTarget(core, onlyIfLeader);
    if (target == WaitResult.MISSING_CORE) {
      throw new SolrException(ErrorCode.BAD_REQUEST, "core not found: " + coreName);
    }
    if (target == WaitResult.NOT_LEADER) {
      throw new SolrException(ErrorCode.BAD_REQUEST, "We are not the leader");
    }
    return target;
  }

  private enum WaitResult {
    SUCCESS,
    MISSING_CORE,
    NOT_LEADER,
    SHUTDOWN;

    void requireSuccess(String coreName) {
      switch (this) {
        case SUCCESS -> {}
        case MISSING_CORE -> throw coreNotFound(coreName);
        case NOT_LEADER -> throw notLeader(coreName);
        case SHUTDOWN -> throw shutdownError();
      }
    }
  }

  private static CloudDescriptor validateTarget(
      CoreContainer container, String coreName, Boolean onlyIfLeader) {
    try (SolrCore core = container.getCore(coreName)) {
      checkTarget(core, onlyIfLeader).requireSuccess(coreName);
      return core.getCoreDescriptor().getCloudDescriptor();
    }
  }

  private static WaitResult checkTarget(SolrCore core, Boolean onlyIfLeader) {
    if (core == null) return WaitResult.MISSING_CORE;
    if (Boolean.TRUE.equals(onlyIfLeader)
        && !core.getCoreDescriptor().getCloudDescriptor().isLeader()) {
      return WaitResult.NOT_LEADER;
    }
    return WaitResult.SUCCESS;
  }

  private static SolrException shutdownError() {
    return new SolrException(ErrorCode.SERVICE_UNAVAILABLE, "Solr is shutting down");
  }

  private static Replica.State replicaState(
      Replica replica, boolean perReplicaState, PerReplicaStates states) {
    if (!perReplicaState) return replica.getState();
    final var state = states == null ? null : states.get(replica.getName());
    return state == null ? Replica.State.DOWN : state.state;
  }

  private static void waitForStateOrShutdown(
      CoreContainer container,
      ZkStateReader reader,
      String collection,
      long timeoutMs,
      CollectionStatePredicate predicate)
      throws InterruptedException, TimeoutException {
    // The reader has no container-shutdown signal; periodically recheck while keeping one deadline.
    final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
    while (true) {
      if (container.isShutDown()) throw shutdownError();
      final long remaining = deadline - System.nanoTime();
      final long waitMs =
          remaining <= 0
              ? 0
              : Math.max(1, Math.min(1000, TimeUnit.NANOSECONDS.toMillis(remaining)));
      try {
        reader.waitForState(collection, waitMs, TimeUnit.MILLISECONDS, predicate);
        return;
      } catch (TimeoutException e) {
        if (container.isShutDown()) throw shutdownError();
        if (deadline - System.nanoTime() <= 0) throw e;
      }
    }
  }

  private static WaitResult prepare(
      CoreContainer coreContainer, String cname, CloudDescriptor cloudDescriptor, Options options)
      throws Exception {
    String coreNodeName = options.coreNodeName();
    Replica.State waitForState = options.state();
    Boolean checkLive = options.checkLive();
    Boolean onlyIfLeader = options.onlyIfLeader();
    Boolean onlyIfLeaderActive = options.onlyIfLeaderActive();
    int conflictWaitMs = coreContainer.getZkController().getLeaderConflictResolveWait();
    log.info(
        "Going to wait for coreNodeName: {}, state: {}, checkLive: {}, onlyIfLeader: {},"
            + " onlyIfLeaderActive: {}",
        coreNodeName,
        waitForState,
        checkLive,
        onlyIfLeader,
        onlyIfLeaderActive);

    String collectionName = cloudDescriptor.getCollectionName();
    // waitForState retries exceptions from watchers and may call them again after a match.
    // Keep the first terminal result and report v2 errors on the waiting thread.
    final var result = new AtomicReference<WaitResult>();
    try {
      waitForStateOrShutdown(
          coreContainer,
          coreContainer.getZkController().getZkStateReader(),
          collectionName,
          conflictWaitMs,
          (n, c) -> {
            if (result.get() != null) return true;
            if (coreContainer.isShutDown()) {
              result.compareAndSet(null, WaitResult.SHUTDOWN);
              return true;
            }
            if (c == null) return false;

            try (SolrCore core = coreContainer.getCore(cname)) {
              final var target =
                  options.v1()
                      ? requireV1Target(core, cname, onlyIfLeader)
                      : checkTarget(core, onlyIfLeader);
              if (target != WaitResult.SUCCESS) {
                result.compareAndSet(null, target);
                return true;
              }
            }

            // Wait until the recovering node is ready to accept updates.
            Slice slice = c.getSlice(cloudDescriptor.getShardId());
            if (slice != null) {
              final Replica replica = slice.getReplicasMap().get(coreNodeName);
              if (replica != null) {
                // PRS can change during a callback. Read both replicas from one snapshot.
                final boolean perReplicaState = c.isPerReplicaState();
                final PerReplicaStates states = perReplicaState ? c.getPerReplicaStates() : null;
                final Replica.State state = replicaState(replica, perReplicaState, states);
                final String nodeName = options.v1() ? options.nodeName() : replica.getNodeName();
                final boolean live = n.contains(nodeName);

                final Replica.State localState = cloudDescriptor.getLastPublished();

                // An active leader can observe its own recovery without changing state.
                boolean leaderDoesNotNeedRecovery =
                    Boolean.TRUE.equals(onlyIfLeader)
                        && cname.equals(replica.getStr("core"))
                        && waitForState == Replica.State.RECOVERING
                        && localState == Replica.State.ACTIVE
                        && state == Replica.State.ACTIVE;

                if (leaderDoesNotNeedRecovery) {
                  log.warn(
                      "Leader {} ignoring request to be in the recovering state because it is"
                          + " live and active.",
                      cname);
                }

                ZkShardTerms shardTerms =
                    coreContainer.getZkController().getShardTerms(collectionName, slice.getName());
                if (waitForState == Replica.State.RECOVERING
                    && shardTerms.registered(coreNodeName)
                    && shardTerms.skipSendingUpdatesTo(coreNodeName)) {
                  // The replica published its new term before publishing RECOVERING.
                  shardTerms.refreshTerms();
                }

                boolean onlyIfActiveCheckResult =
                    Boolean.TRUE.equals(onlyIfLeaderActive)
                        && (localState != Replica.State.ACTIVE
                            || !receiverIsActive(slice, cloudDescriptor, perReplicaState, states));
                if (log.isInfoEnabled()) {
                  log.info(
                      "In WaitForState({}): collection={}, shard={}, thisCore={},"
                          + " leaderDoesNotNeedRecovery={}, isLeader={}, live={}, checkLive={},"
                          + " currentState={}, localState={}, nodeName={}, coreNodeName={},"
                          + " onlyIfActiveCheckResult={}, nodeProps: {}",
                      waitForState,
                      collectionName,
                      slice.getName(),
                      cname,
                      leaderDoesNotNeedRecovery,
                      cloudDescriptor.isLeader(),
                      live,
                      checkLive,
                      state,
                      localState,
                      nodeName,
                      coreNodeName,
                      onlyIfActiveCheckResult,
                      replica);
                }
                if (!onlyIfActiveCheckResult
                    && (state == waitForState || leaderDoesNotNeedRecovery)
                    && (checkLive == null || checkLive == live)) {
                  result.compareAndSet(null, WaitResult.SUCCESS);
                  return true;
                }
              }
            }

            return false;
          });
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new NotInClusterStateException(
          ErrorCode.SERVER_ERROR, "Timeout waiting for collection state.");
    } catch (TimeoutException e) {
      throw new NotInClusterStateException(
          ErrorCode.SERVER_ERROR, "Timeout waiting for collection state.");
    }
    final var outcome = result.get();
    if (outcome == null) {
      throw new SolrException(
          ErrorCode.SERVICE_UNAVAILABLE,
          "State wait ended before recovery preparation completed for core " + cname);
    }
    return outcome;
  }

  private static boolean receiverIsActive(
      Slice slice, CloudDescriptor receiver, boolean perReplicaState, PerReplicaStates states) {
    final String receiverName = receiver.getCoreNodeName();
    final Replica replica = receiverName == null ? null : slice.getReplica(receiverName);
    return replica != null
        && replicaState(replica, perReplicaState, states) == Replica.State.ACTIVE;
  }
}
