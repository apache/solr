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
import org.apache.solr.common.cloud.PerReplicaStates;
import org.apache.solr.common.cloud.Replica;
import org.apache.solr.common.cloud.Slice;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.core.SolrCore;
import org.apache.solr.handler.admin.CoreAdminHandler;
import org.apache.solr.handler.api.V2ApiUtils;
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
    if (requestBody.nodeName != null && requestBody.nodeName.isBlank()) {
      throw new SolrException(ErrorCode.BAD_REQUEST, "nodeName must not be blank");
    }
    try {
      Replica.State.getState(requestBody.state);
    } catch (IllegalArgumentException e) {
      throw new SolrException(
          ErrorCode.BAD_REQUEST, "Invalid replica state: " + requestBody.state, e);
    }
    RequestCoreRecovery.validateRecoveryRequest(coreContainer, asyncId);
    try (SolrCore core = coreContainer.getCore(coreName)) {
      checkTarget(core, requestBody.onlyIfLeader).requireSuccess(coreName, false);
    }
    final var response = instantiateJerseyResponse(AsyncJerseyResponse.class);
    response.requestId = asyncId;
    return runCoreTask(
        response,
        coreName,
        asyncId,
        "preprecovery",
        () -> {
          prepare(coreName, requestBody, false);
          return new AsyncJerseyResponse();
        });
  }

  /** Preserve v1's parameter contract; the outer handler owns v1 async execution. */
  public AsyncJerseyResponse prepareFromV1(SolrParams params) throws Exception {
    final var body = new PrepareCoreRecoveryRequestBody();
    body.nodeName = params.get("nodeName");
    body.coreNodeName = params.get("coreNodeName");
    body.state = params.get("state");
    body.checkLive = params.getBool("checkLive");
    body.onlyIfLeader = params.getBool("onlyIfLeader");
    body.onlyIfLeaderActive = params.getBool("onlyIfLeaderActive");
    prepare(params.get(CORE, ""), body, true);
    return new AsyncJerseyResponse();
  }

  /** Handles the v1 action after its outer handler has processed async submission. */
  public static void invokeWithV1Params(
      CoreContainer coreContainer,
      CoreAdminHandler.CoreAdminAsyncTracker tracker,
      SolrQueryRequest req,
      SolrQueryResponse rsp)
      throws Exception {
    final var api = new PrepareCoreRecovery(req, rsp, coreContainer, tracker);
    V2ApiUtils.squashIntoSolrResponseWithoutHeader(rsp, api.prepareFromV1(req.getParams()));
  }

  private enum WaitResult {
    SUCCESS,
    MISSING_CORE,
    NOT_LEADER,
    WRONG_NODE;

    void requireSuccess(String coreName, boolean legacy) {
      switch (this) {
        case SUCCESS -> {}
        case MISSING_CORE ->
            throw new SolrException(
                legacy ? ErrorCode.BAD_REQUEST : ErrorCode.NOT_FOUND,
                "core not found: " + coreName);
        case NOT_LEADER ->
            throw new SolrException(
                legacy ? ErrorCode.BAD_REQUEST : ErrorCode.CONFLICT,
                legacy
                    ? "We are not the leader"
                    : "Core [" + coreName + "] is not the leader of its shard");
        case WRONG_NODE ->
            throw new SolrException(
                ErrorCode.BAD_REQUEST, "nodeName must identify the specified replica");
      }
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

  private static Replica.State replicaState(
      Replica replica, boolean usePrs, PerReplicaStates states) {
    if (!usePrs) return replica.getState();
    final var state = states == null ? null : states.get(replica.getName());
    return state == null ? Replica.State.DOWN : state.state;
  }

  private static boolean isActiveInShard(
      Slice slice, CloudDescriptor receiver, boolean usePrs, PerReplicaStates states) {
    // The local lastPublished value starts at ACTIVE, even before registration.
    String id = receiver.getCoreNodeName();
    Replica replica = id == null ? null : slice.getReplica(id);
    return replica != null && replicaState(replica, usePrs, states) == Replica.State.ACTIVE;
  }

  private void prepare(String cname, PrepareCoreRecoveryRequestBody body, boolean legacy)
      throws Exception {
    assert TestInjection.injectPrepRecoveryOpPauseForever();
    String nodeName = body.nodeName;
    String coreNodeName = body.coreNodeName;
    Replica.State waitForState = Replica.State.getState(body.state);
    Boolean checkLive = body.checkLive;
    Boolean onlyIfLeader = body.onlyIfLeader;
    Boolean onlyIfLeaderActive = body.onlyIfLeaderActive;
    // wait long enough for the leader conflict to work itself out plus a little extra
    int conflictWaitMs = coreContainer.getZkController().getLeaderConflictResolveWait();
    log.info(
        "Going to wait for coreNodeName: {}, state: {}, checkLive: {}, onlyIfLeader: {},"
            + " onlyIfLeaderActive: {}",
        coreNodeName,
        waitForState,
        checkLive,
        onlyIfLeader,
        onlyIfLeaderActive);

    String collectionName;
    CloudDescriptor cloudDescriptor;
    try (SolrCore core = coreContainer.getCore(cname)) {
      // Recheck when a queued v2 task starts. V1 checks leadership only in the predicate.
      checkTarget(core, legacy ? null : onlyIfLeader).requireSuccess(cname, legacy);
      cloudDescriptor = core.getCoreDescriptor().getCloudDescriptor();
      collectionName = cloudDescriptor.getCollectionName();
    }
    // waitForState retries exceptions from watchers and may call them again after a match.
    // Keep the first terminal result and report v2 errors on the waiting thread.
    final var result = new AtomicReference<WaitResult>();
    try {
      coreContainer
          .getZkController()
          .getZkStateReader()
          .waitForState(
              collectionName,
              conflictWaitMs,
              TimeUnit.MILLISECONDS,
              (n, c) -> {
                if (result.get() != null) return true;
                if (c == null) return false;
                if (coreContainer.isShutDown()) {
                  log.info("Not going to wait for replica to recover - Solr is shutting down");
                  return false;
                }

                try (SolrCore core = coreContainer.getCore(cname)) {
                  final var target = checkTarget(core, onlyIfLeader);
                  if (target != WaitResult.SUCCESS) {
                    if (legacy) target.requireSuccess(cname, true);
                    result.compareAndSet(null, target);
                    return true;
                  }
                }

                // wait until we are sure the recovering node is ready
                // to accept updates
                Replica.State state = null;
                boolean live = false;
                Slice slice = c.getSlice(cloudDescriptor.getShardId());
                if (slice != null) {
                  final Replica replica = slice.getReplicasMap().get(coreNodeName);
                  if (replica != null) {
                    // PRS can be refreshed in place while this predicate is running. Use one
                    // snapshot for both the requested and receiving replica states.
                    final boolean usePrs = !legacy && c.isPerReplicaState();
                    final PerReplicaStates states = usePrs ? c.getPerReplicaStates() : null;
                    state = replicaState(replica, usePrs, states);
                    if (legacy) {
                      live = n.contains(nodeName);
                    } else {
                      final String replicaNode = replica.getNodeName();
                      if (nodeName != null && !nodeName.equals(replicaNode)) {
                        result.compareAndSet(null, WaitResult.WRONG_NODE);
                        return true;
                      }
                      live = n.contains(replicaNode);
                    }

                    final Replica.State localState = cloudDescriptor.getLastPublished();

                    // TODO: This is funky but I've seen this in testing where the replica asks the
                    // leader to be in recovery? Need to track down how that happens ... in the
                    // meantime, this is a safeguard
                    boolean leaderDoesNotNeedRecovery =
                        (onlyIfLeader != null
                            && onlyIfLeader
                            && cname.equals(replica.getStr("core"))
                            && waitForState == Replica.State.RECOVERING
                            && localState == Replica.State.ACTIVE
                            && state == Replica.State.ACTIVE);

                    if (leaderDoesNotNeedRecovery) {
                      log.warn(
                          "Leader {} ignoring request to be in the recovering state because it is"
                              + " live and active.",
                          cname);
                    }

                    ZkShardTerms shardTerms =
                        coreContainer
                            .getZkController()
                            .getShardTerms(collectionName, slice.getName());
                    // if the replica is waiting for leader to see recovery state, the leader should
                    // refresh its terms
                    if (waitForState == Replica.State.RECOVERING
                        && shardTerms.registered(coreNodeName)
                        && shardTerms.skipSendingUpdatesTo(coreNodeName)) {
                      // The replica changed it term, then published itself as RECOVERING. This core
                      // already see replica as RECOVERING so it is guarantees that a live-fetch
                      // will be enough for this core to see max term published
                      shardTerms.refreshTerms();
                    }

                    boolean onlyIfActiveCheckResult =
                        Boolean.TRUE.equals(onlyIfLeaderActive)
                            && (localState != Replica.State.ACTIVE
                                || (!legacy
                                    && !isActiveInShard(slice, cloudDescriptor, usePrs, states)));
                    if (log.isInfoEnabled()) {
                      log.info(
                          "In WaitForState("
                              + waitForState
                              + "): collection="
                              + collectionName
                              + ", shard="
                              + slice.getName()
                              + ", thisCore="
                              + cname
                              + ", leaderDoesNotNeedRecovery="
                              + leaderDoesNotNeedRecovery
                              + ", isLeader="
                              + cloudDescriptor.isLeader()
                              + ", live="
                              + live
                              + ", checkLive="
                              + checkLive
                              + ", currentState="
                              + state
                              + ", localState="
                              + localState
                              + ", nodeName="
                              + nodeName
                              + ", coreNodeName="
                              + coreNodeName
                              + ", onlyIfActiveCheckResult="
                              + onlyIfActiveCheckResult
                              + ", nodeProps: "
                              + replica); // nowarn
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
    } catch (TimeoutException | InterruptedException e) {
      throw new NotInClusterStateException(
          ErrorCode.SERVER_ERROR, "Timeout waiting for collection state.");
    }
    // ZkStateReader.close() also releases waitForState's latch, even without a match.
    final WaitResult outcome = result.get();
    if (outcome != null) {
      outcome.requireSuccess(cname, legacy);
    } else if (!legacy) {
      throw new SolrException(
          ErrorCode.SERVICE_UNAVAILABLE,
          "State reader closed before recovery preparation completed for core " + cname);
    }
  }
}
