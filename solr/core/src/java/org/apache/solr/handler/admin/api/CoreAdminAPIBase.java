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

import java.util.concurrent.Callable;
import java.util.function.Supplier;
import org.apache.solr.api.JerseyResource;
import org.apache.solr.client.api.model.SolrJerseyResponse;
import org.apache.solr.cloud.CloudDescriptor;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.util.SimpleOrderedMap;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.core.SolrCore;
import org.apache.solr.handler.admin.CoreAdminHandler;
import org.apache.solr.handler.api.V2ApiUtils;
import org.apache.solr.logging.MDCLoggingContext;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.solr.util.tracing.TraceUtils;

/**
 * A common parent for admin Core Jersey-based APIs.
 *
 * <p>This base class is used when creating Core APIs to allow extra bookkeeping tasks such as async
 * requests handling.
 */
public abstract class CoreAdminAPIBase extends JerseyResource {

  protected final CoreContainer coreContainer;
  protected final CoreAdminHandler.CoreAdminAsyncTracker coreAdminAsyncTracker;
  protected final SolrQueryRequest req;
  protected final SolrQueryResponse rsp;

  public CoreAdminAPIBase(
      CoreContainer coreContainer,
      CoreAdminHandler.CoreAdminAsyncTracker coreAdminAsyncTracker,
      SolrQueryRequest req,
      SolrQueryResponse rsp) {
    this.coreContainer = coreContainer;
    this.coreAdminAsyncTracker = coreAdminAsyncTracker;
    this.req = req;
    this.rsp = rsp;
  }

  /**
   * Rejects requests that can never succeed, so that async requests fail before a task is queued.
   */
  static void validateCloudCoreWithUpdateLog(CoreContainer coreContainer, String coreName) {
    requireSolrCloud(coreContainer);
    try (SolrCore core = coreContainer.getCore(coreName)) {
      if (core == null) {
        throw new SolrException(
            SolrException.ErrorCode.NOT_FOUND, "Core [" + coreName + "] not found");
      }
      if (core.getUpdateHandler().getUpdateLog() == null) {
        throw new SolrException(
            SolrException.ErrorCode.BAD_REQUEST, "Core [" + coreName + "] has no update log");
      }
    }
  }

  /** Returns the core's cloud descriptor, or throws 404 if there is no such SolrCloud core. */
  static CloudDescriptor requireCloudDescriptor(CoreContainer coreContainer, String coreName) {
    final var descriptor = coreContainer.getCoreDescriptor(coreName);
    if (descriptor == null || descriptor.getCloudDescriptor() == null) {
      throw coreNotFound(coreName);
    }
    return descriptor.getCloudDescriptor();
  }

  /** Throws 409 unless the core is currently its shard's leader. */
  static void requireLeader(CloudDescriptor cloud, String coreName) {
    if (!cloud.isLeader()) {
      throw notLeader(coreName);
    }
  }

  static SolrException coreNotFound(String coreName) {
    return new SolrException(
        SolrException.ErrorCode.NOT_FOUND, "Core [" + coreName + "] not found");
  }

  static SolrException notLeader(String coreName) {
    return new SolrException(
        SolrException.ErrorCode.CONFLICT, "Core [" + coreName + "] is not the leader of its shard");
  }

  /** Rejects APIs that only make sense as part of SolrCloud replication and recovery. */
  static void requireSolrCloud(CoreContainer coreContainer) {
    if (!coreContainer.isZooKeeperAware()) {
      throw new SolrException(SolrException.ErrorCode.BAD_REQUEST, "Only valid for SolrCloud");
    }
  }

  /**
   * Can be overridden by operations that are expensive, so we don't execute too many of them
   * concurrently.
   */
  boolean isExpensive() {
    return false;
  }

  /**
   * Wraps the subclasses logic with extra bookkeeping logic.
   *
   * <p>This method currently exists to enable async handling behavior for V2 Core APIs.
   *
   * <p>Since the logic for a given API lives inside the Supplier functional interface, checked
   * exceptions can't be thrown directly to the calling method. To throw a checked exception out of
   * the Supplier, wrap the exception using {@link CoreAdminAPIBase.CoreAdminAPIBaseException} and
   * throw it instead. This handle method will retrieve the checked exception from {@link
   * CoreAdminAPIBaseException} and throw it to the original calling method.
   *
   * <p>TODO: async tasks write into the request's shared rsp; new APIs use {@link #runCoreTask}.
   * Migrate the remaining callers and remove this method.
   *
   * @param solrJerseyResponse the response that the calling methods expects to return.
   * @param coreName the name of the core that work is being done against.
   * @param taskId an id provided for registering async work (if null, the task is executed
   *     synchronously)
   * @param actionName a name for the action being done.
   * @param supplier the work that the calling method wants done.
   * @return the supplied T solrJerseyResponse
   */
  public <T extends SolrJerseyResponse> T handlePotentiallyAsynchronousTask(
      T solrJerseyResponse, String coreName, String taskId, String actionName, Supplier<T> supplier)
      throws Exception {
    try {
      if (coreContainer == null) {
        throw new SolrException(
            SolrException.ErrorCode.BAD_REQUEST, "Core container instance missing");
      }

      MDCLoggingContext.setCoreName(coreName);
      TraceUtils.setDbInstance(req, coreName);
      if (taskId == null) {
        return supplier.get();
      } else {
        Callable<SolrQueryResponse> task =
            () -> {
              T response = supplier.get();
              V2ApiUtils.squashIntoSolrResponseWithoutHeader(rsp, response);
              return rsp;
            };

        final CoreAdminHandler.CoreAdminAsyncTracker.TaskObject taskObject =
            new CoreAdminHandler.CoreAdminAsyncTracker.TaskObject(
                taskId, actionName, isExpensive(), task);
        coreAdminAsyncTracker.submitAsyncTask(taskObject);
      }
    } catch (CoreAdminAPIBaseException e) {
      throw e.trueException;
    } finally {
      if (rsp != null) {
        rsp.setHttpCaching(false);
      }
    }

    return solrJerseyResponse;
  }

  /**
   * Run a core task without sharing the HTTP response with an asynchronous worker.
   *
   * <p>Prefer this over {@link #handlePotentiallyAsynchronousTask}, which it is meant to replace.
   */
  protected <T extends SolrJerseyResponse> T runCoreTask(
      T acknowledgement, String coreName, String taskId, String action, Callable<T> work)
      throws Exception {
    try {
      MDCLoggingContext.setCoreName(coreName);
      TraceUtils.setDbInstance(req, coreName);
      if (taskId == null) return work.call();
      Callable<SolrQueryResponse> task =
          () -> {
            T result = work.call();
            SolrQueryResponse taskResponse = new SolrQueryResponse();
            var operationResponse = new SimpleOrderedMap<Object>();
            V2ApiUtils.squashIntoNamedListWithoutHeader(operationResponse, result);
            taskResponse.addResponse(operationResponse);
            return taskResponse;
          };
      coreAdminAsyncTracker.submitAsyncTask(
          new CoreAdminHandler.CoreAdminAsyncTracker.TaskObject(
              taskId, action, isExpensive(), task));
      return acknowledgement;
    } finally {
      if (rsp != null) rsp.setHttpCaching(false);
    }
  }

  /**
   * Helper RuntimeException to allow passing checked exceptions to the caller of the handle method.
   */
  protected static class CoreAdminAPIBaseException extends RuntimeException {
    Exception trueException;

    public CoreAdminAPIBaseException(Exception trueException) {
      this.trueException = trueException;
    }
  }
}
