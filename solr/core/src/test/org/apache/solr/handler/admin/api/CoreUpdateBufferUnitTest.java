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

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.concurrent.Future;
import org.apache.solr.SolrTestCase;
import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.core.SolrCore;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.solr.update.UpdateHandler;
import org.apache.solr.update.UpdateLog;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * Unit tests for {@link RequestBufferUpdates} and {@link RequestApplyCoreUpdates} behavior that is
 * hard to reach on a live node: standalone rejection and an interrupted replay.
 */
public class CoreUpdateBufferUnitTest extends SolrTestCase {

  @BeforeClass
  public static void checkMockito() {
    SolrTestCaseJ4.assumeWorkingMockito();
  }

  @Test
  public void testStandaloneIsRejectedBeforeTouchingTheCore() throws Exception {
    final var container = mock(CoreContainer.class);
    when(container.isZooKeeperAware()).thenReturn(false);
    final var req = v1Request();
    final var rsp = new SolrQueryResponse();
    final List<ThrowingRunnable> calls =
        List.of(
            () ->
                new RequestBufferUpdates(null, null, container, null)
                    .requestBufferUpdates("core", "id"),
            () ->
                new RequestApplyCoreUpdates(null, null, container, null)
                    .requestApplyCoreUpdates("core", "id"),
            () -> RequestBufferUpdates.invokeWithV1Params(container, null, req, rsp),
            () -> RequestApplyCoreUpdates.invokeWithV1Params(container, null, req, rsp));
    for (ThrowingRunnable call : calls) {
      final var error = expectThrows(SolrException.class, call);
      assertEquals(400, error.code());
      assertEquals("Only valid for SolrCloud", error.getMessage());
    }
    verify(container, never()).getCore(any());
  }

  @Test
  public void testV2PropagatesInterruption() throws Exception {
    final var api = new RequestApplyCoreUpdates(null, null, interruptedReplayContainer(), null);
    try {
      expectThrows(InterruptedException.class, () -> api.requestApplyCoreUpdates("core", null));
      assertTrue(Thread.currentThread().isInterrupted());
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  public void testV1ReturnsEmptyResponseOnInterruption() throws Exception {
    final var req = v1Request();
    final var rsp = new SolrQueryResponse();
    try {
      RequestApplyCoreUpdates.invokeWithV1Params(interruptedReplayContainer(), null, req, rsp);
      assertEquals(0, rsp.getValues().size());
      assertTrue(Thread.currentThread().isInterrupted());
    } finally {
      Thread.interrupted();
    }
  }

  private static SolrQueryRequest v1Request() {
    final var req = mock(SolrQueryRequest.class);
    when(req.getParams()).thenReturn(new ModifiableSolrParams().set("name", "core"));
    return req;
  }

  private static CoreContainer interruptedReplayContainer() throws Exception {
    final var container = mock(CoreContainer.class);
    final var core = mock(SolrCore.class);
    final var handler = mock(UpdateHandler.class);
    final var updateLog = mock(UpdateLog.class);
    @SuppressWarnings("unchecked")
    final Future<UpdateLog.RecoveryInfo> replay = mock(Future.class);
    when(container.isZooKeeperAware()).thenReturn(true);
    when(container.getCore("core")).thenReturn(core);
    when(core.getUpdateHandler()).thenReturn(handler);
    when(handler.getUpdateLog()).thenReturn(updateLog);
    when(updateLog.getState()).thenReturn(UpdateLog.State.BUFFERING);
    when(updateLog.applyBufferedUpdates()).thenReturn(replay);
    when(replay.get()).thenThrow(new InterruptedException());
    return container;
  }
}
