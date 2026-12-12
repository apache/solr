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

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.concurrent.Future;
import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.core.SolrCore;
import org.apache.solr.update.UpdateHandler;
import org.apache.solr.update.UpdateLog;
import org.junit.BeforeClass;
import org.junit.Test;

public class CoreBufferApplyInterruptionTest extends SolrTestCaseJ4 {
  @BeforeClass
  public static void checkMockito() {
    assumeWorkingMockito();
  }

  @Test
  public void testV1KeepsEmptyResultOnReplayInterruption() throws Exception {
    final var api = createInterruptedApply();
    try {
      final var response = api.applyFromV1("core");
      assertNull(response.core);
      assertNull(response.status);
      assertTrue(Thread.currentThread().isInterrupted());
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  public void testV2PropagatesReplayInterruption() throws Exception {
    final var api = createInterruptedApply();
    try {
      expectThrows(InterruptedException.class, () -> api.requestApplyCoreUpdates("core", null));
      assertTrue(Thread.currentThread().isInterrupted());
    } finally {
      Thread.interrupted();
    }
  }

  private static RequestApplyCoreUpdates createInterruptedApply() throws Exception {
    final var container = mock(CoreContainer.class);
    final var core = mock(SolrCore.class);
    final var handler = mock(UpdateHandler.class);
    final var log = mock(UpdateLog.class);
    @SuppressWarnings("unchecked")
    final Future<UpdateLog.RecoveryInfo> replay = mock(Future.class);
    when(container.isZooKeeperAware()).thenReturn(true);
    when(container.getCore("core")).thenReturn(core);
    when(core.getUpdateHandler()).thenReturn(handler);
    when(handler.getUpdateLog()).thenReturn(log);
    when(log.getState()).thenReturn(UpdateLog.State.BUFFERING);
    when(log.applyBufferedUpdates()).thenReturn(replay);
    when(replay.get()).thenThrow(new InterruptedException());
    return new RequestApplyCoreUpdates(null, null, container, null);
  }
}
