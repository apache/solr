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

import static org.apache.solr.core.CoreContainer.ALLOW_PATHS_SYSPROP;

import org.apache.solr.SolrTestCase;
import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.request.CoresApi;
import org.apache.solr.client.solrj.request.GenericSolrRequest;
import org.apache.solr.client.solrj.request.NodeApi;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.util.EnvUtils;
import org.apache.solr.update.UpdateLog;
import org.apache.solr.util.ExternalPaths;
import org.apache.solr.util.SolrJettyTestRule;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;

/**
 * Checks that {@link RequestBufferUpdates} and {@link RequestApplyCoreUpdates} reject standalone
 * mode before touching the update log or queueing a task, while v1 keeps working.
 */
public class CoreBufferV2StandaloneTest extends SolrTestCase {
  private static final String CORE_NAME = "standaloneCore";

  @ClassRule public static final SolrJettyTestRule solrTestRule = new SolrJettyTestRule();

  @BeforeClass
  public static void setupSolr() throws Exception {
    EnvUtils.setProperty(
        ALLOW_PATHS_SYSPROP, ExternalPaths.SERVER_HOME.toAbsolutePath().toString());
    solrTestRule.startSolr(createTempDir());
    solrTestRule.newCollection(CORE_NAME).withConfigSet(ExternalPaths.DEFAULT_CONFIGSET).create();
  }

  @Test
  public void testStandaloneIsRejected() throws Exception {
    final var client = solrTestRule.getAdminClient();
    try (var core = solrTestRule.getJetty().getCoreContainer().getCore(CORE_NAME)) {
      final var updateLog = core.getUpdateHandler().getUpdateLog();
      assertEquals(UpdateLog.State.ACTIVE, updateLog.getState());

      for (String asyncId : new String[] {null, "standalone-buffer"}) {
        final var buffer = new CoresApi.RequestBufferUpdates(CORE_NAME);
        buffer.setAsync(asyncId);
        assertStandaloneRejection(buffer);
      }
      assertEquals(UpdateLog.State.ACTIVE, updateLog.getState());

      final var v1Buffer =
          new GenericSolrRequest(
              SolrRequest.METHOD.GET,
              "/admin/cores",
              SolrRequest.SolrRequestType.ADMIN,
              new ModifiableSolrParams()
                  .set("action", "REQUESTBUFFERUPDATES")
                  .set("name", CORE_NAME));
      assertEquals("BUFFERING", v1Buffer.process(client).getResponse().get("status"));
      try {
        for (String asyncId : new String[] {null, "standalone-apply"}) {
          final var apply = new CoresApi.RequestApplyCoreUpdates(CORE_NAME);
          apply.setAsync(asyncId);
          assertStandaloneRejection(apply);
        }
        assertEquals(UpdateLog.State.BUFFERING, updateLog.getState());
      } finally {
        updateLog.dropBufferedUpdates();
      }

      for (String taskId : new String[] {"standalone-buffer", "standalone-apply"}) {
        assertEquals("notfound", new NodeApi.GetCommandStatus(taskId).process(client).status);
      }
    }
  }

  private static void assertStandaloneRejection(SolrRequest<?> request) {
    final var error =
        expectThrows(
            RemoteSolrException.class, () -> request.process(solrTestRule.getAdminClient()));
    assertEquals(400, error.code());
    assertTrue(error.getMessage(), error.getMessage().contains("Only valid for SolrCloud"));
  }
}
