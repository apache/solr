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

import java.util.List;
import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.request.GenericSolrRequest;
import org.apache.solr.client.solrj.request.NodeApi;
import org.apache.solr.client.solrj.request.V2Request;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.util.EnvUtils;
import org.apache.solr.request.SolrQueryRequestBase;
import org.apache.solr.update.AddUpdateCommand;
import org.apache.solr.update.UpdateCommand;
import org.apache.solr.update.UpdateLog;
import org.apache.solr.util.ExternalPaths;
import org.apache.solr.util.SolrJettyTestRule;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;

public class CoreBufferV2StandaloneTest extends SolrTestCaseJ4 {
  @ClassRule public static SolrJettyTestRule solrTestRule = new SolrJettyTestRule();

  @BeforeClass
  public static void setupSolr() throws Exception {
    EnvUtils.setProperty(
        ALLOW_PATHS_SYSPROP, ExternalPaths.SERVER_HOME.toAbsolutePath().toString());
    solrTestRule.startSolr(createTempDir());
    solrTestRule
        .newCollection(DEFAULT_TEST_CORENAME)
        .withConfigSet(ExternalPaths.DEFAULT_CONFIGSET)
        .create();
  }

  @Test
  public void testStandaloneCommandsAreRejectedBeforeBufferingOrReplay() throws Exception {
    final var client = solrTestRule.getAdminClient();
    final var container = solrTestRule.getJetty().getCoreContainer();
    try (var core = container.getCore(DEFAULT_TEST_CORENAME);
        var req = new SolrQueryRequestBase(core, params())) {
      final var updateLog = core.getUpdateHandler().getUpdateLog();
      assertNotNull(updateLog);
      assertEquals(UpdateLog.State.ACTIVE, updateLog.getState());
      expectStandaloneRejection("request-buffer-updates");
      assertEquals(UpdateLog.State.ACTIVE, updateLog.getState());

      final var legacyBuffer =
          new GenericSolrRequest(
              SolrRequest.METHOD.GET,
              "/admin/cores",
              SolrRequest.SolrRequestType.ADMIN,
              params("action", "REQUESTBUFFERUPDATES", "name", DEFAULT_TEST_CORENAME));
      assertEquals("BUFFERING", legacyBuffer.process(client).getResponse().get("status"));
      try {
        final var add = new AddUpdateCommand(req);
        add.solrDoc = sdoc("id", "buffered-doc", "_version_", 1L);
        add.setVersion(1L);
        add.setFlags(UpdateCommand.BUFFERING);
        updateLog.add(add);

        expectStandaloneRejection("request-apply-updates");
        assertEquals(UpdateLog.State.BUFFERING, updateLog.getState());
      } finally {
        updateLog.dropBufferedUpdates();
      }
    }
  }

  private static void expectStandaloneRejection(String command) throws Exception {
    final var client = solrTestRule.getAdminClient();
    final String taskId = "standalone-" + command;
    for (ModifiableSolrParams params : List.of(params(), params("async", taskId))) {
      final var request =
          new V2Request.Builder("/cores/" + DEFAULT_TEST_CORENAME + "/" + command)
              .withMethod(SolrRequest.METHOD.POST)
              .withParams(params)
              .build();
      final var error = expectThrows(RemoteSolrException.class, () -> request.process(client));
      assertEquals(400, error.code());
      assertTrue(error.getMessage(), error.getMessage().contains("Only valid for SolrCloud"));
    }
    assertEquals("notfound", new NodeApi.GetCommandStatus(taskId).process(client).status);
  }
}
