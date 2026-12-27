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
import org.apache.solr.SolrTestCase;
import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.request.CoresApi;
import org.apache.solr.client.solrj.request.GenericSolrRequest;
import org.apache.solr.client.solrj.request.NodeApi;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.util.ExternalPaths;
import org.apache.solr.util.SolrJettyTestRule;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;

/** Tests that the SolrCloud-only core buffer and recovery APIs reject standalone mode. */
public class CoreUpdateBufferStandaloneTest extends SolrTestCase {

  private static final String CORE_NAME = "standaloneBufferCore";

  @ClassRule public static SolrJettyTestRule solrTestRule = new SolrJettyTestRule();

  @BeforeClass
  public static void beforeClass() throws Exception {
    System.setProperty(ALLOW_PATHS_SYSPROP, ExternalPaths.SERVER_HOME.toAbsolutePath().toString());
    solrTestRule.startSolr(createTempDir());
    solrTestRule.newCollection(CORE_NAME).withConfigSet(ExternalPaths.DEFAULT_CONFIGSET).create();
  }

  @Test
  public void testStandaloneIsRejected() throws Exception {
    final var bufferAsync = new CoresApi.RequestBufferUpdates(CORE_NAME);
    bufferAsync.setAsync("standalone-buffer");
    final var applyAsync = new CoresApi.RequestApplyCoreUpdates(CORE_NAME);
    applyAsync.setAsync("standalone-apply");
    final var recoverAsync = new CoresApi.RequestCoreRecovery(CORE_NAME);
    recoverAsync.setAsync("standalone-recovery");
    final var prepare = new CoresApi.PrepareCoreRecovery(CORE_NAME);
    prepare.setCoreNodeName("core_node1");
    prepare.setState("active");
    final var prepareAsync = new CoresApi.PrepareCoreRecovery(CORE_NAME);
    prepareAsync.setCoreNodeName("core_node1");
    prepareAsync.setState("active");
    prepareAsync.setAsync("standalone-preparation");
    final List<SolrRequest<?>> requests =
        List.of(
            new CoresApi.RequestBufferUpdates(CORE_NAME),
            new CoresApi.RequestApplyCoreUpdates(CORE_NAME),
            new CoresApi.RequestCoreRecovery(CORE_NAME),
            prepare,
            bufferAsync,
            applyAsync,
            recoverAsync,
            prepareAsync,
            v1("REQUESTBUFFERUPDATES"),
            v1("REQUESTAPPLYUPDATES"));
    for (SolrRequest<?> request : requests) {
      final var error =
          expectThrows(
              RemoteSolrException.class, () -> request.process(solrTestRule.getSolrClient(null)));
      assertEquals(400, error.code());
      assertTrue(error.getMessage(), error.getMessage().contains("Only valid for SolrCloud"));
    }
    // Rejected before submission, so no task was queued.
    for (String id : List.of("standalone-recovery", "standalone-preparation")) {
      assertEquals(
          id,
          "notfound",
          new NodeApi.GetCommandStatus(id).process(solrTestRule.getAdminClient()).status);
    }
  }

  private static GenericSolrRequest v1(String action) {
    return new GenericSolrRequest(
        SolrRequest.METHOD.GET,
        "/admin/cores",
        SolrRequest.SolrRequestType.ADMIN,
        new ModifiableSolrParams().set("action", action).set("name", CORE_NAME));
  }
}
