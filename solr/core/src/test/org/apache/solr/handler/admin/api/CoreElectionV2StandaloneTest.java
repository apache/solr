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

import org.apache.solr.SolrTestCase;
import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.request.CoresApi;
import org.apache.solr.client.solrj.request.GenericSolrRequest;
import org.apache.solr.client.solrj.request.NodeApi;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.util.SolrJettyTestRule;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;

public class CoreElectionV2StandaloneTest extends SolrTestCase {
  @ClassRule public static SolrJettyTestRule solrTestRule = new SolrJettyTestRule();

  @BeforeClass
  public static void setupSolr() throws Exception {
    solrTestRule.startSolr(createTempDir());
  }

  @Test
  public void testStandaloneRejoinRejectsV2WithoutChangingV1() throws Exception {
    final var client = solrTestRule.getAdminClient();
    final var request = new NodeApi.RejoinLeaderElection();
    request.setCollection("collection");
    request.setCoreNodeName("core_node1");
    request.setCore("core");
    final var error = expectThrows(RemoteSolrException.class, () -> request.process(client));
    assertEquals(400, error.code());
    assertTrue(error.getMessage(), error.getMessage().contains("Only valid for SolrCloud"));

    request.setAsync("standalone-rejoin");
    assertEquals(
        400, expectThrows(RemoteSolrException.class, () -> request.process(client)).code());
    assertEquals(
        "notfound", new NodeApi.GetCommandStatus("standalone-rejoin").process(client).status);

    final var legacy =
        new GenericSolrRequest(
            SolrRequest.METHOD.GET,
            "/admin/cores",
            SolrRequest.SolrRequestType.ADMIN,
            ModifiableSolrParams.of("action", "REJOINLEADERELECTION", "core", "core"));
    final var header = (NamedList<?>) legacy.process(client).getResponse().get("responseHeader");
    assertEquals(0, header.get("status"));
  }

  @Test
  public void testStandaloneSyncRejectedBeforeSubmission() throws Exception {
    final var client = solrTestRule.getAdminClient();
    final var request = new CoresApi.RequestSyncShard("core");
    final var error = expectThrows(RemoteSolrException.class, () -> request.process(client));
    assertEquals(400, error.code());
    assertTrue(error.getMessage(), error.getMessage().contains("Only valid for SolrCloud"));

    request.setAsync("standalone-sync");
    assertEquals(
        400, expectThrows(RemoteSolrException.class, () -> request.process(client)).code());
    assertEquals(
        "notfound", new NodeApi.GetCommandStatus("standalone-sync").process(client).status);
  }
}
