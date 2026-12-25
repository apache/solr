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

import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.request.CoresApi;
import org.apache.solr.client.solrj.request.NodeApi;
import org.apache.solr.common.util.EnvUtils;
import org.apache.solr.util.ExternalPaths;
import org.apache.solr.util.SolrJettyTestRule;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;

public class CoreRecoveryV2StandaloneTest extends SolrTestCaseJ4 {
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
  public void testStandaloneRecoveryIsRejectedBeforeDispatch() throws Exception {
    final var client = solrTestRule.getAdminClient();
    final var request = new CoresApi.RequestCoreRecovery(DEFAULT_TEST_CORENAME);
    final var error = expectThrows(RemoteSolrException.class, () -> request.process(client));
    assertEquals(400, error.code());
    assertTrue(error.getMessage(), error.getMessage().contains("Only valid for SolrCloud"));

    request.setAsync("standalone-recovery");
    assertEquals(
        400, expectThrows(RemoteSolrException.class, () -> request.process(client)).code());
    assertEquals(
        "notfound", new NodeApi.GetCommandStatus("standalone-recovery").process(client).status);
  }

  @Test
  public void testStandalonePreparationIsRejectedBeforeDispatch() throws Exception {
    final var client = solrTestRule.getAdminClient();
    final var request = new CoresApi.PrepareCoreRecovery(DEFAULT_TEST_CORENAME);
    request.setCoreNodeName("replica1");
    request.setState("active");
    request.setAsync("standalone-preparation");
    final var error = expectThrows(RemoteSolrException.class, () -> request.process(client));
    assertEquals(400, error.code());
    assertTrue(error.getMessage(), error.getMessage().contains("Only valid for SolrCloud"));
    assertEquals(
        "notfound", new NodeApi.GetCommandStatus("standalone-preparation").process(client).status);
  }
}
