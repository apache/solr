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
package org.apache.solr.handler;

import static org.apache.solr.handler.ReplicationHandler.LEADER_URL;
import static org.apache.solr.handler.admin.api.ReplicationAPIBase.COMPRESSION;

import org.apache.solr.SolrTestCase;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.core.SolrCore;
import org.apache.solr.util.EmbeddedSolrServerTestRule;
import org.apache.solr.util.ExternalPaths;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;

/**
 * Tests {@link ReplicationHandler#fetchIndex(String, String)}, behind the v2 fetch-index API: the
 * fetch params it builds and the problems it reports before starting the background fetch.
 */
public class ReplicationHandlerFetchIndexTest extends SolrTestCase {

  private static final String CORE = "fetchindex";

  @ClassRule
  public static final EmbeddedSolrServerTestRule solrTestRule = new EmbeddedSolrServerTestRule();

  @BeforeClass
  public static void beforeClass() throws Exception {
    solrTestRule.startSolr();
    solrTestRule
        .newCollection(CORE)
        .withConfigSet(
            ExternalPaths.SOURCE_HOME.resolve("core/src/test-files/solr/configsets/minimal"))
        .create();
  }

  @Test
  public void testFetchParamsPassCompressionThrough() {
    for (String compression :
        new String[] {ReplicationHandler.INTERNAL, ReplicationHandler.EXTERNAL}) {
      ModifiableSolrParams params =
          ReplicationHandler.fetchParams(" http://leader:8983/solr/core ", compression);
      assertEquals("http://leader:8983/solr/core", params.get(LEADER_URL));
      assertEquals(compression, params.get(COMPRESSION));
    }
    ModifiableSolrParams params = ReplicationHandler.fetchParams(null, null);
    assertNull(params.get(LEADER_URL));
    assertNull(params.get(COMPRESSION));
  }

  @Test
  public void testFetchParamsRejectUnknownCompression() {
    SolrException e =
        expectThrows(SolrException.class, () -> ReplicationHandler.fetchParams(null, "true"));
    assertEquals(SolrException.ErrorCode.BAD_REQUEST.code, e.code());
  }

  @Test
  public void testFetchIndexWithoutLeaderUrlOnNonFollower() {
    assertFetchIndexFails(null, SolrException.ErrorCode.BAD_REQUEST);
  }

  @Test
  public void testFetchIndexRejectsLeaderUrlNotOnAllowList() {
    // a standalone node with no configured allow-list allows no leader URLs
    assertFetchIndexFails("http://leader:8983/solr/core", SolrException.ErrorCode.FORBIDDEN);
  }

  @Test
  public void testFetchIndexRejectsMalformedLeaderUrl() {
    assertFetchIndexFails("http://leader/solr/core", SolrException.ErrorCode.BAD_REQUEST);
  }

  private void assertFetchIndexFails(String leaderUrl, SolrException.ErrorCode expected) {
    try (SolrCore core = solrTestRule.getCoreContainer().getCore(CORE)) {
      ReplicationHandler handler =
          (ReplicationHandler) core.getRequestHandler(ReplicationHandler.PATH);
      SolrException e =
          expectThrows(SolrException.class, () -> handler.fetchIndex(leaderUrl, null));
      assertEquals(expected.code, e.code());
      assertFalse("no fetch should have started", handler.isReplicating());
    }
  }
}
