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
import static org.apache.solr.handler.ReplicationTestHelper.assertReplicationResponseSucceeded;
import static org.apache.solr.handler.ReplicationTestHelper.v1ReplicationCommand;

import java.util.List;
import org.apache.solr.SolrTestCase;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.request.GenericV2SolrRequest;
import org.apache.solr.client.solrj.request.ReplicationApi;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.util.ExternalPaths;
import org.apache.solr.util.SolrJettyTestRule;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;

/** HTTP tests for {@code GET /api/cores/coreName/replication} via the generated SolrJ request. */
public class FetchReplicationDetailsAPITest extends SolrTestCase {

  private static final String CORE_NAME = "replicationDetailsApiTestCore";

  @ClassRule public static final SolrJettyTestRule solrTestRule = new SolrJettyTestRule();

  @BeforeClass
  public static void setupSolr() throws Exception {
    System.setProperty(ALLOW_PATHS_SYSPROP, ExternalPaths.SERVER_HOME.toAbsolutePath().toString());
    solrTestRule.startSolr(createTempDir());
    solrTestRule.newCollection(CORE_NAME).withConfigSet(ExternalPaths.DEFAULT_CONFIGSET).create();
  }

  @Test
  public void testFetchReplicationDetails() throws Exception {
    var request = new ReplicationApi.FetchReplicationDetails(CORE_NAME);
    var response = request.process(solrTestRule.getSolrClient(CORE_NAME));

    assertNotNull(response);
    assertNull(response.error);
    assertNotNull(response.details);
    assertEquals(Boolean.TRUE, response.details.isLeader);
    assertEquals(Boolean.FALSE, response.details.isFollower);
    assertNotNull(response.details.indexSize);
    assertNotNull(response.details.indexPath);
    assertNotNull(response.details.commits);
  }

  @Test
  public void testFetchReplicationDetailsWithFollowerFalse() throws Exception {
    var request = new ReplicationApi.FetchReplicationDetails(CORE_NAME);
    request.setFollower(false);
    var response = request.process(solrTestRule.getSolrClient(CORE_NAME));

    assertNotNull(response);
    assertNull(response.error);
    assertNotNull(response.details);
  }

  @Test
  public void testV2ResponsesOmitStatus() throws Exception {
    for (String path : List.of("", "/commits", "/indexversion", "/restore/status")) {
      final NamedList<Object> response =
          new GenericV2SolrRequest(
                  SolrRequest.METHOD.GET, "/cores/" + CORE_NAME + "/replication" + path)
              .process(solrTestRule.getAdminClient())
              .getResponse();
      assertNull(path, response.get("status"));
    }
  }

  @Test
  public void testV1DetailsReportsStatusBeforeDetails() throws Exception {
    final NamedList<Object> response = v1Replication("details");
    assertReplicationResponseSucceeded(response);
    assertTrue(response.indexOf("status", 0) < response.indexOf("details", 0));
  }

  @Test
  public void testV1IndexVersionAndRestoreStatusReportStatusLast() throws Exception {
    for (String command : List.of("indexversion", "restorestatus")) {
      final NamedList<Object> response = v1Replication(command);
      assertReplicationResponseSucceeded(response);
      assertEquals(command, "status", response.getName(response.size() - 1));
    }
  }

  private static NamedList<Object> v1Replication(String command) throws Exception {
    return v1ReplicationCommand(solrTestRule.getSolrClient(CORE_NAME), command);
  }
}
