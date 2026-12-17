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

import org.apache.solr.client.solrj.request.ZookeeperStatusApi;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * Tests the v2 {@code GET /api/cluster/zookeeper/status} API when no ZooKeeper is answering. An
 * unhealthy ensemble is reported in the response body, still with HTTP 200, so callers can see why.
 */
public class ZookeeperStatusAPIFailureTest extends SolrCloudTestCase {

  @BeforeClass
  public static void setupCluster() throws Exception {
    configureCluster(1).addConfig("conf", configset("cloud-minimal")).configure();
    cluster.getZkServer().shutdown();
  }

  @Test
  public void testStatusAfterZkShutdown() throws Exception {
    final var response =
        new ZookeeperStatusApi.GetZooKeeperStatus()
            .process(cluster.getJettySolrRunner(0).getSolrClient());

    assertNull(response.error);
    assertEquals("red", response.health);
    assertEquals("standalone", response.mode);
    assertEquals(1, response.details.size());
    assertEquals(Boolean.FALSE, response.details.get(0).ok);
  }
}
