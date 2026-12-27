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
package org.apache.solr.client.solrj.impl;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import org.apache.solr.client.solrj.SolrQuery;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.util.TimeSource;
import org.apache.solr.util.LogListener;
import org.apache.solr.util.TimeOut;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * Tests that a {@link CloudSolrClient} using the ZooKeeper cluster state provider keeps routing on
 * its last known collection state while ZooKeeper is down.
 */
public class CloudSolrClientZkOutageTest extends SolrCloudTestCase {

  private static final String COLLECTION = "zkOutage";
  private static final int ZK_TIMEOUT_MS = 1000;
  private static final int STATE_TTL_SECONDS = 1;
  private static final long EXPIRY_WAIT_SECONDS = 10L * STATE_TTL_SECONDS;
  private static int numDocs;

  @BeforeClass
  public static void setupCluster() throws Exception {
    configureCluster(1)
        .addConfig("conf", getFile("solrj/solr/configsets/streaming/conf").toPath())
        .configure();
    CollectionAdminRequest.createCollection(COLLECTION, "conf", 1, 1)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(COLLECTION, 1, 1);

    numDocs = atLeast(10);
    List<SolrInputDocument> docs = new ArrayList<>(numDocs);
    for (int i = 0; i < numDocs; i++) {
      docs.add(new SolrInputDocument("id", Integer.toString(i)));
    }
    cluster.getSolrClient().add(COLLECTION, docs);
    cluster.getSolrClient().commit(COLLECTION);
  }

  @Test
  public void testQueriesUseLastKnownStateWhileZkIsDown() throws Exception {
    try (CloudHttp2SolrClient client =
        new CloudSolrClient.Builder(List.of(cluster.getZkServer().getZkAddress()), Optional.empty())
            .withCollectionCacheTtl(STATE_TTL_SECONDS, TimeUnit.SECONDS)
            .withZkConnectTimeout(ZK_TIMEOUT_MS, TimeUnit.MILLISECONDS)
            .withZkClientTimeout(ZK_TIMEOUT_MS, TimeUnit.MILLISECONDS)
            .build()) {
      assertEquals(numDocs, numFound(client));
      CloudSolrClient.ExpiringCachedDocCollection loaded =
          client.collectionStateCache.peek(COLLECTION);
      assertNotNull(loaded);

      // ZooKeeper stays down for the rest of the suite, as there is only this one test.
      cluster.getZkServer().shutdown();
      new TimeOut(EXPIRY_WAIT_SECONDS, TimeUnit.SECONDS, TimeSource.NANO_TIME)
          .waitFor(
              "cached collection state did not expire",
              () -> loaded.isExpired(client.collectionStateCache.timeToLiveMs));

      try (LogListener warnings =
          LogListener.warn(CloudSolrClient.class).substring("Using the last known state")) {
        assertEquals(numDocs, numFound(client));
        assertTrue("Expected the fallback to be logged", warnings.getCount() > 0);
        warnings.clearQueue();
      }
      assertSame(loaded.cached, client.collectionStateCache.peek(COLLECTION).cached);
    }
  }

  private static long numFound(CloudSolrClient client) throws Exception {
    return client.query(COLLECTION, new SolrQuery("*:*")).getResults().getNumFound();
  }
}
