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

import static org.apache.solr.handler.admin.api.CoreAdminAsyncTestUtil.assertRejectedSyncAndAsync;
import static org.apache.solr.handler.admin.api.CoreAdminAsyncTestUtil.assertRemovedCommand;
import static org.apache.solr.handler.admin.api.CoreAdminAsyncTestUtil.waitForTask;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.CoresApi;
import org.apache.solr.client.solrj.request.GenericSolrRequest;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.common.util.TimeSource;
import org.apache.solr.util.TimeOut;
import org.junit.BeforeClass;
import org.junit.Test;

/** Tests for the v2 {@link RequestCoreRecovery} API and its v1 REQUESTRECOVERY action. */
public class RequestCoreRecoveryAPITest extends SolrCloudTestCase {
  @BeforeClass
  public static void setupCluster() throws Exception {
    configureCluster(1).addConfig("conf", configset("cloud-minimal")).configure();
  }

  @Test
  public void testMissingCore() throws Exception {
    final var client = cluster.getJettySolrRunners().getFirst().getSolrClient();
    final var recovery = new CoresApi.RequestCoreRecovery("missingCore");
    assertRejectedSyncAndAsync(client, recovery, recovery::setAsync, 404, "not found");

    final var legacy =
        new GenericSolrRequest(
            SolrRequest.METHOD.GET,
            "/admin/cores",
            SolrRequest.SolrRequestType.ADMIN,
            params("action", "REQUESTRECOVERY", "core", "missingCore"));
    assertEquals(400, expectThrows(RemoteSolrException.class, () -> legacy.process(client)).code());
  }

  @Test
  public void testRequestRecoveryOnExistingCore() throws Exception {
    final String collection = "v2RequestRecovery";
    CollectionAdminRequest.createCollection(collection, "conf", 1, 1)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(collection, 1, 1);
    final var replica = getCollectionState(collection).getSlice("shard1").getLeader();
    final var jetty = cluster.getReplicaJetty(replica);
    try (var core = jetty.getCoreContainer().getCore(replica.getCoreName())) {
      final var lock = (ReentrantLock) core.getSolrCoreState().getRecoveryLock();
      assertRecoveryDispatched(jetty.getSolrClient(), core.getName(), lock, null);
      assertRecoveryDispatched(
          jetty.getSolrClient(), core.getName(), lock, "recovery-" + random().nextLong());
    }
    assertRemovedCommand(
        jetty.getSolrClient(), replica.getCoreName(), "request-recovery", Map.of());
  }

  private static void assertRecoveryDispatched(
      SolrClient client, String coreName, ReentrantLock lock, String asyncId) throws Exception {
    final var recovery = new CoresApi.RequestCoreRecovery(coreName);
    if (asyncId != null) recovery.setAsync(asyncId);

    // Hold this core's recovery lock so even a fast worker stays observable. The command
    // should complete while DefaultSolrCoreState's background recovery is still waiting.
    assertTrue("Recovery lock is busy", lock.tryLock(30, TimeUnit.SECONDS));
    try {
      assertFalse("Unexpected recovery already waiting", lock.hasQueuedThreads());
      assertEquals(asyncId, recovery.process(client).requestId);
      if (asyncId != null) waitForTask(client, asyncId);
      new TimeOut(Duration.ofSeconds(30), TimeSource.NANO_TIME)
          .waitFor("No recovery queued for " + coreName, lock::hasQueuedThreads);
    } finally {
      lock.unlock();
    }

    // Let the worker leave the critical section before the next request or cluster teardown.
    new TimeOut(Duration.ofSeconds(30), TimeSource.NANO_TIME)
        .waitFor(
            "Recovery still running for " + coreName,
            () -> !lock.hasQueuedThreads() && !lock.isLocked());
  }
}
