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

import static org.apache.solr.common.cloud.ZkStateReader.CORE_NAME_PROP;

import java.util.concurrent.TimeUnit;
import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.CoresApi;
import org.apache.solr.client.solrj.request.GenericSolrRequest;
import org.apache.solr.client.solrj.request.NodeApi;
import org.apache.solr.update.DefaultSolrCoreState;
import org.apache.solr.util.LogListener;
import org.junit.Test;

public class RequestCoreRecoveryAPITest extends CoreRecoveryApiTestBase {
  @Test
  public void testMissingCore() throws Exception {
    final var client = cluster.getJettySolrRunners().getFirst().getSolrClient();
    final var recovery = new CoresApi.RequestCoreRecovery("missingCore");
    final var error = expectThrows(RemoteSolrException.class, () -> recovery.process(client));
    assertEquals(404, error.code());
    assertTrue(error.getMessage(), error.getMessage().contains("Unable to locate core"));

    final String id = "missing-recovery-" + random().nextLong();
    recovery.setAsync(id);
    assertEquals(
        404, expectThrows(RemoteSolrException.class, () -> recovery.process(client)).code());
    assertEquals("notfound", new NodeApi.GetCommandStatus(id).process(client).status);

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
    final var client = cluster.getReplicaJetty(replica).getSolrClient();
    final var recovery = new CoresApi.RequestCoreRecovery(replica.getCoreName());
    try (var recoveryLog =
        LogListener.info(DefaultSolrCoreState.class).substring("Running recovery")) {
      assertNull(recovery.process(client).requestId);
      final var event = recoveryLog.getQueue().poll(30, TimeUnit.SECONDS);
      assertNotNull("Recovery worker did not start", event);
      assertEquals(replica.getCoreName(), event.getContextData().getValue(CORE_NAME_PROP));
    }

    // Task completion acknowledges the request, independent of background recovery.
    final String id = "recovery-" + random().nextLong();
    recovery.setAsync(id);
    assertEquals(id, recovery.process(client).requestId);
    waitForTask(client, id);
  }
}
