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

import java.time.Duration;
import java.util.Map;
import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.request.NodeApi;
import org.apache.solr.client.solrj.request.V2Request;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.common.util.TimeSource;
import org.apache.solr.embedded.JettySolrRunner;
import org.apache.solr.util.TimeOut;
import org.junit.BeforeClass;

/** Shared SolrCloud fixture and node-local command polling for recovery requests. */
public abstract class CoreRecoveryApiTestBase extends SolrCloudTestCase {
  @BeforeClass
  public static void setupCluster() throws Exception {
    configureCluster(2).addConfig("conf", configset("cloud-minimal")).configure();
  }

  protected static void assertRemovedCommand(
      SolrClient client, String coreName, String command, Map<String, String> arguments) {
    final var request =
        new V2Request.Builder("/cores/" + coreName)
            .withMethod(SolrRequest.METHOD.POST)
            .withPayload(Map.of(command, arguments))
            .build();
    final var error = expectThrows(RemoteSolrException.class, () -> request.process(client));
    assertEquals(command, 400, error.code());
  }

  protected static void assertEmptyAsyncIdRejected(JettySolrRunner jetty, SolrRequest<?> request) {
    final var error =
        expectThrows(RemoteSolrException.class, () -> request.process(jetty.getSolrClient()));
    assertEquals(400, error.code());
    assertTrue(error.getMessage(), error.getMessage().contains("async must not be empty"));
    // An empty ID cannot be addressed through the node command status URL.
    final var tracker = jetty.getCoreContainer().getMultiCoreHandler().getCoreAdminAsyncTracker();
    assertNull(tracker.getAsyncRequestForStatus(""));
  }

  protected static void waitForTask(SolrClient client, String id) throws Exception {
    waitForTask(client, id, null);
  }

  protected static void waitForTask(SolrClient client, String id, String expectedFailure)
      throws Exception {
    new TimeOut(Duration.ofSeconds(60), TimeSource.NANO_TIME)
        .waitFor(
            "Task did not finish: " + id,
            () -> {
              try {
                final var status = new NodeApi.GetCommandStatus(id).process(client);
                if ("running".equals(status.status)) return false;
                assertEquals(
                    "Task " + id + ": " + status.response,
                    expectedFailure == null ? "completed" : "failed",
                    status.status);
                if (expectedFailure != null) {
                  assertTrue(
                      "Unexpected task failure: " + status.response,
                      status.response instanceof String message
                          && message.contains(expectedFailure));
                }
                return true;
              } catch (Exception e) {
                throw new AssertionError(e);
              }
            });
  }
}
