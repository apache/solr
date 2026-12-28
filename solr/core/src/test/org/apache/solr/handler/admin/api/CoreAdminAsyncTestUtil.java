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

import static org.apache.solr.SolrTestCaseJ4.expectThrows;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

import java.time.Duration;
import java.util.Map;
import java.util.function.Consumer;
import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.request.NodeApi;
import org.apache.solr.client.solrj.request.V2Request;
import org.apache.solr.common.util.TimeSource;
import org.apache.solr.util.TimeOut;

/** Helpers for tests of core admin APIs that support the {@code async} parameter. */
final class CoreAdminAsyncTestUtil {
  private CoreAdminAsyncTestUtil() {}

  /** Waits for a node-local async task to complete, failing if it fails. */
  static void waitForTask(SolrClient nodeClient, String id) throws Exception {
    new TimeOut(Duration.ofSeconds(60), TimeSource.NANO_TIME)
        .waitFor(
            "Task did not complete: " + id,
            () -> {
              try {
                final var status = new NodeApi.GetCommandStatus(id).process(nodeClient);
                assertNotEquals("failed", status.status);
                return "completed".equals(status.status);
              } catch (Exception e) {
                throw new AssertionError(e);
              }
            });
  }

  /**
   * Asserts the request fails with the given status and message both synchronously and
   * asynchronously, and that the async attempt leaves no task behind.
   */
  static void assertRejectedSyncAndAsync(
      SolrClient nodeClient,
      SolrRequest<?> request,
      Consumer<String> setAsync,
      int status,
      String messagePart)
      throws Exception {
    setAsync.accept(null);
    final var error = expectThrows(RemoteSolrException.class, () -> request.process(nodeClient));
    assertEquals(status, error.code());
    assertTrue(error.getMessage(), error.getMessage().contains(messagePart));

    final String id = "rejected-" + System.nanoTime();
    setAsync.accept(id);
    final var asyncError =
        expectThrows(RemoteSolrException.class, () -> request.process(nodeClient));
    assertEquals(status, asyncError.code());
    assertEquals("notfound", new NodeApi.GetCommandStatus(id).process(nodeClient).status);
    setAsync.accept(null);
  }

  /** Asserts that an old command-style v2 request at {@code POST /cores/{coreName}} is gone. */
  static void assertRemovedCommand(
      SolrClient client, String coreName, String command, Map<String, String> arguments) {
    final var request =
        new V2Request.Builder("/cores/" + coreName)
            .withMethod(SolrRequest.METHOD.POST)
            .withPayload(Map.of(command, arguments))
            .build();
    final var error = expectThrows(RemoteSolrException.class, () -> request.process(client));
    // No command API remains at POST /cores/{coreName}.
    assertEquals(command, 405, error.code());
  }
}
