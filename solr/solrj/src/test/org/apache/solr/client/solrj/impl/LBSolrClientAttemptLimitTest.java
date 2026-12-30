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

import static org.apache.solr.SolrTestCaseJ4.assumeWorkingMockito;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import org.apache.solr.SolrTestCase;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.SolrServerException;
import org.apache.solr.client.solrj.impl.LBSolrClient.AttemptLimitExceededException;
import org.apache.solr.client.solrj.impl.LBSolrClient.Endpoint;
import org.apache.solr.client.solrj.impl.LBSolrClient.EndpointIterator;
import org.apache.solr.client.solrj.impl.LBSolrClient.Req;
import org.apache.solr.client.solrj.request.CoreAdminRequest;
import org.apache.solr.client.solrj.request.QueryRequest;
import org.apache.solr.client.solrj.request.UpdateRequest;
import org.apache.solr.common.params.CommonParams;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.util.ExecutorUtil;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.common.util.SolrNamedThreadFactory;
import org.junit.Test;

/** Dispatch-count coverage for explicit-endpoint and standalone LB requests. */
public class LBSolrClientAttemptLimitTest extends SolrTestCase {
  private static final int INTERLEAVING_TIMEOUT_SECONDS = 30;

  private static final List<Endpoint> ENDPOINTS =
      List.of(
          new Endpoint("http://one.invalid/solr"),
          new Endpoint("http://two.invalid/solr"),
          new Endpoint("http://three.invalid/solr"));

  @Test
  public void testStandaloneLimitStopsBeforeZombieFallback() {
    try (RecordingClient client = new RecordingClient()) {
      client.markZombie(ENDPOINTS.get(2));
      client.fail(ENDPOINTS.get(0));
      client.fail(ENDPOINTS.get(1));
      AttemptLimitExceededException failure =
          expectThrows(
              AttemptLimitExceededException.class,
              () -> client.request(new QueryRequest(), null, 2));
      assertEquals(ENDPOINTS.subList(0, 2), client.attempted);
      assertExhausted(failure, client, 2);
    }
  }

  @Test
  public void testStandaloneLimitWithAllZombies() {
    try (RecordingClient client = new RecordingClient()) {
      for (Endpoint endpoint : ENDPOINTS) {
        client.markZombie(endpoint);
        client.fail(endpoint);
      }
      AttemptLimitExceededException failure =
          expectThrows(
              AttemptLimitExceededException.class,
              () -> client.request(new QueryRequest(), null, 1));
      assertExhausted(failure, client, 1);
    }
  }

  @Test
  public void testStandaloneSucceedsOnLastPermittedAttempt() throws Exception {
    try (RecordingClient client = firstEndpointPicker(new ArrayList<>())) {
      client.fail(ENDPOINTS.get(0));
      client.fail(ENDPOINTS.get(2));
      assertNotNull(client.request(new QueryRequest(), null, 2));
      assertEquals(ENDPOINTS.subList(0, 2), client.attempted);
    }
  }

  @Test
  public void testStandaloneDoesNotRetryExhaustedLiveSnapshot() {
    try (RecordingClient client = firstEndpointPicker(new ArrayList<>())) {
      client.markZombie(new Endpoint("http://other.invalid/solr"));
      for (Endpoint endpoint : ENDPOINTS) {
        client.fail(endpoint);
      }
      SolrServerException failure =
          expectThrows(
              SolrServerException.class, () -> client.request(new QueryRequest(), null, 5));
      assertFalse(failure instanceof AttemptLimitExceededException);
      assertEquals(ENDPOINTS, client.attempted);
      assertSame(client.failures.get(ENDPOINTS.get(2)), failure.getCause());
    }
  }

  @Test
  public void testStandaloneLimitRequiresAnotherEligibleEndpoint() {
    for (int limit : new int[] {1, 3}) {
      try (RecordingClient client = firstEndpointPicker(new ArrayList<>())) {
        for (Endpoint endpoint : ENDPOINTS) {
          client.fail(endpoint);
        }
        SolrServerException failure =
            expectThrows(
                SolrServerException.class, () -> client.request(new QueryRequest(), null, limit));
        assertEquals(ENDPOINTS.subList(0, limit), client.attempted);
        assertEquals(limit < ENDPOINTS.size(), failure instanceof AttemptLimitExceededException);
        assertSame(client.failures.get(ENDPOINTS.get(limit - 1)), failure.getCause());
      }
    }
  }

  @Test
  public void testEndpointLimitRequiresAnotherEligibleEndpoint() {
    try (RecordingClient client = new RecordingClient()) {
      for (Endpoint endpoint : ENDPOINTS) {
        client.fail(endpoint);
      }
      SolrServerException failure =
          expectThrows(
              SolrServerException.class,
              () -> client.request(new Req(new QueryRequest(), ENDPOINTS, ENDPOINTS.size())));
      assertFalse(failure instanceof AttemptLimitExceededException);
      assertEquals(ENDPOINTS, client.attempted);
      assertSame(client.failures.get(ENDPOINTS.get(2)), failure.getCause());
    }
  }

  @Test
  public void testEmptyEndpointsDoNotExhaustZeroLimit() {
    try (RecordingClient client = new RecordingClient(List.of())) {
      SolrServerException standalone =
          expectThrows(
              SolrServerException.class, () -> client.request(new QueryRequest(), null, 0));
      SolrServerException endpoints =
          expectThrows(
              SolrServerException.class,
              () -> client.request(new Req(new QueryRequest(), List.of(), 0)));
      assertFalse(standalone instanceof AttemptLimitExceededException);
      assertFalse(endpoints instanceof AttemptLimitExceededException);
      assertTrue(client.attempted.isEmpty());
    }
  }

  @Test
  public void testStandaloneInterleavedRequestDoesNotHideHealthyEndpoint() throws Exception {
    for (Integer limit : new Integer[] {3, 2, null}) {
      QueryRequest primaryRequest = new QueryRequest();
      List<Endpoint> primaryAttempts = new ArrayList<>();
      CountDownLatch firstAttemptStarted = new CountDownLatch(1);
      CountDownLatch allowFailure = new CountDownLatch(1);
      try (RecordingClient client =
          new RecordingClient(ENDPOINTS.subList(0, 2)) {
            @Override
            // Distinguish the primary request by identity from the concurrent request.
            @SuppressWarnings("ReferenceEquality")
            protected void beforeResponse(Endpoint endpoint, SolrRequest<?> request)
                throws SolrServerException {
              if (request == primaryRequest) {
                primaryAttempts.add(endpoint);
                if (primaryAttempts.size() == 1) {
                  firstAttemptStarted.countDown();
                  try {
                    assertTrue(
                        "Secondary request did not release the primary attempt",
                        allowFailure.await(INTERLEAVING_TIMEOUT_SECONDS, TimeUnit.SECONDS));
                  } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new SolrServerException(e);
                  }
                }
              }
            }
          }) {
        client.fail(ENDPOINTS.get(0));
        ExecutorService executor =
            ExecutorUtil.newMDCAwareSingleThreadExecutor(
                new SolrNamedThreadFactory("attemptLimitTest"));
        try {
          var primary = executor.submit(() -> client.request(primaryRequest, null, limit));
          assertTrue(
              "Primary request did not reach the first endpoint",
              firstAttemptStarted.await(INTERLEAVING_TIMEOUT_SECONDS, TimeUnit.SECONDS));
          assertNotNull(client.request(new QueryRequest(), null));
          allowFailure.countDown();
          try {
            assertNotNull(primary.get(INTERLEAVING_TIMEOUT_SECONDS, TimeUnit.SECONDS));
          } catch (ExecutionException failure) {
            throw new AssertionError("Primary request failed after " + primaryAttempts, failure);
          }
          assertEquals(ENDPOINTS.subList(0, 2), primaryAttempts);
        } finally {
          allowFailure.countDown();
          executor.shutdownNow();
          assertTrue(executor.awaitTermination(INTERLEAVING_TIMEOUT_SECONDS, TimeUnit.SECONDS));
        }
      }
    }
  }

  @Test
  public void testZeroLimitDoesNotAdvanceRoundRobin() throws Exception {
    try (RecordingClient client = new RecordingClient()) {
      expectThrows(
          AttemptLimitExceededException.class, () -> client.request(new QueryRequest(), null, 0));
      assertNotNull(client.request(new QueryRequest(), null));
      assertEquals(List.of(ENDPOINTS.get(0)), client.attempted);
    }
  }

  @Test
  public void testStandaloneExhaustionDoesNotPickAgain() {
    List<Endpoint> selections = new ArrayList<>();
    try (RecordingClient client = firstEndpointPicker(selections)) {
      client.fail(ENDPOINTS.get(0));
      AttemptLimitExceededException failure =
          expectThrows(
              AttemptLimitExceededException.class,
              () -> client.request(new QueryRequest(), null, 1));
      assertExhausted(failure, client, 1);
      assertEquals(List.of(ENDPOINTS.get(0)), selections);
    }
  }

  @Test
  public void testStandaloneRetryUsesCustomPickerWithUntriedEndpoints() throws Exception {
    for (Integer limit : new Integer[] {3, null, 2}) {
      List<Endpoint> selections = new ArrayList<>();
      try (RecordingClient client = firstEndpointPicker(selections)) {
        client.fail(ENDPOINTS.get(0));
        client.fail(ENDPOINTS.get(1));
        if (limit != null && limit == 2) {
          AttemptLimitExceededException failure =
              expectThrows(
                  AttemptLimitExceededException.class,
                  () -> client.request(new QueryRequest(), null, limit));
          assertExhausted(failure, client, limit);
          assertEquals(ENDPOINTS.subList(0, 2), client.attempted);
        } else {
          assertNotNull(client.request(new QueryRequest(), null, limit));
          assertEquals(ENDPOINTS, client.attempted);
          assertEquals(client.attempted, selections);
        }
      }
    }
  }

  @Test
  public void testStandaloneDuplicateEndpointsAreTriedOnce() {
    List<Endpoint> configured = List.of(ENDPOINTS.get(0), ENDPOINTS.get(0));
    try (RecordingClient client = new RecordingClient(configured)) {
      client.fail(ENDPOINTS.get(0));
      SolrServerException failure =
          expectThrows(SolrServerException.class, () -> client.request(new QueryRequest(), null));
      assertEquals(List.of(ENDPOINTS.get(0)), client.attempted);
      assertSame(client.failures.get(ENDPOINTS.get(0)), failure.getCause());
    }
  }

  @Test
  public void testStandaloneDefaultPickerRemovesFailedEndpoint() throws Exception {
    try (RecordingClient client = new RecordingClient()) {
      client.fail(ENDPOINTS.get(0));
      assertNotNull(client.request(new QueryRequest(), null, 2));
      assertEquals(List.of(ENDPOINTS.get(0), ENDPOINTS.get(2)), client.attempted);
    }
  }

  private static RecordingClient firstEndpointPicker(List<Endpoint> selections) {
    return new RecordingClient() {
      @Override
      protected EndpointWrapper pickServer(EndpointWrapper[] servers, SolrRequest<?> request) {
        selections.add(servers[0].getEndpoint());
        return servers[0];
      }
    };
  }

  @Test
  public void testStandaloneUnboundedRequestCanUseZombieFallback() throws Exception {
    try (RecordingClient client = new RecordingClient()) {
      client.markZombie(ENDPOINTS.get(2));
      client.fail(ENDPOINTS.get(0));
      client.fail(ENDPOINTS.get(1));
      assertNotNull(client.request(new QueryRequest(), null));
      assertEquals(ENDPOINTS, client.attempted);
      assertFalse(client.zombieServers.containsKey(ENDPOINTS.get(2).toString()));
    }
  }

  @Test
  public void testStandaloneLastAttemptCanUsePreviouslyDeadEndpoint() throws Exception {
    List<Endpoint> configured = ENDPOINTS.subList(0, 2);
    try (RecordingClient client = new RecordingClient(configured)) {
      client.markZombie(configured.get(1));
      client.markZombie(ENDPOINTS.get(2));
      client.fail(configured.get(0));
      assertNotNull(client.request(new QueryRequest(), null, 2));
      assertEquals(configured, client.attempted);
      assertFalse(client.zombieServers.containsKey(configured.get(1).toString()));
    }
  }

  @Test
  public void testCoresOnSameNodeHaveSeparateAttempts() throws Exception {
    assumeWorkingMockito();
    String base = "http://one.invalid/solr";
    List<Endpoint> cores = List.of(new Endpoint(base + "/", "a"), new Endpoint(base, "b"));
    for (boolean standalone : new boolean[] {true, false}) {
      QueryRequest query = new QueryRequest();
      HttpSolrClient http = mock(HttpSolrClient.class);
      NamedList<Object> success = new NamedList<>();
      when(http.requestWithBaseUrl(base, query, "a"))
          .thenThrow(new SolrServerException(new IOException("Failed core a")));
      when(http.requestWithBaseUrl(base, query, "b")).thenReturn(success);
      try (RecordingClient client =
          new RecordingClient(cores) {
            @Override
            protected SolrClient getClient(Endpoint endpoint) {
              return http;
            }
          }) {
        if (standalone) {
          assertSame(success, client.request(query, "other", 2));
        } else {
          var response = client.request(new Req(query, cores, 2));
          assertSame(success, response.getResponse());
          assertEquals(base + "/b", response.getServer());
          // The failed core is deferred without spending the next request's only attempt.
          assertSame(success, client.request(new Req(query, cores, 1)).getResponse());
        }
        verify(http).requestWithBaseUrl(base, query, "a");
      }
    }
  }

  @Test
  public void testExpiredDeadlineTakesPrecedenceOverAttemptLimit() throws Exception {
    var params = new ModifiableSolrParams().set(CommonParams.TIME_ALLOWED, 1);
    Req req = new Req(new QueryRequest(params), ENDPOINTS, 1);
    EndpointIterator iterator = new EndpointIterator(req, Map.of());
    assertEquals(ENDPOINTS.get(0), iterator.nextOrError());
    iterator.timeOutTime = System.nanoTime() - 1;
    IOException cause = new IOException("Disconnected");
    SolrServerException failure =
        expectThrows(SolrServerException.class, () -> iterator.nextOrError(cause));
    assertFalse(failure instanceof AttemptLimitExceededException);
    assertTrue(failure.getMessage().contains("processing limits"));
    assertSame(cause, failure.getCause());
  }

  @Test
  public void testEndpointLimitIncludesZombieFallback() {
    try (RecordingClient client = new RecordingClient()) {
      for (Endpoint endpoint : ENDPOINTS) {
        client.markZombie(endpoint);
        client.fail(endpoint);
      }
      AttemptLimitExceededException failure =
          expectThrows(
              AttemptLimitExceededException.class,
              () -> client.request(new Req(new QueryRequest(), ENDPOINTS, 2)));
      assertEquals(ENDPOINTS.subList(0, 2), client.attempted);
      assertExhausted(failure, client, 2);
    }
  }

  @Test
  public void testZombieAllowanceCanStopBeforeTotalLimit() {
    try (RecordingClient client = new RecordingClient()) {
      for (Endpoint endpoint : ENDPOINTS) {
        client.markZombie(endpoint);
        client.fail(endpoint);
      }
      Req req = new Req(new QueryRequest(), ENDPOINTS, 3);
      req.setNumDeadServersToTry(1);
      SolrServerException failure =
          expectThrows(SolrServerException.class, () -> client.request(req));
      assertFalse(failure instanceof AttemptLimitExceededException);
      assertEquals(List.of(ENDPOINTS.get(0)), client.attempted);
      assertSame(client.failures.get(ENDPOINTS.get(0)), failure.getCause());
    }
  }

  @Test
  public void testSkippingZombieDoesNotSpendAttempt() throws Exception {
    try (RecordingClient client = new RecordingClient()) {
      client.markZombie(ENDPOINTS.get(0));
      client.request(new Req(new QueryRequest(), ENDPOINTS, 1));
      assertEquals(List.of(ENDPOINTS.get(1)), client.attempted);
    }
  }

  @Test
  public void testEndpointRequestSucceedsOnLastPermittedAttempt() throws Exception {
    try (RecordingClient client = new RecordingClient()) {
      client.fail(ENDPOINTS.get(0));
      client.request(new Req(new QueryRequest(), ENDPOINTS, 2));
      assertEquals(ENDPOINTS.subList(0, 2), client.attempted);
    }
  }

  @Test
  public void testReusedEndpointRequestGetsFreshAllowance() {
    try (RecordingClient client = new RecordingClient()) {
      for (Endpoint endpoint : ENDPOINTS) {
        client.fail(endpoint);
      }
      Req req = new Req(new QueryRequest(), ENDPOINTS, 2);
      for (int i = 0; i < 2; i++) {
        client.attempted.clear();
        AttemptLimitExceededException failure =
            expectThrows(AttemptLimitExceededException.class, () -> client.request(req));
        assertExhausted(failure, client, 2);
      }
    }
  }

  @Test
  public void testNonPositiveLimitsDispatchNothing() {
    for (int limit : new int[] {0, -1}) {
      List<Endpoint> selections = new ArrayList<>();
      try (RecordingClient client = firstEndpointPicker(selections)) {
        client.markZombie(ENDPOINTS.get(2));
        AttemptLimitExceededException standaloneFailure =
            expectThrows(
                AttemptLimitExceededException.class,
                () -> client.request(new QueryRequest(), null, limit));
        assertEquals(0, standaloneFailure.getAttempts());
        assertEquals(limit, standaloneFailure.getMaxAttempts());
        assertNull(standaloneFailure.getCause());
        AttemptLimitExceededException endpointFailure =
            expectThrows(
                AttemptLimitExceededException.class,
                () -> client.request(new Req(new QueryRequest(), ENDPOINTS, limit)));
        assertEquals(0, endpointFailure.getAttempts());
        assertEquals(limit, endpointFailure.getMaxAttempts());
        assertNull(endpointFailure.getCause());
        assertTrue(selections.isEmpty());
        assertTrue(client.attempted.isEmpty());
      }
    }
  }

  @Test
  public void testAttemptLimitDoesNotMakeUnsafeRequestsRetryable() {
    for (SolrRequest<?> request :
        List.of(new UpdateRequest(), new CoreAdminRequest.RequestRecovery())) {
      try (RecordingClient client = new RecordingClient()) {
        client.fail(ENDPOINTS.get(0));
        SolrServerException failure =
            expectThrows(
                SolrServerException.class, () -> client.request(new Req(request, ENDPOINTS, 3)));
        assertEquals(List.of(ENDPOINTS.get(0)), client.attempted);
        assertSame(client.failures.get(ENDPOINTS.get(0)), failure);
      }
    }
  }

  private static void assertExhausted(
      AttemptLimitExceededException failure, RecordingClient client, int limit) {
    assertEquals(limit, client.attempted.size());
    assertEquals(limit, failure.getAttempts());
    assertEquals(limit, failure.getMaxAttempts());
    assertSame(
        client.failures.get(client.attempted.get(client.attempted.size() - 1)), failure.getCause());
  }

  private static class RecordingClient extends LBSolrClient {
    private final List<Endpoint> attempted = new ArrayList<>();
    private final Map<Endpoint, SolrServerException> failures = new HashMap<>();

    private RecordingClient() {
      this(ENDPOINTS);
    }

    private RecordingClient(List<Endpoint> endpoints) {
      super(endpoints);
    }

    private void fail(Endpoint endpoint) {
      failures.put(
          endpoint, new SolrServerException("Failed " + endpoint, new IOException("Disconnected")));
    }

    private void markZombie(Endpoint endpoint) {
      makeServerAZombie(new EndpointWrapper(endpoint));
    }

    protected void beforeResponse(Endpoint endpoint, SolrRequest<?> request)
        throws SolrServerException {}

    @Override
    protected synchronized void makeServerAZombie(EndpointWrapper wrapper) {
      // Keep health checks out of these deterministic dispatch counts.
      zombieServers.put(wrapper.getEndpoint().toString(), wrapper);
      updateAliveList();
    }

    @Override
    protected SolrClient getClient(Endpoint endpoint) {
      return new SolrClient() {
        @Override
        public NamedList<Object> request(SolrRequest<?> request, String collection)
            throws SolrServerException {
          attempted.add(endpoint);
          beforeResponse(endpoint, request);
          SolrServerException failure = failures.get(endpoint);
          if (failure != null) {
            throw failure;
          }
          return new NamedList<>();
        }

        @Override
        public void close() {}
      };
    }
  }
}
