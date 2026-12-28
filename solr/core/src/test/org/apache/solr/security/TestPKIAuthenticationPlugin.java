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
package org.apache.solr.security;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.metrics.LongCounter;
import io.opentelemetry.api.metrics.LongHistogram;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletRequest;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.security.Principal;
import java.security.PublicKey;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.client.solrj.impl.HttpSolrClient;
import org.apache.solr.cloud.ZkController;
import org.apache.solr.common.cloud.ClusterState;
import org.apache.solr.common.cloud.SolrZkClient;
import org.apache.solr.common.cloud.ZkStateReader;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.common.util.Utils;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.metrics.SolrMetricsContext;
import org.apache.solr.request.SolrQueryRequestBase;
import org.apache.solr.request.SolrRequestInfo;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.solr.util.CryptoKeys;
import org.eclipse.jetty.http.HttpHeader;
import org.junit.Test;
import org.mockito.ArgumentMatchers;

public class TestPKIAuthenticationPlugin extends SolrTestCaseJ4 {

  private static class MockPKIAuthenticationPlugin extends PKIAuthenticationPlugin {
    SolrRequestInfo solrRequestInfo;

    final PublicKey myKey;

    public MockPKIAuthenticationPlugin(String node) {
      super(null, node, new PublicKeyHandler());
      myKey = CryptoKeys.deserializeX509PublicKey(getPublicKey());
    }

    @Override
    SolrRequestInfo getRequestInfo() {
      return solrRequestInfo;
    }

    @Override
    PublicKey fetchPublicKeyFromRemote(String ignored) {
      return myKey;
    }

    @Override
    boolean isSolrThread() {
      return true;
    }
  }

  final AtomicReference<Principal> principal = new AtomicReference<>();
  final AtomicReference<String> headerValue = new AtomicReference<>();
  final AtomicReference<ServletRequest> wrappedRequestByFilter = new AtomicReference<>();

  final FilterChain filterChain =
      (servletRequest, servletResponse) -> wrappedRequestByFilter.set(servletRequest);
  final String nodeName = "node_x_233";

  final SolrQueryRequestBase solrQueryRequestBase =
      new SolrQueryRequestBase(null, new ModifiableSolrParams());

  String headerKey;
  HttpServletRequest mockReq;
  MockPKIAuthenticationPlugin mock;
  Map<String, String> headers;

  @Override
  public void setUp() throws Exception {
    super.setUp();
    assumeWorkingMockito();

    principal.set(null);
    headerValue.set(null);
    wrappedRequestByFilter.set(null);

    headerKey = PKIAuthenticationPlugin.HEADER_V2;

    mockReq = createMockRequest(headerValue);
    mock = new MockPKIAuthenticationPlugin(nodeName);
    mockMetrics(mock);
    headers = new HashMap<>();
  }

  private static void mockMetrics(MockPKIAuthenticationPlugin mock) {
    SolrMetricsContext smcMock = mock(SolrMetricsContext.class);
    when(smcMock.getChildContext(any())).thenReturn(smcMock);
    LongCounter longCounterMock = mock(LongCounter.class);
    LongHistogram longHistogramMock = mock(LongHistogram.class);
    when(smcMock.longCounter(any(), any())).thenReturn(longCounterMock);
    when(smcMock.longHistogram(any(), any(), any())).thenReturn(longHistogramMock);
    mock.initializeMetrics(smcMock, Attributes.empty());
  }

  @Override
  public void tearDown() throws Exception {
    if (mock != null) {
      mock.close();
    }
    super.tearDown();
  }

  public void testBasicRequest() throws Exception {
    String username = "solr user"; // with spaces
    solrQueryRequestBase.setUserPrincipalName(username);
    mock.solrRequestInfo = new SolrRequestInfo(solrQueryRequestBase, new SolrQueryResponse());
    mockSetHeaderOnRequest();
    headerValue.set(headers.get(headerKey));
    assertNotNull(headerValue.get());
    assertTrue(headerValue.get().startsWith(nodeName));
    assertTrue(mock.authenticate(mockReq, null, filterChain));

    assertNotNull(wrappedRequestByFilter.get());
    assertNotNull(((HttpServletRequest) wrappedRequestByFilter.get()).getUserPrincipal());
    assertEquals(
        username, ((HttpServletRequest) wrappedRequestByFilter.get()).getUserPrincipal().getName());
  }

  private void mockSetHeaderOnRequest() {
    mock.setHeader((k, v) -> headers.put(k, v));
  }

  public void testSuperUser() throws Exception {
    // Simulate the restart of a node, this will return a different key on subsequent invocations.
    // Create it in advance because it can take some time and should be done before header is set
    MockPKIAuthenticationPlugin mock1 =
        new MockPKIAuthenticationPlugin(nodeName) {
          boolean firstCall = true;

          @Override
          PublicKey fetchPublicKeyFromRemote(String ignored) {
            try {
              return firstCall ? myKey : mock.myKey;
            } finally {
              firstCall = false;
            }
          }
        };
    mockMetrics(mock1);

    // Setup regular superuser request
    mock.solrRequestInfo = null;
    mockSetHeaderOnRequest();
    headerValue.set(headers.get(headerKey));
    assertNotNull(headerValue.get());
    assertTrue(headerValue.get().startsWith(nodeName));

    assertTrue(mock.authenticate(mockReq, null, filterChain));
    assertNotNull(wrappedRequestByFilter.get());
    assertEquals(
        "$", ((HttpServletRequest) wrappedRequestByFilter.get()).getUserPrincipal().getName());

    // With the simulated restart
    assertTrue(mock1.authenticate(mockReq, null, filterChain));
    assertNotNull(wrappedRequestByFilter.get());
    assertEquals(
        "$", ((HttpServletRequest) wrappedRequestByFilter.get()).getUserPrincipal().getName());
    mock1.close();
  }

  @Test
  public void testLegacyV1HeaderRejected() throws Exception {
    // A request with only the legacy SolrAuth (v1) header and no SolrAuthV2 header should be
    // rejected, since PKI v1 support has been removed. Verify that the plugin never even consults
    // the SolrAuth header — the rejection must be due to the absence of SolrAuthV2, not due to
    // the v1 token being malformed.
    HttpServletRequest legacyReq = mock(HttpServletRequest.class);
    when(legacyReq.getHeader(PKIAuthenticationPlugin.HEADER_V2)).thenReturn(null);
    when(legacyReq.getRequestURI()).thenReturn("/collection1/select");

    HttpServletResponse response = mock(HttpServletResponse.class);
    assertFalse(
        "Should have rejected request with only a legacy v1 SolrAuth header",
        mock.authenticate(legacyReq, response, filterChain));

    verify(legacyReq, never()).getHeader("SolrAuth");
    verify(response)
        .setHeader(HttpHeader.WWW_AUTHENTICATE.asString(), PKIAuthenticationPlugin.HEADER_V2);
    verify(response).sendError(ArgumentMatchers.eq(401), anyString());

    assertNull(
        "Should not have proceeded after authentication failure", wrappedRequestByFilter.get());
  }

  @Test
  public void testMalformedV2HeaderSignatureRejected() throws Exception {
    headerValue.set(nodeName + " someuser 1234567890 not_base64!!!");

    HttpServletResponse response = mock(HttpServletResponse.class);
    assertFalse(
        "Should have rejected request with a non-base64 signature",
        mock.authenticate(mockReq, response, filterChain));

    verify(response)
        .setHeader(HttpHeader.WWW_AUTHENTICATE.asString(), PKIAuthenticationPlugin.HEADER_V2);
    verify(response).sendError(ArgumentMatchers.eq(401), anyString());

    assertNull(
        "Should not have proceeded after authentication failure", wrappedRequestByFilter.get());
  }

  private static final String LIVE_NODE = "127.0.0.1:8983_solr";
  private static final String LIVE_NODE_PATH = ZkStateReader.LIVE_NODES_ZKNODE + "/" + LIVE_NODE;

  private CoreContainer mockCores(SolrZkClient zkClient, HttpSolrClient httpClient) {
    CoreContainer cores = mock(CoreContainer.class);
    ZkController zkController = mock(ZkController.class);
    ZkStateReader zkStateReader = mock(ZkStateReader.class);
    ClusterState clusterState = mock(ClusterState.class);
    when(cores.getZkController()).thenReturn(zkController);
    when(cores.getDefaultHttpSolrClient()).thenReturn(httpClient);
    when(zkController.getZkClient()).thenReturn(zkClient);
    when(zkController.getZkStateReader()).thenReturn(zkStateReader);
    when(zkStateReader.getClusterState()).thenReturn(clusterState);
    when(zkStateReader.getBaseUrlForNodeName(LIVE_NODE)).thenReturn("http://127.0.0.1:8983/solr");
    when(clusterState.getLiveNodes()).thenReturn(Set.of(LIVE_NODE));
    return cores;
  }

  @Test
  public void testFetchPublicKeyFromLiveNode() throws Exception {
    CryptoKeys.RSAKeyPair remoteKeyPair = new CryptoKeys.RSAKeyPair();
    SolrZkClient zkClient = mock(SolrZkClient.class);
    when(zkClient.getData(LIVE_NODE_PATH, null, null))
        .thenReturn(
            Utils.toJSON(
                Map.of(ZkStateReader.LIVE_NODE_PUBLIC_KEY, remoteKeyPair.getPublicKeyStr())));
    HttpSolrClient httpClient = mock(HttpSolrClient.class);

    try (PKIAuthenticationPlugin plugin =
        new PKIAuthenticationPlugin(
            mockCores(zkClient, httpClient), nodeName, new PublicKeyHandler())) {
      assertEquals(remoteKeyPair.getPublicKey(), plugin.fetchPublicKeyFromRemote(LIVE_NODE));
    }
    verify(httpClient, never()).requestWithBaseUrl(any(), any(), any());
  }

  @Test
  public void testFetchPublicKeyOverHttpWhenNotPublished() throws Exception {
    CryptoKeys.RSAKeyPair remoteKeyPair = new CryptoKeys.RSAKeyPair();
    SolrZkClient zkClient = mock(SolrZkClient.class);
    when(zkClient.getData(LIVE_NODE_PATH, null, null))
        .thenReturn(Utils.toJSON(Map.of(ZkStateReader.LIVE_NODE_SOLR_VERSION, "9.10.0")));
    HttpSolrClient httpClient = mock(HttpSolrClient.class);
    NamedList<Object> response = new NamedList<>();
    response.add("key", remoteKeyPair.getPublicKeyStr());
    when(httpClient.requestWithBaseUrl(any(), any(), any())).thenReturn(response);

    try (PKIAuthenticationPlugin plugin =
        new PKIAuthenticationPlugin(
            mockCores(zkClient, httpClient), nodeName, new PublicKeyHandler())) {
      assertEquals(remoteKeyPair.getPublicKey(), plugin.fetchPublicKeyFromRemote(LIVE_NODE));
    }
  }

  @Test
  public void testInvalidLiveNodeKeyDoesNotFallBackToHttp() throws Exception {
    SolrZkClient zkClient = mock(SolrZkClient.class);
    when(zkClient.getData(LIVE_NODE_PATH, null, null))
        .thenReturn(Utils.toJSON(Map.of(ZkStateReader.LIVE_NODE_PUBLIC_KEY, "not-a-key")));
    HttpSolrClient httpClient = mock(HttpSolrClient.class);

    try (PKIAuthenticationPlugin plugin =
        new PKIAuthenticationPlugin(
            mockCores(zkClient, httpClient), nodeName, new PublicKeyHandler())) {
      assertNull(plugin.fetchPublicKeyFromRemote(LIVE_NODE));
    }
    verify(httpClient, never()).requestWithBaseUrl(any(), any(), any());
  }

  @Test
  public void testNoFetchForNodeNotInLiveNodes() throws Exception {
    SolrZkClient zkClient = mock(SolrZkClient.class);
    HttpSolrClient httpClient = mock(HttpSolrClient.class);

    try (PKIAuthenticationPlugin plugin =
        new PKIAuthenticationPlugin(
            mockCores(zkClient, httpClient), nodeName, new PublicKeyHandler())) {
      assertNull(plugin.fetchPublicKeyFromRemote("../security.json"));
    }
    verify(zkClient, never()).getData(any(), any(), any());
    verify(httpClient, never()).requestWithBaseUrl(any(), any(), any());
  }

  private HttpServletRequest createMockRequest(final AtomicReference<String> headerValue) {
    HttpServletRequest mockReq = mock(HttpServletRequest.class);
    when(mockReq.getHeader(any(String.class)))
        .then(
            invocation -> {
              if (headerKey.equals(invocation.getArgument(0))) {
                return headerValue.get();
              } else return null;
            });
    when(mockReq.getRequestURI()).thenReturn("/collection1/select");
    return mockReq;
  }
}
