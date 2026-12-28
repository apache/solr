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
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Principal;
import java.security.PublicKey;
import java.security.Signature;
import java.security.interfaces.RSAKey;
import java.time.Instant;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.core.CloudConfig;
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

    PublicKey myKey;

    public MockPKIAuthenticationPlugin(String node) {
      this(node, new PublicKeyHandler());
    }

    public MockPKIAuthenticationPlugin(String node, PublicKeyHandler publicKeyHandler) {
      super(null, node, publicKeyHandler);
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
  final Map<String, String> extraRequestHeaders = new HashMap<>();

  @Override
  public void setUp() throws Exception {
    super.setUp();
    assumeWorkingMockito();

    principal.set(null);
    headerValue.set(null);
    wrappedRequestByFilter.set(null);

    headerKey = PKIAuthenticationPlugin.HEADER_V2;

    mockReq = createMockRequest(headerValue);
    System.setProperty(PKISignatureProfile.SEND_PROFILES_PROP, "v2,rsa-sha384");
    mock = new MockPKIAuthenticationPlugin(nodeName);
    System.clearProperty(PKISignatureProfile.SEND_PROFILES_PROP);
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

  public void testV3Request() throws Exception {
    String username = "solr user"; // with spaces
    solrQueryRequestBase.setUserPrincipalName(username);
    mock.solrRequestInfo = new SolrRequestInfo(solrQueryRequestBase, new SolrQueryResponse());
    mockSetHeaderOnRequest();
    headerKey = PKIAuthenticationPlugin.HEADER_V3;
    headerValue.set(headers.get(headerKey));
    assertNotNull(headerValue.get());
    assertTrue(headerValue.get().startsWith("rsa-sha384 " + nodeName + " "));
    assertTrue(mock.authenticate(mockReq, null, filterChain));
    assertEquals(
        username, ((HttpServletRequest) wrappedRequestByFilter.get()).getUserPrincipal().getName());
  }

  public void testDefaultProfiles() throws Exception {
    mock.solrRequestInfo = null;
    try (MockPKIAuthenticationPlugin defaults = new MockPKIAuthenticationPlugin(nodeName)) {
      mockMetrics(defaults);
      defaults.myKey = mock.myKey;
      Map<String, String> sent = new HashMap<>();
      defaults.setHeader(sent::put);
      assertEquals(Set.of(PKIAuthenticationPlugin.HEADER_V2), sent.keySet());

      mockSetHeaderOnRequest();
      headerKey = PKIAuthenticationPlugin.HEADER_V3;
      headerValue.set(headers.get(headerKey));
      assertTrue(defaults.authenticate(mockReq, null, filterChain));
    }
  }

  public void testUserNameInHeader() throws Exception {
    // A request that Solr itself originates is sent as the node
    solrQueryRequestBase.setUserPrincipalName(PKIAuthenticationPlugin.NODE_IS_USER);
    mock.solrRequestInfo = new SolrRequestInfo(solrQueryRequestBase, new SolrQueryResponse());
    mockSetHeaderOnRequest();
    headerValue.set(headers.get(headerKey));
    assertTrue(mock.authenticate(mockReq, null, filterChain));
    assertFalse(mock.needsAuthorization((HttpServletRequest) wrappedRequestByFilter.get()));

    // Names that cannot be represented in the header are not sent
    for (String name : List.of("", " ", "solr\nuser", PKIAuthenticationPlugin.NODE_IS_USER)) {
      HttpServletRequest userReq = mock(HttpServletRequest.class);
      when(userReq.getUserPrincipal()).thenReturn(new SimplePrincipal(name));
      mock.solrRequestInfo = new SolrRequestInfo(userReq, new SolrQueryResponse());
      headers.clear();
      mockSetHeaderOnRequest();
      assertTrue(name, headers.isEmpty());
    }
  }

  public void testV3PreferredOverV2() throws Exception {
    mock.solrRequestInfo = null;
    mockSetHeaderOnRequest();
    String v2Token = headers.get(PKIAuthenticationPlugin.HEADER_V2);
    String v3Token = headers.get(PKIAuthenticationPlugin.HEADER_V3);
    headerKey = PKIAuthenticationPlugin.HEADER_V3;

    // A valid v3 header is used, the invalid v2 header is never looked at
    headerValue.set(v3Token);
    extraRequestHeaders.put(PKIAuthenticationPlugin.HEADER_V2, nodeName + " $ 1 AAAA");
    assertTrue(mock.authenticate(mockReq, null, filterChain));
    assertNotNull(wrappedRequestByFilter.get());

    // An invalid v3 header is not downgraded to the valid v2 header
    wrappedRequestByFilter.set(null);
    headerValue.set(v3Token.substring(0, v3Token.lastIndexOf(' ')) + " AAAA");
    extraRequestHeaders.put(PKIAuthenticationPlugin.HEADER_V2, v2Token);
    HttpServletResponse response = mock(HttpServletResponse.class);
    assertFalse(mock.authenticate(mockReq, response, filterChain));
    verify(response).sendError(ArgumentMatchers.eq(401), anyString());
    assertNull(wrappedRequestByFilter.get());

    // A v3 header with a profile that is not accepted is ignored in favor of v2
    System.setProperty(PKISignatureProfile.ACCEPT_PROFILES_PROP, "v2");
    try (MockPKIAuthenticationPlugin legacy = new MockPKIAuthenticationPlugin(nodeName)) {
      System.clearProperty(PKISignatureProfile.ACCEPT_PROFILES_PROP);
      mockMetrics(legacy);
      legacy.myKey = mock.myKey;
      assertTrue(legacy.authenticate(mockReq, null, filterChain));
      assertNotNull(wrappedRequestByFilter.get());
    }
  }

  public void testV3HeaderWithOtherProfileRejected() throws Exception {
    mock.solrRequestInfo = null;
    mockSetHeaderOnRequest();
    headerKey = PKIAuthenticationPlugin.HEADER_V3;

    // The v2 token is not valid as a v3 header, and the profile is part of the signed data
    String v2Token = headers.get(PKIAuthenticationPlugin.HEADER_V2);
    String v3Token = headers.get(PKIAuthenticationPlugin.HEADER_V3);
    for (String header :
        List.of(
            "v2 " + v2Token,
            "rsa-sha384 " + v2Token,
            "unknown " + v3Token.substring(v3Token.indexOf(' ') + 1),
            "rsa-sha384",
            "rsa-sha384 " + nodeName)) {
      headerValue.set(header);
      HttpServletResponse response = mock(HttpServletResponse.class);
      assertFalse(header, mock.authenticate(mockReq, response, filterChain));
      verify(response).sendError(ArgumentMatchers.eq(401), anyString());
    }
    assertNull(wrappedRequestByFilter.get());
  }

  public void testAcceptProfiles() throws Exception {
    mock.solrRequestInfo = null;
    mockSetHeaderOnRequest();

    System.setProperty(PKISignatureProfile.ACCEPT_PROFILES_PROP, "rsa-sha384");
    MockPKIAuthenticationPlugin strict = new MockPKIAuthenticationPlugin(nodeName);
    System.setProperty(PKISignatureProfile.ACCEPT_PROFILES_PROP, "v2");
    MockPKIAuthenticationPlugin legacy = new MockPKIAuthenticationPlugin(nodeName);
    System.clearProperty(PKISignatureProfile.ACCEPT_PROFILES_PROP);
    for (MockPKIAuthenticationPlugin plugin : List.of(strict, legacy)) {
      mockMetrics(plugin);
      plugin.myKey = mock.myKey;
    }

    headerValue.set(headers.get(PKIAuthenticationPlugin.HEADER_V2));
    assertTrue(legacy.authenticate(mockReq, null, filterChain));
    HttpServletResponse response = mock(HttpServletResponse.class);
    assertFalse(strict.authenticate(mockReq, response, filterChain));
    verify(response)
        .setHeader(HttpHeader.WWW_AUTHENTICATE.asString(), PKIAuthenticationPlugin.HEADER_V3);

    headerKey = PKIAuthenticationPlugin.HEADER_V3;
    headerValue.set(headers.get(PKIAuthenticationPlugin.HEADER_V3));
    assertTrue(strict.authenticate(mockReq, null, filterChain));
    response = mock(HttpServletResponse.class);
    assertFalse(legacy.authenticate(mockReq, response, filterChain));
    verify(response)
        .setHeader(HttpHeader.WWW_AUTHENTICATE.asString(), PKIAuthenticationPlugin.HEADER_V2);

    strict.close();
    legacy.close();
  }

  public void testSendProfiles() throws Exception {
    System.setProperty(PKISignatureProfile.SEND_PROFILES_PROP, "rsa-sha384");
    try (MockPKIAuthenticationPlugin strict = new MockPKIAuthenticationPlugin(nodeName)) {
      strict.setHeader((k, v) -> headers.put(k, v));
      assertEquals(Set.of(PKIAuthenticationPlugin.HEADER_V3), headers.keySet());
    }

    System.setProperty(PKISignatureProfile.SEND_PROFILES_PROP, "v2,nosuchprofile");
    SolrException e =
        expectThrows(SolrException.class, () -> new MockPKIAuthenticationPlugin(nodeName));
    assertTrue(e.getMessage(), e.getMessage().contains("nosuchprofile"));
    System.clearProperty(PKISignatureProfile.SEND_PROFILES_PROP);
  }

  public void testProfileSkippedWhenKeyTooShort() throws Exception {
    KeyPair keyPair = shortKeyPair();
    Path dir = createTempDir();
    Path privateKey = dir.resolve("priv.pem");
    Path publicKey = dir.resolve("pub.der");
    Files.writeString(
        privateKey, Base64.getMimeEncoder().encodeToString(keyPair.getPrivate().getEncoded()));
    Files.write(publicKey, keyPair.getPublic().getEncoded());
    CloudConfig cloudConfig =
        new CloudConfig.CloudConfigBuilder("localhost", 8983)
            .setPkiHandlerPrivateKeyPath(privateKey.toUri().toString())
            .setPkiHandlerPublicKeyPath(publicKey.toUri().toString())
            .build();
    PublicKeyHandler shortKey = new PublicKeyHandler(new SolrNodeKeyPair(cloudConfig));
    System.setProperty(PKISignatureProfile.SEND_PROFILES_PROP, "v2,rsa-sha384");
    try (MockPKIAuthenticationPlugin plugin = new MockPKIAuthenticationPlugin(nodeName, shortKey)) {
      plugin.setHeader((k, v) -> headers.put(k, v));
      assertEquals(Set.of(PKIAuthenticationPlugin.HEADER_V2), headers.keySet());
    }

    System.setProperty(PKISignatureProfile.SEND_PROFILES_PROP, "rsa-sha384");
    try {
      expectThrows(SolrException.class, () -> new MockPKIAuthenticationPlugin(nodeName, shortKey));
    } finally {
      System.clearProperty(PKISignatureProfile.SEND_PROFILES_PROP);
    }
    assertFalse(PKISignatureProfile.RSA_SHA384.supportsKey(keyPair.getPublic()));
    assertTrue(PKISignatureProfile.V2.supportsKey(keyPair.getPublic()));
  }

  public void testShortKeyRejectedOnReceive() throws Exception {
    KeyPair keyPair = shortKeyPair();
    mock.myKey = keyPair.getPublic();
    String data = nodeName + " $ " + Instant.now().toEpochMilli();

    // A correctly signed rsa-sha384 header from a short key is rejected
    headerKey = PKIAuthenticationPlugin.HEADER_V3;
    headerValue.set(sign(PKISignatureProfile.RSA_SHA384, "rsa-sha384 " + data, keyPair));
    HttpServletResponse response = mock(HttpServletResponse.class);
    assertFalse(mock.authenticate(mockReq, response, filterChain));
    verify(response).sendError(ArgumentMatchers.eq(401), anyString());
    assertNull(wrappedRequestByFilter.get());

    // The same key is still accepted for v2
    headerKey = PKIAuthenticationPlugin.HEADER_V2;
    headerValue.set(sign(PKISignatureProfile.V2, data, keyPair));
    assertTrue(mock.authenticate(mockReq, null, filterChain));
    assertNotNull(wrappedRequestByFilter.get());
  }

  /** 1024 bits can sign SHA-384 but is below the rsa-sha384 profile minimum */
  private static KeyPair shortKeyPair() throws Exception {
    KeyPairGenerator keyGen = KeyPairGenerator.getInstance("RSA");
    keyGen.initialize(1024);
    return keyGen.genKeyPair();
  }

  private static String sign(PKISignatureProfile profile, String signedData, KeyPair keyPair)
      throws Exception {
    Signature signature = Signature.getInstance(profile.getAlgorithm());
    signature.initSign(keyPair.getPrivate());
    signature.update(signedData.getBytes(StandardCharsets.UTF_8));
    return signedData + " " + Base64.getEncoder().encodeToString(signature.sign());
  }

  public void testGeneratedKeySize() {
    assertEquals(2048, ((RSAKey) mock.myKey).getModulus().bitLength());
    System.setProperty(CryptoKeys.RSAKeyPair.KEY_SIZE_PROP, "1024");
    try {
      expectThrows(SolrException.class, CryptoKeys.RSAKeyPair::new);
    } finally {
      System.clearProperty(CryptoKeys.RSAKeyPair.KEY_SIZE_PROP);
    }
  }

  private HttpServletRequest createMockRequest(final AtomicReference<String> headerValue) {
    HttpServletRequest mockReq = mock(HttpServletRequest.class);
    when(mockReq.getHeader(any(String.class)))
        .then(invocation -> requestHeader(invocation.getArgument(0)));
    when(mockReq.getHeaders(any(String.class)))
        .then(
            invocation -> {
              String value = requestHeader(invocation.getArgument(0));
              return value != null
                  ? Collections.enumeration(List.of(value))
                  : Collections.emptyEnumeration();
            });
    when(mockReq.getRequestURI()).thenReturn("/collection1/select");
    return mockReq;
  }

  private String requestHeader(String name) {
    return headerKey.equals(name) ? headerValue.get() : extraRequestHeaders.get(name);
  }
}
