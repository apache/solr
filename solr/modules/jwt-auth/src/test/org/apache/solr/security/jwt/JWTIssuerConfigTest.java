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

package org.apache.solr.security.jwt;

import static org.apache.solr.security.jwt.JWTAuthPluginTest.JWT_TEST_PATH;
import static org.apache.solr.security.jwt.JWTAuthPluginTest.testJwk;

import com.nimbusds.jose.jwk.JWKSet;
import com.nimbusds.jose.util.Resource;
import com.nimbusds.jose.util.ResourceRetriever;
import com.nimbusds.jose.util.RestrictedResourceRetriever;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.solr.SolrTestCase;
import org.apache.solr.common.SolrException;
import org.apache.solr.util.CryptoKeys;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.noggit.JSONUtil;

@SuppressWarnings("HttpUrlsUsage")
public class JWTIssuerConfigTest extends SolrTestCase {
  private JWTIssuerConfig testIssuer;
  private Map<String, Object> testIssuerConfigMap;
  private String testIssuerJson;

  @Override
  @Before
  public void setUp() throws Exception {
    super.setUp();
    testIssuer =
        new JWTIssuerConfig("name")
            .setJwksUrl("https://issuer/path")
            .setIss("issuer")
            .setAud("audience")
            .setClientId("clientid")
            .setWellKnownUrl("wellknown")
            .setAuthorizationEndpoint("https://issuer/authz")
            .setTokenEndpoint("https://issuer/token")
            .setAuthorizationFlow("code_pkce");

    testIssuerConfigMap = testIssuer.asConfig();

    testIssuerJson =
        """
            {
              "aud":"audience",
              "tokenEndpoint":"https://issuer/token",
              "wellKnownUrl":"wellknown",
              "clientId":"clientid",
              "authorizationFlow":"code_pkce",
              "jwksUrl":["https://issuer/path"],
              "name":"name",
              "iss":"issuer",
              "authorizationEndpoint":"https://issuer/authz"}""";
  }

  @Override
  @After
  public void tearDown() throws Exception {
    super.tearDown();
    JWTIssuerConfig.ALLOW_OUTBOUND_HTTP = false;
  }

  @Test
  public void parseConfigMap() {
    // Do a round-trip from map -> object -> map -> json
    JWTIssuerConfig issuerConfig = new JWTIssuerConfig(testIssuerConfigMap);
    issuerConfig.isValid();
    assertEquals(testIssuerJson, JSONUtil.toJSON(issuerConfig.asConfig()));
  }

  @Test(expected = SolrException.class)
  public void parseConfigMapNoName() {
    testIssuerConfigMap.remove("name"); // Will fail validation
    new JWTIssuerConfig(testIssuerConfigMap).isValid();
  }

  @Test(expected = SolrException.class)
  public void setInvalidAuthorizationFlow() {
    new JWTIssuerConfig("name").setAuthorizationFlow("invalid_flow");
  }

  @Test
  public void parseJwkSet() throws Exception {
    HashMap<String, Object> testJwks = new HashMap<>();
    List<Map<String, Object>> keys = new ArrayList<>();
    keys.add(testJwk);
    testJwks.put("keys", keys);
    JWTIssuerConfig.parseJwkSet(testJwks);
  }

  @Test
  public void setJwksUrl() {
    JWTIssuerConfig conf = new JWTIssuerConfig("myConf");
    conf.setJwksUrl("http://server/path");
  }

  @Test
  public void asConfig() {
    assertEquals(testIssuerJson, JSONUtil.toJSON(testIssuer.asConfig()));
  }

  @Test
  public void isValid() {
    assertTrue(testIssuer.isValid());
  }

  @Test(expected = SolrException.class)
  public void notValidBothJwksAndJwk() {
    testIssuer.setJsonWebKeySet(new JWKSet());
    testIssuer.isValid();
  }

  @Test
  public void parseIssuerConfigExplicit() {
    HashMap<String, Object> issuerConfigMap = new HashMap<>();
    issuerConfigMap.put("name", "myName");
    issuerConfigMap.put("iss", "myIss");
    issuerConfigMap.put("jwksUrl", "https://host/jwk");

    JWTIssuerConfig issuerConfig = new JWTIssuerConfig(issuerConfigMap);
    assertEquals("myIss", issuerConfig.getIss());
    assertEquals("myName", issuerConfig.getName());
    assertEquals(1, issuerConfig.getJwksUrls().size());
    assertEquals("https://host/jwk", issuerConfig.getJwksUrls().get(0));
  }

  @Test
  public void jwksUrlwithHttpBehaviors() {

    HashMap<String, Object> issuerConfigMap = new HashMap<>();
    issuerConfigMap.put("name", "myName");
    issuerConfigMap.put("iss", "myIss");
    issuerConfigMap.put("jwksUrl", "http://host/jwk");

    JWTIssuerConfig issuerConfig = new JWTIssuerConfig(issuerConfigMap);

    SolrException e = expectThrows(SolrException.class, issuerConfig::getHttpsJwks);
    assertEquals(400, e.code());
    assertEquals(
        "jwksUrl is using http protocol. HTTPS required for IDP communication. Please use SSL or start your nodes with -Dsolr.auth.jwt.outbound.http.enabled=true to allow HTTP for test purposes.",
        e.getMessage());

    JWTIssuerConfig.ALLOW_OUTBOUND_HTTP = true;

    assertEquals(1, issuerConfig.getHttpsJwks().size());
    assertEquals("http://host/jwk", issuerConfig.getHttpsJwks().get(0).getLocation());
  }

  @Test
  public void wellKnownConfigFromInputstream() throws IOException {
    Path configJson = JWT_TEST_PATH().resolve("security").resolve("jwt_well-known-config.json");
    JWTIssuerConfig.WellKnownDiscoveryConfig config =
        JWTIssuerConfig.WellKnownDiscoveryConfig.parse(Files.newInputStream(configJson));
    assertEquals("https://acmepaymentscorp/oauth/jwks", config.getJwksUrl());
  }

  @Test
  public void wellKnownConfigFromString() throws IOException {
    Path configJson = JWT_TEST_PATH().resolve("security").resolve("jwt_well-known-config.json");
    String configString = String.join("\n", Files.readAllLines(configJson));
    JWTIssuerConfig.WellKnownDiscoveryConfig config =
        JWTIssuerConfig.WellKnownDiscoveryConfig.parse(configString, StandardCharsets.UTF_8);
    assertEquals("https://acmepaymentscorp/oauth/jwks", config.getJwksUrl());
    assertEquals("http://acmepaymentscorp", config.getIssuer());
    assertEquals("http://acmepaymentscorp/oauth/auz/authorize", config.getAuthorizationEndpoint());
    assertEquals("http://acmepaymentscorp/oauth/oauth20/token", config.getTokenEndpoint());
    assertEquals(
        Arrays.asList(
            "READ", "WRITE", "DELETE", "openid", "scope", "profile", "email", "address", "phone"),
        config.getScopesSupported());
    assertEquals(
        Arrays.asList(
            "code",
            "code id_token",
            "code token",
            "code id_token token",
            "token",
            "id_token",
            "id_token token"),
        config.getResponseTypesSupported());
  }

  @Test
  public void wellKnownConfigWithHttpBehaviors() {
    SolrException e =
        expectThrows(
            SolrException.class,
            () ->
                JWTIssuerConfig.WellKnownDiscoveryConfig.parse(
                    "http://127.0.0.1:45678/.well-known/config"));
    assertEquals(400, e.code());
    assertEquals(
        "wellKnownUrl is using http protocol. HTTPS required for IDP communication. Please use SSL or start your nodes with -Dsolr.auth.jwt.outbound.http.enabled=true to allow HTTP for test purposes.",
        e.getMessage());

    JWTIssuerConfig.ALLOW_OUTBOUND_HTTP = true;

    e =
        expectThrows(
            SolrException.class,
            () ->
                JWTIssuerConfig.WellKnownDiscoveryConfig.parse(
                    "http://127.0.0.1:45678/.well-known/config"));
    assertEquals(500, e.code());
    // We open a connection in the code path to a server that doesn't exist, which causes this.
    // Should really be mocked.
    assertEquals(
        "Well-known config could not be read from url http://127.0.0.1:45678/.well-known/config",
        e.getMessage());
  }

  @Test
  public void wellKnownConfigNotReachable() {
    SolrException e =
        expectThrows(
            SolrException.class,
            () ->
                JWTIssuerConfig.WellKnownDiscoveryConfig.parse(
                    "https://127.0.0.1:45678/.well-known/config"));
    assertEquals(500, e.code());
    assertEquals(
        "Well-known config could not be read from url https://127.0.0.1:45678/.well-known/config",
        e.getMessage());
  }

  @Test
  public void parseJwkSetSingleBareJwk() throws Exception {
    // testJwk is a bare JWK map (no "keys" wrapper) — exercises the single-JWK branch
    JWKSet result = JWTIssuerConfig.parseJwkSet(testJwk);
    assertEquals(1, result.getKeys().size());
    assertEquals("k1", result.getKeys().get(0).getKeyID());
  }

  @Test
  public void jwkSetFetcherRefreshReprieveSuppressesSecondCall() throws Exception {
    AtomicInteger fetchCount = new AtomicInteger();
    JWKSet referenceSet = JWTIssuerConfig.parseJwkSet(testJwk);
    String jwkSetJson = referenceSet.toString();
    ResourceRetriever countingRetriever =
        url -> {
          fetchCount.incrementAndGet();
          return new Resource(jwkSetJson, "application/json");
        };
    // refreshReprieveThresholdMs=5000 → second call within that window is suppressed
    JWTIssuerConfig.JwkSetFetcher fetcher =
        new JWTIssuerConfig.JwkSetFetcher(
            "https://example.com/jwks", countingRetriever, 3600L, 5000L);

    fetcher.refresh(); // First call — fetches
    fetcher.refresh(); // Second call within reprieve window — suppressed
    assertEquals(1, fetchCount.get());
  }

  @Test
  public void jwkSetFetcherCacheExpiryTriggersRefetch() throws Exception {
    AtomicInteger fetchCount = new AtomicInteger();
    JWKSet referenceSet = JWTIssuerConfig.parseJwkSet(testJwk);
    String jwkSetJson = referenceSet.toString();
    ResourceRetriever countingRetriever =
        url -> {
          fetchCount.incrementAndGet();
          return new Resource(jwkSetJson, "application/json");
        };
    // cacheDurationSeconds=0 and refreshReprieveThresholdMs=0 → every getKeys() re-fetches
    JWTIssuerConfig.JwkSetFetcher fetcher =
        new JWTIssuerConfig.JwkSetFetcher("https://example.com/jwks", countingRetriever, 0L, 0L);

    fetcher.getKeys(); // First call — fetches
    fetcher.getKeys(); // Second call — cache expired, fetches again
    assertEquals(2, fetchCount.get());
  }

  @Test
  public void resourceRetrieverHasTimeoutsAndSizeLimit() throws Exception {
    URL url = URI.create("https://localhost/jwks").toURL();
    Collection<X509Certificate> certs;
    try (InputStream in =
        Files.newInputStream(
            JWT_TEST_PATH().resolve("security").resolve("jwt_plugin_idp_cert.pem"))) {
      certs = CryptoKeys.parseX509Certs(in);
    }
    for (Collection<X509Certificate> trustedCerts : Arrays.asList(null, certs)) {
      RestrictedResourceRetriever retriever =
          (RestrictedResourceRetriever) JWTIssuerConfig.buildResourceRetriever(trustedCerts, url);
      assertEquals(JWTIssuerConfig.JWKS_CONNECT_TIMEOUT_MS, retriever.getConnectTimeout());
      assertEquals(JWTIssuerConfig.JWKS_READ_TIMEOUT_MS, retriever.getReadTimeout());
      assertEquals(JWTIssuerConfig.JWKS_SIZE_LIMIT_BYTES, retriever.getSizeLimit());
    }
  }
}
