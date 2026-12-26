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

package org.apache.solr.client.solrj.jetty;

import static org.apache.solr.handler.admin.api.ReplicationAPIBase.FILE_STREAM;
import static org.hamcrest.core.StringContains.containsStringIgnoringCase;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.apache.solr.client.api.util.SolrVersion;
import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.SolrServerException;
import org.apache.solr.client.solrj.impl.HttpSolrClient;
import org.apache.solr.client.solrj.impl.HttpSolrClientTestBase;
import org.apache.solr.client.solrj.request.ContentWriterUpdateRequest;
import org.apache.solr.client.solrj.request.HealthCheckRequest;
import org.apache.solr.client.solrj.request.JavaBinRequestWriter;
import org.apache.solr.client.solrj.request.QueryRequest;
import org.apache.solr.client.solrj.request.RequestWriter;
import org.apache.solr.client.solrj.request.SolrQuery;
import org.apache.solr.client.solrj.request.XMLRequestWriter;
import org.apache.solr.client.solrj.response.InputStreamResponseParser;
import org.apache.solr.client.solrj.response.JavaBinResponseParser;
import org.apache.solr.client.solrj.response.ResponseParser;
import org.apache.solr.client.solrj.response.XMLResponseParser;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.params.CommonParams;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.common.util.ExecutorUtil;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.common.util.SolrNamedThreadFactory;
import org.apache.solr.common.util.TimeSource;
import org.apache.solr.util.LogListener;
import org.apache.solr.util.ServletFixtures;
import org.apache.solr.util.ServletFixtures.DebugServlet;
import org.apache.solr.util.ServletFixtures.SlowServlet;
import org.apache.solr.util.TimeOut;
import org.eclipse.jetty.client.AbstractConnectionPool;
import org.eclipse.jetty.client.Connection;
import org.eclipse.jetty.client.Destination;
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.client.WWWAuthenticationProtocolHandler;
import org.eclipse.jetty.http.HttpStatus;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.Test;

public class HttpJettySolrClientTest extends HttpSolrClientTestBase {

  @Override
  protected String expectedUserAgent() {
    return "Solr[" + HttpJettySolrClient.class.getName() + "] " + SolrVersion.LATEST_STRING;
  }

  @Override
  @SuppressWarnings(value = "unchecked")
  protected <B extends HttpSolrClient.BuilderBase<?, ?>> B builder(
      String url, int connectionTimeout, int socketTimeout) {
    var b =
        new HttpJettySolrClient.Builder(url)
            .withConnectionTimeout(connectionTimeout, TimeUnit.MILLISECONDS)
            .withIdleTimeout(socketTimeout, TimeUnit.MILLISECONDS);
    return (B) b;
  }

  @Test
  public void testTimeout() throws Exception {
    SolrQuery q = new SolrQuery("*:*");
    try (HttpJettySolrClient client =
        (HttpJettySolrClient)
            builder(solrTestRule.getBaseUrl() + SLOW_SERVLET_PATH, DEFAULT_CONNECTION_TIMEOUT, 2000)
                .withDefaultCollection(DEFAULT_COLLECTION)
                .build()) {
      client.query(q, SolrRequest.METHOD.GET);
      fail("No exception thrown.");
    } catch (SolrServerException e) {
      assertIsTimeout(e);
    }
  }

  @Test
  public void testMultipartUpload() throws Exception {
    ContentWriterUpdateRequest req = new ContentWriterUpdateRequest("/update");
    req.addPart(
        "firstPart", new RequestWriter.StringPayloadContentWriter("first content", "text/plain"));
    req.addPart(
        "secondPart", new RequestWriter.StringPayloadContentWriter("second content", "text/plain"));
    req.setParam("someParam", "someValue");

    String url = solrTestRule.getBaseUrl() + DEBUG_SERVLET_PATH;
    try (var client =
        new HttpJettySolrClient.Builder(url).withDefaultCollection(DEFAULT_COLLECTION).build()) {
      try {
        client.request(req);
      } catch (RemoteSolrException ignored) {
      }

      String contentType = DebugServlet.headers.get("content-type");
      assertTrue(contentType, contentType != null && contentType.startsWith("multipart/form-data"));
      String body = new String(DebugServlet.requestBody, StandardCharsets.UTF_8);
      assertTrue(body, body.contains("firstPart"));
      assertTrue(body, body.contains("first content"));
      assertTrue(body, body.contains("secondPart"));
      assertTrue(body, body.contains("second content"));
    } finally {
      DebugServlet.clear();
    }
  }

  @Test
  public void test0IdleTimeout() throws Exception {
    SolrQuery q = new SolrQuery("*:*");
    try (HttpJettySolrClient client =
        (HttpJettySolrClient)
            builder(solrTestRule.getBaseUrl() + DEBUG_SERVLET_PATH, DEFAULT_CONNECTION_TIMEOUT, 0)
                .withDefaultCollection(DEFAULT_COLLECTION)
                .build()) {
      try {
        client.query(q, SolrRequest.METHOD.GET);
      } catch (RemoteSolrException ignored) {
      }
    }
  }

  @Test
  public void testRequestTimeout() throws Exception {
    SolrQuery q = new SolrQuery("*:*");
    try (HttpJettySolrClient client =
        (HttpJettySolrClient)
            builder(solrTestRule.getBaseUrl() + SLOW_SERVLET_PATH, DEFAULT_CONNECTION_TIMEOUT, 0)
                .withDefaultCollection(DEFAULT_COLLECTION)
                .withRequestTimeout(500, TimeUnit.MILLISECONDS)
                .build()) {
      client.query(q, SolrRequest.METHOD.GET);
      fail("No exception thrown.");
    } catch (SolrServerException e) {
      assertIsTimeout(e);
    }
  }

  /**
   * test that SolrExceptions thrown by HttpSolrClient can correctly encapsulate http status codes
   * even when not on the list of ErrorCodes solr may return.
   */
  @Test
  public void testSolrExceptionCodeNotFromSolr() throws IOException, SolrServerException {
    try (var client =
        new HttpJettySolrClient.Builder(solrTestRule.getBaseUrl() + DEBUG_SERVLET_PATH)
            .withDefaultCollection(DEFAULT_COLLECTION)
            .build()) {
      super.testSolrExceptionCodeNotFromSolr(client);
    } finally {
      DebugServlet.clear();
    }
  }

  /** test that temporary baseURL overrides are reflected in error messages */
  @Test
  public void testSolrExceptionWithNullBaseurl() throws IOException, SolrServerException {
    final int status = 527;
    DebugServlet.setErrorCode(status);

    try (var client = new HttpJettySolrClient.Builder(null).build()) {
      try {
        // if client base url is null, request url will be used in exception message
        client.requestWithBaseUrl(
            solrTestRule.getBaseUrl() + DEBUG_SERVLET_PATH,
            new HealthCheckRequest(),
            DEFAULT_COLLECTION);

        fail("Didn't get excepted exception from oversided request");
      } catch (SolrException e) {
        assertEquals("Unexpected exception status code", status, e.code());
        assertTrue(e.getMessage().contains(solrTestRule.getBaseUrl()));
      }
    } finally {
      DebugServlet.clear();
    }
  }

  @Override
  protected void testQuerySetup(SolrRequest.METHOD method, ResponseParser rp) throws Exception {
    DebugServlet.clear();
    String url = solrTestRule.getBaseUrl() + DEBUG_SERVLET_PATH;
    SolrQuery q = new SolrQuery("foo");
    q.setParam("a", MUST_ENCODE);
    q.setParam("case_sensitive_param", "lowercase");
    q.setParam("CASE_SENSITIVE_PARAM", "uppercase");
    var b = new HttpJettySolrClient.Builder(url).withDefaultCollection(DEFAULT_COLLECTION);
    if (rp != null) {
      b.withResponseParser(rp);
    }
    try (HttpJettySolrClient client = b.build()) {
      client.query(q, method);
      assertEquals(
          client.getParser().getWriterType(), DebugServlet.parameters.get(CommonParams.WT)[0]);
    } catch (RemoteSolrException ignored) {
    }
  }

  @Test
  @Override
  public void testQueryGet() throws Exception {
    super.testQueryGet();
  }

  @Test
  @Override
  public void testQueryPost() throws Exception {
    super.testQueryPost();
  }

  @Test
  @Override
  public void testQueryPut() throws Exception {
    super.testQueryPut();
  }

  @Test
  @Override
  public void testQueryXmlGet() throws Exception {
    super.testQueryXmlGet();
  }

  @Test
  @Override
  public void testQueryXmlPost() throws Exception {
    super.testQueryXmlPost();
  }

  @Test
  @Override
  public void testQueryXmlPut() throws Exception {
    super.testQueryXmlPut();
  }

  @Test
  public void testOverrideBaseUrl() throws Exception {
    DebugServlet.clear();
    final var defaultUrl =
        "http://not-a-real-url:8983/solr"; // Would result in an exception if used
    final var urlToUse = solrTestRule.getBaseUrl() + DEBUG_SERVLET_PATH;
    final var queryParams = new ModifiableSolrParams();
    queryParams.add("q", "*:*");

    // Ensure the correct URL is used by the lambda-based requestWithBaseUrl method
    try (var client =
        new HttpJettySolrClient.Builder(defaultUrl)
            .withDefaultCollection(DEFAULT_COLLECTION)
            .build()) {
      try {
        client.requestWithBaseUrl(urlToUse, (c) -> c.query(queryParams));
      } catch (RemoteSolrException rse) {
      }

      assertEquals(urlToUse + "/select", DebugServlet.url);
    }

    // Ensure the correct URL is used by the SolrRequest-based requestWithBaseUrl method
    try (var client =
        new HttpJettySolrClient.Builder(defaultUrl)
            .withDefaultCollection(DEFAULT_COLLECTION)
            .build()) {
      try {
        client.requestWithBaseUrl(urlToUse, new QueryRequest(queryParams), null);
      } catch (RemoteSolrException rse) {
      }

      assertEquals(urlToUse + "/select", DebugServlet.url);
    }
  }

  @Test
  public void testDelete() throws Exception {
    DebugServlet.clear();
    String url = solrTestRule.getBaseUrl() + DEBUG_SERVLET_PATH;
    try (var client =
        new HttpJettySolrClient.Builder(url).withDefaultCollection(DEFAULT_COLLECTION).build()) {
      try {
        client.deleteById("id");
      } catch (RemoteSolrException ignored) {
      }
      assertEquals("javabin", DebugServlet.parameters.get(CommonParams.WT)[0]);
      validateDelete();
    }
  }

  @Test
  public void testDeleteXml() throws Exception {
    DebugServlet.clear();
    String url = solrTestRule.getBaseUrl() + "/debug/foo";
    try (var client =
        new HttpJettySolrClient.Builder(url)
            .withDefaultCollection(DEFAULT_COLLECTION)
            .withResponseParser(new XMLResponseParser())
            .build()) {
      try {
        client.deleteByQuery("*:*");
      } catch (RemoteSolrException ignored) {
      }
      assertEquals("xml", DebugServlet.parameters.get(CommonParams.WT)[0]);
      validateDelete();
    }
  }

  @Test
  public void testGetById() throws Exception {
    DebugServlet.clear();
    try (var client =
        new HttpJettySolrClient.Builder(solrTestRule.getBaseUrl() + DEBUG_SERVLET_PATH)
            .withDefaultCollection(DEFAULT_COLLECTION)
            .build()) {
      super.testGetById(client);
    }
  }

  @Test
  public void testUpdateDefault() throws Exception {
    String url = solrTestRule.getBaseUrl() + DEBUG_SERVLET_PATH;
    try (var client =
        new HttpJettySolrClient.Builder(url).withDefaultCollection(DEFAULT_COLLECTION).build()) {
      testUpdate(client, WT.JAVABIN, "application/javabin", MUST_ENCODE);
    }
  }

  @Test
  public void testUpdateXml() throws Exception {
    String url = solrTestRule.getBaseUrl() + "/debug/foo";
    try (var client =
        new HttpJettySolrClient.Builder(url)
            .withDefaultCollection(DEFAULT_COLLECTION)
            .withRequestWriter(new XMLRequestWriter())
            .withResponseParser(new XMLResponseParser())
            .build()) {
      testUpdate(client, WT.XML, "application/xml; charset=UTF-8", MUST_ENCODE);
    }
  }

  @Test
  public void testUpdateJavabin() throws Exception {
    String url = solrTestRule.getBaseUrl() + "/debug/foo";
    try (var client =
        new HttpJettySolrClient.Builder(url)
            .withDefaultCollection(DEFAULT_COLLECTION)
            .withRequestWriter(new JavaBinRequestWriter())
            .withResponseParser(new JavaBinResponseParser())
            .build()) {
      testUpdate(client, WT.JAVABIN, "application/javabin", MUST_ENCODE);
    }
  }

  @Test
  public void testAsyncGet() throws Exception {
    String url = solrTestRule.getBaseUrl() + DEBUG_SERVLET_PATH;
    ResponseParser rp = new XMLResponseParser();
    HttpSolrClient.BuilderBase<?, ?> b =
        builder(url, DEFAULT_CONNECTION_TIMEOUT, DEFAULT_CONNECTION_TIMEOUT).withResponseParser(rp);
    super.testQueryAsync(b);
  }

  @Test
  public void testAsyncPost() throws Exception {
    super.testUpdateAsync();
  }

  @Test
  public void testAsyncException() throws Exception {
    super.testAsyncExceptionBase();
  }

  @Test
  public void testAsyncQueryWithSharedClient() throws Exception {
    DebugServlet.clear();
    final var url = solrTestRule.getBaseUrl() + DEBUG_SERVLET_PATH;
    ResponseParser rp = new XMLResponseParser();
    final var builder =
        new HttpJettySolrClient.Builder(url)
            .withDefaultCollection(DEFAULT_COLLECTION)
            .withResponseParser(rp);
    try (HttpJettySolrClient originalClient = builder.build()) {
      final var derivedBuilder = builder.withHttpClient(originalClient);
      super.testQueryAsync(derivedBuilder);
    }
  }

  @Test
  public void testFollowRedirect() throws Exception {
    final String clientUrl = solrTestRule.getBaseUrl() + REDIRECT_SERVLET_PATH;
    try (var client =
        new HttpJettySolrClient.Builder(clientUrl)
            .withDefaultCollection(DEFAULT_COLLECTION)
            .withFollowRedirects(true)
            .build()) {
      SolrQuery q = new SolrQuery("*:*");
      client.query(q);
    }
  }

  @Test
  public void testDoNotFollowRedirect() {
    final String clientUrl = solrTestRule.getBaseUrl() + REDIRECT_SERVLET_PATH;
    try (var client =
        new HttpJettySolrClient.Builder(clientUrl)
            .withDefaultCollection(DEFAULT_COLLECTION)
            .withFollowRedirects(false)
            .build()) {
      SolrQuery q = new SolrQuery("*:*");

      SolrServerException thrown = assertThrows(SolrServerException.class, () -> client.query(q));
      assertTrue(thrown.getMessage().contains("redirect"));
    }
  }

  @Test
  public void testRedirectSwapping() throws Exception {
    final String clientUrl = solrTestRule.getBaseUrl() + REDIRECT_SERVLET_PATH;
    SolrQuery q = new SolrQuery("*:*");

    // default for follow redirects is false
    try (var client =
        new HttpJettySolrClient.Builder(clientUrl)
            .withDefaultCollection(DEFAULT_COLLECTION)
            .build()) {

      SolrServerException e = expectThrows(SolrServerException.class, () -> client.query(q));
      assertTrue(e.getMessage().contains("redirect"));
    }

    try (var client =
        new HttpJettySolrClient.Builder(clientUrl)
            .withDefaultCollection(DEFAULT_COLLECTION)
            .withFollowRedirects(true)
            .build()) {
      // shouldn't throw an exception
      client.query(q);
    }

    // set explicit false for following redirects
    try (var client =
        new HttpJettySolrClient.Builder(clientUrl)
            .withDefaultCollection(DEFAULT_COLLECTION)
            .withFollowRedirects(false)
            .build()) {

      SolrServerException e = expectThrows(SolrServerException.class, () -> client.query(q));
      assertTrue(e.getMessage().contains("redirect"));
    }
  }

  @Test
  public void testCollectionParameters() throws IOException, SolrServerException {
    var baseUrlClient = new HttpJettySolrClient.Builder(solrTestRule.getBaseUrl()).build();
    var collection1UrlClient =
        new HttpJettySolrClient.Builder(solrTestRule.getBaseUrl() + "/" + DEFAULT_COLLECTION)
            .build();
    testCollectionParameters(baseUrlClient, collection1UrlClient);
  }

  @Test
  @Override
  public void testQueryString() throws Exception {
    super.testQueryString();
  }

  @Test
  public void testGetDefaultSslContextFactory() {
    assertEquals(
        "HTTPS",
        HttpJettySolrClient.getDefaultSslContextFactory().getEndpointIdentificationAlgorithm());

    System.setProperty("javax.net.ssl.keyStoreType", "foo");
    System.setProperty("javax.net.ssl.trustStoreType", "bar");
    SslContextFactory.Client sslContextFactory = HttpJettySolrClient.getDefaultSslContextFactory();
    assertEquals("HTTPS", sslContextFactory.getEndpointIdentificationAlgorithm());
    assertEquals("foo", sslContextFactory.getKeyStoreType());
    assertEquals("bar", sslContextFactory.getTrustStoreType());

    System.setProperty("solr.ssl.check.peer.name.enabled", "true");
    System.setProperty("javax.net.ssl.keyStoreType", "foo");
    System.setProperty("javax.net.ssl.trustStoreType", "bar");
    SslContextFactory.Client sslContextFactory2 = HttpJettySolrClient.getDefaultSslContextFactory();
    assertEquals("HTTPS", sslContextFactory2.getEndpointIdentificationAlgorithm());
    assertEquals("foo", sslContextFactory2.getKeyStoreType());
    assertEquals("bar", sslContextFactory2.getTrustStoreType());

    System.setProperty("solr.ssl.check.peer.name.enabled", "false");
    System.setProperty("javax.net.ssl.keyStoreType", "foo");
    System.setProperty("javax.net.ssl.trustStoreType", "bar");
    SslContextFactory.Client sslContextFactory3 = HttpJettySolrClient.getDefaultSslContextFactory();
    assertNull(sslContextFactory3.getEndpointIdentificationAlgorithm());
    assertEquals("foo", sslContextFactory3.getKeyStoreType());
    assertEquals("bar", sslContextFactory3.getTrustStoreType());
  }

  protected void expectThrowsAndMessage(
      Class<? extends Exception> expectedType,
      ThrowingRunnable executable,
      String expectedMessage) {
    Exception e = expectThrows(expectedType, executable);
    assertTrue(
        "Expecting message to contain \"" + expectedMessage + "\" but was: " + e.getMessage(),
        e.getMessage().contains(expectedMessage));
  }

  @Test
  public void testSetCredentialsExplicitly() {
    try (var client =
        new HttpJettySolrClient.Builder(solrTestRule.getBaseUrl() + DEBUG_SERVLET_PATH)
            .withDefaultCollection(DEFAULT_COLLECTION)
            .withBasicAuthCredentials("foo", "explicit")
            .build()) {
      super.testSetCredentialsExplicitly(client);
    }
  }

  @Test
  public void testSetCredentialsWithSysProps() {
    System.setProperty(
        PreemptiveBasicAuthClientCustomizer.SYS_PROP_BASIC_AUTH_CREDENTIALS, "foo:bar");
    System.setProperty(
        HttpJettySolrClient.CLIENT_CUSTOMIZER_SYSPROP,
        PreemptiveBasicAuthClientCustomizer.class.getName());
    // Hack to ensure we get a new set of parameters for this test
    PreemptiveBasicAuthClientCustomizer.setDefaultSolrParams(
        new PreemptiveBasicAuthClientCustomizer.CredentialsResolver().defaultParams);
    try (var client =
        new HttpJettySolrClient.Builder(solrTestRule.getBaseUrl() + DEBUG_SERVLET_PATH)
            .withDefaultCollection(DEFAULT_COLLECTION)
            .build()) {
      QueryRequest r = new QueryRequest(new SolrQuery("quick brown fox"));
      DebugServlet.addResponseHeader(
          WWWAuthenticationProtocolHandler.NAME, "Basic realm=\"Debug Servlet\"");
      DebugServlet.setErrorCode(HttpStatus.UNAUTHORIZED_401);
      try {
        client.request(r);
      } catch (Exception e) {
        // expected
      }
      assertTrue(DebugServlet.headers.size() > 0);
      String authorizationHeader = DebugServlet.headers.get("authorization");
      assertNotNull(
          "No authorization information in headers found. Headers: " + DebugServlet.headers,
          authorizationHeader);
      assertEquals(
          "Basic " + Base64.getEncoder().encodeToString("foo:bar".getBytes(StandardCharsets.UTF_8)),
          authorizationHeader);
    } finally {
      PreemptiveBasicAuthClientCustomizer.setDefaultSolrParams(SolrParams.of());
    }
  }

  @Test
  public void testPerRequestCredentials() {
    try (var client =
        new HttpJettySolrClient.Builder(solrTestRule.getBaseUrl() + DEBUG_SERVLET_PATH)
            .withDefaultCollection(DEFAULT_COLLECTION)
            .withBasicAuthCredentials("foo2", "explicit")
            .build()) {
      super.testPerRequestCredentials(client);
    }
  }

  @Test
  public void testNoCredentials() {
    try (var client =
        new HttpJettySolrClient.Builder(solrTestRule.getBaseUrl() + DEBUG_SERVLET_PATH)
            .withDefaultCollection(DEFAULT_COLLECTION)
            .build()) {
      super.testNoCredentials(client);
    }
  }

  @Test
  public void testUseOptionalCredentials() {
    // username foo, password with embedded colon separator is "expli:cit".
    try (var client =
        new HttpJettySolrClient.Builder(solrTestRule.getBaseUrl() + DEBUG_SERVLET_PATH)
            .withDefaultCollection(DEFAULT_COLLECTION)
            .withOptionalBasicAuthCredentials("foo:expli:cit")
            .build()) {
      super.testUseOptionalCredentials(client);
    }
  }

  @Test
  public void testUseOptionalCredentialsWithNull() {
    try (var client =
        new HttpJettySolrClient.Builder(solrTestRule.getBaseUrl() + DEBUG_SERVLET_PATH)
            .withDefaultCollection(DEFAULT_COLLECTION)
            .withOptionalBasicAuthCredentials(null)
            .build()) {
      super.testUseOptionalCredentialsWithNull(client);
    }
  }

  @Test
  public void testMalformedOptionalCredentials() {

    expectThrowsAndMessage(
        IllegalStateException.class,
        () ->
            new HttpJettySolrClient.Builder().withOptionalBasicAuthCredentials("usernamepassword"),
        "Invalid Authentication credential formatting. Provide username and password in the 'username:password' format.");

    expectThrowsAndMessage(
        IllegalStateException.class,
        () ->
            new HttpJettySolrClient.Builder().withOptionalBasicAuthCredentials("username password"),
        "Invalid Authentication credential formatting. Provide username and password in the 'username:password' format.");
  }

  @Test
  public void testBadExplicitCredentials() {
    expectThrowsAndMessage(
        IllegalStateException.class,
        () -> new HttpJettySolrClient.Builder().withBasicAuthCredentials("foo", null),
        "Invalid Authentication credentials");
    expectThrowsAndMessage(
        IllegalStateException.class,
        () -> new HttpJettySolrClient.Builder().withBasicAuthCredentials(null, "foo"),
        "Invalid Authentication credentials");
  }

  @Test
  public void testBadHttpFactory() {
    System.setProperty(HttpJettySolrClient.CLIENT_CUSTOMIZER_SYSPROP, "FakeClassName");
    try {
      SolrClient client =
          new HttpJettySolrClient.Builder(solrTestRule.getBaseUrl() + DEBUG_SERVLET_PATH)
              .withDefaultCollection(DEFAULT_COLLECTION)
              .build();
      fail("Expecting exception");
    } catch (RuntimeException e) {
      assertTrue(e.getMessage().contains("Unable to instantiate"));
    }
  }

  @Test
  public void testGetRawStream() throws Exception {
    try (HttpJettySolrClient client =
        (HttpJettySolrClient)
            builder(
                    solrTestRule.getBaseUrl() + DEBUG_SERVLET_PATH,
                    DEFAULT_CONNECTION_TIMEOUT,
                    DEFAULT_CONNECTION_TIMEOUT)
                .withDefaultCollection(DEFAULT_COLLECTION)
                .build()) {
      super.testGetRawStream(client);
    }
  }

  @Test
  public void testBuilder() {
    try (var seed =
        new HttpJettySolrClient.Builder("baseSolrUrl")
            .withBasicAuthCredentials("testu", "testp")
            .build()) {

      try (var clone1 =
          new HttpJettySolrClient.Builder("baseSolrUrl").withHttpClient(seed).build()) {
        String expected1 =
            HttpJettySolrClient.basicAuthCredentialsToAuthorizationString("testu", "testp");
        assertEquals(expected1, clone1.basicAuthAuthorizationStr());
      }

      // test overwrite seed value
      try (var clone2 =
          new HttpJettySolrClient.Builder("baseSolrUrl")
              .withHttpClient(seed)
              .withBasicAuthCredentials("testu2", "testp2")
              .build()) {
        String expected2 =
            HttpJettySolrClient.basicAuthCredentialsToAuthorizationString("testu2", "testp2");
        assertEquals(expected2, clone2.basicAuthAuthorizationStr());
      }

      // test overwrite seed value, order of builder method calls reversed
      try (var clone3 =
          new HttpJettySolrClient.Builder("baseSolrUrl")
              .withBasicAuthCredentials("testu3", "testp3")
              .withHttpClient(seed)
              .build()) {
        String expected3 =
            HttpJettySolrClient.basicAuthCredentialsToAuthorizationString("testu3", "testp3");
        assertEquals(expected3, clone3.basicAuthAuthorizationStr());
      }
    }
  }

  /**
   * A streaming response may be silent for a long time before its first byte (e.g. a streaming
   * expression that must compute before emitting anything). The builder's idle timeout must govern
   * that; nothing at the Jetty HttpClient level may cap it. See SOLR-17871.
   */
  @Test
  @Nightly
  public void testIdleTimeoutBeyondOneMinute() throws Exception {
    long silenceMs = 65_000;
    try (var client =
        new HttpJettySolrClient.Builder(solrTestRule.getBaseUrl() + SLOW_STREAM_SERVLET_PATH)
            .withIdleTimeout(silenceMs + 30_000, TimeUnit.MILLISECONDS)
            .build()) {
      var params = new ModifiableSolrParams().set("count", "1").set("packetMs", "" + silenceMs);
      QueryRequest req = new QueryRequest(params);
      req.setResponseParser(new InputStreamResponseParser(FILE_STREAM));
      assertEquals("0", InputStreamResponseParser.consumeResponseToString(client.request(req)));
    }
  }

  /** A streaming response may take longer in total than the idle timeout. See SOLR-17433. */
  @Test
  public void testStreamLongerThanIdleTimeout() throws Exception {
    int packets = 10;
    long idleTimeoutMs = ServletFixtures.SlowStreamServlet.PACKET_MS * 2;
    try (var client =
        new HttpJettySolrClient.Builder(solrTestRule.getBaseUrl() + SLOW_STREAM_SERVLET_PATH)
            .withIdleTimeout(idleTimeoutMs, TimeUnit.MILLISECONDS)
            .build()) {
      QueryRequest req = new QueryRequest(SolrParams.of("count", "" + packets));
      req.setResponseParser(new InputStreamResponseParser(FILE_STREAM));
      String expect =
          IntStream.range(0, packets).mapToObj(String::valueOf).collect(Collectors.joining());
      assertEquals(expect, InputStreamResponseParser.consumeResponseToString(client.request(req)));
    }
  }

  /**
   * How soon an aborted request must fail: well before the slow servlet would have answered on its
   * own, so passing proves the abort, not the servlet, ended it.
   */
  private static final long ABORT_DEADLINE_MS = SlowServlet.DELAY_MS / 2;

  @Test
  public void testAbortFailsAsyncRequestInFlight() throws Exception {
    try (var client =
        new HttpJettySolrClient.Builder(solrTestRule.getBaseUrl() + SLOW_SERVLET_PATH)
            .withAbortableRequests(true)
            .build()) {
      CompletableFuture<Void> arrived = new CompletableFuture<>();
      CompletableFuture<NamedList<Object>> future = client.requestAsync(stallRequest(arrived));
      arrived.get(SlowServlet.DELAY_MS, TimeUnit.MILLISECONDS);
      client.abort(new IOException("test abort"));
      expectThrows(
          ExecutionException.class, () -> future.get(ABORT_DEADLINE_MS, TimeUnit.MILLISECONDS));
      assertAllRequestsComplete(client);
    }
  }

  @Test
  public void testAbortFailsResponseMidBody() throws Exception {
    try (var client =
        new HttpJettySolrClient.Builder(solrTestRule.getBaseUrl() + SLOW_SERVLET_PATH)
            .withAbortableRequests(true)
            .build()) {
      QueryRequest req = new QueryRequest(SolrParams.of(SlowServlet.FIRST_BYTE_PARAM, "true"));
      req.setResponseParser(new InputStreamResponseParser(FILE_STREAM));
      NamedList<Object> response = client.requestAsync(req).get(10, TimeUnit.SECONDS);
      try (InputStream is = (InputStream) response.get("stream")) {
        assertEquals('0', is.read());
        // The servlet now sends nothing more; the abort must wake the read rather than wait it out.
        client.abort(new IOException("test abort"));
        long start = System.nanoTime();
        IOException e = expectThrows(IOException.class, is::read);
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        assertEquals("test abort", e.getMessage());
        assertTrue("read took " + elapsedMs + "ms after abort", elapsedMs < ABORT_DEADLINE_MS);
      }
      assertAllRequestsComplete(client);
    }
  }

  @Test
  public void testAbortFailsLaterAsyncRequests() throws Exception {
    try (var client =
        new HttpJettySolrClient.Builder(solrTestRule.getBaseUrl() + SLOW_STREAM_SERVLET_PATH)
            .withAbortableRequests(true)
            .build()) {
      client.abort(new IOException("test abort"));
      assertTrue(client.isAborted());
      QueryRequest req = new QueryRequest(SolrParams.of("count", "1"));
      req.setResponseParser(new InputStreamResponseParser(FILE_STREAM));
      CompletableFuture<NamedList<Object>> future = client.requestAsync(req);
      expectThrows(
          ExecutionException.class, () -> future.get(ABORT_DEADLINE_MS, TimeUnit.MILLISECONDS));
      assertAllRequestsComplete(client);
    }
  }

  @Test
  public void testAbortIsScopedToOneClient() throws Exception {
    String url = solrTestRule.getBaseUrl() + SLOW_STREAM_SERVLET_PATH;
    try (var base = new HttpJettySolrClient.Builder(url).build();
        var copy =
            new HttpJettySolrClient.Builder(url)
                .withHttpClient(base)
                .withAbortableRequests(true)
                .build()) {
      copy.abort(new IOException("test abort"));
      assertTrue(copy.isAborted());
      assertFalse(base.isAborted());
      // The copy shares base's Jetty client, but not its tracker, so base still works.
      QueryRequest req = new QueryRequest(SolrParams.of("count", "1"));
      req.setResponseParser(new InputStreamResponseParser(FILE_STREAM));
      NamedList<Object> response = base.requestAsync(req).get(10, TimeUnit.SECONDS);
      assertEquals("0", InputStreamResponseParser.consumeResponseToString(response));
    }
  }

  @Test
  public void testAbortFailsSyncRequestInFlight() throws Exception {
    ExecutorService executor =
        ExecutorUtil.newMDCAwareSingleThreadExecutor(new SolrNamedThreadFactory("syncRequest"));
    try (var client =
        new HttpJettySolrClient.Builder(solrTestRule.getBaseUrl() + SLOW_SERVLET_PATH)
            .withAbortableRequests(true)
            .build()) {
      CompletableFuture<Void> arrived = new CompletableFuture<>();
      QueryRequest req = stallRequest(arrived);
      Future<NamedList<Object>> call = executor.submit(() -> client.request(req));
      arrived.get(SlowServlet.DELAY_MS, TimeUnit.MILLISECONDS);
      client.abort(new IOException("test abort"));
      ExecutionException e =
          expectThrows(
              ExecutionException.class, () -> call.get(ABORT_DEADLINE_MS, TimeUnit.MILLISECONDS));
      assertTrue(e.getCause().toString(), e.getCause() instanceof SolrServerException);
    } finally {
      ExecutorUtil.shutdownAndAwaitTermination(executor);
    }
  }

  @Test
  public void testAbortFailsLaterSyncRequests() {
    try (var client =
        new HttpJettySolrClient.Builder(solrTestRule.getBaseUrl() + SLOW_STREAM_SERVLET_PATH)
            .withAbortableRequests(true)
            .build()) {
      client.abort(new IOException("test abort"));
      QueryRequest req = new QueryRequest(SolrParams.of("count", "1"));
      req.setResponseParser(new InputStreamResponseParser(FILE_STREAM));
      expectThrows(SolrServerException.class, () -> client.request(req));
    }
  }

  @Test
  public void testAbortRequiresOptIn() {
    try (var client = new HttpJettySolrClient.Builder(solrTestRule.getBaseUrl()).build()) {
      expectThrows(IllegalStateException.class, () -> client.abort(new IOException("test abort")));
      assertFalse(client.isAborted());
    }
  }

  /**
   * Asserts every async request has completed, i.e. close() would not wait. Aborted requests
   * complete straight away; without the abort these would stay open until the servlet answers.
   */
  private static void assertAllRequestsComplete(HttpJettySolrClient client) throws Exception {
    new TimeOut(ABORT_DEADLINE_MS, TimeUnit.MILLISECONDS, TimeSource.NANO_TIME)
        .waitFor(
            "async requests still outstanding after abort",
            () -> client.asyncTrackerAvailablePermits() == client.asyncTrackerMaxPermits());
  }

  /**
   * A request to the stall servlet that completes {@code arrived} once it is parked there, so the
   * test can abort it in flight without guessing how long it takes to get there.
   */
  private static QueryRequest stallRequest(CompletableFuture<Void> arrived) {
    String arrivalId = UUID.randomUUID().toString();
    SlowServlet.ARRIVALS.put(arrivalId, arrived);
    return new QueryRequest(SolrParams.of(SlowServlet.ARRIVAL_PARAM, arrivalId));
  }

  @Test
  public void testIdleTimeoutWithHttpClient() throws Exception {
    String url = solrTestRule.getBaseUrl() + SLOW_STREAM_SERVLET_PATH;
    try (var oldClient =
        new HttpJettySolrClient.Builder(url).withIdleTimeout(100, TimeUnit.MILLISECONDS).build()) {

      try (var onlyBaseUrlChangedClient =
          new HttpJettySolrClient.Builder(url).withHttpClient(oldClient).build()) {
        assertEquals(
            oldClient.getIdleTimeoutMillis(), onlyBaseUrlChangedClient.getIdleTimeoutMillis());
        assertEquals(oldClient.getHttpClient(), onlyBaseUrlChangedClient.getHttpClient());
      }

      // too little time to succeed
      int packets = LuceneTestCase.RANDOM_MULTIPLIER == 1 ? 10 : 80; // 60 crosses a default timeout
      long timeToSendMs = (long) packets * ServletFixtures.SlowStreamServlet.PACKET_MS;
      QueryRequest req = new QueryRequest(SolrParams.of("count", "" + packets));
      req.setResponseParser(new InputStreamResponseParser(FILE_STREAM));
      assertIsTimeout(expectThrows(SolrServerException.class, () -> oldClient.request(req)));

      long newIdleTimeoutMs = timeToSendMs + 1000; // enough time to succeed
      try (var idleTimeoutChangedClient =
          new HttpJettySolrClient.Builder(url)
              .withHttpClient(oldClient)
              .withIdleTimeout(newIdleTimeoutMs, TimeUnit.MILLISECONDS)
              .build()) {
        assertNotEquals(
            oldClient.getIdleTimeoutMillis(), idleTimeoutChangedClient.getIdleTimeoutMillis());
        assertEquals(newIdleTimeoutMs, idleTimeoutChangedClient.getIdleTimeoutMillis());
        NamedList<Object> response = idleTimeoutChangedClient.request(req);
        String expect =
            IntStream.range(0, packets).mapToObj(String::valueOf).collect(Collectors.joining());
        assertEquals(expect, InputStreamResponseParser.consumeResponseToString(response));
      }
    }
  }

  @Test
  public void testRequestTimeoutWithHttpClient() throws Exception {
    String url = solrTestRule.getBaseUrl() + SLOW_STREAM_SERVLET_PATH;
    try (var oldClient =
        new HttpJettySolrClient.Builder(url)
            .withIdleTimeout(Long.MAX_VALUE, TimeUnit.MILLISECONDS)
            .withRequestTimeout(100, TimeUnit.MILLISECONDS)
            .build()) {

      try (var onlyBaseUrlChangedClient =
          new HttpJettySolrClient.Builder(url).withHttpClient(oldClient).build()) {
        // Client created with the same HTTP client should have the same behavior
        assertEquals(oldClient.getHttpClient(), onlyBaseUrlChangedClient.getHttpClient());
      }

      // too little time to succeed
      QueryRequest req = new QueryRequest();
      req.setResponseParser(new InputStreamResponseParser(FILE_STREAM));
      assertIsTimeout(expectThrows(SolrServerException.class, () -> oldClient.request(req)));

      int newRequestTimeoutMs = 10 * 1000; // enough time to succeed
      try (var requestTimeoutChangedClient =
          new HttpJettySolrClient.Builder(url)
              .withHttpClient(oldClient)
              .withRequestTimeout(newRequestTimeoutMs, TimeUnit.MILLISECONDS)
              .build()) {
        NamedList<Object> response = requestTimeoutChangedClient.request(req);
        assertEquals("0123456789", InputStreamResponseParser.consumeResponseToString(response));
      }
    }
  }

  private static void assertIsTimeout(Throwable t) {
    assertThat(t.getMessage(), containsStringIgnoringCase("Timeout"));
  }

  private static final long CONNECTION_MAX_DURATION_MS = 300;

  /** How long to keep sending requests before giving up on seeing a replaced connection. */
  private static final long CONNECTION_REPLACED_DEADLINE_MS = 20 * CONNECTION_MAX_DURATION_MS;

  @Test
  public void testConnectionMaxDurationIsApplied() throws Exception {
    for (boolean useHttp1_1 : new boolean[] {false, true}) {
      try (var client =
          new HttpJettySolrClient.Builder(solrTestRule.getBaseUrl())
              .useHttp1_1(useHttp1_1)
              .withConnectionMaxDuration(CONNECTION_MAX_DURATION_MS, TimeUnit.MILLISECONDS)
              .build()) {
        queryDefaultCollection(client);
        assertEquals(
            "useHttp1_1=" + useHttp1_1,
            CONNECTION_MAX_DURATION_MS,
            connectionPool(client).getMaxDuration());
      }
    }
  }

  @Test
  @SuppressWarnings("ReferenceEquality")
  public void testConnectionReplacedAfterMaxDuration() throws Exception {
    for (boolean useHttp1_1 : new boolean[] {false, true}) {
      try (var client =
          new HttpJettySolrClient.Builder(solrTestRule.getBaseUrl())
              .useHttp1_1(useHttp1_1)
              .withConnectionMaxDuration(CONNECTION_MAX_DURATION_MS, TimeUnit.MILLISECONDS)
              .build()) {
        TimeOut timeOut =
            new TimeOut(
                CONNECTION_REPLACED_DEADLINE_MS, TimeUnit.MILLISECONDS, TimeSource.NANO_TIME);
        AtomicReference<Connection> first = new AtomicReference<>();
        timeOut.waitFor(
            "no pooled connection, useHttp1_1=" + useHttp1_1,
            () -> {
              queryDefaultCollection(client);
              first.set(idleConnectionOrNull(client));
              return first.get() != null;
            });
        timeOut.waitFor(
            "connection was not replaced, useHttp1_1=" + useHttp1_1,
            () -> {
              queryDefaultCollection(client);
              Connection current = idleConnectionOrNull(client);
              return current != null && current != first.get();
            });
      }
    }
  }

  @Test
  public void testConnectionReusedWithoutMaxDuration() throws Exception {
    for (boolean useHttp1_1 : new boolean[] {false, true}) {
      try (var client =
          new HttpJettySolrClient.Builder(solrTestRule.getBaseUrl())
              .useHttp1_1(useHttp1_1)
              .build()) {
        queryDefaultCollection(client);
        Connection first = awaitIdleConnection(client);
        queryDefaultCollection(client);
        assertSame("useHttp1_1=" + useHttp1_1, first, awaitIdleConnection(client));
        assertEquals(0, connectionPool(client).getMaxDuration());
      }
    }
  }

  @Test
  public void testConnectionMaxDurationWithHttpClient() {
    try (var seed = new HttpJettySolrClient.Builder(solrTestRule.getBaseUrl()).build()) {
      expectThrows(
          IllegalArgumentException.class,
          () ->
              new HttpJettySolrClient.Builder(solrTestRule.getBaseUrl())
                  .withHttpClient(seed)
                  .withConnectionMaxDuration(CONNECTION_MAX_DURATION_MS, TimeUnit.MILLISECONDS)
                  .build());
    }
  }

  private static final int MAX_HTTP2_CONNECTIONS = 8;

  @Test
  public void testMaxHttp2ConnectionsPerHost() throws Exception {
    try (var client =
        new HttpJettySolrClient.Builder(solrTestRule.getBaseUrl())
            .useHttp1_1(false)
            .withMaxHttp2ConnectionsPerHost(MAX_HTTP2_CONNECTIONS)
            .build()) {
      queryDefaultCollection(client);
      assertEquals(MAX_HTTP2_CONNECTIONS, client.getHttpClient().getMaxConnectionsPerDestination());
      assertEquals(MAX_HTTP2_CONNECTIONS, connectionPool(client).getMaxConnectionCount());
    }
    try (var client =
        new HttpJettySolrClient.Builder(solrTestRule.getBaseUrl()).useHttp1_1(false).build()) {
      queryDefaultCollection(client);
      assertEquals(
          HttpJettySolrClient.DEFAULT_MAX_HTTP2_CONNECTIONS_PER_HOST,
          connectionPool(client).getMaxConnectionCount());
    }
  }

  @Test
  public void testMaxHttp2ConnectionsPerHostIgnoredForHttp1() {
    try (var client =
        new HttpJettySolrClient.Builder(solrTestRule.getBaseUrl())
            .useHttp1_1(true)
            .withMaxHttp2ConnectionsPerHost(MAX_HTTP2_CONNECTIONS)
            .build()) {
      assertEquals(
          new HttpClient().getMaxConnectionsPerDestination(),
          client.getHttpClient().getMaxConnectionsPerDestination());
    }
  }

  @Test
  public void testMaxHttp2ConnectionsPerHostValidation() {
    var builder = new HttpJettySolrClient.Builder(solrTestRule.getBaseUrl());
    expectThrows(IllegalArgumentException.class, () -> builder.withMaxHttp2ConnectionsPerHost(0));
  }

  private static final long CONNECTION_IDLE_TIMEOUT_MS = 200;

  /** How long to wait for the client to close an idle connection. */
  private static final long CONNECTION_CLOSED_DEADLINE_MS = 50 * CONNECTION_IDLE_TIMEOUT_MS;

  @Test
  public void testConnectionIdleTimeoutClosesIdleConnections() throws Exception {
    for (boolean useHttp1_1 : new boolean[] {false, true}) {
      try (var client =
          new HttpJettySolrClient.Builder(solrTestRule.getBaseUrl())
              .useHttp1_1(useHttp1_1)
              .withConnectionIdleTimeout(CONNECTION_IDLE_TIMEOUT_MS, TimeUnit.MILLISECONDS)
              .build()) {
        assertEquals(CONNECTION_IDLE_TIMEOUT_MS, client.getHttpClient().getIdleTimeout());
        queryDefaultCollection(client);
        new TimeOut(CONNECTION_CLOSED_DEADLINE_MS, TimeUnit.MILLISECONDS, TimeSource.NANO_TIME)
            .waitFor(
                "idle connection was not closed, useHttp1_1=" + useHttp1_1,
                () -> connectionPool(client).getConnectionCount() == 0);
        queryDefaultCollection(client);
      }
    }
  }

  @Test
  public void testNoConnectionIdleTimeoutByDefault() {
    try (var client = new HttpJettySolrClient.Builder(solrTestRule.getBaseUrl()).build()) {
      assertEquals(-1, client.getHttpClient().getIdleTimeout());
    }
  }

  @Test
  public void testConnectionOptionsWithHttpClient() {
    try (var seed = new HttpJettySolrClient.Builder(solrTestRule.getBaseUrl()).build()) {
      expectThrows(
          IllegalArgumentException.class,
          () ->
              new HttpJettySolrClient.Builder(solrTestRule.getBaseUrl())
                  .withHttpClient(seed)
                  .withMaxHttp2ConnectionsPerHost(MAX_HTTP2_CONNECTIONS)
                  .build());
      expectThrows(
          IllegalArgumentException.class,
          () ->
              new HttpJettySolrClient.Builder(solrTestRule.getBaseUrl())
                  .withHttpClient(seed)
                  .withConnectionIdleTimeout(CONNECTION_IDLE_TIMEOUT_MS, TimeUnit.MILLISECONDS)
                  .build());
    }
  }

  @Test
  public void testUnsetConnectionOptionsWithHttpClient() {
    try (var seed = new HttpJettySolrClient.Builder(solrTestRule.getBaseUrl()).build();
        var client =
            new HttpJettySolrClient.Builder(solrTestRule.getBaseUrl())
                .withHttpClient(seed)
                .withConnectionMaxDuration(0, TimeUnit.MILLISECONDS)
                .withConnectionIdleTimeout(0, TimeUnit.MILLISECONDS)
                .build()) {
      assertSame(seed.getHttpClient(), client.getHttpClient());
    }
  }

  @Test
  public void testHttp2ConnectionIdleTimeoutWarning() {
    try (LogListener warnLog =
        LogListener.warn(HttpJettySolrClient.class).substring("Connection idle timeout")) {
      try (var client =
          new HttpJettySolrClient.Builder(solrTestRule.getBaseUrl())
              .useHttp1_1(false)
              .withConnectionIdleTimeout(CONNECTION_IDLE_TIMEOUT_MS, TimeUnit.MILLISECONDS)
              .build()) {
        assertEquals(CONNECTION_IDLE_TIMEOUT_MS, client.getHttpClient().getIdleTimeout());
        assertNotNull(warnLog.pollMessage());
      }

      try (var client =
          new HttpJettySolrClient.Builder(solrTestRule.getBaseUrl())
              .useHttp1_1(true)
              .withConnectionIdleTimeout(CONNECTION_IDLE_TIMEOUT_MS, TimeUnit.MILLISECONDS)
              .build()) {
        assertEquals(CONNECTION_IDLE_TIMEOUT_MS, client.getHttpClient().getIdleTimeout());
      }

      try (var client =
          new HttpJettySolrClient.Builder(solrTestRule.getBaseUrl())
              .useHttp1_1(false)
              .withIdleTimeout(CONNECTION_IDLE_TIMEOUT_MS / 2, TimeUnit.MILLISECONDS)
              .withConnectionIdleTimeout(CONNECTION_IDLE_TIMEOUT_MS, TimeUnit.MILLISECONDS)
              .build()) {
        assertEquals(CONNECTION_IDLE_TIMEOUT_MS, client.getHttpClient().getIdleTimeout());
      }

      assertEquals(1, warnLog.getCount());
    }
  }

  private static void queryDefaultCollection(HttpJettySolrClient client) {
    try {
      client.query(DEFAULT_COLLECTION, new SolrQuery("*:*"));
    } catch (SolrServerException | IOException e) {
      throw new RuntimeException(e);
    }
  }

  private static AbstractConnectionPool connectionPool(HttpJettySolrClient client) {
    List<Destination> destinations = client.getHttpClient().getDestinations();
    assertEquals(1, destinations.size());
    return (AbstractConnectionPool) destinations.get(0).getConnectionPool();
  }

  /**
   * The pooled connection the next request would use, without opening a new one, or null if there
   * is none. Acquiring closes a connection that is past its max duration, so null is a normal
   * result when one is set.
   */
  private static Connection idleConnectionOrNull(HttpJettySolrClient client) {
    AbstractConnectionPool pool = connectionPool(client);
    Connection connection = pool.acquire(false);
    if (connection != null) {
      pool.release(connection);
    }
    return connection;
  }

  /** How long to wait for a connection to be released to the pool after its response. */
  private static final long CONNECTION_RELEASE_DEADLINE_MS = 5000;

  /**
   * The pooled connection the next request would use, waiting for it to be released. A request can
   * return before Jetty releases its connection, so with HTTP/1.1 the pool may briefly have no idle
   * connection. Only for clients without a max duration, where that is the only reason.
   */
  private static Connection awaitIdleConnection(HttpJettySolrClient client) throws Exception {
    AtomicReference<Connection> connection = new AtomicReference<>();
    new TimeOut(CONNECTION_RELEASE_DEADLINE_MS, TimeUnit.MILLISECONDS, TimeSource.NANO_TIME)
        .waitFor(
            "connection not released to " + connectionPool(client),
            () -> {
              connection.set(idleConnectionOrNull(client));
              return connection.get() != null;
            });
    return connection.get();
  }

  /* Missed tests : - set cookies via interceptor - invariant params - compression */
}
