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

import java.io.IOException;
import java.io.OutputStream;
import java.net.CookieHandler;
import java.net.CookieManager;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.http.HttpClient;
import java.net.http.HttpTimeoutException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import org.apache.lucene.util.NamedThreadFactory;
import org.apache.solr.client.api.util.SolrVersion;
import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.SolrServerException;
import org.apache.solr.client.solrj.request.GenericSolrRequest;
import org.apache.solr.client.solrj.request.JavaBinRequestWriter;
import org.apache.solr.client.solrj.request.QueryRequest;
import org.apache.solr.client.solrj.request.RequestWriter;
import org.apache.solr.client.solrj.request.SolrQuery;
import org.apache.solr.client.solrj.request.UpdateRequest;
import org.apache.solr.client.solrj.request.XMLRequestWriter;
import org.apache.solr.client.solrj.request.json.JsonQueryRequest;
import org.apache.solr.client.solrj.response.JavaBinResponseParser;
import org.apache.solr.client.solrj.response.ResponseParser;
import org.apache.solr.client.solrj.response.XMLResponseParser;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.params.CommonParams;
import org.apache.solr.common.params.MapSolrParams;
import org.apache.solr.common.util.ExecutorUtil;
import org.apache.solr.util.ErrorLogMuter;
import org.apache.solr.util.ServletFixtures.DebugServlet;
import org.junit.After;
import org.junit.Test;

public class HttpJdkSolrClientTest extends HttpSolrClientTestBase {

  @After
  public void workaroundToReleaseThreads_noClosableUntilJava21() {
    Thread[] threads = new Thread[Thread.currentThread().getThreadGroup().activeCount()];
    Thread.currentThread().getThreadGroup().enumerate(threads);
    Set<Thread> tSet =
        Arrays.stream(threads)
            .filter(Objects::nonNull)
            .filter(t -> t.getName().startsWith("HttpClient-"))
            .collect(Collectors.toSet());
    for (Thread t : tSet) {
      t.interrupt();
    }
    System.gc();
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
  public void testDelete() throws Exception {
    DebugServlet.clear();
    String url = solrTestRule.getBaseUrl() + DEBUG_SERVLET_PATH;
    try (HttpJdkSolrClient client = builder(url).build()) {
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
    String url = solrTestRule.getBaseUrl() + DEBUG_SERVLET_PATH;
    try (HttpJdkSolrClient client =
        builder(url).withResponseParser(new XMLResponseParser()).build()) {
      try {
        client.deleteByQuery("*:*");
      } catch (RemoteSolrException ignored) {
      }
      assertEquals("xml", DebugServlet.parameters.get(CommonParams.WT)[0]);
      validateDelete();
    }
  }

  /**
   * A large content-writing request whose connection drops while the body is still being written
   * must not leave the body-writing thread blocked forever in {@code RequestBodyPipe.awaitSpace()}.
   * The server accepts the connection but never reads the body, so the pipe buffer fills and the
   * writer blocks; when the connection is then reset the writer must be released (SOLR-17707).
   */
  @Test
  public void testStuckContentWritingThreadIsReleasedOnFailure() throws Exception {
    // A body far larger than the pipe's buffer and the socket buffers, so the writer is
    // still blocked in awaitSpace() when the connection drops.
    StringBuilder big = new StringBuilder();
    while (big.length() < 8 * 1024 * 1024) {
      big.append("id_").append(big.length()).append(' ');
    }
    UpdateRequest req = new UpdateRequest();
    req.deleteByQuery(big.toString());

    ExecutorService executor =
        ExecutorUtil.newMDCAwareCachedThreadPool(new NamedThreadFactory("solr-17707-writer"));
    try (StallThenResetServer server = new StallThenResetServer();
        HttpJdkSolrClient client =
            builder(server.baseUrl()).useHttp1_1(true).withRequestBodyExecutor(executor).build()) {

      CompletableFuture<?> cf = client.requestAsync(req, null);
      server.awaitConnected(30, TimeUnit.SECONDS);
      assertTrue(
          "the writer never blocked, so there is nothing to release",
          waitForBlockedWriter(true, 30, TimeUnit.SECONDS));
      server.resetAll(); // drop the connection under the in-flight write

      // The request settles (normally exceptionally, from the dropped connection); either way the
      // point of the test is the thread check below, so just wait for it to complete.
      cf.handle((r, t) -> null).get(30, TimeUnit.SECONDS);

      // The writer thread must not remain blocked in the pipe after the request has failed.
      assertTrue(
          "content-writing thread leaked, still blocked after failure",
          waitForBlockedWriter(false, 15, TimeUnit.SECONDS));
    } finally {
      ExecutorUtil.shutdownAndAwaitTermination(executor);
    }
  }

  /** Waits until there is, or isn't, a blocked writer. Returns false on timeout. */
  private static boolean waitForBlockedWriter(boolean expected, long timeout, TimeUnit unit)
      throws InterruptedException {
    long deadline = System.nanoTime() + unit.toNanos(timeout);
    while (System.nanoTime() < deadline) {
      if (hasBlockedWriterThread() == expected) {
        return true;
      }
      Thread.sleep(100);
    }
    return hasBlockedWriterThread() == expected;
  }

  private static boolean hasBlockedWriterThread() {
    Thread[] threads = new Thread[Thread.activeCount() * 2];
    int n = Thread.enumerate(threads);
    for (int i = 0; i < n; i++) {
      Thread t = threads[i];
      if (t != null && t.getName().startsWith("solr-17707-writer")) {
        for (StackTraceElement el : t.getStackTrace()) {
          if ("awaitSpace".equals(el.getMethodName())) {
            return true;
          }
        }
      }
    }
    return false;
  }

  /** A TCP server that accepts a connection, never reads the body, then resets on demand. */
  private static class StallThenResetServer implements AutoCloseable {
    private final ServerSocket serverSocket;
    private final List<Socket> accepted = Collections.synchronizedList(new ArrayList<>());
    private final CountDownLatch connected = new CountDownLatch(1);
    private final AtomicBoolean closed = new AtomicBoolean(false);

    StallThenResetServer() throws IOException {
      this.serverSocket = new ServerSocket(0);
      Thread acceptThread =
          new Thread(
              () -> {
                while (!serverSocket.isClosed()) {
                  try {
                    Socket s = serverSocket.accept();
                    s.setSoLinger(true, 0); // close() sends RST rather than FIN
                    accepted.add(s);
                    connected.countDown();
                    // never read the body: the client's send buffer and the pipe fill up
                  } catch (IOException ignored) {
                    return;
                  }
                }
              },
              "solr-17707-stall-server");
      acceptThread.setDaemon(true);
      acceptThread.start();
    }

    String baseUrl() {
      return "http://127.0.0.1:" + serverSocket.getLocalPort() + "/solr";
    }

    void awaitConnected(long timeout, TimeUnit unit) throws InterruptedException {
      connected.await(timeout, unit);
    }

    void resetAll() {
      for (Socket s : accepted) {
        try {
          s.close();
        } catch (IOException ignored) {
          // ignore
        }
      }
    }

    @Override
    public void close() throws IOException {
      if (closed.compareAndSet(false, true)) {
        resetAll();
        serverSocket.close();
      }
    }
  }

  @Override
  protected void testQuerySetup(SolrRequest.METHOD method, ResponseParser rp) throws Exception {
    DebugServlet.clear();
    if (rp instanceof XMLResponseParser) {
      DebugServlet.addResponseHeader("Content-Type", "application/xml; charset=UTF-8");
      DebugServlet.responseBodyByQueryFragment.put(
          "", "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<response />");
    } else {
      DebugServlet.addResponseHeader("Content-Type", "application/octet-stream");
      DebugServlet.responseBodyByQueryFragment.put("", javabinResponse());
    }
    String url = solrTestRule.getBaseUrl() + DEBUG_SERVLET_PATH;
    SolrQuery q = new SolrQuery("foo");
    q.setParam("a", MUST_ENCODE);
    q.setParam("case_sensitive_param", "lowercase");
    q.setParam("CASE_SENSITIVE_PARAM", "uppercase");
    HttpJdkSolrClient.Builder b = builder(url);
    if (rp != null) {
      b.withResponseParser(rp);
    }
    try (HttpJdkSolrClient client = b.build()) {
      client.query(q, method);
      assertEquals(
          client.getParser().getWriterType(), DebugServlet.parameters.get(CommonParams.WT)[0]);
    }
  }

  @Test
  public void testRequestWithBaseUrl() throws Exception {
    DebugServlet.clear();
    DebugServlet.addResponseHeader("Content-Type", "application/octet-stream");
    DebugServlet.responseBodyByQueryFragment.put("", javabinResponse());
    String someOtherUrl = solrTestRule.getBaseUrl() + "/some/other/base/url";
    String intendedUrl = solrTestRule.getBaseUrl() + DEBUG_SERVLET_PATH;
    SolrQuery q = new SolrQuery("foo");
    q.setParam("a", MUST_ENCODE);

    HttpJdkSolrClient.Builder b =
        builder(someOtherUrl).withResponseParser(new JavaBinResponseParser());
    try (HttpJdkSolrClient client = b.build()) {
      client.requestWithBaseUrl(intendedUrl, new QueryRequest(q, SolrRequest.METHOD.GET), null);
      assertEquals(
          client.getParser().getWriterType(), DebugServlet.parameters.get(CommonParams.WT)[0]);
    }
  }

  @Test
  public void testGetById() throws Exception {
    DebugServlet.clear();
    try (HttpJdkSolrClient client =
        builder(solrTestRule.getBaseUrl() + DEBUG_SERVLET_PATH).build()) {
      super.testGetById(client);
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
  public void testTimeout() throws Exception {
    try (var client =
        (HttpJdkSolrClient)
            builder(solrTestRule.getBaseUrl() + SLOW_SERVLET_PATH, 500, 500).build()) {
      var e = assertThrows(SolrServerException.class, () -> client.query(new SolrQuery("*:*")));
      assertTrue(e.getMessage().contains("timeout") || e.getMessage().contains("Timeout"));
    }
  }

  @Test
  public void test0IdleTimeout() throws Exception {
    SolrQuery q = new SolrQuery("*:*");
    try (HttpJdkSolrClient client =
        (HttpJdkSolrClient)
            builder(solrTestRule.getBaseUrl() + DEBUG_SERVLET_PATH, DEFAULT_CONNECTION_TIMEOUT, 0)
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
    try (HttpJdkSolrClient client =
        (HttpJdkSolrClient)
            builder(solrTestRule.getBaseUrl() + SLOW_SERVLET_PATH, DEFAULT_CONNECTION_TIMEOUT, 0)
                .withRequestTimeout(500, TimeUnit.MILLISECONDS)
                .build()) {
      client.query(q, SolrRequest.METHOD.GET);
      fail("No exception thrown.");
    } catch (SolrServerException e) {
      assertTrue(e.getMessage().contains("timeout") || e.getMessage().contains("Timeout"));
    }
  }

  @Test
  public void testFollowRedirect() throws Exception {
    final String clientUrl = solrTestRule.getBaseUrl() + REDIRECT_SERVLET_PATH;
    try (HttpJdkSolrClient client = builder(clientUrl).withFollowRedirects(true).build()) {
      SolrQuery q = new SolrQuery("*:*");
      client.query(q);
    }
  }

  @Test
  public void testDoNotFollowRedirect() throws Exception {
    final String clientUrl = solrTestRule.getBaseUrl() + REDIRECT_SERVLET_PATH;
    try (HttpJdkSolrClient client = builder(clientUrl).withFollowRedirects(false).build()) {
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
    try (HttpJdkSolrClient client = builder(clientUrl).build()) {

      SolrServerException e = expectThrows(SolrServerException.class, () -> client.query(q));
      assertTrue(e.getMessage().contains("redirect"));
    }

    try (HttpJdkSolrClient client = builder(clientUrl).withFollowRedirects(true).build()) {
      // shouldn't throw an exception
      client.query(q);
    }

    // set explicit false for following redirects
    try (HttpJdkSolrClient client = builder(clientUrl).withFollowRedirects(false).build()) {

      SolrServerException e = expectThrows(SolrServerException.class, () -> client.query(q));
      assertTrue(e.getMessage().contains("redirect"));
    }
  }

  public void testSolrExceptionCodeNotFromSolr() throws IOException, SolrServerException {
    try (HttpJdkSolrClient client =
        builder(solrTestRule.getBaseUrl() + DEBUG_SERVLET_PATH).build()) {
      super.testSolrExceptionCodeNotFromSolr(client);
    } finally {
      DebugServlet.clear();
    }
  }

  @Test
  public void testUpdateDefault() throws Exception {
    String url = solrTestRule.getBaseUrl() + DEBUG_SERVLET_PATH;
    try (HttpJdkSolrClient client = builder(url).build()) {
      testUpdate(client, WT.JAVABIN, "application/javabin", MUST_ENCODE);
    }
  }

  @Test
  public void testUpdateXml() throws Exception {
    testUpdateXml(false);
  }

  @Test
  public void testUpdateXmlWithHttp11() throws Exception {
    testUpdateXml(true);
  }

  private void testUpdateXml(boolean http11) throws Exception {
    String url = solrTestRule.getBaseUrl() + DEBUG_SERVLET_PATH;

    // 64k+ post body, just to be sure we are using the [in|out]put streams correctly.
    String value = "A".repeat(65536);

    try (HttpJdkSolrClient client =
        builder(url)
            .withRequestWriter(new XMLRequestWriter())
            .withResponseParser(new XMLResponseParser())
            .useHttp1_1(http11)
            .build()) {
      testUpdate(client, HttpSolrClientTestBase.WT.XML, "application/xml; charset=UTF-8", value);
      if (http11) {
        assertEquals(HttpClient.Version.HTTP_1_1, client.httpClient.version());
        assertNull(
            "The HEAD request should not be performed if already forcing Http/1.1.",
            client.headSucceededByBaseUri.get(baseUri()));
      } else {
        assertEquals(HttpClient.Version.HTTP_2, client.httpClient.version());
      }
      assertNoHeadRequestWithSsl(client);
    }
  }

  @Test
  public void testUpdateJavabin() throws Exception {
    String url = solrTestRule.getBaseUrl() + DEBUG_SERVLET_PATH;
    try (HttpJdkSolrClient client =
        builder(url)
            .withRequestWriter(new JavaBinRequestWriter())
            .withResponseParser(new JavaBinResponseParser())
            .build()) {
      testUpdate(client, WT.JAVABIN, "application/javabin", MUST_ENCODE);
      assertNoHeadRequestWithSsl(client);
    }
  }

  @Test
  public void testCollectionParameters() throws IOException, SolrServerException {
    HttpJdkSolrClient baseUrlClient =
        builder(solrTestRule.getBaseUrl()).withDefaultCollection(null).build();
    HttpJdkSolrClient collection1UrlClient =
        builder(solrTestRule.getBaseUrl() + "/" + DEFAULT_COLLECTION)
            .withDefaultCollection(null)
            .build();
    testCollectionParameters(baseUrlClient, collection1UrlClient);
  }

  @Test
  @Override
  public void testQueryString() throws Exception {
    super.testQueryString();
  }

  @Test
  public void testGetRawStream() throws Exception {
    try (HttpJdkSolrClient client =
        (HttpJdkSolrClient)
            builder(
                    solrTestRule.getBaseUrl() + DEBUG_SERVLET_PATH,
                    DEFAULT_CONNECTION_TIMEOUT,
                    DEFAULT_CONNECTION_TIMEOUT)
                .build()) {
      super.testGetRawStream(client);
    }
  }

  @Test
  public void testSetCredentialsExplicitly() throws Exception {
    try (HttpJdkSolrClient client =
        builder(solrTestRule.getBaseUrl() + DEBUG_SERVLET_PATH)
            .withBasicAuthCredentials("foo", "explicit")
            .build()) {
      super.testSetCredentialsExplicitly(client);
    }
  }

  @Test
  public void testPerRequestCredentials() throws Exception {
    try (HttpJdkSolrClient client =
        builder(solrTestRule.getBaseUrl() + DEBUG_SERVLET_PATH)
            .withBasicAuthCredentials("foo2", "explicit")
            .build()) {
      super.testPerRequestCredentials(client);
    }
  }

  @Test
  public void testNoCredentials() throws Exception {
    try (HttpJdkSolrClient client =
        builder(solrTestRule.getBaseUrl() + DEBUG_SERVLET_PATH).build()) {
      super.testNoCredentials(client);
    }
  }

  @Test
  public void testUseOptionalCredentials() throws Exception {
    // username foo, password with embedded colon separator is "expli:cit".
    try (HttpJdkSolrClient client =
        builder(solrTestRule.getBaseUrl() + DEBUG_SERVLET_PATH)
            .withOptionalBasicAuthCredentials("foo:expli:cit")
            .build()) {
      super.testUseOptionalCredentials(client);
    }
  }

  @Test
  public void testUseOptionalCredentialsWithNull() throws Exception {
    try (HttpJdkSolrClient client =
        builder(solrTestRule.getBaseUrl() + DEBUG_SERVLET_PATH)
            .withOptionalBasicAuthCredentials(null)
            .build()) {
      super.testUseOptionalCredentialsWithNull(client);
    }
  }

  @Test
  public void testContentTypeToEncoding() throws Exception {
    try (HttpJdkSolrClient client = builder(solrTestRule.getBaseUrl()).build()) {
      assertEquals("UTF-8", client.contentTypeToEncoding("application/xml; charset=UTF-8"));
      assertNull(client.contentTypeToEncoding("application/vnd.apache.solr.javabin"));
      assertNull(client.contentTypeToEncoding("application/octet-stream"));
      assertNull(client.contentTypeToEncoding("multipart/form-data; boundary=something"));
      queryToHelpJdkReleaseThreads(client);
    }
  }

  @Test
  public void testPassedInExecutorNotShutdown() throws Exception {
    ExecutorService myExecutor = null;
    try {
      myExecutor = ExecutorUtil.newMDCAwareSingleThreadExecutor(new NamedThreadFactory("tpiens"));
      try (HttpJdkSolrClient client =
          builder(solrTestRule.getBaseUrl()).withExecutor(myExecutor).build()) {
        assertEquals(myExecutor, client.executor);
        queryToHelpJdkReleaseThreads(client);
      }
      assertFalse(myExecutor.isShutdown());
    } finally {
      try {
        myExecutor.shutdownNow();
      } catch (Exception e1) {
        // ignore
      }
    }
  }

  @Test
  public void testPassedInRequestBodyExecutorIsUsedAndNotShutdown() throws Exception {
    DebugServlet.clear();
    DebugServlet.addResponseHeader("Content-Type", "application/octet-stream");
    DebugServlet.responseBodyByQueryFragment.put("", javabinResponse());
    var bodyExecutor =
        (ThreadPoolExecutor)
            ExecutorUtil.newMDCAwareCachedThreadPool(new NamedThreadFactory("tpirbe"));
    try {
      try (HttpJdkSolrClient client =
          builder(solrTestRule.getBaseUrl() + DEBUG_SERVLET_PATH)
              .withRequestBodyExecutor(bodyExecutor)
              .build()) {
        client.deleteById("id");
        assertEquals("body not written on the given executor", 1, bodyExecutor.getTaskCount());
      }
      assertFalse(bodyExecutor.isShutdown());
    } finally {
      ExecutorUtil.shutdownAndAwaitTermination(bodyExecutor);
    }
  }

  /**
   * A per-task virtual thread ends as soon as it has written the body, which may be before the body
   * has been read.
   */
  @Test
  public void testRequestBodyWrittenOnVirtualThread() throws Exception {
    DebugServlet.clear();
    DebugServlet.addResponseHeader("Content-Type", "application/octet-stream");
    DebugServlet.responseBodyByQueryFragment.put("", javabinResponse());
    byte[] body = new byte[1024 * 1024]; // far larger than the pipe's buffer
    random().nextBytes(body);
    var writtenOnVirtualThread = new AtomicBoolean();
    // not an UpdateRequest: writing one reads system properties, and virtual threads have no
    // permissions under the tests' security manager
    var req =
        postWithBody(
            os -> {
              writtenOnVirtualThread.set(Thread.currentThread().isVirtual());
              os.write(body);
            });
    try (ExecutorService bodyExecutor = Executors.newVirtualThreadPerTaskExecutor();
        HttpJdkSolrClient client =
            builder(solrTestRule.getBaseUrl() + DEBUG_SERVLET_PATH)
                .withRequestBodyExecutor(bodyExecutor)
                .build()) {
      req.process(client);
    }
    assertTrue("body not written on a virtual thread", writtenOnVirtualThread.get());
    assertArrayEquals(body, DebugServlet.requestBody);
  }

  /** The server must not take the part that was written for the whole body. */
  @Test
  public void testFailureToWriteRequestBodyFailsRequest() throws Exception {
    DebugServlet.clear();
    DebugServlet.addResponseHeader("Content-Type", "application/octet-stream");
    DebugServlet.responseBodyByQueryFragment.put("", javabinResponse());
    byte[] partOfBody = new byte[100_000];
    for (Exception failure :
        List.of(new IOException("cannot write"), new IllegalStateException("cannot write"))) {
      var req =
          postWithBody(
              os -> {
                try (os) { // closing the stream is no sign of success
                  os.write(partOfBody);
                  if (failure instanceof IOException e) {
                    throw e;
                  }
                  throw (RuntimeException) failure;
                }
              });
      try (ErrorLogMuter errors = ErrorLogMuter.substring("Cannot write Content Stream");
          HttpJdkSolrClient client =
              builder(solrTestRule.getBaseUrl() + DEBUG_SERVLET_PATH).build()) {
        Exception e = expectThrows(IOException.class, () -> req.process(client));
        assertSame("cause is missing", failure, SolrException.getRootCause(e));
        e =
            expectThrows(
                ExecutionException.class,
                () -> client.requestAsync(req, null).get(30, TimeUnit.SECONDS));
        assertSame("cause is missing", failure, SolrException.getRootCause(e));
        assertEquals(2, errors.getCount());
      }
    }
  }

  @Test
  public void testRequestTimesOutWhileBodyWaitsForExecutor() throws Exception {
    ExecutorService bodyExecutor =
        ExecutorUtil.newMDCAwareSingleThreadExecutor(new NamedThreadFactory("busy"));
    var release = new CountDownLatch(1);
    try (HttpJdkSolrClient client =
        builder(solrTestRule.getBaseUrl() + DEBUG_SERVLET_PATH)
            .withRequestTimeout(1, TimeUnit.SECONDS)
            .withRequestBodyExecutor(bodyExecutor)
            .build()) {
      var busy = bodyExecutor.submit(() -> release.await(30, TimeUnit.SECONDS));
      var req = postWithBody(os -> os.write(1));
      Exception e = expectThrows(SolrServerException.class, () -> req.process(client));
      assertTrue(e.toString(), e.getCause() instanceof HttpTimeoutException);
      assertFalse("timed out only once the executor was free", busy.isDone());
    } finally {
      release.countDown();
      ExecutorUtil.shutdownAndAwaitTermination(bodyExecutor);
    }
  }

  private interface BodyWriter {
    void write(OutputStream os) throws IOException;
  }

  private static GenericSolrRequest postWithBody(BodyWriter writer) {
    return new GenericSolrRequest(SolrRequest.METHOD.POST, "/update")
        .setContentWriter(
            new RequestWriter.ContentWriter() {
              @Override
              public void write(OutputStream os) throws IOException {
                writer.write(os);
              }

              @Override
              public String getContentType() {
                return "application/octet-stream";
              }
            });
  }

  @Test
  public void testDefaultRequestBodyExecutorIsShutdown() throws Exception {
    ExecutorService bodyExecutor;
    try (HttpJdkSolrClient client = builder(solrTestRule.getBaseUrl()).build()) {
      bodyExecutor = client.requestBodyExecutor;
      assertFalse(bodyExecutor.isShutdown());
      queryToHelpJdkReleaseThreads(client);
    }
    assertTrue(bodyExecutor.isShutdown());
  }

  @Test
  public void testWithHttpClientCarriesOverPassedInRequestBodyExecutor() throws Exception {
    String url = solrTestRule.getBaseUrl();
    ExecutorService bodyExecutor =
        ExecutorUtil.newMDCAwareCachedThreadPool(new NamedThreadFactory("tpirbe"));
    try (HttpJdkSolrClient original = builder(url).withRequestBodyExecutor(bodyExecutor).build();
        HttpJdkSolrClient derived = builder(url).withHttpClient(original).build()) {
      assertSame(bodyExecutor, derived.requestBodyExecutor);
      queryToHelpJdkReleaseThreads(original);
      queryToHelpJdkReleaseThreads(derived);
    } finally {
      ExecutorUtil.shutdownAndAwaitTermination(bodyExecutor);
    }
  }

  /** The original client shuts its default pool down, so a derived client must not depend on it. */
  @Test
  public void testWithHttpClientDoesNotShareDefaultRequestBodyExecutor() throws Exception {
    String url = solrTestRule.getBaseUrl();
    try (HttpJdkSolrClient original = builder(url).build();
        HttpJdkSolrClient derived = builder(url).withHttpClient(original).build()) {
      assertNotSame(original.requestBodyExecutor, derived.requestBodyExecutor);
      queryToHelpJdkReleaseThreads(original);
      queryToHelpJdkReleaseThreads(derived);
    }
  }

  @Test
  public void testCookieHandlerSettingHonored() throws Exception {
    CookieHandler myCookieHandler = new CookieManager();
    try (HttpJdkSolrClient client =
        builder(solrTestRule.getBaseUrl()).withCookieHandler(myCookieHandler).build()) {
      assertEquals(myCookieHandler, client.httpClient.cookieHandler().get());
      queryToHelpJdkReleaseThreads(client);
    }
  }

  @Test
  public void testMaybeTryHeadRequestHasContentType() throws Exception {
    DebugServlet.clear();
    String url = solrTestRule.getBaseUrl() + DEBUG_SERVLET_PATH;
    try (HttpJdkSolrClient client = builder(url).build()) {
      assertTrue(client.maybeTryHeadRequest(url));

      // if https, the client won't attempt a HEAD request
      if (!client.headSucceededByBaseUri.isEmpty()) {
        assertEquals("head", DebugServlet.lastMethod);
        assertTrue(DebugServlet.headers.containsKey("content-type"));
      }
    }
  }

  @Test(timeout = 30000)
  public void testConcurrentStreamedBodiesDoNotDeadlockWithHttp1() throws Exception {
    DebugServlet.clear();
    DebugServlet.addResponseHeader("Content-Type", "application/octet-stream");
    DebugServlet.responseBodyByQueryFragment.put("", javabinResponse());
    String url = solrTestRule.getBaseUrl() + DEBUG_SERVLET_PATH;

    int concurrency = 8;
    ExecutorService callers =
        ExecutorUtil.newMDCAwareFixedThreadPool(concurrency, new NamedThreadFactory("test-caller"));

    try (HttpJdkSolrClient client = builder(url).useHttp1_1(true).build()) {
      List<CompletableFuture<Void>> futures = new ArrayList<>(concurrency);
      for (int i = 0; i < concurrency; i++) {
        futures.add(
            CompletableFuture.runAsync(
                () -> {
                  JsonQueryRequest q = buildLargeBodyQuery();
                  try {
                    q.process(client);
                  } catch (SolrServerException | IOException e) {
                    throw new RuntimeException(e);
                  }
                },
                callers));
      }
      CompletableFuture.allOf(futures.toArray(new CompletableFuture<?>[0]))
          .get(30, TimeUnit.SECONDS);
    } finally {
      ExecutorUtil.shutdownAndAwaitTermination(callers);
    }
  }

  private static JsonQueryRequest buildLargeBodyQuery() {
    StringBuilder filter = new StringBuilder("id:(");
    for (int i = 0; i < 400; i++) {
      if (i > 0) {
        filter.append(" OR ");
      }
      filter.append("value_").append(i);
    }
    filter.append(')');
    JsonQueryRequest q = new JsonQueryRequest();
    q.setQuery("*:*");
    q.withFilter(filter.toString());
    return q;
  }

  /**
   * This is not required for any test, but there appears to be a bug in the JDK client where it
   * does not release all threads if the client has not performed any queries, even after a forced
   * full gc (see "after" in this test class).
   *
   * @param client the client
   */
  private void queryToHelpJdkReleaseThreads(HttpJdkSolrClient client) throws Exception {
    client.query("collection1", new MapSolrParams(Map.of("q", "*:*")));
  }

  private void assertNoHeadRequestWithSsl(HttpJdkSolrClient client) {
    if (isSSLMode()) {
      assertNull(
          "The HEAD request should not be performed if using SSL.",
          client.headSucceededByBaseUri.get(baseUri()));
    }
  }

  private URI baseUri() {
    try {
      return new URI(solrTestRule.getBaseUrl());
    } catch (URISyntaxException e) {
      throw new RuntimeException(e);
    }
  }

  @Override
  protected String expectedUserAgent() {
    return "Solr[" + HttpJdkSolrClient.class.getName() + "] " + SolrVersion.LATEST_STRING;
  }

  @Override
  @SuppressWarnings(value = "unchecked")
  protected <B extends HttpSolrClient.BuilderBase<?, ?>> B builder(
      String url, int connectionTimeout, int socketTimeout) {
    HttpJdkSolrClient.Builder b =
        new HttpJdkSolrClient.Builder(url)
            .withConnectionTimeout(connectionTimeout, TimeUnit.MILLISECONDS)
            .withIdleTimeout(socketTimeout, TimeUnit.MILLISECONDS)
            .withDefaultCollection(DEFAULT_COLLECTION)
            .withSSLContext(MockTrustManager.ALL_TRUSTING_SSL_CONTEXT);
    return (B) b;
  }

  private HttpJdkSolrClient.Builder builder(String url) {
    return builder(url, DEFAULT_CONNECTION_TIMEOUT, DEFAULT_CONNECTION_TIMEOUT);
  }

  private byte[] javabinResponse() {
    String[] str = JAVABIN_STR.split(" ");
    byte[] bytes = new byte[str.length];
    for (int i = 0; i < str.length; i++) {
      bytes[i] = (byte) Integer.decode("#" + str[i]).intValue();
    }
    return bytes;
  }

  private static final String JAVABIN_STR =
      "02 A2 e0 2e 72 65 73 70 6f "
          + "6e 73 65 48 65 61 64 65 72 "
          + "a4 e0 2b 7a 6b 43 6f 6e 6e "
          + "65 63 74 65 64 01 e0 26 73 "
          + "74 61 74 75 73 06 00 00 00 "
          + "00 e0 25 51 54 69 6d 65 06 "
          + "00 00 00 00 e0 26 70 61 72 "
          + "61 6d 73 a4 e0 21 71 21 7a "
          + "e0 24 72 6f 77 73 21 30 e0 "
          + "22 77 74 27 6a 61 76 61 62 "
          + "69 6e e0 27 76 65 72 73 69 "
          + "6f 6e 21 32 e0 28 72 65 73 "
          + "70 6f 6e 73 65 0c 84 60 60 "
          + "00 01 80";
}
