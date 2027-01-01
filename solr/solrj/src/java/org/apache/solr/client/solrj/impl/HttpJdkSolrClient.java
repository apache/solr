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
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PipedInputStream;
import java.io.PipedOutputStream;
import java.io.UncheckedIOException;
import java.lang.invoke.MethodHandles;
import java.net.CookieHandler;
import java.net.InetSocketAddress;
import java.net.ProxySelector;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.net.ssl.SSLContext;
import org.apache.solr.client.api.util.SolrVersion;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.SolrServerException;
import org.apache.solr.client.solrj.request.QueryRequest;
import org.apache.solr.client.solrj.request.RequestWriter;
import org.apache.solr.client.solrj.response.ResponseParser;
import org.apache.solr.client.solrj.util.ClientUtils;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.params.CommonParams;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.util.ExecutorUtil;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.common.util.ObjectReleaseTracker;
import org.apache.solr.common.util.SolrNamedThreadFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A SolrClient implementation that communicates to a Solr server using the built-in Java 11+ Http
 * Client. This client is targeted for those users who wish to minimize application dependencies.
 * This client will connect to solr using Http/2 but can seamlessly downgrade to Http/1.1 when
 * connecting to Solr hosts running on older versions. Uses two {@link
 * java.util.concurrent.ThreadPoolExecutor}, one for {@link HttpClient} (consumer) and one for
 * writing request bodies (producer). Both are unbounded cached thread pools (maximumPoolSize =
 * Integer.MAX_VALUE).
 *
 * <p>A successful HTTP response with a failed or incomplete streamed write raises a {@link
 * RequestBodyWriteException}. A parsed server error retains a detected write failure as a
 * suppressed exception. A raw HTTP error response carries only the server's response.
 */
public class HttpJdkSolrClient extends HttpSolrClient {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  private static final String USER_AGENT =
      "Solr[" + MethodHandles.lookup().lookupClass().getName() + "] " + SolrVersion.LATEST_STRING;

  protected HttpClient httpClient;

  /**
   * Executor used to stream (produce) request bodies into the pipe consumed by the JDK HttpClient.
   */
  protected ExecutorService requestBodyExecutor;

  /** Dedicated executor handed to the JDK HttpClient */
  protected ExecutorService executor;

  private boolean forceHttp11;

  private final boolean shutdownExecutor;

  /** The JDK's {@link HttpRequest#timeout} only bounds the wait for the response headers. */
  private final Duration responseHeadersTimeout;

  /**
   * {@link ExecutorService} on {@link HttpJdkSolrClient.Builder} is used for {@link HttpClient}
   * only.
   */
  protected HttpJdkSolrClient(String serverBaseUrl, HttpJdkSolrClient.Builder builder) {
    super(serverBaseUrl, builder);
    HttpClient.Builder httpClientBuilder = HttpClient.newBuilder();

    HttpClient.Redirect followRedirects =
        Boolean.TRUE.equals(builder.getFollowRedirects())
            ? HttpClient.Redirect.NORMAL
            : HttpClient.Redirect.NEVER;
    httpClientBuilder.followRedirects(followRedirects);

    httpClientBuilder.connectTimeout(
        Duration.of(builder.getConnectionTimeoutMillis(), ChronoUnit.MILLIS));
    // note: the JDK client can't enforce an idle timeout while reading the body.
    this.responseHeadersTimeout =
        Duration.ofMillis(
            requestTimeoutMillis > 0 ? requestTimeoutMillis : builder.getIdleTimeoutMillis());

    if (builder.sslContext != null) {
      httpClientBuilder.sslContext(builder.sslContext);
    }

    if (builder.getExecutor() != null) {
      this.executor = builder.getExecutor();
      this.shutdownExecutor = false;
    } else {
      this.executor =
          ExecutorUtil.newMDCAwareCachedThreadPool(
              new SolrNamedThreadFactory(this.getClass().getSimpleName()));
      this.shutdownExecutor = true;
    }
    httpClientBuilder.executor(this.executor);

    this.requestBodyExecutor =
        ExecutorUtil.newMDCAwareCachedThreadPool(
            new SolrNamedThreadFactory(this.getClass().getSimpleName() + "-reqBody"));

    if (builder.shouldUseHttp1_1()) {
      this.forceHttp11 = true;
      httpClientBuilder.version(HttpClient.Version.HTTP_1_1);
    }

    if (builder.cookieHandler != null) {
      httpClientBuilder.cookieHandler(builder.cookieHandler);
    }

    if (builder.getProxyHost() != null) {
      if (builder.isProxyIsSocks4()) {
        log.warn(
            "Socks4 is likely not supported by this client.  See https://bugs.openjdk.org/browse/JDK-8214516");
      }
      httpClientBuilder.proxy(
          ProxySelector.of(new InetSocketAddress(builder.getProxyHost(), builder.getProxyPort())));
    }
    this.httpClient = httpClientBuilder.build();

    assert ObjectReleaseTracker.track(this);
  }

  protected CompletableFuture<HttpResponse<InputStream>> requestInputStreamAsync(
      String baseUrl, final SolrRequest<?> solrRequest, String collection) {
    try {
      PreparedRequest pReq = prepareRequest(baseUrl, solrRequest, collection);
      var exchange =
          httpClient.sendAsync(pReq.reqb.build(), HttpResponse.BodyHandlers.ofInputStream());
      return propagateCancellation(exchange, exchange.handle(pReq::finishContentWriting), pReq);
    } catch (Exception e) {
      CompletableFuture<HttpResponse<InputStream>> cf = new CompletableFuture<>();
      cf.completeExceptionally(e);
      return cf;
    }
  }

  @Override
  public CompletableFuture<NamedList<Object>> requestAsync(
      final SolrRequest<?> solrRequest, String collection) {
    try {
      PreparedRequest pReq = prepareRequest(null, solrRequest, collection);
      var exchange =
          httpClient.sendAsync(pReq.reqb.build(), HttpResponse.BodyHandlers.ofInputStream());
      var result =
          exchange
              .handle(pReq::finishContentWriting)
              .thenApply(
                  httpResponse -> {
                    try {
                      return processErrorsAndResponse(
                          solrRequest, pReq.parserToUse, httpResponse, pReq.url);
                    } catch (SolrException e) {
                      throw pReq.withServerFailure(e);
                    } catch (SolrServerException e) {
                      throw new RuntimeException(e);
                    }
                  });
      return propagateCancellation(exchange, result, pReq);
    } catch (Exception e) {
      CompletableFuture<NamedList<Object>> cf = new CompletableFuture<>();
      cf.completeExceptionally(e);
      return cf;
    }
  }

  private static <T> CompletableFuture<T> propagateCancellation(
      CompletableFuture<HttpResponse<InputStream>> exchange,
      CompletableFuture<T> result,
      PreparedRequest request) {
    AtomicReference<HttpResponse<InputStream>> received = new AtomicReference<>();
    exchange.thenAccept(
        response -> {
          received.set(response);
          if (result.isCancelled()) closeCancelledResponse(response);
        });
    result.whenComplete(
        (value, failure) -> {
          if (result.isCancelled()) {
            request.releaseContentWriting();
            exchange.cancel(true);
            HttpResponse<InputStream> response = received.get();
            if (response != null) closeCancelledResponse(response);
          }
        });
    return result;
  }

  private static void closeCancelledResponse(HttpResponse<InputStream> response) {
    try {
      response.body().close();
    } catch (IOException e) {
      log.warn("Could not close cancelled response", e);
    }
  }

  @Override
  public NamedList<Object> requestWithBaseUrl(
      String baseUrl, SolrRequest<?> solrRequest, String collection)
      throws SolrServerException, IOException {
    PreparedRequest pReq = prepareRequest(baseUrl, solrRequest, collection);
    HttpResponse<InputStream> response = null;
    try {
      response = httpClient.send(pReq.reqb.build(), HttpResponse.BodyHandlers.ofInputStream());
      pReq.checkContentWriting(response);
      return processErrorsAndResponse(solrRequest, pReq.parserToUse, response, pReq.url);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new RuntimeException(e);
    } catch (HttpTimeoutException e) {
      RequestBodyWriteException bodyFailure = pReq.writerFailure(e);
      if (bodyFailure != null) throw bodyFailure;
      throw new SolrServerException(
          "Timeout occurred while waiting response from server at: " + pReq.url, e);
    } catch (IOException e) {
      RequestBodyWriteException bodyFailure = pReq.writerFailure(e);
      if (bodyFailure != null) throw bodyFailure;
      throw e;
    } catch (SolrException se) {
      throw pReq.withServerFailure(se);
    } catch (RuntimeException e) {
      throw new SolrServerException(e);
    } finally {
      pReq.releaseContentWriting();

      // See
      // https://docs.oracle.com/en/java/javase/17/docs/api/java.net.http/java/net/http/HttpResponse.BodySubscribers.html#ofInputStream()
      if (!wantStream(pReq.parserToUse)) {
        try {
          response.body().close();
        } catch (Exception e1) {
          // ignore
        }
      }
    }
  }

  @Override
  public NamedList<Object> request(SolrRequest<?> solrRequest, String collection)
      throws SolrServerException, IOException {
    return requestWithBaseUrl(null, solrRequest, collection);
  }

  protected PreparedRequest prepareRequest(
      String overrideBaseUrl, SolrRequest<?> solrRequest, String collection)
      throws SolrServerException, IOException {
    checkClosed();
    if (ClientUtils.shouldApplyDefaultCollection(collection, solrRequest)) {
      collection = defaultCollection;
    }
    String url;
    if (overrideBaseUrl != null) {
      url = ClientUtils.buildRequestUrl(solrRequest, overrideBaseUrl, collection);
    } else {
      url = getRequestUrl(solrRequest, collection);
    }
    ResponseParser parserToUse = responseParser(solrRequest);
    ModifiableSolrParams queryParams = initializeSolrParams(solrRequest, parserToUse);
    var reqb = HttpRequest.newBuilder();
    PreparedRequest pReq;
    try {
      switch (solrRequest.getMethod()) {
        case GET:
          {
            pReq = prepareGet(url, reqb, solrRequest, queryParams);
            break;
          }
        case POST:
        case PUT:
          {
            pReq = preparePutOrPost(url, solrRequest.getMethod(), reqb, solrRequest, queryParams);
            break;
          }
        default:
          {
            throw new IllegalStateException("Unsupported method: " + solrRequest.getMethod());
          }
      }
    } catch (URISyntaxException | RuntimeException re) {
      throw new SolrServerException(re);
    }
    pReq.parserToUse = parserToUse;
    pReq.url = url;
    return pReq;
  }

  private PreparedRequest prepareGet(
      String url,
      HttpRequest.Builder reqb,
      SolrRequest<?> solrRequest,
      ModifiableSolrParams queryParams)
      throws IOException, URISyntaxException {
    validateGetRequest(solrRequest);
    reqb.GET();
    decorateRequest(reqb, solrRequest);
    reqb.uri(new URI(url + queryParams.toQueryString()));
    return new PreparedRequest(reqb);
  }

  private PreparedRequest preparePutOrPost(
      String url,
      SolrRequest.METHOD method,
      HttpRequest.Builder reqb,
      SolrRequest<?> solrRequest,
      ModifiableSolrParams queryParams)
      throws IOException, URISyntaxException {

    final RequestWriter.ContentWriter contentWriter = requestWriter.getContentWriter(solrRequest);

    String contentType = "application/x-www-form-urlencoded";
    if (contentWriter != null && contentWriter.getContentType() != null) {
      contentType = contentWriter.getContentType();
    }
    reqb.header("Content-Type", contentType);

    if (isMultipart(contentWriter)) {
      throw new UnsupportedOperationException("This client does not support multipart.");
    }

    HttpRequest.BodyPublisher bodyPublisher;
    PreparedRequest pReq = new PreparedRequest(reqb);
    if (contentWriter != null) {
      pReq.hasContentWriter = true;
      boolean success = maybeTryHeadRequest(url);
      if (!success) {
        reqb.version(HttpClient.Version.HTTP_1_1);
      }

      bodyPublisher =
          HttpRequest.BodyPublishers.ofInputStream(
              () -> pReq.beginContentWriting(contentWriter, this.requestBodyExecutor));
    } else {
      // move any params specified in urlParamNames or solrRequest from queryParams into urlParams
      ModifiableSolrParams urlParams = calculateQueryParams(urlParamNames, queryParams);
      urlParams.add(calculateQueryParams(solrRequest.getQueryParams(), queryParams));

      // put the remaining params in the request body
      // note the toQueryString() method adds a leading question mark which needs to be removed here
      bodyPublisher = HttpRequest.BodyPublishers.ofString(queryParams.toQueryString().substring(1));

      // replace queryParams with the selected set
      queryParams = urlParams;
    }

    decorateRequest(reqb, solrRequest);
    if (method == SolrRequest.METHOD.PUT) {
      reqb.method("PUT", bodyPublisher);
    } else {
      reqb.method("POST", bodyPublisher);
    }
    URI uriWithQueryParams = new URI(url + queryParams.toQueryString());
    reqb.uri(uriWithQueryParams);

    return pReq;
  }

  protected static class PreparedRequest {
    final HttpRequest.Builder reqb;

    ResponseParser parserToUse;

    String url;

    private boolean hasContentWriter;
    private boolean released;
    private RequestBodyWriteException serverResponseBodyFailure;
    private final List<ContentWritingAttempt> attempts = new ArrayList<>();

    private static class ContentWritingAttempt {
      final PipedInputStream sink;
      Future<?> future;
      boolean completed;
      Throwable failure;
      boolean bodyWriteStarted;

      ContentWritingAttempt(PipedInputStream sink) {
        this.sink = sink;
      }
    }

    PreparedRequest(HttpRequest.Builder reqb) {
      this.reqb = reqb;
    }

    private final class ContentWritingOutputStream extends OutputStream {
      private final PipedOutputStream delegate;
      private final ContentWritingAttempt attempt;
      private boolean closed;

      ContentWritingOutputStream(PipedOutputStream delegate, ContentWritingAttempt attempt) {
        this.delegate = delegate;
        this.attempt = attempt;
      }

      @Override
      public void write(int value) throws IOException {
        ensureOpen();
        synchronized (PreparedRequest.this) {
          attempt.bodyWriteStarted = true;
        }
        delegate.write(value);
      }

      @Override
      public void write(byte[] bytes, int offset, int length) throws IOException {
        ensureOpen();
        if (length > 0) {
          synchronized (PreparedRequest.this) {
            attempt.bodyWriteStarted = true;
          }
        }
        delegate.write(bytes, offset, length);
      }

      @Override
      public void flush() throws IOException {
        ensureOpen();
        delegate.flush();
      }

      @Override
      public void close() throws IOException {
        if (!closed) {
          delegate.flush();
          closed = true;
        }
      }

      void finish() throws IOException {
        closed = true;
        delegate.close();
      }

      private void ensureOpen() throws IOException {
        if (closed) throw new IOException("Request body output stream is closed");
      }
    }

    synchronized PipedInputStream beginContentWriting(
        RequestWriter.ContentWriter contentWriter, ExecutorService bodyExecutor) {
      if (released) {
        throw new IllegalStateException("Request body has already been released");
      }
      final PipedOutputStream source = new PipedOutputStream();
      final PipedInputStream sink;
      try {
        sink = new PipedInputStream(source);
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
      ContentWritingAttempt attempt = new ContentWritingAttempt(sink);
      attempts.add(attempt);
      try {
        attempt.future =
            bodyExecutor.submit(
                () -> {
                  ContentWritingOutputStream writerOutput =
                      new ContentWritingOutputStream(source, attempt);
                  try {
                    contentWriter.write(writerOutput);
                  } catch (Throwable e) {
                    synchronized (PreparedRequest.this) {
                      attempt.failure = e;
                    }
                    if (e instanceof Error error) throw error;
                  } finally {
                    // Publish the result before closing the pipe: closing it makes EOF visible
                    // to HttpClient and can allow the server's response to arrive immediately.
                    synchronized (PreparedRequest.this) {
                      attempt.completed = true;
                    }
                    try {
                      writerOutput.finish();
                    } catch (IOException e) {
                      log.warn("Could not close content-writing pipe", e);
                    }
                  }
                });
      } catch (RuntimeException e) {
        attempt.failure = e;
        attempt.completed = true;
        try {
          source.close();
          sink.close();
        } catch (IOException closeError) {
          e.addSuppressed(closeError);
        }
        throw e;
      }
      return sink;
    }

    private synchronized RequestBodyWriteException contentWritingFailure() {
      if (!hasContentWriter) return null;
      if (attempts.isEmpty()) {
        return new RequestBodyWriteException(
            "Server responded before the request body started", null);
      }
      for (ContentWritingAttempt attempt : attempts) {
        if (attempt.failure != null) {
          return new RequestBodyWriteException("Failed to write request body", attempt.failure);
        }
        if (!attempt.completed) {
          return new RequestBodyWriteException(
              "Server responded before the request body finished", null);
        }
      }
      return null;
    }

    private synchronized RequestBodyWriteException responseBodyFailure() {
      if (!hasContentWriter || attempts.isEmpty()) return null;
      for (ContentWritingAttempt attempt : attempts) {
        if (attempt.failure != null) {
          return new RequestBodyWriteException("Failed to write request body", attempt.failure);
        }
        if (!attempt.completed && attempt.bodyWriteStarted) {
          return new RequestBodyWriteException(
              "Server responded before the request body finished", null);
        }
      }
      return null;
    }

    void checkContentWriting(HttpResponse<InputStream> response) {
      if (response == null) return;
      if (response.statusCode() < 200 || response.statusCode() >= 300) {
        // Snapshot the body state before cleanup can interrupt a producer and create a secondary
        // pipe exception. An active producer that has not started a body write has not made
        // delivery ambiguous, so keep the original server error and its established retry behavior.
        synchronized (this) {
          serverResponseBodyFailure = responseBodyFailure();
        }
        return;
      }
      RequestBodyWriteException failure = contentWritingFailure();
      if (failure != null) {
        // Stop an incomplete producer before closing an unreturned response body.
        releaseContentWriting();
        try {
          response.body().close();
        } catch (IOException e) {
          failure.addSuppressed(e);
        }
        throw failure;
      }
    }

    synchronized SolrException withServerFailure(SolrException serverFailure) {
      if (serverResponseBodyFailure != null) {
        serverFailure.addSuppressed(serverResponseBodyFailure);
      }
      return serverFailure;
    }

    synchronized RequestBodyWriteException writerFailure(Throwable transportFailure) {
      for (ContentWritingAttempt attempt : attempts) {
        if (attempt.failure != null) {
          RequestBodyWriteException failure =
              new RequestBodyWriteException("Failed to write request body", attempt.failure);
          if (transportFailure != null) {
            failure.addSuppressed(transportFailure);
          }
          return failure;
        }
      }
      return null;
    }

    HttpResponse<InputStream> finishContentWriting(
        HttpResponse<InputStream> response, Throwable transportFailure) {
      try {
        if (transportFailure != null) {
          RequestBodyWriteException failure = writerFailure(transportFailure);
          if (failure != null) throw failure;
          if (transportFailure instanceof CompletionException completion) throw completion;
          throw new CompletionException(transportFailure);
        }
        checkContentWriting(response);
        return response;
      } finally {
        releaseContentWriting();
      }
    }

    synchronized void releaseContentWriting() {
      released = true;
      for (ContentWritingAttempt attempt : attempts) {
        if (attempt.future != null) attempt.future.cancel(true);
        // Closing the sink unblocks a writer stuck in the pipe; cancel alone does not.
        try {
          attempt.sink.close();
        } catch (IOException e) {
          log.warn("Could not close content-writing pipe", e);
        }
      }
    }
  }

  /**
   * This is a workaround for the case where:
   *
   * <p>(1) no SSL/TLS (2) using POST with stream and (3) using Http/2
   *
   * <p>The JDK Http Client will send an upgrade request over Http/1 along with request content in
   * the same request. However, the Jetty Server underpinning Solr does not accept this.
   *
   * <p>We send a HEAD request first, then the client knows if Solr can accept Http/2, and no
   * additional upgrade requests will be sent.
   *
   * <p>See https://bugs.openjdk.org/browse/JDK-8287589 See
   * https://github.com/jetty/jetty.project/issues/9998#issuecomment-1614216870
   *
   * <p>We only try once, and if it fails, we downgrade to Http/1
   *
   * @param url the url with no request parameters
   * @return true if success
   */
  protected boolean maybeTryHeadRequest(String url) {
    if (forceHttp11 || url == null || url.toLowerCase(Locale.ROOT).startsWith("https://")) {
      return true;
    }
    URI uriNoQueryParams;
    try {
      var uriWithParams = new URI(url);
      uriNoQueryParams =
          new URI(
              uriWithParams.getScheme(),
              uriWithParams.getUserInfo(),
              uriWithParams.getHost(),
              uriWithParams.getPort(),
              uriWithParams.getPath() == null ? "" : uriWithParams.getPath(),
              null,
              null);
    } catch (URISyntaxException e) {
      // If the url is invalid, let a subsequent request try again.
      return false;
    }
    return maybeTryHeadRequestSync(uriNoQueryParams);
  }

  protected final Map<URI, Boolean> headSucceededByBaseUri =
      new HashMap<>(); // use only in synchronized method

  private synchronized boolean maybeTryHeadRequestSync(URI uriNoQueryParams) {
    Boolean headSucceeded = headSucceededByBaseUri.get(uriNoQueryParams);
    if (headSucceeded != null) {
      return headSucceeded;
    }

    HttpRequest.Builder headReqB =
        HttpRequest.newBuilder(uriNoQueryParams)
            .method("HEAD", HttpRequest.BodyPublishers.noBody())
            .header("Content-Type", ClientUtils.TEXT_JSON);
    decorateRequest(headReqB, new QueryRequest());
    try {
      httpClient.send(headReqB.build(), HttpResponse.BodyHandlers.discarding());
      headSucceeded = true;
    } catch (IOException ioe) {
      log.warn("Could not issue HEAD request to {} ", uriNoQueryParams, ioe);
      headSucceeded = false;
    } catch (InterruptedException ie) {
      Thread.currentThread().interrupt();
      headSucceeded = false;
    } finally {

      // The HEAD request is tried only once.  All future requests will skip this check.
      headSucceededByBaseUri.put(uriNoQueryParams, headSucceeded);

      if (!headSucceeded) {
        log.info("All unencrypted POST requests with a chunked body will use http/1.1");
      }
    }

    return headSucceeded;
  }

  @SuppressWarnings("deprecation") // getContext() has no replacement yet; see SOLR-14720
  private void decorateRequest(HttpRequest.Builder reqb, SolrRequest<?> solrRequest) {
    reqb.timeout(responseHeadersTimeout);

    reqb.header("User-Agent", USER_AGENT);
    setBasicAuthHeader(solrRequest, reqb);
    Map<String, String> customHeaders = solrRequest.getHeaders();
    if (customHeaders != null) {
      for (Map.Entry<String, String> entry : customHeaders.entrySet()) {
        reqb.header(entry.getKey(), entry.getValue());
      }
    }
    final String acceptHeader = acceptHeaderFor(solrRequest);
    if (acceptHeader != null) {
      reqb.header("Accept", acceptHeader);
    }
    reqb.header(CommonParams.SOLR_REQUEST_TYPE_PARAM, solrRequest.getRequestType().toString());
    // TODO: validate request context here: https://issues.apache.org/jira/browse/SOLR-14720
    reqb.header(CommonParams.SOLR_REQUEST_CONTEXT_PARAM, getContext().toString());
  }

  private void setBasicAuthHeader(SolrRequest<?> solrRequest, HttpRequest.Builder reqb) {
    if (solrRequest.getBasicAuthUser() != null && solrRequest.getBasicAuthPassword() != null) {
      String encoded =
          basicAuthCredentialsToAuthorizationString(
              solrRequest.getBasicAuthUser(), solrRequest.getBasicAuthPassword());
      reqb.header("Authorization", encoded);
    } else if (basicAuthAuthorizationStr != null) {
      reqb.header("Authorization", basicAuthAuthorizationStr);
    }
  }

  private static final Pattern MIME_TYPE_PATTERN = Pattern.compile("[^;]*");

  private String contentTypeToMimeType(String contentType) {
    Matcher mimeTypeMatcher = MIME_TYPE_PATTERN.matcher(contentType);
    return mimeTypeMatcher.find() ? mimeTypeMatcher.group() : null;
  }

  private static final Pattern CHARSET_PATTERN = Pattern.compile("(?i)^.*charset=(.*)$");

  protected String contentTypeToEncoding(String contentType) {
    Matcher encodingMatcher = CHARSET_PATTERN.matcher(contentType);
    return encodingMatcher.find() ? encodingMatcher.group(1) : null;
  }

  private NamedList<Object> processErrorsAndResponse(
      SolrRequest<?> solrRequest, ResponseParser parser, HttpResponse<InputStream> resp, String url)
      throws SolrServerException {
    String contentType = resp.headers().firstValue("Content-Type").orElse(null);
    contentType = contentType == null ? "" : contentType;
    String mimeType = contentTypeToMimeType(contentType);
    String encoding = contentTypeToEncoding(contentType);
    String method = resp.request() == null ? null : resp.request().method();
    int status = resp.statusCode();
    String reason = "" + status;
    InputStream is = resp.body();
    return processErrorsAndResponse(
        status, reason, method, parser, is, mimeType, encoding, isV2ApiRequest(solrRequest), url);
  }

  @Override
  public void close() throws IOException {
    // If used with Java 21+
    if (httpClient instanceof AutoCloseable) {
      try {
        ((AutoCloseable) httpClient).close();
      } catch (Exception e) {
        log.warn("Could not close the http client.", e);
      }
    }
    httpClient = null;

    if (shutdownExecutor) {
      ExecutorUtil.shutdownAndAwaitTermination(executor);
    }
    executor = null;

    if (requestBodyExecutor != null) {
      ExecutorUtil.shutdownAndAwaitTermination(requestBodyExecutor);
      requestBodyExecutor = null;
    }

    assert ObjectReleaseTracker.release(this);
  }

  private void checkClosed() {
    if (httpClient == null) {
      throw new IllegalStateException("This is closed and cannot be reused.");
    }
  }

  @Override
  protected boolean isFollowRedirects() {
    return httpClient.followRedirects() != HttpClient.Redirect.NEVER;
  }

  @Override
  protected BuilderBase<?, ?> toBuilder(String baseUrl) {
    return new HttpJdkSolrClient.Builder(baseUrl).withHttpClient(this);
  }

  @Override
  protected LBSolrClient createLBSolrClient() {
    return new LBSolrClient.Builder<>(this).build();
  }

  public static class Builder extends BuilderBase<Builder, HttpJdkSolrClient> {

    private SSLContext sslContext;

    private CookieHandler cookieHandler;

    public Builder() {
      super();
    }

    public Builder(String baseSolrUrl) {
      super();
      this.baseSolrUrl = baseSolrUrl;
    }

    @Override
    public HttpJdkSolrClient build() {
      return new HttpJdkSolrClient(baseSolrUrl, this);
    }

    @Override
    public Builder withHttpClient(HttpJdkSolrClient httpSolrClient) {
      super.withHttpClient(httpSolrClient);
      if (this.getExecutor() == null) {
        this.executor = httpSolrClient.executor;
      }
      if (this.sslContext == null) {
        this.sslContext = httpSolrClient.httpClient.sslContext();
      }
      return this;
    }

    /**
     * Use the provided SSLContext. See {@link
     * java.net.http.HttpClient.Builder#sslContext(SSLContext)}.
     *
     * @param sslContext the ssl context to use
     * @return this Builder
     */
    public HttpJdkSolrClient.Builder withSSLContext(SSLContext sslContext) {
      this.sslContext = sslContext;
      return this;
    }

    /**
     * Use the provided CookieHandler.
     *
     * @param cookieHandler the cookie handler to use
     * @return this Builder
     */
    public HttpJdkSolrClient.Builder withCookieHandler(CookieHandler cookieHandler) {
      this.cookieHandler = cookieHandler;
      return this;
    }
  }
}
