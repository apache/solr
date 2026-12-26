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

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.invoke.MethodHandles;
import java.lang.reflect.InvocationTargetException;
import java.net.ConnectException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Phaser;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.solr.client.api.util.SolrVersion;
import org.apache.solr.client.solrj.RequestNotSentException;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.SolrServerException;
import org.apache.solr.client.solrj.impl.HttpSolrClient;
import org.apache.solr.client.solrj.impl.LBSolrClient;
import org.apache.solr.client.solrj.impl.SolrClientCustomizer;
import org.apache.solr.client.solrj.impl.SolrHttpConstants;
import org.apache.solr.client.solrj.jetty.HttpListenerFactory.RequestResponseListener;
import org.apache.solr.client.solrj.request.RequestWriter;
import org.apache.solr.client.solrj.response.ResponseParser;
import org.apache.solr.client.solrj.util.ClientUtils;
import org.apache.solr.common.params.CommonParams;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.util.EnvUtils;
import org.apache.solr.common.util.ExecutorUtil;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.common.util.ObjectReleaseTracker;
import org.apache.solr.common.util.SolrNamedThreadFactory;
import org.eclipse.jetty.client.AbstractConnectionPool;
import org.eclipse.jetty.client.AuthenticationStore;
import org.eclipse.jetty.client.ConnectionPool;
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.client.HttpClientTransport;
import org.eclipse.jetty.client.HttpProxy;
import org.eclipse.jetty.client.InputStreamResponseListener;
import org.eclipse.jetty.client.MultiPartRequestContent;
import org.eclipse.jetty.client.Origin.Address;
import org.eclipse.jetty.client.Origin.Protocol;
import org.eclipse.jetty.client.OutputStreamRequestContent;
import org.eclipse.jetty.client.ProxyConfiguration;
import org.eclipse.jetty.client.Request;
import org.eclipse.jetty.client.Response;
import org.eclipse.jetty.client.Result;
import org.eclipse.jetty.client.Socks4Proxy;
import org.eclipse.jetty.client.StringRequestContent;
import org.eclipse.jetty.client.transport.HttpClientTransportOverHTTP;
import org.eclipse.jetty.http.HttpCookieStore;
import org.eclipse.jetty.http.HttpField;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.http.HttpHeader;
import org.eclipse.jetty.http.HttpMethod;
import org.eclipse.jetty.http.MimeTypes;
import org.eclipse.jetty.http.MultiPart;
import org.eclipse.jetty.http2.client.HTTP2Client;
import org.eclipse.jetty.http2.client.transport.HttpClientTransportOverHTTP2;
import org.eclipse.jetty.io.ClientConnector;
import org.eclipse.jetty.util.ssl.KeyStoreScanner;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.eclipse.jetty.util.thread.Scheduler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

/**
 * An HTTP {@link SolrClient} using Jetty {@link HttpClient}. This is Solr's most mature client for
 * direct HTTP.
 */
public class HttpJettySolrClient extends HttpSolrClient {
  // formerly known at Http2SolrClient

  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  /**
   * A Java system property to select the {@linkplain SolrClientCustomizer} used for configuring
   * this client.
   */
  public static final String CLIENT_CUSTOMIZER_SYSPROP = "solr.solrj.http.jetty.customizer";

  /** System property to cap the maximum number of outstanding async HTTP requests. Default 1000. */
  public static final String ASYNC_REQUESTS_MAX_SYSPROP =
      "solr.solrj.http.jetty.async_requests.max";

  public static final String REQ_PRINCIPAL_KEY = "solr-req-principal";

  /** Connections opened per destination over HTTP/2, unless the builder sets another limit. */
  public static final int DEFAULT_MAX_HTTP2_CONNECTIONS_PER_HOST = 4;

  private static final String USER_AGENT =
      "Solr[" + MethodHandles.lookup().lookupClass().getName() + "] " + SolrVersion.LATEST_STRING;

  private static volatile SSLConfig defaultSSLConfig;

  private final HttpClient httpClient;

  private final long idleTimeoutMillis;

  private final List<HttpListenerFactory> listenerFactory;
  protected AsyncTracker asyncTracker = new AsyncTracker();
  // null unless built withAbortableRequests(true)
  protected AbortTracker abortTracker;

  private final boolean closeClient;
  private ExecutorService executor;
  private boolean shutdownExecutor;

  private AuthenticationStoreHolder authenticationStore;

  private KeyStoreScanner scanner;

  protected HttpJettySolrClient(String serverBaseUrl, Builder builder) {
    super(serverBaseUrl, builder);
    this.abortTracker = builder.abortableRequests ? new AbortTracker() : null;

    if (builder.httpClient != null) {
      // Validate that no conflicting options are provided when using an existing HttpClient
      if (builder.hasHttpClientBuildingOptions()) {
        throw new IllegalArgumentException(
            "You cannot provide the HttpClient and also specify options that are used to build a new client");
      }

      this.httpClient = builder.httpClient;
      if (this.executor == null) {
        this.executor = builder.getExecutor();
      }

      initAuthStoreFromExistingClient(httpClient);
      this.closeClient = false;
    } else {
      this.httpClient = createHttpClient(builder);
      this.closeClient = true;
    }
    // note: do not manipulate httpClient below this point; it could be a shared instance

    if (builder.listenerFactories != null) {
      this.listenerFactory = builder.listenerFactories;
    } else {
      this.listenerFactory = new ArrayList<>(0);
    }

    this.idleTimeoutMillis = builder.getIdleTimeoutMillis();

    try {
      applyClientCustomizer();
    } catch (RuntimeException e) {
      try {
        this.close();
      } catch (Exception exceptionOnClose) {
        e.addSuppressed(exceptionOnClose);
      }
      throw e;
    }

    assert ObjectReleaseTracker.track(this);
  }

  private void initAuthStoreFromExistingClient(HttpClient httpClient) {
    // Since we don't allow users to provide arbitrary Jetty clients, all parameters to this method
    // must originate from the 'createHttpClient' method, which uses AuthenticationStoreHolder.
    // Verify this assumption and copy the existing instance to avoid unnecessary wrapping.
    assert httpClient.getAuthenticationStore() instanceof AuthenticationStoreHolder;
    this.authenticationStore = (AuthenticationStoreHolder) httpClient.getAuthenticationStore();
  }

  @SuppressWarnings("unchecked")
  private void applyClientCustomizer() {
    String factoryClassName = EnvUtils.getProperty(CLIENT_CUSTOMIZER_SYSPROP);
    if (factoryClassName != null) {
      log.debug("Using {}", factoryClassName);
      SolrClientCustomizer<HttpJettySolrClient> instance;
      try {
        instance =
            Class.forName(factoryClassName)
                .asSubclass(SolrClientCustomizer.class)
                .getDeclaredConstructor()
                .newInstance();
      } catch (InstantiationException
          | IllegalAccessException
          | ClassNotFoundException
          | InvocationTargetException
          | NoSuchMethodException e) {
        throw new RuntimeException(
            "Unable to instantiate " + HttpJettySolrClient.class.getName(), e);
      }
      instance.setup(this);
    }
  }

  /**
   * FOR INTERNAL USE: The underlying Jetty HttpClient. Warning: a request created directly from it
   * doesn't have some settings applied that {@link #decorateRequest(Request, SolrRequest, boolean)}
   * will do. Call {@link #applyListeners} to apply the listeners.
   */
  public HttpClient getHttpClient() {
    return httpClient;
  }

  private HttpClient createHttpClient(Builder builder) {
    executor = builder.getExecutor();
    if (executor == null) {
      this.executor = ExecutorUtil.newMDCAwareCachedThreadPool(new SolrNamedThreadFactory("h2sc"));
      shutdownExecutor = true;
    } else {
      shutdownExecutor = false;
    }

    SSLConfig sslConfig =
        builder.sslConfig != null ? builder.sslConfig : HttpJettySolrClient.defaultSSLConfig;
    SslContextFactory.Client sslContextFactory =
        (sslConfig == null)
            ? getDefaultSslContextFactory()
            : sslConfig.createClientContextFactory();

    Long keyStoreReloadIntervalSecs = builder.keyStoreReloadIntervalSecs;
    if (keyStoreReloadIntervalSecs == null
        && EnvUtils.getPropertyAsBool("solr.keystore.reload.enabled", false)) {
      keyStoreReloadIntervalSecs =
          EnvUtils.getPropertyAsLong("solr.jetty.ssl.context.reload.scan.interval.secs", 30l);
    }
    if (sslContextFactory != null
        && sslContextFactory.getKeyStoreResource() != null
        && keyStoreReloadIntervalSecs != null
        && keyStoreReloadIntervalSecs > 0) {
      scanner = new KeyStoreScanner(sslContextFactory);
      try {
        scanner.setScanInterval((int) Math.min(keyStoreReloadIntervalSecs, Integer.MAX_VALUE));
        scanner.start();
        if (log.isDebugEnabled()) {
          log.debug("Key Store Scanner started");
        }
      } catch (Exception e) {
        RuntimeException startException =
            new RuntimeException("Unable to start key store scanner", e);
        try {
          scanner.stop();
        } catch (Exception stopException) {
          startException.addSuppressed(stopException);
        }
        throw startException;
      }
    }

    ClientConnector clientConnector = new ClientConnector();
    clientConnector.setReuseAddress(true);
    clientConnector.setSslContextFactory(sslContextFactory);
    clientConnector.setSelectors(2);

    HttpClient httpClient;
    HttpClientTransport transport;
    if (builder.shouldUseHttp1_1()) {
      if (log.isDebugEnabled()) {
        log.debug("Create HttpJettySolrClient with HTTP/1.1 transport");
      }

      transport = new HttpClientTransportOverHTTP(clientConnector);
      httpClient = new HttpClient(transport);
      if (builder.getMaxConnectionsPerHost() != null) {
        httpClient.setMaxConnectionsPerDestination(builder.getMaxConnectionsPerHost());
      }
    } else {
      if (log.isDebugEnabled()) {
        log.debug("Create HttpJettySolrClient with HTTP/2 transport");
      }

      HTTP2Client http2client = new HTTP2Client(clientConnector);
      transport = new HttpClientTransportOverHTTP2(http2client);
      httpClient = new HttpClient(transport);
      httpClient.setMaxConnectionsPerDestination(builder.getMaxHttp2ConnectionsPerHost());
    }

    long maxDurationMillis = builder.getConnectionMaxDurationMillis();
    if (maxDurationMillis > 0) {
      ConnectionPool.Factory poolFactory = transport.getConnectionPoolFactory();
      transport.setConnectionPoolFactory(
          destination -> {
            ConnectionPool pool = poolFactory.newConnectionPool(destination);
            if (pool instanceof AbstractConnectionPool abstractPool) {
              abstractPool.setMaxDuration(maxDurationMillis);
            } else {
              log.warn(
                  "Connection max duration not applied: {} is not an AbstractConnectionPool",
                  pool.getClass().getName());
            }
            return pool;
          });
    }

    httpClient.setExecutor(this.executor);
    httpClient.setStrictEventOrdering(false);
    httpClient.setConnectBlocking(true);
    httpClient.setFollowRedirects(Boolean.TRUE.equals(builder.getFollowRedirects()));
    httpClient.setMaxRequestsQueuedPerDestination(
        asyncTracker.getMaxRequestsQueuedPerDestination());
    httpClient.setUserAgentField(new HttpField(HttpHeader.USER_AGENT, USER_AGENT));
    httpClient.setConnectTimeout(builder.getConnectionTimeoutMillis());
    long connectionIdleTimeoutMillis = builder.getConnectionIdleTimeoutMillis();
    if (connectionIdleTimeoutMillis > 0) {
      httpClient.setIdleTimeout(connectionIdleTimeoutMillis);
      if (!builder.shouldUseHttp1_1()
          && connectionIdleTimeoutMillis <= builder.getIdleTimeoutMillis()) {
        log.warn(
            "Connection idle timeout ({} ms) is at or below the request idle timeout ({} ms). With HTTP/2, a request that waits that long for a response fails, and so does every other request on the same connection",
            connectionIdleTimeoutMillis,
            builder.getIdleTimeoutMillis());
      }
    } else {
      httpClient.setIdleTimeout(-1);
    }
    // note: per-request idle & request timeouts are set on each request

    var cookieStore = builder.getCookieStore();
    if (cookieStore != null) {
      httpClient.setHttpCookieStore(cookieStore);
    }

    this.authenticationStore = new AuthenticationStoreHolder();
    httpClient.setAuthenticationStore(this.authenticationStore);

    setupProxy(builder, httpClient);

    try {
      httpClient.start();
    } catch (Exception e) {
      close(); // make sure we clean up
      throw new RuntimeException(e);
    }

    return httpClient;
  }

  private void setupProxy(Builder builder, HttpClient httpClient) {
    if (builder.getProxyHost() == null) {
      return;
    }
    Address address = new Address(builder.getProxyHost(), builder.getProxyPort());

    final ProxyConfiguration.Proxy proxy;
    if (builder.isProxyIsSocks4()) {
      proxy = new Socks4Proxy(address, builder.isProxyIsSecure());
    } else {
      final Protocol protocol;
      if (builder.shouldUseHttp1_1()) {
        protocol = HttpClientTransportOverHTTP.HTTP11;
      } else {
        // see HttpClientTransportOverHTTP2#newOrigin
        String protocolName = builder.isProxyIsSecure() ? "h2" : "h2c";
        protocol = new Protocol(List.of(protocolName), false);
      }
      proxy = new HttpProxy(address, builder.isProxyIsSecure(), protocol);
    }
    httpClient.getProxyConfiguration().addProxy(proxy);
  }

  @Override
  public void close() {
    // we wait for async requests, so far devs don't want to give sugar for this
    asyncTracker.waitForComplete();
    try {
      if (closeClient) {
        httpClient.stop();
        httpClient.destroy();

        if (scanner != null) {
          scanner.stop();
          if (log.isDebugEnabled()) {
            log.debug("Key Store Scanner stopped");
          }
          scanner = null;
        }
      }
    } catch (Exception e) {
      throw new RuntimeException("Exception on closing client", e);
    } finally {
      if (shutdownExecutor) {
        ExecutorUtil.shutdownAndAwaitTermination(executor);
      }
    }
    assert ObjectReleaseTracker.release(this);
  }

  public void setAuthenticationStore(AuthenticationStore authenticationStore) {
    this.authenticationStore.updateAuthenticationStore(authenticationStore);
  }

  /** (visible for testing) */
  public long getIdleTimeoutMillis() {
    return idleTimeoutMillis;
  }

  @Override
  public CompletableFuture<NamedList<Object>> requestAsync(
      final SolrRequest<?> solrRequest, String collection) {
    if (ClientUtils.shouldApplyDefaultCollection(collection, solrRequest)) {
      collection = defaultCollection;
    }
    CompletableFuture<NamedList<Object>> future = new CompletableFuture<>();
    final MakeRequestReturnValue mrrv;
    final String url;
    try {
      url = getRequestUrl(solrRequest, collection);
      mrrv = makeRequest(solrRequest, url, true);
    } catch (SolrServerException | IOException e) {
      future.completeExceptionally(e);
      return future;
    }
    AtomicBoolean responded = new AtomicBoolean();
    mrrv.request.send(
        new InputStreamResponseListener() {
          // MDC snapshot from requestAsync's thread
          MDCCopyHelper mdcCopyHelper = new MDCCopyHelper();

          @Override
          public void onHeaders(Response response) {
            responded.set(true);
            super.onHeaders(response);
            InputStreamResponseListener listener = this;
            executor.execute(
                () -> {
                  InputStream is = listener.getInputStream();
                  try {
                    NamedList<Object> body =
                        processErrorsAndResponse(solrRequest, response, is, url);
                    mdcCopyHelper.onBegin(null);
                    log.debug("response processing success");
                    future.complete(body);
                  } catch (CancellationException e) {
                    mdcCopyHelper.onBegin(null);
                    log.debug("response processing cancelled", e);
                    if (!future.isDone()) {
                      future.cancel(true);
                    }
                  } catch (Throwable e) {
                    mdcCopyHelper.onBegin(null);
                    log.debug("response processing failed", e);
                    future.completeExceptionally(e);
                  } finally {
                    log.debug("response processing completed");
                    mdcCopyHelper.onComplete(null);
                  }
                });
          }

          @Override
          public void onFailure(Response response, Throwable failure) {
            responded.set(true);
            super.onFailure(response, failure);
            // Dispatch off the IO thread to avoid blocking semaphore.acquire() on retry.
            // Fall back to IO thread if executor rejects (shutdown/overloaded).
            SolrServerException ex = new SolrServerException(failure.getMessage(), failure);
            try {
              executor.execute(() -> future.completeExceptionally(ex));
            } catch (RejectedExecutionException ree) {
              log.warn(
                  "Failed to complete future exceptionally due to executor rejection, completing on IO thread.",
                  ree);
              future.completeExceptionally(ex);
            }
          }
        });

    // SOLR-17916: Disable request aborting
    // future.exceptionally(
    //    (error) -> {
    //     mrrv.request.abort(error);
    //      return null;
    //   });

    if (mrrv.contentWriter != null) {
      try (var output = mrrv.requestContent.getOutputStream()) {
        mrrv.contentWriter.write(output);
      } catch (IOException ioe) {
        future.completeExceptionally(ioe);
      }
    }

    // Like the sync path, bound the wait for response headers by the idle timeout. Jetty's
    // per-request idle timeout doesn't cover this on HTTP/2 until the stream is established.
    if (!responded.get()) {
      Scheduler.Task headersTimeout =
          httpClient
              .getScheduler()
              .schedule(
                  () -> {
                    if (!responded.get()) {
                      mrrv.request.abort(
                          new TimeoutException(
                              "Timeout occurred while waiting response from server at: " + url));
                    }
                  },
                  idleTimeoutMillis,
                  TimeUnit.MILLISECONDS);
      future.whenComplete((r, e) -> headersTimeout.cancel());
    }
    return future;
  }

  @Override
  public NamedList<Object> request(SolrRequest<?> solrRequest, String collection)
      throws SolrServerException, IOException {
    if (ClientUtils.shouldApplyDefaultCollection(collection, solrRequest)) {
      collection = defaultCollection;
    }
    String url = getRequestUrl(solrRequest, collection);
    Throwable abortCause = null;
    Request req = null;
    // Jetty notifies "commit" once the request headers have been written to the network. Until then
    // nothing of the request has reached the server, so a failure is safe to retry elsewhere.
    AtomicBoolean committed = new AtomicBoolean();
    try {
      InputStreamResponseListener listener = new InputStreamReleaseTrackingResponseListener();
      MakeRequestReturnValue mrrv = makeRequest(solrRequest, url, false);
      mrrv.request.onRequestCommit(r -> committed.set(true));
      try {
        req = sendRequest(mrrv, listener);
      } catch (IOException e) {
        // Writing the body can fail on this thread rather than asynchronously, typically when the
        // pooled connection was already closed.
        abortCause = e;
        req = mrrv.request;
        throw committed.get()
            ? new SolrServerException("IOException occurred when talking to server at: " + url, e)
            : new SolrServerException(
                "Connection failed before the request was sent to: " + url,
                new RequestNotSentException(e.getMessage(), e));
      }
      // only waits for headers, so use the idle timeout
      Response response = listener.get(idleTimeoutMillis, TimeUnit.MILLISECONDS);
      url = req.getURI().toString();
      InputStream is = listener.getInputStream();
      return processErrorsAndResponse(solrRequest, response, is, url);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      abortCause = e;
      throw new RuntimeException(e);
    } catch (TimeoutException e) {
      throw new SolrServerException(
          "Timeout occurred while waiting response from server at: " + url, e);
    } catch (ExecutionException e) {
      Throwable cause = e.getCause();
      abortCause = cause;
      if (cause instanceof ConnectException) {
        throw new SolrServerException("Server refused connection at: " + url, cause);
      }
      if (cause instanceof SolrServerException) {
        throw (SolrServerException) cause;
      } else if (cause instanceof IOException) {
        throw committed.get()
            ? new SolrServerException(
                "IOException occurred when talking to server at: " + url, cause)
            : new SolrServerException(
                "Connection failed before the request was sent to: " + url,
                new RequestNotSentException(cause.getMessage(), cause));
      }
      throw new SolrServerException(cause.getMessage(), cause);
    } catch (IllegalStateException e) {
      // Jetty HTTP/2 throws IllegalStateException ("session closed") when the connection is lost.
      abortCause = e;
      throw committed.get()
          ? new SolrServerException("Connection lost at: " + url, new IOException(e))
          : new SolrServerException(
              "Connection lost at: " + url, new RequestNotSentException(e.getMessage(), e));
    } catch (SolrServerException | RuntimeException sse) {
      abortCause = sse;
      throw sse;
    } finally {
      if (abortCause != null && req != null) {
        req.abort(abortCause);
      }
    }
  }

  @Override
  public NamedList<Object> requestWithBaseUrl(
      String baseUrl, SolrRequest<?> solrRequest, String collection)
      throws SolrServerException, IOException {
    return requestWithBaseUrl(baseUrl, c -> c.request(solrRequest, collection));
  }

  /**
   * Temporarily modifies the client to use a different base URL and runs the provided lambda
   *
   * @param baseUrl the base URL to use on any requests made within the 'clientFunction' lambda
   * @param clientFunction a Function that consumes a HttpJettySolrClient and returns an arbitrary
   *     value
   * @return the value returned after invoking 'clientFunction'
   * @param <R> the type returned by the provided function (and by this method)
   */
  public <R> R requestWithBaseUrl(
      String baseUrl, SolrClientFunction<HttpJettySolrClient, R> clientFunction)
      throws SolrServerException, IOException {

    // Despite the name, try-with-resources used here to avoid IDE and ObjectReleaseTracker
    // complaints
    try (final var derivedClient = new NoCloseHttpJettySolrClient(baseUrl, this)) {
      return clientFunction.apply(derivedClient);
    }
  }

  @Override
  protected LBSolrClient createLBSolrClient() {
    return new LBJettySolrClient.Builder(this).build();
  }

  @Override
  protected BuilderBase<?, ?> toBuilder(String baseUrl) {
    return new HttpJettySolrClient.Builder(baseUrl).withHttpClient(this);
  }

  // merely exposing for superclass's method visibility to this package
  @Override
  protected ModifiableSolrParams initializeSolrParams(
      SolrRequest<?> solrRequest, ResponseParser parserToUse) {
    return super.initializeSolrParams(solrRequest, parserToUse);
  }

  // merely exposing for superclass's method visibility to this package
  @Override
  protected ResponseParser responseParser(SolrRequest<?> solrRequest) {
    return super.responseParser(solrRequest);
  }

  // merely exposing for superclass's method visibility to this package
  String basicAuthAuthorizationStr() {
    return basicAuthAuthorizationStr;
  }

  // merely exposing for superclass's method visibility to this package
  protected static String basicAuthCredentialsToAuthorizationString(String user, String pass) {
    return HttpSolrClient.basicAuthCredentialsToAuthorizationString(user, pass);
  }

  private NamedList<Object> processErrorsAndResponse(
      SolrRequest<?> solrRequest, Response response, InputStream is, String urlExceptionMessage)
      throws SolrServerException {
    ResponseParser parser =
        solrRequest.getResponseParser() == null ? this.parser : solrRequest.getResponseParser();
    String contentType = response.getHeaders().get(HttpHeader.CONTENT_TYPE);

    String mimeType = null;
    String encoding = null;
    if (contentType != null) {
      mimeType = MimeTypes.getContentTypeWithoutCharset(contentType);
      encoding = MimeTypes.getCharsetFromContentType(contentType);
    }

    String responseMethod = response.getRequest() == null ? "" : response.getRequest().getMethod();
    return processErrorsAndResponse(
        response.getStatus(),
        response.getReason(),
        responseMethod,
        parser,
        is,
        mimeType,
        encoding,
        isV2ApiRequest(solrRequest),
        urlExceptionMessage);
  }

  private void setBasicAuthHeader(SolrRequest<?> solrRequest, Request req) {
    if (solrRequest.getBasicAuthUser() != null && solrRequest.getBasicAuthPassword() != null) {
      String encoded =
          basicAuthCredentialsToAuthorizationString(
              solrRequest.getBasicAuthUser(), solrRequest.getBasicAuthPassword());
      req.headers(headers -> headers.put("Authorization", encoded));
    } else if (basicAuthAuthorizationStr != null) {
      req.headers(headers -> headers.put("Authorization", basicAuthAuthorizationStr));
    }
  }

  /**
   * FOR INTERNAL USE: Applies this client's request listeners (e.g. internode authentication and
   * tracing) to a request created directly from {@link #getHttpClient()}.
   */
  public void applyListeners(Request req) {
    for (HttpListenerFactory factory : listenerFactory) {
      HttpListenerFactory.RequestResponseListener listener = factory.get();
      listener.onQueued(req);
      req.onRequestBegin(listener);
      req.onComplete(listener);
    }
  }

  protected void decorateRequest(Request req, SolrRequest<?> solrRequest, boolean isAsync) {
    req.headers(h -> h.remove(HttpHeader.ACCEPT_ENCODING));
    Map<String, String> customHeaders = solrRequest.getHeaders();
    if (customHeaders != null) {
      req.headers(h -> customHeaders.forEach(h::add));
    }
    final String acceptHeader = acceptHeaderFor(solrRequest);
    if (acceptHeader != null) {
      req.headers(h -> h.add(HttpHeader.ACCEPT, acceptHeader));
    }
    // note: if subsequent headers already added, the existing values win (first value considered)
    req.headers(
        h -> {
          h.add(CommonParams.SOLR_REQUEST_TYPE_PARAM, solrRequest.getRequestType().toString());
          // TODO: validate request context here: https://issues.apache.org/jira/browse/SOLR-14720
          h.add(CommonParams.SOLR_REQUEST_CONTEXT_PARAM, getContext().toString());
        });

    req.idleTimeout(idleTimeoutMillis, TimeUnit.MILLISECONDS);
    req.timeout(requestTimeoutMillis, TimeUnit.MILLISECONDS);

    if (solrRequest.getUserPrincipal() != null) {
      req.attribute(REQ_PRINCIPAL_KEY, solrRequest.getUserPrincipal());
    }

    setBasicAuthHeader(solrRequest, req);
    applyListeners(req);

    AsyncTracker asyncTracker = isAsync ? this.asyncTracker : null;
    AbortTracker abortTracker = this.abortTracker;
    if (asyncTracker != null || abortTracker != null) {
      // One listener each, so this order doesn't depend on how Jetty orders separate listeners.
      // The async tracker must take its permit before the request can be aborted: aborting a
      // queued request completes it synchronously, and a permit taken after that is never
      // released. Requests still waiting for a permit get one as aborted in-flight requests
      // complete, and are then aborted here.
      req.onRequestQueued(
          request -> {
            if (asyncTracker != null) {
              asyncTracker.queuedListener.onQueued(request);
            }
            if (abortTracker != null) {
              abortTracker.track(request);
            }
          });
      req.onComplete(
          result -> {
            if (asyncTracker != null) {
              asyncTracker.completeListener.onComplete(result);
            }
            if (abortTracker != null) {
              abortTracker.untrack(result.getRequest());
            }
          });
    }
  }

  private record PartContent(
      RequestWriter.ContentWriter writer, OutputStreamRequestContent content) {}

  private static class MakeRequestReturnValue {
    final Request request;
    final RequestWriter.ContentWriter contentWriter;
    final OutputStreamRequestContent requestContent;
    final List<PartContent> partContents;

    MakeRequestReturnValue(
        Request request,
        RequestWriter.ContentWriter contentWriter,
        OutputStreamRequestContent requestContent) {
      this.request = request;
      this.contentWriter = contentWriter;
      this.requestContent = requestContent;
      this.partContents = null;
    }

    MakeRequestReturnValue(Request request, List<PartContent> partContents) {
      this.request = request;
      this.contentWriter = null;
      this.requestContent = null;
      this.partContents = partContents;
    }

    MakeRequestReturnValue(Request request) {
      this.request = request;
      this.contentWriter = null;
      this.requestContent = null;
      this.partContents = null;
    }
  }

  private MakeRequestReturnValue makeRequest(
      SolrRequest<?> solrRequest, String url, boolean isAsync)
      throws IOException, SolrServerException {
    ModifiableSolrParams wparams = initializeSolrParams(solrRequest, responseParser(solrRequest));

    if (SolrRequest.METHOD.GET == solrRequest.getMethod()) {
      validateGetRequest(solrRequest);
      var r = httpClient.newRequest(url + wparams.toQueryString()).method(HttpMethod.GET);
      decorateRequest(r, solrRequest, isAsync);
      return new MakeRequestReturnValue(r);
    }

    if (SolrRequest.METHOD.DELETE == solrRequest.getMethod()) {
      var r = httpClient.newRequest(url + wparams.toQueryString()).method(HttpMethod.DELETE);
      decorateRequest(r, solrRequest, isAsync);
      return new MakeRequestReturnValue(r);
    }

    if (SolrRequest.METHOD.POST == solrRequest.getMethod()
        || SolrRequest.METHOD.PUT == solrRequest.getMethod()) {
      RequestWriter.ContentWriter contentWriter = requestWriter.getContentWriter(solrRequest);

      HttpMethod method =
          SolrRequest.METHOD.POST == solrRequest.getMethod() ? HttpMethod.POST : HttpMethod.PUT;

      if (contentWriter instanceof RequestWriter.MultipartContentWriter multipartWriter) {
        // send server list and request list as query string params
        ModifiableSolrParams queryParams = calculateQueryParams(this.urlParamNames, wparams);
        queryParams.add(calculateQueryParams(solrRequest.getQueryParams(), wparams));
        Request req = httpClient.newRequest(url + queryParams.toQueryString()).method(method);
        var r = fillMultipartContent(req, multipartWriter, wparams);
        decorateRequest(r.request, solrRequest, isAsync);
        return r;

      } else if (contentWriter != null) {
        var content = new OutputStreamRequestContent(contentWriter.getContentType());
        var r = httpClient.newRequest(url + wparams.toQueryString()).method(method).body(content);
        decorateRequest(r, solrRequest, isAsync);
        return new MakeRequestReturnValue(r, contentWriter, content);

      } else {
        // application/x-www-form-urlencoded, params only
        ModifiableSolrParams queryParams = calculateQueryParams(this.urlParamNames, wparams);
        queryParams.add(calculateQueryParams(solrRequest.getQueryParams(), wparams));
        Request req = httpClient.newRequest(url + queryParams.toQueryString()).method(method);
        var r = fillParamsOnlyBody(req, wparams);
        decorateRequest(r, solrRequest, isAsync);
        return new MakeRequestReturnValue(r);
      }
    }

    throw new SolrServerException("Unsupported method: " + solrRequest.getMethod());
  }

  private Request sendRequest(MakeRequestReturnValue mrrv, InputStreamResponseListener listener)
      throws IOException, SolrServerException {
    mrrv.request.send(listener);

    if (mrrv.contentWriter != null) {
      try (var output = mrrv.requestContent.getOutputStream()) {
        mrrv.contentWriter.write(output);
      }
    } else if (mrrv.partContents != null) {
      for (PartContent part : mrrv.partContents) {
        try (var output = part.content().getOutputStream()) {
          part.writer().write(output);
        }
      }
    }
    return mrrv.request;
  }

  private Request fillParamsOnlyBody(Request req, ModifiableSolrParams wparams) {
    String queryString = wparams.toQueryString();
    // remove the leading "?" if there is any
    queryString = queryString.startsWith("?") ? queryString.substring(1) : queryString;
    req.body(
        new StringRequestContent(
            "application/x-www-form-urlencoded", queryString, FALLBACK_CHARSET));
    return req;
  }

  private MakeRequestReturnValue fillMultipartContent(
      Request req,
      RequestWriter.MultipartContentWriter multipartWriter,
      ModifiableSolrParams wparams)
      throws IOException {
    MultiPartRequestContent content = new MultiPartRequestContent();
    try {
      Iterator<String> iter = wparams.getParameterNamesIterator();
      while (iter.hasNext()) {
        String key = iter.next();
        String[] vals = wparams.getParams(key);
        if (vals != null) {
          for (String val : vals) {
            content.addPart(
                new MultiPart.ContentSourcePart(key, null, null, new StringRequestContent(val)));
          }
        }
      }
      List<PartContent> partContents = new ArrayList<>();
      for (RequestWriter.NamedPart part : multipartWriter.getParts()) {
        String contentType = part.writer.getContentType();
        if (contentType == null) {
          contentType = "multipart/form-data"; // default
        }
        String name = part.name == null ? "" : part.name;
        HttpFields.Mutable fields = HttpFields.build(1);
        fields.add(HttpHeader.CONTENT_TYPE, contentType);
        var partContent = new OutputStreamRequestContent(contentType);
        content.addPart(new MultiPart.ContentSourcePart(name, part.name, fields, partContent));
        partContents.add(new PartContent(part.writer, partContent));
      }
      req.body(content);
      return new MakeRequestReturnValue(req, partContents);
    } finally {
      content.close();
    }
  }

  @Override
  protected boolean isFollowRedirects() {
    return httpClient.isFollowRedirects();
  }

  /**
   * An HttpJettySolrClient that doesn't close or cleanup any resources
   *
   * <p>Only safe to use as a derived copy of an existing instance which retains responsibility for
   * closing all involved resources.
   *
   * @see #requestWithBaseUrl(String, SolrClientFunction)
   */
  private static class NoCloseHttpJettySolrClient extends HttpJettySolrClient {

    public NoCloseHttpJettySolrClient(String baseUrl, HttpJettySolrClient parentClient) {
      super(baseUrl, new HttpJettySolrClient.Builder(baseUrl).withHttpClient(parentClient));

      this.asyncTracker = parentClient.asyncTracker;
      this.abortTracker = parentClient.abortTracker;
    }

    @Override
    public void close() {
      /* Intentional no-op */
      ObjectReleaseTracker.release(this);
    }
  }

  private static class AsyncTracker {
    /**
     * Read per-instance so that tests can set the sysprop before constructing a client and have it
     * take effect without relying on class-load ordering across test suites in the same JVM.
     */
    private final int maxOutstandingRequests;

    /**
     * Request attribute key used to guard idempotency across both listeners. Set immediately after
     * {@code phaser.register()} — before {@code available.acquire()} — so that {@code onComplete}
     * can never fire between registration and attribute-set and leave a phaser party stranded.
     * Jetty can re-fire {@code onRequestQueued} for the same exchange (e.g. after a GOAWAY retry);
     * the attribute makes the second call a no-op. {@code onComplete} always fires exactly once and
     * uses the attribute to call {@code arriveAndDeregister()} + {@code release()} exactly once.
     */
    private static final String PERMIT_ACQUIRED_ATTR = "solr.async_tracker.permit_acquired";

    // wait for async requests
    private final Phaser phaser;
    // maximum outstanding requests left
    private final Semaphore available;
    private final Request.QueuedListener queuedListener;
    private final Response.CompleteListener completeListener;

    AsyncTracker() {
      // TODO: what about shared instances?
      maxOutstandingRequests = EnvUtils.getPropertyAsInteger(ASYNC_REQUESTS_MAX_SYSPROP, 1000);
      phaser = new Phaser(1);
      available = new Semaphore(maxOutstandingRequests, false);
      queuedListener =
          request -> {
            if (request.getAttributes().get(PERMIT_ACQUIRED_ATTR) != null) {
              return;
            }
            phaser.register();
            // Set the attribute before acquire() so onComplete can never race between
            // phaser.register() and attribute-set, which would strand a phaser party forever.
            request.attribute(PERMIT_ACQUIRED_ATTR, Boolean.TRUE);
            try {
              available.acquire();
            } catch (InterruptedException e) {
              // completeListener will call arriveAndDeregister() when onComplete fires.
              Thread.currentThread().interrupt();
            }
          };
      completeListener =
          result -> {
            if (result != null
                && result.getRequest().getAttributes().get(PERMIT_ACQUIRED_ATTR) != null) {
              phaser.arriveAndDeregister();
              available.release();
            }
          };
    }

    int getMaxRequestsQueuedPerDestination() {
      // comfortably above max outstanding requests
      return maxOutstandingRequests * 3;
    }

    int maxPermits() {
      return maxOutstandingRequests;
    }

    int availablePermits() {
      return available.availablePermits();
    }

    public void waitForComplete() {
      // Use awaitAdvanceInterruptibly() instead of arriveAndAwaitAdvance() so that
      // ExecutorUtil.shutdownNow() can unblock this during container shutdown.
      int phase = phaser.arrive();
      try {
        phaser.awaitAdvanceInterruptibly(phase);
      } catch (InterruptedException e) {
        // Terminate phaser on interrupt so in-flight onComplete callbacks don't stall.
        phaser.forceTermination();
        Thread.currentThread().interrupt();
      }
      phaser.arriveAndDeregister();
    }
  }

  /**
   * Tracks a client's requests, synchronous and asynchronous, from queued to complete, so that
   * {@link #abort(Throwable)} can reach them.
   */
  private static class AbortTracker {
    // requests queued and not yet complete
    private final Set<Request> outstanding = ConcurrentHashMap.newKeySet();
    // non-null once abort() has been called; fails any request queued afterwards
    private volatile Throwable abortCause;

    void track(Request request) {
      // Pairs with abort(): add-then-check here and set-then-scan there, so a request queued
      // concurrently with abort() is aborted by at least one of the two.
      outstanding.add(request);
      Throwable cause = abortCause;
      if (cause != null) {
        request.abort(cause);
      }
    }

    void untrack(Request request) {
      outstanding.remove(request);
    }

    void abort(Throwable cause) {
      abortCause = Objects.requireNonNull(cause);
      outstanding.forEach(request -> request.abort(cause));
    }

    boolean isAborted() {
      return abortCause != null;
    }
  }

  /**
   * Aborts every request in flight on this client, and fails any request made afterwards. Unlike
   * {@link #close()}, this does not wait: each aborted request completes exceptionally straight
   * away, so a subsequent {@link #close()} returns promptly.
   *
   * <p>Scoped to this client instance and to the clients derived from it by {@link
   * #requestWithBaseUrl}, which share its tracking. Other clients wrapping the same Jetty {@link
   * HttpClient} are unaffected, so a lightweight copy made with {@link
   * Builder#withHttpClient(HttpJettySolrClient)} can be aborted without disturbing anyone else.
   *
   * @param cause reported as the failure of each aborted request, and rethrown as-is to anyone
   *     reading a streamed response body, so pass an {@link IOException} to keep {@link
   *     InputStream} callers on their usual error path; must not be null
   * @throws IllegalStateException if the client was not built with {@link
   *     Builder#withAbortableRequests(boolean)}
   */
  public void abort(Throwable cause) {
    if (abortTracker == null) {
      throw new IllegalStateException("Client was not built with withAbortableRequests(true)");
    }
    abortTracker.abort(cause);
  }

  /** Whether {@link #abort(Throwable)} has been called on this client. */
  public boolean isAborted() {
    return abortTracker != null && abortTracker.isAborted();
  }

  /** Returns the configured maximum number of outstanding async requests. */
  public int asyncTrackerMaxPermits() {
    return asyncTracker.maxPermits();
  }

  /** Returns the number of currently available async-request permits. */
  public int asyncTrackerAvailablePermits() {
    return asyncTracker.availablePermits();
  }

  public static class Builder extends BuilderBase<Builder, HttpJettySolrClient> {

    private HttpClient httpClient;

    protected HttpCookieStore cookieStore;

    private SSLConfig sslConfig;

    protected Long keyStoreReloadIntervalSecs;

    protected Long connectionMaxDurationMillis;

    protected Integer maxHttp2ConnectionsPerHost;

    protected Long connectionIdleTimeoutMillis;

    private List<HttpListenerFactory> listenerFactories;

    private boolean abortableRequests;

    public Builder() {
      super();
    }

    /**
     * Initialize a Builder object, based on the provided Solr URL.
     *
     * <p>The provided URL must point to the root Solr path ("/solr"), for example:
     *
     * <pre>
     *   SolrClient client = new HttpJettySolrClient.Builder("http://my-solr-server:8983/solr")
     *       .withDefaultCollection("core1")
     *       .build();
     *   QueryResponse resp = client.query(new SolrQuery("*:*"));
     * </pre>
     *
     * @param baseSolrUrl a URL to the root Solr path (i.e. "/solr") that will be targeted by any
     *     created clients.
     */
    public Builder(String baseSolrUrl) {
      super();
      this.baseSolrUrl = baseSolrUrl;
    }

    /**
     * specify a listener factory, which will be appended to any existing values.
     *
     * @param listenerFactory a HttpListenerFactory
     * @return This Builder
     */
    public HttpJettySolrClient.Builder addListenerFactory(HttpListenerFactory listenerFactory) {
      if (this.listenerFactories == null) {
        this.listenerFactories = new ArrayList<>(1);
      }
      this.listenerFactories.add(listenerFactory);
      return this;
    }

    /**
     * Specify listener factories, which will replace any existing values.
     *
     * @param listenerFactories a list of HttpListenerFactory instances
     * @return This Builder
     */
    public HttpJettySolrClient.Builder withListenerFactories(
        List<HttpListenerFactory> listenerFactories) {
      this.listenerFactories = listenerFactories;
      return this;
    }

    public BuilderBase<Builder, HttpJettySolrClient> withSSLConfig(SSLConfig sslConfig) {
      this.sslConfig = sslConfig;
      return this;
    }

    /**
     * Set the scanning interval to check for updates in the Key Store used by this client. If the
     * interval is unset, 0 or less, then the Key Store Scanner is not created, and the client will
     * not attempt to update key stores. The minimum value between checks is 1 second.
     *
     * @param interval Interval between checks
     * @param unit The unit for the interval
     * @return This builder
     */
    public HttpJettySolrClient.Builder withKeyStoreReloadInterval(long interval, TimeUnit unit) {
      this.keyStoreReloadIntervalSecs = unit.toSeconds(interval);
      if (this.keyStoreReloadIntervalSecs == 0 && interval > 0) {
        this.keyStoreReloadIntervalSecs = 1L;
      }
      return this;
    }

    /**
     * Set the maximum time a pooled connection may be used for. Once a connection is older than
     * this, it is closed instead of being reused, and a new connection is opened when needed. This
     * applies to both HTTP/1.1 and HTTP/2 connections. Connections to a host are usually opened
     * together, so they also expire together, causing a burst of new connections about once per
     * period. If unset, 0 or less, connections are reused for as long as they stay open.
     *
     * @param duration Maximum connection lifetime
     * @param unit The unit for the duration
     * @return This builder
     */
    public HttpJettySolrClient.Builder withConnectionMaxDuration(long duration, TimeUnit unit) {
      this.connectionMaxDurationMillis = unit.toMillis(duration);
      if (this.connectionMaxDurationMillis == 0 && duration > 0) {
        this.connectionMaxDurationMillis = 1L;
      }
      return this;
    }

    /** The maximum connection lifetime in milliseconds, or 0 if connections do not expire. */
    public long getConnectionMaxDurationMillis() {
      return connectionMaxDurationMillis != null && connectionMaxDurationMillis > 0
          ? connectionMaxDurationMillis
          : 0;
    }

    /**
     * Set the maximum number of HTTP/2 connections opened per destination. Requests are multiplexed
     * over these connections. Has no effect when using HTTP/1.1; see {@link
     * #withMaxConnectionsPerHost(int)} for that. Defaults to {@value
     * HttpJettySolrClient#DEFAULT_MAX_HTTP2_CONNECTIONS_PER_HOST}.
     *
     * @param max Maximum HTTP/2 connections per destination, at least 1
     * @return This builder
     */
    public HttpJettySolrClient.Builder withMaxHttp2ConnectionsPerHost(int max) {
      if (max < 1) {
        throw new IllegalArgumentException(
            "maxHttp2ConnectionsPerHost must be at least 1, got " + max);
      }
      this.maxHttp2ConnectionsPerHost = max;
      return this;
    }

    /** The maximum number of HTTP/2 connections per destination. */
    public int getMaxHttp2ConnectionsPerHost() {
      return maxHttp2ConnectionsPerHost != null
          ? maxHttp2ConnectionsPerHost
          : DEFAULT_MAX_HTTP2_CONNECTIONS_PER_HOST;
    }

    /**
     * Set how long a connection may go without any traffic before it is closed. This applies to
     * both HTTP/1.1 and HTTP/2 connections. It is separate from {@link #withIdleTimeout(long,
     * TimeUnit)}, which limits how long a single request may wait for data. With HTTP/2, waiting
     * for a response counts as no traffic: a connection that sees none for this long is closed, and
     * every request still waiting on it fails, not just the slow one. Set it above the request idle
     * timeout; with HTTP/2, a warning is logged when it is at or below. If unset, 0 or less, idle
     * connections are not closed by the client.
     *
     * @param timeout Idle timeout for connections
     * @param unit The unit for the timeout
     * @return This builder
     */
    public HttpJettySolrClient.Builder withConnectionIdleTimeout(long timeout, TimeUnit unit) {
      this.connectionIdleTimeoutMillis = unit.toMillis(timeout);
      if (this.connectionIdleTimeoutMillis == 0 && timeout > 0) {
        this.connectionIdleTimeoutMillis = 1L;
      }
      return this;
    }

    /** The connection idle timeout in milliseconds, or 0 if idle connections are not closed. */
    public long getConnectionIdleTimeoutMillis() {
      return connectionIdleTimeoutMillis != null && connectionIdleTimeoutMillis > 0
          ? connectionIdleTimeoutMillis
          : 0;
    }

    private HttpCookieStore getCookieStore() {
      if (cookieStore == null) {
        return cookieStore;
      }
      if (!EnvUtils.getPropertyAsBool("solr.solrj.http.cookies.enabled", false)) {
        return new HttpCookieStore.Empty();
      }
      /*
       * We could potentially have a Supplier<CookieStore> if we ever need further customization support,
       * but for now it's only either Empty or default (in-memory).
       */
      return null;
    }

    protected <B extends HttpSolrClient> B build(Class<B> type) {
      return type.cast(build());
    }

    /**
     * Tracks every request, so that {@link HttpJettySolrClient#abort(Throwable)} can fail them. Off
     * by default, since it adds bookkeeping to every request. Can be combined with {@link
     * #withHttpClient(HttpJettySolrClient)}; it is not inherited from the client passed there.
     *
     * @param abortableRequests whether this client's requests can be aborted
     * @return This Builder
     */
    public Builder withAbortableRequests(boolean abortableRequests) {
      this.abortableRequests = abortableRequests;
      return this;
    }

    @Override
    public HttpJettySolrClient build() {
      return new HttpJettySolrClient(baseSolrUrl, this);
    }

    @Override
    public Builder withHttpClient(HttpJettySolrClient httpJettySolrClient) {
      super.withHttpClient(httpJettySolrClient);
      this.httpClient = httpJettySolrClient.httpClient;

      if (this.idleTimeoutMillis == null) {
        this.idleTimeoutMillis = httpJettySolrClient.idleTimeoutMillis;
      }
      if (this.listenerFactories == null) {
        this.listenerFactories = httpJettySolrClient.listenerFactory;
      }
      if (this.executor == null) {
        this.executor = httpJettySolrClient.executor;
      }
      return this;
    }

    /**
     * Set a cookieStore other than the default ({@code java.net.InMemoryCookieStore})
     *
     * @param cookieStore The CookieStore to set. {@code null} will set the default.
     * @return this Builder
     */
    public Builder withCookieStore(HttpCookieStore cookieStore) {
      this.cookieStore = cookieStore;
      return this;
    }

    private boolean hasHttpClientBuildingOptions() {
      return followRedirects != null
          || connectionTimeoutMillis != null
          || maxConnectionsPerHost != null
          || useHttp1_1 != null
          || proxyHost != null
          || sslConfig != null
          || cookieStore != null
          || keyStoreReloadIntervalSecs != null
          || getConnectionMaxDurationMillis() > 0
          || maxHttp2ConnectionsPerHost != null
          || getConnectionIdleTimeoutMillis() > 0;
    }
  }

  public static void setDefaultSSLConfig(SSLConfig sslConfig) {
    HttpJettySolrClient.defaultSSLConfig = sslConfig;
  }

  // public for testing, only used by tests
  public static void resetSslContextFactory() {
    HttpJettySolrClient.defaultSSLConfig = null;
  }

  /* package-private for testing */
  static SslContextFactory.Client getDefaultSslContextFactory() {
    String checkPeerNameStr = System.getProperty(SolrHttpConstants.SYS_PROP_CHECK_PEER_NAME);
    boolean sslCheckPeerName = !"false".equalsIgnoreCase(checkPeerNameStr);

    SslContextFactory.Client sslContextFactory = new SslContextFactory.Client(!sslCheckPeerName);

    if (null != System.getProperty("javax.net.ssl.keyStore")) {
      sslContextFactory.setKeyStorePath(System.getProperty("javax.net.ssl.keyStore"));
    }
    if (null != System.getProperty("javax.net.ssl.keyStorePassword")) {
      sslContextFactory.setKeyStorePassword(System.getProperty("javax.net.ssl.keyStorePassword"));
    }
    if (null != System.getProperty("javax.net.ssl.keyStoreType")) {
      sslContextFactory.setKeyStoreType(System.getProperty("javax.net.ssl.keyStoreType"));
    }
    if (null != System.getProperty("javax.net.ssl.trustStore")) {
      sslContextFactory.setTrustStorePath(System.getProperty("javax.net.ssl.trustStore"));
    }
    if (null != System.getProperty("javax.net.ssl.trustStorePassword")) {
      sslContextFactory.setTrustStorePassword(
          System.getProperty("javax.net.ssl.trustStorePassword"));
    }
    if (null != System.getProperty("javax.net.ssl.trustStoreType")) {
      sslContextFactory.setTrustStoreType(System.getProperty("javax.net.ssl.trustStoreType"));
    }

    return sslContextFactory;
  }

  /**
   * Helper class in change of copying MDC context across all threads involved in processing a
   * request. This does not strictly need to be a RequestResponseListener, but using it since it
   * already provides hooks into the request processing lifecycle.
   */
  private static class MDCCopyHelper extends RequestResponseListener {
    private final Map<String, String> submitterContext = MDC.getCopyOfContextMap();
    private Map<String, String> threadContext;

    @Override
    public void onBegin(Request request) {
      threadContext = MDC.getCopyOfContextMap();
      updateContextMap(submitterContext);
    }

    @Override
    public void onComplete(Result result) {
      updateContextMap(threadContext);
    }

    private static void updateContextMap(Map<String, String> context) {
      if (context != null && !context.isEmpty()) {
        MDC.setContextMap(context);
      } else {
        MDC.clear();
      }
    }
  }

  /**
   * Extension of InputStreamResponseListener that handles Object release tracking of the
   * InputStreams
   *
   * @see ObjectReleaseTracker
   */
  static class InputStreamReleaseTrackingResponseListener extends InputStreamResponseListener {

    @Override
    public InputStream getInputStream() {
      return new ObjectReleaseTrackedInputStream(super.getInputStream());
    }

    private static final class ObjectReleaseTrackedInputStream extends FilterInputStream {
      public ObjectReleaseTrackedInputStream(final InputStream in) {
        super(in);
        assert ObjectReleaseTracker.track(in);
      }

      @Override
      public void close() throws IOException {
        assert ObjectReleaseTracker.release(in);
        super.close();
      }
    }
  }
}
