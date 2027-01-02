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
package org.apache.solr.embedded;

import java.net.HttpURLConnection;
import java.net.Socket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.common.util.ExecutorUtil;
import org.apache.solr.common.util.SolrNamedThreadFactory;
import org.apache.solr.common.util.TimeSource;
import org.apache.solr.jetty.JettyMetricsHandler;
import org.apache.solr.metrics.JettyMetricsHandlerBridge;
import org.apache.solr.util.TimeOut;
import org.eclipse.jetty.server.Handler;
import org.eclipse.jetty.server.Request;
import org.eclipse.jetty.server.Response;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.util.Callback;
import org.eclipse.jetty.util.thread.QueuedThreadPool;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/** Exercises request arrival and completion at the server handler boundary. */
public class JettyMetricsHandlerTest extends SolrTestCaseJ4 {
  private final CountDownLatch entered = new CountDownLatch(1);
  private volatile Callback pending;
  private Server server;
  private JettyMetricsHandler metrics;
  private int port;
  private ExecutorService clients;

  @Before
  public void startServer() throws Exception {
    server = new Server(new QueuedThreadPool(50, 5));
    ServerConnector connector = new ServerConnector(server);
    connector.setPort(0);
    server.addConnector(connector);
    metrics = new JettyMetricsHandler();
    metrics.setHandler(
        new Handler.Abstract() {
          @Override
          public boolean handle(Request request, Response response, Callback callback) {
            if (request.getHttpURI().getPath().equals("/hold")) {
              pending = callback;
              entered.countDown();
              return true;
            }
            if (request.getHttpURI().getPath().equals("/fail")) {
              throw new IllegalStateException("test failure");
            }
            response.setStatus(200);
            callback.succeeded();
            return true;
          }
        });
    server.setHandler(metrics);
    server.start();
    port = connector.getLocalPort();
    clients =
        ExecutorUtil.newMDCAwareFixedThreadPool(
            2, new SolrNamedThreadFactory("jetty-metrics-test"));
  }

  @After
  public void stopServer() throws Exception {
    if (pending != null) pending.failed(new IllegalStateException("test cleanup"));
    if (server != null) server.stop();
    if (clients != null) ExecutorUtil.shutdownAndAwaitTermination(clients);
  }

  private int get(String path) throws Exception {
    HttpURLConnection connection =
        (HttpURLConnection) URI.create("http://127.0.0.1:" + port + path).toURL().openConnection();
    connection.setConnectTimeout(5000);
    connection.setReadTimeout(15000);
    try {
      return connection.getResponseCode();
    } finally {
      connection.disconnect();
    }
  }

  private void awaitValue(String metric, String label, long expected) throws Exception {
    new TimeOut(10, TimeUnit.SECONDS, TimeSource.NANO_TIME)
        .waitFor(metric + "/" + label, () -> metrics.apply(metric).get(label) == expected);
  }

  @Test
  public void testHeldRequestIsCountedAtArrival() throws Exception {
    Future<Integer> held = clients.submit(() -> get("/hold"));
    assertTrue(entered.await(10, TimeUnit.SECONDS));
    assertEquals(1L, metrics.apply("requests").get("GET").longValue());
    assertEquals(1L, metrics.apply("active").get("active").longValue());
    assertEquals(0L, metrics.apply("responses").get("2xx").longValue());
    Callback callback = pending;
    pending = null;
    callback.succeeded();
    assertEquals(200, held.get(15, TimeUnit.SECONDS).intValue());
    awaitValue("responses", "2xx", 1);
    awaitValue("active", "active", 0);
    assertEquals(1L, metrics.apply("requests").get("GET").longValue());
  }

  @Test
  public void testFailureAndUnknownMethod() throws Exception {
    assertEquals(500, get("/fail"));
    awaitValue("responses", "5xx", 1);
    awaitValue("active", "active", 0);
    assertEquals(1L, metrics.apply("requests").get("GET").longValue());
    try (Socket socket = new Socket("127.0.0.1", port)) {
      socket.setSoTimeout(10000);
      socket
          .getOutputStream()
          .write(
              "PURGE /ok HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
                  .getBytes(StandardCharsets.UTF_8));
      assertTrue(socket.getInputStream().read() >= 0);
    }
    awaitValue("requests", "OTHER", 1);
    awaitValue("responses", "2xx", 1);
    awaitValue("active", "active", 0);
    assertEquals(10, metrics.apply("requests").size());
    assertTrue(metrics.apply("responses").containsKey("4xx"));
  }

  @Test
  public void testMissingBridgeSourceIsSafe() {
    assertNull(JettyMetricsHandlerBridge.initContext(null, null));
    assertNull(JettyMetricsHandlerBridge.initContext(new Object(), null));
  }
}
