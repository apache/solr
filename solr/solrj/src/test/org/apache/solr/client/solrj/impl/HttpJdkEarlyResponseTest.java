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

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.solr.SolrTestCase;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.request.RequestWriter;
import org.apache.solr.client.solrj.request.UpdateRequest;
import org.junit.Test;

public class HttpJdkEarlyResponseTest extends SolrTestCase {
  @Test
  public void testEarlySuccessFailsAndReleasesWriter() throws Exception {
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch stopped = new CountDownLatch(1);
    RequestWriter writer = blockingWriter(started, stopped);
    try (ServerSocket server = new ServerSocket(0);
        ExecutorService serverExecutor = Executors.newSingleThreadExecutor()) {
      server.setSoTimeout(30000);
      var serverResult =
          serverExecutor.submit(
              () -> {
                try (Socket socket = server.accept()) {
                  socket.setSoTimeout(30000);
                  var input =
                      new BufferedReader(
                          new InputStreamReader(
                              socket.getInputStream(), StandardCharsets.US_ASCII));
                  for (String line; (line = input.readLine()) != null && !line.isEmpty(); ) {}
                  if (!started.await(30, TimeUnit.SECONDS))
                    throw new IOException("writer not started");
                  socket
                      .getOutputStream()
                      .write(
                          ("HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                              .getBytes(StandardCharsets.US_ASCII));
                  socket.getOutputStream().flush();
                  if (!stopped.await(30, TimeUnit.SECONDS))
                    throw new IOException("writer still running");
                }
                return null;
              });
      String url = "http://127.0.0.1:" + server.getLocalPort() + "/solr";
      try (HttpJdkSolrClient client =
          new HttpJdkSolrClient.Builder(url)
              .withRequestWriter(writer)
              .useHttp1_1(true)
              .withRequestTimeout(30, TimeUnit.SECONDS)
              .build()) {
        RequestBodyWriteException failure =
            expectThrows(
                RequestBodyWriteException.class,
                () -> new UpdateRequest().add("id", "1").process(client));
        assertTrue(failure.getMessage().contains("before the request body finished"));
        assertTrue("writer did not stop", stopped.await(30, TimeUnit.SECONDS));
      }
      serverResult.get(30, TimeUnit.SECONDS);
    }
  }

  @Test
  public void testCancellingAsyncRequestReleasesWriter() throws Exception {
    checkCancellingAsyncRequest(false);
  }

  @Test
  public void testCancellingStreamingResponseReleasesWriter() throws Exception {
    checkCancellingAsyncRequest(true);
  }

  private void checkCancellingAsyncRequest(boolean rawResponse) throws Exception {
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch stopped = new CountDownLatch(1);
    try (ServerSocket server = new ServerSocket(0);
        ExecutorService serverExecutor = Executors.newSingleThreadExecutor()) {
      server.setSoTimeout(30000);
      var serverResult =
          serverExecutor.submit(
              () -> {
                try (Socket socket = server.accept()) {
                  socket.setSoTimeout(30000);
                  if (!stopped.await(30, TimeUnit.SECONDS))
                    throw new IOException("writer still running");
                }
                return null;
              });
      String url = "http://127.0.0.1:" + server.getLocalPort() + "/solr";
      try (HttpJdkSolrClient client =
          new HttpJdkSolrClient.Builder(url)
              .withRequestWriter(blockingWriter(started, stopped))
              .useHttp1_1(true)
              .withRequestTimeout(30, TimeUnit.SECONDS)
              .build()) {
        var request = new UpdateRequest().add("id", "1");
        var future =
            rawResponse
                ? client.requestInputStreamAsync(null, request, null)
                : client.requestAsync(request);
        assertTrue("writer did not start", started.await(30, TimeUnit.SECONDS));
        assertTrue(future.cancel(true));
        assertTrue("writer did not stop", stopped.await(30, TimeUnit.SECONDS));
      }
      serverResult.get(30, TimeUnit.SECONDS);
    }
  }

  private static RequestWriter blockingWriter(CountDownLatch started, CountDownLatch stopped) {
    return new RequestWriter() {
      @Override
      public void write(SolrRequest<?> request, OutputStream stream) {}

      @Override
      public String getUpdateContentType() {
        return "application/javabin";
      }

      @Override
      public ContentWriter getContentWriter(SolrRequest<?> request) {
        return new ContentWriter() {
          @Override
          public void write(OutputStream stream) throws IOException {
            started.countDown();
            try {
              new CountDownLatch(1).await();
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
              throw new IOException("writer interrupted", e);
            } finally {
              stopped.countDown();
            }
          }

          @Override
          public String getContentType() {
            return "application/javabin";
          }
        };
      }
    };
  }
}
