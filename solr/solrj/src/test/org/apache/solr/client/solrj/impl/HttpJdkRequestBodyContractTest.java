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

import static java.nio.charset.StandardCharsets.ISO_8859_1;
import static java.nio.charset.StandardCharsets.UTF_8;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.lucene.util.NamedThreadFactory;
import org.apache.solr.SolrTestCase;
import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.request.RequestWriter;
import org.apache.solr.client.solrj.request.UpdateRequest;
import org.apache.solr.client.solrj.response.ResponseParser;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.util.ExecutorUtil;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.common.util.Utils;
import org.junit.Test;

/** Contract tests for completion timing and server errors during streamed request writing. */
public class HttpJdkRequestBodyContractTest extends SolrTestCase {
  private static final String WRITER_FAILURE = "injected request body failure";
  private static final String SERVER_ERROR = "server rejected streamed update";
  private static final Set<String> JSON_CONTENT_TYPES = Set.of("application/json");

  @Test
  public void testClosingBodyDoesNotFinishRequestBeforeWriterReturns() throws Exception {
    CountDownLatch writerClosed = new CountDownLatch(1);
    CountDownLatch releaseWriter = new CountDownLatch(1);
    CountDownLatch serverFinishedReadingBody = new CountDownLatch(1);
    try (ServerSocket server = new ServerSocket(0);
        ExecutorService callerExecutor =
            ExecutorUtil.newMDCAwareSingleThreadExecutor(
                new NamedThreadFactory("httpJdkBodyCompletionCaller"));
        ExecutorService serverExecutor =
            ExecutorUtil.newMDCAwareSingleThreadExecutor(
                new NamedThreadFactory("httpJdkBodyCompletionServer"))) {
      server.setSoTimeout(15000);
      var serverResult =
          serverExecutor.submit(
              () -> {
                try (Socket socket = server.accept()) {
                  socket.setSoTimeout(15000);
                  Map<String, String> headers = readHeaders(socket.getInputStream());
                  byte[] body = readRequestBody(socket.getInputStream(), headers);
                  serverFinishedReadingBody.countDown();
                  writeResponse(socket, 200, "{\"responseHeader\":{\"status\":0}}");
                  return body;
                }
              });

      RequestWriter writer =
          writer(
              out -> {
                out.write("complete body".getBytes(UTF_8));
                out.close();
                writerClosed.countDown();
                try {
                  if (!releaseWriter.await(10, TimeUnit.SECONDS)) {
                    throw new IOException("test did not release the writer");
                  }
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                  throw new IOException("writer interrupted before release", e);
                }
              });
      String url = "http://127.0.0.1:" + server.getLocalPort() + "/solr";
      try (HttpJdkSolrClient client = newClient(url, writer)) {
        var future =
            callerExecutor.submit(() -> client.request(new UpdateRequest().add("id", "1")));
        assertTrue("writer did not close its output", writerClosed.await(10, TimeUnit.SECONDS));
        assertFalse(
            "HTTP request body ended before the writer method returned",
            serverFinishedReadingBody.await(250, TimeUnit.MILLISECONDS));
        assertFalse("request completed before the writer method returned", future.isDone());

        releaseWriter.countDown();
        assertNotNull(future.get(10, TimeUnit.SECONDS));
        assertEquals("complete body", new String(serverResult.get(10, TimeUnit.SECONDS), UTF_8));
        assertTrue(serverFinishedReadingBody.await(1, TimeUnit.SECONDS));
      } finally {
        releaseWriter.countDown();
      }
    }
  }

  @Test
  public void testClosingThenThrowingStillFailsTheRequest() throws Exception {
    try (OneShotServer server = new OneShotServer(200)) {
      RequestWriter writer =
          writer(
              out -> {
                out.write("partial body".getBytes(UTF_8));
                out.close();
                throw new IOException(WRITER_FAILURE);
              });
      try (HttpJdkSolrClient client = newClient(server.url(), writer)) {
        ExecutionException error =
            expectThrows(
                ExecutionException.class,
                () ->
                    client
                        .requestAsync(new UpdateRequest().add("id", "1"))
                        .get(10, TimeUnit.SECONDS));
        Throwable cause = error.getCause();
        assertTrue(
            "Expected RequestBodyWriteException but got " + cause,
            SolrException.hasCause(cause, RequestBodyWriteException.class));
        assertEquals(WRITER_FAILURE, deepestCause(cause).getMessage());
        server.await();
      }
    }
  }

  @Test
  public void testServer503RetainsServerErrorAndBodyFailureMarker() throws Exception {
    try (OneShotServer server = new OneShotServer(503)) {
      RequestWriter writer =
          writer(
              out -> {
                out.write("valid prefix".getBytes(UTF_8));
                throw new IOException(WRITER_FAILURE);
              });
      try (HttpJdkSolrClient client = newClient(server.url(), writer)) {
        ExecutionException error =
            expectThrows(
                ExecutionException.class,
                () ->
                    client
                        .requestAsync(new UpdateRequest().add("id", "1"))
                        .get(10, TimeUnit.SECONDS));
        Throwable cause = error.getCause();
        assertTrue("Expected the original server exception", cause instanceof RemoteSolrException);
        assertEquals(503, ((SolrException) cause).code());
        assertTrue(cause.getMessage(), cause.getMessage().contains(SERVER_ERROR));
        assertEquals(1, cause.getSuppressed().length);
        assertTrue(cause.getSuppressed()[0] instanceof RequestBodyWriteException);
        assertEquals(WRITER_FAILURE, deepestCause(cause.getSuppressed()[0]).getMessage());
        server.await();
      }
    }
  }

  private static HttpJdkSolrClient newClient(String url, RequestWriter writer) {
    return new HttpJdkSolrClient.Builder(url)
        .withRequestWriter(writer)
        .withResponseParser(responseParser())
        .useHttp1_1(true)
        .withRequestTimeout(10, TimeUnit.SECONDS)
        .build();
  }

  private static RequestWriter writer(WriterAction action) {
    return new RequestWriter() {
      @Override
      public void write(SolrRequest<?> request, OutputStream out) {}

      @Override
      public String getUpdateContentType() {
        return "application/javabin";
      }

      @Override
      public ContentWriter getContentWriter(SolrRequest<?> request) {
        return new ContentWriter() {
          @Override
          public void write(OutputStream out) throws IOException {
            action.write(out);
          }

          @Override
          public String getContentType() {
            return "application/javabin";
          }
        };
      }
    };
  }

  private static ResponseParser responseParser() {
    return new ResponseParser() {
      @Override
      public String getWriterType() {
        return "json";
      }

      @Override
      @SuppressWarnings("unchecked")
      public NamedList<Object> processResponse(InputStream body, String encoding)
          throws IOException {
        Object parsed = Utils.fromJSON(body.readAllBytes());
        Map<String, Object> response = (Map<String, Object>) parsed;
        return new NamedList<>(response);
      }

      @Override
      public Set<String> getContentTypes() {
        return JSON_CONTENT_TYPES;
      }
    };
  }

  private static Map<String, String> readHeaders(InputStream in) throws IOException {
    Map<String, String> headers = new HashMap<>();
    readLine(in); // request line
    String line;
    while (!(line = readLine(in)).isEmpty()) {
      int colon = line.indexOf(':');
      if (colon > 0) {
        headers.put(
            line.substring(0, colon).toLowerCase(Locale.ROOT), line.substring(colon + 1).trim());
      }
    }
    return headers;
  }

  private static byte[] readRequestBody(InputStream in, Map<String, String> headers)
      throws IOException {
    ByteArrayOutputStream body = new ByteArrayOutputStream();
    if (headers
        .getOrDefault("transfer-encoding", "")
        .toLowerCase(Locale.ROOT)
        .contains("chunked")) {
      while (true) {
        String line = readLine(in);
        int chunkSize = Integer.parseInt(line.split(";", 2)[0].trim(), 16);
        if (chunkSize == 0) {
          while (!readLine(in).isEmpty()) {}
          break;
        }
        body.write(in.readNBytes(chunkSize));
        if (in.read() != '\r' || in.read() != '\n') {
          throw new IOException("Invalid chunk terminator");
        }
      }
    } else {
      int contentLength = Integer.parseInt(headers.getOrDefault("content-length", "0"));
      body.write(in.readNBytes(contentLength));
    }
    return body.toByteArray();
  }

  private static String readLine(InputStream in) throws IOException {
    ByteArrayOutputStream line = new ByteArrayOutputStream();
    int previous = -1;
    int current;
    while ((current = in.read()) >= 0) {
      if (previous == '\r' && current == '\n') {
        byte[] bytes = line.toByteArray();
        return new String(bytes, 0, bytes.length - 1, ISO_8859_1);
      }
      line.write(current);
      previous = current;
    }
    throw new IOException("Unexpected end of HTTP request");
  }

  private static void writeResponse(Socket socket, int status, String body) throws IOException {
    byte[] bytes = body.getBytes(UTF_8);
    String reason = status == 200 ? "OK" : "Service Unavailable";
    OutputStream out = socket.getOutputStream();
    out.write(
        ("HTTP/1.1 "
                + status
                + " "
                + reason
                + "\r\nContent-Type: application/json\r\nContent-Length: "
                + bytes.length
                + "\r\nConnection: close\r\n\r\n")
            .getBytes(ISO_8859_1));
    out.write(bytes);
    out.flush();
  }

  private static Throwable deepestCause(Throwable error) {
    Throwable current = error;
    while (current.getCause() != null) current = current.getCause();
    return current;
  }

  @FunctionalInterface
  private interface WriterAction {
    void write(OutputStream out) throws IOException;
  }

  private static class OneShotServer implements AutoCloseable {
    private final ServerSocket server;
    private final ExecutorService executor;
    private final Future<byte[]> result;

    OneShotServer(int status) throws IOException {
      server = new ServerSocket(0);
      server.setSoTimeout(15000);
      executor =
          ExecutorUtil.newMDCAwareSingleThreadExecutor(
              new NamedThreadFactory("httpJdkOneShotServer"));
      result =
          executor.submit(
              () -> {
                try (Socket socket = server.accept()) {
                  socket.setSoTimeout(15000);
                  Map<String, String> headers = readHeaders(socket.getInputStream());
                  byte[] requestBody = readRequestBody(socket.getInputStream(), headers);
                  String responseBody =
                      status == 200
                          ? "{\"responseHeader\":{\"status\":0}}"
                          : "{\"error\":{\"code\":503,\"msg\":\"" + SERVER_ERROR + "\"}}";
                  writeResponse(socket, status, responseBody);
                  return requestBody;
                }
              });
    }

    String url() {
      return "http://127.0.0.1:" + server.getLocalPort() + "/solr";
    }

    void await() throws Exception {
      result.get(10, TimeUnit.SECONDS);
    }

    @Override
    public void close() throws IOException {
      server.close();
      executor.shutdownNow();
      try {
        executor.awaitTermination(5, TimeUnit.SECONDS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IOException("Interrupted while closing one-shot server", e);
      }
    }
  }
}
