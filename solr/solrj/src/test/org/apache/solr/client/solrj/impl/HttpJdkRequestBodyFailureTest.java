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

import static org.apache.solr.core.CoreContainer.ALLOW_PATHS_SYSPROP;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.request.JavaBinUpdateRequestCodec;
import org.apache.solr.client.solrj.request.RequestWriter;
import org.apache.solr.client.solrj.request.SolrQuery;
import org.apache.solr.client.solrj.request.UpdateRequest;
import org.apache.solr.client.solrj.response.ResponseParser;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.util.EnvUtils;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.util.ExternalPaths;
import org.apache.solr.util.SolrJettyTestRule;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;

/** Real-server coverage for a body writer that fails after a valid update prefix. */
public class HttpJdkRequestBodyFailureTest extends SolrTestCaseJ4 {
  private static final String COLLECTION = DEFAULT_TEST_COLLECTION_NAME;
  private static final String FAILURE = "injected failure after complete JavaBin prefix";
  private static final Set<String> NO_CONTENT_TYPES = Set.of();

  private enum CallMode {
    SYNC,
    ASYNC,
    STREAM
  }

  @ClassRule public static final SolrJettyTestRule solrTestRule = new SolrJettyTestRule();

  @BeforeClass
  public static void startSolr() throws Exception {
    EnvUtils.setProperty(
        ALLOW_PATHS_SYSPROP, ExternalPaths.SERVER_HOME.toAbsolutePath().toString());
    solrTestRule.startSolr();
    solrTestRule.newCollection().withConfigSet(ExternalPaths.TECHPRODUCTS_CONFIGSET).create();
  }

  @Test
  public void testSynchronousWriterFailureAfterValidPrefix() throws Exception {
    checkFailure("sync", CallMode.SYNC, false);
  }

  @Test
  public void testAsynchronousWriterFailureAfterValidPrefix() throws Exception {
    checkFailure("async", CallMode.ASYNC, false);
  }

  @Test
  public void testSynchronousWriterFailureWithVirtualHttpExecutor() throws Exception {
    checkFailure("syncvirtual", CallMode.SYNC, true);
  }

  @Test
  public void testAsynchronousWriterFailureWithVirtualHttpExecutor() throws Exception {
    checkFailure("asyncvirtual", CallMode.ASYNC, true);
  }

  @Test
  public void testStreamResponseWriterFailure() throws Exception {
    checkFailure("stream", CallMode.STREAM, false);
  }

  @Test
  public void testStreamResponseWriterFailureWithVirtualHttpExecutor() throws Exception {
    checkFailure("streamvirtual", CallMode.STREAM, true);
  }

  private void checkFailure(String tag, CallMode mode, boolean virtual) throws Exception {
    List<SolrInputDocument> expected = documents(tag, 20);
    List<SolrInputDocument> prefix = expected.subList(0, 7);
    UpdateRequest partial = new UpdateRequest();
    partial.setDocIterator(prefix.iterator());
    ByteArrayOutputStream serializedPrefix = new ByteArrayOutputStream();
    new JavaBinUpdateRequestCodec().marshal(partial, serializedPrefix);
    byte[] prefixBytes = serializedPrefix.toByteArray();
    RequestWriter failingWriter =
        new RequestWriter() {
          @Override
          public void write(SolrRequest<?> request, OutputStream out) throws IOException {
            new JavaBinUpdateRequestCodec().marshal((UpdateRequest) request, out);
          }

          @Override
          public ContentWriter getContentWriter(SolrRequest<?> request) {
            return new ContentWriter() {
              @Override
              public void write(OutputStream out) throws IOException {
                out.write(prefixBytes);
                throw new IOException(FAILURE);
              }

              @Override
              public String getContentType() {
                return "application/javabin";
              }
            };
          }

          @Override
          public String getUpdateContentType() {
            return "application/javabin";
          }
        };
    UpdateRequest request = new UpdateRequest();
    request.setDocIterator(expected.iterator());
    try (ExecutorService executor = virtual ? Executors.newVirtualThreadPerTaskExecutor() : null) {
      var builder =
          new HttpJdkSolrClient.Builder(solrTestRule.getBaseUrl())
              .withDefaultCollection(COLLECTION)
              .withRequestWriter(failingWriter)
              // The async HTTP thread has restricted property permissions in this test harness.
              // The response body is irrelevant to the writer-failure contract.
              .withResponseParser(
                  new ResponseParser() {
                    @Override
                    public String getWriterType() {
                      return "javabin";
                    }

                    @Override
                    public NamedList<Object> processResponse(InputStream body, String encoding)
                        throws IOException {
                      body.transferTo(OutputStream.nullOutputStream());
                      return new NamedList<>();
                    }

                    @Override
                    public Set<String> getContentTypes() {
                      return NO_CONTENT_TYPES;
                    }
                  });
      if (executor != null) builder.withExecutor(executor);
      try (HttpJdkSolrClient client = builder.build()) {
        Exception failure =
            expectThrows(
                Exception.class,
                () -> {
                  if (mode == CallMode.ASYNC) {
                    client.requestAsync(request, COLLECTION).get(30, TimeUnit.SECONDS);
                  } else if (mode == CallMode.STREAM) {
                    client
                        .requestInputStreamAsync(null, request, COLLECTION)
                        .get(30, TimeUnit.SECONDS)
                        .body()
                        .close();
                  } else {
                    request.process(client);
                  }
                });
        Throwable cause = failure;
        if (cause instanceof ExecutionException) cause = cause.getCause();
        while (cause.getCause() != null) cause = cause.getCause();
        assertEquals(FAILURE, cause.getMessage());
      }
    }
    solrTestRule.getAdminClient().commit(COLLECTION);
    assertEquals(ids(prefix), queryIds(tag));

    String controlTag = tag + "_control";
    List<SolrInputDocument> control = documents(controlTag, 20);
    UpdateRequest full = new UpdateRequest();
    full.setDocIterator(control.iterator());
    try (HttpJdkSolrClient client =
        new HttpJdkSolrClient.Builder(solrTestRule.getBaseUrl())
            .withDefaultCollection(COLLECTION)
            .build()) {
      full.process(client);
    }
    solrTestRule.getAdminClient().commit(COLLECTION);
    assertEquals(ids(control), queryIds(controlTag));
  }

  private static List<SolrInputDocument> documents(String tag, int count) {
    List<SolrInputDocument> docs = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      SolrInputDocument doc = new SolrInputDocument();
      doc.addField("id", tag + "_" + i);
      doc.addField("tag_s", tag);
      docs.add(doc);
    }
    return docs;
  }

  private Set<String> queryIds(String tag) throws Exception {
    var response =
        solrTestRule.getAdminClient().query(COLLECTION, new SolrQuery("tag_s:" + tag).setRows(100));
    Set<String> result = new HashSet<>();
    for (var doc : response.getResults()) result.add(String.valueOf(doc.getFieldValue("id")));
    return result;
  }

  private static Set<String> ids(List<SolrInputDocument> docs) {
    Set<String> result = new HashSet<>();
    for (SolrInputDocument doc : docs) result.add(String.valueOf(doc.getFieldValue("id")));
    return result;
  }
}
