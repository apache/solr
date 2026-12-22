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
package org.apache.solr.handler.sql;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.client.solrj.io.Tuple;
import org.apache.solr.client.solrj.io.stream.SolrStream;
import org.apache.solr.client.solrj.io.stream.TupleStream;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.common.util.IOUtils;
import org.apache.solr.util.SolrJettyTestRule;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;

public class TestSQLHandlerNonCloud extends SolrTestCaseJ4 {

  @ClassRule public static SolrJettyTestRule solrTestRule = new SolrJettyTestRule();

  private static Path createSolrHome() throws Exception {
    Path workDir = createTempDir().toRealPath();
    Path collectionDirectory = workDir.resolve(DEFAULT_TEST_COLLECTION_NAME);

    copyMinConf(collectionDirectory, "name=" + DEFAULT_TEST_COLLECTION_NAME + "\n");

    return workDir;
  }

  @BeforeClass
  public static void beforeClass() throws Exception {
    solrTestRule.startSolr(createSolrHome());
  }

  @Test
  public void testSQLHandler() {
    String sql = "select id, field_i, str_s from " + DEFAULT_TEST_COLLECTION_NAME + " limit 10";
    SolrParams sParams = params("stmt", sql);
    String url = solrTestRule.getBaseUrl();

    SolrStream solrStream = new SolrStream(url, DEFAULT_TEST_COLLECTION_NAME, "/sql", sParams);
    IOException ex = expectThrows(IOException.class, () -> getTuples(solrStream));
    assertTrue(ex.getMessage().contains(SQLHandler.sqlNonCloudErrorMsg));
  }

  @Test
  public void testV2ApiRequiresCloud() throws Exception {
    String v2Url = solrTestRule.getBaseUrl().replaceFirst("/solr$", "/api");
    URI uri = URI.create(v2Url + "/cores/" + DEFAULT_TEST_COLLECTION_NAME + "/sql");
    HttpRequest request =
        HttpRequest.newBuilder(uri)
            .header("Content-Type", "application/sql")
            .POST(HttpRequest.BodyPublishers.ofString("select id from collection1"))
            .build();
    try (HttpClient client = HttpClient.newHttpClient()) {
      assertEquals(400, client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode());
    }
  }

  private List<Tuple> getTuples(TupleStream tupleStream) throws IOException {
    List<Tuple> tuples = new ArrayList<>();
    try {
      tupleStream.open();
      for (; ; ) {
        Tuple t = tupleStream.read();
        if (t.EOF) {
          break;
        } else {
          tuples.add(t);
        }
      }
    } finally {
      IOUtils.closeQuietly(tupleStream);
    }
    return tuples;
  }
}
