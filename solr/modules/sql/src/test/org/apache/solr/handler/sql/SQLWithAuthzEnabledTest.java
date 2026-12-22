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

import static org.apache.solr.security.Sha256AuthenticationProvider.getSaltedHashedValue;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Base64;
import java.util.Map;
import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.SolrResponse;
import org.apache.solr.client.solrj.io.Tuple;
import org.apache.solr.client.solrj.io.stream.SolrStream;
import org.apache.solr.client.solrj.io.stream.TupleStream;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.UpdateRequest;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.util.Utils;
import org.apache.solr.embedded.JettySolrRunner;
import org.apache.solr.security.BasicAuthPlugin;
import org.apache.solr.security.RuleBasedAuthorizationPlugin;
import org.junit.BeforeClass;
import org.junit.Test;

@SolrTestCaseJ4.SuppressSSL
public class SQLWithAuthzEnabledTest extends SolrCloudTestCase {

  private static final String ADMIN_USER = "solr";
  private static final String SQL_USER = "sql";
  private static final String SAD_USER = "sad";
  private static final String READ_USER = "reader";
  private static final String PASS = "SolrRocks!!";
  private static final String collectionName = "testSQLWithAuthz";

  @BeforeClass
  public static void setupClusterWithSecurityEnabled() throws Exception {
    final String SECURITY_JSON =
        Utils.toJSONString(
            Map.of(
                "authorization",
                Map.of(
                    "class",
                    RuleBasedAuthorizationPlugin.class.getName(),
                    "user-role",
                    Map.of(
                        SQL_USER, "sql", ADMIN_USER, "admin", SAD_USER, "sad", READ_USER, "reader"),
                    "permissions",
                    Arrays.asList(
                        Map.of("name", "sql", "role", "sql", "path", "/sql", "collection", "*"),
                        Map.of(
                            "name", "export", "role", "sql", "path", "/export", "collection", "*"),
                        Map.of("name", "read", "role", "reader"),
                        Map.of("name", "all", "role", "admin"))),
                "authentication",
                Map.of(
                    "class",
                    BasicAuthPlugin.class.getName(),
                    "blockUnknown",
                    true,
                    "credentials",
                    Map.of(
                        SAD_USER, getSaltedHashedValue(PASS),
                        SQL_USER, getSaltedHashedValue(PASS),
                        READ_USER, getSaltedHashedValue(PASS),
                        ADMIN_USER, getSaltedHashedValue(PASS)))));

    configureCluster(2)
        .addConfig("conf", configset("sql"))
        .withSecurityJson(SECURITY_JSON)
        .configure();
  }

  private <T extends SolrRequest<? extends SolrResponse>> T doAsAdmin(T req) {
    req.setBasicAuthCredentials(ADMIN_USER, PASS);
    return req;
  }

  @Test
  public void testSqlAuthz() throws Exception {
    doAsAdmin(CollectionAdminRequest.createCollection(collectionName, "conf", 1, 2, 0, 0))
        .process(cluster.getSolrClient());
    waitForState(
        "Expected collection to be created with 1 shards and 2 replicas",
        collectionName,
        clusterShape(1, 2));

    doAsAdmin(
            new UpdateRequest()
                .add("id", "1")
                .add("id", "2")
                .add("id", "3")
                .add("id", "4")
                .add("id", "5")
                .add("id", "6")
                .add("id", "7")
                .add("id", "8"))
        .commit(cluster.getSolrClient(), collectionName);

    ModifiableSolrParams params = new ModifiableSolrParams();
    params.set("stmt", "select id from " + collectionName);
    String baseUrl = cluster.getJettySolrRunners().getFirst().getBaseUrl().toString();
    SolrStream solrStream = new SolrStream(baseUrl, collectionName, "/sql", params);
    solrStream.setCredentials(SAD_USER, PASS);

    // sad user is not authorized to access /sql endpoints
    expectThrows(IOException.class, () -> countTuples(solrStream));

    // sql user has access
    SolrStream solrStream2 = new SolrStream(baseUrl, collectionName, "/sql", params);
    solrStream2.setCredentials(SQL_USER, PASS);
    assertEquals(8, countTuples(solrStream2));

    // Rules for /sql also guard v2, so the read permission does not bypass them.
    // Users with the sql role are denied too, until SOLR-18599 is fixed.
    for (String user : new String[] {SAD_USER, READ_USER}) {
      for (var jetty : cluster.getJettySolrRunners()) {
        assertEquals(user, 403, postV2(jetty, user).statusCode());
      }
    }
  }

  private HttpResponse<String> postV2(JettySolrRunner jetty, String user) throws Exception {
    String url = jetty.getBaseURLV2() + "/collections/" + collectionName + "/sql";
    String auth =
        Base64.getEncoder().encodeToString((user + ":" + PASS).getBytes(StandardCharsets.UTF_8));
    HttpRequest request =
        HttpRequest.newBuilder(URI.create(url))
            .header("Content-Type", "application/sql")
            .header("Authorization", "Basic " + auth)
            .POST(HttpRequest.BodyPublishers.ofString("select id from " + collectionName))
            .build();
    try (HttpClient client = HttpClient.newHttpClient()) {
      return client.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }
  }

  private int countTuples(TupleStream tupleStream) throws IOException {
    int count = 0;
    try (tupleStream) {
      tupleStream.open();
      for (Tuple t = tupleStream.read(); !t.EOF; t = tupleStream.read()) count++;
    }
    return count;
  }
}
