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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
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
import org.apache.solr.security.BasicAuthPlugin;
import org.apache.solr.security.MultiAuthPlugin;
import org.apache.solr.security.MultiAuthRuleBasedAuthorizationPlugin;
import org.apache.solr.security.RuleBasedAuthorizationPlugin;
import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

public class SQLWithAuthzEnabledTest extends SolrCloudTestCase {

  private static final String ADMIN_USER = "solr";
  private static final String SQL_USER = "sql";
  private static final String SAD_USER = "sad";
  private static final String LIMITED_USER = "limited";
  private static final String PASS = "SolrRocks!!";
  private static final String collectionName = "testSQLWithAuthz";
  private static final String permittedCollectionName = "testSQLWithAuthzPermitted";
  private static final String otherCollectionName = "testSQLWithAuthzOther";

  @BeforeClass
  public static void setupClusterWithSecurityEnabled() throws Exception {
    final String SECURITY_JSON =
        Utils.toJSONString(
            Map.of(
                "formatVersion",
                MultiAuthPlugin.SECURITY_CONFIG_FORMAT_VERSION,
                "authorization",
                Map.of(
                    "class",
                    MultiAuthRuleBasedAuthorizationPlugin.class.getName(),
                    "schemes",
                    List.of(
                        Map.of(
                            "scheme",
                            MultiAuthPlugin.BASIC_SCHEME,
                            "class",
                            RuleBasedAuthorizationPlugin.class.getName(),
                            "user-role",
                            Map.of(
                                SQL_USER,
                                "sql",
                                ADMIN_USER,
                                "admin",
                                SAD_USER,
                                "sad",
                                LIMITED_USER,
                                "limited"))),
                    "permissions",
                    Arrays.asList(
                        Map.of("name", "sql", "role", "sql", "path", "/sql", "collection", "*"),
                        Map.of(
                            "name", "export", "role", "sql", "path", "/export", "collection", "*"),
                        Map.of(
                            "name",
                            "sql-limited",
                            "role",
                            "limited",
                            "path",
                            "/sql",
                            "collection",
                            permittedCollectionName),
                        Map.of(
                            "name",
                            "export-limited",
                            "role",
                            "limited",
                            "path",
                            "/export",
                            "collection",
                            permittedCollectionName),
                        Map.of("name", "all", "role", "admin"))),
                "authentication",
                Map.of(
                    "class",
                    MultiAuthPlugin.class.getName(),
                    "schemes",
                    List.of(
                        Map.of(
                            "scheme",
                            MultiAuthPlugin.BASIC_SCHEME,
                            "class",
                            BasicAuthPlugin.class.getName(),
                            "blockUnknown",
                            true,
                            "realm",
                            "solr",
                            "credentials",
                            Map.of(
                                SAD_USER, getSaltedHashedValue(PASS),
                                SQL_USER, getSaltedHashedValue(PASS),
                                LIMITED_USER, getSaltedHashedValue(PASS),
                                ADMIN_USER, getSaltedHashedValue(PASS)))))));

    configureCluster(2)
        .addConfig("conf", configset("sql"))
        .withSecurityJson(SECURITY_JSON)
        .configure();
  }

  private <T extends SolrRequest<? extends SolrResponse>> T doAsAdmin(T req) {
    req.setBasicAuthCredentials(ADMIN_USER, PASS);
    return req;
  }

  @After
  public void deleteCollections() throws Exception {
    for (String collection : cluster.getZkStateReader().getClusterState().getCollectionNames()) {
      doAsAdmin(CollectionAdminRequest.deleteCollection(collection))
          .process(cluster.getSolrClient());
    }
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
    String baseUrl = cluster.getJettySolrRunners().get(0).getBaseUrl().toString();
    SolrStream solrStream = new SolrStream(baseUrl, collectionName, "/sql", params);
    solrStream.setCredentials(SAD_USER, PASS);

    // sad user is not authorized to access /sql endpoints
    expectThrows(IOException.class, () -> countTuples(solrStream));

    // sql user has access
    SolrStream solrStream2 = new SolrStream(baseUrl, collectionName, "/sql", params);
    solrStream2.setCredentials(SQL_USER, PASS);
    assertEquals(8, countTuples(solrStream2));
  }

  @Test
  public void testSqlTablesFollowCollectionPermissions() throws Exception {
    doAsAdmin(CollectionAdminRequest.createCollection(permittedCollectionName, "conf", 1, 1, 0, 0))
        .process(cluster.getSolrClient());
    doAsAdmin(CollectionAdminRequest.createCollection(otherCollectionName, "conf", 1, 1, 0, 0))
        .process(cluster.getSolrClient());
    doAsAdmin(new UpdateRequest().add("id", "1", "stringx", "secret"))
        .commit(cluster.getSolrClient(), otherCollectionName);

    ModifiableSolrParams params = new ModifiableSolrParams();
    params.set("stmt", "select id from " + permittedCollectionName);
    String baseUrl = cluster.getJettySolrRunners().get(0).getBaseUrl().toString();
    SolrStream permitted = new SolrStream(baseUrl, permittedCollectionName, "/sql", params);
    permitted.setCredentials(LIMITED_USER, PASS);
    assertEquals(0, countTuples(permitted));

    // Collections the user cannot read are not tables.
    for (String table : new String[] {otherCollectionName, "noSuchCollection"}) {
      for (String stmt :
          new String[] {
            "select * from " + table + " limit 1",
            "select stringx from " + table,
            "select nosuchfield from " + table
          }) {
        String message = assertSqlRejected(stmt);
        assertTrue(message, message.contains("Object '" + table + "' not found"));
      }
    }

    params.set("stmt", "select tableName from metadata.TABLES");
    SolrStream tables = new SolrStream(baseUrl, permittedCollectionName, "/sql", params);
    tables.setCredentials(LIMITED_USER, PASS);
    List<String> tableNames = new ArrayList<>();
    try (tables) {
      tables.open();
      for (Tuple t = tables.read(); !t.EOF; t = tables.read()) {
        tableNames.add(t.getString("tableName"));
      }
    }
    assertTrue(tableNames.toString(), tableNames.contains(permittedCollectionName));
    assertFalse(tableNames.toString(), tableNames.contains(otherCollectionName));
  }

  /** Runs the statement as the limited user and checks it fails. */
  private String assertSqlRejected(String stmt) {
    ModifiableSolrParams params = new ModifiableSolrParams();
    params.set("stmt", stmt);
    String baseUrl = cluster.getJettySolrRunners().get(0).getBaseUrl().toString();
    SolrStream stream = new SolrStream(baseUrl, permittedCollectionName, "/sql", params);
    stream.setCredentials(LIMITED_USER, PASS);
    String message = expectThrows(IOException.class, () -> countTuples(stream)).getMessage();
    assertFalse(message, message.contains("fl="));
    return message;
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
