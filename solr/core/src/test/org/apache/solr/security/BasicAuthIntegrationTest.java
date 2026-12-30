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
package org.apache.solr.security;

import static java.nio.charset.StandardCharsets.UTF_8;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.SolrServerException;
import org.apache.solr.client.solrj.jetty.HttpJettySolrClient;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.GenericSolrRequest;
import org.apache.solr.client.solrj.request.QueryRequest;
import org.apache.solr.client.solrj.request.RequestWriter.StringPayloadContentWriter;
import org.apache.solr.client.solrj.request.SystemInfoRequest;
import org.apache.solr.client.solrj.request.UpdateRequest;
import org.apache.solr.client.solrj.request.V2Request;
import org.apache.solr.client.solrj.request.beans.PluginMeta;
import org.apache.solr.client.solrj.response.QueryResponse;
import org.apache.solr.cloud.SolrCloudAuthTestCase;
import org.apache.solr.cluster.placement.PlacementPluginFactory;
import org.apache.solr.cluster.placement.plugins.MinimizeCoresPlacementFactory;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.cloud.DocCollection;
import org.apache.solr.common.cloud.Replica;
import org.apache.solr.common.cloud.Slice;
import org.apache.solr.common.params.CommonParams;
import org.apache.solr.common.params.MapSolrParams;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.common.util.TimeSource;
import org.apache.solr.common.util.Utils;
import org.apache.solr.embedded.JettySolrRunner;
import org.apache.solr.util.LogLevel;
import org.apache.solr.util.TimeOut;
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.client.StringRequestContent;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

public class BasicAuthIntegrationTest extends SolrCloudAuthTestCase {

  private static final String COLLECTION = "authCollection";

  @Before
  public void setupCluster() throws Exception {
    configureCluster(3).addConfig("conf", configset("cloud-minimal")).configure();

    CollectionAdminRequest.createCollection(COLLECTION, "conf", 3, 1)
        .process(cluster.getSolrClient());

    cluster.waitForActiveCollection(COLLECTION, 3, 3);
  }

  @After
  public void tearDownCluster() throws Exception {
    shutdownCluster();
  }

  @Test
  @LogLevel("org.apache.solr.security=DEBUG")
  public void testBasicAuth() throws Exception {
    boolean isUseV2Api = random().nextBoolean();
    String authcPrefix = "/admin/authentication";
    String authzPrefix = "/admin/authorization";
    if (isUseV2Api) {
      authcPrefix = "/____v2/cluster/security/authentication";
      authzPrefix = "/____v2/cluster/security/authorization";
    }

    final JettySolrRunner randomJetty = cluster.getRandomJetty(random());
    HttpClient httpClient = randomJetty.getSolrClient().getHttpClient(); // refetch after restart
    String baseUrl = randomJetty.getBaseUrl().toString(); // refetch after restart
    verifySecurityStatus(httpClient, baseUrl + authcPrefix, "/errorMessages", null, 20);
    zkClient().setData("/security.json", STD_CONF.replace("'", "\"").getBytes(UTF_8));
    verifySecurityStatus(
        httpClient, baseUrl + authcPrefix, "authentication/class", "solr.MultiAuthPlugin", 20);

    randomJetty.stop();

    cluster.waitForJettyToStop(randomJetty);

    randomJetty.start();

    cluster.waitForAllNodes(30);

    cluster.waitForActiveCollection(COLLECTION, 3, 3);

    httpClient = randomJetty.getSolrClient().getHttpClient(); // Get fresh client after restart
    baseUrl = randomJetty.getBaseUrl().toString();
    verifySecurityStatus(
        httpClient, baseUrl + authcPrefix, "authentication/class", "solr.MultiAuthPlugin", 20);

    assertAuthMetricsMinimums(1, 0, 1, 0, 0, 0);
    assertPkiAuthMetricsMinimums(0, 0, 0, 0, 0, 0);

    String command = "{\n" + "'set-user': {'harry':'HarryIsCool'}\n" + "}";

    final SolrRequest<?> genericReq;
    if (isUseV2Api) {
      genericReq =
          new V2Request.Builder("/cluster/security/authentication")
              .withMethod(SolrRequest.METHOD.POST)
              .build();
    } else {
      GenericSolrRequest genericSolrRequest =
          new GenericSolrRequest(
              SolrRequest.METHOD.POST, authcPrefix, SolrRequest.SolrRequestType.ADMIN);
      genericSolrRequest.setContentWriter(
          new StringPayloadContentWriter(command, CommonParams.JSON_MIME));
      genericReq = genericSolrRequest;
    }

    // avoid bad connection races due to shutdown
    // var apacheHttpClient = ((CloudLegacySolrClient) cluster.getSolrClient()).getHttpClient();
    // apacheHttpClient.getConnectionManager().closeExpiredConnections();
    // apacheHttpClient.getConnectionManager().closeIdleConnections(1, TimeUnit.MILLISECONDS);

    RemoteSolrException exp =
        expectThrows(
            RemoteSolrException.class,
            () -> {
              cluster.getSolrClient().request(genericReq);
            });
    assertEquals(401, exp.code());
    assertAuthMetricsMinimums(2, 0, 2, 0, 0, 0);
    assertPkiAuthMetricsMinimums(0, 0, 0, 0, 0, 0);

    command = "{\n" + "'set-user': {'harry':'HarryIsUberCool'}\n" + "}";

    verifySecurityStatus(httpClient, baseUrl + authcPrefix, "authentication.enabled", "true", 20);
    var response =
        httpClient
            .POST(baseUrl + authcPrefix)
            .headers(h1 -> h1.add("Authorization", makeBasicAuthHeader("solr", "SolrRocks")))
            .body(new StringRequestContent("application/json", command, UTF_8))
            .send();
    assertEquals("proper_cred sent, but access denied", 200, response.getStatus());

    assertPkiAuthMetricsMinimums(0, 0, 0, 0, 0, 0);
    assertAuthMetricsMinimums(4, 1, 3, 0, 0, 0);

    baseUrl = cluster.getBaseUrl(random());

    verifySecurityStatus(
        httpClient,
        baseUrl + authcPrefix,
        "authentication/schemes[0]/credentials/harry",
        NOT_NULL_PREDICATE,
        20);
    command = "{\n" + "'set-user-role': {'harry':'admin'}\n" + "}";

    executeCommand(httpClient, baseUrl + authzPrefix, command, "solr", "SolrRocks");
    assertAuthMetricsMinimums(5, 2, 3, 0, 0, 0);

    final JettySolrRunner secondRandomJetty = cluster.getRandomJetty(random());
    baseUrl = secondRandomJetty.getBaseUrl().toString();
    verifySecurityStatus(
        httpClient,
        baseUrl + authzPrefix,
        "authorization/schemes[0]/user-role/harry",
        NOT_NULL_PREDICATE,
        20);

    executeCommand(
        httpClient,
        baseUrl + authzPrefix,
        Utils.toJSONString(
            Map.of(
                "set-permission", Map.of("collection", "x", "path", "/update/*", "role", "dev"))),
        "harry",
        "HarryIsUberCool");

    verifySecurityStatus(
        httpClient, baseUrl + authzPrefix, "authorization/permissions[1]/collection", "x", 20);
    assertAuthMetricsMinimums(8, 3, 5, 0, 0, 0);

    executeCommand(
        httpClient,
        baseUrl + authzPrefix,
        Utils.toJSONString(
            Map.of("set-permission", Map.of("name", "collection-admin-edit", "role", "admin"))),
        "harry",
        "HarryIsUberCool");
    verifySecurityStatus(
        httpClient,
        baseUrl + authzPrefix,
        "authorization/permissions[2]/name",
        "collection-admin-edit",
        20);
    assertAuthMetricsMinimums(10, 4, 6, 0, 0, 0);

    CollectionAdminRequest.Reload reload = CollectionAdminRequest.reloadCollection(COLLECTION);

    var solrClient2 = secondRandomJetty.getSolrClient();
    expectThrows(RemoteSolrException.class, () -> solrClient2.request(reload));
    reload.setMethod(SolrRequest.METHOD.POST);
    expectThrows(RemoteSolrException.class, () -> solrClient2.request(reload));
    cluster
        .getSolrClient()
        .request(
            CollectionAdminRequest.reloadCollection(COLLECTION)
                .setBasicAuthCredentials("harry", "HarryIsUberCool"));

    expectThrows(
        RemoteSolrException.class,
        () -> {
          cluster
              .getSolrClient()
              .request(
                  CollectionAdminRequest.reloadCollection(COLLECTION)
                      .setBasicAuthCredentials("harry", "Cool12345"));
        });
    assertAuthMetricsMinimums(14, 5, 8, 1, 0, 0);

    executeCommand(
        httpClient,
        baseUrl + authzPrefix,
        "{set-permission : { name : update , role : admin}}",
        "harry",
        "HarryIsUberCool");

    new UpdateRequest()
        .deleteByQuery("*:*")
        .commitWithin(10, TimeUnit.MILLISECONDS)
        .setBasicAuthCredentials("harry", "HarryIsUberCool")
        .process(cluster.getSolrClient(), COLLECTION);

    // Test for SOLR-12514. Create a new jetty . This jetty does not have the collection.
    // Make a request to that jetty and it should fail
    JettySolrRunner aNewJetty = cluster.startJettySolrRunner();
    SolrClient aNewClient = aNewJetty.getSolrClient();
    UpdateRequest delQuery = null;
    delQuery = new UpdateRequest().deleteByQuery("*:*");
    delQuery.setBasicAuthCredentials("harry", "HarryIsUberCool");
    delQuery.process(aNewClient, COLLECTION); // this should succeed
    try {
      RemoteSolrException e =
          expectThrows(
              RemoteSolrException.class,
              () -> {
                new UpdateRequest().deleteByQuery("*:*").process(aNewClient, COLLECTION);
              });
      assertEquals(401, e.code()); // Authentication failed
    } finally {
      cluster.stopJettySolrRunner(aNewJetty);
    }

    addDocument("harry", "HarryIsUberCool", "id", "4");

    executeCommand(
        httpClient,
        baseUrl + authcPrefix,
        "{set-property : { blockUnknown: true}}",
        "harry",
        "HarryIsUberCool");
    verifySecurityStatus(
        httpClient,
        baseUrl + authcPrefix,
        "authentication/schemes[0]/blockUnknown",
        "true",
        20,
        "harry",
        "HarryIsUberCool");
    verifySecurityStatus(httpClient, baseUrl + "/admin/info/key", "key", NOT_NULL_PREDICATE, 20);
    assertAuthMetricsMinimums(17, 8, 8, 1, 0, 0);

    try (SolrClient unauthorizedClient = new HttpJettySolrClient.Builder(baseUrl).build()) {
      RemoteSolrException statusExp =
          expectThrows(
              RemoteSolrException.class, () -> new SystemInfoRequest().process(unauthorizedClient));
      assertEquals(401, statusExp.code());
    }

    SolrParams params = new MapSolrParams(Map.of("q", "*:*"));
    // Query that fails due to missing credentials
    exp =
        expectThrows(
            RemoteSolrException.class,
            () -> {
              cluster.getSolrClient().query(COLLECTION, params);
            });
    assertEquals(401, exp.code());
    assertAuthMetricsMinimums(19, 8, 8, 1, 2, 0);
    assertPkiAuthMetricsMinimums(3, 3, 0, 0, 0, 0);

    // Query that succeeds
    new QueryRequest(params)
        .setBasicAuthCredentials("harry", "HarryIsUberCool")
        .process(cluster.getSolrClient(), COLLECTION);

    assertAuthMetricsMinimums(20, 8, 8, 1, 2, 0);
    assertPkiAuthMetricsMinimums(10, 10, 0, 0, 0, 0);

    addDocument("harry", "HarryIsUberCool", "id", "5");
    assertAuthMetricsMinimums(23, 11, 9, 1, 2, 0);
    assertPkiAuthMetricsMinimums(14, 14, 0, 0, 0, 0);

    // Reindex collection depends on streaming request that needs to authenticate against new
    // collection
    CollectionAdminRequest.ReindexCollection reindexReq =
        CollectionAdminRequest.reindexCollection(COLLECTION);
    reindexReq.setBasicAuthCredentials("harry", "HarryIsUberCool");
    cluster.getSolrClient().request(reindexReq, COLLECTION);
    assertAuthMetricsMinimums(24, 12, 9, 1, 2, 0);
    assertPkiAuthMetricsMinimums(15, 15, 0, 0, 0, 0);

    // Validate forwardCredentials
    assertEquals(
        1,
        executeQuery(params("q", "id:5"), "harry", "HarryIsUberCool").getResults().getNumFound());
    assertAuthMetricsMinimums(25, 13, 9, 1, 2, 0);
    assertPkiAuthMetricsMinimums(19, 19, 0, 0, 0, 0);
    executeCommand(
        httpClient,
        baseUrl + authcPrefix,
        "{set-property : { forwardCredentials: true}}",
        "harry",
        "HarryIsUberCool");
    verifySecurityStatus(
        httpClient,
        baseUrl + authcPrefix,
        "authentication/schemes[0]/forwardCredentials",
        "true",
        20,
        "harry",
        "HarryIsUberCool");
    assertEquals(
        1,
        executeQuery(params("q", "id:5"), "harry", "HarryIsUberCool").getResults().getNumFound());
    assertAuthMetricsMinimums(32, 20, 9, 1, 2, 0);
    assertPkiAuthMetricsMinimums(19, 19, 0, 0, 0, 0);

    // This succeeds with auth enabled
    CollectionAdminRequest.createCollection("c123", "conf", 3, 1)
        .setBasicAuthCredentials("harry", "HarryIsUberCool")
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection("c123", 3, 3);

    // SOLR-17644
    // Test Collection creation when replica placement plugin and basic auth are enabled
    PluginMeta plugin = new PluginMeta();
    plugin.name = PlacementPluginFactory.PLUGIN_NAME;
    plugin.klass = MinimizeCoresPlacementFactory.class.getName();
    V2Request v2Request =
        new V2Request.Builder("/cluster/plugin")
            .forceV2(true)
            .POST()
            .withPayload(Map.of("add", plugin))
            .build();
    v2Request.setBasicAuthCredentials("harry", "HarryIsUberCool");
    v2Request.process(cluster.getSolrClient());

    CollectionAdminRequest.createCollection("c456", "conf", 3, 1)
        .setBasicAuthCredentials("harry", "HarryIsUberCool")
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection("c456", 3, 3);

    executeCommand(
        httpClient,
        baseUrl + authcPrefix,
        "{set-property : { blockUnknown: false}}",
        "harry",
        "HarryIsUberCool");
  }

  private void assertAuthMetricsMinimums(
      int requests,
      int authenticated,
      int passThrough,
      int failWrongCredentials,
      int failMissingCredentials,
      int errors)
      throws InterruptedException {
    // MultiAuth counts requests; its lone Basic scheme counts the outcomes.
    super.assertAuthMetricsMinimums(MultiAuthPlugin.class, requests, 0, 0, 0, 0, 0);
    super.assertAuthMetricsMinimums(
        BasicAuthPlugin.class,
        0,
        authenticated,
        passThrough,
        failWrongCredentials,
        failMissingCredentials,
        errors);
  }

  private QueryResponse executeQuery(ModifiableSolrParams params, String user, String pass)
      throws IOException, SolrServerException {
    QueryRequest req = new QueryRequest(params);
    req.setBasicAuthCredentials(user, pass);
    QueryResponse resp = req.process(cluster.getSolrClient(), COLLECTION);
    assertNull(resp.getException());
    assertEquals(0, resp.getStatus());
    return resp;
  }

  private void addDocument(String user, String pass, String... fields)
      throws IOException, SolrServerException {
    SolrInputDocument doc = new SolrInputDocument();
    boolean isKey = true;
    String key = null;
    for (String field : fields) {
      if (isKey) {
        key = field;
        isKey = false;
      } else {
        doc.setField(key, field);
      }
    }
    UpdateRequest update = new UpdateRequest();
    update.setBasicAuthCredentials(user, pass);
    update.add(doc);
    cluster.getSolrClient().request(update, COLLECTION);
    update.commit(cluster.getSolrClient(), COLLECTION);
  }

  public static void executeCommand(
      HttpClient httpClient, String url, String jsonBody, String user, String pwd)
      throws Exception {

    // HACK: work around for SOLR-13464...
    //
    // note the authz/authn objects in use on each node before executing the command,
    // then wait until we see new objects on every node *after* executing the command
    // before returning...
    final Set<Map.Entry<String, Object>> initialPlugins =
        getAuthPluginsInUseForCluster(url).entrySet();

    var rsp =
        httpClient
            .POST(url)
            .headers(h1 -> h1.add("Authorization", makeBasicAuthHeader(user, pwd)))
            .body(new StringRequestContent("application/json", jsonBody, UTF_8))
            .send();
    String rspStr = rsp.getContentAsString();
    assertEquals("Non-200 response code. Response was " + rspStr, 200, rsp.getStatus());
    assertFalse("Response contained errors: " + rspStr, rspStr.contains("errorMessages"));

    // HACK (continued)...
    final TimeOut timeout = new TimeOut(30, TimeUnit.SECONDS, TimeSource.NANO_TIME);
    timeout.waitFor(
        "core containers never fully updated their auth plugins",
        () -> {
          final Set<Map.Entry<String, Object>> tmpSet =
              getAuthPluginsInUseForCluster(url).entrySet();
          tmpSet.retainAll(initialPlugins);
          return tmpSet.isEmpty();
        });
  }

  public static Replica getRandomReplica(DocCollection coll, Random random) {
    ArrayList<Replica> l = new ArrayList<>();

    for (Slice slice : coll.getSlices()) {
      l.addAll(slice.getReplicas());
    }
    Collections.shuffle(l, random);
    return l.isEmpty() ? null : l.get(0);
  }

  // the password is 'SolrRocks'
  // this could be generated everytime. But , then we will not know if there is any regression
  protected static final String STD_CONF =
      """
      {
        'formatVersion':2,
        'authentication':{
          'class':'solr.MultiAuthPlugin',
          'schemes':[{
            'scheme':'basic',
            'class':'solr.BasicAuthPlugin',
            'blockUnknown':'false',
            'realm':'solr',
            'credentials':{'solr':'orwp2Ghgj39lmnrZOTm7Qtre1VqHFDfwAEzr0ApbN3Y= Ju5osoAqOX8iafhWpPP01E5P+sg8tK8tHON7rCYZRRw='}}]},
        'authorization':{
          'class':'solr.MultiAuthRuleBasedAuthorizationPlugin',
          'schemes':[{
            'scheme':'basic',
            'class':'solr.RuleBasedAuthorizationPlugin',
            'user-role':{'solr':'admin'}}],
          'permissions':[{'name':'security-edit','role':'admin'}]}}""";
}
