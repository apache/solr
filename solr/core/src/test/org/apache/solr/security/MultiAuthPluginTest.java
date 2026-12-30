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

import static org.apache.solr.cloud.SolrCloudAuthTestCase.NOT_NULL_PREDICATE;
import static org.apache.solr.security.BasicAuthIntegrationTest.verifySecurityStatus;
import static org.apache.solr.security.BasicAuthStandaloneTest.SolrInstance;
import static org.apache.solr.security.BasicAuthStandaloneTest.createAndStartJetty;
import static org.apache.solr.security.BasicAuthStandaloneTest.doHttpPost;
import static org.apache.solr.security.BasicAuthStandaloneTest.doHttpPostWithHeader;

import jakarta.servlet.FilterChain;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.security.Principal;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.params.CommonParams;
import org.apache.solr.common.util.CommandOperation;
import org.apache.solr.common.util.Utils;
import org.apache.solr.embedded.JettySolrRunner;
import org.apache.solr.handler.admin.SecurityConfHandler;
import org.apache.solr.handler.admin.SecurityConfHandlerLocalForTesting;
import org.eclipse.jetty.client.HttpClient;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

public class MultiAuthPluginTest extends SolrTestCaseJ4 {

  private static final String authcPrefix = "/admin/authentication";
  private static final String authzPrefix = "/admin/authorization";

  final Predicate<Object> NULL_PREDICATE = Objects::isNull;
  SecurityConfHandlerLocalForTesting securityConfHandler;
  JettySolrRunner jetty;

  @Before
  @Override
  public void setUp() throws Exception {
    super.setUp();
    SolrInstance instance = new SolrInstance("inst", null);
    instance.setUp();
    jetty = createAndStartJetty(instance);
    securityConfHandler = new SecurityConfHandlerLocalForTesting(jetty.getCoreContainer());
  }

  @Override
  @After
  public void tearDown() throws Exception {
    if (jetty != null) {
      jetty.stop();
      jetty = null;
    }
    super.tearDown();
  }

  @Test
  public void testMultiAuthEditAPI() throws Exception {
    final String user = "admin";
    final String pass = "SolrRocks";

    HttpClient httpClient = jetty.getSolrClient().getHttpClient();
    String baseUrl = buildUrl(jetty.getLocalPort());

    verifySecurityStatus(httpClient, baseUrl + authcPrefix, "/errorMessages", null, 5);

    // Initialize security.json with multiple auth plugins configured
    String multiAuthPluginSecurityJson =
        Files.readString(
            TEST_PATH().resolve("security").resolve("multi_auth_plugin_security.json"),
            StandardCharsets.UTF_8);
    securityConfHandler.persistConf(
        new SecurityConfHandler.SecurityConfig()
            .setData(Utils.fromJSONString(multiAuthPluginSecurityJson)));
    securityConfHandler.securityConfEdited();

    // verify "WWW-Authenticate" headers are returned
    verifyWWWAuthenticateHeaders(httpClient, baseUrl);

    verifySecurityStatus(
        httpClient,
        baseUrl + authcPrefix,
        "authentication/class",
        "solr.MultiAuthPlugin",
        5,
        user,
        pass);
    verifySecurityStatus(
        httpClient,
        baseUrl + authzPrefix,
        "authorization/class",
        "solr.MultiAuthRuleBasedAuthorizationPlugin",
        5,
        user,
        pass);

    // anonymous requests are blocked by all plugins
    int statusCode = doHttpGetAnonymous(httpClient, baseUrl + CommonParams.SYSTEM_INFO_PATH);
    assertEquals("anonymous get succeeded but should not have", 401, statusCode);
    // update blockUnknown to allow anonymous for the basic plugin
    String command = "{\n" + "'set-property': { 'basic': {'blockUnknown':false} }\n" + "}";
    doHttpPost(httpClient, baseUrl + authcPrefix, command, user, pass, 200);
    statusCode = doHttpGetAnonymous(httpClient, baseUrl + CommonParams.SYSTEM_INFO_PATH);
    assertEquals("anonymous get failed but should have succeeded", 200, statusCode);

    // For the multi-auth plugin, every command is wrapped with an object that identifies the
    // "scheme"
    command = "{\n" + "'set-user': {'harry':'HarryIsCool'}\n" + "}";
    // no scheme identified!
    doHttpPost(httpClient, baseUrl + authcPrefix, command, user, pass, 400);

    command = "{\n" + "'set-user': { 'foo': {'harry':'HarryIsCool'} }\n" + "}";
    // no "foo" scheme configured
    doHttpPost(httpClient, baseUrl + authcPrefix, command, user, pass, 400);

    command = "{\n" + "'set-user': { 'basic': {'harry':'HarryIsCool'} }\n" + "}";

    // no creds, should fail ...
    doHttpPost(httpClient, baseUrl + authcPrefix, command, null, null, 401);
    // with basic creds, should pass ...
    doHttpPost(httpClient, baseUrl + authcPrefix, command, user, pass, 200);
    verifySecurityStatus(
        httpClient,
        baseUrl + authcPrefix,
        "authentication/schemes[0]/credentials/harry",
        NOT_NULL_PREDICATE,
        5,
        user,
        pass);

    // authz command but missing the "scheme" wrapper
    command = "{\n" + "'set-user-role': {'harry':['users']}\n" + "}";
    doHttpPost(httpClient, baseUrl + authzPrefix, command, user, pass, 400);

    // add "harry" to the "users" role ...
    command = "{\n" + "'set-user-role': { 'basic': {'harry':['users']} }\n" + "}";
    doHttpPost(httpClient, baseUrl + authzPrefix, command, user, pass, 200);
    verifySecurityStatus(
        httpClient,
        baseUrl + authzPrefix,
        "authorization/schemes[0]/user-role/harry",
        NOT_NULL_PREDICATE,
        5,
        user,
        pass);

    // give the users role a custom permission
    verifySecurityStatus(
        httpClient,
        baseUrl + authzPrefix,
        "authorization/permissions[6]",
        NULL_PREDICATE,
        5,
        user,
        pass);
    command =
        "{\n"
            + "'set-permission': { 'name':'k8s-zk', 'role':'users', 'collection':null, 'path':'/admin/zookeeper/status' }\n"
            + "}";
    doHttpPost(httpClient, baseUrl + authzPrefix, command, user, pass, 200);
    verifySecurityStatus(
        httpClient,
        baseUrl + authzPrefix,
        "authorization/permissions[6]/path",
        new ExpectedValuePredicate("/admin/zookeeper/status"),
        5,
        user,
        pass);

    command =
        "{\n"
            + "'update-permission': { 'index':'7', 'name':'k8s-zk', 'role':'users', 'collection':null, 'path':'/admin/zookeeper/status2' }\n"
            + "}";
    doHttpPost(httpClient, baseUrl + authzPrefix, command, user, pass, 200);
    verifySecurityStatus(
        httpClient,
        baseUrl + authzPrefix,
        "authorization/permissions[6]/path",
        new ExpectedValuePredicate("/admin/zookeeper/status2"),
        5,
        user,
        pass);

    // delete the permission
    command = "{\n" + "'delete-permission': 7\n" + "}";
    doHttpPost(httpClient, baseUrl + authzPrefix, command, user, pass, 200);
    verifySecurityStatus(
        httpClient,
        baseUrl + authzPrefix,
        "authorization/permissions[6]",
        NULL_PREDICATE,
        5,
        user,
        pass);

    // delete the user
    command = "{\n" + "'delete-user': { 'basic': 'harry' }\n" + "}";

    doHttpPost(httpClient, baseUrl + authcPrefix, command, user, pass, 200);
    verifySecurityStatus(
        httpClient,
        baseUrl + authcPrefix,
        "authentication/schemes[0]/credentials/harry",
        NULL_PREDICATE,
        5,
        user,
        pass);

    // update the property on the mock (just to test routing to the mock plugin)
    command = "{\n" + "'set-property': { 'mock': { 'blockUnknown':false } }\n" + "}";

    doHttpPostWithHeader(
        httpClient, baseUrl + authcPrefix, command, "Authorization", "mock foo", 200);
    verifySecurityStatus(
        httpClient,
        baseUrl + authcPrefix,
        "authentication/schemes[1]/blockUnknown",
        new ExpectedValuePredicate(Boolean.FALSE),
        5,
        user,
        pass);
  }

  @Test
  public void testMultiAuthXBasicLookup() throws Exception {
    final String user = "admin";
    final String pass = "SolrRocks";

    HttpClient httpClient = jetty.getSolrClient().getHttpClient();
    String baseUrl = buildUrl(jetty.getLocalPort());

    verifySecurityStatus(httpClient, baseUrl + authcPrefix, "/errorMessages", null, 5);

    // Initialize security.json with multiple xbasic auth and other configured
    String multiAuthPluginSecurityJson =
        Files.readString(
            TEST_PATH().resolve("security").resolve("multi_auth_plugin_with_xbasic_security.json"),
            StandardCharsets.UTF_8);
    securityConfHandler.persistConf(
        new SecurityConfHandler.SecurityConfig()
            .setData(Utils.fromJSONString(multiAuthPluginSecurityJson)));
    securityConfHandler.securityConfEdited();

    // verify "WWW-Authenticate" headers are returned
    verifyWWWAuthenticateHeaders(httpClient, baseUrl);

    // Command that does not update anything in the current config
    String command = "{ 'set-property': { 'xbasic': { 'blockUnknown': true } } }";

    // verify that clients can still use "Basic" scheme with xBasic scheme configured in MultiAuth
    doHttpPost(httpClient, baseUrl + authcPrefix, command, user, pass, 200);

    command = "{ 'set-user': { 'xBasic': { 'harry': 'HarryIsCool' } } }";
    doHttpPost(httpClient, baseUrl + authcPrefix, command, user, pass, 200);
    verifySecurityStatus(
        httpClient,
        baseUrl + authcPrefix,
        "authentication/schemes[0]/credentials/harry",
        NOT_NULL_PREDICATE,
        5,
        user,
        pass);
  }

  @Test
  public void testMultiAuthMixedCaseScheme() throws Exception {
    final String user = "admin";
    final String pass = "SolrRocks";

    HttpClient httpClient = jetty.getSolrClient().getHttpClient();
    String baseUrl = buildUrl(jetty.getLocalPort());

    verifySecurityStatus(httpClient, baseUrl + authcPrefix, "/errorMessages", null, 5);

    // Initialize security.json with a mixed-case scheme name
    String multiAuthPluginSecurityJson =
        Files.readString(
            TEST_PATH()
                .resolve("security")
                .resolve("multi_auth_plugin_with_mixed_case_scheme_security.json"),
            StandardCharsets.UTF_8);
    securityConfHandler.persistConf(
        new SecurityConfHandler.SecurityConfig()
            .setData(Utils.fromJSONString(multiAuthPluginSecurityJson)));
    securityConfHandler.securityConfEdited();

    for (String scheme : List.of("xBasic", "xbasic")) {
      String newUser = "user_" + scheme;
      String command = "{ 'set-user': { '" + scheme + "': { '" + newUser + "': 'Pass' } } }";
      doHttpPost(httpClient, baseUrl + authcPrefix, command, user, pass, 200);
      verifySecurityStatus(
          httpClient,
          baseUrl + authcPrefix,
          "authentication/schemes[0]/credentials/" + newUser,
          NOT_NULL_PREDICATE,
          5,
          user,
          pass);

      command = "{ 'set-user-role': { '" + scheme + "': { '" + newUser + "': ['admin'] } } }";
      doHttpPost(httpClient, baseUrl + authzPrefix, command, user, pass, 200);
      verifySecurityStatus(
          httpClient,
          baseUrl + authzPrefix,
          "authorization/schemes[0]/user-role/" + newUser,
          NOT_NULL_PREDICATE,
          5,
          user,
          pass);
    }
    verifySecurityStatus(
        httpClient,
        baseUrl + authcPrefix,
        "authentication/schemes[0]/scheme",
        new ExpectedValuePredicate("xBasic"),
        5,
        user,
        pass);

    verifyWWWAuthenticateHeaders(httpClient, baseUrl);
  }

  @Test
  public void testMultiAuthWithBasicAndXBasic() throws Exception {
    final String user = "admin";
    final String xUser = "xadmin";
    final String pass = "SolrRocks";

    HttpClient httpClient = jetty.getSolrClient().getHttpClient();
    String baseUrl = buildUrl(jetty.getLocalPort());

    verifySecurityStatus(httpClient, baseUrl + authcPrefix, "/errorMessages", null, 5);

    // Initialize security.json with basic and xbasic scheme
    String multiAuthPluginSecurityJson =
        Files.readString(
            TEST_PATH()
                .resolve("security")
                .resolve("multi_auth_plugin_with_basic_and_xbasic_security.json"),
            StandardCharsets.UTF_8);
    securityConfHandler.persistConf(
        new SecurityConfHandler.SecurityConfig()
            .setData(Utils.fromJSONString(multiAuthPluginSecurityJson)));
    securityConfHandler.securityConfEdited();

    // verify "WWW-Authenticate" headers are returned
    verifyWWWAuthenticateHeaders(httpClient, baseUrl);

    // Command that does not update anything in the current config
    String command = "{ 'set-property': { 'basic': { 'blockUnknown': true } } }";

    // verify that basic takes precedence over xbasic when both present
    doHttpPost(httpClient, baseUrl + authcPrefix, command, user, pass, 200);

    // Since both are present, xbasic will never be looked up if client does not send XBasic
    // as auth scheme, and using xBasic won't work with BasicAuthPlugin, so this security
    // configuration should return 401 as it resolves with the plugin that uses "basic" as scheme
    doHttpPost(httpClient, baseUrl + authcPrefix, command, xUser, pass, 401);
  }

  @Test
  public void testSingleBasicSchemeIgnoresCase() {
    for (String name : List.of("basic", "Basic", "BASIC")) {
      assertTrue(
          name,
          MultiAuthPlugin.hasSingleBasicScheme(Map.of("schemes", List.of(Map.of("scheme", name)))));
    }
    assertFalse(
        MultiAuthPlugin.hasSingleBasicScheme(
            Map.of("schemes", List.of(Map.of("scheme", "bearer")))));
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testAuthenticationEditRejectsReplacedSchemePlugin() throws Exception {
    String passwordHash =
        "orwp2Ghgj39lmnrZOTm7Qtre1VqHFDfwAEzr0ApbN3Y= Ju5osoAqOX8iafhWpPP01E5P+sg8tK8tHON7rCYZRRw=";
    var scheme =
        Map.<String, Object>of(
            "scheme",
            "basic",
            "class",
            "solr.BasicAuthPlugin",
            "credentials",
            Map.of("admin", passwordHash));
    var config = Map.<String, Object>of("schemes", List.of(scheme));
    try (var plugin = new MultiAuthPlugin(jetty.getCoreContainer())) {
      plugin.init(Utils.getDeepCopy(config, 5));
      var replacement =
          Map.<String, Object>of(
              "schemes", List.of(Map.of("scheme", "basic", "class", "example.OtherPlugin")));
      var command = new CommandOperation("set-user", Map.of("alice", "password"));
      var error =
          expectThrows(SolrException.class, () -> plugin.edit(replacement, List.of(command)));
      assertEquals(SolrException.ErrorCode.CONFLICT.code, error.code());

      // A concurrent credential change keeps the same scheme and plugin class.
      var changedCredentials =
          Map.<String, Object>of(
              "schemes",
              List.of(
                  Map.of(
                      "scheme",
                      "Basic",
                      "class",
                      "solr.BasicAuthPlugin",
                      "credentials",
                      Map.of("bob", passwordHash))));
      var edited = plugin.edit(Utils.getDeepCopy(changedCredentials, 5), List.of(command));
      assertNotNull(edited);
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testAuthorizationEditRejectsChangedSchemeList() throws Exception {
    var scheme =
        Map.<String, Object>of(
            "scheme", "basic", "class", "solr.RuleBasedAuthorizationPlugin", "user-role", Map.of());
    var config = Map.<String, Object>of("schemes", List.of(scheme), "permissions", List.of());
    var plugin = new MultiAuthRuleBasedAuthorizationPlugin(jetty.getCoreContainer());
    try {
      plugin.init(Utils.getDeepCopy(config, 5));
      var changed =
          Map.<String, Object>of(
              "schemes",
              List.of(scheme, Map.of("scheme", "other", "class", "example.OtherPlugin")),
              "permissions",
              List.of());
      var command = new CommandOperation("set-user-role", Map.of("alice", "reader"));
      var error = expectThrows(SolrException.class, () -> plugin.edit(changed, List.of(command)));
      assertEquals(SolrException.ErrorCode.CONFLICT.code, error.code());
      assertNotNull(plugin.edit(Utils.getDeepCopy(config, 5), List.of(command)));
    } finally {
      plugin.close();
    }
  }

  @Test
  public void testMultiAuthWithSinglePlugin() throws Exception {
    final String user = "admin";
    final String pass = "SolrRocks";

    HttpClient httpClient = jetty.getSolrClient().getHttpClient();
    String baseUrl = buildUrl(jetty.getLocalPort());

    verifySecurityStatus(httpClient, baseUrl + authcPrefix, "/errorMessages", null, 5);

    // Configure a single Basic scheme for authentication and authorization
    String multiAuthPluginSecurityJson =
        Files.readString(
            TEST_PATH()
                .resolve("security")
                .resolve("multi_auth_plugin_with_basic_only_security.json"),
            StandardCharsets.UTF_8);
    securityConfHandler.persistConf(
        new SecurityConfHandler.SecurityConfig()
            .setData(Utils.fromJSONString(multiAuthPluginSecurityJson)));
    securityConfHandler.securityConfEdited();

    // verify "WWW-Authenticate" headers are returned
    verifyWWWAuthenticateHeaders(httpClient, baseUrl);

    String addUser = "{ 'set-user': { 'basic': { 'reader': 'ReadOnly' } } }";
    doHttpPost(httpClient, baseUrl + authcPrefix, addUser, user, pass, 200);

    String setRole = "{ 'set-user-role': { 'basic': { 'reader': ['reader'] } } }";
    doHttpPost(httpClient, baseUrl + authzPrefix, setRole, user, pass, 200);
    verifySecurityStatus(
        httpClient,
        baseUrl + authzPrefix,
        "authorization/schemes[0]/user-role/reader",
        new ExpectedValuePredicate(List.of("reader")),
        5,
        user,
        pass);

    doHttpPost(httpClient, baseUrl + authzPrefix, setRole, "reader", "ReadOnly", 403);

    // A legacy username can be the same as the scheme. A password is a scalar, not a wrapper.
    doHttpPost(
        httpClient,
        baseUrl + authcPrefix,
        "{ 'set-user': { 'basic': 'LegacyBasicPassword', 'other': 'LegacyOtherPassword' } }",
        user,
        pass,
        200);
    doHttpPost(
        httpClient,
        baseUrl + authzPrefix,
        "{ 'set-user-role': { 'basic': ['reader'] } }",
        user,
        pass,
        200);
    verifySecurityStatus(
        httpClient,
        baseUrl + authzPrefix,
        "authorization/schemes[0]/user-role/basic",
        new ExpectedValuePredicate(List.of("reader")),
        5,
        user,
        pass);
    doHttpPost(
        httpClient,
        baseUrl + authzPrefix,
        "{ 'set-user-role': { 'basic': null } }",
        user,
        pass,
        200);
    verifySecurityStatus(
        httpClient,
        baseUrl + authzPrefix,
        "authorization/schemes[0]/user-role/basic",
        null,
        5,
        user,
        pass);
    doHttpPost(
        httpClient,
        baseUrl + authcPrefix,
        "{ 'set-property': { 'blockUnknown': true } }",
        user,
        pass,
        200);
    doHttpPost(
        httpClient,
        baseUrl + authcPrefix,
        "{ 'delete-user': ['basic', 'other'] }",
        user,
        pass,
        200);
    doHttpPost(httpClient, baseUrl + authzPrefix, setRole, "basic", "LegacyBasicPassword", 401);
  }

  @Test
  public void testSingleBasicMultiAuthRejectsOtherSchemesWhenAnonymousAllowed() throws Exception {
    securityConfHandler.persistConf(
        new SecurityConfHandler.SecurityConfig()
            .setData(
                Utils.fromJSONString(
                    """
                    {
                      "authentication": {
                        "class": "solr.BasicAuthPlugin",
                        "realm": "BasicRealm",
                        "blockUnknown": false,
                        "credentials": {
                          "admin": "orwp2Ghgj39lmnrZOTm7Qtre1VqHFDfwAEzr0ApbN3Y= Ju5osoAqOX8iafhWpPP01E5P+sg8tK8tHON7rCYZRRw="
                        }
                      },
                      "authorization": {
                        "class": "solr.RuleBasedAuthorizationPlugin",
                        "permissions": [{"name": "security-read", "role": "admin"}]
                      }
                    }""")));
    securityConfHandler.securityConfEdited();

    var httpClient = jetty.getSolrClient().getHttpClient();
    String baseUrl = buildUrl(jetty.getLocalPort());
    String publicUrl = baseUrl + CommonParams.SYSTEM_INFO_PATH;
    assertEquals(200, httpClient.GET(publicUrl).getStatus());
    assertEquals(
        200,
        httpClient
            .newRequest(publicUrl)
            .headers(h -> h.add("Authorization", "Bearer test"))
            .send()
            .getStatus());

    securityConfHandler.persistConf(
        new SecurityConfHandler.SecurityConfig()
            .setData(
                Utils.fromJSONString(
                    """
                    {
                      "formatVersion": 2,
                      "authentication": {
                        "class": "solr.MultiAuthPlugin",
                        "schemes": [
                          {
                            "scheme": "basic",
                            "class": "solr.BasicAuthPlugin",
                            "realm": "BasicRealm",
                            "blockUnknown": false,
                            "credentials": {
                              "admin": "orwp2Ghgj39lmnrZOTm7Qtre1VqHFDfwAEzr0ApbN3Y= Ju5osoAqOX8iafhWpPP01E5P+sg8tK8tHON7rCYZRRw="
                            }
                          }
                        ]
                      },
                      "authorization": {
                        "class": "solr.MultiAuthRuleBasedAuthorizationPlugin",
                        "schemes": [
                          {
                            "scheme": "basic",
                            "class": "solr.RuleBasedAuthorizationPlugin"
                          }
                        ],
                        "permissions": [{"name": "security-read", "role": "admin"}]
                      }
                    }""")));
    securityConfHandler.securityConfEdited();

    assertEquals(200, httpClient.GET(publicUrl).getStatus());
    var unsupported =
        httpClient.newRequest(publicUrl).headers(h -> h.add("Authorization", "Bearer test")).send();
    assertEquals(401, unsupported.getStatus());
    assertEquals(
        List.of("basic realm=\"BasicRealm\""),
        unsupported.getHeaders().getValuesList("WWW-Authenticate"));
    assertEquals(401, httpClient.GET(baseUrl + authcPrefix).getStatus());
  }

  @Test
  public void testMultiAuthWithBasicAndMockPlugin() throws Exception {
    final String user = "admin";
    final String pass = "SolrRocks";

    HttpClient httpClient = jetty.getSolrClient().getHttpClient();
    String baseUrl = buildUrl(jetty.getLocalPort());

    verifySecurityStatus(httpClient, baseUrl + authcPrefix, "/errorMessages", null, 5);

    // Initialize security.json with a single plugin configured
    String multiAuthPluginSecurityJson =
        Files.readString(
            TEST_PATH()
                .resolve("security")
                .resolve("multi_auth_plugin_with_mock_and_basic_security.json"),
            StandardCharsets.UTF_8);
    securityConfHandler.persistConf(
        new SecurityConfHandler.SecurityConfig()
            .setData(Utils.fromJSONString(multiAuthPluginSecurityJson)));
    securityConfHandler.securityConfEdited();

    // verify "WWW-Authenticate" headers are returned
    verifyWWWAuthenticateHeaders(httpClient, baseUrl);

    // Command that does not update anything in the current config
    String command = "{ 'set-property': { 'basic': { 'blockUnknown': true } } }";

    // verify that the basic auth plugin works and is looked up as expected
    doHttpPost(httpClient, baseUrl + authcPrefix, command, user, pass, 200);
  }

  @Test
  public void testMultiAuthWithBasicPluginAndAjax() throws Exception {
    var httpClient = jetty.getSolrClient().getHttpClient();
    String baseUrl = buildUrl(jetty.getLocalPort());

    verifySecurityStatus(httpClient, baseUrl + authcPrefix, "/errorMessages", null, 5);

    // Initialize security.json with a single plugin configured
    String multiAuthPluginSecurityJson =
        Files.readString(
            TEST_PATH().resolve("security").resolve("multi_auth_plugin_security.json"),
            StandardCharsets.UTF_8);
    securityConfHandler.persistConf(
        new SecurityConfHandler.SecurityConfig()
            .setData(Utils.fromJSONString(multiAuthPluginSecurityJson)));
    securityConfHandler.securityConfEdited();

    // Pretend to send unauthorized AJAX request
    try {
      var response =
          httpClient
              .newRequest(baseUrl + CommonParams.SYSTEM_INFO_PATH)
              .headers(h -> h.add("X-Requested-With", "XMLHttpRequest"))
              .send();
      assertEquals("Unauthorized response was expected", 401, response.getStatus());

      // Only first plugin is expected as response, which is also xBasic if BasicAuthPlugin
      List<String> actualSchemes = response.getHeaders().getValuesList("WWW-Authenticate");

      // Only the first scheme is expected for AJAX-Requests
      assertEquals("Only one scheme was expected", 1, actualSchemes.size());

      // In case of BasicAuthPlugin, xBasic should be returned if AJAX request sent and handled by
      // BasicAuthPlugin
      String expectedScheme = "xBasic realm=\"basicRealm\"";
      assertEquals(
          "Mapped xBasic challenge expected from first plugin which is BasicAuthPlugin",
          expectedScheme,
          actualSchemes.getFirst());
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testBrowserFetchGetsXBasicChallengeForBasicScheme() throws Exception {
    var httpClient = jetty.getSolrClient().getHttpClient();
    String baseUrl = buildUrl(jetty.getLocalPort());

    verifySecurityStatus(httpClient, baseUrl + authcPrefix, "/errorMessages", null, 5);

    String multiAuthPluginSecurityJson =
        Files.readString(
            TEST_PATH().resolve("security").resolve("multi_auth_plugin_security.json"),
            StandardCharsets.UTF_8);
    securityConfHandler.persistConf(
        new SecurityConfHandler.SecurityConfig()
            .setData(Utils.fromJSONString(multiAuthPluginSecurityJson)));
    securityConfHandler.securityConfEdited();

    // A browser fetch() without credentials: every scheme is announced, but basic as xBasic so the
    // browser does not show its own prompt.
    var fetch =
        httpClient
            .newRequest(baseUrl + CommonParams.SYSTEM_INFO_PATH)
            .headers(h -> h.add("Sec-Fetch-Dest", "empty").add("Sec-Fetch-Mode", "cors"))
            .send();
    assertEquals(401, fetch.getStatus());
    List<String> challenges = fetch.getHeaders().getValuesList("WWW-Authenticate");
    assertEquals(
        List.of("xBasic realm=\"basicRealm\"", "mock realm=\"mockRealm\"", "mocknorealm"),
        challenges);

    // Other clients, such as curl or SolrJ, keep the standard Basic challenge.
    var plain = httpClient.GET(baseUrl + CommonParams.SYSTEM_INFO_PATH);
    assertEquals(401, plain.getStatus());
    assertTrue(
        plain
            .getHeaders()
            .getValuesList("WWW-Authenticate")
            .contains("basic realm=\"basicRealm\""));
  }

  private int doHttpGetAnonymous(HttpClient httpClient, String url) throws IOException {
    try {
      return httpClient.GET(url).getStatus();
    } catch (Exception e) {
      throw new IOException(e);
    }
  }

  private void verifyWWWAuthenticateHeaders(HttpClient httpClient, String baseUrl)
      throws Exception {
    var response = httpClient.GET(baseUrl + CommonParams.SYSTEM_INFO_PATH);
    List<String> actualSchemes = response.getHeaders().getValuesList("WWW-Authenticate");

    List<String> expectedSchemes = generateExpectedSchemes();
    actualSchemes.sort(String.CASE_INSENSITIVE_ORDER);
    expectedSchemes.sort(String.CASE_INSENSITIVE_ORDER);

    assertEquals(
        "The actual schemes and realms should match the expected ones exactly",
        expectedSchemes.stream().map(s -> s.toLowerCase(Locale.ROOT)).collect(Collectors.toList()),
        actualSchemes.stream().map(s -> s.toLowerCase(Locale.ROOT)).collect(Collectors.toList()));
  }

  @SuppressWarnings("unchecked")
  private List<String> generateExpectedSchemes() {
    Map<String, Object> data = securityConfHandler.getSecurityConfig(false).getData();
    Map<String, Object> authentication = (Map<String, Object>) data.get("authentication");
    List<Map<String, Object>> schemes = (List<Map<String, Object>>) authentication.get("schemes");

    return schemes.stream()
        .map(
            schemeMap -> {
              String scheme = (String) schemeMap.get("scheme");
              String realm = (String) schemeMap.get("realm");
              return realm != null ? scheme + " realm=\"" + realm + "\"" : scheme;
            })
        .collect(Collectors.toList());
  }

  private static final class MockPrincipal implements Principal, Serializable {
    @Override
    public String getName() {
      return "mock";
    }
  }

  public static final class MockAuthPluginForTesting extends AuthenticationPlugin
      implements ConfigEditablePlugin {

    @Override
    public void init(Map<String, Object> pluginConfig) {}

    @Override
    public boolean doAuthenticate(
        HttpServletRequest request, HttpServletResponse response, FilterChain filterChain)
        throws Exception {
      Principal principal = new MockPrincipal();
      request = wrapWithPrincipal(request, principal, "mock");
      filterChain.doFilter(request, response);
      return true;
    }

    @Override
    public Map<String, Object> edit(
        Map<String, Object> latestConf, List<CommandOperation> commands) {
      for (CommandOperation op : commands) {
        if ("set-property".equals(op.name)) {
          for (Map.Entry<String, Object> e : op.getDataMap().entrySet()) {
            if ("blockUnknown".equals(e.getKey())) {
              latestConf.put(e.getKey(), e.getValue());
              return latestConf;
            } else {
              op.addError("Unknown property " + e.getKey());
            }
          }
        } else {
          throw new SolrException(
              SolrException.ErrorCode.BAD_REQUEST, "Unsupported command: " + op.name);
        }
      }
      return null;
    }
  }

  private static final class ExpectedValuePredicate implements Predicate<Object> {
    final Object expected;

    ExpectedValuePredicate(Object exp) {
      this.expected = exp;
    }

    @Override
    public boolean test(Object s) {
      return expected.equals(s);
    }
  }
}
