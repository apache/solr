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
package org.apache.solr.handler.admin;

import static org.apache.solr.handler.admin.SecurityConfHandler.SecurityConfig;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.common.SolrErrorWrappingException;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.util.CommandOperation;
import org.apache.solr.common.util.Utils;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.core.SolrResourceLoader;
import org.apache.solr.request.SolrQueryRequestBase;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.solr.security.BasicAuthPlugin;
import org.apache.solr.security.MultiAuthPlugin;
import org.apache.solr.security.RuleBasedAuthorizationPlugin;
import org.apache.solr.util.ContentStreamBase;

public class SecurityConfHandlerTest extends SolrTestCaseJ4 {

  @SuppressWarnings({"unchecked", "rawtypes"})
  public void testEdit() throws Exception {
    MockSecurityHandler handler = new MockSecurityHandler();
    String command =
        "{\n"
            + "'set-user': {'tom':'TomIsCool'},\n"
            + "'set-user':{ 'tom':'TomIsUberCool'}\n"
            + "}";
    SolrQueryRequestBase req = new SolrQueryRequestBase(null, new ModifiableSolrParams());
    req.getContext().put("httpMethod", SolrRequest.METHOD.POST);
    req.getContext().put("path", "/admin/authentication");
    ContentStreamBase.ByteArrayStream o =
        new ContentStreamBase.ByteArrayStream(command.getBytes(StandardCharsets.UTF_8), "");
    req.setContentStreams(List.of(o));
    handler.handleRequestBody(req, new SolrQueryResponse());

    try (BasicAuthPlugin basicAuth = new BasicAuthPlugin()) {
      SecurityConfig securityCfg = handler.m.get("/security.json");
      basicAuth.init((Map<String, Object>) securityCfg.getData().get("authentication"));
      assertTrue(basicAuth.authenticate("tom", "TomIsUberCool"));

      command = "{\n" + "'set-user': {'harry':'HarryIsCool'},\n" + "'delete-user': ['tom']\n" + "}";
      o = new ContentStreamBase.ByteArrayStream(command.getBytes(StandardCharsets.UTF_8), "");
      req.setContentStreams(List.of(o));
      handler.handleRequestBody(req, new SolrQueryResponse());
      securityCfg = handler.m.get("/security.json");
      assertEquals(3, securityCfg.getVersion());
      Map result = (Map) securityCfg.getData().get("authentication");
      result = (Map) result.get("credentials");
      assertEquals(1, result.size());
    }

    command =
        "{'set-permission':{ collection : acoll ,\n"
            + "                      path : '/nonexistentpath',\n"
            + "                      role :guest },\n"
            + "'set-user-role': { 'tom': ['admin','dev']},"
            + "'set-permission':{'name': 'security-edit',\n"
            + "                  'role': 'admin'}\n"
            + "}";

    req = new SolrQueryRequestBase(null, new ModifiableSolrParams());
    req.getContext().put("httpMethod", SolrRequest.METHOD.POST);
    req.getContext().put("path", "/admin/authorization");
    o = new ContentStreamBase.ByteArrayStream(command.getBytes(StandardCharsets.UTF_8), "");
    req.setContentStreams(List.of(o));
    SolrQueryResponse rsp = new SolrQueryResponse();
    handler.handleRequestBody(req, rsp);
    assertNull(rsp.getValues().get(CommandOperation.ERR_MSGS));
    Map authzconf = (Map) handler.m.get("/security.json").getData().get("authorization");
    Map userRoles = (Map) authzconf.get("user-role");
    List tomRoles = (List) userRoles.get("tom");
    assertTrue(tomRoles.contains("admin"));
    assertTrue(tomRoles.contains("dev"));
    List<Map> permissions = (List<Map>) authzconf.get("permissions");
    assertEquals(2, permissions.size());
    for (Map p : permissions) {
      assertEquals("acoll", p.get("collection"));
      break;
    }
    command =
        "{\n"
            + "'set-permission':{index : 2,  name : security-edit,\n"
            + "                  'role': ['admin','dev']\n"
            + "                  }}";
    req = new SolrQueryRequestBase(null, new ModifiableSolrParams());
    req.getContext().put("httpMethod", SolrRequest.METHOD.POST);
    req.getContext().put("path", "/admin/authorization");
    o = new ContentStreamBase.ByteArrayStream(command.getBytes(StandardCharsets.UTF_8), "");
    req.setContentStreams(List.of(o));
    rsp = new SolrQueryResponse();
    handler.handleRequestBody(req, rsp);
    authzconf = (Map) handler.m.get("/security.json").getData().get("authorization");
    permissions = (List<Map>) authzconf.get("permissions");

    Map p = permissions.get(1);
    assertEquals("security-edit", p.get("name"));
    List rol = (List) p.get("role");
    assertEquals("admin", rol.get(0));
    assertEquals("dev", rol.get(1));

    command =
        "{\n"
            + "'update-permission':{'index': 1,\n"
            + "                  'role': ['guest','admin']\n"
            + "                  }}";
    req = new SolrQueryRequestBase(null, new ModifiableSolrParams());
    req.getContext().put("httpMethod", SolrRequest.METHOD.POST);
    req.getContext().put("path", "/admin/authorization");
    o = new ContentStreamBase.ByteArrayStream(command.getBytes(StandardCharsets.UTF_8), "");
    req.setContentStreams(List.of(o));
    rsp = new SolrQueryResponse();
    handler.handleRequestBody(req, rsp);
    authzconf = (Map) handler.m.get("/security.json").getData().get("authorization");
    permissions = (List<Map>) authzconf.get("permissions");

    p = permissions.get(0);
    assertEquals("acoll", p.get("collection"));
    rol = (List) p.get("role");
    assertEquals("guest", rol.get(0));
    assertEquals("admin", rol.get(1));

    command = "{\n" + "delete-permission: 1,\n" + " set-user-role : { tom :null}\n" + "}";
    req = new SolrQueryRequestBase(null, new ModifiableSolrParams());
    req.getContext().put("httpMethod", SolrRequest.METHOD.POST);
    req.getContext().put("path", "/admin/authorization");
    o = new ContentStreamBase.ByteArrayStream(command.getBytes(StandardCharsets.UTF_8), "");
    req.setContentStreams(List.of(o));
    rsp = new SolrQueryResponse();
    handler.handleRequestBody(req, rsp);
    assertNull(rsp.getValues().get(CommandOperation.ERR_MSGS));
    authzconf = (Map) handler.m.get("/security.json").getData().get("authorization");
    userRoles = (Map) authzconf.get("user-role");
    assertEquals(0, userRoles.size());
    permissions = (List<Map>) authzconf.get("permissions");
    assertEquals(1, permissions.size());

    for (Map permission : permissions) {
      assertNotEquals("some-permission", permission.get("name"));
    }
    // -ve test security edit is a well-known permission, only role attribute should be provided
    command =
        "{\n"
            + "'set-permission':{index : 2,  'name': 'security-edit',\n"
            + "                  'method':'POST',"
            + "                  'role': 'admin'\n"
            + "                  }}";
    final SolrQueryRequestBase badReq = new SolrQueryRequestBase(null, new ModifiableSolrParams());
    badReq.getContext().put("httpMethod", SolrRequest.METHOD.POST);
    badReq.getContext().put("path", "/admin/authorization");
    o = new ContentStreamBase.ByteArrayStream(command.getBytes(StandardCharsets.UTF_8), "");
    badReq.setContentStreams(List.of(o));
    final SolrQueryResponse badRsp = new SolrQueryResponse();
    SolrErrorWrappingException ex =
        assertThrows(
            SolrErrorWrappingException.class, () -> handler.handleRequestBody(badReq, badRsp));
    assertEquals(SolrException.ErrorCode.BAD_REQUEST.code, ex.code());
    assertTrue(ex.getMessage().contains("method is not a valid key for the permission"));
    handler.close();
  }

  public void testStaleAuthenticationEditConflictsDuringMigration() throws Exception {
    assertStaleAuthenticationEditConflicts(false);
  }

  public void testStaleAuthenticationEditConflictsDuringRollback() throws Exception {
    assertStaleAuthenticationEditConflicts(true);
  }

  public void testUnresolvableStoredClassDoesNotBlockEdits() throws Exception {
    assumeWorkingMockito();
    try (var loader = new SolrResourceLoader(createTempDir())) {
      var cores = mock(CoreContainer.class);
      when(cores.getResourceLoader()).thenReturn(loader);
      try (var basic = new BasicAuthPlugin()) {
        var credentials =
            Map.of(
                "admin",
                "orwp2Ghgj39lmnrZOTm7Qtre1VqHFDfwAEzr0ApbN3Y= Ju5osoAqOX8iafhWpPP01E5P+sg8tK8tHON7rCYZRRw=");
        basic.init(Map.of("class", "solr.BasicAuthPlugin", "credentials", credentials));
        var authn = new HashMap<String, Object>();
        authn.put("class", "pkg:com.example.MissingPlugin");
        authn.put("credentials", new HashMap<>(credentials));
        var data = new HashMap<String, Object>();
        data.put("formatVersion", 2);
        data.put("authentication", authn);
        var persisted = new SecurityConfig[1];
        try (var handler =
                new SecurityConfHandler(cores) {
                  @Override
                  Object getPlugin(String key) {
                    return basic;
                  }

                  @Override
                  protected void getConf(SolrQueryResponse rsp, String key) {}

                  @Override
                  public SecurityConfig getSecurityConfig(boolean getFresh) {
                    return new SecurityConfig().setData(new HashMap<>(data)).setVersion(1);
                  }

                  @Override
                  protected boolean persistConf(SecurityConfig candidate) {
                    persisted[0] = candidate;
                    return true;
                  }
                };
            var req = new SolrQueryRequestBase(null, new ModifiableSolrParams())) {
          handler.editSecurityConfig(
              req,
              "authentication",
              List.of(new CommandOperation("set-user", Map.of("tom", "TomIsCool"))));
          assertNotNull("The edit must be persisted", persisted[0]);
        }
      }
    }
  }

  private void assertStaleAuthenticationEditConflicts(boolean rollback) throws Exception {
    assumeWorkingMockito();
    try (var loader = new SolrResourceLoader(createTempDir())) {
      var cores = mock(CoreContainer.class);
      when(cores.getResourceLoader()).thenReturn(loader);
      try (var basic = new BasicAuthPlugin();
          var multiAuth = new MultiAuthPlugin(cores)) {
        var credentials =
            Map.of(
                "admin",
                "orwp2Ghgj39lmnrZOTm7Qtre1VqHFDfwAEzr0ApbN3Y= Ju5osoAqOX8iafhWpPP01E5P+sg8tK8tHON7rCYZRRw=");
        var basicConf =
            Map.<String, Object>of("class", "solr.BasicAuthPlugin", "credentials", credentials);
        var multiAuthConf =
            Map.<String, Object>of(
                "class",
                "solr.MultiAuthPlugin",
                "schemes",
                List.of(
                    Map.of(
                        "scheme",
                        "basic",
                        "class",
                        "solr.BasicAuthPlugin",
                        "credentials",
                        credentials)));
        basic.init(basicConf);
        multiAuth.init(multiAuthConf);
        var legacy = Map.<String, Object>of("authentication", basicConf);
        var migrated = Map.<String, Object>of("formatVersion", 2, "authentication", multiAuthConf);
        var before =
            new SecurityConfig().setData(new HashMap<>(rollback ? migrated : legacy)).setVersion(1);
        var converted =
            new SecurityConfig().setData(new HashMap<>(rollback ? legacy : migrated)).setVersion(2);
        var expected = Utils.toJSON(converted.getData());

        try (var handler =
                new SecurityConfHandler(cores) {
                  private SecurityConfig stored = before;

                  @Override
                  Object getPlugin(String key) {
                    return rollback ? multiAuth : basic;
                  }

                  @Override
                  protected void getConf(SolrQueryResponse rsp, String key) {}

                  @Override
                  public SecurityConfig getSecurityConfig(boolean getFresh) {
                    return stored;
                  }

                  @Override
                  protected boolean persistConf(SecurityConfig candidate) {
                    assertSame(before, candidate);
                    // The conversion won the version-checked write before this edit.
                    stored = converted;
                    return false;
                  }
                };
            var req = new SolrQueryRequestBase(null, new ModifiableSolrParams())) {
          req.getContext().put("httpMethod", SolrRequest.METHOD.POST);
          req.getContext().put("path", "/admin/authentication");
          var payload = "{\"set-user\":{\"tom\":\"TomIsCool\"}}".getBytes(StandardCharsets.UTF_8);
          req.setContentStreams(List.of(new ContentStreamBase.ByteArrayStream(payload, "")));

          var failure =
              expectThrows(
                  SolrException.class,
                  () -> handler.handleRequestBody(req, new SolrQueryResponse()));
          assertEquals(SolrException.ErrorCode.CONFLICT.code, failure.code());
          assertTrue(
              failure.getMessage(), failure.getMessage().contains("Security plugin changed"));
          assertSame(converted, handler.getSecurityConfig(true));
          assertArrayEquals(expected, Utils.toJSON(converted.getData()));
          assertEquals(2, converted.getVersion());
        }
      }
    }
  }

  @SuppressWarnings("unchecked")
  public void testRetryPlacesBeforeIdAndReturnsPersistedId() throws Exception {
    try (MockSecurityHandler handler =
        new MockSecurityHandler() {
          boolean raced;

          @Override
          public SecurityConfig getSecurityConfig(boolean getFresh) {
            SecurityConfig stored = super.getSecurityConfig(getFresh);
            return new SecurityConfig()
                .setData(Utils.getDeepCopy(stored.getData(), 10))
                .setVersion(stored.getVersion());
          }

          @Override
          protected boolean persistConf(SecurityConfig props) {
            if (!raced) {
              raced = true;
              SecurityConfig concurrent = getSecurityConfig(false);
              Map<String, Object> authz =
                  (Map<String, Object>) concurrent.getData().get("authorization");
              List<Map<String, Object>> permissions =
                  (List<Map<String, Object>>) authz.get("permissions");
              permissions.add(0, new HashMap<>(Map.of("name", "all", "role", "admin")));
              super.persistConf(concurrent);
              return false;
            }
            return super.persistConf(props);
          }
        }) {
      Map<String, Object> authz = new HashMap<>();
      authz.put("class", "solr." + RuleBasedAuthorizationPlugin.class.getSimpleName());
      authz.put(
          "permissions",
          List.of(
              Map.of("name", "read", "role", "dev", "id", "read-id", "index", 1),
              Map.of("name", "update", "role", "dev", "id", "update-id", "index", 2)));
      handler.m.get("/security.json").getData().put("authorization", authz);

      List<CommandOperation> applied =
          handler.editSecurityConfig(
              new SolrQueryRequestBase(null, new ModifiableSolrParams()),
              "authorization",
              List.of(
                  new CommandOperation(
                      "set-permission",
                      Map.of("name", "security-edit", "role", "admin", "before", "update-id"))));

      List<Map<String, Object>> permissions =
          (List<Map<String, Object>>)
              ((Map<String, Object>) handler.m.get("/security.json").getData().get("authorization"))
                  .get("permissions");
      assertEquals(
          List.of("all", "read", "security-edit", "update"),
          permissions.stream().map(p -> p.get("name")).toList());
      assertEquals(permissions.get(2).get("id"), applied.get(0).getStr("id"));
    }
  }

  public static class MockSecurityHandler extends SecurityConfHandler {
    private Map<String, SecurityConfig> m;
    final BasicAuthPlugin basicAuthPlugin = new BasicAuthPlugin();
    final RuleBasedAuthorizationPlugin rulesBasedAuthorizationPlugin =
        new RuleBasedAuthorizationPlugin();

    public MockSecurityHandler() {
      super(null);
      m = new HashMap<>();
      SecurityConfig sp = new SecurityConfig();
      Map<String, Object> securityData = new HashMap<>();
      securityData.put(
          "authentication", Map.of("class", "solr." + BasicAuthPlugin.class.getSimpleName()));
      securityData.put(
          "authorization",
          Map.of("class", "solr." + RuleBasedAuthorizationPlugin.class.getSimpleName()));
      sp.setVersion(1);
      sp.setData(securityData);
      m.put("/security.json", sp);

      basicAuthPlugin.init(Map.of("credentials", Map.of("ignore", "me")));

      rulesBasedAuthorizationPlugin.init(new HashMap<>());
    }

    @Override
    Object getPlugin(String key) {
      if (key.equals("authentication")) {
        return basicAuthPlugin;
      }
      if (key.equals("authorization")) {
        return rulesBasedAuthorizationPlugin;
      }
      return null;
    }

    @Override
    protected void getConf(SolrQueryResponse rsp, String key) {
      // NOP
    }

    @Override
    public SecurityConfig getSecurityConfig(boolean getFresh) {
      return m.get("/security.json");
    }

    @Override
    protected boolean persistConf(SecurityConfig props) {
      SecurityConfig fromMap = m.get("/security.json");
      if (fromMap.getVersion() == props.getVersion()) {
        props.setVersion(props.getVersion() + 1);
        m.put("/security.json", props);
        return true;
      } else {
        return false;
      }
    }

    public String getStandardJson() throws Exception {
      String command = "{\n" + "'set-user': {'solr':'SolrRocks'}\n" + "}";
      SolrQueryRequestBase req = new SolrQueryRequestBase(null, new ModifiableSolrParams());
      req.getContext().put("httpMethod", SolrRequest.METHOD.POST);
      req.getContext().put("path", "/admin/authentication");
      ContentStreamBase.ByteArrayStream o =
          new ContentStreamBase.ByteArrayStream(command.getBytes(StandardCharsets.UTF_8), "");
      req.setContentStreams(List.of(o));
      handleRequestBody(req, new SolrQueryResponse());

      command =
          "{'set-user-role': { 'solr': 'admin'},\n"
              + "'set-permission':{'name': 'security-edit', 'role': 'admin'}"
              + "}";
      req = new SolrQueryRequestBase(null, new ModifiableSolrParams());
      req.getContext().put("httpMethod", SolrRequest.METHOD.POST);
      req.getContext().put("path", "/admin/authorization");
      o = new ContentStreamBase.ByteArrayStream(command.getBytes(StandardCharsets.UTF_8), "");
      req.setContentStreams(List.of(o));
      SolrQueryResponse rsp = new SolrQueryResponse();
      handleRequestBody(req, rsp);
      Map<String, Object> data = m.get("/security.json").getData();
      ((Map) data.get("authentication")).remove("");
      ((Map) data.get("authorization")).remove("");
      return Utils.toJSONString(data);
    }
  }

  public static void main(String[] args) throws Exception {
    try (MockSecurityHandler msh = new MockSecurityHandler()) {
      System.out.println(msh.getStandardJson());
    }
  }
}
