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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.solr.client.solrj.SolrRequest.METHOD.POST;
import static org.apache.solr.common.params.CommonParams.COLLECTIONS_HANDLER_PATH;
import static org.apache.solr.common.params.CommonParams.CONFIGSETS_HANDLER_PATH;
import static org.apache.solr.common.params.CommonParams.CORES_HANDLER_PATH;
import static org.apache.solr.common.util.ValidatingJsonMap.NOT_NULL;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.startsWith;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.annotation.JsonAnySetter;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.api.AnnotatedApi;
import org.apache.solr.api.Api;
import org.apache.solr.api.ApiBag;
import org.apache.solr.api.Command;
import org.apache.solr.api.EndPoint;
import org.apache.solr.api.PayloadObj;
import org.apache.solr.api.V2HttpCall;
import org.apache.solr.api.V2HttpCall.CompositeApi;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.request.beans.PluginMeta;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.annotation.JsonProperty;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.common.util.CommandOperation;
import org.apache.solr.common.util.JsonSchemaValidator;
import org.apache.solr.common.util.ReflectMapWriter;
import org.apache.solr.common.util.StrUtils;
import org.apache.solr.common.util.Utils;
import org.apache.solr.common.util.ValidatingJsonMap;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.core.PluginBag;
import org.apache.solr.handler.SchemaHandler;
import org.apache.solr.handler.SolrConfigHandler;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.request.SolrQueryRequestBase;
import org.apache.solr.request.SolrRequestHandler;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.solr.security.PermissionNameProvider;
import org.apache.solr.util.ContentStream;
import org.apache.solr.util.ContentStreamBase;

public class TestApiFramework extends SolrTestCaseJ4 {

  public void testFramework() {
    Map<String, Object[]> calls = new HashMap<>();
    Map<String, Object> out = new HashMap<>();
    CoreContainer mockCC = getCoreContainerMock(calls, out);
    PluginBag<SolrRequestHandler> containerHandlers =
        new PluginBag<>(SolrRequestHandler.class, null, false);
    TestCollectionAPIs.MockCollectionsHandler collectionsHandler =
        new TestCollectionAPIs.MockCollectionsHandler();
    containerHandlers.put(COLLECTIONS_HANDLER_PATH, collectionsHandler);
    for (Api api : collectionsHandler.getApis()) {
      containerHandlers.getApiBag().register(api);
    }
    containerHandlers.put(CORES_HANDLER_PATH, new CoreAdminHandler(mockCC));
    containerHandlers.put(CONFIGSETS_HANDLER_PATH, new ConfigSetsHandler(mockCC));
    out.put("getRequestHandlers", containerHandlers);

    PluginBag<SolrRequestHandler> coreHandlers =
        new PluginBag<>(SolrRequestHandler.class, null, false);
    coreHandlers.put("/schema", new SchemaHandler());
    coreHandlers.put("/config", new SolrConfigHandler());

    Map<String, String> parts = new HashMap<>();
    String fullPath = "/collections/hello";
    Api api = V2HttpCall.getApiInfo(containerHandlers, fullPath, "POST", fullPath, parts);
    assertNotNull(api);
    assertEquals("hello", parts.get("collection"));

    parts = new HashMap<>();
    api = V2HttpCall.getApiInfo(containerHandlers, fullPath, "POST", null, parts);
    assertNotNull(api);
    assertConditions(api.getSpec(), Map.of("/methods[0]", "POST", "/commands/modify", NOT_NULL));
    assertEquals("hello", parts.get("collection"));

    SolrQueryResponse rsp = invoke(containerHandlers, null, "/collections/_introspect", mockCC);

    Set<String> methodNames = new HashSet<>();
    methodNames.add(rsp.getValues()._getStr("/spec[0]/methods[0]"));
    methodNames.add(rsp.getValues()._getStr("/spec[1]/methods[0]"));
    methodNames.add(rsp.getValues()._getStr("/spec[2]/methods[0]"));
    assertTrue(methodNames.contains("POST"));
  }

  public void testPayload() {
    String json = "{name:item1, version: '0.1', files  :[a.jar, b.jar]}";
    Utils.fromJSONString(json);

    ApiBag apiBag = new ApiBag(false);
    List<Api> apis = apiBag.registerObject(new ApiTest());

    ValidatingJsonMap spec = apis.get(0).getSpec();

    assertEquals("POST", spec._getStr("/methods[0]"));
    assertEquals("POST", spec._getStr("/methods[0]"));
    assertEquals("/foos", spec._getStr("/url/paths[0]"));
    assertEquals("string", spec._getStr("/commands/add/properties/name/type"));
    assertEquals("array", spec._getStr("/commands/add/properties/files/type"));
    assertEquals("string", spec._getStr("/commands/add/properties/files/items/type"));
    assertEquals("string", spec._getStr("/commands/delete/items/type"));
    SolrQueryResponse rsp =
        v2ApiInvoke(
            apiBag,
            "/foos",
            "POST",
            new ModifiableSolrParams(),
            new ByteArrayInputStream(
                "{add:{name:myfoo, version: '1.0', files : [a.jar, b.jar]}}".getBytes(UTF_8)));

    FooVersion fooVersion = (FooVersion) rsp.getValues().get("add");
    assertEquals("myfoo", fooVersion.name);
    assertEquals("1.0", fooVersion.version);
    assertEquals("a.jar", fooVersion.files.get(0));
    assertEquals("b.jar", fooVersion.files.get(1));

    apiBag.registerObject(new C());
    rsp =
        v2ApiInvoke(
            apiBag,
            "/path1",
            "POST",
            new ModifiableSolrParams(),
            new ByteArrayInputStream(
                "{\"name\":\"myfoo\", \"version\": \"1.0\", \"files\" : [\"a.jar\", \"b.jar\"]}"
                    .getBytes(UTF_8)));
    assertEquals("myfoo", rsp.getValues()._getStr("payload/name"));
    assertEquals("1.0", rsp.getValues()._getStr("payload/version"));
  }

  public void testTrailingJsonRejectsEndpointBody() {
    final ApiBag apiBag = new ApiBag(false);
    apiBag.registerObject(new C());
    final String body = "{\"name\":\"a\",\"version\":\"1\",\"files\":[\"a.jar\"]} {}";
    final var error = expectThrows(SolrException.class, () -> post(apiBag, "/path1", body));
    assertEquals(400, error.code());
  }

  public void testUnknownPropertiesAreRejected() {
    final ApiBag apiBag = new ApiBag(false);
    final CountingApi api = new CountingApi();
    apiBag.registerObject(api);
    apiBag.registerObject(new C());
    final String foo = "\"name\":\"a\", \"version\":\"1\", \"files\":[\"a.jar\"]";

    // the first command is valid, but must not run if a later one is rejected
    SolrException e =
        expectThrows(
            SolrException.class,
            () ->
                post(
                    apiBag,
                    "/count",
                    "{\"one\":{" + foo + "}, \"two\":{" + foo + ", \"fils\":1}}"));
    assertEquals(400, e.code());
    assertThat(e.getMessage(), containsString("Unknown field 'fils'"));
    assertEquals(0, api.calls);

    // the schema accepts this value, but it's too large for the Integer that it is read into
    e =
        expectThrows(
            SolrException.class,
            () ->
                post(
                    apiBag,
                    "/count",
                    "{\"one\":{" + foo + "}, \"three\":{\"count\":99999999999}}"));
    assertEquals(400, e.code());
    assertThat(e.getMessage(), startsWith("Invalid value of 'count' in 'three': "));
    assertEquals(0, api.calls);

    post(apiBag, "/count", "{\"one\":{" + foo + "}, \"two\":{" + foo + ", \"fils\":null}}");
    assertEquals(2, api.calls);

    // the request body is the payload, which no schema describes
    for (String path : List.of("/path1", "/path3")) {
      e = expectThrows(SolrException.class, () -> post(apiBag, path, "{" + foo + ", \"fils\":1}"));
      assertEquals(400, e.code());
      assertEquals(
          "Unknown property 'fils' in the request body:"
              + " known properties are 'files', 'name', 'version'",
          e.getMessage());
      assertEquals("a", post(apiBag, path, "{" + foo + "}").getValues()._getStr("payload/name"));
    }
  }

  public void testScalarPayloadIsConvertedBeforeExecution() {
    final ApiBag apiBag = new ApiBag(false);
    final CountingApi api = new CountingApi();
    apiBag.registerObject(api);
    final var error =
        expectThrows(
            SolrException.class,
            () -> post(apiBag, "/count", "{\"three\":{\"count\":1},\"scalar\":99999999999}"));
    assertEquals(0, api.calls);
    assertEquals(400, error.code());
    assertThat(error.getMessage(), containsString("'scalar'"));

    assertEquals(42, post(apiBag, "/count", "{\"scalar\":42}").getValues().get("scalar"));
  }

  public void testInheritedGenericPayload() {
    final ApiBag apiBag = new ApiBag(false);
    apiBag.registerObject(new GenericApi());
    final var spec = apiBag.lookup("/generic", "POST", new HashMap<>()).getSpec();
    assertEquals(
        "string", Utils.getObjectByPath(spec, false, "/commands/put/properties/value/type"));
    assertEquals(
        "string", Utils.getObjectByPath(spec, false, "/commands/put/properties/values/items/type"));
    final var rsp = post(apiBag, "/generic", "{\"put\":{\"value\":\"abc\"}}");
    assertEquals("abc", rsp.getValues().get("value"));
  }

  public void testSpecAllowsAdditionalPropertiesOnlyWhereAccepted() {
    final ValidatingJsonMap spec = AnnotatedApi.getApis(new CountingApi()).get(0).getSpec();
    assertEquals(false, Utils.getObjectByPath(spec, false, "/commands/one/additionalProperties"));
    assertEquals(true, Utils.getObjectByPath(spec, false, "/commands/map1/additionalProperties"));
  }

  /** A Map payload is the parsed command data for one parameter, and read by Jackson for three. */
  public void testMapPayload() {
    final ApiBag apiBag = new ApiBag(false);
    apiBag.registerObject(new CountingApi());
    final SolrQueryResponse rsp =
        post(apiBag, "/count", "{\"map1\":{\"count\":5}, \"map3\":{\"count\":5}}");
    assertEquals(Long.class, rsp.getValues().get("map1"));
    assertEquals(Integer.class, rsp.getValues().get("map3"));
  }

  public void testPayloadClassCanDeclareOtherProperties() {
    final ApiBag apiBag = new ApiBag(false);
    apiBag.registerObject(new C());

    // PluginMeta names 'config' as a property that it reads from the raw data
    post(apiBag, "/plugin", "{\"name\":\"p\", \"class\":\"c\", \"config\":{\"a\":1}}");
    final SolrException e =
        expectThrows(
            SolrException.class,
            () ->
                post(apiBag, "/plugin", "{\"name\":\"p\", \"class\":\"c\", \"confg\":{\"a\":1}}"));
    assertEquals(400, e.code());
    assertEquals(
        "Unknown property 'confg' in the request body: known properties are"
            + " 'class', 'config', 'name', 'path-prefix', 'version'",
        e.getMessage());

    assertEquals(
        Map.of("a", 1, "b", "x"),
        post(apiBag, "/open", "{\"name\":\"p\", \"a\":1, \"b\":\"x\"}").getValues().get("other"));
    post(apiBag, "/lenient", "{\"name\":\"p\", \"a\":1}");
  }

  @EndPoint(method = POST, path = "/count", permission = PermissionNameProvider.Name.ALL)
  public static class CountingApi {
    int calls;

    @Command(name = "one")
    public void one(PayloadObj<FooVersion> payload) {
      calls++;
    }

    @Command(name = "two")
    public void two(SolrQueryRequest req, SolrQueryResponse rsp, FooVersion payload) {
      calls++;
    }

    @Command(name = "three")
    public void three(PayloadObj<Counted> payload) {
      calls++;
    }

    @Command(name = "scalar")
    public void scalar(SolrQueryRequest req, SolrQueryResponse rsp, Integer value) {
      rsp.add("scalar", value);
    }

    @Command(name = "map1")
    public void map1(PayloadObj<Map<String, Object>> payload) {
      payload.getResponse().add("map1", payload.get().get("count").getClass());
    }

    @Command(name = "map3")
    public void map3(
        SolrQueryRequest req, SolrQueryResponse rsp, PayloadObj<Map<String, Object>> payload) {
      rsp.add("map3", payload.get().get("count").getClass());
    }
  }

  /** A command whose payload binds a type variable declared on its superclass. */
  @EndPoint(method = POST, path = "/generic", permission = PermissionNameProvider.Name.ALL)
  public static class GenericApi {
    @Command(name = "put")
    public void put(PayloadObj<StringValue> payload) {
      payload.getResponse().add("value", payload.get().value);
    }
  }

  /** Base payload with a generic property. */
  public static class Value<T> {
    @JsonProperty public T value;
    @JsonProperty public List<T> values;
  }

  /** Concrete payload for the put command. */
  public static class StringValue extends Value<String> {}

  public static class Counted implements ReflectMapWriter {
    @JsonProperty public Integer count;
  }

  /** Collects the properties that it doesn't declare. */
  public static class Open implements ReflectMapWriter {
    @JsonProperty public String name;

    final Map<String, Object> other = new HashMap<>();

    @JsonAnySetter
    public void set(String name, Object value) {
      other.put(name, value);
    }
  }

  @JsonIgnoreProperties(ignoreUnknown = true)
  public static class Lenient implements ReflectMapWriter {
    @JsonProperty public String name;
  }

  private static SolrQueryResponse post(ApiBag apiBag, String path, String body) {
    return v2ApiInvoke(
        apiBag,
        path,
        "POST",
        new ModifiableSolrParams(),
        new ByteArrayInputStream(body.getBytes(UTF_8)));
  }

  public static class C {
    @EndPoint(path = "/path1", method = POST, permission = PermissionNameProvider.Name.ALL)
    public void m1(PayloadObj<FooVersion> add) {
      add.getResponse().add("payload", add.get());
    }

    @EndPoint(path = "/path3", method = POST, permission = PermissionNameProvider.Name.ALL)
    public void m3(SolrQueryRequest req, SolrQueryResponse rsp, FooVersion add) {
      rsp.add("payload", add);
    }

    @EndPoint(path = "/plugin", method = POST, permission = PermissionNameProvider.Name.ALL)
    public void plugin(PayloadObj<PluginMeta> add) {
      assertEquals("p", add.get().name);
    }

    @EndPoint(path = "/open", method = POST, permission = PermissionNameProvider.Name.ALL)
    public void open(PayloadObj<Open> add) {
      add.getResponse().add("other", add.get().other);
    }

    @EndPoint(path = "/lenient", method = POST, permission = PermissionNameProvider.Name.ALL)
    public void lenient(SolrQueryRequest req, SolrQueryResponse rsp, PayloadObj<Lenient> add) {
      assertEquals("p", add.get().name);
    }
  }

  @EndPoint(method = POST, path = "/foos", permission = PermissionNameProvider.Name.ALL)
  public static class ApiTest {
    @Command(name = "add")
    public void add(SolrQueryRequest req, SolrQueryResponse rsp, FooVersion fooVersion) {
      rsp.add("add", fooVersion);
    }

    @Command(name = "delete")
    public void del(SolrQueryRequest req, SolrQueryResponse rsp, List<String> names) {
      rsp.add("delete", names);
    }
  }

  public static class FooVersion implements ReflectMapWriter {
    @JsonProperty(value = "name", required = true)
    public String name;

    @JsonProperty(value = "version", required = true)
    public String version;

    @JsonProperty(value = "files", required = true)
    public List<String> files;
  }

  public void testAnnotatedApi() {
    ApiBag apiBag = new ApiBag(false);
    apiBag.registerObject(new DummyTest());
    SolrQueryResponse rsp =
        v2ApiInvoke(
            apiBag,
            "/node/filestore/package/mypkg/jar1.jar",
            "GET",
            new ModifiableSolrParams(),
            null);
    assertEquals("/package/mypkg/jar1.jar", rsp.getValues().get("path"));

    apiBag = new ApiBag(false);
    apiBag.registerObject(new DummyTest1());
    rsp =
        v2ApiInvoke(
            apiBag,
            "/node/filestore/package/mypkg/jar1.jar",
            "GET",
            new ModifiableSolrParams(),
            null);
    assertEquals("/package/mypkg/jar1.jar", rsp.getValues().get("path"));
  }

  @EndPoint(
      path = "/node/filestore/*",
      method = SolrRequest.METHOD.GET,
      permission = PermissionNameProvider.Name.ALL)
  public static class DummyTest {
    @Command
    public void read(SolrQueryRequest req, SolrQueryResponse rsp) {
      rsp.add("FSRead.called", "true");
      rsp.add("path", req.getPathTemplateValues().get("*"));
    }
  }

  public static class DummyTest1 {
    @EndPoint(
        path = "/node/filestore/*",
        method = SolrRequest.METHOD.GET,
        permission = PermissionNameProvider.Name.ALL)
    public void read(SolrQueryRequest req, SolrQueryResponse rsp) {
      rsp.add("FSRead.called", "true");
      rsp.add("path", req.getPathTemplateValues().get("*"));
    }
  }

  private static SolrQueryResponse v2ApiInvoke(
      ApiBag bag, String uri, String method, SolrParams params, InputStream payload) {
    SolrQueryResponse rsp = new SolrQueryResponse();
    HashMap<String, String> templateVals = new HashMap<>();
    Api[] currentApi = new Api[1];

    SolrQueryRequestBase req =
        new SolrQueryRequestBase(null, params) {

          @Override
          public Map<String, String> getPathTemplateValues() {
            return templateVals;
          }

          @Override
          protected Map<String, JsonSchemaValidator> getValidators() {
            return currentApi[0] == null ? Map.of() : currentApi[0].getCommandSchema();
          }

          @Override
          public Iterable<ContentStream> getContentStreams() {
            return List.of(
                new ContentStreamBase() {
                  @Override
                  public InputStream getStream() {
                    return payload;
                  }
                });
          }
        };
    Api api = bag.lookup(uri, method, templateVals);
    currentApi[0] = api;

    api.call(req, rsp);
    return rsp;
  }

  @SuppressWarnings("ReferenceEquality")
  private SolrQueryResponse invoke(
      PluginBag<SolrRequestHandler> reqHandlers,
      String path,
      String fullPath,
      CoreContainer mockCC) {
    HashMap<String, String> parts = new HashMap<>();
    // Identity check: is reqHandlers the container's own handler bag, or a substitute?
    boolean containerHandlerLookup = mockCC.getRequestHandlers() == reqHandlers;
    path = path == null ? fullPath : path;
    Api api = null;
    if (containerHandlerLookup) {
      api = V2HttpCall.getApiInfo(reqHandlers, path, "GET", fullPath, parts);
    } else {
      api = V2HttpCall.getApiInfo(mockCC.getRequestHandlers(), fullPath, "GET", fullPath, parts);
      if (api == null) api = new CompositeApi(null);
      if (api instanceof CompositeApi compositeApi) {
        api = V2HttpCall.getApiInfo(reqHandlers, path, "GET", fullPath, parts);
        compositeApi.add(api);
        api = compositeApi;
      }
    }

    SolrQueryResponse rsp = new SolrQueryResponse();
    SolrQueryRequestBase req =
        new SolrQueryRequestBase(null, SolrParams.of()) {
          @Override
          public List<CommandOperation> getCommands(boolean validateInput) {
            return List.of();
          }
        };

    api.call(req, rsp);
    return rsp;
  }

  public static void assertConditions(Map<?, ?> root, Map<String, Object> conditions) {
    for (Map.Entry<String, Object> e : conditions.entrySet()) {
      String path = e.getKey();
      List<String> parts = StrUtils.splitSmart(path, path.charAt(0) == '/' ? '/' : ' ', true);
      Object val = Utils.getObjectByPath(root, false, parts);
      if (e.getValue() instanceof ValidatingJsonMap.PredicateWithErrMsg) {
        @SuppressWarnings("unchecked")
        ValidatingJsonMap.PredicateWithErrMsg<Object> value =
            (ValidatingJsonMap.PredicateWithErrMsg<Object>) e.getValue();
        String err = value.test(val);
        if (err != null) {
          assertEquals(
              err + " for " + e.getKey() + " in :" + Utils.toJSONString(root), e.getValue(), val);
        }
      } else {
        assertEquals(
            "incorrect value for path " + e.getKey() + " in :" + Utils.toJSONString(root),
            e.getValue(),
            val);
      }
    }
  }

  @SuppressWarnings("unchecked")
  public static CoreContainer getCoreContainerMock(
      final Map<String, Object[]> in, Map<String, Object> out) {
    assumeWorkingMockito();

    CoreContainer mockCC = mock(CoreContainer.class);
    when(mockCC.create(any(String.class), any(Path.class), any(Map.class), anyBoolean()))
        .thenAnswer(
            invocationOnMock -> {
              in.put("create", invocationOnMock.getArguments());
              return null;
            });

    doAnswer(
            invocationOnMock -> {
              in.put("rename", invocationOnMock.getArguments());
              return null;
            })
        .when(mockCC)
        .rename(any(String.class), any(String.class));

    doAnswer(
            invocationOnMock -> {
              in.put("unload", invocationOnMock.getArguments());
              return null;
            })
        .when(mockCC)
        .unload(any(String.class), anyBoolean(), anyBoolean(), anyBoolean());

    when(mockCC.getCoreRootDirectory()).thenReturn(Path.of("coreroot"));
    when(mockCC.getContainerProperties()).thenReturn(new Properties());

    when(mockCC.getRequestHandlers()).thenAnswer(invocationOnMock -> out.get("getRequestHandlers"));
    return mockCC;
  }
}
