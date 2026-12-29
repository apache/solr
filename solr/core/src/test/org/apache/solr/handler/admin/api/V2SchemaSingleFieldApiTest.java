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
package org.apache.solr.handler.admin.api;

import static org.apache.solr.core.CoreContainer.ALLOW_PATHS_SYSPROP;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.apache.commons.io.file.PathUtils;
import org.apache.solr.SolrTestCase;
import org.apache.solr.client.api.model.IndexType;
import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.request.GenericV2SolrRequest;
import org.apache.solr.client.solrj.request.SchemaApi;
import org.apache.solr.client.solrj.request.schema.SchemaRequest;
import org.apache.solr.common.SolrException.ErrorCode;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.util.EnvUtils;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.util.ExternalPaths;
import org.apache.solr.util.SolrJettyTestRule;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;

/**
 * Tests how the v2 field and dynamic field reads use {@code includeDynamic} and {@code fl}, with
 * and without a name in the path.
 */
public class V2SchemaSingleFieldApiTest extends SolrTestCase {

  private static final String COLLECTION = "v2SchemaSingleField";
  private static final String NAME_WITH_SPACE = "my field";

  @ClassRule public static SolrJettyTestRule solrTestRule = new SolrJettyTestRule();

  @BeforeClass
  public static void setupSolr() throws Exception {
    // a copy, because adding a field writes to the configset
    final Path configSet = createTempDir("configset");
    PathUtils.copyDirectory(ExternalPaths.DEFAULT_CONFIGSET, configSet.resolve("conf"));
    EnvUtils.setProperty(ALLOW_PATHS_SYSPROP, configSet.toAbsolutePath().toString());
    solrTestRule.startSolr();
    solrTestRule.newCollection(COLLECTION).withConfigSet(configSet).create();
    new SchemaRequest.AddField(Map.of("name", NAME_WITH_SPACE, "type", "string"))
        .process(solrTestRule.getSolrClient(COLLECTION));
  }

  /** Sends a v2 GET for the given path under {@code /schema}, which must already be encoded. */
  private static NamedList<Object> get(String path, String... params) throws Exception {
    return new GenericV2SolrRequest(
            SolrRequest.METHOD.GET,
            "/cores/" + COLLECTION + "/schema" + path,
            ModifiableSolrParams.of(params))
        .process(solrTestRule.getAdminClient())
        .getResponse();
  }

  private static RemoteSolrException assertNotFound(String path, String... params) {
    final var e = expectThrows(RemoteSolrException.class, () -> get(path, params));
    assertEquals(ErrorCode.NOT_FOUND.code, e.code());
    return e;
  }

  private static List<?> names(Object items) {
    return ((List<?>) items).stream().map(item -> ((Map<?, ?>) item).get("name")).toList();
  }

  @Test
  public void testIncludeDynamicMatchesDynamicField() throws Exception {
    final var field = (Map<?, ?>) get("/fields/x_s", "includeDynamic", "true").get("field");
    assertEquals("x_s", field.get("name"));
    assertEquals("*_s", field.get("dynamicBase"));

    final var request = new SchemaApi.GetFieldInfo(IndexType.CORE, COLLECTION, "x_s");
    request.setIncludeDynamic(true);
    final var typedField = (Map<?, ?>) request.process(solrTestRule.getAdminClient()).fieldInfo;
    assertEquals("*_s", typedField.get("dynamicBase"));
  }

  @Test
  public void testDynamicMatchNeedsIncludeDynamic() {
    assertNotFound("/fields/x_s");
    assertNotFound("/fields/x_s", "includeDynamic", "false");
  }

  @Test
  public void testExplicitField() throws Exception {
    for (String[] params : new String[][] {{}, {"includeDynamic", "true"}}) {
      final var response = get("/fields/id", params);
      final var field = (Map<?, ?>) response.get("field");
      assertEquals("id", field.get("name"));
      assertNull(field.get("dynamicBase"));
      assertNull(response._get(List.of("responseHeader", "warnings"), null));
    }
  }

  @Test
  public void testNameInPathOverridesFl() throws Exception {
    final var field = (Map<?, ?>) get("/fields/id", "fl", "_version_").get("field");
    assertEquals("id", field.get("name"));
    final var dynamicField =
        (Map<?, ?>) get("/dynamicfields/*_s", "fl", "_version_").get("dynamicField");
    assertEquals("*_s", dynamicField.get("name"));
  }

  @Test
  public void testFlSelectsFieldsWithoutNameInPath() throws Exception {
    assertEquals(List.of("id"), names(get("/fields", "fl", "id,x_s").get("fields")));
    assertEquals(
        List.of("id", "x_s"),
        names(get("/fields", "fl", "id,x_s", "includeDynamic", "true").get("fields")));
    assertEquals(List.of("*_s"), names(get("/dynamicfields", "fl", "*_s").get("dynamicFields")));
  }

  @Test
  public void testNameWithSpace() throws Exception {
    final var response = get("/fields/my%20field");
    assertEquals(NAME_WITH_SPACE, ((Map<?, ?>) response.get("field")).get("name"));
    final var warnings = (List<?>) response._get(List.of("responseHeader", "warnings"), null);
    assertEquals(1, warnings.size());
    assertTrue(warnings.toString(), warnings.get(0).toString().contains("comma or whitespace"));

    final var e = assertNotFound("/fields/other%20x_s", "includeDynamic", "true");
    assertTrue(e.getMessage(), e.getMessage().contains("comma or whitespace"));
  }

  @Test
  public void testIncludeDynamicMustBeTrueOrFalse() throws Exception {
    assertEquals(
        "x_s", ((Map<?, ?>) get("/fields/x_s", "includeDynamic", "TRUE").get("field")).get("name"));
    for (String value : List.of("on", "yes", "bogus", "")) {
      for (String name : List.of("x_s", "id")) {
        final var e =
            expectThrows(
                RemoteSolrException.class, () -> get("/fields/" + name, "includeDynamic", value));
        assertEquals(value, ErrorCode.BAD_REQUEST.code, e.code());
      }
    }
  }

  @Test
  public void testDynamicFieldWithCommaInName() throws Exception {
    new SchemaRequest.AddDynamicField(Map.of("name", "*_a,b", "type", "string"))
        .process(solrTestRule.getSolrClient(COLLECTION));

    final var response = get("/dynamicfields/*_a,b");
    assertEquals("*_a,b", ((Map<?, ?>) response.get("dynamicField")).get("name"));
    final var warnings = (List<?>) response._get(List.of("responseHeader", "warnings"), null);
    assertEquals(1, warnings.size());

    // a dynamic field is not a field, and includeDynamic can't match a name with a comma
    for (String name : List.of("*_a,b", "x_a,b")) {
      final var e = assertNotFound("/fields/" + name, "includeDynamic", "true");
      assertTrue(e.getMessage(), e.getMessage().contains("comma or whitespace"));
    }
    final var missing = assertNotFound("/dynamicfields/*_missing,b");
    assertTrue(missing.getMessage(), missing.getMessage().contains("comma or whitespace"));
  }
}
