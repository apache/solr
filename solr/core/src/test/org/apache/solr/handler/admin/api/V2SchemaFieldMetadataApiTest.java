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

import java.util.List;
import java.util.Map;
import org.apache.solr.SolrTestCase;
import org.apache.solr.client.api.model.IndexType;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.request.SchemaApi;
import org.apache.solr.common.util.EnvUtils;
import org.apache.solr.util.ExternalPaths;
import org.apache.solr.util.SolrJettyTestRule;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;

/**
 * Tests the metadata parameters of the v2 field, dynamic field and field type reads, through the
 * SolrJ request classes generated from their OpenAPI spec.
 */
public class V2SchemaFieldMetadataApiTest extends SolrTestCase {

  private static final String COLLECTION = "v2SchemaFieldMetadata";

  @ClassRule public static SolrJettyTestRule solrTestRule = new SolrJettyTestRule();

  @BeforeClass
  public static void setupSolr() throws Exception {
    EnvUtils.setProperty(
        ALLOW_PATHS_SYSPROP, ExternalPaths.SERVER_HOME.toAbsolutePath().toString());
    solrTestRule.startSolr();
    solrTestRule.newCollection(COLLECTION).withConfigSet(ExternalPaths.DEFAULT_CONFIGSET).create();
  }

  private static SolrClient client() {
    return solrTestRule.getSolrClient();
  }

  private static Map<?, ?> meta(Object item) {
    return (Map<?, ?>) ((Map<?, ?>) item).get("meta");
  }

  private static Object named(List<Object> items, String name) {
    return items.stream()
        .filter(item -> name.equals(((Map<?, ?>) item).get("name")))
        .findFirst()
        .orElseThrow();
  }

  @Test
  public void testFieldReads() throws Exception {
    var request = new SchemaApi.GetFieldInfo(IndexType.CORE, COLLECTION, "id");
    assertNull("no metadata by default", meta(request.process(client()).fieldInfo));

    request.setIncludeMetadata(true);
    Map<?, ?> meta = meta(request.process(client()).fieldInfo);
    assertNotNull(meta.get("dc:description"));
    assertNull("solr: keys need showSolrMetadata", meta.get("solr:role"));

    request.setShowSolrMetadata(true);
    assertNotNull(meta(request.process(client()).fieldInfo).get("solr:role"));

    var list = new SchemaApi.ListSchemaFields(IndexType.CORE, COLLECTION);
    assertNull(meta(named(list.process(client()).fields, "id")));
    list.setIncludeMetadata(true);
    assertNotNull(meta(named(list.process(client()).fields, "id")).get("dc:description"));
  }

  @Test
  public void testDynamicFieldReads() throws Exception {
    var request = new SchemaApi.GetDynamicFieldInfo(IndexType.CORE, COLLECTION, "*_s");
    assertNull(meta(request.process(client()).dynamicFieldInfo));
    request.setIncludeMetadata(true);
    assertNotNull(meta(request.process(client()).dynamicFieldInfo).get("dc:description"));

    var list = new SchemaApi.ListDynamicFields(IndexType.CORE, COLLECTION);
    assertNull(meta(named(list.process(client()).dynamicFields, "*_s")));
    list.setIncludeMetadata(true);
    assertNotNull(meta(named(list.process(client()).dynamicFields, "*_s")).get("dc:description"));
  }

  @Test
  public void testFieldTypeReads() throws Exception {
    var request = new SchemaApi.GetFieldTypeInfo(IndexType.CORE, COLLECTION, "string");
    assertNull(meta(request.process(client()).fieldTypeInfo));
    request.setIncludeMetadata(true);
    assertNotNull(meta(request.process(client()).fieldTypeInfo).get("dc:description"));

    var list = new SchemaApi.ListSchemaFieldTypes(IndexType.CORE, COLLECTION);
    assertNull(meta(named(list.process(client()).fieldTypes, "string")));
    list.setIncludeMetadata(true);
    assertNotNull(meta(named(list.process(client()).fieldTypes, "string")).get("dc:description"));
  }
}
