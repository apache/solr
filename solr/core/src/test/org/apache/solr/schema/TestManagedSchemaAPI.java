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

package org.apache.solr.schema;

import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.function.Predicate;
import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.SolrServerException;
import org.apache.solr.client.solrj.impl.CloudSolrClient;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.SolrQuery;
import org.apache.solr.client.solrj.request.UpdateRequest;
import org.apache.solr.client.solrj.request.V2Request;
import org.apache.solr.client.solrj.request.schema.SchemaRequest;
import org.apache.solr.client.solrj.response.CollectionAdminResponse;
import org.apache.solr.client.solrj.response.V2Response;
import org.apache.solr.client.solrj.response.schema.SchemaResponse;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.cloud.Replica;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.core.SolrCore;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class TestManagedSchemaAPI extends SolrCloudTestCase {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  @BeforeClass
  public static void createCluster() throws Exception {
    System.setProperty("managed.schema.mutable", "true");
    configureCluster(2)
        .addConfig(
            "conf1", TEST_PATH().resolve("configsets").resolve("cloud-managed").resolve("conf"))
        .configure();
  }

  @Test
  public void test() throws Exception {
    String collection = "testschemaapi";
    CollectionAdminRequest.createCollection(collection, "conf1", 1, 2)
        .process(cluster.getSolrClient());
    testModifyField(collection);
    testReloadAndAddSimple(collection);
    testAddFieldAndDocument(collection);
  }

  @Test
  public void testAddFieldDoesNotReloadCore() throws Exception {
    String collection = "addfield_noreload";
    CloudSolrClient client = cluster.getSolrClient();
    CollectionAdminRequest.createCollection(collection, "conf1", 1, 2).process(client);
    cluster.waitForActiveCollection(collection, 1, 2);
    Map<String, UUID> coreIdsBefore = snapshotCoreIds(collection);

    addStringField("live_field", collection, client);
    // a reload creates a new SolrCore with a new uniqueId
    assertEquals(coreIdsBefore, snapshotCoreIds(collection));
    assertEveryReplicaLatestSchema(collection, s -> s.getFieldOrNull("live_field") != null);

    client.add(collection, sdoc("id", "live-1", "live_field", "v"));
    client.commit(collection);
    assertEquals(
        1, client.query(collection, new SolrQuery("live_field:v")).getResults().getNumFound());
  }

  @Test
  public void testAddDynamicFieldAndCopyFieldDoNotReloadCore() throws Exception {
    String collection = "adddynamic_copy_noreload";
    CloudSolrClient client = cluster.getSolrClient();
    CollectionAdminRequest.createCollection(collection, "conf1", 1, 2).process(client);
    cluster.waitForActiveCollection(collection, 1, 2);
    Map<String, UUID> coreIdsBefore = snapshotCoreIds(collection);

    assertSchemaUpdateSucceeded(
        new SchemaRequest.AddDynamicField(Map.of("name", "*_live", "type", "string"))
            .process(client, collection));
    assertEquals(coreIdsBefore, snapshotCoreIds(collection));
    assertEveryReplicaLatestSchema(collection, s -> s.getFieldOrNull("color_live") != null);

    addStringField("copy_src", collection, client);
    addStringField("copy_dst", collection, client);
    assertSchemaUpdateSucceeded(
        new SchemaRequest.AddCopyField("copy_src", List.of("copy_dst"))
            .process(client, collection));
    assertEquals(coreIdsBefore, snapshotCoreIds(collection));
    assertEveryReplicaLatestSchema(
        collection,
        s ->
            s.getCopyFieldsList("copy_src").stream()
                .anyMatch(cf -> cf.getDestination().getName().equals("copy_dst")));

    client.add(collection, sdoc("id", "live-2", "color_live", "red", "copy_src", "blue"));
    client.commit(collection);
    assertEquals(
        1, client.query(collection, new SolrQuery("color_live:red")).getResults().getNumFound());
    assertEquals(
        1, client.query(collection, new SolrQuery("copy_dst:blue")).getResults().getNumFound());
  }

  @Test
  public void testDeleteFieldStillReloadsCore() throws Exception {
    String collection = "deletefield_reload";
    CloudSolrClient client = cluster.getSolrClient();
    CollectionAdminRequest.createCollection(collection, "conf1", 1, 2).process(client);
    cluster.waitForActiveCollection(collection, 1, 2);
    addStringField("doomed_field", collection, client);
    Map<String, UUID> coreIdsBefore = snapshotCoreIds(collection);

    assertSchemaUpdateSucceeded(
        new SchemaRequest.DeleteField("doomed_field").process(client, collection));

    // The core handling the request reloads before responding. Whether other replicas also reload
    // depends on whether their schema watch fires before the conf dir listener.
    Map<String, UUID> coreIdsAfter = snapshotCoreIds(collection);
    assertTrue(
        coreIdsBefore.keySet().stream()
            .anyMatch(name -> !coreIdsBefore.get(name).equals(coreIdsAfter.get(name))));
    assertEveryReplicaLatestSchema(collection, s -> s.getFieldOrNull("doomed_field") == null);
  }

  @Test
  public void testV2AddFieldDoesNotReloadCore() throws Exception {
    String collection = "v2_addfield_noreload";
    CloudSolrClient client = cluster.getSolrClient();
    CollectionAdminRequest.createCollection(collection, "conf1", 1, 2).process(client);
    cluster.waitForActiveCollection(collection, 1, 2);
    Map<String, UUID> coreIdsBefore = snapshotCoreIds(collection);

    v2AddField(collection, "v2_live", Map.of("type", "string"));
    assertEquals(coreIdsBefore, snapshotCoreIds(collection));
    assertEveryReplicaLatestSchema(collection, s -> s.getFieldOrNull("v2_live") != null);

    client.add(collection, sdoc("id", "v2-1", "v2_live", "v"));
    client.commit(collection);
    assertEquals(
        1, client.query(collection, new SolrQuery("v2_live:v")).getResults().getNumFound());
  }

  @Test
  public void testV2UpsertExistingFieldStillReloadsCore() throws Exception {
    String collection = "v2_upsert_reload";
    CloudSolrClient client = cluster.getSolrClient();
    CollectionAdminRequest.createCollection(collection, "conf1", 1, 2).process(client);
    cluster.waitForActiveCollection(collection, 1, 2);
    addStringField("existing_field", collection, client);
    Map<String, UUID> coreIdsBefore = snapshotCoreIds(collection);

    v2AddField(collection, "existing_field", Map.of("type", "string", "stored", true));

    // The core handling the request reloads before responding. Whether other replicas also reload
    // depends on whether their schema watch fires before the conf dir listener.
    Map<String, UUID> coreIdsAfter = snapshotCoreIds(collection);
    assertTrue(
        coreIdsBefore.keySet().stream()
            .anyMatch(name -> !coreIdsBefore.get(name).equals(coreIdsAfter.get(name))));
    assertEveryReplicaLatestSchema(collection, s -> s.getFieldOrNull("existing_field").stored());
  }

  @Test
  public void testV2MetadataOnlyChangeIsReportedAndReachesEveryReplica() throws Exception {
    String collection = "v2_meta_only";
    CloudSolrClient client = cluster.getSolrClient();
    CollectionAdminRequest.createCollection(collection, "conf1", 1, 2).process(client);
    cluster.waitForActiveCollection(collection, 1, 2);

    V2Response rsp =
        v2AddField(
            collection,
            "meta_field",
            Map.of("type", "string", "stored", true, "meta", Map.of("dc:description", "first")));
    assertNull(
        "an addition changes more than metadata", rsp.getResponseHeader().get("reindexRequired"));
    assertEveryReplicaLatestSchema(collection, s -> "first".equals(description(s, "meta_field")));

    rsp =
        v2AddField(
            collection,
            "meta_field",
            Map.of("type", "string", "stored", true, "meta", Map.of("dc:description", "second")));
    assertEquals(Boolean.FALSE, rsp.getResponseHeader().get("reindexRequired"));
    assertEveryReplicaLatestSchema(collection, s -> "second".equals(description(s, "meta_field")));

    // no meta: the existing metadata is kept
    rsp = v2AddField(collection, "meta_field", Map.of("type", "string", "stored", true));
    assertEquals(Boolean.FALSE, rsp.getResponseHeader().get("reindexRequired"));
    assertEveryReplicaLatestSchema(collection, s -> "second".equals(description(s, "meta_field")));

    // a change to the definition is not metadata-only
    rsp =
        v2AddField(
            collection,
            "meta_field",
            Map.of("type", "string", "stored", false, "meta", Map.of("dc:description", "third")));
    assertNull(rsp.getResponseHeader().get("reindexRequired"));
    assertEveryReplicaLatestSchema(collection, s -> "third".equals(description(s, "meta_field")));
  }

  @Test
  public void testV2PutReplacesDynamicFieldAndFieldType() throws Exception {
    String collection = "v2_put_replace";
    CloudSolrClient client = cluster.getSolrClient();
    CollectionAdminRequest.createCollection(collection, "conf1", 1, 2).process(client);
    cluster.waitForActiveCollection(collection, 1, 2);

    // the name comes from the path, and a second PUT replaces what the first added
    String dynamicPath = "/schema/dynamicfields/*_put";
    V2Response rsp =
        v2Put(
            collection,
            dynamicPath,
            Map.of("type", "string", "meta", Map.of("dc:description", "first")));
    assertNull(rsp.getResponseHeader().get("reindexRequired"));
    rsp =
        v2Put(
            collection,
            dynamicPath,
            Map.of("type", "string", "meta", Map.of("dc:description", "second")));
    assertEquals(Boolean.FALSE, rsp.getResponseHeader().get("reindexRequired"));
    rsp = v2Put(collection, dynamicPath, Map.of("type", "string"));
    assertEquals(Boolean.FALSE, rsp.getResponseHeader().get("reindexRequired"));
    assertEveryReplicaLatestSchema(collection, s -> "second".equals(metaOf(s)));

    String typePath = "/schema/fieldtypes/put_type";
    v2Put(
        collection,
        typePath,
        Map.of("class", "solr.StrField", "meta", Map.of("dc:description", "first")));
    rsp =
        v2Put(
            collection,
            typePath,
            Map.of("class", "solr.StrField", "meta", Map.of("dc:description", "second")));
    assertEquals(Boolean.FALSE, rsp.getResponseHeader().get("reindexRequired"));
    rsp = v2Put(collection, typePath, Map.of("class", "solr.StrField"));
    assertEquals(Boolean.FALSE, rsp.getResponseHeader().get("reindexRequired"));
    assertEveryReplicaLatestSchema(
        collection,
        s -> "second".equals(s.getFieldTypeByName("put_type").getMetadata().get("dc:description")));
  }

  private static Object metaOf(IndexSchema schema) {
    for (IndexSchema.DynamicField df : schema.getDynamicFields()) {
      if (df.getRegex().equals("*_put")) {
        return df.getPrototype().getMetadata().get("dc:description");
      }
    }
    return null;
  }

  @Test
  public void testV2BulkMetadataOnlyChangeIsReported() throws Exception {
    String collection = "v2_bulk_meta_only";
    CloudSolrClient client = cluster.getSolrClient();
    CollectionAdminRequest.createCollection(collection, "conf1", 1, 2).process(client);
    cluster.waitForActiveCollection(collection, 1, 2);
    v2AddField(
        collection,
        "bulk_field",
        Map.of("type", "string", "meta", Map.of("dc:description", "before")));

    V2Response rsp =
        v2Bulk(
            collection,
            List.of(
                Map.of(
                    "operationType",
                    "replace-field",
                    "name",
                    "bulk_field",
                    "type",
                    "string",
                    "meta",
                    Map.of("dc:description", "after"))));
    assertEquals(Boolean.FALSE, rsp.getResponseHeader().get("reindexRequired"));
    assertEveryReplicaLatestSchema(collection, s -> "after".equals(description(s, "bulk_field")));
  }

  @Test
  public void testV2BulkSetSchemaMetaReachesEveryReplica() throws Exception {
    String collection = "v2_bulk_schema_meta";
    CloudSolrClient client = cluster.getSolrClient();
    CollectionAdminRequest.createCollection(collection, "conf1", 1, 2).process(client);
    cluster.waitForActiveCollection(collection, 1, 2);

    V2Response rsp =
        v2Bulk(
            collection,
            List.of(
                Map.of(
                    "operationType",
                    "set-schema-meta",
                    "meta",
                    Map.of("dc:description", "the schema"))));
    assertEquals(Boolean.FALSE, rsp.getResponseHeader().get("reindexRequired"));
    assertEveryReplicaLatestSchema(
        collection, s -> "the schema".equals(s.getMetadata().get("dc:description")));
  }

  @Test
  public void testV2InvalidMetadataIsABadRequestNamingTheElementAndTheKey() throws Exception {
    String collection = "v2_invalid_meta";
    CloudSolrClient client = cluster.getSolrClient();
    CollectionAdminRequest.createCollection(collection, "conf1", 1, 2).process(client);
    cluster.waitForActiveCollection(collection, 1, 2);
    v2AddField(collection, "err_field", Map.of("type", "string"));

    // single-field endpoint: an addition and a replace
    for (String field : List.of("err_new", "err_field")) {
      RemoteSolrException e =
          expectThrows(
              RemoteSolrException.class,
              () ->
                  v2AddField(
                      collection, field, Map.of("type", "string", "meta", Map.of("bogus", "v"))));
      assertEquals(400, e.code());
      assertTrue(e.getMessage(), e.getMessage().contains("bogus"));
      assertTrue(e.getMessage(), e.getMessage().contains(field));
    }

    // bulk: every command kind
    List<Map<String, Object>> bad =
        List.of(
            Map.of("operationType", "add-field", "name", "bulk_new", "type", "string"),
            Map.of("operationType", "replace-field", "name", "err_field", "type", "string"),
            Map.of("operationType", "add-dynamic-field", "name", "*_bulknew", "type", "string"),
            Map.of("operationType", "add-field-type", "name", "bulkType", "class", "solr.StrField"),
            Map.of(
                "operationType", "replace-field-type", "name", "string", "class", "solr.StrField"),
            Map.of("operationType", "set-schema-meta"));
    for (Map<String, Object> command : bad) {
      Map<String, Object> withMeta = new HashMap<>(command);
      withMeta.put("meta", Map.of("solr:role", "v"));
      RemoteSolrException e =
          expectThrows(RemoteSolrException.class, () -> v2Bulk(collection, List.of(withMeta)));
      assertEquals(command.toString(), 400, e.code());
      assertTrue(e.getMessage(), e.getMessage().contains("solr:role"));
      Object name = command.get("name");
      assertTrue(
          e.getMessage(), e.getMessage().contains(name == null ? "schema" : name.toString()));
    }
  }

  @Test
  public void testValueXmlCannotStoreIsABadRequestAndLeavesTheSchemaAlone() throws Exception {
    String collection = "invalid_xml_characters";
    CloudSolrClient client = cluster.getSolrClient();
    CollectionAdminRequest.createCollection(collection, "conf1", 1, 2).process(client);
    cluster.waitForActiveCollection(collection, 1, 2);
    v2AddField(collection, "xml_field", Map.of("type", "string"));
    String schemaZnode = "/configs/conf1/managed-schema.xml";
    byte[] stored = cluster.getZkClient().getData(schemaZnode, null, null);

    String invalid = "a\uFFFFb";
    String codePoint = String.format(Locale.ROOT, "U+%04X", (int) invalid.charAt(1));
    Map<String, Object> meta = Map.of("dc:description", invalid);
    // additions go through one way of saving the schema, replacements through another
    List<Map<String, Object>> bad =
        List.of(
            Map.of(
                "operationType",
                "add-field",
                "name",
                "xml_new",
                "type",
                "string",
                "default",
                invalid),
            Map.of(
                "operationType",
                "replace-field",
                "name",
                "xml_field",
                "type",
                "string",
                "default",
                invalid),
            Map.of("operationType", "add-field", "name", "xml_new", "type", "string", "meta", meta),
            Map.of("operationType", "set-schema-meta", "meta", meta));
    for (Map<String, Object> command : bad) {
      RemoteSolrException e =
          expectThrows(RemoteSolrException.class, () -> v2Bulk(collection, List.of(command)));
      assertEquals(command.toString(), 400, e.code());
      assertTrue(e.getMessage(), e.getMessage().contains(codePoint));
      assertTrue(e.getMessage(), e.getMessage().contains("cannot be stored in the schema"));
      assertArrayEquals(
          command.toString(), stored, cluster.getZkClient().getData(schemaZnode, null, null));
    }
    assertEveryReplicaLatestSchema(
        collection,
        s ->
            s.getFieldOrNull("xml_new") == null
                && s.getField("xml_field").getDefaultValue() == null);
  }

  @Test
  public void testWhitespaceInValuesSurvivesReload() throws Exception {
    String collection = "whitespace_values";
    CloudSolrClient client = cluster.getSolrClient();
    CollectionAdminRequest.createCollection(collection, "conf1", 1, 2).process(client);
    cluster.waitForActiveCollection(collection, 1, 2);

    String value = "line1\nline2\r\nline3\ttab\rcr";
    Map<String, Object> meta = Map.of("dc:description", value);
    v2Bulk(
        collection,
        List.of(
            Map.of(
                "operationType",
                "add-field",
                "name",
                "ws_field",
                "type",
                "string",
                "default",
                value,
                "meta",
                meta),
            Map.of("operationType", "set-schema-meta", "meta", meta)));
    CollectionAdminRequest.reloadCollection(collection).process(client);
    assertEveryReplicaLatestSchema(
        collection,
        s ->
            value.equals(s.getField("ws_field").getDefaultValue())
                && value.equals(description(s, "ws_field"))
                && value.equals(s.getMetadata().get("dc:description")));
  }

  @Test
  public void testV2MissingOperationTypeIsABadRequest() throws Exception {
    String collection = "v2_missing_operation";
    CloudSolrClient client = cluster.getSolrClient();
    CollectionAdminRequest.createCollection(collection, "conf1", 1, 2).process(client);
    cluster.waitForActiveCollection(collection, 1, 2);

    RemoteSolrException e =
        expectThrows(
            RemoteSolrException.class,
            () -> v2Bulk(collection, List.of(Map.of("name", "x", "type", "string"))));
    assertEquals(400, e.code());
    assertTrue(e.getMessage(), e.getMessage().contains("operationType"));
  }

  @Test
  public void testV2BulkRejectsUnknownProperties() throws Exception {
    String collection = "v2_unknown_props";
    CloudSolrClient client = cluster.getSolrClient();
    CollectionAdminRequest.createCollection(collection, "conf1", 1, 2).process(client);
    cluster.waitForActiveCollection(collection, 1, 2);
    addStringField("kept_field", collection, client);

    List<Map<String, Object>> commands =
        List.of(
            Map.of(
                "operationType",
                "set-schema-meta",
                "meta",
                Map.of("dc:description", "rejected"),
                "bogus",
                1),
            Map.of("operationType", "delete-field", "name", "kept_field", "bogus", 1),
            Map.of(
                "operationType",
                "add-copy-field",
                "source",
                "kept_field",
                "dest",
                "_root_",
                "bogus",
                1));
    for (Map<String, Object> command : commands) {
      RemoteSolrException e =
          expectThrows(RemoteSolrException.class, () -> v2Bulk(collection, List.of(command)));
      assertEquals(400, e.code());
      assertTrue(
          e.getMessage(),
          e.getMessage()
              .contains("Unknown property 'bogus' in '" + command.get("operationType") + "'"));
    }
    assertEveryReplicaLatestSchema(
        collection,
        s ->
            s.getFieldOrNull("kept_field") != null
                && s.getCopyFieldsList("kept_field").isEmpty()
                && !"rejected".equals(metaOf(s)));
  }

  private V2Response v2Bulk(String collection, List<Map<String, Object>> commands)
      throws IOException, SolrServerException {
    return new V2Request.Builder("/collections/" + collection + "/schema/bulk")
        .POST()
        .withPayload(commands)
        .build()
        .process(cluster.getSolrClient());
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testV2ReadsIncludeMetadataOnRequest() throws Exception {
    String collection = "v2_read_meta";
    CloudSolrClient client = cluster.getSolrClient();
    CollectionAdminRequest.createCollection(collection, "conf1", 1, 2).process(client);
    cluster.waitForActiveCollection(collection, 1, 2);

    Map<String, Object> meta = Map.of("dc:description", "described");
    v2Bulk(
        collection,
        List.of(
            Map.of(
                "operationType",
                "add-field-type",
                "name",
                "readType",
                "class",
                "solr.StrField",
                "meta",
                meta),
            Map.of(
                "operationType",
                "add-field",
                "name",
                "read_field",
                "type",
                "readType",
                "meta",
                meta),
            Map.of(
                "operationType",
                "add-dynamic-field",
                "name",
                "*_readdyn",
                "type",
                "readType",
                "meta",
                meta),
            Map.of("operationType", "set-schema-meta", "meta", meta)));

    // (path, key holding the elements, element name)
    String[][] reads = {
      {"fields", "fields", "read_field"},
      {"dynamicfields", "dynamicFields", "*_readdyn"},
      {"fieldtypes", "fieldTypes", "readType"},
    };
    for (String include : new String[] {null, "false", "true"}) {
      boolean expected = "true".equals(include);
      ModifiableSolrParams params = new ModifiableSolrParams();
      if (include != null) {
        params.set("includeMetadata", include);
      }
      for (String[] read : reads) {
        NamedList<Object> list = v2Read(collection, "/schema/" + read[0], params);
        assertEquals(
            read[0] + " includeMetadata=" + include,
            expected,
            hasMeta((List<Object>) list.get(read[1]), read[2]));
      }
      NamedList<Object> whole = v2Read(collection, "/schema", params);
      NamedList<Object> schema = (NamedList<Object>) whole.get("schema");
      assertEquals("schema includeMetadata=" + include, expected, schema.get("meta") != null);
      assertEquals(expected, hasMeta((List<Object>) schema.get("fields"), "read_field"));
      assertEquals(expected, hasMeta((List<Object>) schema.get("dynamicFields"), "*_readdyn"));
      assertEquals(expected, hasMeta((List<Object>) schema.get("fieldTypes"), "readType"));
    }
  }

  private static boolean hasMeta(List<Object> elements, String name) {
    for (Object element : elements) {
      @SuppressWarnings("unchecked")
      NamedList<Object> nl = (NamedList<Object>) element;
      if (name.equals(nl.get("name"))) {
        return nl.get("meta") != null;
      }
    }
    fail("'" + name + "' is not in " + elements);
    return false;
  }

  private NamedList<Object> v2Read(String collection, String path, SolrParams params)
      throws IOException, SolrServerException {
    return new V2Request.Builder("/collections/" + collection + path)
        .withMethod(SolrRequest.METHOD.GET)
        .withParams(params)
        .build()
        .process(cluster.getSolrClient())
        .getResponse();
  }

  private static Object description(IndexSchema schema, String fieldName) {
    return schema.getField(fieldName).getMetadata().get("dc:description");
  }

  private V2Response v2AddField(String collection, String fieldName, Map<String, Object> body)
      throws IOException, SolrServerException {
    return v2Put(collection, "/schema/fields/" + fieldName, body);
  }

  private V2Response v2Put(String collection, String path, Map<String, Object> body)
      throws IOException, SolrServerException {
    V2Response rsp =
        new V2Request.Builder("/collections/" + collection + path)
            .PUT()
            .withPayload(body)
            .build()
            .process(cluster.getSolrClient());
    assertEquals(0, rsp.getStatus());
    return rsp;
  }

  private void assertEveryReplicaLatestSchema(String collection, Predicate<IndexSchema> expectation)
      throws IOException {
    for (Replica replica : getCollectionState(collection).replicaStream().toList()) {
      try (SolrCore core =
          cluster.getReplicaJetty(replica).getCoreContainer().getCore(replica.getCoreName())) {
        assertNotNull(core);
        assertTrue(replica.getName(), expectation.test(core.getLatestSchema()));
      }
    }
  }

  private static void assertSchemaUpdateSucceeded(SchemaResponse.UpdateResponse rsp) {
    assertEquals(0, rsp.getStatus());
    assertNull(rsp.getResponse().get("errors"));
  }

  private Map<String, UUID> snapshotCoreIds(String collection) {
    Map<String, UUID> ids = new HashMap<>();
    for (Replica replica : getCollectionState(collection).replicaStream().toList()) {
      try (SolrCore core =
          cluster.getReplicaJetty(replica).getCoreContainer().getCore(replica.getCoreName())) {
        assertNotNull(core);
        ids.put(replica.getName(), core.uniqueId);
      }
    }
    return ids;
  }

  private void testReloadAndAddSimple(String collection) throws IOException, SolrServerException {
    CloudSolrClient cloudClient = cluster.getSolrClient();

    String fieldName = "myNewField";
    addStringField(fieldName, collection, cloudClient);

    CollectionAdminRequest.Reload reloadRequest =
        CollectionAdminRequest.reloadCollection(collection);
    CollectionAdminResponse response = reloadRequest.process(cloudClient);
    assertEquals(0, response.getStatus());
    assertTrue(response.isSuccess());

    SolrInputDocument doc = new SolrInputDocument();
    doc.addField("id", "1");
    doc.addField(fieldName, "val");
    UpdateRequest ureq = new UpdateRequest().add(doc);
    cloudClient.request(ureq, collection);
  }

  private void testAddFieldAndDocument(String collection) throws IOException, SolrServerException {
    CloudSolrClient cloudClient = cluster.getSolrClient();

    String fieldName = "myNewField1";
    addStringField(fieldName, collection, cloudClient);

    SolrInputDocument doc = new SolrInputDocument();
    doc.addField("id", "2");
    doc.addField(fieldName, "val1");
    UpdateRequest ureq = new UpdateRequest().add(doc);
    cloudClient.request(ureq, collection);
  }

  private void addStringField(String fieldName, String collection, CloudSolrClient cloudClient)
      throws IOException, SolrServerException {
    Map<String, Object> fieldAttributes = new LinkedHashMap<>();
    fieldAttributes.put("name", fieldName);
    fieldAttributes.put("type", "string");
    SchemaRequest.AddField addFieldUpdateSchemaRequest =
        new SchemaRequest.AddField(fieldAttributes);
    SchemaResponse.UpdateResponse addFieldResponse =
        addFieldUpdateSchemaRequest.process(cloudClient, collection);
    assertEquals(0, addFieldResponse.getStatus());
    assertNull(addFieldResponse.getResponse().get("errors"));

    log.info("added new field={}", fieldName);
  }

  private void testModifyField(String collection) throws Exception {
    CloudSolrClient cloudClient = cluster.getSolrClient();
    // assumption: in this schema, the id field is docValues=false, uninvertible=true

    SolrInputDocument doc = new SolrInputDocument("id", "3");
    cloudClient.add(collection, doc);
    cloudClient.commit(collection);
    cloudClient.query(collection, params("q", "*:*", "sort", "id asc")); // does not throw

    String fieldName = "id";
    SchemaRequest.Field getFieldRequest = new SchemaRequest.Field(fieldName);
    SchemaResponse.FieldResponse getFieldResponse =
        getFieldRequest.process(cloudClient, collection);
    Map<String, Object> field = getFieldResponse.getField();
    field.put("uninvertible", false); // and because this field does not have docValues, can't sort.
    SchemaRequest.ReplaceField replaceRequest = new SchemaRequest.ReplaceField(field);
    SchemaResponse.UpdateResponse replaceResponse = replaceRequest.process(cloudClient, collection);
    assertNull(replaceResponse.getResponse().get("errors"));
    CollectionAdminRequest.Reload reloadRequest =
        CollectionAdminRequest.reloadCollection(collection);
    CollectionAdminResponse response = reloadRequest.process(cloudClient);
    assertEquals(0, response.getStatus());
    assertTrue(response.isSuccess());

    Exception e =
        expectThrows(
            Exception.class,
            () -> {
              cloudClient.query(collection, params("q", "*:*", "sort", "id asc"));
            });
    assertTrue("Should fail because needs docValues", e.getMessage().contains("docValues"));
  }
}
