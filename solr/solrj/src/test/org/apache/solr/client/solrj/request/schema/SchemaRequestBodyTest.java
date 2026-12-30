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
package org.apache.solr.client.solrj.request.schema;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.solr.SolrTestCase;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.params.SolrParams;
import org.junit.Test;

/**
 * Pins the JSON bodies that {@link SchemaRequest.Update} requests send to the Schema API, and the
 * parameters of the read requests.
 */
public class SchemaRequestBodyTest extends SolrTestCase {

  @Test
  public void testAddFieldTypeBody() throws IOException {
    FieldTypeDefinition fieldType = new FieldTypeDefinition();
    fieldType.setAttributes(map("name", "text_test", "class", "solr.TextField"));
    AnalyzerDefinition analyzer = new AnalyzerDefinition();
    analyzer.setAttributes(map("type", "index"));
    analyzer.setCharFilters(List.of(map("class", "solr.HTMLStripCharFilterFactory")));
    analyzer.setTokenizer(map("class", "solr.StandardTokenizerFactory"));
    analyzer.setFilters(
        List.of(
            map("class", "solr.LowerCaseFilterFactory"),
            map("class", "solr.ASCIIFoldingFilterFactory")));
    fieldType.setIndexAnalyzer(analyzer);
    fieldType.setSimilarity(map("class", "solr.BM25SimilarityFactory", "k1", 1.2));

    assertJSONEquals(
        """
        {
          "add-field-type": {
            "name": "text_test",
            "class": "solr.TextField",
            "indexAnalyzer": {
              "type": "index",
              "charFilters": [{"class": "solr.HTMLStripCharFilterFactory"}],
              "tokenizer": {"class": "solr.StandardTokenizerFactory"},
              "filters": [
                {"class": "solr.LowerCaseFilterFactory"},
                {"class": "solr.ASCIIFoldingFilterFactory"}
              ]
            },
            "similarity": {"class": "solr.BM25SimilarityFactory", "k1": 1.2}
          }
        }
        """,
        body(new SchemaRequest.AddFieldType(fieldType)));
  }

  @Test
  public void testAddFieldBody() throws IOException {
    assertJSONEquals(
        """
        {"add-field": {"name": "f1", "type": "string", "stored": true}}
        """,
        body(new SchemaRequest.AddField(map("name", "f1", "type", "string", "stored", true))));
  }

  @Test
  public void testMultiUpdateRepeatsCommandKeys() throws IOException {
    SchemaRequest.MultiUpdate multiUpdate =
        new SchemaRequest.MultiUpdate(
            List.of(
                new SchemaRequest.AddField(map("name", "f1", "type", "string")),
                new SchemaRequest.AddField(map("name", "f2", "type", "string")),
                new SchemaRequest.DeleteField("f0")));

    // The Schema API takes several commands of the same kind in one object (ref guide, Schema API,
    // "Multiple Commands in a Single POST"); the server reads the body key by key with
    // CommandOperation.parse, so the repeated key is preserved and each command runs. Compared as
    // text: a JSON parser would collapse the duplicate.
    assertEquals(
        """
        {"add-field":{"name":"f1","type":"string"},\
        "add-field":{"name":"f2","type":"string"},\
        "delete-field":{"name":"f0"}}""",
        body(multiUpdate));
  }

  @Test
  public void testFieldMetadataBody() throws IOException {
    Map<String, Object> meta =
        map("dc:description", "The title", "ext:rank", 3, "ext:tags", List.of("a", "b"));
    assertJSONEquals(
        """
        {"add-field": {"name": "f1", "type": "string",
          "meta": {"dc:description": "The title", "ext:rank": 3, "ext:tags": ["a", "b"]}}}
        """,
        body(new SchemaRequest.AddField(map("name", "f1", "type", "string", "meta", meta))));
    assertJSONEquals(
        """
        {"replace-dynamic-field": {"name": "*_s", "type": "string", "meta": {}}}
        """,
        body(
            new SchemaRequest.ReplaceDynamicField(
                map("name", "*_s", "type", "string", "meta", Map.of()))));
  }

  @Test
  public void testFieldTypeMetadataBody() throws IOException {
    FieldTypeDefinition fieldType = new FieldTypeDefinition();
    fieldType.setAttributes(map("name", "text_test", "class", "solr.TextField"));
    assertJSONEquals(
        """
        {"replace-field-type": {"name": "text_test", "class": "solr.TextField"}}
        """,
        body(new SchemaRequest.ReplaceFieldType(fieldType)));

    fieldType.setMetadata(map("dc:description", "Plain text", "ext:owner", map("team", "search")));
    assertJSONEquals(
        """
        {"add-field-type": {"name": "text_test", "class": "solr.TextField",
          "meta": {"dc:description": "Plain text", "ext:owner": {"team": "search"}}}}
        """,
        body(new SchemaRequest.AddFieldType(fieldType)));

    fieldType.setMetadata(Map.of());
    assertJSONEquals(
        """
        {"replace-field-type": {"name": "text_test", "class": "solr.TextField", "meta": {}}}
        """,
        body(new SchemaRequest.ReplaceFieldType(fieldType)));
  }

  @Test
  public void testFieldTypeMetadataReplacesMetaAttribute() throws IOException {
    FieldTypeDefinition fieldType = new FieldTypeDefinition();
    fieldType.setAttributes(
        map("name", "text_test", "class", "solr.TextField", "meta", map("ext:a", "attribute")));
    assertEquals(
        """
        {"add-field-type":{"name":"text_test","class":"solr.TextField","meta":{"ext:a":"attribute"}}}""",
        body(new SchemaRequest.AddFieldType(fieldType)));

    fieldType.setMetadata(map("ext:a", "metadata"));
    // compared as text: a JSON parser would hide a second "meta" key
    assertEquals(
        """
        {"add-field-type":{"name":"text_test","class":"solr.TextField","meta":{"ext:a":"metadata"}}}""",
        body(new SchemaRequest.AddFieldType(fieldType)));
  }

  @Test
  public void testSetSchemaMetaBody() throws IOException {
    assertJSONEquals(
        """
        {"set-schema-meta": {"meta": {"dc:title": "Products", "ext:public": true}}}
        """,
        body(new SchemaRequest.SetSchemaMeta(map("dc:title", "Products", "ext:public", true))));
    assertJSONEquals(
        """
        {"set-schema-meta": {"meta": {}}}
        """,
        body(new SchemaRequest.SetSchemaMeta(Map.of())));
    expectThrows(IllegalArgumentException.class, () -> new SchemaRequest.SetSchemaMeta(null));
  }

  @Test
  public void testSetSchemaMetaInMultiUpdate() throws IOException {
    SchemaRequest.MultiUpdate multiUpdate =
        new SchemaRequest.MultiUpdate(
            List.of(
                new SchemaRequest.AddField(map("name", "f1", "type", "string")),
                new SchemaRequest.SetSchemaMeta(map("dc:title", "Products"))));
    assertJSONEquals(
        """
        {"add-field": {"name": "f1", "type": "string"},
         "set-schema-meta": {"meta": {"dc:title": "Products"}}}
        """,
        body(multiUpdate));
  }

  @Test
  public void testIncludeMetadataParam() {
    assertNull(new SchemaRequest().getParams().get("includeMetadata"));

    SchemaRequest schemaRequest = new SchemaRequest();
    schemaRequest.setIncludeMetadata(true);
    assertEquals("true", schemaRequest.getParams().get("includeMetadata"));
    schemaRequest.setIncludeMetadata(false);
    assertEquals("false", schemaRequest.getParams().get("includeMetadata"));

    SchemaRequest.Fields fields = new SchemaRequest.Fields();
    fields.setIncludeMetadata(true);
    SchemaRequest.Field field = new SchemaRequest.Field("f1");
    field.setIncludeMetadata(true);
    SchemaRequest.DynamicFields dynamicFields = new SchemaRequest.DynamicFields();
    dynamicFields.setIncludeMetadata(true);
    SchemaRequest.DynamicField dynamicField = new SchemaRequest.DynamicField("*_s");
    dynamicField.setIncludeMetadata(true);
    SchemaRequest.FieldTypes fieldTypes = new SchemaRequest.FieldTypes();
    fieldTypes.setIncludeMetadata(true);
    SchemaRequest.FieldType fieldType = new SchemaRequest.FieldType("string");
    fieldType.setIncludeMetadata(true);
    for (AbstractSchemaRequest<?> request :
        List.of(fields, field, dynamicFields, dynamicField, fieldTypes, fieldType)) {
      assertEquals(request.getPath(), "true", request.getParams().get("includeMetadata"));
    }
  }

  @Test
  public void testShowSolrMetadataParam() {
    assertNull(new SchemaRequest().getParams().get("showSolrMetadata"));

    SchemaRequest schemaRequest = new SchemaRequest();
    schemaRequest.setShowSolrMetadata(true);
    assertEquals("true", schemaRequest.getParams().get("showSolrMetadata"));
    schemaRequest.setShowSolrMetadata(false);
    assertEquals("false", schemaRequest.getParams().get("showSolrMetadata"));

    SchemaRequest.Fields fields = new SchemaRequest.Fields();
    fields.setShowSolrMetadata(true);
    SchemaRequest.Field field = new SchemaRequest.Field("f1");
    field.setShowSolrMetadata(true);
    SchemaRequest.DynamicFields dynamicFields = new SchemaRequest.DynamicFields();
    dynamicFields.setShowSolrMetadata(true);
    SchemaRequest.DynamicField dynamicField = new SchemaRequest.DynamicField("*_s");
    dynamicField.setShowSolrMetadata(true);
    for (AbstractSchemaRequest<?> request : List.of(fields, field, dynamicFields, dynamicField)) {
      assertEquals(request.getPath(), "true", request.getParams().get("showSolrMetadata"));
      assertNull(request.getPath(), request.getParams().get("includeMetadata"));
    }

    // the caller's params are copied, not changed
    ModifiableSolrParams callersParams = new ModifiableSolrParams().set("includeMetadata", "true");
    SchemaRequest.Field withParams = new SchemaRequest.Field("f1", callersParams);
    withParams.setShowSolrMetadata(true);
    assertEquals("true", withParams.getParams().get("includeMetadata"));
    assertEquals("true", withParams.getParams().get("showSolrMetadata"));
    assertNull(callersParams.get("showSolrMetadata"));
  }

  @Test
  public void testIncludeMetadataLeavesTheCallersParamsUnchanged() {
    ModifiableSolrParams callersParams = new ModifiableSolrParams().set("showDefaults", "true");
    SchemaRequest.Fields fields = new SchemaRequest.Fields(callersParams);
    assertSame(callersParams, fields.getParams());

    fields.setIncludeMetadata(true);
    assertEquals("true", fields.getParams().get("showDefaults"));
    assertEquals("true", fields.getParams().get("includeMetadata"));
    assertNull(callersParams.get("includeMetadata"));
  }

  @Test
  public void testParamsStayModifiableWithIncludeMetadata() {
    // CloudSolrClient adds _stateVer_ only to ModifiableSolrParams
    SchemaRequest.Fields fields = new SchemaRequest.Fields();
    SolrParams ownParams = fields.getParams();
    fields.setIncludeMetadata(true);
    assertSame(ownParams, fields.getParams());
    ((ModifiableSolrParams) fields.getParams()).set("_stateVer_", "collection1:1");
    assertEquals("collection1:1", fields.getParams().get("_stateVer_"));
    assertEquals("true", fields.getParams().get("includeMetadata"));

    SchemaRequest.Fields withFixedParams =
        new SchemaRequest.Fields(SolrParams.of("showDefaults", "true"));
    withFixedParams.setIncludeMetadata(true);
    SolrParams copiedParams = withFixedParams.getParams();
    assertTrue(copiedParams instanceof ModifiableSolrParams);
    withFixedParams.setIncludeMetadata(false);
    assertSame(copiedParams, withFixedParams.getParams());
    assertEquals("true", copiedParams.get("showDefaults"));
    assertEquals("false", copiedParams.get("includeMetadata"));
  }

  private static String body(SchemaRequest.Update request) throws IOException {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    request.getContentWriter("application/json").write(out);
    return out.toString(StandardCharsets.UTF_8);
  }

  private static Map<String, Object> map(Object... keysAndValues) {
    Map<String, Object> map = new LinkedHashMap<>();
    for (int i = 0; i < keysAndValues.length; i += 2) {
      map.put((String) keysAndValues[i], keysAndValues[i + 1]);
    }
    return map;
  }
}
