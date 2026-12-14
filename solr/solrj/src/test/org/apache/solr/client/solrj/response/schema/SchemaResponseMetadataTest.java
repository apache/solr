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
package org.apache.solr.client.solrj.response.schema;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.solr.SolrTestCase;
import org.apache.solr.client.solrj.request.schema.FieldTypeDefinition;
import org.apache.solr.common.util.JavaBinCodec;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.common.util.SimpleOrderedMap;
import org.junit.Test;

/** Tests that {@link SchemaResponse} keeps the {@code meta} of schema elements. */
public class SchemaResponseMetadataTest extends SolrTestCase {

  @Test
  public void testFieldMetadata() throws IOException {
    NamedList<Object> response = new SimpleOrderedMap<>();
    response.add("field", field("title", allValueTypes()));
    SchemaResponse.FieldResponse fieldResponse = new SchemaResponse.FieldResponse();
    fieldResponse.setResponse(overJavabin(response));

    Map<String, Object> field = fieldResponse.getField();
    assertEquals("title", field.get("name"));
    assertEquals(Boolean.TRUE, field.get("stored"));
    assertEquals(expectedAllValueTypes(), SchemaResponse.getMetadata(field));
    assertPlainCollections(SchemaResponse.getMetadata(field));
  }

  @Test
  public void testFieldWithoutMetadata() throws IOException {
    NamedList<Object> response = new SimpleOrderedMap<>();
    response.add("field", field("title", null));
    SchemaResponse.FieldResponse fieldResponse = new SchemaResponse.FieldResponse();
    fieldResponse.setResponse(overJavabin(response));

    assertFalse(fieldResponse.getField().containsKey("meta"));
    assertNull(SchemaResponse.getMetadata(fieldResponse.getField()));
    assertNull(SchemaResponse.getMetadata(null));
  }

  @Test
  public void testFieldsAndDynamicFieldsMetadata() throws IOException {
    NamedList<Object> response = new SimpleOrderedMap<>();
    response.add(
        "fields", List.of(field("id", null), field("title", meta("dc:description", "The title"))));
    SchemaResponse.FieldsResponse fieldsResponse = new SchemaResponse.FieldsResponse();
    fieldsResponse.setResponse(overJavabin(response));
    assertNull(SchemaResponse.getMetadata(fieldsResponse.getFields().get(0)));
    assertEquals(
        Map.of("dc:description", "The title"),
        SchemaResponse.getMetadata(fieldsResponse.getFields().get(1)));

    response = new SimpleOrderedMap<>();
    response.add("dynamicFields", List.of(field("*_s", meta("ext:tags", List.of("a", "b")))));
    SchemaResponse.DynamicFieldsResponse dynamicFieldsResponse =
        new SchemaResponse.DynamicFieldsResponse();
    dynamicFieldsResponse.setResponse(overJavabin(response));
    assertEquals(
        Map.of("ext:tags", List.of("a", "b")),
        SchemaResponse.getMetadata(dynamicFieldsResponse.getDynamicFields().get(0)));

    response = new SimpleOrderedMap<>();
    response.add("dynamicField", field("*_s", meta("ext:tags", List.of("a", "b"))));
    SchemaResponse.DynamicFieldResponse dynamicFieldResponse =
        new SchemaResponse.DynamicFieldResponse();
    dynamicFieldResponse.setResponse(overJavabin(response));
    assertEquals(
        Map.of("ext:tags", List.of("a", "b")),
        SchemaResponse.getMetadata(dynamicFieldResponse.getDynamicField()));
  }

  @Test
  public void testFieldTypeMetadata() throws IOException {
    NamedList<Object> response = new SimpleOrderedMap<>();
    response.add("fieldType", fieldType("text_test", allValueTypes()));
    SchemaResponse.FieldTypeResponse fieldTypeResponse = new SchemaResponse.FieldTypeResponse();
    fieldTypeResponse.setResponse(overJavabin(response));

    FieldTypeRepresentation fieldType = fieldTypeResponse.getFieldType();
    assertEquals(expectedAllValueTypes(), fieldType.getMetadata());
    assertPlainCollections(fieldType.getMetadata());
    // "class" is a metadata key here, and the class of the field type is unchanged
    assertEquals("solr.TextField", fieldType.getAttributes().get("class"));
    assertFalse(fieldType.getAttributes().containsKey("meta"));
    assertEquals(List.of("title"), fieldType.getFields());

    response = new SimpleOrderedMap<>();
    response.add(
        "fieldTypes",
        List.of(fieldType("string", null), fieldType("text_test", meta("ext:a", 1L))));
    SchemaResponse.FieldTypesResponse fieldTypesResponse = new SchemaResponse.FieldTypesResponse();
    fieldTypesResponse.setResponse(overJavabin(response));
    assertNull(fieldTypesResponse.getFieldTypes().get(0).getMetadata());
    assertEquals(Map.of("ext:a", 1L), fieldTypesResponse.getFieldTypes().get(1).getMetadata());
  }

  @Test
  public void testSchemaMetadata() throws IOException {
    SchemaResponse schemaResponse = new SchemaResponse();
    schemaResponse.setResponse(overJavabin(schema(meta("dc:title", "Products"))));
    SchemaRepresentation schema = schemaResponse.getSchemaRepresentation();

    assertEquals(Map.of("dc:title", "Products"), schema.getMetadata());
    assertNull(SchemaResponse.getMetadata(schema.getFields().get(0)));
    assertEquals(
        Map.of("dc:description", "The title"),
        SchemaResponse.getMetadata(schema.getFields().get(1)));
    assertEquals(
        Map.of("ext:tags", List.of("a", "b")),
        SchemaResponse.getMetadata(schema.getDynamicFields().get(0)));
    FieldTypeDefinition fieldType = schema.getFieldTypes().get(0);
    assertEquals(Map.of("ext:a", 1L), fieldType.getMetadata());
    assertFalse(fieldType.getAttributes().containsKey("meta"));

    schemaResponse = new SchemaResponse();
    schemaResponse.setResponse(overJavabin(schema(null)));
    assertNull(schemaResponse.getSchemaRepresentation().getMetadata());
  }

  /** Metadata that arrives as plain maps is copied in the same way. */
  @Test
  public void testMetadataGivenAsMaps() {
    Map<String, Object> nested = new LinkedHashMap<>();
    nested.put("team", "search");
    Map<String, Object> meta = new LinkedHashMap<>();
    meta.put("ext:owner", nested);
    meta.put("ext:rank", 3L);
    NamedList<Object> field = field("title", null);
    field.add("meta", meta);
    NamedList<Object> response = new SimpleOrderedMap<>();
    response.add("field", field);
    SchemaResponse.FieldResponse fieldResponse = new SchemaResponse.FieldResponse();
    fieldResponse.setResponse(response);

    Map<String, Object> metadata = SchemaResponse.getMetadata(fieldResponse.getField());
    assertEquals(meta, metadata);
    assertNotSame(meta, metadata);
    assertNotSame(nested, metadata.get("ext:owner"));
  }

  @Test
  public void testMetaAttributeThatIsNotMetadata() throws IOException {
    // a custom field type can take a "meta" attribute, which Solr returns as a string
    NamedList<Object> fieldType = fieldType("custom", null);
    fieldType.add("meta", "v1");
    NamedList<Object> response = new SimpleOrderedMap<>();
    response.add("fieldType", fieldType);
    SchemaResponse.FieldTypeResponse fieldTypeResponse = new SchemaResponse.FieldTypeResponse();
    fieldTypeResponse.setResponse(overJavabin(response));
    assertEquals("v1", fieldTypeResponse.getFieldType().getAttributes().get("meta"));
    assertNull(fieldTypeResponse.getFieldType().getMetadata());

    NamedList<Object> field = field("title", null);
    field.add("meta", "v1");
    response = new SimpleOrderedMap<>();
    response.add("field", field);
    SchemaResponse.FieldResponse fieldResponse = new SchemaResponse.FieldResponse();
    fieldResponse.setResponse(overJavabin(response));
    assertEquals("v1", fieldResponse.getField().get("meta"));
    assertNull(SchemaResponse.getMetadata(fieldResponse.getField()));
  }

  @Test
  public void testReindexRequired() {
    SchemaResponse.UpdateResponse updateResponse = new SchemaResponse.UpdateResponse();
    NamedList<Object> header = new SimpleOrderedMap<>();
    header.add("status", 0);
    NamedList<Object> response = new SimpleOrderedMap<>();
    response.add("responseHeader", header);
    updateResponse.setResponse(response);
    assertNull(updateResponse.getReindexRequired());

    header.add("reindexRequired", false);
    updateResponse.setResponse(response);
    assertEquals(Boolean.FALSE, updateResponse.getReindexRequired());
  }

  private static NamedList<Object> schema(NamedList<Object> schemaMeta) {
    NamedList<Object> schema = new SimpleOrderedMap<>();
    schema.add("name", "test");
    schema.add("version", 1.7f);
    schema.add("uniqueKey", "id");
    if (schemaMeta != null) {
      schema.add("meta", schemaMeta);
    }
    schema.add(
        "fieldTypes",
        List.of(fieldType("text_test", meta("ext:a", 1L)), fieldType("string", null)));
    schema.add(
        "fields", List.of(field("id", null), field("title", meta("dc:description", "The title"))));
    schema.add("dynamicFields", List.of(field("*_s", meta("ext:tags", List.of("a", "b")))));
    schema.add("copyFields", List.of());
    NamedList<Object> response = new SimpleOrderedMap<>();
    response.add("schema", schema);
    return response;
  }

  private static NamedList<Object> field(String name, NamedList<Object> meta) {
    NamedList<Object> field = new SimpleOrderedMap<>();
    field.add("name", name);
    field.add("type", "string");
    field.add("stored", true);
    if (meta != null) {
      field.add("meta", meta);
    }
    return field;
  }

  private static NamedList<Object> fieldType(String name, NamedList<Object> meta) {
    NamedList<Object> tokenizer = new SimpleOrderedMap<>();
    tokenizer.add("class", "solr.StandardTokenizerFactory");
    NamedList<Object> analyzer = new SimpleOrderedMap<>();
    analyzer.add("tokenizer", tokenizer);
    NamedList<Object> fieldType = new SimpleOrderedMap<>();
    fieldType.add("name", name);
    fieldType.add("class", "solr.TextField");
    fieldType.add("analyzer", analyzer);
    if (meta != null) {
      fieldType.add("meta", meta);
    }
    fieldType.add("fields", List.of("title"));
    fieldType.add("dynamicFields", List.of());
    return fieldType;
  }

  private static NamedList<Object> meta(String key, Object value) {
    NamedList<Object> meta = new SimpleOrderedMap<>();
    meta.add(key, value);
    return meta;
  }

  /** Metadata with a value of every type that the server stores. */
  private static NamedList<Object> allValueTypes() {
    NamedList<Object> inner = new SimpleOrderedMap<>();
    inner.add("team", "search");
    inner.add("contacts", List.of("a@example.com", "b@example.com"));
    NamedList<Object> listItem = new SimpleOrderedMap<>();
    listItem.add("k", "v");
    NamedList<Object> meta = new SimpleOrderedMap<>();
    meta.add("dc:description", "The title");
    meta.add("ext:int", 1);
    meta.add("ext:long", 5_000_000_000L);
    meta.add("ext:float", 1.5f);
    meta.add("ext:double", 2.25d);
    meta.add("ext:boolean", true);
    meta.add("ext:null", null);
    meta.add("ext:owner", inner);
    meta.add("ext:list", Arrays.asList("x", 2, listItem));
    meta.add("class", "a metadata key that is named class");
    return meta;
  }

  private static Map<String, Object> expectedAllValueTypes() {
    Map<String, Object> inner = new LinkedHashMap<>();
    inner.put("team", "search");
    inner.put("contacts", List.of("a@example.com", "b@example.com"));
    Map<String, Object> expected = new LinkedHashMap<>();
    expected.put("dc:description", "The title");
    expected.put("ext:int", 1);
    expected.put("ext:long", 5_000_000_000L);
    expected.put("ext:float", 1.5f);
    expected.put("ext:double", 2.25d);
    expected.put("ext:boolean", true);
    expected.put("ext:null", null);
    expected.put("ext:owner", inner);
    expected.put("ext:list", Arrays.asList("x", 2, Map.of("k", "v")));
    expected.put("class", "a metadata key that is named class");
    return expected;
  }

  /** Asserts that no NamedList is left at any level, and that the collections can be changed. */
  private static void assertPlainCollections(Object value) {
    assertFalse(String.valueOf(value), value instanceof NamedList);
    if (value instanceof Map<?, ?> map) {
      assertEquals(LinkedHashMap.class, map.getClass());
      map.values().forEach(SchemaResponseMetadataTest::assertPlainCollections);
    } else if (value instanceof List<?> list) {
      assertEquals(ArrayList.class, list.getClass());
      list.forEach(SchemaResponseMetadataTest::assertPlainCollections);
    }
  }

  /** The response as a client gets it with the default, javabin, response format. */
  @SuppressWarnings("unchecked")
  private static NamedList<Object> overJavabin(NamedList<Object> response) throws IOException {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    try (JavaBinCodec codec = new JavaBinCodec()) {
      codec.marshal(response, out);
    }
    try (JavaBinCodec codec = new JavaBinCodec()) {
      return (NamedList<Object>) codec.unmarshal(new ByteArrayInputStream(out.toByteArray()));
    }
  }
}
