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

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.client.api.model.SolrJerseyResponse;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.common.util.SimpleOrderedMap;
import org.apache.solr.schema.IndexSchema;
import org.apache.solr.schema.SchemaMetadata;
import org.junit.Before;
import org.junit.Test;

/** Unit tests for {@link GetSchemaField} */
@SuppressWarnings("unchecked")
public class GetSchemaFieldsAPITest extends SolrTestCaseJ4 {

  private IndexSchema mockSchema;
  private SolrParams mockParams;
  private GetSchemaField api;

  private SimpleOrderedMap<Object> mockField;
  private ArrayList<SimpleOrderedMap<Object>> mockFieldList;

  @Before
  public void setUpMocks() {
    assumeWorkingMockito();

    mockSchema = mock(IndexSchema.class);
    mockParams = mock(SolrParams.class);
    api = new GetSchemaField(mockSchema, mockParams);

    mockField = new SimpleOrderedMap<>();
    mockField.add("name", "id");
    mockField.add("type", "string");

    mockFieldList = new ArrayList<>();
    mockFieldList.add(mockField);
  }

  @Test
  public void testReliesOnIndexSchemaWhenFetchingAllFields() {
    when(mockSchema.getNamedPropertyValues("fields", mockParams))
        .thenReturn(Map.of("fields", mockFieldList));

    final var response = api.listSchemaFields(null, null);

    assertNotNull(response);
    assertCorrectListFields(response.fields);
  }

  @Test
  public void testReliesOnIndexSchemaWhenFetchingSpecificField() {
    when(mockSchema.getNamedPropertyValues(eq("fields"), argThat(p -> "id".equals(p.get("fl")))))
        .thenReturn(Map.of("fields", mockFieldList));

    final var response =
        new GetSchemaField(mockSchema, new ModifiableSolrParams())
            .getFieldInfo("id", null, null, null);

    assertNotNull(response);
    assertCorrectField((SimpleOrderedMap<?>) response.fieldInfo);
    assertNull(response.responseHeader.unknownProperties().get("warnings"));
  }

  @Test
  public void testNameInPathReplacesFieldListParam() {
    final var requestParams = ModifiableSolrParams.of("fl", "other", "showDefaults", "true");
    final var apiWithRealParams = new GetSchemaField(mockSchema, requestParams);
    when(mockSchema.getNamedPropertyValues(
            eq("fields"),
            argThat(p -> "id".equals(p.get("fl")) && p.getBool("showDefaults", false))))
        .thenReturn(Map.of("fields", mockFieldList));
    when(mockSchema.getNamedPropertyValues(
            eq("dynamicfields"), argThat(p -> "id".equals(p.get("fl")))))
        .thenReturn(Map.of("dynamicFields", mockFieldList));

    assertCorrectField(
        (SimpleOrderedMap<?>) apiWithRealParams.getFieldInfo("id", null, null, null).fieldInfo);
    assertCorrectField(
        (SimpleOrderedMap<?>)
            apiWithRealParams.getDynamicFieldInfo("id", null, null).dynamicFieldInfo);
    assertEquals("request params must not change", "other", requestParams.get("fl"));
  }

  @Test
  public void testIncludeDynamicArgumentAndRequestParam() {
    when(mockSchema.getNamedPropertyValues(eq("fields"), any()))
        .thenAnswer(
            invocation ->
                invocation.<SolrParams>getArgument(1).getBool("includeDynamic", false)
                    ? Map.of("fields", mockFieldList)
                    : Map.of("fields", List.of()));

    final var noParam = new GetSchemaField(mockSchema, new ModifiableSolrParams());
    assertCorrectField(
        (SimpleOrderedMap<?>) noParam.getFieldInfo("id", true, null, null).fieldInfo);
    expectThrows(SolrException.class, () -> noParam.getFieldInfo("id", null, null, null));

    final var withParam =
        new GetSchemaField(mockSchema, ModifiableSolrParams.of("includeDynamic", "true"));
    assertCorrectField(
        (SimpleOrderedMap<?>) withParam.getFieldInfo("id", null, null, null).fieldInfo);
    expectThrows(SolrException.class, () -> withParam.getFieldInfo("id", false, null, null));

    // v1 passes no argument and reads the parameter itself; a typed v2 argument needs true or false
    final var lenientParam =
        new GetSchemaField(mockSchema, ModifiableSolrParams.of("includeDynamic", "on"));
    assertCorrectField(
        (SimpleOrderedMap<?>) lenientParam.getFieldInfo("id", null, null, null).fieldInfo);
    final var e =
        expectThrows(SolrException.class, () -> lenientParam.getFieldInfo("id", false, null, null));
    assertEquals(SolrException.ErrorCode.BAD_REQUEST.code, e.code());
  }

  @Test
  public void testNamesThatFieldListParamWouldSplit() {
    final var apiWithRealParams =
        new GetSchemaField(mockSchema, ModifiableSolrParams.of("fl", "other"));
    when(mockSchema.getNamedPropertyValues(any(), argThat(p -> p.get("fl") == null)))
        .thenReturn(Map.of("fields", mockFieldList, "dynamicFields", mockFieldList));

    for (String name : List.of("my field", "my,field")) {
      mockField.setVal(mockField.indexOf("name"), name);

      final var fieldResponse = apiWithRealParams.getFieldInfo(name, null, null, null);
      assertSame(mockField, fieldResponse.fieldInfo);
      assertSplitNameWarning(name, fieldResponse);

      final var dynamicFieldResponse = apiWithRealParams.getDynamicFieldInfo(name, null, null);
      assertSame(mockField, dynamicFieldResponse.dynamicFieldInfo);
      assertSplitNameWarning(name, dynamicFieldResponse);

      final var e =
          expectThrows(
              SolrException.class,
              () -> apiWithRealParams.getFieldInfo("not " + name, true, null, null));
      assertEquals(SolrException.ErrorCode.NOT_FOUND.code, e.code());
      assertTrue(e.getMessage(), e.getMessage().contains("comma or whitespace"));
    }
  }

  @Test
  public void testAppendWarningsKeepsExistingWarnings() {
    final var header = new SolrJerseyResponse().responseHeader.unknownProperties();
    GetSchemaField.appendWarnings(header, null);
    assertNull(header.get("warnings"));

    GetSchemaField.appendWarnings(header, "first");
    GetSchemaField.appendWarnings(header, "second");
    assertEquals(List.of("first", "second"), header.get("warnings"));
  }

  private static void assertSplitNameWarning(String name, SolrJerseyResponse response) {
    final var warnings = (List<?>) response.responseHeader.unknownProperties().get("warnings");
    assertEquals(1, warnings.size());
    final String warning = warnings.get(0).toString();
    assertTrue(warning, warning.contains("[" + name + "] contains a comma or whitespace"));
  }

  @Test
  public void testReliesOnIndexSchemaWhenFetchingCopyFields() {
    when(mockSchema.getNamedPropertyValues("copyfields", mockParams))
        .thenReturn(Map.of("copyFields", mockFieldList));

    final var response = api.listCopyFields();

    assertNotNull(response);
    assertCorrectListFields(response.copyFields);
  }

  @Test
  public void testReliesOnIndexSchemaWhenFetchingDynamicFields() {
    when(mockSchema.getNamedPropertyValues("dynamicfields", mockParams))
        .thenReturn(Map.of("dynamicFields", mockFieldList));

    final var response = api.listDynamicFields(null, null);

    assertNotNull(response);
    assertCorrectListFields(response.dynamicFields);
  }

  @Test
  public void testReliesOnIndexSchemaWhenFetchingSpecificDynamicField() {
    when(mockSchema.getNamedPropertyValues(
            eq("dynamicfields"), argThat(p -> "id".equals(p.get("fl")))))
        .thenReturn(Map.of("dynamicFields", mockFieldList));

    final var response =
        new GetSchemaField(mockSchema, new ModifiableSolrParams())
            .getDynamicFieldInfo("id", null, null);

    assertNotNull(response);
    assertCorrectField((SimpleOrderedMap<?>) response.dynamicFieldInfo);
  }

  @Test
  public void testReliesOnIndexSchemaWhenFetchingFieldTypes() {
    when(mockSchema.getNamedPropertyValues("fieldtypes", mockParams))
        .thenReturn(Map.of("fieldTypes", mockFieldList));

    final var response = api.listSchemaFieldTypes(null, null);

    assertNotNull(response);
    assertCorrectListFields(response.fieldTypes);
  }

  @Test
  public void testReliesOnIndexSchemaWhenFetchingSpecificFieldType() {
    when(mockSchema.getNamedPropertyValues("fieldtypes", mockParams))
        .thenReturn(Map.of("fieldTypes", mockFieldList));

    final var response = api.getFieldTypeInfo("id", null, null);

    assertNotNull(response);
    assertCorrectField((SimpleOrderedMap) response.fieldTypeInfo);
  }

  @Test
  public void testMetadataArgumentsOverrideRequestParams() {
    final var requestParams = new ModifiableSolrParams();
    requestParams.set(SchemaMetadata.INCLUDE_METADATA, false);
    final var apiWithRealParams = new GetSchemaField(mockSchema, requestParams);
    when(mockSchema.getNamedPropertyValues(
            eq("fields"),
            argThat(
                p ->
                    p.getBool(SchemaMetadata.INCLUDE_METADATA, false)
                        && p.getBool(SchemaMetadata.SHOW_SOLR_METADATA, false))))
        .thenReturn(Map.of("fields", mockFieldList));

    assertCorrectListFields(apiWithRealParams.listSchemaFields(true, true).fields);
    assertCorrectField(
        (SimpleOrderedMap<?>) apiWithRealParams.getFieldInfo("id", null, true, true).fieldInfo);
  }

  @Test
  public void testMetadataArgumentsFallBackToRequestParams() {
    final var requestParams = new ModifiableSolrParams();
    requestParams.set(SchemaMetadata.INCLUDE_METADATA, true);
    final var apiWithRealParams = new GetSchemaField(mockSchema, requestParams);
    when(mockSchema.getNamedPropertyValues(
            eq("fieldtypes"), argThat(p -> p.getBool(SchemaMetadata.INCLUDE_METADATA, false))))
        .thenReturn(Map.of("fieldTypes", mockFieldList));

    assertCorrectListFields(apiWithRealParams.listSchemaFieldTypes(null, null).fieldTypes);
  }

  private void assertCorrectListFields(List<Object> responseFields) {
    assertNotNull(responseFields);

    assertEquals(1, responseFields.size());
    assertCorrectField((SimpleOrderedMap<?>) responseFields.get(0));
  }

  private void assertCorrectField(SimpleOrderedMap<?> responseField) {
    assertEquals("id", responseField.get("name"));
    assertEquals("string", responseField.get("type"));
  }
}
