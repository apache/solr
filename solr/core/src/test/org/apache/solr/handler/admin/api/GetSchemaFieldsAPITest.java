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

import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.solr.SolrTestCaseJ4;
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
    when(mockSchema.getNamedPropertyValues("fields", mockParams))
        .thenReturn(Map.of("fields", mockFieldList));

    final var response = api.getFieldInfo("id", null, null);

    assertNotNull(response);
    assertCorrectField((SimpleOrderedMap<?>) response.fieldInfo);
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
    when(mockSchema.getNamedPropertyValues("dynamicfields", mockParams))
        .thenReturn(Map.of("dynamicFields", mockFieldList));

    final var response = api.getDynamicFieldInfo("id", null, null);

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
        (SimpleOrderedMap<?>) apiWithRealParams.getFieldInfo("id", true, true).fieldInfo);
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
