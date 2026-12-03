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
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;
import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.client.api.model.SchemaNameResponse;
import org.apache.solr.client.solrj.response.schema.SchemaResponse;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.common.util.SimpleOrderedMap;
import org.apache.solr.core.SolrCore;
import org.apache.solr.handler.SchemaHandler;
import org.apache.solr.handler.api.V2ApiUtils;
import org.apache.solr.schema.IndexSchema;
import org.apache.solr.schema.SchemaField;
import org.apache.solr.schema.SchemaMetadata;
import org.apache.solr.schema.SimilarityFactory;
import org.apache.solr.schema.StrField;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

/** Unit tests for {@link GetSchema} */
public class GetSchemaAPITest extends SolrTestCaseJ4 {

  private SolrCore mockCore;
  private IndexSchema mockSchema;
  private GetSchema api;

  @Before
  public void setUpMocks() {
    assumeWorkingMockito();

    mockCore = mock(SolrCore.class);
    mockSchema = mock(IndexSchema.class);
    when(mockCore.getLatestSchema()).thenReturn(mockSchema);
    api = new GetSchema(mockCore, mockSchema, new ModifiableSolrParams());
  }

  @Test
  public void testReliesOnIndexSchemaWhenFetchingWholeSchema() {
    when(mockSchema.getNamedPropertyValues(isNull(), any()))
        .thenReturn(Map.of("flagKey", "flagValue"));

    final var response = api.getSchemaInfo();

    assertNotNull(response);
    assertNotNull(response.schema);
    assertEquals(1, response.schema.size());
    assertEquals("flagValue", response.schema.get("flagKey"));
  }

  @Test
  public void testPassesOnlyIncludeMetadataWhenFetchingWholeSchema() {
    when(mockSchema.getNamedPropertyValues(isNull(), any())).thenReturn(Map.of());
    final var captor = ArgumentCaptor.forClass(SolrParams.class);

    for (String requested : new String[] {null, "true", "false"}) {
      final var requestParams =
          new ModifiableSolrParams().set("showDefaults", true).set("fl", "id");
      if (requested != null) {
        requestParams.set(SchemaMetadata.INCLUDE_METADATA, requested);
      }
      new GetSchema(mockCore, mockSchema, requestParams).getSchemaInfo();
    }

    verify(mockSchema, times(3)).getNamedPropertyValues(isNull(), captor.capture());
    final var passed = captor.getAllValues();
    assertEquals(
        List.of("false", "true", "false"),
        passed.stream().map(p -> p.get("includeMetadata")).toList());
    // other read parameters never apply to the whole schema
    passed.forEach(p -> assertNull(p.get("showDefaults")));
    passed.forEach(p -> assertNull(p.get("fl")));
  }

  @Test
  public void testLooksUpNameFromLatestCoreSchema() throws Exception {
    when(mockSchema.getSchemaName()).thenReturn("expectedSchemaName");

    final SchemaNameResponse response = api.getSchemaName();

    assertEquals("expectedSchemaName", response.name);
    assertNull(response.error);
  }

  /**
   * Test the v2 to v1 response mapping for /schema/name
   *
   * <p>{@link SchemaHandler} uses the v2 {@link GetSchema} (and its response class {@link
   * SchemaNameResponse}) internally to serve the v1 version of this functionality. So it's
   * important to make sure that our response stays compatible with SolrJ - both because that's
   * important in its own right and because that ensures we haven't accidentally changed the v1
   * response format.
   */
  @Test
  public void testResponseCanBeParsedBySolrJ() {
    final NamedList<Object> squashedResponse = new NamedList<>();
    final SchemaNameResponse typedResponse = new SchemaNameResponse();
    typedResponse.name = "someName";

    V2ApiUtils.squashIntoNamedList(squashedResponse, typedResponse);
    final SchemaResponse.SchemaNameResponse solrjResponse = new SchemaResponse.SchemaNameResponse();
    solrjResponse.setResponse(squashedResponse);

    assertEquals("someName", solrjResponse.getSchemaName());
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testReliesOnIndexSchemaWhenFetchingSimilarity() {
    final var map = new SimpleOrderedMap<Object>();
    map.add("flagKey", "flagValue");
    final SimilarityFactory mockSimFactory = mock(SimilarityFactory.class);
    when(mockSimFactory.getNamedPropertyValues()).thenReturn(map);
    when(mockSchema.getSimilarityFactory()).thenReturn(mockSimFactory);

    final var response = api.getSchemaSimilarity();

    assertNotNull(response);
    assertNotNull(response.similarity);
    final var similarityMap = (SimpleOrderedMap<Object>) response.similarity;
    assertEquals(1, similarityMap.size());
    assertEquals("flagValue", similarityMap.get("flagKey"));
  }

  @Test
  public void testReliesOnIndexSchemaWhenFetchingUniqueKey() {
    when(mockSchema.getUniqueKeyField()).thenReturn(new SchemaField("myUniqueKey", new StrField()));

    final var response = api.getSchemaUniqueKey();

    assertNotNull(response);
    assertEquals("myUniqueKey", response.uniqueKey);
  }

  @Test
  public void testReliesOnIndexSchemaWhenFetchingVersion() {
    when(mockSchema.getVersion()).thenReturn(123.456f);

    final var response = api.getSchemaVersion();

    assertNotNull(response);
    assertEquals(123.456f, response.version, 0.1f);
  }

  @Test
  public void testReturnsInvalidZkVersionWhenNotManagedIndexSchema() throws Exception {

    final var response = api.getSchemaZkVersion(-1);

    assertNotNull(response);
    assertEquals(-1, response.zkversion);
  }
}
