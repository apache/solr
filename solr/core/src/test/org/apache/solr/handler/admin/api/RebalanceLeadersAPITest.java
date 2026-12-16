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

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;
import org.apache.solr.client.api.model.RebalanceLeadersRequestBody;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.cloud.DocCollection;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.handler.admin.CollectionsHandler;
import org.junit.Before;
import org.junit.Test;

/** Unit tests for the v2 rebalance-leaders API's validation and response mapping. */
public class RebalanceLeadersAPITest extends MockV2APITest {

  private RebalanceLeaders api;

  @Override
  @Before
  public void setUp() throws Exception {
    super.setUp();
    when(mockCoreContainer.isZooKeeperAware()).thenReturn(true);
    when(mockClusterState.hasCollection(anyString())).thenReturn(true);
    final var handler = mock(CollectionsHandler.class);
    when(mockCoreContainer.getCollectionsHandler()).thenReturn(handler);
    when(handler.getCoreContainer()).thenReturn(mockCoreContainer);
    final var collection = mock(DocCollection.class);
    when(collection.getSlices()).thenReturn(List.of());
    when(mockClusterState.getCollection("collection")).thenReturn(collection);
    api = new RebalanceLeaders(mockCoreContainer, mockQueryRequest, queryResponse);
  }

  @Test
  public void testEmptyBody() throws Exception {
    final var response = api.rebalanceLeaders("collection", new RebalanceLeadersRequestBody());

    verify(mockZkStateReader).forceUpdateCollection("collection");
    assertEquals(
        Map.of("Success", "All active replicas with the preferredLeader property set are leaders"),
        response.summary);
  }

  @Test
  public void testNullBodyDefaults() throws Exception {
    final var response = api.rebalanceLeaders("collection", null);

    assertNotNull(response.summary);
  }

  @Test
  public void testV1ResponseKeepsSummaryFirst() throws Exception {
    final var v1Params = new ModifiableSolrParams();
    v1Params.set("collection", "collection");
    when(mockQueryRequest.getParams()).thenReturn(v1Params);

    RebalanceLeaders.invokeWithV1Params(mockCoreContainer, mockQueryRequest, queryResponse);

    assertEquals("Summary", queryResponse.getValues().getName(0));
  }

  @Test
  public void testV1UnknownCollectionIsBadRequestBeforeOptionParsing() {
    final var v1Params = new ModifiableSolrParams();
    v1Params.set("collection", "missing");
    v1Params.set("maxAtOnce", "notANumber");
    when(mockQueryRequest.getParams()).thenReturn(v1Params);

    final var exception =
        expectThrows(
            SolrException.class,
            () ->
                RebalanceLeaders.invokeWithV1Params(
                    mockCoreContainer, mockQueryRequest, queryResponse));
    assertEquals(400, exception.code());
    assertEquals("Collection 'missing' does not exist, no action taken.", exception.getMessage());
  }

  @Test
  public void testV1RequiresCollection() {
    when(mockQueryRequest.getParams()).thenReturn(new ModifiableSolrParams());

    final var exception =
        expectThrows(
            SolrException.class,
            () ->
                RebalanceLeaders.invokeWithV1Params(
                    mockCoreContainer, mockQueryRequest, queryResponse));
    assertEquals(400, exception.code());
    assertEquals("Missing required parameter: collection", exception.getMessage());
  }

  @Test
  public void testUnknownCollectionIsNotFound() {
    when(mockClusterState.hasCollection("missing")).thenReturn(false);
    final var exception =
        expectThrows(
            SolrException.class,
            () -> api.rebalanceLeaders("missing", new RebalanceLeadersRequestBody()));
    assertEquals(404, exception.code());
    assertEquals("Collection 'missing' does not exist, no action taken.", exception.getMessage());
  }

  @Test
  public void testRejectsMissingCollection() {
    final var exception =
        expectThrows(
            SolrException.class,
            () -> api.rebalanceLeaders(null, new RebalanceLeadersRequestBody()));
    assertEquals(400, exception.code());
    assertEquals("Missing required parameter: collection", exception.getMessage());
  }

  @Test
  public void testRejectsStandaloneMode() {
    when(mockCoreContainer.isZooKeeperAware()).thenReturn(false);
    final var exception =
        expectThrows(
            SolrException.class,
            () -> api.rebalanceLeaders("collection", new RebalanceLeadersRequestBody()));
    assertEquals(400, exception.code());
    assertEquals("Solr instance is not running in SolrCloud mode.", exception.getMessage());
  }
}
