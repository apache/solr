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
package org.apache.solr.cloud.api.collections;

import static org.apache.solr.SolrTestCaseJ4.assumeWorkingMockito;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.solr.SolrTestCase;
import org.apache.solr.client.solrj.response.SolrResponseBase;
import org.apache.solr.common.cloud.ZkStateReader;
import org.apache.solr.common.params.CoreAdminParams;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.common.util.SimpleOrderedMap;
import org.apache.solr.handler.component.ShardHandler;
import org.apache.solr.handler.component.ShardHandlerFactory;
import org.apache.solr.handler.component.ShardRequest;
import org.apache.solr.handler.component.ShardResponse;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

public class AsyncRequestFailureLookupTest extends SolrTestCase {

  @Test
  public void testGetRequestFailureFindsFlatKey() {
    String node = "node1";
    String coreNodeName = "core_node1";
    String key = CollectionHandlingUtils.requestKey(node, coreNodeName);
    assertEquals(node + "/" + coreNodeName, key);

    NamedList<Object> results = new NamedList<>();
    SimpleOrderedMap<Object> failure = new SimpleOrderedMap<>();
    Object err = "boom";
    failure.add(key, err);
    results.add("failure", failure);

    assertSame(err, CollectionHandlingUtils.getRequestFailure(results, node, coreNodeName));
  }

  @Test
  public void testGetRequestFailureMissing() {
    NamedList<Object> results = new NamedList<>();
    assertNull(CollectionHandlingUtils.getRequestFailure(results, "node1", "core_node1"));

    SimpleOrderedMap<Object> failure = new SimpleOrderedMap<>();
    failure.add(CollectionHandlingUtils.requestKey("other", "core_node9"), "x");
    results.add("failure", failure);
    assertNull(CollectionHandlingUtils.getRequestFailure(results, "node1", "core_node1"));
  }

  @Test
  public void testWaitContinuesAfterAlreadyFailedAsyncCall() {
    assumeWorkingMockito();

    ZkStateReader zkStateReader = mock(ZkStateReader.class);
    when(zkStateReader.getBaseUrlForNodeName(anyString()))
        .thenAnswer(inv -> "http://" + inv.getArgument(0) + ":8983/solr");

    ShardHandler submitHandler = mock(ShardHandler.class);
    when(submitHandler.takeCompletedIncludingErrors()).thenReturn(null);

    ShardHandler statusHandler = mock(ShardHandler.class);
    when(statusHandler.takeCompletedOrError())
        .thenAnswer(
            inv -> {
              NamedList<Object> body = new NamedList<>();
              body.add("STATUS", "completed");
              SolrResponseBase solrResponse = new SolrResponseBase();
              solrResponse.setResponse(body);
              ShardResponse srsp = new ShardResponse();
              srsp.setSolrResponse(solrResponse);
              return srsp;
            });

    ShardHandlerFactory factory = mock(ShardHandlerFactory.class);
    when(factory.getShardHandler()).thenReturn(statusHandler);

    CollectionHandlingUtils.ShardRequestTracker tracker =
        new CollectionHandlingUtils.ShardRequestTracker(
            "parent-async", null, "/admin/cores", zkStateReader, factory);

    tracker.sendShardRequest("node1", "core_node1", new ModifiableSolrParams(), submitHandler);
    tracker.sendShardRequest("node2", "core_node2", new ModifiableSolrParams(), submitHandler);

    NamedList<Object> results = new NamedList<>();
    CollectionHandlingUtils.addFailure(results, "node1", "core_node1", "already-failed");

    tracker.processResponses(results, submitHandler, false, "msg");

    verify(factory, times(1)).getShardHandler();
    ArgumentCaptor<ShardRequest> statusReqCaptor = ArgumentCaptor.forClass(ShardRequest.class);
    verify(statusHandler, times(1))
        .submit(statusReqCaptor.capture(), anyString(), any(ModifiableSolrParams.class));

    ShardRequest polled = statusReqCaptor.getValue();
    assertEquals("node2", polled.nodeName);
    assertEquals("core_node2", polled.coreNodeName);
    assertEquals(
        CoreAdminParams.CoreAdminAction.REQUESTSTATUS.toString(),
        polled.params.get(CoreAdminParams.ACTION));

    assertSame(
        "already-failed",
        CollectionHandlingUtils.getRequestFailure(results, "node1", "core_node1"));
    assertNotNull(CollectionHandlingUtils.successMap(results).get("node2/core_node2"));
  }
}
