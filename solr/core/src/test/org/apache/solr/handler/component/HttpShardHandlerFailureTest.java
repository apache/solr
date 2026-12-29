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
package org.apache.solr.handler.component;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.client.solrj.SolrServerException;
import org.apache.solr.client.solrj.impl.LBAsyncSolrClient;
import org.apache.solr.client.solrj.impl.LBSolrClient;
import org.apache.solr.client.solrj.request.QueryRequest;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;

public class HttpShardHandlerFailureTest extends SolrTestCaseJ4 {
  @BeforeClass
  public static void ensureWorkingMockito() {
    assumeWorkingMockito();
  }

  @Test
  public void testOnlyAttemptLimitWithSolrCauseIsUnwrapped() throws Exception {
    for (SolrException.ErrorCode code :
        List.of(
            SolrException.ErrorCode.FORBIDDEN,
            SolrException.ErrorCode.NOT_FOUND,
            SolrException.ErrorCode.SERVER_ERROR,
            SolrException.ErrorCode.SERVICE_UNAVAILABLE)) {
      SolrException remote = new SolrException(code, "replica unavailable");
      assertSame(remote, recordedFailure(attemptLimit(remote)));
    }

    LBSolrClient.AttemptLimitExceededException ioLimit = attemptLimit(new IOException("offline"));
    assertSame(ioLimit, recordedFailure(ioLimit));

    SolrServerException other =
        new SolrServerException(
            "other failure", new SolrException(SolrException.ErrorCode.NOT_FOUND, "missing"));
    assertSame(other, recordedFailure(other));
  }

  private LBSolrClient.AttemptLimitExceededException attemptLimit(Exception cause)
      throws Exception {
    var params = new ModifiableSolrParams();
    var endpoints =
        List.of(
            new LBSolrClient.Endpoint("http://example.invalid/solr/a"),
            new LBSolrClient.Endpoint("http://example.invalid/solr/b"));
    var req = new LBSolrClient.Req(new QueryRequest(params), endpoints, 1);
    var iterator = new LBSolrClient.EndpointIterator(req, Map.of());
    iterator.nextOrError();
    return expectThrows(
        LBSolrClient.AttemptLimitExceededException.class, () -> iterator.nextOrError(cause));
  }

  private Throwable recordedFailure(Throwable failure) throws Exception {
    var handler = new HttpShardHandler(new HttpShardHandlerFactory());
    handler.lbClient = Mockito.mock(LBAsyncSolrClient.class);
    Mockito.when(handler.lbClient.requestAsync(Mockito.any()))
        .thenReturn(CompletableFuture.failedFuture(failure));
    var params = new ModifiableSolrParams();
    var req = new LBSolrClient.Req(new QueryRequest(params), List.of());
    var shardRequest = new ShardRequest();
    var shardResponse = new ShardResponse();
    shardResponse.setShardRequest(shardRequest);
    var simpleResponse = new HttpShardHandler.SimpleSolrResponse();
    shardResponse.setSolrResponse(simpleResponse);
    handler.makeShardRequest(
        shardRequest, "shard", params, req, simpleResponse, shardResponse, System.nanoTime());
    assertSame(shardResponse, handler.responses.poll(1, TimeUnit.SECONDS));
    return shardResponse.getException();
  }
}
