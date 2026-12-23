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

import static org.apache.solr.SolrTestCaseJ4.assumeWorkingMockito;
import static org.apache.solr.common.cloud.ZkStateReader.REJOIN_AT_HEAD_PROP;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.ByteArrayOutputStream;
import org.apache.solr.SolrTestCase;
import org.apache.solr.client.api.model.RejoinLeaderElectionRequestBody;
import org.apache.solr.client.solrj.request.NodeApi;
import org.apache.solr.cloud.CloudDescriptor;
import org.apache.solr.cloud.ZkController;
import org.apache.solr.common.cloud.Replica;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.core.CoreDescriptor;
import org.apache.solr.jersey.SolrJacksonMapper;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

/** Checks the election options passed from the generated client to the controller. */
public class RejoinLeaderElectionAPITest extends SolrTestCase {

  @Test
  public void testRejoinAtHead() throws Exception {
    assumeWorkingMockito();
    assertEquals(Boolean.TRUE, captureRejoinParams(true).getBool(REJOIN_AT_HEAD_PROP));
    assertEquals(Boolean.FALSE, captureRejoinParams(false).getBool(REJOIN_AT_HEAD_PROP));

    // Leave the parameter absent so ZkController applies its default of false.
    assertNull(captureRejoinParams(null).get(REJOIN_AT_HEAD_PROP));
  }

  private static SolrParams captureRejoinParams(Boolean rejoinAtHead) throws Exception {
    final var request = new NodeApi.RejoinLeaderElection();
    request.setCollection("collection");
    request.setCoreNodeName("core_node1");
    request.setCore("core");
    if (rejoinAtHead != null) {
      request.setRejoinAtHead(rejoinAtHead);
    }
    final var out = new ByteArrayOutputStream();
    request.getContentWriter("application/json").write(out);
    final var body =
        SolrJacksonMapper.getObjectMapper()
            .readValue(out.toByteArray(), RejoinLeaderElectionRequestBody.class);

    final var container = mock(CoreContainer.class);
    final var controller = mock(ZkController.class);
    final var descriptor = mock(CoreDescriptor.class);
    final var cloud = mock(CloudDescriptor.class);
    when(container.getZkController()).thenReturn(controller);
    when(container.getCoreDescriptor("core")).thenReturn(descriptor);
    when(descriptor.getCloudDescriptor()).thenReturn(cloud);
    when(cloud.getCollectionName()).thenReturn("collection");
    when(cloud.getCoreNodeName()).thenReturn("core_node1");
    when(cloud.getReplicaType()).thenReturn(Replica.Type.NRT);

    new RejoinLeaderElection(null, null, container, null).rejoinLeaderElection(body);
    final var params = ArgumentCaptor.forClass(SolrParams.class);
    verify(controller).rejoinShardLeaderElection(params.capture());
    return params.getValue();
  }
}
