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
package org.apache.solr.crossdc.update.processor;

import static org.apache.solr.crossdc.update.processor.MirroringUpdateProcessor.ObjectSizeEstimator.estimate;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.opentelemetry.api.common.Attributes;
import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.client.solrj.request.SolrQuery;
import org.apache.solr.client.solrj.request.UpdateRequest;
import org.apache.solr.cloud.CloudDescriptor;
import org.apache.solr.cloud.ZkController;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.cloud.ClusterState;
import org.apache.solr.common.cloud.DocCollection;
import org.apache.solr.common.cloud.DocRouter;
import org.apache.solr.common.cloud.Replica;
import org.apache.solr.common.cloud.Slice;
import org.apache.solr.common.cloud.ZkStateReader;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.common.params.UpdateParams;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.core.CoreDescriptor;
import org.apache.solr.core.SolrCore;
import org.apache.solr.crossdc.common.CrossDcConf;
import org.apache.solr.metrics.SolrMetricsContext;
import org.apache.solr.metrics.otel.instruments.AttributedLongCounter;
import org.apache.solr.metrics.otel.instruments.AttributedLongHistogram;
import org.apache.solr.request.SolrQueryRequestBase;
import org.apache.solr.schema.IndexSchema;
import org.apache.solr.schema.SchemaField;
import org.apache.solr.update.AddUpdateCommand;
import org.apache.solr.update.CommitUpdateCommand;
import org.apache.solr.update.DeleteUpdateCommand;
import org.apache.solr.update.UpdateCommand;
import org.apache.solr.update.processor.DistributedUpdateProcessor;
import org.apache.solr.update.processor.UpdateRequestProcessor;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

public class MirroringUpdateProcessorTest extends SolrTestCaseJ4 {

  private UpdateRequestProcessor next;
  private MirroringUpdateProcessor processor;
  private RequestMirroringHandler requestMirroringHandler;
  private AddUpdateCommand addUpdateCommand;
  private DeleteUpdateCommand deleteUpdateCommand;
  private CommitUpdateCommand commitUpdateCommand;
  private SolrQueryRequestBase req;
  private SchemaField uniqueKey;
  UpdateRequest requestMock;
  private UpdateRequestProcessor nextProcessor;
  private SolrCore core;
  private CloudDescriptor cloudDesc;
  private ZkStateReader zkStateReader;
  private Replica replica;
  private ProducerMetrics producerMetrics;
  private Map<String, AtomicLong> counters = new ConcurrentHashMap<>();

  @BeforeClass
  public static void ensureWorkingMockito() {
    assumeWorkingMockito();
  }

  @Before
  @Override
  public void setUp() throws Exception {
    super.setUp();

    req = mock(SolrQueryRequestBase.class);
    when(req.getParams()).thenReturn(new ModifiableSolrParams());

    counters.clear();

    requestMock = mock(UpdateRequest.class);

    addUpdateCommand = new AddUpdateCommand(req);
    addUpdateCommand.solrDoc = new SolrInputDocument();
    addUpdateCommand.solrDoc.addField("id", "test");

    nextProcessor = mock(UpdateRequestProcessor.class);

    IndexSchema schema = mock(IndexSchema.class);
    when(req.getSchema()).thenReturn(schema);
    uniqueKey = mock(SchemaField.class);
    when(uniqueKey.getName()).thenReturn("id");
    when(uniqueKey.stored()).thenReturn(true);
    when(schema.getUniqueKeyField()).thenReturn(uniqueKey);

    deleteUpdateCommand = new DeleteUpdateCommand(req);
    deleteUpdateCommand.query = "*:*";

    // set all flags to verify they are passed on
    commitUpdateCommand = new CommitUpdateCommand(req, true);
    commitUpdateCommand.prepareCommit = true;
    commitUpdateCommand.maxOptimizeSegments = 10;
    commitUpdateCommand.softCommit = true;
    commitUpdateCommand.expungeDeletes = true;
    commitUpdateCommand.openSearcher = true;
    commitUpdateCommand.waitSearcher = true;

    core = mock(SolrCore.class);
    when(core.getCoreAttributes()).thenReturn(Attributes.empty());

    producerMetrics =
        spy(
            new ProducerMetrics(mock(SolrMetricsContext.class), core) {
              Map<String, AttributedLongCounter> counterMap = new ConcurrentHashMap<>();

              AttributedLongCounter getMockCounter(String label) {
                return counterMap.computeIfAbsent(
                    label,
                    k -> {
                      AttributedLongCounter mockCounter = mock(AttributedLongCounter.class);
                      doAnswer(
                              inv -> {
                                counters
                                    .computeIfAbsent(k, k2 -> new AtomicLong())
                                    .addAndGet(inv.getArgument(0));
                                return null;
                              })
                          .when(mockCounter)
                          .add(anyLong());
                      doAnswer(
                              inv -> {
                                counters
                                    .computeIfAbsent(k, k2 -> new AtomicLong())
                                    .incrementAndGet();
                                return null;
                              })
                          .when(mockCounter)
                          .inc();
                      return mockCounter;
                    });
              }

              @Override
              public AttributedLongCounter getLocal() {
                return getMockCounter("local");
              }

              @Override
              public AttributedLongCounter getLocalError() {
                return getMockCounter("localError");
              }

              @Override
              public AttributedLongCounter getSubmitted() {
                return getMockCounter("submitted");
              }

              @Override
              public AttributedLongCounter getDocumentTooLarge() {
                return getMockCounter("documentTooLarge");
              }

              @Override
              public AttributedLongCounter getSubmitError() {
                return getMockCounter("submitError");
              }

              @Override
              public AttributedLongCounter getSubmittedAdd() {
                return getMockCounter("submittedAdd");
              }

              @Override
              public AttributedLongCounter getSubmittedAddError() {
                return getMockCounter("submittedAddError");
              }

              @Override
              public AttributedLongCounter getSubmittedDeleteById() {
                return getMockCounter("submittedDeleteById");
              }

              @Override
              public AttributedLongCounter getSubmittedDeleteByIdError() {
                return getMockCounter("submittedDeleteByIdError");
              }

              @Override
              public AttributedLongCounter getSubmittedDeleteByQuery() {
                return getMockCounter("submittedDeleteByQuery");
              }

              @Override
              public AttributedLongCounter getSubmittedDeleteByQueryError() {
                return getMockCounter("submittedDeleteByQueryError");
              }

              @Override
              public AttributedLongCounter getSubmittedCommit() {
                return getMockCounter("submittedCommit");
              }

              @Override
              public AttributedLongCounter getSubmittedCommitError() {
                return getMockCounter("submittedCommitError");
              }

              @Override
              public AttributedLongHistogram getDocumentSize() {
                return mock(AttributedLongHistogram.class);
              }
            });

    next = mock(UpdateRequestProcessor.class);
    requestMirroringHandler = mock(RequestMirroringHandler.class);
    processor =
        new MirroringUpdateProcessor(
            next,
            true,
            true,
            true,
            CrossDcConf.ExpandDbq.EXPAND,
            1000L,
            new ModifiableSolrParams(),
            DistributedUpdateProcessor.DistribPhase.NONE,
            requestMirroringHandler,
            producerMetrics) {
          @Override
          UpdateRequest createMirrorRequest() {
            return requestMock;
          }
        };
    CoreDescriptor coreDesc = mock(CoreDescriptor.class);
    cloudDesc = mock(CloudDescriptor.class);
    when(cloudDesc.getShardId()).thenReturn("shard1");
    CoreContainer coreContainer = mock(CoreContainer.class);
    ZkController zkController = mock(ZkController.class);
    ClusterState clusterState = mock(ClusterState.class);
    DocCollection docCollection = mock(DocCollection.class);
    DocRouter docRouter = mock(DocRouter.class);
    Slice slice = mock(Slice.class);
    when(slice.getName()).thenReturn("shard1");
    zkStateReader = mock(ZkStateReader.class);
    replica = mock(Replica.class);

    when(replica.getName()).thenReturn("replica1");
    when(zkStateReader.getLeaderRetry(any(), any())).thenReturn(replica);
    when(zkController.getZkStateReader()).thenReturn(zkStateReader);
    when(coreDesc.getCloudDescriptor()).thenReturn(cloudDesc);
    when(clusterState.getCollection(any())).thenReturn(docCollection);
    when(docCollection.getRouter()).thenReturn(docRouter);
    when(docRouter.getTargetSlice(any(), any(), any(), any(), any())).thenReturn(slice);
    when(docRouter.getSearchSlices(any(), any(), any())).thenReturn(List.of(slice));
    when(docCollection.getSlicesMap()).thenReturn(Map.of("shard1", slice));
    when(zkController.getClusterState()).thenReturn(clusterState);
    when(coreContainer.getZkController()).thenReturn(zkController);
    when(core.getCoreContainer()).thenReturn(coreContainer);
    when(core.getCoreDescriptor()).thenReturn(coreDesc);
    when(req.getCore()).thenReturn(core);
  }

  /**
   * Should process delete command and mirror the document when the distribPhase is NONE and
   * deleteById is false
   */
  @Test
  public void processDeleteWhenDistribPhaseIsNoneAndDeleteByIdIsFalse() {
    try {
      processor.processDelete(deleteUpdateCommand);
      verify(requestMirroringHandler, times(1)).mirror(requestMock);
      assertEquals(1, counters.get("local").get());
      assertEquals(1, counters.get("submitted").get());
      assertEquals(1, counters.get("submittedDeleteByQuery").get());
      assertNull(counters.get("submittedDeleteById"));
    } catch (Exception e) {
      fail("IOException should not be thrown");
    }
  }

  /**
   * Should process add command and mirror the document when the document size is within the limit
   * and the node is a leader
   */
  @Test
  public void processAddWhenDocSizeWithinLimitAndNodeIsLeader() {
    try {
      when(cloudDesc.getCoreNodeName()).thenReturn("replica1");
      processor.processAdd(addUpdateCommand);
      verify(requestMirroringHandler, times(1)).mirror(requestMock);
      assertEquals(1, counters.get("local").get());
      assertEquals(1, counters.get("submitted").get());
      assertEquals(1, counters.get("submittedAdd").get());
    } catch (IOException e) {
      fail("IOException should not be thrown");
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * Should process delete command and mirror the document when the node is a leader and deleteById
   * is true
   */
  @Test
  public void processDeleteWhenNodeIsLeaderAndDeleteByIdIsTrue() {
    try {
      when(cloudDesc.getCoreNodeName()).thenReturn("replica1");
      deleteUpdateCommand.setId("test");
      processor.processDelete(deleteUpdateCommand);
      verify(requestMirroringHandler, times(1)).mirror(requestMock);
      // this is somewhat counter-intuitive, but the deleteById is IGNORED when query is set.
      assertEquals(1, counters.get("local").get());
      assertEquals(1, counters.get("submitted").get());
      assertEquals(1, counters.get("submittedDeleteByQuery").get());
      assertNull(counters.get("submittedDeleteById"));
    } catch (Exception e) {
      fail("IOException should not be thrown");
    }
  }

  @Test
  public void processCommitOnlyAnotherShard() {
    try {
      // should skip if processing in other shard than the first
      when(cloudDesc.getShardId()).thenReturn("shard2");
      processor.processCommit(commitUpdateCommand);
      verify(next).processCommit(commitUpdateCommand);
      verify(requestMirroringHandler, times(0)).mirror(requestMock);
      assertEquals(1, counters.get("local").get());
      assertNull(counters.get("submitted"));
    } catch (Exception e) {
      fail("IOException should not be thrown: " + e);
    }
  }

  @Test
  public void processCommitOnlyNonLeader() {
    try {
      // should skip mirroring if processing on non-leader replica
      when(replica.getName()).thenReturn("foobar");
      when(cloudDesc.getCoreNodeName()).thenReturn("replica1");
      processor.processCommit(commitUpdateCommand);
      verify(next).processCommit(commitUpdateCommand);
      verify(requestMirroringHandler, times(0)).mirror(requestMock);
      assertEquals(1, counters.get("local").get());
      assertNull(counters.get("submitted"));
    } catch (Exception e) {
      fail("IOException should not be thrown: " + e);
    }
  }

  @Test
  public void processCommitOnlyLeader() {
    try {
      when(cloudDesc.getCoreNodeName()).thenReturn("replica1");
      // don't override createMirrorRequest, call actual method
      processor =
          new MirroringUpdateProcessor(
              next,
              true,
              true,
              true,
              CrossDcConf.ExpandDbq.EXPAND,
              1000L,
              new ModifiableSolrParams(),
              DistributedUpdateProcessor.DistribPhase.NONE,
              requestMirroringHandler,
              producerMetrics);
      ArgumentCaptor<UpdateRequest> captor = ArgumentCaptor.forClass(UpdateRequest.class);
      processor.processCommit(commitUpdateCommand);
      verify(next).processCommit(commitUpdateCommand);
      verify(requestMirroringHandler, times(1)).mirror(captor.capture());
      assertEquals(1, counters.get("local").get());
      assertEquals(1, counters.get("submitted").get());
      assertEquals(1, counters.get("submittedCommit").get());
      UpdateRequest req = captor.getValue();
      assertNotNull(req.getParams());
      SolrParams params = req.getParams();
      assertEquals("true", params.get(UpdateParams.COMMIT));
      assertEquals("true", params.get(UpdateParams.OPTIMIZE));
      assertEquals("true", params.get(UpdateParams.SOFT_COMMIT));
      assertEquals("true", params.get(UpdateParams.PREPARE_COMMIT));
      assertEquals("true", params.get(UpdateParams.WAIT_SEARCHER));
      assertEquals("true", params.get(UpdateParams.OPEN_SEARCHER));
      assertEquals("true", params.get(UpdateParams.EXPUNGE_DELETES));
      assertEquals("10", params.get(UpdateParams.MAX_OPTIMIZE_SEGMENTS));
    } catch (Exception e) {
      fail("Exception should not be thrown: " + e);
    }
  }

  @Test
  public void processCommitNoMirroring() {
    try {
      when(cloudDesc.getCoreNodeName()).thenReturn("replica1");
      // don't override createMirrorRequest, call actual method
      processor =
          new MirroringUpdateProcessor(
              next,
              true,
              true,
              false,
              CrossDcConf.ExpandDbq.EXPAND,
              1000L,
              new ModifiableSolrParams(),
              DistributedUpdateProcessor.DistribPhase.NONE,
              requestMirroringHandler,
              producerMetrics);
      processor.processCommit(commitUpdateCommand);
      verify(next).processCommit(commitUpdateCommand);
      verify(requestMirroringHandler, times(0)).mirror(requestMock);
      assertEquals(1, counters.get("local").get());
      assertNull(counters.get("submitted"));
    } catch (Exception e) {
      fail("Exception should not be thrown: " + e);
    }
  }

  @Test
  public void testProcessAddWithinLimit() throws Exception {
    when(cloudDesc.getCoreNodeName()).thenReturn("replica1");
    SolrInputDocument doc = new SolrInputDocument();
    doc.addField("id", "1");
    AddUpdateCommand cmd = new AddUpdateCommand(req);
    cmd.solrDoc = doc;
    cmd.commitWithin = 1000;
    cmd.overwrite = true;
    processor.processAdd(cmd);
    verify(next).processAdd(cmd);
    verify(requestMirroringHandler).mirror(requestMock);
    assertEquals(1, counters.get("local").get());
    assertEquals(1, counters.get("submitted").get());
    assertEquals(1, counters.get("submittedAdd").get());
  }

  @Test
  public void testProcessAddExceedsLimit() {
    AddUpdateCommand addUpdateCommand = new AddUpdateCommand(req);
    SolrInputDocument solrInputDocument = new SolrInputDocument();
    solrInputDocument.addField("id", "123");
    solrInputDocument.addField("large_field", "Test ".repeat(10000));
    addUpdateCommand.solrDoc = solrInputDocument;

    when(req.getCore()).thenReturn(core);
    CoreDescriptor coreDescriptor = mock(CoreDescriptor.class);
    when(core.getCoreDescriptor()).thenReturn(coreDescriptor);
    when(coreDescriptor.getCloudDescriptor()).thenReturn(mock(CloudDescriptor.class));
    CoreContainer coreContainer = mock(CoreContainer.class);
    when(core.getCoreContainer()).thenReturn(coreContainer);
    ZkController zkController = mock(ZkController.class);
    when(coreContainer.getZkController()).thenReturn(zkController);
    when(zkController.getClusterState()).thenReturn(mock(ClusterState.class));

    SolrParams mirrorParams = new ModifiableSolrParams();
    MirroringUpdateProcessor mirroringUpdateProcessorWithLimit =
        new MirroringUpdateProcessor(
            nextProcessor,
            true,
            false, // indexUnmirrorableDocs set to false
            true,
            CrossDcConf.ExpandDbq.EXPAND,
            50000,
            mirrorParams,
            DistributedUpdateProcessor.DistribPhase.NONE,
            requestMirroringHandler,
            producerMetrics);

    assertThrows(
        SolrException.class, () -> mirroringUpdateProcessorWithLimit.processAdd(addUpdateCommand));
    assertEquals(1, counters.get("documentTooLarge").get());
  }

  @Test
  public void testProcessAddLeader() throws Exception {
    when(cloudDesc.getCoreNodeName()).thenReturn("replica1");
    processor.processAdd(addUpdateCommand);
    verify(requestMirroringHandler, times(1)).mirror(any());
    assertEquals(1, counters.get("local").get());
    assertEquals(1, counters.get("submitted").get());
    assertEquals(1, counters.get("submittedAdd").get());
  }

  @Test
  public void testProcessAddNotLeader() throws Exception {
    when(cloudDesc.getCoreNodeName()).thenReturn("replica2");
    processor.processAdd(addUpdateCommand);
    verify(requestMirroringHandler, times(0)).mirror(any());
    assertEquals(1, counters.get("local").get());
    assertNull(counters.get("submitted"));
    assertNull(counters.get("submittedAdd"));
  }

  @Test
  public void testProcessDelete() throws Exception {
    when(cloudDesc.getCoreNodeName()).thenReturn("replica1");
    processor.processDelete(deleteUpdateCommand);
    verify(requestMirroringHandler, times(1)).mirror(any());
    assertEquals(1, counters.get("local").get());
    assertEquals(1, counters.get("submitted").get());
    assertEquals(1, counters.get("submittedDeleteByQuery").get());
  }

  @Test
  public void testExpandDbq() throws Exception {
    when(cloudDesc.getCoreNodeName()).thenReturn("replica1");
    deleteUpdateCommand.query = "id:test*";
    UpdateRequest updateRequest = new UpdateRequest();
    processor =
        new MirroringUpdateProcessor(
            next,
            true,
            true,
            true,
            CrossDcConf.ExpandDbq.NONE,
            1000L,
            new ModifiableSolrParams(),
            DistributedUpdateProcessor.DistribPhase.NONE,
            requestMirroringHandler,
            producerMetrics) {
          @Override
          UpdateRequest createMirrorRequest() {
            return updateRequest;
          }
        };

    processor.processDelete(deleteUpdateCommand);
    verify(requestMirroringHandler, times(1)).mirror(updateRequest);
    assertEquals("missing dbq", 1, updateRequest.getDeleteQuery().size());
    assertEquals("dbq value", "id:test*", updateRequest.getDeleteQuery().getFirst());
    // verify the metrics
    assertEquals(1, counters.get("local").get());
    assertEquals(1, counters.get("submittedDeleteByQuery").get());
    assertEquals(1, counters.get("submitted").get());
    // no expansion
    assertNull(counters.get("submittedDeleteById"));
  }

  @Test
  public void testProcessDBQResults() throws Exception {
    when(cloudDesc.getCoreNodeName()).thenReturn("replica1");
    SolrInputDocument doc = new SolrInputDocument();
    doc.addField("id", "test");
    addUpdateCommand.solrDoc = doc;
    processor.processAdd(addUpdateCommand);

    SolrQuery query = new SolrQuery();
    query.setQuery("id:*");
    query.setRows(1000);
    query.setSort("id", SolrQuery.ORDER.asc);

    processor.processDelete(deleteUpdateCommand);
    assertEquals(2, counters.get("local").get());
    assertEquals(2, counters.get("submitted").get());
    assertEquals(1, counters.get("submittedAdd").get());
    assertEquals(1, counters.get("submittedDeleteByQuery").get());
  }

  private MirroringUpdateProcessor processorInPhase(DistributedUpdateProcessor.DistribPhase phase) {
    return new MirroringUpdateProcessor(
        next,
        true,
        true,
        true,
        CrossDcConf.ExpandDbq.EXPAND,
        1000L,
        new ModifiableSolrParams(),
        phase,
        requestMirroringHandler,
        producerMetrics) {
      @Override
      UpdateRequest createMirrorRequest() {
        return requestMock;
      }
    };
  }

  @Test
  public void testAddToLeaderIsMirroredWithoutLeaderLookup() throws Exception {
    when(cloudDesc.getCoreNodeName()).thenReturn("not-the-leader");
    processorInPhase(DistributedUpdateProcessor.DistribPhase.TOLEADER).processAdd(addUpdateCommand);
    verify(requestMirroringHandler, times(1)).mirror(requestMock);
    verify(zkStateReader, never()).getLeaderRetry(any(), any());
  }

  @Test
  public void testAddFromLeaderIsNotMirrored() throws Exception {
    processorInPhase(DistributedUpdateProcessor.DistribPhase.FROMLEADER)
        .processAdd(addUpdateCommand);
    verify(requestMirroringHandler, never()).mirror(any());
  }

  @Test
  public void testAddReplayedFromLogIsMirroredByLeader() throws Exception {
    when(cloudDesc.getCoreNodeName()).thenReturn("replica1");
    addUpdateCommand.setFlags(UpdateCommand.REPLAY);
    processorInPhase(DistributedUpdateProcessor.DistribPhase.FROMLEADER)
        .processAdd(addUpdateCommand);
    verify(requestMirroringHandler, times(1)).mirror(requestMock);
  }

  @Test
  public void testAddReplayedFromLogIsNotMirroredByReplica() throws Exception {
    when(cloudDesc.getCoreNodeName()).thenReturn("not-the-leader");
    addUpdateCommand.setFlags(UpdateCommand.REPLAY);
    processorInPhase(DistributedUpdateProcessor.DistribPhase.FROMLEADER)
        .processAdd(addUpdateCommand);
    verify(requestMirroringHandler, never()).mirror(any());
  }

  @Test
  public void testExpandedDbqIsNotMirroredOnReplica() throws Exception {
    when(cloudDesc.getCoreNodeName()).thenReturn("replica1");
    deleteUpdateCommand.query = "id:test*";
    processorInPhase(DistributedUpdateProcessor.DistribPhase.FROMLEADER)
        .processDelete(deleteUpdateCommand);
    verify(next, times(1)).processDelete(deleteUpdateCommand);
    verify(requestMirroringHandler, never()).mirror(any());
  }

  @Test
  public void testExpandedDbqReplayedFromLogIsNotMirroredByReplica() throws Exception {
    when(cloudDesc.getCoreNodeName()).thenReturn("not-the-leader");
    deleteUpdateCommand.query = "id:test*";
    deleteUpdateCommand.setFlags(UpdateCommand.REPLAY);
    processorInPhase(DistributedUpdateProcessor.DistribPhase.FROMLEADER)
        .processDelete(deleteUpdateCommand);
    verify(next, times(1)).processDelete(deleteUpdateCommand);
    verify(requestMirroringHandler, never()).mirror(any());
  }

  @Test
  public void testDeleteByIdReplayedFromLogIsMirroredByLeader() throws Exception {
    when(cloudDesc.getCoreNodeName()).thenReturn("replica1");
    deleteUpdateCommand.setId("test");
    deleteUpdateCommand.query = null;
    deleteUpdateCommand.setFlags(UpdateCommand.REPLAY);
    processorInPhase(DistributedUpdateProcessor.DistribPhase.FROMLEADER)
        .processDelete(deleteUpdateCommand);
    verify(requestMirroringHandler, times(1)).mirror(requestMock);
  }

  @Test
  public void testDeleteByIdReplayedFromLogIsNotMirroredByReplica() throws Exception {
    when(cloudDesc.getCoreNodeName()).thenReturn("not-the-leader");
    deleteUpdateCommand.setId("test");
    deleteUpdateCommand.query = null;
    deleteUpdateCommand.setFlags(UpdateCommand.REPLAY);
    processorInPhase(DistributedUpdateProcessor.DistribPhase.FROMLEADER)
        .processDelete(deleteUpdateCommand);
    verify(next, times(1)).processDelete(deleteUpdateCommand);
    verify(requestMirroringHandler, never()).mirror(any());
  }

  @Test
  public void testExpandedDbqIsNotMirroredByNodeThatOnlyForwardsIt() throws Exception {
    when(cloudDesc.getCoreNodeName()).thenReturn("not-the-leader");
    deleteUpdateCommand.query = "id:test*";
    processorInPhase(DistributedUpdateProcessor.DistribPhase.NONE)
        .processDelete(deleteUpdateCommand);
    verify(next, times(1)).processDelete(deleteUpdateCommand);
    verify(requestMirroringHandler, never()).mirror(any());
    assertNull(counters.get("submitted"));
  }

  @Test
  public void testDbqKeepingDescendantsIsMirroredAsIsByNodeThatReceivesIt() throws Exception {
    when(cloudDesc.getCoreNodeName()).thenReturn("not-the-leader");
    deleteUpdateCommand.query = "{!lucene withDescendants=false}id:test*";
    processorInPhase(DistributedUpdateProcessor.DistribPhase.NONE)
        .processDelete(deleteUpdateCommand);
    verify(next, times(1)).processDelete(deleteUpdateCommand);
    verify(requestMock, times(1)).deleteByQuery(deleteUpdateCommand.query);
    verify(requestMirroringHandler, times(1)).mirror(requestMock);
    assertEquals(1, counters.get("submittedDeleteByQuery").get());
  }

  @Test
  public void testDbqKeepingDescendantsIsNotExpandedByLeader() throws Exception {
    when(cloudDesc.getCoreNodeName()).thenReturn("replica1");
    deleteUpdateCommand.query = "{!lucene withDescendants=$wd}id:test*";
    when(req.getParams()).thenReturn(new ModifiableSolrParams().set("wd", "false"));
    processorInPhase(DistributedUpdateProcessor.DistribPhase.TOLEADER)
        .processDelete(deleteUpdateCommand);
    verify(next, times(1)).processDelete(deleteUpdateCommand);
    verify(requestMirroringHandler, never()).mirror(any());
  }

  @Test
  public void testDbqIsMirroredAsIsWhenTheUniqueKeyCantBeRead() throws Exception {
    when(cloudDesc.getCoreNodeName()).thenReturn("not-the-leader");
    when(uniqueKey.stored()).thenReturn(false);
    when(uniqueKey.hasDocValues()).thenReturn(false);
    deleteUpdateCommand.query = "id:test*";
    processorInPhase(DistributedUpdateProcessor.DistribPhase.NONE)
        .processDelete(deleteUpdateCommand);
    verify(next, times(1)).processDelete(deleteUpdateCommand);
    verify(requestMock, times(1)).deleteByQuery(deleteUpdateCommand.query);
    verify(requestMirroringHandler, times(1)).mirror(requestMock);
  }

  @Test
  public void testDbqIsExpandedWhenTheUniqueKeyHasOnlyDocValues() throws Exception {
    when(cloudDesc.getCoreNodeName()).thenReturn("not-the-leader");
    when(uniqueKey.stored()).thenReturn(false);
    when(uniqueKey.hasDocValues()).thenReturn(true);
    deleteUpdateCommand.query = "id:test*";
    processorInPhase(DistributedUpdateProcessor.DistribPhase.NONE)
        .processDelete(deleteUpdateCommand);
    verify(next, times(1)).processDelete(deleteUpdateCommand);
    verify(requestMirroringHandler, never()).mirror(any());
  }

  @Test
  public void testEstimateObjectSize() {
    assertEquals(0, estimate(null));
    assertEquals(6, estimate("abc"));
    assertEquals(16, estimate("abcdefgh"));
    List<String> keys = List.of("int", "long", "double", "float", "str");
    assertEquals(42, estimate(keys));
    List<Object> values = List.of(12, 5L, 12.0, 5.0, "duck");
    assertEquals(8, estimate(values));

    Map<String, Object> map = new HashMap<>();
    map.put("int", 12);
    map.put("long", 5L);
    map.put("double", 12.0);
    map.put("float", 5.0f);
    map.put("str", "duck");
    map.put("short", null);
    assertEquals(60, estimate(map));

    SolrInputDocument document = new SolrInputDocument();
    for (Map.Entry<String, Object> entry : map.entrySet()) {
      document.addField(entry.getKey(), entry.getValue());
    }
    assertEquals(MirroringUpdateProcessor.ObjectSizeEstimator.estimate(document), estimate(map));

    SolrInputDocument childDocument = new SolrInputDocument();
    for (Map.Entry<String, Object> entry : map.entrySet()) {
      childDocument.addField(entry.getKey(), entry.getValue());
    }
    document.addChildDocument(childDocument);
    assertEquals(
        MirroringUpdateProcessor.ObjectSizeEstimator.estimate(document), estimate(map) * 2);
  }

  @Test
  public void testFinish() throws IOException {
    processor.finish();
  }
}
