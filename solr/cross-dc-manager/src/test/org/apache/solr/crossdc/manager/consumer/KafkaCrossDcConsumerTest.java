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
package org.apache.solr.crossdc.manager.consumer;

import static org.apache.solr.SolrTestCaseJ4.assumeWorkingMockito;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyList;
import static org.mockito.Mockito.argThat;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.solr.client.solrj.impl.CloudSolrClient;
import org.apache.solr.client.solrj.impl.ClusterStateProvider;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.UpdateRequest;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.params.CollectionParams;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.common.util.ExecutorUtil;
import org.apache.solr.common.util.SolrNamedThreadFactory;
import org.apache.solr.common.util.Utils;
import org.apache.solr.crossdc.common.CrossDcConf;
import org.apache.solr.crossdc.common.IQueueHandler;
import org.apache.solr.crossdc.common.KafkaCrossDcConf;
import org.apache.solr.crossdc.common.KafkaMirroringSink;
import org.apache.solr.crossdc.common.MirroredSolrRequest;
import org.apache.solr.crossdc.manager.CrossDcMockUtils;
import org.apache.solr.crossdc.manager.messageprocessor.SolrMessageProcessor;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.InOrder;

@SuppressWarnings("unchecked")
public class KafkaCrossDcConsumerTest {

  private KafkaCrossDcConsumer kafkaCrossDcConsumer;
  private KafkaConsumer<String, MirroredSolrRequest<?>> kafkaConsumerMock;
  private CloudSolrClient solrClientMock;
  private KafkaMirroringSink kafkaMirroringSinkMock;
  private ClusterStateProvider clusterStateProviderMock;
  private KafkaCrossDcConsumer.SolrClientSupplier supplier;
  private AtomicInteger solrClientCounter = new AtomicInteger(0);
  private boolean clusterStateProviderIsClosed = false;

  private SolrMessageProcessor messageProcessorMock;

  private KafkaCrossDcConf conf;

  @BeforeClass
  public static void ensureWorkingMockito() {
    assumeWorkingMockito();
  }

  @Before
  public void setUp() {
    kafkaConsumerMock = mock(KafkaConsumer.class);
    solrClientMock = CrossDcMockUtils.mockCloudSolrClientWithClusterStateProvider();
    clusterStateProviderMock = solrClientMock.getClusterStateProvider();
    doAnswer(inv -> clusterStateProviderIsClosed).when(clusterStateProviderMock).isClosed();
    kafkaMirroringSinkMock = mock(KafkaMirroringSink.class);
    messageProcessorMock = mock(SolrMessageProcessor.class);
    conf = testCrossDCConf();
    supplier =
        new KafkaCrossDcConsumer.SolrClientSupplier(null) {
          @Override
          protected CloudSolrClient createSolrClient() {
            solrClientCounter.incrementAndGet();
            return solrClientMock;
          }
        };

    // Set necessary configurations

    kafkaCrossDcConsumer =
        new KafkaCrossDcConsumer(conf, ConsumerMetrics.NOOP, new CountDownLatch(0)) {
          @Override
          public KafkaConsumer<String, MirroredSolrRequest<?>> createKafkaConsumer(
              Properties properties) {
            return kafkaConsumerMock;
          }

          @Override
          public SolrMessageProcessor createSolrMessageProcessor() {
            return messageProcessorMock;
          }

          @Override
          protected SolrClientSupplier createSolrClientSupplier(KafkaCrossDcConf conf) {
            return supplier;
          }

          @Override
          protected KafkaMirroringSink createKafkaMirroringSink(KafkaCrossDcConf conf) {
            return kafkaMirroringSinkMock;
          }
        };
  }

  private static KafkaCrossDcConf testCrossDCConf(String... keyValues) {
    Map<String, Object> config = new HashMap<>();
    config.put(KafkaCrossDcConf.TOPIC_NAME, "topic1");
    config.put(KafkaCrossDcConf.BOOTSTRAP_SERVERS, "localhost:9092");
    if (keyValues != null) {
      for (int i = 0; i < keyValues.length; i += 2) {
        config.put(keyValues[i], keyValues[i + 1]);
      }
    }
    return new KafkaCrossDcConf(config);
  }

  @After
  public void tearDown() {
    kafkaCrossDcConsumer.shutdown();
  }

  /** Should create a KafkaCrossDcConsumer with the given configuration and startLatch */
  @Test
  public void kafkaCrossDcConsumerCreationWithConfigurationAndStartLatch() {
    CountDownLatch startLatch = new CountDownLatch(1);
    KafkaConsumer<String, MirroredSolrRequest<?>> mockConsumer = mock(KafkaConsumer.class);
    KafkaCrossDcConsumer kafkaCrossDcConsumer =
        spy(
            new KafkaCrossDcConsumer(conf, ConsumerMetrics.NOOP, startLatch) {
              @Override
              public KafkaConsumer<String, MirroredSolrRequest<?>> createKafkaConsumer(
                  Properties properties) {
                return mockConsumer;
              }

              @Override
              public SolrMessageProcessor createSolrMessageProcessor() {
                return messageProcessorMock;
              }

              @Override
              protected KafkaMirroringSink createKafkaMirroringSink(KafkaCrossDcConf conf) {
                return kafkaMirroringSinkMock;
              }
            });

    assertNotNull(kafkaCrossDcConsumer);
    assertEquals(1, startLatch.getCount());
  }

  @Test
  public void testSolrClientSupplier() {
    supplier.get();
    assertEquals(1, solrClientCounter.get());
    clusterStateProviderIsClosed = true;
    supplier.get();
    assertEquals(2, solrClientCounter.get());
  }

  @Test
  public void testRunAndShutdown() throws Exception {
    // Define the expected behavior of the mocks and set up the test scenario

    // Use a CountDownLatch to wait for the KafkaConsumer.subscribe method to be called
    CountDownLatch subscribeLatch = new CountDownLatch(1);
    doAnswer(
            invocation -> {
              subscribeLatch.countDown();
              return null;
            })
        .when(kafkaConsumerMock)
        .subscribe(anyList());

    when(kafkaConsumerMock.poll(any())).thenReturn(new ConsumerRecords<>(Map.of(), Map.of()));

    ExecutorService consumerThreadExecutor =
        ExecutorUtil.newMDCAwareSingleThreadExecutor(new SolrNamedThreadFactory("CrossDCConsumer"));

    // Run the test
    consumerThreadExecutor.submit(kafkaCrossDcConsumer);

    // Wait for the KafkaConsumer.subscribe method to be called
    assertTrue(subscribeLatch.await(10, TimeUnit.SECONDS));

    // Run the shutdown method
    kafkaCrossDcConsumer.shutdown();

    // Verify that the consumer was subscribed with the correct topic names
    verify(kafkaConsumerMock).subscribe(anyList());

    // Verify that the appropriate methods were called on the mocks
    verify(kafkaConsumerMock).wakeup();

    consumerThreadExecutor.shutdown();
    consumerThreadExecutor.awaitTermination(10, TimeUnit.SECONDS);
  }

  @Test
  public void testHandleFailedResubmit() throws Exception {
    KafkaConsumer<String, MirroredSolrRequest<?>> mockConsumer = mock(KafkaConsumer.class);
    KafkaCrossDcConsumer consumer = createCrossDcConsumerSpy(mockConsumer);

    doNothing()
        .when(consumer)
        .sendBatch(
            any(UpdateRequest.class),
            eq(MirroredSolrRequest.Type.UPDATE),
            any(ConsumerRecord.class),
            any(PartitionManager.WorkUnit.class));

    // Set up the SolrMessageProcessor mock
    MirroredSolrRequest<?> request = new MirroredSolrRequest<>(new UpdateRequest());
    IQueueHandler.Result<MirroredSolrRequest<?>> failedResubmitResult =
        new IQueueHandler.Result<>(IQueueHandler.ResultStatus.FAILED_RESUBMIT, null, request);

    // Mock the KafkaMirroringSink
    KafkaMirroringSink mockKafkaMirroringSink = mock(KafkaMirroringSink.class);
    doNothing().when(mockKafkaMirroringSink).submit(any(MirroredSolrRequest.class));
    consumer.kafkaMirroringSink = mockKafkaMirroringSink;

    // Call the method to test
    consumer.processResult(MirroredSolrRequest.Type.UPDATE, failedResubmitResult);

    // Verify that the KafkaMirroringSink.submit() method was called
    verify(consumer.kafkaMirroringSink, times(1)).submit(request);
  }

  @Test
  public void testCreateKafkaCrossDcConsumer() {
    KafkaConsumer<String, MirroredSolrRequest<?>> mockConsumer = mock(KafkaConsumer.class);
    KafkaCrossDcConsumer consumer = createCrossDcConsumerSpy(mockConsumer);

    assertNotNull(consumer);
  }

  @Test
  public void testHandleValidMirroredSolrRequest() {
    KafkaConsumer<String, MirroredSolrRequest<?>> mockConsumer = mock(KafkaConsumer.class);
    KafkaCrossDcConsumer spyConsumer = createCrossDcConsumerSpy(mockConsumer);
    doReturn(new IQueueHandler.Result<>(IQueueHandler.ResultStatus.HANDLED, null))
        .when(messageProcessorMock)
        .handleItem(any());
    SolrInputDocument doc = new SolrInputDocument();
    doc.addField("id", "1");
    UpdateRequest validRequest = new UpdateRequest();
    validRequest.add(doc);
    validRequest.getParams().set("commit", true);
    // Create a valid MirroredSolrRequest
    ConsumerRecord<String, MirroredSolrRequest<?>> record =
        new ConsumerRecord<>("test-topic", 0, 0, "key", new MirroredSolrRequest<>(validRequest));
    ConsumerRecords<String, MirroredSolrRequest<?>> records =
        new ConsumerRecords<>(
            Map.of(new TopicPartition("test-topic", 0), List.of(record)), Map.of());

    when(mockConsumer.poll(any())).thenReturn(records).thenThrow(new WakeupException());

    spyConsumer.run();

    // Verify that the valid MirroredSolrRequest was processed.
    verify(spyConsumer, times(1))
        .sendBatch(
            argThat(
                solrRequest -> {
                  // Check if the UpdateRequest has the same content as the original validRequest
                  return ((UpdateRequest) solrRequest)
                          .getDocuments()
                          .equals(validRequest.getDocuments())
                      && solrRequest.getParams().equals(validRequest.getParams());
                }),
            eq(MirroredSolrRequest.Type.UPDATE),
            eq(record),
            any());
  }

  @Test
  public void testHandleValidAdminRequest() {
    KafkaConsumer<String, MirroredSolrRequest<?>> mockConsumer = mock(KafkaConsumer.class);
    KafkaCrossDcConsumer spyConsumer = createCrossDcConsumerSpy(mockConsumer);
    doReturn(new IQueueHandler.Result<>(IQueueHandler.ResultStatus.HANDLED, null))
        .when(messageProcessorMock)
        .handleItem(any());
    CollectionAdminRequest.Create create =
        CollectionAdminRequest.createCollection("test", "testConfig", 2, 2);

    ConsumerRecord<String, MirroredSolrRequest<?>> record1 =
        new ConsumerRecord<>(
            "test-topic",
            0,
            0,
            "key1",
            new MirroredSolrRequest<>(MirroredSolrRequest.Type.ADMIN, create));
    ConsumerRecord<String, MirroredSolrRequest<?>> record2 =
        new ConsumerRecord<>(
            "test-topic",
            0,
            1,
            "key2",
            new MirroredSolrRequest<>(MirroredSolrRequest.Type.UPDATE, new UpdateRequest()));
    ConsumerRecords<String, MirroredSolrRequest<?>> records =
        new ConsumerRecords<>(
            Map.of(new TopicPartition("test-topic", 0), List.of(record1, record2)), Map.of());

    when(mockConsumer.poll(any())).thenReturn(records).thenThrow(new WakeupException());

    spyConsumer.run();

    // Verify that the valid MirroredSolrRequest was processed.
    verify(spyConsumer, times(1))
        .sendBatch(
            argThat(
                solrRequest -> {
                  // Check if the SolrRequest has the same content as the original validRequest
                  return solrRequest.getParams().equals(create.getParams());
                }),
            eq(MirroredSolrRequest.Type.ADMIN),
            eq(record1),
            any());
    verify(spyConsumer, times(1))
        .sendBatch(any(), eq(MirroredSolrRequest.Type.UPDATE), eq(record2), any());
  }

  @Test
  public void testCollapseUpdatesNONE() {
    int NUM_REQS = 100;
    doTestCollapseUpdates(CrossDcConf.CollapseUpdates.NONE, 500, NUM_REQS, NUM_REQS, 0);
  }

  @Test
  public void testCollapseUpdatesALL() {
    int NUM_REQS = 100;
    doTestCollapseUpdates(CrossDcConf.CollapseUpdates.ALL, 500, NUM_REQS, 1, 5);
  }

  @Test
  public void testCollapseUpdatesALLMaxCollapse() {
    int NUM_REQS = 100;
    doTestCollapseUpdates(CrossDcConf.CollapseUpdates.ALL, 50, NUM_REQS, 2, 5);
  }

  @Test
  public void testCollapseUpdatesPARTIAL() {
    int NUM_REQS = 100;
    doTestCollapseUpdates(CrossDcConf.CollapseUpdates.PARTIAL, 500, NUM_REQS, 10, 5);
  }

  private void doTestCollapseUpdates(
      CrossDcConf.CollapseUpdates collapseUpdates,
      int maxCollapseRecords,
      int inputReqs,
      int outputReqs,
      int reqsWithDeletes) {
    KafkaConsumer<String, MirroredSolrRequest<?>> mockConsumer = mock(KafkaConsumer.class);
    // override
    conf =
        testCrossDCConf(
            CrossDcConf.COLLAPSE_UPDATES, collapseUpdates.name(),
            CrossDcConf.MAX_COLLAPSE_RECORDS, String.valueOf(maxCollapseRecords));
    KafkaCrossDcConsumer spyConsumer = createCrossDcConsumerSpy(mockConsumer);
    doReturn(new IQueueHandler.Result<>(IQueueHandler.ResultStatus.HANDLED, null))
        .when(messageProcessorMock)
        .handleItem(any());
    List<ConsumerRecord<String, MirroredSolrRequest<?>>> records = new ArrayList<>();
    for (int i = 0; i < inputReqs; i++) {
      SolrInputDocument doc = new SolrInputDocument();
      doc.addField("id", "id-" + i);
      UpdateRequest validRequest = new UpdateRequest();
      validRequest.add(doc);
      if ((i % 3) == 0 && reqsWithDeletes > 0) {
        validRequest.deleteById("fakeId-" + i);
        reqsWithDeletes--;
      }
      // Create a valid MirroredSolrRequest
      ConsumerRecord<String, MirroredSolrRequest<?>> record =
          new ConsumerRecord<>("test-topic", 0, i, "key", new MirroredSolrRequest<>(validRequest));
      records.add(record);
    }
    ConsumerRecords<String, MirroredSolrRequest<?>> consumerRecords =
        new ConsumerRecords<>(Map.of(new TopicPartition("test-topic", 0), records), Map.of());

    when(mockConsumer.poll(any())).thenReturn(consumerRecords).thenThrow(new WakeupException());

    spyConsumer.run();

    // Verify that the valid MirroredSolrRequest was processed.
    verify(spyConsumer, times(outputReqs))
        .sendBatch(any(), eq(MirroredSolrRequest.Type.UPDATE), any(), any());
  }

  /**
   * When a record's differing params force a flush of the batch collapsed so far, the flush must be
   * attributed to the last record actually merged into that batch, not to the record that merely
   * triggered the flush.
   */
  @Test
  public void testFlushedBatchLastRecord() {
    KafkaConsumer<String, MirroredSolrRequest<?>> mockConsumer = mock(KafkaConsumer.class);
    KafkaCrossDcConsumer spyConsumer = createCrossDcConsumerSpy(mockConsumer);
    doReturn(new IQueueHandler.Result<>(IQueueHandler.ResultStatus.HANDLED, null))
        .when(messageProcessorMock)
        .handleItem(any());

    UpdateRequest batchRequest1 = new UpdateRequest();
    SolrInputDocument doc1 = new SolrInputDocument();
    doc1.addField("id", "1");
    batchRequest1.add(doc1);

    UpdateRequest batchRequest2 = new UpdateRequest();
    SolrInputDocument doc2 = new SolrInputDocument();
    doc2.addField("id", "2");
    batchRequest2.add(doc2);

    // different params from the first two records, so it can't collapse with them and instead
    // forces a flush of the batch they collapsed into
    UpdateRequest differentParamsRequest = new UpdateRequest();
    SolrInputDocument doc3 = new SolrInputDocument();
    doc3.addField("id", "3");
    differentParamsRequest.add(doc3);
    differentParamsRequest.getParams().set("some.param", "different");

    ConsumerRecord<String, MirroredSolrRequest<?>> record1 =
        new ConsumerRecord<>("test-topic", 0, 0, "key1", new MirroredSolrRequest<>(batchRequest1));
    ConsumerRecord<String, MirroredSolrRequest<?>> record2 =
        new ConsumerRecord<>("test-topic", 0, 1, "key1", new MirroredSolrRequest<>(batchRequest2));
    ConsumerRecord<String, MirroredSolrRequest<?>> record3 =
        new ConsumerRecord<>(
            "test-topic", 0, 2, "key3", new MirroredSolrRequest<>(differentParamsRequest));

    ConsumerRecords<String, MirroredSolrRequest<?>> records =
        new ConsumerRecords<>(
            Map.of(new TopicPartition("test-topic", 0), List.of(record1, record2, record3)),
            Map.of());

    when(mockConsumer.poll(any())).thenReturn(records).thenThrow(new WakeupException());

    spyConsumer.run();

    // record1 and record2 collapsed into one batch; that batch's flush must be attributed to
    // record2 (its last record), never to record3 (which only triggered the flush)
    verify(spyConsumer, times(1))
        .sendBatch(any(), eq(MirroredSolrRequest.Type.UPDATE), eq(record2), any());
    // record3 starts (and, at end of loop, flushes) its own batch
    verify(spyConsumer, times(1))
        .sendBatch(any(), eq(MirroredSolrRequest.Type.UPDATE), eq(record3), any());
  }

  /**
   * Batches of one collection must reach the target in offset order even though the add batches are
   * slower than the delete batches and there are several worker threads.
   */
  @Test
  public void testBatchesOfOneCollectionAreHandledInOrder() throws Exception {
    KafkaConsumer<String, MirroredSolrRequest<?>> mockConsumer = mock(KafkaConsumer.class);
    conf = testCrossDCConf(KafkaCrossDcConf.CONSUMER_PROCESSING_THREADS, "5");
    KafkaCrossDcConsumer spyConsumer = createCrossDcConsumerSpy(mockConsumer);

    final List<String> handled = Collections.synchronizedList(new ArrayList<>());
    final CountDownLatch allHandled = new CountDownLatch(6);
    doAnswer(
            inv -> {
              UpdateRequest ureq =
                  (UpdateRequest) ((MirroredSolrRequest<?>) inv.getArgument(0)).getSolrRequest();
              if (ureq.getDocuments() != null) {
                // adds are slow, so that they would finish after the deletes behind them
                Thread.sleep(100);
                handled.add("add:" + ureq.getDocuments().get(0).getFieldValue("id"));
              } else if (ureq.getDeleteById() != null) {
                handled.add("del:" + ureq.getDeleteById().get(0));
              } else {
                handled.add("dbq:" + ureq.getDeleteQuery().get(0));
              }
              allHandled.countDown();
              return new IQueueHandler.Result<>(IQueueHandler.ResultStatus.HANDLED, null);
            })
        .when(messageProcessorMock)
        .handleItem(any());

    UpdateRequest add1 = new UpdateRequest().add(doc("1"));
    UpdateRequest del1 = new UpdateRequest().deleteById("1");
    UpdateRequest add2 = new UpdateRequest().add(doc("2"));
    UpdateRequest dbq = new UpdateRequest().deleteByQuery("id:2");
    UpdateRequest add3 = new UpdateRequest().add(doc("3"));
    UpdateRequest del3 = new UpdateRequest().deleteById("3");
    List<ConsumerRecord<String, MirroredSolrRequest<?>>> records = new ArrayList<>();
    for (UpdateRequest req : List.of(add1, del1, add2, dbq, add3, del3)) {
      records.add(
          new ConsumerRecord<>(
              "test-topic", 0, records.size(), "coll1", new MirroredSolrRequest<>(req)));
    }
    ConsumerRecords<String, MirroredSolrRequest<?>> consumerRecords =
        new ConsumerRecords<>(Map.of(new TopicPartition("test-topic", 0), records), Map.of());
    when(mockConsumer.poll(any())).thenReturn(consumerRecords).thenThrow(new WakeupException());

    spyConsumer.run();

    assertTrue(allHandled.await(30, TimeUnit.SECONDS));
    assertEquals(
        List.of("add:1", "del:1", "add:2", "dbq:id:2", "add:3", "del:3"), new ArrayList<>(handled));
    spyConsumer.shutdown();
  }

  /**
   * Collections API requests and updates of a collection are applied in offset order when their
   * record keys come from the producer, even though the admin requests name the collection with
   * {@code name} and the slow requests would otherwise be overtaken.
   */
  @Test
  public void testAdminRequestsAndUpdatesOfOneCollectionAreHandledInOrder() throws Exception {
    KafkaConsumer<String, MirroredSolrRequest<?>> mockConsumer = mock(KafkaConsumer.class);
    conf = testCrossDCConf(KafkaCrossDcConf.CONSUMER_PROCESSING_THREADS, "5");
    KafkaCrossDcConsumer spyConsumer = createCrossDcConsumerSpy(mockConsumer);

    final List<String> handled = Collections.synchronizedList(new ArrayList<>());
    final CountDownLatch allHandled = new CountDownLatch(4);
    doAnswer(
            inv -> {
              MirroredSolrRequest<?> mirrored = inv.getArgument(0);
              final String name;
              if (mirrored.getType() == MirroredSolrRequest.Type.ADMIN) {
                name = mirrored.getSolrRequest().getParams().get("action");
              } else {
                name =
                    "add:"
                        + ((UpdateRequest) mirrored.getSolrRequest())
                            .getDocuments()
                            .get(0)
                            .getFieldValue("id");
              }
              // the first request of each kind is slow, so that the next one would overtake it
              if (name.equals("add:0") || name.equals("CREATE")) {
                Thread.sleep(100);
              }
              handled.add(name);
              allHandled.countDown();
              return new IQueueHandler.Result<>(IQueueHandler.ResultStatus.HANDLED, null);
            })
        .when(messageProcessorMock)
        .handleItem(any());

    List<MirroredSolrRequest<?>> requests =
        List.of(
            mirroredUpdate("coll1", doc("0")),
            mirroredAdmin(CollectionAdminRequest.deleteCollection("coll1")),
            mirroredAdmin(CollectionAdminRequest.createCollection("coll1", "conf1", 1, 1)),
            mirroredUpdate("coll1", doc("1")));
    List<ConsumerRecord<String, MirroredSolrRequest<?>>> records = new ArrayList<>();
    for (MirroredSolrRequest<?> request : requests) {
      records.add(
          new ConsumerRecord<>(
              "test-topic", 0, records.size(), KafkaMirroringSink.recordKey(request), request));
    }
    ConsumerRecords<String, MirroredSolrRequest<?>> consumerRecords =
        new ConsumerRecords<>(Map.of(new TopicPartition("test-topic", 0), records), Map.of());
    when(mockConsumer.poll(any())).thenReturn(consumerRecords).thenThrow(new WakeupException());

    spyConsumer.run();

    assertTrue(allHandled.await(30, TimeUnit.SECONDS));
    assertEquals(List.of("add:0", "DELETE", "CREATE", "add:1"), new ArrayList<>(handled));
    spyConsumer.shutdown();
  }

  /**
   * After a batch of a collection fails, later batches of that collection are not applied, even
   * when the failure is not yet noticed because an earlier batch of another collection is still
   * running.
   */
  @Test
  public void testLaterBatchesOfFailedCollectionAreNotApplied() throws Exception {
    KafkaConsumer<String, MirroredSolrRequest<?>> mockConsumer = mock(KafkaConsumer.class);
    conf = testCrossDCConf(KafkaCrossDcConf.CONSUMER_PROCESSING_THREADS, "5");
    KafkaCrossDcConsumer spyConsumer = createCrossDcConsumerSpy(mockConsumer);

    final CountDownLatch releaseSlow = new CountDownLatch(1);
    final CountDownLatch failed = new CountDownLatch(1);
    final List<String> handled = Collections.synchronizedList(new ArrayList<>());
    doAnswer(
            inv -> {
              UpdateRequest ureq =
                  (UpdateRequest) ((MirroredSolrRequest<?>) inv.getArgument(0)).getSolrRequest();
              String id = "add:" + ureq.getDocuments().get(0).getFieldValue("id");
              if (id.equals("add:0")) {
                assertTrue(releaseSlow.await(30, TimeUnit.SECONDS));
              } else if (id.equals("add:1")) {
                failed.countDown();
                throw new RuntimeException("boom");
              }
              handled.add(id);
              return new IQueueHandler.Result<>(IQueueHandler.ResultStatus.HANDLED, null);
            })
        .when(messageProcessorMock)
        .handleItem(any());

    // coll2 is slow, so the coll1 failure behind it is not noticed by the offset check
    List<MirroredSolrRequest<?>> requests =
        List.of(
            mirroredUpdate("coll2", doc("0")),
            mirroredUpdate("coll1", doc("1")),
            mirroredUpdate("coll1", doc("2")));
    List<ConsumerRecords<String, MirroredSolrRequest<?>>> polls = new ArrayList<>();
    for (MirroredSolrRequest<?> request : requests) {
      ConsumerRecord<String, MirroredSolrRequest<?>> record =
          new ConsumerRecord<>(
              "test-topic", 0, polls.size(), KafkaMirroringSink.recordKey(request), request);
      polls.add(
          new ConsumerRecords<>(
              Map.of(new TopicPartition("test-topic", 0), List.of(record)), Map.of()));
    }
    when(mockConsumer.poll(any()))
        .thenReturn(polls.get(0))
        .thenReturn(polls.get(1))
        .thenAnswer(
            inv -> {
              // let the failed drain of coll1 finish, so the next batch would start a new one
              assertTrue(failed.await(30, TimeUnit.SECONDS));
              Thread.sleep(100);
              return polls.get(2);
            })
        .thenAnswer(
            inv -> {
              releaseSlow.countDown();
              throw new WakeupException();
            });

    spyConsumer.run();
    spyConsumer.shutdown();

    assertEquals(List.of("add:0"), new ArrayList<>(handled));
  }

  /** An admin request must not overtake the updates that precede it, including a pending batch. */
  @Test
  public void testPendingUpdatesFlushedBeforeAdminRequest() {
    KafkaConsumer<String, MirroredSolrRequest<?>> mockConsumer = mock(KafkaConsumer.class);
    KafkaCrossDcConsumer spyConsumer = createCrossDcConsumerSpy(mockConsumer);
    doReturn(new IQueueHandler.Result<>(IQueueHandler.ResultStatus.HANDLED, null))
        .when(messageProcessorMock)
        .handleItem(any());

    MirroredSolrRequest<?> updateRequest = mirroredUpdate("coll1", doc("1"));
    ConsumerRecord<String, MirroredSolrRequest<?>> update =
        new ConsumerRecord<>(
            "test-topic", 0, 0, KafkaMirroringSink.recordKey(updateRequest), updateRequest);
    MirroredSolrRequest<?> adminRequest =
        mirroredAdmin(CollectionAdminRequest.reloadCollection("coll1"));
    ConsumerRecord<String, MirroredSolrRequest<?>> admin =
        new ConsumerRecord<>(
            "test-topic", 0, 1, KafkaMirroringSink.recordKey(adminRequest), adminRequest);
    ConsumerRecords<String, MirroredSolrRequest<?>> records =
        new ConsumerRecords<>(
            Map.of(new TopicPartition("test-topic", 0), List.of(update, admin)), Map.of());
    when(mockConsumer.poll(any())).thenReturn(records).thenThrow(new WakeupException());

    spyConsumer.run();

    InOrder inOrder = inOrder(spyConsumer);
    inOrder
        .verify(spyConsumer)
        .sendBatch(any(), eq(MirroredSolrRequest.Type.UPDATE), eq(update), any());
    inOrder
        .verify(spyConsumer)
        .sendBatch(any(), eq(MirroredSolrRequest.Type.ADMIN), eq(admin), any());
  }

  /** An update as the producer mirrors it, with the target collection in its params. */
  private static MirroredSolrRequest<?> mirroredUpdate(String collection, SolrInputDocument doc) {
    UpdateRequest update = new UpdateRequest().add(doc);
    ModifiableSolrParams params = new ModifiableSolrParams();
    params.set("collection", collection);
    update.setParams(params);
    return new MirroredSolrRequest<>(update);
  }

  /** A Collections API request as the producer mirrors it. */
  private static MirroredSolrRequest<?> mirroredAdmin(CollectionAdminRequest<?> request) {
    SolrParams params = request.getParams();
    return new MirroredSolrRequest<>(
        MirroredSolrRequest.Type.ADMIN,
        new MirroredSolrRequest.MirroredAdminRequest(
            CollectionParams.CollectionAction.get(params.get("action")),
            ModifiableSolrParams.of(params)));
  }

  private static SolrInputDocument doc(String id) {
    SolrInputDocument doc = new SolrInputDocument();
    doc.addField("id", id);
    return doc;
  }

  /** Records of different keys (collections) are never collapsed into the same batch. */
  @Test
  public void testBatchesSplitOnRecordKey() {
    KafkaConsumer<String, MirroredSolrRequest<?>> mockConsumer = mock(KafkaConsumer.class);
    KafkaCrossDcConsumer spyConsumer = createCrossDcConsumerSpy(mockConsumer);
    doReturn(new IQueueHandler.Result<>(IQueueHandler.ResultStatus.HANDLED, null))
        .when(messageProcessorMock)
        .handleItem(any());

    List<ConsumerRecord<String, MirroredSolrRequest<?>>> records = new ArrayList<>();
    for (String key : new String[] {"coll1", "coll1", "coll2", "coll2", "coll1"}) {
      records.add(
          new ConsumerRecord<>(
              "test-topic",
              0,
              records.size(),
              key,
              new MirroredSolrRequest<>(new UpdateRequest().add(doc("id" + records.size())))));
    }
    ConsumerRecords<String, MirroredSolrRequest<?>> consumerRecords =
        new ConsumerRecords<>(Map.of(new TopicPartition("test-topic", 0), records), Map.of());
    when(mockConsumer.poll(any())).thenReturn(consumerRecords).thenThrow(new WakeupException());

    spyConsumer.run();

    // coll1 [0,1], coll2 [2,3], coll1 [4]; each batch is attributed to its last record
    verify(spyConsumer, times(3))
        .sendBatch(any(), eq(MirroredSolrRequest.Type.UPDATE), any(), any());
    verify(spyConsumer)
        .sendBatch(any(), eq(MirroredSolrRequest.Type.UPDATE), eq(records.get(1)), any());
    verify(spyConsumer)
        .sendBatch(any(), eq(MirroredSolrRequest.Type.UPDATE), eq(records.get(3)), any());
    verify(spyConsumer)
        .sendBatch(any(), eq(MirroredSolrRequest.Type.UPDATE), eq(records.get(4)), any());
  }

  @Test
  public void testHandleInvalidMirroredSolrRequest() {
    KafkaConsumer<String, MirroredSolrRequest<?>> mockConsumer = mock(KafkaConsumer.class);
    SolrMessageProcessor mockSolrMessageProcessor = mock(SolrMessageProcessor.class);
    doReturn(new IQueueHandler.Result<>(IQueueHandler.ResultStatus.HANDLED, null))
        .when(mockSolrMessageProcessor)
        .handleItem(any());
    KafkaCrossDcConsumer spyConsumer =
        spy(
            new KafkaCrossDcConsumer(conf, ConsumerMetrics.NOOP, new CountDownLatch(1)) {
              @Override
              public KafkaConsumer<String, MirroredSolrRequest<?>> createKafkaConsumer(
                  Properties properties) {
                return mockConsumer;
              }

              @Override
              public SolrMessageProcessor createSolrMessageProcessor() {
                return mockSolrMessageProcessor;
              }

              @Override
              protected KafkaMirroringSink createKafkaMirroringSink(KafkaCrossDcConf conf) {
                return kafkaMirroringSinkMock;
              }
            });
    doReturn(mockConsumer).when(spyConsumer).createKafkaConsumer(any());

    UpdateRequest invalidRequest = new UpdateRequest();
    // no updates on request
    invalidRequest.getParams().add("invalid_param", "invalid_value");

    ConsumerRecord<String, MirroredSolrRequest<?>> record =
        new ConsumerRecord<>("test-topic", 0, 0, "key", new MirroredSolrRequest<>(invalidRequest));
    ConsumerRecords<String, MirroredSolrRequest<?>> records =
        new ConsumerRecords<>(
            Map.of(new TopicPartition("test-topic", 0), List.of(record)), Map.of());

    when(mockConsumer.poll(any())).thenReturn(records).thenThrow(new WakeupException());

    spyConsumer.run();

    // Verify that the valid MirroredSolrRequest was processed.
    verify(spyConsumer, times(1))
        .sendBatch(
            argThat(
                solrRequest -> {
                  System.out.println(Utils.toJSONString(solrRequest));
                  // Check if the UpdateRequest has the same content as the original invalidRequest
                  return ((UpdateRequest) solrRequest).getDocuments() == null
                      && solrRequest.getParams().equals(invalidRequest.getParams());
                }),
            any(),
            eq(record),
            any());
  }

  @Test
  public void testHandleWakeupException() {
    KafkaConsumer<String, MirroredSolrRequest<?>> mockConsumer = mock(KafkaConsumer.class);
    KafkaCrossDcConsumer spyConsumer = createCrossDcConsumerSpy(mockConsumer);

    when(mockConsumer.poll(any())).thenThrow(new WakeupException());

    // Run the consumer in a separate thread to avoid blocking the test
    ExecutorService executorService =
        ExecutorUtil.newMDCAwareSingleThreadExecutor(new SolrNamedThreadFactory("test"));
    executorService.submit(spyConsumer);

    // Wait for a short period to allow the consumer to start and then trigger the shutdown
    try {
      Thread.sleep(1000);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
    spyConsumer.shutdown();

    // Verify that the WakeupException was caught and handled
    verify(mockConsumer, atLeastOnce()).poll(any());
    verify(mockConsumer, times(1)).wakeup();

    // Shutdown the executor service
    executorService.shutdown();
    try {
      executorService.awaitTermination(10, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  @Test
  public void testShutdown() {
    KafkaConsumer<String, MirroredSolrRequest<?>> mockConsumer = mock(KafkaConsumer.class);
    KafkaCrossDcConsumer spyConsumer = createCrossDcConsumerSpy(mockConsumer);

    spyConsumer.shutdown();

    verify(mockConsumer, times(1)).wakeup();
  }

  private KafkaCrossDcConsumer createCrossDcConsumerSpy(
      KafkaConsumer<String, MirroredSolrRequest<?>> mockConsumer) {
    return spy(
        new KafkaCrossDcConsumer(conf, ConsumerMetrics.NOOP, new CountDownLatch(1)) {
          @Override
          public KafkaConsumer<String, MirroredSolrRequest<?>> createKafkaConsumer(
              Properties properties) {
            return mockConsumer;
          }

          @Override
          public SolrMessageProcessor createSolrMessageProcessor() {
            return messageProcessorMock;
          }

          @Override
          protected KafkaMirroringSink createKafkaMirroringSink(KafkaCrossDcConf conf) {
            return kafkaMirroringSinkMock;
          }
        });
  }
}
