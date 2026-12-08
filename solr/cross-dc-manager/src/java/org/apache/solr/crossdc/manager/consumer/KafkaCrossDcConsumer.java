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

import java.lang.invoke.MethodHandles;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.SolrResponse;
import org.apache.solr.client.solrj.impl.CloudSolrClient;
import org.apache.solr.client.solrj.request.HealthCheckRequest;
import org.apache.solr.client.solrj.request.UpdateRequest;
import org.apache.solr.client.solrj.response.HealthCheckResponse;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.util.ExecutorUtil;
import org.apache.solr.common.util.IOUtils;
import org.apache.solr.common.util.SolrNamedThreadFactory;
import org.apache.solr.crossdc.common.CrossDcConf;
import org.apache.solr.crossdc.common.IQueueHandler;
import org.apache.solr.crossdc.common.KafkaCrossDcConf;
import org.apache.solr.crossdc.common.KafkaMirroringSink;
import org.apache.solr.crossdc.common.MirroredSolrRequest;
import org.apache.solr.crossdc.common.MirroredSolrRequestSerializer;
import org.apache.solr.crossdc.common.MirroringException;
import org.apache.solr.crossdc.manager.messageprocessor.SolrMessageProcessor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * This is a Java class called KafkaCrossDcConsumer, which is part of the Apache Solr framework. It
 * consumes messages from Kafka and mirrors them into a Solr instance. It uses a KafkaConsumer
 * object to subscribe to one or more topics and receive ConsumerRecords that contain
 * MirroredSolrRequest objects. The SolrMessageProcessor handles each MirroredSolrRequest and sends
 * the resulting UpdateRequest to the CloudSolrClient for indexing. A ThreadPoolExecutor is used to
 * handle the update requests asynchronously. The KafkaCrossDcConsumer also handles offset
 * management, committing offsets to Kafka and can seek to specific offsets for error recovery. The
 * class provides methods to start and top the consumer thread.
 */
public class KafkaCrossDcConsumer extends Consumer.CrossDcConsumer {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  public static final String PROP_TOPIC_DEBUG = "solr.crossdc.consumer.topic.debug";

  private final KafkaConsumer<String, MirroredSolrRequest<?>> kafkaConsumer;
  private final AdminClient adminClient;
  private final CountDownLatch startLatch;
  KafkaMirroringSink kafkaMirroringSink;

  private static final int KAFKA_CONSUMER_POLL_TIMEOUT_MS = 5000;

  private final String[] topicNames;
  private final int maxAttempts;
  private final CrossDcConf.CollapseUpdates collapseUpdates;
  private final int maxCollapseRecords;
  private final SolrMessageProcessor messageProcessor;
  protected final ConsumerMetrics metrics;

  protected final SolrClientSupplier solrClientSupplier;

  private final ThreadPoolExecutor executor;

  /** Runs batches of one key (collection) one at a time, in order; other keys run in parallel. */
  private final KeyedSerialExecutor serialExecutor;

  private final ExecutorService offsetCheckExecutor =
      ExecutorUtil.newMDCAwareCachedThreadPool(new SolrNamedThreadFactory("offset-check-thread"));
  private final PartitionManager partitionManager;

  private static final int QUEUE_CAPACITY = 10;

  private final BlockingQueue<Runnable> queue = new BlockingQueue<>(QUEUE_CAPACITY);

  private volatile boolean running = false;

  private boolean topicDebug = Boolean.parseBoolean(System.getProperty(PROP_TOPIC_DEBUG, "false"));

  /**
   * Supplier for creating and managing a working CloudSolrClient instance. This class ensures that
   * the CloudSolrClient instance doesn't try to use its {@link
   * org.apache.solr.client.solrj.impl.ZkClientClusterStateProvider} in a closed state, which may
   * happen if e.g. the ZooKeeper connection is lost. When this happens the CloudSolrClient is
   * re-created to ensure it can continue to function properly.
   *
   * <p>TODO: this functionality should be moved to the CloudSolrClient itself.
   */
  public static class SolrClientSupplier implements Supplier<CloudSolrClient>, AutoCloseable {
    private final AtomicReference<CloudSolrClient> solrClientRef = new AtomicReference<>();
    private final String zkConnectString;

    public SolrClientSupplier(String zkConnectString) {
      this.zkConnectString = zkConnectString;
    }

    @Override
    public void close() {
      IOUtils.closeQuietly(solrClientRef.get());
    }

    protected CloudSolrClient createSolrClient() {
      log.debug("Creating new SolrClient...");
      return new CloudSolrClient.Builder(zkConnectString).build();
    }

    @Override
    public CloudSolrClient get() {
      CloudSolrClient existingClient = solrClientRef.get();
      if (existingClient == null) {
        synchronized (solrClientRef) {
          if (solrClientRef.get() == null) {
            log.info("Initializing Solr client.");
            solrClientRef.set(createSolrClient());
          }
          return solrClientRef.get();
        }
      }
      if (existingClient.getClusterStateProvider().isClosed()) {
        // lock out other threads and re-open the client if its ClusterStateProvider was closed
        synchronized (solrClientRef) {
          // refresh and check again
          existingClient = solrClientRef.get();
          if (existingClient.getClusterStateProvider().isClosed()) {
            log.info("Re-creating Solr client because its ClusterStateProvider was closed.");
            CloudSolrClient newClient = createSolrClient();
            solrClientRef.set(newClient);
            IOUtils.closeQuietly(existingClient);
            return newClient;
          } else {
            return existingClient;
          }
        }
      } else {
        return existingClient;
      }
    }
  }

  /**
   * @param conf The Kafka consumer configuration
   * @param startLatch To inform the caller when the Consumer has started
   */
  public KafkaCrossDcConsumer(
      KafkaCrossDcConf conf, ConsumerMetrics metrics, CountDownLatch startLatch) {
    this.metrics = metrics;
    this.topicNames = conf.get(KafkaCrossDcConf.TOPIC_NAME).split(",");
    this.maxAttempts = conf.getInt(KafkaCrossDcConf.MAX_ATTEMPTS);
    this.collapseUpdates =
        CrossDcConf.CollapseUpdates.getOrDefault(
            conf.get(CrossDcConf.COLLAPSE_UPDATES), CrossDcConf.CollapseUpdates.PARTIAL);
    this.maxCollapseRecords = conf.getInt(KafkaCrossDcConf.MAX_COLLAPSE_RECORDS);
    this.startLatch = startLatch;

    final Properties kafkaConsumerProps = new Properties();

    kafkaConsumerProps.put(
        ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, conf.get(KafkaCrossDcConf.BOOTSTRAP_SERVERS));

    kafkaConsumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, conf.get(KafkaCrossDcConf.GROUP_ID));

    kafkaConsumerProps.put(
        ConsumerConfig.MAX_POLL_RECORDS_CONFIG, conf.getInt(KafkaCrossDcConf.MAX_POLL_RECORDS));

    kafkaConsumerProps.put(
        ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG,
        conf.get(KafkaCrossDcConf.MAX_POLL_INTERVAL_MS));

    kafkaConsumerProps.put(
        ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, conf.get(KafkaCrossDcConf.SESSION_TIMEOUT_MS));
    kafkaConsumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

    kafkaConsumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

    kafkaConsumerProps.put(
        ConsumerConfig.FETCH_MIN_BYTES_CONFIG, conf.getInt(KafkaCrossDcConf.FETCH_MIN_BYTES));
    kafkaConsumerProps.put(
        ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, conf.getInt(KafkaCrossDcConf.FETCH_MAX_WAIT_MS));

    kafkaConsumerProps.put(
        ConsumerConfig.FETCH_MAX_BYTES_CONFIG, conf.getInt(KafkaCrossDcConf.FETCH_MAX_BYTES));
    kafkaConsumerProps.put(
        ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG,
        conf.getInt(KafkaCrossDcConf.MAX_PARTITION_FETCH_BYTES));

    kafkaConsumerProps.put(
        ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, conf.getInt(KafkaCrossDcConf.REQUEST_TIMEOUT_MS));

    KafkaCrossDcConf.addSecurityProps(conf, kafkaConsumerProps);

    kafkaConsumerProps.putAll(conf.getAdditionalProperties());
    int threads = conf.getInt(KafkaCrossDcConf.CONSUMER_PROCESSING_THREADS);

    executor =
        new ExecutorUtil.MDCAwareThreadPoolExecutor(
            threads,
            threads,
            0L,
            TimeUnit.MILLISECONDS,
            queue,
            r -> new Thread(r, "KafkaCrossDcConsumerWorker"));
    executor.prestartAllCoreThreads();
    serialExecutor = new KeyedSerialExecutor(executor, threads + QUEUE_CAPACITY);

    solrClientSupplier = createSolrClientSupplier(conf);

    messageProcessor = createSolrMessageProcessor();

    log.info("Creating Kafka consumer with configuration {}", kafkaConsumerProps);
    kafkaConsumer = createKafkaConsumer(kafkaConsumerProps);
    adminClient = createKafkaAdminClient(kafkaConsumerProps);
    partitionManager = new PartitionManager(kafkaConsumer);
    // Create producer for resubmitting failed requests
    log.info("Creating Kafka resubmit producer");
    this.kafkaMirroringSink = createKafkaMirroringSink(conf);
    log.info("Created Kafka resubmit producer");
  }

  protected SolrClientSupplier createSolrClientSupplier(KafkaCrossDcConf conf) {
    return new SolrClientSupplier(conf.get(KafkaCrossDcConf.ZK_CONNECT_STRING));
  }

  protected SolrMessageProcessor createSolrMessageProcessor() {
    return new SolrMessageProcessor(metrics, solrClientSupplier, resubmitRequest -> 0L);
  }

  public KafkaConsumer<String, MirroredSolrRequest<?>> createKafkaConsumer(Properties properties) {
    return new KafkaConsumer<>(
        properties, new StringDeserializer(), new MirroredSolrRequestSerializer());
  }

  public AdminClient createKafkaAdminClient(Properties properties) {
    return AdminClient.create(properties);
  }

  protected KafkaMirroringSink createKafkaMirroringSink(KafkaCrossDcConf conf) {
    return new KafkaMirroringSink(conf);
  }

  /**
   * This is where the magic happens.
   *
   * <ol>
   *   <li>Polls and gets the packets from the queue
   *   <li>Extract the MirroredSolrRequest objects
   *   <li>Send the request to the MirroredSolrRequestHandler that has the processing, retry, error
   *       handling logic.
   * </ol>
   */
  @Override
  public void run() {
    Collection<String> topicNameList = Arrays.asList(topicNames);
    log.info("About to start Kafka consumer thread, topics={}", topicNameList);

    try {

      kafkaConsumer.subscribe(topicNameList);

      log.info("Consumer started");
      startLatch.countDown();
      running = true;

      while (pollAndProcessRequests()) {
        // no-op within this loop: everything is done in pollAndProcessRequests method defined
        // above.
      }
      running = false;

      log.info("Closing kafka consumer. Exiting now.");
      try {
        kafkaConsumer.close();
      } catch (Exception e) {
        log.warn("Failed to close kafka consumer", e);
      }
      try {
        adminClient.close();
      } catch (Exception e) {
        log.warn("Failed to close kafka admin client", e);
      }

      try {
        kafkaMirroringSink.close();
      } catch (Exception e) {
        log.warn("Failed to close kafka mirroring sink", e);
      }
    } finally {
      IOUtils.closeQuietly(solrClientSupplier);
    }
  }

  public boolean isRunning() {
    return running;
  }

  public boolean isSolrConnected() {
    if (solrClientSupplier == null) {
      return false;
    }
    try {
      HealthCheckRequest request = new HealthCheckRequest();
      HealthCheckResponse response = request.process(solrClientSupplier.get());
      if (response.getStatus() != 0) {
        return false;
      }
      return true;
    } catch (Exception e) {
      return false;
    }
  }

  public boolean isKafkaConnected() {
    if (adminClient == null) {
      return false;
    }
    try {
      Collection<Node> nodes = adminClient.describeCluster().nodes().get();
      if (nodes == null || nodes.isEmpty()) {
        return false;
      }
      return true;
    } catch (InterruptedException | ExecutionException e) {
      if (e instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      return false;
    }
  }

  /**
   * Polls and processes the requests from Kafka. This method returns false when the consumer needs
   * to be shutdown i.e. when there's a wakeup exception.
   */
  boolean pollAndProcessRequests() {
    log.trace("Entered pollAndProcessRequests loop");
    try {
      try {
        partitionManager.checkOffsetsAndUpdate();
      } catch (Throwable e) {
        log.error("Error while checking offset updates, shutting down", e);
        return false;
      }

      ConsumerRecords<String, MirroredSolrRequest<?>> records =
          kafkaConsumer.poll(Duration.ofMillis(KAFKA_CONSUMER_POLL_TIMEOUT_MS));

      if (log.isTraceEnabled()) {
        log.trace("poll return {} records", records.count());
      }

      UpdateRequest updateReqBatch = null;
      int currentCollapsed = 0;

      // the last record merged into updateReqBatch
      ConsumerRecord<String, MirroredSolrRequest<?>> batchLastRecord = null;

      for (TopicPartition partition : records.partitions()) {
        if (log.isTraceEnabled()) {
          log.trace("Checking partition {}", partition.partition());
        }
        List<ConsumerRecord<String, MirroredSolrRequest<?>>> partitionRecords =
            records.records(partition);

        PartitionManager.PartitionWork partitionWork = partitionManager.getPartitionWork(partition);
        PartitionManager.WorkUnit workUnit = new PartitionManager.WorkUnit(partition);
        try {
          ModifiableSolrParams lastUpdateParams = null;
          for (ConsumerRecord<String, MirroredSolrRequest<?>> requestRecord : partitionRecords) {
            if (log.isTraceEnabled()) {
              log.trace(
                  "Fetched record from topic={} partition={} key={} value={}",
                  requestRecord.topic(),
                  requestRecord.partition(),
                  requestRecord.key(),
                  requestRecord.value());
            }

            metrics.incrementInputMsgCounter();
            final MirroredSolrRequest<?> req = requestRecord.value();
            final SolrRequest<?> solrReq = req.getSolrRequest();
            final MirroredSolrRequest.Type type = req.getType();

            if (type != MirroredSolrRequest.Type.UPDATE) {
              String action = solrReq.getParams().get("action", "unknown");
              metrics.incrementInputReqCounter(type.name(), action);
            }

            final ModifiableSolrParams params = new ModifiableSolrParams(solrReq.getParams());
            if (log.isTraceEnabled()) {
              log.trace("-- picked type={}, params={}", req.getType(), params);
            }
            // determine if it's an UPDATE with deletes, or if the existing batch has deletes
            boolean hasDeletes = false;
            if (type == MirroredSolrRequest.Type.UPDATE) {
              UpdateRequest ureq = (UpdateRequest) solrReq;
              hasDeletes = hasDeletes(ureq) || hasDeletes(updateReqBatch);
            }

            // a non-update request is sent right away, so the updates that precede it go out first
            if ((type != MirroredSolrRequest.Type.UPDATE && updateReqBatch != null)
                // it's an update but with different params
                || (type == MirroredSolrRequest.Type.UPDATE
                    && (
                    // different params
                    (lastUpdateParams != null && !lastUpdateParams.equals(params))
                        ||
                        // different record key (collection), each batch is chained under a single
                        // key
                        (updateReqBatch != null
                            && !Objects.equals(batchLastRecord.key(), requestRecord.key()))
                        ||
                        // no collapsing
                        (collapseUpdates == CrossDcConf.CollapseUpdates.NONE)
                        ||
                        // partial collapsing but has deletes
                        (collapseUpdates == CrossDcConf.CollapseUpdates.PARTIAL && hasDeletes)
                        ||
                        // too many collapsed - emit
                        currentCollapsed >= maxCollapseRecords))) {
              if (log.isTraceEnabled()) {
                log.trace("Starting new UpdateRequest, params={}", params);
              }
              // send previous batch, if any
              if (updateReqBatch != null) {
                sendBatch(
                    updateReqBatch, MirroredSolrRequest.Type.UPDATE, batchLastRecord, workUnit);
              }
              updateReqBatch = null;
              currentCollapsed = 0;
              workUnit = new PartitionManager.WorkUnit(partition);
            }

            // this record belongs to the current work unit
            partitionWork.assignRecord(workUnit, requestRecord.offset());

            if (topicDebug) {
              solrReq.addHeader("topic.debug", "true");
              solrReq.addHeader("record.topic", requestRecord.topic());
              solrReq.addHeader("record.partition", String.valueOf(requestRecord.partition()));
              solrReq.addHeader("record.offset", String.valueOf(requestRecord.offset()));
              solrReq.addHeader("record.timestamp", String.valueOf(requestRecord.timestamp()));
              solrReq.addHeader("record.key", requestRecord.key());
              solrReq.addHeader("workUnit.nextOffset", String.valueOf(workUnit.nextOffset));
              solrReq.addHeader("workUnit.partition", String.valueOf(workUnit.partition));
              solrReq.addHeader("workUnit.topic", workUnit.topic);
              solrReq.addHeader("workUnit.items", String.valueOf(workUnit.workItems.size()));
            }

            lastUpdateParams = params;
            if (type == MirroredSolrRequest.Type.UPDATE) {
              if (updateReqBatch == null) {
                // just initialize
                updateReqBatch = new UpdateRequest();
                updateReqBatch.addHeaders(solrReq.getHeaders());
              } else {
                if (collapseUpdates == CrossDcConf.CollapseUpdates.NONE) {
                  throw new RuntimeException("Can't collapse requests.");
                }
                if (collapseUpdates == CrossDcConf.CollapseUpdates.PARTIAL && hasDeletes) {
                  throw new RuntimeException("Can't collapse requests with deletions.");
                }
                metrics.incrementCollapsedCounter();
                currentCollapsed++;
              }
              batchLastRecord = requestRecord;
              UpdateRequest update = (UpdateRequest) solrReq;
              MirroredSolrRequest.setParams(updateReqBatch, params);

              // merge
              List<SolrInputDocument> docs = update.getDocuments();
              if (docs != null) {
                updateReqBatch.add(docs);
                metrics.incrementInputReqCounter(type.name(), "add", docs.size());
              }
              List<String> deletes = update.getDeleteById();
              if (deletes != null) {
                updateReqBatch.deleteById(deletes);
                metrics.incrementInputReqCounter(type.name(), "delete_by_id", deletes.size());
              }
              List<String> deleteByQuery = update.getDeleteQuery();
              if (deleteByQuery != null) {
                for (String delByQuery : deleteByQuery) {
                  updateReqBatch.deleteByQuery(delByQuery);
                }
                metrics.incrementInputReqCounter(
                    type.name(), "delete_by_query", deleteByQuery.size());
              }
            } else {
              // non-update requests should be sent immediately
              sendBatch(req.getSolrRequest(), type, requestRecord, workUnit);
            }
          }

          if (updateReqBatch != null) {
            sendBatch(updateReqBatch, MirroredSolrRequest.Type.UPDATE, batchLastRecord, workUnit);
            updateReqBatch = null;
          }
          try {
            partitionManager.checkOffsetsAndUpdate(partition);
          } catch (Throwable e) {
            log.error("Error while checking offset updates, shutting down", e);
            return false;
          }

          // handleItem sets the thread interrupt, let's exit if there has been an interrupt set
          if (Thread.currentThread().isInterrupted()) {
            log.info("Kafka Consumer thread interrupted, shutting down Kafka consumer.");
            return false;
          }
        } catch (WakeupException e) {
          log.info("Caught wakeup exception, shutting down KafkaSolrRequestConsumer.");
          return false;
        } catch (Exception e) {
          // If there is any exception returned by handleItem, don't set the offset.

          if (e instanceof ClassCastException
              || e instanceof SerializationException) { // TODO: optional
            log.error("Non retryable error", e);
            return false;
          }
          log.error("Exception occurred in Kafka consumer thread, stopping the Consumer.", e);
          return false;
        }
      }

      try {
        partitionManager.checkOffsetsAndUpdate();
      } catch (Throwable e) {
        log.error("Error while checking offset updates, shutting down", e);
        return false;
      }

    } catch (WakeupException e) {
      log.info("Caught wakeup exception, shutting down KafkaSolrRequestConsumer");
      return false;
    } catch (Exception e) {

      if (e instanceof ClassCastException
          || e instanceof SerializationException) { // TODO: optional
        log.error("Non retryable error", e);
        return false;
      }

      log.error("Exception occurred in Kafka consumer thread, but we will continue.", e);
    }
    return true;
  }

  private boolean hasDeletes(UpdateRequest ureq) {
    if (ureq == null) {
      return false;
    }
    return (ureq.getDeleteByIdMap() != null && !ureq.getDeleteByIdMap().isEmpty())
        || (ureq.getDeleteQuery() != null && !ureq.getDeleteQuery().isEmpty());
  }

  public void sendBatch(
      SolrRequest<? extends SolrResponse> solrReqBatch,
      MirroredSolrRequest.Type type,
      ConsumerRecord<String, MirroredSolrRequest<?>> lastRecord,
      PartitionManager.WorkUnit workUnit) {
    // Kafka client is not thread-safe !!!
    // records of a collection share a key (hence a partition) and must be applied in offset order
    Future<?> future =
        serialExecutor.submit(
            lastRecord.key(),
            () -> {
              try {
                final var mirroredSolrRequest =
                    new MirroredSolrRequest<>(type, lastRecord.value().getAttempt(), solrReqBatch);
                final IQueueHandler.Result<MirroredSolrRequest<?>> result =
                    messageProcessor.handleItem(mirroredSolrRequest);

                metrics.recordOutputBatchSize(type, solrReqBatch);
                processResult(type, result);
              } catch (MirroringException e) {
                // We don't really know what to do here
                log.error(
                    "Mirroring exception occurred while resubmitting to Kafka. We are going to stop the consumer thread now.",
                    e);
                throw new RuntimeException(e);
              }
            });
    workUnit.workItems.add(future);
  }

  protected void processResult(
      MirroredSolrRequest.Type type, IQueueHandler.Result<MirroredSolrRequest<?>> result)
      throws MirroringException {
    MirroredSolrRequest<?> item = result.getItem();
    switch (result.status()) {
      case FAILED_RESUBMIT:
        if (log.isTraceEnabled()) {
          log.trace("result=failed-resubmit");
        }
        final int attempt = item.getAttempt();
        final boolean dlq = attempt > this.maxAttempts;
        try {
          if (dlq) {
            log.info(
                "Sending message to dead letter queue because of max attempts limit with current value = {}",
                attempt);
            kafkaMirroringSink.submitToDlq(item);
            metrics.incrementOutputCounter(type.name(), "failed_dlq");
          } else {
            kafkaMirroringSink.submit(item);
            metrics.incrementOutputCounter(type.name(), "failed_resubmit");
          }
        } catch (Exception e) {
          log.error(
              "Failed to {}, msg={}",
              dlq ? "send message to dead-letter queue" : "resubmit message for retry",
              item,
              e);
        }
        break;
      case HANDLED:
        // no-op
        if (log.isTraceEnabled()) {
          log.trace("result=handled");
        }
        metrics.incrementOutputCounter(type.name(), "handled");
        break;
      case NOT_HANDLED_SHUTDOWN:
        if (log.isTraceEnabled()) {
          log.trace("result=unhandled_shutdown");
        }
        metrics.incrementOutputCounter(type.name(), "unhandled_shutdown");
        break;
      case FAILED_RETRY:
        log.error(
            "Unexpected response while processing request. We never expect {}.", result.status());
        metrics.incrementOutputCounter(type.name(), "failed_retry");
        break;
      case FAILED_NO_RETRY:
        if (log.isDebugEnabled()) {
          log.debug("Failed no-retry: sending message to dead-letter queue");
        }
        try {
          kafkaMirroringSink.submitToDlq(item);
        } catch (Exception e) {
          log.error("Failed to send message to dead-letter queue, msg={}", item, e);
        }
        metrics.incrementOutputCounter(type.name(), "failed_no_retry");
        break;
      default:
        if (log.isTraceEnabled()) {
          log.trace("result=no matching case");
        }
        // no-op
    }
  }

  /** Shutdown the Kafka consumer by calling wakeup. */
  @Override
  public final void shutdown() {
    kafkaConsumer.wakeup();
    log.info("Shutdown called on KafkaCrossDcConsumer");
    try {
      if (!executor.isShutdown()) {
        executor.shutdown();
        executor.awaitTermination(30, TimeUnit.SECONDS);
      }
      if (!offsetCheckExecutor.isShutdown()) {
        offsetCheckExecutor.shutdown();
        offsetCheckExecutor.awaitTermination(30, TimeUnit.SECONDS);
      }
      IOUtils.closeQuietly(solrClientSupplier);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      log.warn("Interrupted while waiting for executor to shutdown");
    } catch (Exception e) {
      log.warn("Exception closing Solr client on shutdown", e);
    } finally {
      if (metrics instanceof OtelMetrics) {
        Util.logMetrics(((OtelMetrics) metrics).getMetricManager());
      }
    }
  }
}
