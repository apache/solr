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

package org.apache.solr.client.solrj.impl;

import java.io.IOException;
import java.io.InputStream;
import java.lang.invoke.MethodHandles;
import java.net.HttpURLConnection;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.SolrServerException;
import org.apache.solr.client.solrj.request.UpdateRequest;
import org.apache.solr.client.solrj.util.ClientUtils;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.common.params.UpdateParams;
import org.apache.solr.common.util.ExecutorUtil;
import org.apache.solr.common.util.IOUtils;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.common.util.SimpleOrderedMap;
import org.apache.solr.common.util.SolrNamedThreadFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

/** A ConcurrentUpdate {@link SolrClient} -- it sends updates concurrently and asynchronously. */
public abstract class ConcurrentUpdateBaseSolrClient extends SolrClient {
  // formerly known as ConcurrentUpdateBaseSolrClient
  private static final long serialVersionUID = 1L;
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());
  private static final Update END_UPDATE = new Update(null, null);

  private HttpSolrClient client;
  protected final String basePath;
  protected final CustomBlockingQueue<Update> queue;
  private final ExecutorService scheduler;
  private final Queue<Runner> runners;
  private final int threadCount;
  private final long idleTimeoutMillis;

  private boolean shutdownClient;
  private boolean shutdownExecutor;
  protected long pollQueueTimeMillis;
  private final boolean streamDeletes;
  private volatile boolean closed;
  private volatile CountDownLatch lock = null; // used to block everything

  protected StallDetection stallDetection;

  private final UpdateErrorHandler errorHandler;

  /**
   * Callback invoked when a batch fails to reach the server. Register one via {@link
   * Builder#withErrorHandler} to handle update errors comprehensively -- e.g. route the failed
   * document ids to a retry queue or dead-letter topic. Implementations must be thread-safe; see
   * {@link Builder#withErrorHandler} for the full threading contract.
   */
  @FunctionalInterface
  public interface UpdateErrorHandler {
    /**
     * Invoked when specific documents failed to reach the server.
     *
     * @param ex the error that occurred
     * @param failedIds the ids of the documents that did not reach the server
     * @param collection the collection the batch targeted, or null
     */
    void onError(Throwable ex, List<String> failedIds, String collection);

    /**
     * Invoked for an error not tied to specific documents (e.g. a failure before any document was
     * sent). Defaults to logging.
     */
    default void onError(Throwable ex) {
      LoggerFactory.getLogger(UpdateErrorHandler.class).error("update error", ex);
    }

    /** The id used to report a failed document; defaults to its {@code id} field. */
    default String idOf(SolrInputDocument doc) {
      Object id = doc.getFieldValue("id");
      return id == null ? null : id.toString();
    }
  }

  protected static class CustomBlockingQueue<E> implements Iterable<E> {
    private final BlockingQueue<E> queue;
    private final Semaphore available;
    private final int queueSize;
    private final E backdoorE;

    public CustomBlockingQueue(int queueSize, E backdoorE) {
      queue = new LinkedBlockingQueue<>();
      available = new Semaphore(queueSize);
      this.queueSize = queueSize;
      this.backdoorE = backdoorE;
    }

    public boolean offer(E e) {
      boolean success = available.tryAcquire();
      if (success) {
        queue.offer(e);
      }
      return success;
    }

    public boolean offer(E e, long timeout, TimeUnit unit) throws InterruptedException {
      boolean success = available.tryAcquire(timeout, unit);
      if (success) {
        queue.offer(e, timeout, unit);
      }
      return success;
    }

    public boolean isEmpty() {
      return size() == 0;
    }

    @SuppressWarnings(
        "ReferenceEquality") // backdoorE is a unique sentinel; identity check is intentional
    public E poll(long timeout, TimeUnit unit) throws InterruptedException {
      E e = queue.poll(timeout, unit);
      if (e == null) {
        return null;
      }
      if (e == backdoorE) return null;
      available.release();
      return e;
    }

    public boolean add(E e) {
      boolean success = available.tryAcquire();
      if (success) {
        queue.add(e);
      } else {
        throw new IllegalStateException("Queue is full");
      }
      return true;
    }

    public int size() {
      return queueSize - available.availablePermits();
    }

    public int remainingCapacity() {
      return available.availablePermits();
    }

    @Override
    public Iterator<E> iterator() {
      return queue.iterator();
    }

    public void backdoorOffer() {
      queue.offer(backdoorE);
    }
  }

  protected ConcurrentUpdateBaseSolrClient(Builder builder) {
    if (builder.baseSolrUrl == null) {
      throw new IllegalArgumentException(
          "Cannot create HttpSolrClient without a valid baseSolrUrl!");
    }

    this.client = builder.client;
    this.shutdownClient = builder.closeHttpClient;
    this.idleTimeoutMillis = builder.idleTimeoutMillis;
    this.threadCount = builder.threadCount;
    this.queue = new CustomBlockingQueue<>(builder.queueSize, END_UPDATE);
    this.runners = new ArrayDeque<>();
    this.streamDeletes = builder.streamDeletes;
    this.basePath = builder.baseSolrUrl;
    this.defaultCollection = builder.defaultCollection;
    this.pollQueueTimeMillis = builder.pollQueueTimeMillis;
    this.errorHandler = builder.errorHandler;

    // Initialize stall detection
    long stallTimeMillis = Integer.getInteger("solr.cloud.client.stallTime", 15000);

    // make sure the stall time is larger than the polling time
    // to give a chance for the queue to change
    long minimalStallTimeMillis = pollQueueTimeMillis * 2;
    if (minimalStallTimeMillis > stallTimeMillis) {
      stallTimeMillis = minimalStallTimeMillis;
    }

    this.stallDetection = new StallDetection(stallTimeMillis, queue::size);

    if (builder.executorService != null) {
      this.scheduler = builder.executorService;
      this.shutdownExecutor = false;
    } else {
      this.scheduler =
          ExecutorUtil.newMDCAwareCachedThreadPool(
              new SolrNamedThreadFactory("concurrentUpdateScheduler"));
      this.shutdownExecutor = true;
    }

    // processedCount is now managed by StallDetection
  }

  /** Class representing an UpdateRequest and an optional collection. */
  protected record Update(UpdateRequest request, String collection) {}

  /**
   * The result of sending updates as a single stream: the response to await, plus the ids of the
   * documents sent (for error reporting) and their collection.
   */
  public record SentStream(StreamingResponse response, List<String> docIds, String collection) {}

  /**
   * The ids of a request's documents for error reporting, via {@link UpdateErrorHandler#idOf}.
   * Empty when no error handler is registered, so the documents are not read and no ids are
   * retained.
   */
  protected List<String> idsForErrorReporting(UpdateRequest request) {
    if (errorHandler == null || request.getDocuments() == null) {
      return List.of();
    }
    List<String> ids = new ArrayList<>(request.getDocuments().size());
    for (SolrInputDocument doc : request.getDocuments()) {
      String id = errorHandler.idOf(doc);
      if (id != null) {
        ids.add(id);
      }
    }
    return ids;
  }

  /**
   * The updates written into the stream the calling runner thread is currently sending. Stream
   * implementations report them via {@link #recordStreamedUpdate(Update)} so that a failure of the
   * stream can be attributed to the requests it contained.
   */
  private final ThreadLocal<List<Update>> updatesInCurrentStream = new ThreadLocal<>();

  /**
   * Records that {@code update} was written into the stream currently being sent on this thread.
   * Implementations of {@link #doSendUpdateStream(Update)} that merge several queued updates into
   * one stream must call this for every update they write; updates that are polled but returned to
   * the queue unsent must not be recorded.
   */
  protected final void recordStreamedUpdate(Update update) {
    List<Update> updates = updatesInCurrentStream.get();
    if (updates != null) {
      updates.add(update);
    }
  }

  /** The requests written into the stream that {@code firstUpdate} started, in write order. */
  private List<UpdateRequest> requestsInStream(Update firstUpdate) {
    List<Update> updates = updatesInCurrentStream.get();
    if (updates == null || updates.isEmpty()) {
      return firstUpdate == null ? List.of() : List.of(firstUpdate.request());
    }
    List<UpdateRequest> requests = new ArrayList<>(updates.size());
    for (Update update : updates) {
      requests.add(update.request());
    }
    return requests;
  }

  /** Opens a connection and sends everything... */
  class Runner implements Runnable {

    @Override
    public void run() {
      log.debug("starting runner: {}", this);
      // This loop is so we can continue if an element was added to the queue after the last runner
      // exited.
      for (; ; ) {
        try {

          sendUpdateStream();

        } catch (Throwable e) {
          if (e instanceof OutOfMemoryError) {
            throw (OutOfMemoryError) e;
          }
          handleError(e);
        } finally {
          synchronized (runners) {
            // check to see if anything else was added to the queue
            if (runners.size() == 1 && !queue.isEmpty() && !ExecutorUtil.isShutdown(scheduler)) {
              // If there is something else to process, keep last runner alive by staying in the
              // loop.
            } else {
              runners.remove(this);
              if (runners.isEmpty()) {
                // notify anyone waiting in blockUntilFinished
                runners.notifyAll();
              }
              break;
            }
          }
        }
      }

      log.debug("finished: {}", this);
    }

    //
    // Pull from the queue multiple times and streams over a single connection.
    // Exits on exception, interruption, or an empty queue to pull from.
    //
    void sendUpdateStream() throws Exception {

      try {
        while (!queue.isEmpty()) {
          InputStream rspBody = null;
          List<String> docIds = List.of();
          String collection = null;
          Update update = null;
          try {
            notifyQueueAndRunnersIfEmptyQueue();
            update = queue.poll(pollQueueTimeMillis, TimeUnit.MILLISECONDS);

            if (update == null) {
              break;
            }
            updatesInCurrentStream.set(new ArrayList<>());

            SentStream sent = doSendUpdateStream(update);
            StreamingResponse responseListener = sent.response();
            docIds = sent.docIds();
            collection = sent.collection();

            // just wait for the headers, so the idle timeout is sensible
            int statusCode = responseListener.awaitResponse(idleTimeoutMillis);
            rspBody = responseListener.getInputStream();

            if (statusCode != HttpURLConnection.HTTP_OK) {
              SolrException solrExc;
              Object remoteError = null;
              // parse out the metadata from the SolrException
              try {
                String encoding = "UTF-8"; // default
                NamedList<Object> resp = client.getParser().processResponse(rspBody, encoding);
                remoteError = resp.get("error");
              } catch (Exception exc) {
                // don't want to fail to report error if parsing the response fails
                log.warn("Failed to parse error response from {} due to: ", basePath, exc);
              } finally {
                solrExc = new RemoteSolrException(basePath, statusCode, remoteError);
              }

              handleError(solrExc, requestsInStream(update), docIds, collection);
            } else {
              onSuccess(
                  responseListener.getUnderlyingResponse(), rspBody, requestsInStream(update));
            }
            stallDetection.incrementProcessedCount();

          } catch (OutOfMemoryError | InterruptedException e) {
            throw e;
          } catch (RemoteSolrException e) {
            handleError(e, requestsInStream(update), docIds, collection);
          } catch (Throwable e) {
            handleError(
                new SolrServerException(
                    "Error from server at " + basePath + ": " + e.getMessage(), e),
                requestsInStream(update),
                docIds,
                collection);
          } finally {
            updatesInCurrentStream.remove();
            try {
              consumeFully(rspBody);
            } catch (Exception e) {
              log.error("Error consuming and closing http response stream.", e);
            }
            notifyQueueAndRunnersIfEmptyQueue();
          }
        }
      } catch (InterruptedException e) {
        log.error("Interrupted on polling from queue", e);
      }
    }
  }

  protected abstract SentStream doSendUpdateStream(Update update)
      throws IOException, InterruptedException;

  private void consumeFully(InputStream is) {
    if (is != null) {
      try (is) {
        // make sure the stream is full read
        is.skip(is.available());
        while (is.read() != -1) {}
      } catch (UnsupportedOperationException e) {
        // nothing to do then
      } catch (IOException e) {
        // quiet
      }
    }
  }

  protected void notifyQueueAndRunnersIfEmptyQueue() {
    if (queue.size() == 0) {
      synchronized (queue) {
        // queue may be empty
        queue.notifyAll();
      }
      synchronized (runners) {
        // we notify runners too - if there is a high queue poll time and this is the update
        // that emptied the queue, we make an attempt to avoid the 250ms timeout in
        // blockUntilFinished
        runners.notifyAll();
      }
    }
  }

  // *must* be called with runners monitor held, e.g. synchronized(runners){ addRunner() }
  private void addRunner() {
    MDC.put(
        "ConcurrentUpdateBaseSolrClient.url",
        String.valueOf(client.getBaseURL())); // MDC can't have null value
    try {
      Runner r = new Runner();
      runners.add(r);
      try {
        // this can throw an exception if the scheduler has been shutdown, but that should
        // be fine.
        scheduler.execute(r);
      } catch (RuntimeException e) {
        runners.remove(r);
        throw e;
      }
    } finally {
      MDC.remove("ConcurrentUpdateBaseSolrClient.url");
    }
  }

  @Override
  public NamedList<Object> request(final SolrRequest<?> request, String collection)
      throws SolrServerException, IOException {
    final String effectiveCollection =
        ClientUtils.shouldApplyDefaultCollection(collection, request)
            ? defaultCollection
            : collection;
    if (!(request instanceof UpdateRequest req)) {
      return client.requestWithBaseUrl(basePath, request, effectiveCollection);
    }
    // this happens for commit...
    if (streamDeletes) {
      if ((req.getDocuments() == null || req.getDocuments().isEmpty())
          && (req.getDeleteById() == null || req.getDeleteById().isEmpty())
          && (req.getDeleteByIdMap() == null || req.getDeleteByIdMap().isEmpty())) {
        if (req.getDeleteQuery() == null) {
          blockUntilFinished();
          return client.requestWithBaseUrl(basePath, request, effectiveCollection);
        }
      }
    } else {
      if ((req.getDocuments() == null || req.getDocuments().isEmpty())) {
        blockUntilFinished();
        return client.requestWithBaseUrl(basePath, request, effectiveCollection);
      }
    }

    SolrParams params = req.getParams();
    if (params != null) {
      // check if it is waiting for the searcher
      // TODO in Solr 11, presume true if absent (like the server), for any kind of commit
      if (params.getBool(UpdateParams.WAIT_SEARCHER, false)) {
        log.info("blocking for commit/optimize");
        blockUntilFinished(); // empty the queue
        return client.requestWithBaseUrl(basePath, request, effectiveCollection);
      }
    }

    try {
      CountDownLatch tmpLock = lock;
      if (tmpLock != null) {
        tmpLock.await();
      }

      Update update = new Update(req, effectiveCollection);
      boolean success = queue.offer(update);

      for (; ; ) {
        synchronized (runners) {
          // see if queue is half full, and we can add more runners
          // special case: if only using a threadCount of 1 and the queue
          // is filling up, allow 1 additional runner to help process the queue
          if (runners.isEmpty()
              || (queue.remainingCapacity() < queue.size() && runners.size() < threadCount)) {
            // We need more runners, so start a new one.
            addRunner();
          } else {
            // break out of the retry loop if we added the element to the queue
            // successfully, *and*
            // while we are still holding the runners lock to prevent race
            // conditions.
            if (success) break;
          }
        }

        // Retry to add to the queue w/o the runners lock held (else we risk
        // temporary deadlock)
        // This retry could also fail because
        // 1) existing runners were not able to take off any new elements in the
        // queue
        // 2) the queue was filled back up since our last try
        // If we succeed, the queue may have been completely emptied, and all
        // runners stopped.
        // In all cases, we should loop back to the top to see if we need to
        // start more runners.
        //
        if (!success) {
          success = queue.offer(update, 100, TimeUnit.MILLISECONDS);
        }
        if (!success) {
          // stall prevention
          stallDetection.stallCheck();
        }
      }
    } catch (InterruptedException e) {
      log.error("interrupted", e);
      throw new IOException(e.getLocalizedMessage());
    }

    // RETURN A DUMMY result
    NamedList<Object> dummy = new SimpleOrderedMap<>();
    dummy.add("NOTE", "the request is processed in a background stream");
    return dummy;
  }

  public synchronized void blockUntilFinished() throws IOException {
    lock = new CountDownLatch(1);
    try {

      waitForEmptyQueue();
      interruptRunnerThreadsPolling();

      synchronized (runners) {

        // NOTE: if the executor is shut down, runners may never become empty. A scheduled task may
        // never be run, which means it would never remove itself from the runners list. This is why
        // we don't wait forever and periodically check if the scheduler is shutting down.
        int loopCount = 0;
        while (!runners.isEmpty()) {

          if (ExecutorUtil.isShutdown(scheduler)) break;

          loopCount++;

          // Need to check if the queue is empty before really considering this is finished
          // (SOLR-4260)
          int queueSize = queue.size();
          // stall prevention - only if queue is not empty
          if (queueSize > 0) {
            stallDetection.stallCheck();
          }

          if (queueSize > 0 && runners.isEmpty()) {
            // TODO: can this still happen?
            log.warn(
                "No more runners, but queue still has {}  adding more runners to process remaining requests on queue",
                queueSize);
            addRunner();
          }

          interruptRunnerThreadsPolling();

          // try to avoid the worst case wait timeout
          // without bad spin
          int timeout;
          if (loopCount < 3) {
            timeout = 10;
          } else if (loopCount < 10) {
            timeout = 25;
          } else {
            timeout = 250;
          }

          try {
            runners.wait(timeout);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        }
      }
    } finally {
      lock.countDown();
      lock = null;
    }
  }

  private void waitForEmptyQueue() throws IOException {
    boolean threadInterrupted = Thread.currentThread().isInterrupted();

    while (!queue.isEmpty()) {
      if (ExecutorUtil.isTerminated(scheduler)) {
        log.warn(
            "The task queue still has elements but the update scheduler {} is terminated. Can't process any more tasks. Queue size: {}, Runners: {}. Current thread Interrupted? {}",
            scheduler,
            queue.size(),
            runners.size(),
            threadInterrupted);
        break;
      }

      synchronized (runners) {
        int queueSize = queue.size();
        if (queueSize > 0 && runners.isEmpty()) {
          log.warn(
              "No more runners, but queue still has {} adding more runners to process remaining requests on queue",
              queueSize);
          addRunner();
        }
      }
      synchronized (queue) {
        try {
          queue.wait(250);
        } catch (InterruptedException e) {
          // If we set the thread as interrupted again, the next time the wait it's called i t's
          // going to return immediately
          threadInterrupted = true;
          log.warn(
              "Thread interrupted while waiting for update queue to be empty. There are still {} elements in the queue.",
              queue.size());
        }
      }
      // Only check for stalls if the queue is not empty
      if (!queue.isEmpty()) {
        stallDetection.stallCheck();
      }
    }
    if (threadInterrupted) {
      Thread.currentThread().interrupt();
    }
  }

  /**
   * Called when sending a stream of updates fails. {@code requests} holds the update requests that
   * were written into the failed stream, in the order they were written, so a subclass can
   * attribute the failure to the requests it actually involved. Stream implementations report the
   * merged requests via {@link #recordStreamedUpdate(Update)}; when none were reported, {@code
   * requests} holds only the request the stream was started with.
   *
   * <p>The default implementation reports the failure to the registered {@link UpdateErrorHandler},
   * or calls {@link #handleError(Throwable)} if none is registered. Override it to react per
   * request instead.
   *
   * @param ex the failure
   * @param requests the update requests written into the failed stream
   * @param failedIds ids of the documents in the stream, as computed for an {@link
   *     UpdateErrorHandler}; empty when no error handler is registered
   * @param collection the collection the stream was sent to, or null
   */
  protected void handleError(
      Throwable ex, List<UpdateRequest> requests, List<String> failedIds, String collection) {
    handleError(ex, failedIds, collection);
  }

  public void handleError(Throwable ex) {
    log.error("error", ex);
  }

  private void handleError(Throwable ex, List<String> failedIds, String collection) {
    if (errorHandler == null) {
      handleError(ex);
      return;
    }
    try {
      if (failedIds.isEmpty()) {
        errorHandler.onError(ex);
      } else {
        errorHandler.onError(ex, failedIds, collection);
      }
    } catch (Exception handlerEx) {
      log.error("errorHandler threw while handling a failed update", handlerEx);
    }
  }

  /**
   * Intended to be used as an extension point for doing post-processing after a request completes.
   *
   * @param responseMetadata implementation-specific response object (e.g., Jetty Response), may be
   *     null
   * @param respBody the body of the response, subclasses must not close this stream.
   */
  public void onSuccess(Object responseMetadata, InputStream respBody) {
    // no-op by design, override to add functionality
  }

  /**
   * Called when a stream of updates completes successfully. {@code requests} holds the update
   * requests that were written into the stream, in the order they were written, mirroring {@link
   * #handleError(Throwable, List, List, String)}; when none were reported, {@code requests} holds
   * only the request the stream was started with.
   *
   * <p>The default implementation delegates to {@link #onSuccess(Object, InputStream)}.
   *
   * @param responseMetadata implementation-specific response object (e.g., Jetty Response), may be
   *     null
   * @param respBody the body of the response, subclasses must not close this stream
   * @param requests the update requests written into the successful stream
   */
  public void onSuccess(
      Object responseMetadata, InputStream respBody, List<UpdateRequest> requests) {
    onSuccess(responseMetadata, respBody);
  }

  @Override
  public synchronized void close() {
    if (closed) {
      interruptRunnerThreadsPolling();
      return;
    }
    closed = true;

    try {
      if (shutdownExecutor) {
        scheduler.shutdown();
        interruptRunnerThreadsPolling();
        try {
          if (!scheduler.awaitTermination(60, TimeUnit.SECONDS)) {
            scheduler.shutdownNow();
            if (!scheduler.awaitTermination(60, TimeUnit.SECONDS))
              log.error("ExecutorService did not terminate");
          }
        } catch (InterruptedException ie) {
          scheduler.shutdownNow();
          Thread.currentThread().interrupt();
        }
      } else {
        interruptRunnerThreadsPolling();
      }
    } finally {
      if (shutdownClient) IOUtils.closeQuietly(client);
    }
  }

  private void interruptRunnerThreadsPolling() {
    synchronized (runners) {
      for (Runner ignored : runners) {
        queue.backdoorOffer();
      }
    }
  }

  public void shutdownNow() {
    if (closed) {
      return;
    }
    closed = true;

    if (shutdownExecutor) {
      scheduler.shutdown();
      interruptRunnerThreadsPolling();
      scheduler.shutdownNow(); // Cancel currently executing tasks
      try {
        if (!scheduler.awaitTermination(30, TimeUnit.SECONDS))
          log.error("ExecutorService did not terminate");
      } catch (InterruptedException ie) {
        scheduler.shutdownNow();
        Thread.currentThread().interrupt();
      }
    } else {
      interruptRunnerThreadsPolling();
    }
  }

  /** Constructs {@link ConcurrentUpdateBaseSolrClient} instances from provided configuration. */
  public abstract static class Builder {
    protected long idleTimeoutMillis;
    protected HttpSolrClient client;
    protected String baseSolrUrl;
    protected String defaultCollection;
    protected int queueSize = 10;
    protected int threadCount;
    protected ExecutorService executorService;
    protected boolean streamDeletes;
    protected boolean closeHttpClient;
    protected long pollQueueTimeMillis;
    protected UpdateErrorHandler errorHandler;

    /**
     * Initialize a Builder object, based on the provided URL and client.
     *
     * <p>The provided URL must point to the root Solr path (i.e. "/solr"), for example:
     *
     * <pre>
     *   SolrClient client = new ConcurrentUpdateJettySolrClient.Builder("http://my-solr-server:8983/solr", http2Client)
     *       .withDefaultCollection("core1")
     *       .build();
     *   QueryResponse resp = client.query(new SolrQuery("*:*"));
     * </pre>
     *
     * @param baseSolrUrl a URL pointing to the root Solr path, typically of the form
     *     "http[s]://host:port/solr"
     * @param client a client for this ConcurrentUpdateJettySolrClient to use for all requests
     *     internally. Callers are responsible for closing the provided client (after closing any
     *     clients created by this builder)
     */
    public Builder(String baseSolrUrl, HttpSolrClient client) {
      this(baseSolrUrl, client, false);
    }

    /**
     * Initialize a Builder object, based on the provided arguments.
     *
     * <p>The provided URL must point to the root Solr path (i.e. "/solr"), for example:
     *
     * <pre>
     *   SolrClient client = new ConcurrentUpdateJettySolrClient.Builder("http://my-solr-server:8983/solr", http2Client)
     *       .withDefaultCollection("core1")
     *       .build();
     *   QueryResponse resp = client.query(new SolrQuery("*:*"));
     * </pre>
     *
     * @param baseSolrUrl a URL pointing to the root Solr path, typically of the form
     *     "http[s]://host:port/solr"
     * @param client a client for this ConcurrentUpdateJettySolrClient to use for all requests
     *     internally.
     * @param closeHttpClient a boolean flag indicating whether the created
     *     ConcurrentUpdateBaseSolrClient should assume responsibility for closing the provided
     *     'client'
     */
    public Builder(String baseSolrUrl, HttpSolrClient client, boolean closeHttpClient) {
      this.baseSolrUrl = baseSolrUrl;
      this.client = client;
      this.closeHttpClient = closeHttpClient;
    }

    /**
     * The maximum number of requests buffered by the SolrClient's internal queue before being
     * processed by background threads.
     *
     * <p>This value should be carefully paired with the number of queue-consumer threads. A queue
     * with a maximum size set too high may require more memory. A queue with a maximum size set too
     * low may suffer decreased throughput as {@link
     * ConcurrentUpdateBaseSolrClient#request(SolrRequest)} calls block waiting to add requests to
     * the queue.
     *
     * <p>If not set, this defaults to 10.
     *
     * @see #withThreadCount(int)
     */
    public Builder withQueueSize(int queueSize) {
      if (queueSize <= 0) {
        throw new IllegalArgumentException("queueSize must be a positive integer.");
      }
      this.queueSize = queueSize;
      return this;
    }

    /**
     * The maximum number of threads used to empty {@link ConcurrentUpdateBaseSolrClient}s queue.
     *
     * <p>Threads are created when documents are added to the client's internal queue and exit when
     * no updates remain in the queue.
     *
     * <p>This value should be carefully paired with the maximum queue capacity. A client with too
     * few threads may suffer decreased throughput as the queue fills up and {@link
     * ConcurrentUpdateBaseSolrClient#request(SolrRequest)} calls block waiting to add requests to
     * the queue.
     */
    public Builder withThreadCount(int threadCount) {
      if (threadCount <= 0) {
        throw new IllegalArgumentException("threadCount must be a positive integer.");
      }

      this.threadCount = threadCount;
      return this;
    }

    /**
     * Provides the {@link ExecutorService} for the created client to use when servicing the
     * update-request queue.
     */
    public Builder withExecutorService(ExecutorService executorService) {
      this.executorService = executorService;
      return this;
    }

    /**
     * Configures created clients to always stream delete requests.
     *
     * <p>Streamed deletes are put into the update-queue and executed like any other update request.
     */
    public Builder alwaysStreamDeletes() {
      this.streamDeletes = true;
      return this;
    }

    /**
     * Configures created clients to not stream delete requests.
     *
     * <p>With this option set when the created ConcurrentUpdateBaseSolrClient sends a delete
     * request it will first will lock the queue and block until all queued updates have been sent,
     * and then send the delete request.
     */
    public Builder neverStreamDeletes() {
      this.streamDeletes = false;
      return this;
    }

    /** Sets a default for core or collection based requests. */
    public Builder withDefaultCollection(String defaultCoreOrCollection) {
      this.defaultCollection = defaultCoreOrCollection;
      return this;
    }

    /**
     * @param pollQueueTime time for an open connection to wait for updates when the queue is empty.
     */
    public Builder setPollQueueTime(long pollQueueTime, TimeUnit unit) {
      this.pollQueueTimeMillis = TimeUnit.MILLISECONDS.convert(pollQueueTime, unit);
      return this;
    }

    /**
     * Registers a handler invoked when a batch fails to reach the server. It receives the ids of
     * the failed documents (via {@link UpdateErrorHandler#idOf}, default the {@code id} field) and
     * the target collection, so callers can recover them -- for example by routing the ids to a
     * retry queue or dead-letter topic.
     *
     * <p>The handler is invoked on the client's internal runner threads and may be called
     * concurrently when several batches fail at once, so implementations must be thread-safe. The
     * call happens inline on a runner thread, so implementations should return quickly and not
     * block, or they will slow update throughput. An exception thrown by the handler is logged and
     * does not stop the client.
     *
     * <p>If no handler is registered the client falls back to its default behavior of logging the
     * error, and document ids are not extracted.
     */
    public Builder withErrorHandler(UpdateErrorHandler errorHandler) {
      this.errorHandler = errorHandler;
      return this;
    }

    /**
     * Create a {@link ConcurrentUpdateBaseSolrClient} based on the provided configuration options.
     */
    public abstract ConcurrentUpdateBaseSolrClient build();

    public HttpSolrClient getClient() {
      return client;
    }
  }

  /**
   * Abstraction for streaming HTTP response handling in {@link ConcurrentUpdateBaseSolrClient}.
   * This allows the base class to work with different HTTP client implementations without direct
   * dependencies on specific client libraries (e.g., Jetty, JDK HttpClient).
   *
   * <p>Implementations should wrap the underlying HTTP client's response mechanism and provide
   * access to response status and body stream.
   */
  public interface StreamingResponse extends AutoCloseable {

    /**
     * Wait for response headers to arrive and return the HTTP status code.
     *
     * @param timeoutMillis maximum time to wait in milliseconds
     * @return HTTP status code (e.g., 200, 404, 500)
     * @throws Exception if timeout occurs, connection fails, or other error
     */
    int awaitResponse(long timeoutMillis) throws Exception;

    /**
     * Get the response body as an InputStream for parsing.
     *
     * <p>This should be called after {@link #awaitResponse(long)} has successfully returned.
     *
     * @return response body stream, never null
     */
    InputStream getInputStream();

    /**
     * Get the underlying implementation-specific response object.
     *
     * <p>This is used by the {@link ConcurrentUpdateBaseSolrClient#onSuccess(Object, InputStream)}
     * hook method to allow subclasses access to implementation-specific metadata. The returned
     * object type depends on the HTTP client implementation being used.
     *
     * @return underlying response object (implementation-specific), may be null
     */
    Object getUnderlyingResponse();

    /**
     * Release resources associated with this response.
     *
     * @throws IOException if cleanup fails
     */
    @Override
    void close() throws IOException;
  }
}
