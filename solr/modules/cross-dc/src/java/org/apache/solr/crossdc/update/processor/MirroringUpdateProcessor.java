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

import static org.apache.solr.common.SolrException.ErrorCode.SERVER_ERROR;

import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.util.ArrayList;
import java.util.Collection;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.lucene.search.Query;
import org.apache.solr.client.solrj.request.UpdateRequest;
import org.apache.solr.cloud.CloudDescriptor;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.SolrInputField;
import org.apache.solr.common.cloud.ClusterState;
import org.apache.solr.common.cloud.DocCollection;
import org.apache.solr.common.cloud.Replica;
import org.apache.solr.common.cloud.Slice;
import org.apache.solr.common.cloud.ZooKeeperException;
import org.apache.solr.common.params.CommonParams;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.params.ShardParams;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.common.params.UpdateParams;
import org.apache.solr.core.SolrCore;
import org.apache.solr.crossdc.common.CrossDcConf;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.search.DocIterator;
import org.apache.solr.search.DocSet;
import org.apache.solr.search.DocSetCollector;
import org.apache.solr.search.QParser;
import org.apache.solr.search.QueryUtils;
import org.apache.solr.search.SolrDocumentFetcher;
import org.apache.solr.search.SolrIndexSearcher;
import org.apache.solr.search.SolrReturnFields;
import org.apache.solr.search.SyntaxError;
import org.apache.solr.update.AddUpdateCommand;
import org.apache.solr.update.CommitUpdateCommand;
import org.apache.solr.update.DeleteUpdateCommand;
import org.apache.solr.update.RollbackUpdateCommand;
import org.apache.solr.update.UpdateLog;
import org.apache.solr.update.processor.DistributedUpdateProcessor;
import org.apache.solr.update.processor.UpdateRequestProcessor;
import org.apache.solr.util.RefCounted;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// review this code for bugs and performance improvements
public class MirroringUpdateProcessor extends UpdateRequestProcessor {

  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  /**
   * Flag indicating whether this instance creates and submits a mirrored request. This override is
   * necessary to prevent circular mirroring between coupled cluster running this processor.
   */
  private final boolean doMirroring;

  final RequestMirroringHandler requestMirroringHandler;
  final ProducerMetrics producerMetrics;

  /**
   * The mirrored request starts as null, gets created and appended to at each process() call, then
   * submitted on finish().
   */
  private final SolrParams mirrorParams;

  /**
   * Controls whether docs exceeding the max-size (and thus cannot be mirrored) are indexed locally.
   */
  private final boolean indexUnmirrorableDocs;

  /** If true then commit commands are mirrored, otherwise they are processed only locally. */
  private final boolean mirrorCommits;

  /** Controls the processing of Delete-By-Query requests */
  private final CrossDcConf.ExpandDbq expandDbq;

  private final long maxMirroringDocSizeBytes;

  /** Distribution phase of the incoming requests */
  private DistributedUpdateProcessor.DistribPhase distribPhase;

  public MirroringUpdateProcessor(
      final UpdateRequestProcessor next,
      boolean doMirroring,
      final boolean indexUnmirrorableDocs,
      final boolean mirrorCommits,
      final CrossDcConf.ExpandDbq expandDbq,
      final long maxMirroringBatchSizeBytes,
      final SolrParams mirroredReqParams,
      final DistributedUpdateProcessor.DistribPhase distribPhase,
      final RequestMirroringHandler requestMirroringHandler,
      final ProducerMetrics producerMetrics) {
    super(next);
    this.doMirroring = doMirroring;
    this.indexUnmirrorableDocs = indexUnmirrorableDocs;
    this.mirrorCommits = mirrorCommits;
    this.expandDbq = expandDbq;
    this.maxMirroringDocSizeBytes = maxMirroringBatchSizeBytes;
    this.mirrorParams = mirroredReqParams;
    this.distribPhase = distribPhase;
    this.requestMirroringHandler = requestMirroringHandler;
    this.producerMetrics = producerMetrics;
    // Find the downstream distributed update processor

  }

  UpdateRequest createMirrorRequest() {
    UpdateRequest mirrorRequest = new UpdateRequest();
    mirrorRequest.setParams(new ModifiableSolrParams(mirrorParams));
    return mirrorRequest;
  }

  @Override
  public void processAdd(final AddUpdateCommand cmd) throws IOException {
    UpdateRequest mirrorRequest = createMirrorRequest();
    final SolrInputDocument doc = cmd.getSolrInputDocument().deepCopy();
    doc.removeField(CommonParams.VERSION_FIELD); // strip internal doc version
    final long estimatedDocSizeInBytes = ObjectSizeEstimator.estimate(doc);
    if (log.isDebugEnabled()) {
      log.debug(
          "estimated doc size is {} bytes, max size is {}",
          estimatedDocSizeInBytes,
          maxMirroringDocSizeBytes);
    }
    producerMetrics.getDocumentSize().record(estimatedDocSizeInBytes);
    final boolean tooLargeForKafka = estimatedDocSizeInBytes > maxMirroringDocSizeBytes;
    if (tooLargeForKafka && !indexUnmirrorableDocs) {
      producerMetrics.getDocumentTooLarge().inc();
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST,
          "Update exceeds the doc-size limit and is unmirrorable. id="
              + cmd.getPrintableId()
              + " doc size="
              + estimatedDocSizeInBytes
              + " maxDocSize="
              + maxMirroringDocSizeBytes);
    } else if (tooLargeForKafka) {
      producerMetrics.getDocumentTooLarge().inc();
      log.warn(
          "Skipping mirroring of doc {} as it exceeds the doc-size limit ({} bytes) and is unmirrorable. doc size={}",
          cmd.getPrintableId(),
          maxMirroringDocSizeBytes,
          estimatedDocSizeInBytes);
    }

    try {
      super.processAdd(cmd); // let this throw to prevent mirroring invalid reqs
      producerMetrics.getLocal().inc();
    } catch (IOException exception) {
      producerMetrics.getLocalError().inc();
      throw exception;
    }

    // submit only from the leader shards, so we mirror each doc once
    boolean isLeader =
        isLeader(cmd.getReq(), cmd.getIndexedIdStr(), null, cmd.getSolrInputDocument());
    if (!tooLargeForKafka && doMirroring && isLeader) {

      mirrorRequest.add(doc, cmd.commitWithin, cmd.overwrite);

      try {
        requestMirroringHandler.mirror(mirrorRequest);
        producerMetrics.getSubmitted().inc();
        producerMetrics.getSubmittedAdd().inc();
      } catch (Exception e) {
        log.error("mirror submit failed", e);
        producerMetrics.getSubmitError().inc();
        producerMetrics.getSubmittedAddError().inc();
        throw new SolrException(SERVER_ERROR, "mirror submit failed", e);
      }
    }

    if (log.isDebugEnabled())
      log.debug(
          "processAdd isLeader={} doMirroring={} tooLargeForKafka={} cmd={}",
          isLeader,
          doMirroring,
          tooLargeForKafka,
          cmd);
  }

  @Override
  public void processDelete(final DeleteUpdateCommand cmd) throws IOException {
    final boolean shouldExpandDbq = shouldExpandDbq(cmd);
    if (doMirroring && shouldExpandDbq && appliesLocallyAsLeader(cmd)) {
      processExpandDbq(cmd);
      return;
    }
    super.processDelete(cmd); // let this throw to prevent mirroring invalid requests
    producerMetrics.getLocal().inc();
    if (!doMirroring || shouldExpandDbq) {
      // a DBQ to be expanded is mirrored only by the shard leaders that apply it
      return;
    }
    UpdateRequest mirrorRequest = createMirrorRequest();
    if (cmd.isDeleteById()) {
      // deleteById requests runs once per leader, so we just submit the request from the leader
      // shard
      boolean isLeader =
          isLeader(
              cmd.getReq(),
              cmd.getId(),
              null != cmd.getRoute()
                  ? cmd.getRoute()
                  : cmd.getReq().getParams().get(ShardParams._ROUTE_),
              null);
      if (isLeader) {

        mirrorRequest.deleteById(cmd.getId()); // strip versions from deletes

        try {
          requestMirroringHandler.mirror(mirrorRequest);
          producerMetrics.getSubmitted().inc();
          producerMetrics.getSubmittedDeleteById().inc();
        } catch (Exception e) {
          log.error("mirror submit failed", e);
          producerMetrics.getSubmittedDeleteByIdError().inc();
          producerMetrics.getSubmitError().inc();
          throw new SolrException(SERVER_ERROR, "mirror submit failed", e);
        }
      }
      if (log.isDebugEnabled())
        log.debug("processDelete doMirroring={} isLeader={} cmd={}", true, isLeader, cmd);
    } else {
      // A DBQ that should not be expanded is mirrored as-is from the original node, to mirror it only
      // once. It acts on all shards, so it is not ordered relative to the updates that the
      // other shard leaders mirror: see "Limitations" in the Cross DC reference guide page.
      if (distribPhase == DistributedUpdateProcessor.DistribPhase.NONE) {
        mirrorRequest.deleteByQuery(cmd.query);

        try {
          requestMirroringHandler.mirror(mirrorRequest);
          producerMetrics.getSubmitted().inc();
          producerMetrics.getSubmittedDeleteByQuery().inc();
        } catch (Exception e) {
          log.error("mirror submit failed", e);
          producerMetrics.getSubmitError().inc();
          producerMetrics.getSubmittedDeleteByQueryError().inc();
          throw new SolrException(SERVER_ERROR, "mirror submit failed", e);
        }
      }
      if (log.isDebugEnabled()) {
        log.debug("processDelete doMirroring={} cmd={}", true, cmd);
      }
    }
  }

  /** Whether the Delete-By-Query is mirrored as Delete-By-Id commands instead of as-is. */
  private boolean shouldExpandDbq(DeleteUpdateCommand cmd) {
    return expandDbq != CrossDcConf.ExpandDbq.NONE
        && !cmd.isDeleteById()
        && !"*:*".equals(cmd.query);
  }

  /**
   * Whether this core applies the Delete-By-Query to its own index as a shard leader. A leader
   * receiving a forwarded command, or the first node receiving it when it leads one of the shards
   * addressed by the command.
   */
  private boolean appliesLocallyAsLeader(DeleteUpdateCommand cmd) {
    final Boolean fromPhase = leaderFromPhase();
    if (fromPhase != null) {
      return fromPhase;
    }
    SolrQueryRequest req = cmd.getReq();
    CloudDescriptor cloudDesc = req.getCore().getCoreDescriptor().getCloudDescriptor();
    DocCollection coll =
        req.getCore()
            .getCoreContainer()
            .getZkController()
            .getClusterState()
            .getCollection(cloudDesc.getCollectionName());
    SolrParams params = req.getParams();
    Collection<Slice> slices =
        coll.getRouter().getSearchSlices(params.get(ShardParams._ROUTE_), params, coll);
    return slices.stream().anyMatch(s -> s.getName().equals(cloudDesc.getShardId()))
        && isShardLeader(req, cloudDesc.getShardId());
  }

  /**
   * Whether this core leads the shard that the command targets, if the distribution phase of the
   * command tells: the distributed update processor has verified that a core receiving a command in
   * the {@code TOLEADER} phase is the leader, and a core in the {@code FROMLEADER} phase is not.
   *
   * @return null if the phase does not tell
   */
  private Boolean leaderFromPhase() {
    return switch (distribPhase) {
      case TOLEADER -> Boolean.TRUE;
      case FROMLEADER -> Boolean.FALSE;
      default -> null;
    };
  }

  /**
   * Applies a Delete-By-Query as a shard leader, and mirrors it as Delete-By-Id commands of the
   * documents of this shard that it matches.
   *
   * <p>The matching ids are read from a snapshot of the index taken before the delete, so they
   * include the documents added earlier in the same request. The command is applied before the ids
   * are mirrored, so a failing delete is not mirrored. All mirrored commands for the documents of
   * this shard are sent by this core, in the order in which it applied them.
   */
  private void processExpandDbq(DeleteUpdateCommand cmd) throws IOException {
    SolrQueryRequest req = cmd.getReq();
    SolrCore core = req.getCore();

    // make the documents that are not yet visible to a searcher visible to the snapshot
    UpdateLog ulog = core.getUpdateHandler().getUpdateLog();
    if (ulog != null) {
      ulog.openRealtimeSearcher();
    }
    RefCounted<SolrIndexSearcher> searcherRef = core.getRealtimeSearcher();
    try {
      SolrIndexSearcher searcher = searcherRef.get();
      DocSet matches = findMatches(searcher, cmd);

      super.processDelete(cmd); // let this throw to prevent mirroring invalid requests
      producerMetrics.getLocal().inc();

      mirrorDeleteByIds(searcher, matches);
    } finally {
      searcherRef.decref();
    }
  }

  private static DocSet findMatches(SolrIndexSearcher searcher, DeleteUpdateCommand cmd)
      throws IOException {
    Query query;
    try {
      query = QueryUtils.makeQueryable(QParser.getParser(cmd.getQuery(), cmd.getReq()).getQuery());
    } catch (SyntaxError e) {
      throw new SolrException(SolrException.ErrorCode.BAD_REQUEST, e);
    }
    DocSetCollector collector = new DocSetCollector(searcher.maxDoc());
    searcher.search(query, collector);
    return collector.getDocSet();
  }

  /** Mirrors the ids of the documents as one Delete-By-Id request per page. */
  private void mirrorDeleteByIds(SolrIndexSearcher searcher, DocSet docs) throws IOException {
    final String uniqueKey = searcher.getSchema().getUniqueKeyField().getName();
    final int pageSize = Math.max(1, Integer.getInteger("solr.crossdc.dbq_rows", 1000));
    final SolrReturnFields returnFields = new SolrReturnFields(List.of(uniqueKey), null);
    final SolrDocumentFetcher fetcher = searcher.getDocFetcher();
    final List<String> ids = new ArrayList<>(Math.min(pageSize, docs.size()));
    for (DocIterator it = docs.iterator(); it.hasNext(); ) {
      ids.add(fetcher.solrDoc(it.nextDoc(), returnFields).getFirstValue(uniqueKey).toString());
      if (ids.size() == pageSize) {
        sendDeleteByIds(ids);
        ids.clear();
      }
    }
    if (!ids.isEmpty()) {
      sendDeleteByIds(ids);
    }
  }

  private void sendDeleteByIds(List<String> ids) {
    UpdateRequest mirrorRequest = createMirrorRequest();
    mirrorRequest.deleteById(ids);
    try {
      requestMirroringHandler.mirror(mirrorRequest);
      producerMetrics.getSubmitted().inc();
      producerMetrics.getSubmittedDeleteById().add((long) ids.size());
    } catch (Exception e) {
      log.error("mirror submit failed", e);
      producerMetrics.getSubmittedDeleteByIdError().add((long) ids.size());
      producerMetrics.getSubmitError().inc();
      throw new SolrException(SERVER_ERROR, "mirror submit failed", e);
    }
  }

  /** Whether this core leads the shard that the command targets. */
  boolean isLeader(SolrQueryRequest req, String id, String route, SolrInputDocument doc) {
    // if req params already say so
    final Boolean fromPhase = leaderFromPhase();
    if (fromPhase != null) {
      return fromPhase;
    }
    // discover if we're the leader
    CloudDescriptor cloudDesc = req.getCore().getCoreDescriptor().getCloudDescriptor();
    String collection = cloudDesc.getCollectionName();
    ClusterState clusterState =
        req.getCore().getCoreContainer().getZkController().getClusterState();
    DocCollection coll = clusterState.getCollection(collection);
    Slice slice = coll.getRouter().getTargetSlice(id, doc, route, req.getParams(), coll);

    if (slice == null) {
      // No slice found.
      // Most strict routers will have already thrown an exception, so a null return is a signal to
      // use the slice of this core.
      // TODO: what if this core is not in the targeted collection?
      String shardId = cloudDesc.getShardId();
      slice = coll.getSlice(shardId);
      if (slice == null) {
        throw new SolrException(
            SolrException.ErrorCode.BAD_REQUEST, "No shard " + shardId + " in " + coll);
      }
    }
    return isShardLeader(req, slice.getName());
  }

  /** Check if we're the shard leader, if it's not apparent from the req params. */
  private static boolean isShardLeader(SolrQueryRequest req, String shardId) {
    CloudDescriptor cloudDesc = req.getCore().getCoreDescriptor().getCloudDescriptor();
    Replica leaderReplica;
    try {
      leaderReplica =
          req.getCore()
              .getCoreContainer()
              .getZkController()
              .getZkStateReader()
              .getLeaderRetry(cloudDesc.getCollectionName(), shardId);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new ZooKeeperException(SolrException.ErrorCode.SERVER_ERROR, "", e);
    }
    return leaderReplica.getName().equals(cloudDesc.getCoreNodeName());
  }

  @Override
  public void processRollback(final RollbackUpdateCommand cmd) throws IOException {
    super.processRollback(cmd);
    // TODO: We can't/shouldn't support this ?
  }

  private boolean shouldMirrorCommit(SolrQueryRequest req) {
    CloudDescriptor cd = req.getCore().getCoreDescriptor().getCloudDescriptor();
    if (cd != null) {
      String shardId = cd.getShardId();
      ClusterState clusterState =
          req.getCore().getCoreContainer().getZkController().getClusterState();
      DocCollection coll = clusterState.getCollection(cd.getCollectionName());
      String firstShard = new TreeMap<>(coll.getSlicesMap()).keySet().iterator().next();
      if (!shardId.equals(firstShard)) {
        return false;
      }
      return isShardLeader(req, shardId);
    } else {
      return false;
    }
  }

  @Override
  public void processCommit(CommitUpdateCommand cmd) throws IOException {
    log.debug("process commit cmd={}", cmd);
    if (next != null) {
      next.processCommit(cmd);
      producerMetrics.getLocal().inc();
    }
    if (!mirrorCommits) {
      return;
    }
    UpdateRequest req = createMirrorRequest();
    // mirror only once from the first shard leader
    boolean shouldMirror = shouldMirrorCommit(cmd.getReq());
    if (doMirroring && shouldMirror) {
      req.setParam(UpdateParams.COMMIT, "true");
      // transfer other params
      if (cmd.optimize) {
        req.setParam(UpdateParams.OPTIMIZE, "true");
      }
      if (cmd.softCommit) {
        req.setParam(UpdateParams.SOFT_COMMIT, "true");
      }
      if (cmd.prepareCommit) {
        req.setParam(UpdateParams.PREPARE_COMMIT, "true");
      }
      if (cmd.waitSearcher) {
        req.setParam(UpdateParams.WAIT_SEARCHER, "true");
      }
      if (cmd.openSearcher) {
        req.setParam(UpdateParams.OPEN_SEARCHER, "true");
      }
      if (cmd.expungeDeletes) {
        req.setParam(UpdateParams.EXPUNGE_DELETES, "true");
      }
      if (cmd.maxOptimizeSegments != 0) {
        req.setParam(UpdateParams.MAX_OPTIMIZE_SEGMENTS, Integer.toString(cmd.maxOptimizeSegments));
      }
      log.debug(" --doMirroring commit req={}", req);
      try {
        requestMirroringHandler.mirror(req);
        producerMetrics.getSubmitted().inc();
        producerMetrics.getSubmittedCommit().inc();
      } catch (Exception e) {
        log.error("mirror submit failed", e);
        producerMetrics.getSubmitError().inc();
        producerMetrics.getSubmittedCommitError().inc();
        throw new SolrException(SERVER_ERROR, "mirror submit failed", e);
      }

    } else {
      log.debug(
          " -- skip commit mirroring, doMirroring={}, shouldMirror={}", doMirroring, shouldMirror);
    }
  }

  @Override
  public final void finish() throws IOException {
    super.finish();
  }

  // package private for testing
  static class ObjectSizeEstimator {
    /** Sizes of primitive classes. */
    private static final IdentityHashMap<Class<?>, Integer> primitiveSizes =
        new IdentityHashMap<>();

    static {
      primitiveSizes.put(boolean.class, 1);
      primitiveSizes.put(Boolean.class, 1);
      primitiveSizes.put(byte.class, 1);
      primitiveSizes.put(Byte.class, 1);
      primitiveSizes.put(char.class, Character.BYTES);
      primitiveSizes.put(Character.class, Character.BYTES);
      primitiveSizes.put(short.class, Short.BYTES);
      primitiveSizes.put(Short.class, Short.BYTES);
      primitiveSizes.put(int.class, Integer.BYTES);
      primitiveSizes.put(Integer.class, Integer.BYTES);
      primitiveSizes.put(float.class, Float.BYTES);
      primitiveSizes.put(Float.class, Float.BYTES);
      primitiveSizes.put(double.class, Double.BYTES);
      primitiveSizes.put(Double.class, Double.BYTES);
      primitiveSizes.put(long.class, Long.BYTES);
      primitiveSizes.put(Long.class, Long.BYTES);
    }

    public static long estimate(SolrInputDocument doc) {
      if (doc == null) return 0L;
      long size = 0;
      for (SolrInputField inputField : doc.values()) {
        size += primitiveEstimate(inputField.getName(), 0L);
        size += estimate(inputField.getValue());
      }

      if (doc.hasChildDocuments()) {
        for (SolrInputDocument childDoc : doc.getChildDocuments()) {
          size += estimate(childDoc);
        }
      }
      return size;
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    static long estimate(Object obj) {
      if (obj instanceof SolrInputDocument) {
        return estimate((SolrInputDocument) obj);
      }

      if (obj instanceof Map) {
        return estimate((Map) obj);
      }

      if (obj instanceof Collection) {
        return estimate((Collection) obj);
      }

      return primitiveEstimate(obj, 0L);
    }

    private static long primitiveEstimate(Object obj, long def) {
      if (obj == null) return def;
      Class<?> clazz = obj.getClass();
      if (clazz.isPrimitive()) {
        return primitiveSizes.get(clazz);
      }
      if (obj instanceof String) {
        return ((String) obj).length() * (long) Character.BYTES;
      }
      return def;
    }

    private static long estimate(Map<Object, Object> map) {
      if (map.isEmpty()) return 0;
      long size = 0;
      for (Map.Entry<Object, Object> entry : map.entrySet()) {
        size += primitiveEstimate(entry.getKey(), 0L);
        size += estimate(entry.getValue());
      }
      return size;
    }

    private static long estimate(@SuppressWarnings({"rawtypes"}) Collection collection) {
      if (collection.isEmpty()) return 0;
      long size = 0;
      for (Object obj : collection) {
        size += estimate(obj);
      }
      return size;
    }
  }
}
