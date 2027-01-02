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
package org.apache.solr.search.join;

import java.io.Closeable;
import java.io.IOException;
import java.io.OutputStream;
import java.lang.invoke.MethodHandles;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.join.ScoreMode;
import org.apache.lucene.store.Directory;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.params.CommonParams;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.core.CloseHook;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.core.DirectoryFactory;
import org.apache.solr.core.DirectoryFactory.DirContext;
import org.apache.solr.core.SolrCore;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.request.SolrQueryRequestBase;
import org.apache.solr.request.SolrRequestInfo;
import org.apache.solr.response.QueryResponseWriter;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.solr.search.QParser;
import org.apache.solr.search.QParserPlugin;
import org.apache.solr.search.SolrIndexSearcher;
import org.apache.solr.search.SyntaxError;
import org.apache.solr.search.join.auxindexjoin.AuxIndexJoinConfig;
import org.apache.solr.search.join.auxindexjoin.AuxIndexManager;
import org.apache.solr.util.RefCounted;
import org.apache.solr.util.plugin.SolrCoreAware;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Query parser exercising {@link AuxIndexManager} inside a {@link SolrCore}: it mimics {@link
 * ScoreJoinQParserPlugin}'s local parameters, but resolves matches through the sidecar join index
 * instead of {@link org.apache.lucene.search.join.JoinUtil}. Local parameters:
 *
 * <ul>
 *   <li>from - "foreign key" field name, collected while enumerating the subordinate query (the
 *       local parameter value).
 *   <li>fromIndex - optional core name to run the subordinate query against, when it differs from
 *       this core; cross-core joins are the reason {@link AuxIndexManager} exists in the first
 *       place, so this mirrors {@link ScoreJoinQParserPlugin}'s <code>fromIndex</code>, including
 *       SolrCloud alias/collection resolution via {@link ScoreJoinQParserPlugin#getCoreName}.
 *   <li>to - "primary key" field name looked up in this core's index.
 *   <li>score - <code>none</code> (default) for a constant score, or <code>max</code> to score a
 *       document as the best of the subordinate query's scores joined to it.
 * </ul>
 *
 * Example: {@code q={!aijoin from=manu_id_s to=id fromIndex=products}foo}.
 *
 * <p>Unlike {@link ScoreJoinQParserPlugin.OtherCoreJoinQuery}, which only borrows the from-side
 * searcher long enough to build a self-contained {@code Query} in {@code createWeight}, an {@link
 * org.apache.solr.search.join.auxindexjoin.AuxIndexJoinQuery} keeps reading the from-side searcher
 * on every {@code scorerSupplier} call (it may lazily build missing pair columns per to-segment),
 * so a cross-core from-searcher is pinned open for the whole request via {@link
 * SolrRequestInfo#addCloseHook}, the same mechanism {@link
 * org.apache.solr.search.JoinQuery.JoinQueryWeight} uses for the regular {@code {!join}}.
 *
 * <p>One {@link AuxIndexManager} is opened per sidecar directory in {@link #inform(SolrCore)},
 * backed by a directory under the core's dataDir (configurable via the {@code dir} init parameter,
 * resolved relative to dataDir unless absolute), and closed when the last core using it closes --
 * see {@link SharedManagers} for why it outlives a single core. The remaining init parameters
 * mirror {@link AuxIndexJoinConfig}: {@code singleFieldPerSegment}, {@code blockingRefresh}, {@code
 * useFromSideThreads}, {@code wipeOnVersionMismatch}, {@code sweepSamplingInterval} (seconds), and
 * the sidecar's compaction knobs {@code mergeSegmentsAtOnce}, {@code maxPairsPerSegment} and {@code
 * minDeadPercentToPurge}. This sidecar always belongs to the "to" side core -- the one this plugin
 * is registered in.
 *
 * <p><b>Why this implements {@link QueryResponseWriter}:</b> {@link
 * org.apache.solr.core.SolrResourceLoader}'s {@code awareCompatibility} allowlist (see SOLR-8311)
 * only lets specific plugin base types implement {@link SolrCoreAware}, and {@code QParserPlugin}
 * isn't one of them, so a plain {@code implements SolrCoreAware} fails core load with "Invalid
 * 'Aware' object". {@code QueryResponseWriter} is on the allowlist and happens to be the cheapest
 * interface there to satisfy (two abstract methods, both unreachable stubs below -- this class is
 * never registered as a {@code <queryResponseWriter>}). This is safe here specifically because
 * {@code QParserPlugin} instances are loaded once per core load/reload via {@link
 * org.apache.solr.core.PluginBag}, exactly like the already-whitelisted {@link
 * org.apache.solr.handler.component.SearchComponent} -- never created ad-hoc per request ({@link
 * QParser#getParser(String, SolrQueryRequest)} resolves the already registered instance via {@code
 * req.getCore().getQueryPlugin(name)}).
 *
 * @lucene.experimental
 *     <p>This is experimental API and subject to change.
 */
public class AuxIndexJoinQParserPlugin extends QParserPlugin
    implements QueryResponseWriter, SolrCoreAware {

  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  /**
   * Init parameter: directory holding the sidecar join index, resolved against the core's dataDir
   * unless absolute. Defaults to {@value #DEFAULT_DIR}.
   */
  public static final String DIR = "dir";

  public static final String NAME = "auxIndexJoin";

  public static final String DEFAULT_DIR = "aux-index-join";

  /** Init parameter: whether each pair column is flushed into its own sidecar segment. */
  public static final String SINGLE_FIELD_PER_SEGMENT = "singleFieldPerSegment";

  /** Init parameter: whether writing a batch of pair columns blocks until it is searchable. */
  public static final String BLOCKING_REFRESH = "blockingRefresh";

  /**
   * Init parameter: whether loading from-side leaves that feed a join build is parallelized across
   * executor threads. Defaults to {@code true}.
   */
  public static final String USE_FROM_SIDE_THREADS = "useFromSideThreads";

  /**
   * Init parameter: whether opening the join index wipes a pre-existing on-disk index recorded with
   * a different Solr major version. Defaults to {@code true}.
   */
  public static final String WIPE_ON_VERSION_MISMATCH = "wipeOnVersionMismatch";

  /**
   * Init parameter: how often (in seconds) {@code AuxIndexManager.onCreateWeight} samples searcher
   * state for the dead-pair reaper. Non-positive means sample on every call. Defaults to 60.
   */
  public static final String SWEEP_SAMPLING_INTERVAL = "sweepSamplingInterval";

  /**
   * Init parameter: how many sidecar segments one compaction folds into a single doc-aligned one.
   * Also the floor below which no compaction is proposed at all, so it belongs below the segment
   * count the sidecar runs at. See {@link AuxIndexJoinConfig#setMergeSegmentsAtOnce}.
   */
  public static final String MERGE_SEGMENTS_AT_ONCE = "mergeSegmentsAtOnce";

  /**
   * Init parameter: how many pair columns a sidecar segment may already carry and still be
   * compacted again -- what makes compaction converge. See {@link
   * AuxIndexJoinConfig#setMaxPairsPerSegment}.
   */
  public static final String MAX_PAIRS_PER_SEGMENT = "maxPairsPerSegment";

  /**
   * Init parameter: how many bytes a purge has to reclaim before it rewrites a segment just to drop
   * the columns dead in it. See {@link AuxIndexJoinConfig#setMinReclaimableBytesToPurge}.
   */
  public static final String MIN_RECLAIMABLE_BYTES_TO_PURGE = "minReclaimableBytesToPurge";

  /**
   * Init parameter: how often, in milliseconds, the sidecar is committed -- writing a batch only
   * flushes it. See {@link AuxIndexJoinConfig#setCommitIntervalMs}.
   */
  public static final String COMMIT_INTERVAL_MS = "commitIntervalMs";

  /**
   * Init parameter: name of the Lucene codec the sidecar is written with. See {@link
   * AuxIndexJoinConfig#setCodecName}.
   */
  public static final String CODEC_NAME = "codecName";

  private String configuredDir = DEFAULT_DIR;
  private final AuxIndexJoinConfig joinIndexConfig = new AuxIndexJoinConfig();

  private volatile AuxIndexManager joinIndex;

  /** The sidecar this core's joins run through; package-private for tests. */
  AuxIndexManager getJoinIndex() {
    return joinIndex;
  }

  @Override
  public void init(NamedList<?> args) {
    super.init(args);
    if (args != null) {
      SolrParams params = args.toSolrParams();
      configuredDir = params.get(DIR, DEFAULT_DIR);
      joinIndexConfig.setSingleFieldPerSegment(
          params.getBool(SINGLE_FIELD_PER_SEGMENT, joinIndexConfig.getSingleFieldPerSegment()));
      joinIndexConfig.setBlockingRefresh(
          params.getBool(BLOCKING_REFRESH, joinIndexConfig.getBlockingRefresh()));
      joinIndexConfig.setUseFromSideThreads(
          params.getBool(USE_FROM_SIDE_THREADS, joinIndexConfig.getUseFromSideThreads()));
      joinIndexConfig.setWipeOnVersionMismatch(
          params.getBool(WIPE_ON_VERSION_MISMATCH, joinIndexConfig.getWipeOnVersionMismatch()));
      joinIndexConfig.setSweepSamplingInterval(
          params.getLong(SWEEP_SAMPLING_INTERVAL, 60), TimeUnit.SECONDS);
      joinIndexConfig.setMergeSegmentsAtOnce(
          params.getInt(MERGE_SEGMENTS_AT_ONCE, joinIndexConfig.getMergeSegmentsAtOnce()));
      joinIndexConfig.setMaxPairsPerSegment(
          params.getInt(MAX_PAIRS_PER_SEGMENT, joinIndexConfig.getMaxPairsPerSegment()));
      joinIndexConfig.setMinReclaimableBytesToPurge(
          params.getLong(
              MIN_RECLAIMABLE_BYTES_TO_PURGE, joinIndexConfig.getMinReclaimableBytesToPurge()));
      joinIndexConfig.setCommitIntervalMs(
          params.getLong(COMMIT_INTERVAL_MS, joinIndexConfig.getCommitIntervalMs()));
      joinIndexConfig.setCodecName(params.get(CODEC_NAME, joinIndexConfig.getCodecName()));
    }
  }

  @Override
  public void inform(SolrCore core) {
    Path path = Path.of(configuredDir);
    if (!path.isAbsolute()) {
      path = Path.of(core.getDataDir()).resolve(path);
    } else {
      core.getCoreContainer().assertPathAllowed(path);
    }
    final String sidecarPath = path.toAbsolutePath().normalize().toString();
    final SharedManagers sidecars = SharedManagers.of(core);
    try {
      joinIndex = sidecars.acquire(sidecarPath, core, joinIndexConfig);
    } catch (IOException | RuntimeException e) {
      throw new SolrException(
          SolrException.ErrorCode.SERVER_ERROR, "Failed to open AuxIndexManager at " + path, e);
    }
    core.addCloseHook(
        new CloseHook() {
          @Override
          public void preClose(SolrCore core) {
            sidecars.release(sidecarPath);
          }
        });
  }

  /**
   * The {@link AuxIndexManager}s open in one {@link CoreContainer}, keyed by sidecar directory and
   * ref-counted by the cores using them.
   *
   * <p>Sharing is what makes a core reload work at all. The sidecar's {@link
   * org.apache.lucene.index.IndexWriter} holds a {@code write.lock} that is exclusive per path
   * within a JVM, and a reload fully builds the new {@link SolrCore} -- running {@link
   * #inform(SolrCore)} on this plugin's new instance -- before closing the old one, so for a while
   * both cores want the same sidecar. Opening a second manager there fails with {@link
   * org.apache.lucene.store.LockObtainFailedException}, and with it the reload; joining the open
   * one instead lets the last core to close it release the writer and the directory. That mirrors
   * how a reload passes the main index' {@link org.apache.solr.update.SolrCoreState}, and with it
   * the live {@code IndexWriter}, on to the new core; it also keeps the pair columns built so far
   * warm across the reload, which is desirable anyway since a reload changes no doc ids.
   *
   * <p>This registry has to outlive a single {@link SolrCore}, but nothing longer, so it lives in
   * the {@link CoreContainer}'s {@link org.apache.solr.common.util.ObjectCache}: the container is
   * the same object across a reload, and {@code CoreContainer#shutdown} closes every core before
   * closing that cache, so the close hooks above always run first and this {@link #close()} only
   * ever sees leaks. Compare {@code CachingDirectoryFactory#byPathCache}, which ref-counts
   * Directories by path the same way and survives a reload by living on the {@code
   * DirectoryFactory} that the new core inherits from the shared {@code SolrCoreState}.
   *
   * <p>The {@link AuxIndexJoinConfig} of the core that opened a manager stays in effect: a reload
   * changing the init parameters only takes them into account once the sidecar is closed and
   * reopened, i.e. when every core using it has been unloaded.
   */
  static final class SharedManagers implements Closeable {

    private static final String OBJECT_CACHE_KEY =
        AuxIndexJoinQParserPlugin.class.getName() + ".sidecars";

    private final Map<String, SharedManager> open = new HashMap<>();

    /** The registry of the core's container, created on first use. */
    static SharedManagers of(SolrCore core) {
      return core.getCoreContainer()
          .getObjectCache()
          .computeIfAbsent(OBJECT_CACHE_KEY, SharedManagers.class, key -> new SharedManagers());
    }

    /** Opens the sidecar at the given path, or joins the manager already open there. */
    synchronized AuxIndexManager acquire(String path, SolrCore core, AuxIndexJoinConfig config)
        throws IOException {
      SharedManager shared = open.get(path);
      if (shared != null) {
        shared.refCount++;
        if (!Objects.equals(shared.directoryFactory, core.getDirectoryFactory())) {
          // a reload that doesn't pass its SolrCoreState on (the index dir changed) brings a new
          // DirectoryFactory: the sidecar keeps the directory it was opened with, which the old
          // factory closes when the old core goes away
          log.warn(
              "AuxIndexManager at {} is shared with a core using another DirectoryFactory; "
                  + "reload this core once the previous one is closed if the sidecar stops working",
              path);
        }
        log.info(
            "Joining the AuxIndexManager open at {}, now used by {} cores", path, shared.refCount);
        return shared.manager;
      }
      DirectoryFactory directoryFactory = core.getDirectoryFactory();
      Directory directory =
          directoryFactory.get(path, DirContext.DEFAULT, core.getSolrConfig().indexConfig.lockType);
      try {
        AuxIndexManager manager = new AuxIndexManager(directory, config);
        open.put(path, new SharedManager(manager, directoryFactory, directory));
        return manager;
      } catch (IOException | RuntimeException e) {
        try {
          directoryFactory.release(directory);
        } catch (IOException releaseException) {
          e.addSuppressed(releaseException);
        }
        throw e;
      }
    }

    /** Drops one core's usage of the sidecar at the given path, closing it when it was the last. */
    synchronized void release(String path) {
      SharedManager shared = open.get(path);
      if (shared == null) {
        log.warn("No AuxIndexManager open at {} to release", path);
        return;
      }
      if (--shared.refCount > 0) {
        log.info("Keeping the AuxIndexManager at {} open for {} cores", path, shared.refCount);
        return;
      }
      open.remove(path);
      shared.close();
    }

    /**
     * Closes whatever is left when the container's ObjectCache goes down. Every core has been
     * closed by then, so an entry surviving to here means a close hook didn't run -- close it
     * rather than leak the writer past the container.
     */
    @Override
    public synchronized void close() {
      for (Map.Entry<String, SharedManager> entry : open.entrySet()) {
        log.warn("AuxIndexManager at {} was still open at container shutdown", entry.getKey());
        entry.getValue().close();
      }
      open.clear();
    }

    /** One open sidecar: the manager, what it was opened with, and the cores using it. */
    private static final class SharedManager {

      private final AuxIndexManager manager;
      private final DirectoryFactory directoryFactory;
      private final Directory directory;
      private int refCount = 1;

      private SharedManager(
          AuxIndexManager manager, DirectoryFactory directoryFactory, Directory directory) {
        this.manager = manager;
        this.directoryFactory = directoryFactory;
        this.directory = directory;
      }

      private void close() {
        try {
          manager.close();
        } catch (IOException e) {
          log.warn("Failed closing AuxIndexManager", e);
        } finally {
          try {
            directoryFactory.release(directory);
          } catch (IOException e) {
            log.warn("Failed releasing AuxIndexManager directory {}", directory, e);
          }
        }
      }
    }
  }

  // QueryResponseWriter stubs, unreachable: implemented only to satisfy SolrCoreAware's allowlist,
  // see the class javadoc. This plugin is never registered as a <queryResponseWriter>.

  @Override
  public void write(
      OutputStream out, SolrQueryRequest request, SolrQueryResponse response, String contentType) {
    throw new UnsupportedOperationException(
        AuxIndexJoinQParserPlugin.class.getSimpleName()
            + " is a QParserPlugin, not a QueryResponseWriter");
  }

  @Override
  public String getContentType(SolrQueryRequest request, SolrQueryResponse response) {
    throw new UnsupportedOperationException(
        AuxIndexJoinQParserPlugin.class.getSimpleName()
            + " is a QParserPlugin, not a QueryResponseWriter");
  }

  @Override
  public QParser createParser(
      String qstr, SolrParams localParams, SolrParams params, SolrQueryRequest req) {
    return new QParser(qstr, localParams, params, req) {
      @Override
      public Query parse() throws SyntaxError {
        if (joinIndex == null) {
          throw new SolrException(
              SolrException.ErrorCode.SERVER_ERROR,
              "AuxIndexJoinQParserPlugin is not initialized; is it registered as a <queryParser>?");
        }
        final String fromField = getParam("from");
        final String toField = getParam("to");
        ScoreJoinQParserPlugin.requireFromAndTo(fromField, toField);
        final String score = localParams.get(ScoreJoinQParserPlugin.SCORE);
        final ScoreMode scoreMode = score == null ? ScoreMode.None : ScoreModeParser.parse(score);
        if (scoreMode != ScoreMode.None && scoreMode != ScoreMode.Max) {
          throw new SyntaxError("Only score=none and score=max are supported, not: " + score);
        }
        final String fromIndex = localParams.get("fromIndex");
        final String v = localParams.get(CommonParams.VALUE);
        final String myCore = req.getCore().getCoreDescriptor().getName();

        final Query fromQuery;
        final IndexSearcher fromSearcher;
        ExecutorService fromExecutor;
        if (fromIndex != null && !fromIndex.equals(myCore)) {
          CoreContainer container = req.getCoreContainer();
          String coreName =
              ScoreJoinQParserPlugin.getCoreName(
                  fromIndex, container, req.getCore(), toField, fromField, localParams);
          SolrCore fromCore = container.getCore(coreName);
          if (fromCore == null) {
            throw new SolrException(
                SolrException.ErrorCode.BAD_REQUEST, "Cross-core join: no such core " + coreName);
          }
          SolrRequestInfo info = SolrRequestInfo.getRequestInfo();
          if (info == null) {
            fromCore.close();
            throw new SolrException(
                SolrException.ErrorCode.BAD_REQUEST,
                "Cross-core auxIndexJoin must have SolrRequestInfo");
          }
          // released once this request completes: the from-side searcher is read on every
          // scorerSupplier() call, not just while building this query, so it must outlive parse()
          info.addCloseHook(fromCore);
          try (SolrQueryRequestBase otherReq = new SolrQueryRequestBase(fromCore, params)) {
            fromQuery = QParser.getParser(v, otherReq).getQuery();
          }
          RefCounted<SolrIndexSearcher> fromRef = fromCore.getSearcher(false, true, null);
          info.addCloseHook(fromRef::decref);
          fromSearcher = fromRef.get();
          fromExecutor = (ExecutorService) fromCore.getCoreContainer().getIndexSearcherExecutor();
        } else {
          fromQuery = subQuery(v, null).getQuery();
          fromSearcher = req.getSearcher();
          fromExecutor = (ExecutorService) req.getCoreContainer().getIndexSearcherExecutor();
        }

        return joinIndex.newJoinQuery(
            fromField, fromQuery, fromSearcher, toField, fromExecutor, scoreMode);
      }
    };
  }
}
