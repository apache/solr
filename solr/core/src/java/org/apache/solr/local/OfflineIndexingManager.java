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
package org.apache.solr.local;

import java.io.IOException;
import java.io.OutputStream;
import java.io.Serializable;
import java.lang.invoke.MethodHandles;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.commons.io.file.PathUtils;
import org.apache.lucene.index.SegmentInfos;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FSDirectory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.solr.client.solrj.SolrServerException;
import org.apache.solr.client.solrj.embedded.EmbeddedSolrServer;
import org.apache.solr.client.solrj.util.SolrIdentifierValidator;
import org.apache.solr.cloud.api.collections.CollectionHandlingUtils;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.SolrException.ErrorCode;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.cloud.CompositeIdRouter;
import org.apache.solr.common.cloud.DocCollection;
import org.apache.solr.common.cloud.DocCollection.CollectionStateProps;
import org.apache.solr.common.cloud.DocRouter;
import org.apache.solr.common.cloud.Slice;
import org.apache.solr.common.cloud.Slice.SliceStateProps;
import org.apache.solr.common.cloud.ZkStateReader;
import org.apache.solr.common.util.Hash;
import org.apache.solr.common.util.StrUtils;
import org.apache.solr.core.ConfigSetService;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.core.SolrCore;
import org.apache.solr.core.backup.BackupFilePaths;
import org.apache.solr.core.backup.BackupId;
import org.apache.solr.core.backup.BackupManager;
import org.apache.solr.core.backup.BackupProperties;
import org.apache.solr.core.backup.ShardBackupId;
import org.apache.solr.core.backup.ShardBackupMetadata;
import org.apache.solr.core.backup.repository.BackupRepository;
import org.apache.solr.core.backup.repository.BackupRepositorySupplier;
import org.apache.solr.handler.IncrementalShardBackup;
import org.apache.solr.handler.IncrementalShardBackup.IncrementalShardSnapshotResponse;
import org.apache.solr.schema.SchemaField;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Builds a collection offline, as a new point of an incremental backup that the Collections API
 * RESTORE command can create the collection from. Designed for distributed jobs such as Spark: the
 * manager is {@link Serializable}, and every step is one method call.
 *
 * <ol>
 *   <li>The driver calls {@link #builder} and {@link Builder#start()}.
 *   <li>Each document goes to indexing core {@link #coreFor(String)}, out of {@link
 *       #getNumCores()}. Cores are grouped by shard, so a shard's documents are spread over several
 *       cores, which index in parallel.
 *   <li>Each core is built with {@link #indexCore}, which stages it in the backup repository.
 *   <li>Each shard is built with {@link #mergeAndUpload}, which merges the shard's staged cores and
 *       uploads the result as that shard of the backup.
 *   <li>The driver calls {@link #finish()}, which makes the backup point visible to RESTORE and
 *       removes the staged cores.
 * </ol>
 *
 * <p>Instead of steps 3 and 4, a process that builds a shard's whole core itself can upload it with
 * {@link #uploadShard}.
 *
 * <p>Steps 3 and 4 may be retried, also concurrently: each attempt stages into its own location.
 * Documents must go to the same core on every attempt, which {@link #coreFor(String)} ensures.
 *
 * <p>Build only one backup point at a time for a given backup name, and don't purge the backup with
 * DELETEBACKUP while a build runs: until {@link #finish()}, the build's files look unused.
 */
public final class OfflineIndexingManager implements Serializable {
  private static final long serialVersionUID = 1L;
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  /** Written last into a staged core's directory, holding its number of documents. */
  private static final String STAGED_MARKER = "staged.complete";

  private static final String STAGING_DIR_PREFIX = "offline_staging_";

  /** Seed of the hash that spreads a shard's documents over its cores, see {@link #coreFor}. */
  private static final int CORE_HASH_SEED = 0x5eed;

  private static final int ADD_BATCH_SIZE = 1000;

  private static final Pattern CONFIG_NAME = Pattern.compile("[A-Za-z0-9_][A-Za-z0-9._-]*");

  private static final CompositeIdRouter ROUTER = new CompositeIdRouter();

  private final BackupRepositorySupplier repositorySupplier;
  private final String backupName;
  private final String collection;
  private final String configName;
  private final Map<String, byte[]> configSetFiles;
  private final int numShards;
  private final int numCores;
  private final String routerField;
  private final Integer maxSegmentsPerShard;
  private final Map<String, String> extraProperties;
  private final URI backupPath;
  private final BackupId backupId;

  /** Unique to this build, so a new build never uses cores staged by an abandoned one. */
  private final String buildToken;

  private transient List<DocRouter.Range> shardRanges;

  private OfflineIndexingManager(Builder builder, URI backupPath, BackupId backupId) {
    this.repositorySupplier = builder.repositorySupplier;
    this.backupName = builder.backupName;
    this.collection = builder.collection;
    this.configName = builder.configName;
    this.configSetFiles = builder.configSetFiles;
    this.numShards = builder.numShards;
    this.numCores = builder.numCores;
    this.routerField = builder.routerField;
    this.maxSegmentsPerShard = builder.maxSegmentsPerShard;
    this.extraProperties = builder.extraProperties;
    this.backupPath = backupPath;
    this.backupId = backupId;
    this.buildToken = UUID.randomUUID().toString();
  }

  /**
   * Starts describing a build.
   *
   * @param repositorySupplier creates the repository holding the backup, in every process
   * @param location the location in the repository holding the backup, e.g. {@code s3:/backups}
   * @param backupName the name of the backup; each build adds a new point to it
   * @param collection the collection name recorded in the backup
   */
  public static Builder builder(
      BackupRepositorySupplier repositorySupplier,
      String location,
      String backupName,
      String collection) {
    return new Builder(repositorySupplier, location, backupName, collection);
  }

  public int getNumShards() {
    return numShards;
  }

  public int getNumCores() {
    return numCores;
  }

  public int getBackupId() {
    return backupId.getId();
  }

  /** The name of a shard, {@code shard1} to {@code shardN}. */
  public String shardName(int shard) {
    checkIndex(shard, numShards, "shard");
    return "shard" + (shard + 1);
  }

  // Routing

  /** The shard, from 0, whose hash range holds the route key, as SolrCloud would route it. */
  public int shardFor(String routeKey) {
    if (routeKey == null) {
      throw new SolrException(ErrorCode.BAD_REQUEST, "A route key is required for routing");
    }
    final int hash = ROUTER.sliceHash(routeKey, null, null, null);
    final List<DocRouter.Range> ranges = shardRanges();
    for (int shard = 0; shard < ranges.size(); shard++) {
      if (ranges.get(shard).includes(hash)) {
        return shard;
      }
    }
    throw new IllegalStateException("No shard range holds hash " + hash);
  }

  /**
   * The indexing core, from 0 to {@link #getNumCores()} - 1, that a document goes to. The core is
   * one of those of the document's shard, chosen by a second hash of the route key, so a document
   * always goes to the same core and copies of it end up together.
   *
   * @param routeKey the document's id, or the value of its {@code routerField} if one is set
   */
  public int coreFor(String routeKey) {
    final int shard = shardFor(routeKey);
    final int hash = Hash.murmurhash3_x86_32(routeKey, 0, routeKey.length(), CORE_HASH_SEED);
    return firstCoreOf(shard) + Math.floorMod(hash, numCoresOf(shard));
  }

  /** The shard an indexing core belongs to. */
  public int shardOfCore(int core) {
    checkIndex(core, numCores, "core");
    for (int shard = numShards - 1; shard >= 0; shard--) {
      if (core >= firstCoreOf(shard)) {
        return shard;
      }
    }
    throw new IllegalStateException("No shard for core " + core);
  }

  /** A shard's cores are contiguous; the numbers of cores of shards differ by one at most. */
  private int firstCoreOf(int shard) {
    return shard * (numCores / numShards) + Math.min(shard, numCores % numShards);
  }

  private int numCoresOf(int shard) {
    return numCores / numShards + (shard < numCores % numShards ? 1 : 0);
  }

  private List<DocRouter.Range> shardRanges() {
    if (shardRanges == null) {
      shardRanges = ROUTER.partitionRange(numShards, ROUTER.fullRange());
    }
    return shardRanges;
  }

  // Building

  /**
   * Indexes documents into indexing core {@code core}, then stages the core in the backup
   * repository for {@link #mergeAndUpload}. Every core must be indexed, even with no documents.
   *
   * @param docs the documents for which {@link #coreFor(String)} is {@code core}; any other
   *     document fails the call, as it would end up in the wrong shard
   * @return the number of documents in the core
   */
  public int indexCore(int core, Iterator<SolrInputDocument> docs)
      throws IOException, SolrServerException {
    checkIndex(core, numCores, "core");
    final URI attemptDir;
    final int numDocs;
    try (LocalCore local = new LocalCore("core" + core)) {
      final String routeField = local.routeField();
      final List<SolrInputDocument> batch = new ArrayList<>(ADD_BATCH_SIZE);
      while (docs.hasNext()) {
        final SolrInputDocument doc = docs.next();
        checkRouting(doc, routeField, core);
        batch.add(doc);
        if (batch.size() == ADD_BATCH_SIZE) {
          local.server.add(batch);
          batch.clear();
        }
      }
      if (!batch.isEmpty()) {
        local.server.add(batch);
      }
      local.server.commit();
      numDocs = local.numDocs();
      final Path indexDir = local.indexDir();
      local.shutdown();
      if (!Files.isDirectory(indexDir)) {
        throw new SolrException(
            ErrorCode.BAD_REQUEST,
            "The index of core "
                + core
                + " is not on disk; the configset must use a file-system DirectoryFactory");
      }

      try (BackupRepository repository = repositorySupplier.get();
          Directory dir = FSDirectory.open(indexDir)) {
        final URI coreDir = stagingCoreDir(repository, core);
        attemptDir = repository.resolveDirectory(coreDir, UUID.randomUUID().toString());
        repository.createDirectory(stagingDir(repository));
        repository.createDirectory(coreDir);
        repository.createDirectory(attemptDir);
        for (String file : SegmentInfos.readLatestCommit(dir).files(true)) {
          repository.copyIndexFileFrom(dir, file, attemptDir, file);
        }
        // Written last: only a completely staged attempt is merged
        try (OutputStream out =
            repository.createOutput(repository.resolve(attemptDir, STAGED_MARKER))) {
          out.write(Integer.toString(numDocs).getBytes(StandardCharsets.UTF_8));
        }
      }
    }
    if (log.isInfoEnabled()) {
      log.info(
          "Staged core {} of {} with {} documents at {}",
          core,
          shardName(shardOfCore(core)),
          numDocs,
          attemptDir);
    }
    return numDocs;
  }

  private void checkRouting(SolrInputDocument doc, String routeField, int core) {
    final Object routeValue = doc.getFieldValue(routeField);
    if (routeValue == null) {
      throw new SolrException(
          ErrorCode.BAD_REQUEST, "A document has no value for routing field " + routeField);
    }
    final int expected = coreFor(routeValue.toString());
    if (expected != core) {
      throw new SolrException(
          ErrorCode.BAD_REQUEST,
          "Document "
              + routeValue
              + " belongs to core "
              + expected
              + ", not core "
              + core
              + "; partition documents with coreFor");
    }
  }

  /**
   * Merges the staged cores of a shard and uploads the result as that shard of the backup point.
   * The merged core gets the configset's index sort and merge policy.
   *
   * @param shard the shard, from 0 to {@link #getNumShards()} - 1
   * @return details of the upload
   */
  public IncrementalShardSnapshotResponse mergeAndUpload(int shard) throws Exception {
    checkIndex(shard, numShards, "shard");
    try (LocalCore local = new LocalCore(shardName(shard));
        BackupRepository repository = repositorySupplier.get()) {
      final List<Path> downloaded = new ArrayList<>();
      long expectedDocs = 0;
      for (int core = firstCoreOf(shard); core < firstCoreOf(shard) + numCoresOf(shard); core++) {
        final URI attemptDir = findStagedAttempt(repository, core);
        final Path localDir = local.home.resolve("staged").resolve("core" + core);
        Files.createDirectories(localDir);
        try (Directory dir = FSDirectory.open(localDir)) {
          for (String file : repository.listAll(attemptDir)) {
            if (!file.equals(STAGED_MARKER)) {
              repository.copyIndexFileTo(attemptDir, file, dir, file);
            }
          }
        }
        expectedDocs += readStagedNumDocs(repository, attemptDir);
        downloaded.add(localDir);
      }

      final int numDocs = local.server.mergeIndexes(downloaded);
      if (numDocs != expectedDocs) {
        throw new SolrException(
            ErrorCode.SERVER_ERROR,
            shardName(shard)
                + " has "
                + numDocs
                + " documents after merging, but its cores were staged with "
                + expectedDocs);
      }
      if (maxSegmentsPerShard != null) {
        local.server.optimize(true, true, maxSegmentsPerShard);
      }
      try (SolrCore core = local.container.getCore(local.coreName)) {
        return uploadShard(repository, core, shard);
      }
    }
  }

  /**
   * Uploads a core that a process built itself as one whole shard of the backup point, instead of
   * through {@link #indexCore} and {@link #mergeAndUpload}. Its latest commit is uploaded.
   *
   * @param server a server whose default core holds exactly the shard's documents
   * @param shard the shard, from 0 to {@link #getNumShards()} - 1
   * @return details of the upload
   */
  public IncrementalShardSnapshotResponse uploadShard(EmbeddedSolrServer server, int shard)
      throws Exception {
    checkIndex(shard, numShards, "shard");
    final String coreName = server.getDefaultCollection();
    try (SolrCore core = coreName == null ? null : server.getCoreContainer().getCore(coreName);
        BackupRepository repository = repositorySupplier.get()) {
      if (core == null) {
        throw new SolrException(
            ErrorCode.BAD_REQUEST, "The server has no default core, or no core " + coreName);
      }
      return uploadShard(repository, core, shard);
    }
  }

  private IncrementalShardSnapshotResponse uploadShard(
      BackupRepository repository, SolrCore core, int shard) throws Exception {
    final String shardName = shardName(shard);
    ensureNotFinalized(repository);
    final Optional<BackupId> latest = latestFinalizedBackupId(repository);
    final ShardBackupId previousShardBackupId =
        latest.isEmpty()
            ? null
            : BackupProperties.readFrom(
                    repository, backupPath, BackupFilePaths.getBackupPropsName(latest.get()))
                .getShardBackupIdFor(shardName)
                .orElse(null);

    uploadConfigSetIfAbsent(repository);

    final IncrementalShardSnapshotResponse response =
        new IncrementalShardBackup(
                repository,
                core,
                new BackupFilePaths(repository, backupPath),
                previousShardBackupId,
                new ShardBackupId(shardName, backupId),
                Optional.empty())
            .backup();
    response.shard = shardName;
    return response;
  }

  /**
   * Makes the backup point visible to RESTORE, once every shard is uploaded, and removes the staged
   * cores.
   *
   * @return the id of the backup point
   */
  public int finish() throws IOException {
    try (BackupRepository repository = repositorySupplier.get()) {
      ensureNotFinalized(repository);
      if (!repository.exists(configSetCompleteMarker(repository))) {
        throw new SolrException(
            ErrorCode.BAD_REQUEST,
            "Configset [" + configName + "] was not completely stored by any shard upload");
      }
      final BackupFilePaths paths = new BackupFilePaths(repository, backupPath);
      final Set<String> uploadedShards = new HashSet<>();
      for (ShardBackupId id : shardBackupIdsOfThisPoint(repository, paths)) {
        uploadedShards.add(id.getShardName());
      }
      final List<String> shardNames = new ArrayList<>(numShards);
      for (int shard = 0; shard < numShards; shard++) {
        shardNames.add(shardName(shard));
      }
      if (!uploadedShards.equals(new HashSet<>(shardNames))) {
        throw new SolrException(
            ErrorCode.BAD_REQUEST,
            "Backup point "
                + backupId.getId()
                + " has uploads for shards "
                + uploadedShards
                + ", but the collection has shards "
                + shardNames);
      }

      // Every file the shards reference must still be there, e.g. not removed by a purge
      final Set<String> indexFiles = Set.of(repository.listAllOrEmpty(paths.getIndexDir()));
      final BackupProperties props =
          BackupProperties.create(backupName, collection, collection, configName, extraProperties);
      int indexFileCount = 0;
      long indexBytes = 0;
      for (String shardName : shardNames) {
        final ShardBackupId shardBackupId =
            props.putAndGetShardBackupIdFor(shardName, backupId.getId());
        final ShardBackupMetadata metadata =
            ShardBackupMetadata.from(repository, paths.getShardBackupMetadataDir(), shardBackupId);
        for (String file : metadata.listUniqueFileNames()) {
          if (!indexFiles.contains(file)) {
            throw new SolrException(
                ErrorCode.SERVER_ERROR,
                "Index file "
                    + file
                    + " of "
                    + shardName
                    + " is missing from the backup; was the backup purged during the build?");
          }
        }
        indexFileCount += metadata.numFiles();
        indexBytes += metadata.totalSize();
      }
      props.countIndexFiles(indexFileCount, indexBytes / (1024.0 * 1024.0));

      final BackupManager backupManager =
          BackupManager.forOfflineBackup(repository, backupPath, backupId);
      backupManager.createZkStateDir();
      backupManager.writeCollectionState(collection, buildCollectionState(shardNames));
      // Written last: a backup point only becomes visible once its properties file exists
      backupManager.writeBackupProperties(props);
      deleteStaging(repository);
    }
    if (log.isInfoEnabled()) {
      log.info(
          "Finalized point {} of backup {} with {} shards",
          backupId.getId(),
          backupName,
          numShards);
    }
    return backupId.getId();
  }

  // Configset

  private URI configSetDir(BackupRepository repository) {
    return repository.resolveDirectory(
        backupPath,
        BackupFilePaths.getZkStateDir(backupId),
        BackupManager.CONFIG_STATE_DIR,
        configName);
  }

  /**
   * The marker written once the configset is completely stored. It sits beside the configset's
   * directory, not in it, so a restore doesn't copy it into the configset.
   */
  private URI configSetCompleteMarker(BackupRepository repository) {
    return repository.resolve(
        backupPath,
        BackupFilePaths.getZkStateDir(backupId),
        "configset_" + configName + ".complete");
  }

  /**
   * Stores the configset in the point, unless an upload already stored it completely. Without the
   * marker, e.g. after an upload crashed partway, the configset is written again in full.
   */
  private void uploadConfigSetIfAbsent(BackupRepository repository) throws IOException {
    final URI completeMarker = configSetCompleteMarker(repository);
    if (repository.exists(completeMarker)) {
      return;
    }
    final URI zkStateDir =
        repository.resolveDirectory(backupPath, BackupFilePaths.getZkStateDir(backupId));
    final URI dest = configSetDir(repository);
    repository.createDirectory(zkStateDir);
    repository.createDirectory(
        repository.resolveDirectory(zkStateDir, BackupManager.CONFIG_STATE_DIR));
    repository.createDirectory(dest);
    for (Map.Entry<String, byte[]> file : configSetFiles.entrySet()) {
      final String[] parts = file.getKey().split("/");
      for (int depth = 1; depth < parts.length; depth++) {
        final String[] parent = new String[depth];
        System.arraycopy(parts, 0, parent, 0, depth);
        repository.createDirectory(repository.resolveDirectory(dest, parent));
      }
      try (OutputStream out = repository.createOutput(repository.resolve(dest, parts))) {
        out.write(file.getValue());
      }
    }
    // Written last: the configset only counts as stored once every file is
    try (OutputStream out = repository.createOutput(completeMarker)) {
      out.write(configName.getBytes(StandardCharsets.UTF_8));
    }
    if (log.isInfoEnabled()) {
      log.info("Stored configset {} in backup point {}", configName, backupId.getId());
    }
  }

  /**
   * Builds the state RESTORE creates the collection from. Slices get the same hash ranges, in the
   * same order, as a collection created with this many shards would.
   */
  private DocCollection buildCollectionState(List<String> shardNames) {
    final List<DocRouter.Range> ranges = shardRanges();
    final Map<String, Slice> slices = new LinkedHashMap<>();
    for (int i = 0; i < shardNames.size(); i++) {
      final Map<String, Object> sliceProps = new LinkedHashMap<>();
      sliceProps.put(SliceStateProps.RANGE, ranges.get(i));
      slices.put(shardNames.get(i), new Slice(shardNames.get(i), null, sliceProps, collection));
    }
    final Map<String, Object> routerSpec = new LinkedHashMap<>();
    routerSpec.put("name", CompositeIdRouter.NAME);
    if (routerField != null) {
      routerSpec.put("field", routerField);
    }
    final Map<String, Object> props = new LinkedHashMap<>();
    CollectionHandlingUtils.COLLECTION_PROPS_AND_DEFAULTS.forEach(
        (key, value) -> {
          if (value != null) {
            props.put(key, value);
          }
        });
    props.put(CollectionStateProps.DOC_ROUTER, routerSpec);
    props.put(ZkStateReader.CONFIGNAME_PROP, configName);
    return DocCollection.create(collection, slices, props, ROUTER, -1, Instant.EPOCH, null);
  }

  // Backup point state

  private void ensureNotFinalized(BackupRepository repository) throws IOException {
    if (repository.exists(
        repository.resolve(backupPath, BackupFilePaths.getBackupPropsName(backupId)))) {
      throw new SolrException(
          ErrorCode.BAD_REQUEST,
          "Backup point "
              + backupId.getId()
              + " of backup ["
              + backupName
              + "] is already finalized");
    }
  }

  private Optional<BackupId> latestFinalizedBackupId(BackupRepository repository) {
    return latestFinalizedBackupId(repository, backupPath);
  }

  private static Optional<BackupId> latestFinalizedBackupId(
      BackupRepository repository, URI backupPath) {
    return BackupFilePaths.findMostRecentBackupIdFromFileListing(
        repository.listAllOrEmpty(backupPath));
  }

  private List<ShardBackupId> shardBackupIdsOfThisPoint(
      BackupRepository repository, BackupFilePaths paths) {
    final List<ShardBackupId> ids = new ArrayList<>();
    for (String file : repository.listAllOrEmpty(paths.getShardBackupMetadataDir())) {
      if (file.endsWith(ShardBackupId.FILENAME_SUFFIX)) {
        final ShardBackupId id = ShardBackupId.fromShardMetadataFilename(file);
        if (id.getContainingBackupId().equals(backupId)) {
          ids.add(id);
        }
      }
    }
    return ids;
  }

  /**
   * Removes what an earlier build left for this unfinalized point: its shard uploads, configset and
   * staged cores. Index files those uploads referenced are left for a DELETEBACKUP purge.
   */
  private void clearUnfinalizedPoint(BackupRepository repository) throws IOException {
    final BackupFilePaths paths = new BackupFilePaths(repository, backupPath);
    final List<String> shardMetadataFiles =
        shardBackupIdsOfThisPoint(repository, paths).stream()
            .map(ShardBackupId::getBackupMetadataFilename)
            .collect(Collectors.toList());
    if (!shardMetadataFiles.isEmpty()) {
      log.warn(
          "Removing {} shard uploads left by an unfinished build of point {}",
          shardMetadataFiles.size(),
          backupId.getId());
      repository.delete(paths.getShardBackupMetadataDir(), shardMetadataFiles);
    }
    final URI zkStateDir =
        repository.resolveDirectory(backupPath, BackupFilePaths.getZkStateDir(backupId));
    if (repository.exists(zkStateDir)) {
      repository.deleteDirectory(zkStateDir);
    }
    deleteStagingDirs(repository, STAGING_DIR_PREFIX + backupId.getId() + "_");
  }

  // Staging

  private URI stagingDir(BackupRepository repository) {
    return repository.resolveDirectory(
        backupPath, STAGING_DIR_PREFIX + backupId.getId() + "_" + buildToken);
  }

  private URI stagingCoreDir(BackupRepository repository, int core) {
    return repository.resolveDirectory(stagingDir(repository), "core" + core);
  }

  private URI findStagedAttempt(BackupRepository repository, int core) throws IOException {
    final URI coreDir = stagingCoreDir(repository, core);
    for (String entry : repository.listAllOrEmpty(coreDir)) {
      final URI attemptDir = repository.resolveDirectory(coreDir, stripSlash(entry));
      if (repository.exists(repository.resolve(attemptDir, STAGED_MARKER))) {
        return attemptDir;
      }
    }
    throw new SolrException(
        ErrorCode.BAD_REQUEST,
        "Core " + core + " of " + shardName(shardOfCore(core)) + " was not staged by indexCore");
  }

  private static int readStagedNumDocs(BackupRepository repository, URI attemptDir)
      throws IOException {
    try (IndexInput in = repository.openInput(attemptDir, STAGED_MARKER, IOContext.READONCE)) {
      final byte[] bytes = new byte[(int) in.length()];
      in.readBytes(bytes, 0, bytes.length);
      return Integer.parseInt(new String(bytes, StandardCharsets.UTF_8).trim());
    }
  }

  /** Removes this point's staged cores, including those of retried or abandoned attempts. */
  private void deleteStaging(BackupRepository repository) throws IOException {
    deleteStagingDirs(repository, STAGING_DIR_PREFIX + backupId.getId() + "_");
  }

  private void deleteStagingDirs(BackupRepository repository, String prefix) throws IOException {
    for (String entry : repository.listAllOrEmpty(backupPath)) {
      final String name = stripSlash(entry);
      if (name.startsWith(prefix)) {
        repository.deleteDirectory(repository.resolveDirectory(backupPath, name));
      }
    }
  }

  private static String stripSlash(String entry) {
    return entry.endsWith("/") ? entry.substring(0, entry.length() - 1) : entry;
  }

  private static void checkIndex(int index, int size, String what) {
    if (index < 0 || index >= size) {
      throw new SolrException(
          ErrorCode.BAD_REQUEST, "No " + what + " " + index + ", there are " + size);
    }
  }

  /** A core in a temporary Solr home, with the build's configset. */
  private final class LocalCore implements AutoCloseable {
    final Path home;
    final String coreName;
    final CoreContainer container;
    final EmbeddedSolrServer server;

    LocalCore(String coreName) throws IOException {
      this.coreName = coreName;
      this.home = Files.createTempDirectory("offline-backup-" + coreName);
      CoreContainer created = null;
      try {
        Files.writeString(home.resolve("solr.xml"), "<solr></solr>");
        final Path instanceDir = home.resolve(coreName);
        final Path confDir = instanceDir.resolve("conf");
        for (Map.Entry<String, byte[]> file : configSetFiles.entrySet()) {
          final Path dest = confDir.resolve(file.getKey());
          Files.createDirectories(dest.getParent());
          Files.write(dest, file.getValue());
        }
        created = CoreContainer.createAndLoad(home);
        created.create(coreName, instanceDir, Map.of(), false);
      } catch (IOException | RuntimeException e) {
        if (created != null) {
          created.shutdown();
        }
        PathUtils.deleteDirectory(home);
        throw e;
      }
      this.container = created;
      this.server = new EmbeddedSolrServer(container, coreName);
    }

    /** The field documents are routed on: the router field, or else the uniqueKey. */
    String routeField() {
      if (routerField != null) {
        return routerField;
      }
      try (SolrCore core = container.getCore(coreName)) {
        final SchemaField uniqueKey = core.getLatestSchema().getUniqueKeyField();
        if (uniqueKey == null) {
          throw new SolrException(
              ErrorCode.BAD_REQUEST, "The schema needs a uniqueKey, or set a routerField");
        }
        return uniqueKey.getName();
      }
    }

    int numDocs() throws IOException {
      try (SolrCore core = container.getCore(coreName)) {
        return core.withSearcher(searcher -> searcher.getIndexReader().numDocs());
      }
    }

    Path indexDir() {
      try (SolrCore core = container.getCore(coreName)) {
        return Path.of(core.getIndexDir());
      }
    }

    void shutdown() {
      if (!container.isShutDown()) {
        container.shutdown();
      }
    }

    @Override
    public void close() throws IOException {
      shutdown();
      PathUtils.deleteDirectory(home);
    }
  }

  /** Describes a build; {@link #start()} begins it. */
  public static final class Builder {
    private final BackupRepositorySupplier repositorySupplier;
    private final String location;
    private final String backupName;
    private final String collection;
    private String configName;
    private Map<String, byte[]> configSetFiles;
    private int numShards = 1;
    private int numCores = -1;
    private String routerField;
    private Integer maxSegmentsPerShard;
    private final Map<String, String> extraProperties = new LinkedHashMap<>();

    private Builder(
        BackupRepositorySupplier repositorySupplier,
        String location,
        String backupName,
        String collection) {
      this.repositorySupplier = repositorySupplier;
      this.location = location;
      this.backupName = backupName;
      this.collection = collection;
    }

    /**
     * The configset of the collection: every core is built with it, and it is stored in the backup
     * under {@code name}. The files are read now, so other processes don't need them.
     *
     * @param confDir a local directory holding {@code solrconfig.xml}, the schema and other files
     */
    public Builder configSet(String name, Path confDir) throws IOException {
      final Map<String, byte[]> files = new LinkedHashMap<>();
      try (Stream<Path> paths = Files.walk(confDir)) {
        for (Path path : paths.filter(Files::isRegularFile).sorted().collect(Collectors.toList())) {
          final String relative = confDir.relativize(path).toString().replace('\\', '/');
          if (ConfigSetService.isFileForbiddenInConfigSets(relative)) {
            log.warn("Not including file {} of configset {}", relative, name);
          } else {
            files.put(relative, Files.readAllBytes(path));
          }
        }
      }
      if (files.isEmpty()) {
        throw new SolrException(ErrorCode.BAD_REQUEST, "No configset files in " + confDir);
      }
      this.configName = name;
      this.configSetFiles = files;
      return this;
    }

    /** The number of shards of the collection. Defaults to 1. */
    public Builder shards(int numShards) {
      this.numShards = numShards;
      return this;
    }

    /**
     * The number of indexing cores, i.e. how many tasks index in parallel; at least the number of
     * shards. Defaults to the number of shards.
     */
    public Builder cores(int numCores) {
      this.numCores = numCores;
      return this;
    }

    /** Route documents on this field instead of the uniqueKey. */
    public Builder routerField(String routerField) {
      this.routerField = routerField;
      return this;
    }

    /** Force-merge each shard to at most this many segments before it is uploaded. */
    public Builder maxSegmentsPerShard(int maxSegmentsPerShard) {
      this.maxSegmentsPerShard = maxSegmentsPerShard;
      return this;
    }

    /** A custom property stored with the backup point. */
    public Builder extraProperty(String key, String value) {
      this.extraProperties.put(key, value);
      return this;
    }

    /**
     * Validates the build and starts a new point of the backup, clearing anything an unfinished
     * earlier build left for that point. Call this once, on the driver.
     */
    public OfflineIndexingManager start() throws IOException {
      requireNonBlank(location, "location");
      requireNonBlank(backupName, "backup name");
      requireNonBlank(collection, "collection");
      if (configSetFiles == null) {
        throw new SolrException(ErrorCode.BAD_REQUEST, "A configset is required");
      }
      if (!CONFIG_NAME.matcher(configName).matches()) {
        throw new SolrException(ErrorCode.BAD_REQUEST, "Invalid configset name: " + configName);
      }
      if (numShards < 1) {
        throw new SolrException(ErrorCode.BAD_REQUEST, "At least one shard is required");
      }
      if (numCores == -1) {
        numCores = numShards;
      }
      if (numCores < numShards) {
        throw new SolrException(
            ErrorCode.BAD_REQUEST,
            "The number of cores ("
                + numCores
                + ") must be at least the number of shards ("
                + numShards
                + ")");
      }
      if (StrUtils.isBlank(routerField)) {
        routerField = null;
      }
      SolrIdentifierValidator.validateCollectionName(collection);
      try (BackupRepository repository = repositorySupplier.get()) {
        final URI backupPath =
            BackupFilePaths.createIncrementalBackupPath(
                repository, repository.createDirectoryURI(location), backupName, collection);
        final BackupId backupId =
            latestFinalizedBackupId(repository, backupPath)
                .map(BackupId::nextBackupId)
                .orElse(BackupId.zero());
        final OfflineIndexingManager manager =
            new OfflineIndexingManager(this, backupPath, backupId);
        manager.clearUnfinalizedPoint(repository);
        return manager;
      }
    }

    private static void requireNonBlank(String value, String what) {
      if (StrUtils.isBlank(value)) {
        throw new SolrException(ErrorCode.BAD_REQUEST, "A " + what + " is required");
      }
    }
  }
}
