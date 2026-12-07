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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.embedded.EmbeddedSolrServer;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.SolrQuery;
import org.apache.solr.client.solrj.response.CollectionAdminResponse;
import org.apache.solr.client.solrj.response.RequestStatusState;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.cloud.api.collections.AbstractInstallShardTest;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.util.SuppressForbidden;
import org.apache.solr.core.backup.repository.BackupRepositorySupplier;
import org.apache.solr.core.backup.repository.LocalFileSystemRepository;
import org.apache.solr.handler.IncrementalShardBackup.IncrementalShardSnapshotResponse;
import org.apache.solr.util.EmbeddedSolrServerTestRule;
import org.junit.After;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;

/**
 * Builds collections with {@link OfflineIndexingManager}, as a Spark job would, and restores them.
 */
// Backups do checksum validation against a footer value not present in 'SimpleText'
@LuceneTestCase.SuppressCodecs({"SimpleText"})
public class OfflineIndexingManagerTest extends SolrCloudTestCase {

  private static final String REPO = "localfs";
  private static final String CONFIG = "built_conf";
  private static final BackupRepositorySupplier SUPPLIER =
      BackupRepositorySupplier.of(LocalFileSystemRepository.class.getName(), Map.of());

  @ClassRule public static final EmbeddedSolrServerTestRule own = new EmbeddedSolrServerTestRule();

  private static Path backupDir;
  private static Path conf;
  private static int backupCounter;

  @BeforeClass
  public static void setupCluster() throws Exception {
    // Staged cores are read from disk
    System.setProperty("solr.directoryFactory", "solr.NRTCachingDirectoryFactory");
    backupDir = createTempDir(random().nextBoolean() ? "offline builds" : "offlinebuilds");
    conf = TEST_PATH().resolve("configsets").resolve("cloud-minimal").resolve("conf");
    configureCluster(1)
        .withSolrXml(
            AbstractInstallShardTest.defaultSolrXmlTextWithBackupRepository(
                "  <str name=\"allowPaths\">"
                    + backupDir
                    + "</str>\n"
                    + "  <backup>\n"
                    + "    <repository name=\""
                    + REPO
                    + "\" class=\"org.apache.solr.core.backup.repository.LocalFileSystemRepository\"/>\n"
                    + "  </backup>\n"))
        .configure();
    own.startSolr(createTempDir("own_cores"));
  }

  @After
  public void deleteCollections() throws Exception {
    cluster.deleteAllCollections();
  }

  private static String newBackupName() {
    return "b" + (++backupCounter);
  }

  private static OfflineIndexingManager.Builder builder(String backupName) throws Exception {
    return OfflineIndexingManager.builder(SUPPLIER, backupDir.toString(), backupName, "built")
        .configSet(CONFIG, conf);
  }

  /** What Spark does when it ships the manager to an executor. */
  @SuppressForbidden(reason = "Round-trips a trusted object, as Spark serializes tasks")
  private static OfflineIndexingManager shipToExecutor(OfflineIndexingManager manager)
      throws Exception {
    final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
      out.writeObject(manager);
    }
    try (ObjectInputStream in =
        new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
      return (OfflineIndexingManager) in.readObject();
    }
  }

  private static List<String> ids(String prefix, int numDocs) {
    final List<String> ids = new ArrayList<>();
    for (int i = 0; i < numDocs; i++) {
      // Composite ids too, which route on the hash of both parts
      ids.add(i % 3 == 0 ? "tenant" + (i % 7) + "!" + prefix + i : prefix + i);
    }
    return ids;
  }

  private static SolrInputDocument doc(String id) {
    final SolrInputDocument doc = new SolrInputDocument();
    doc.addField("id", id);
    return doc;
  }

  /** Runs the whole build, as the Spark job would; returns the expected documents per shard. */
  private static Map<String, Long> build(OfflineIndexingManager manager, List<String> ids)
      throws Exception {
    final Map<Integer, List<SolrInputDocument>> docsByCore = new HashMap<>();
    final Map<String, Long> perShard = new HashMap<>();
    for (String id : ids) {
      docsByCore.computeIfAbsent(manager.coreFor(id), c -> new ArrayList<>()).add(doc(id));
      perShard.merge(manager.shardName(manager.shardFor(id)), 1L, Long::sum);
    }
    for (int core = 0; core < manager.getNumCores(); core++) {
      final List<SolrInputDocument> docs = docsByCore.getOrDefault(core, List.of());
      assertEquals(docs.size(), shipToExecutor(manager).indexCore(core, docs.iterator()));
    }
    for (int shard = 0; shard < manager.getNumShards(); shard++) {
      shipToExecutor(manager).mergeAndUpload(shard);
    }
    manager.finish();
    return perShard;
  }

  private static void restore(String backupName, String collection, int numShards)
      throws Exception {
    assertEquals(
        RequestStatusState.COMPLETED,
        CollectionAdminRequest.restoreCollection(collection, backupName)
            .setLocation(backupDir.toString())
            .setRepositoryName(REPO)
            .processAndWait(cluster.getSolrClient(), 120));
    cluster.waitForActiveCollection(collection, numShards, numShards);
  }

  private static void assertRestored(
      String collection, List<String> ids, Map<String, Long> perShard) throws Exception {
    final SolrClient client = cluster.getSolrClient();
    assertEquals(
        ids.size(), client.query(collection, new SolrQuery("*:*")).getResults().getNumFound());
    for (Map.Entry<String, Long> shard : perShard.entrySet()) {
      final SolrQuery query = new SolrQuery("*:*");
      query.set("shards", shard.getKey());
      assertEquals(
          shard.getValue().longValue(), client.query(collection, query).getResults().getNumFound());
    }
    for (String id : ids) {
      assertNotNull("real-time get of " + id, client.getById(collection, id));
    }
  }

  private static Path collectionDir(String backupName) {
    return backupDir.resolve(backupName).resolve("built");
  }

  private static boolean hasStagingDirs(String backupName) throws Exception {
    try (Stream<Path> files = Files.list(collectionDir(backupName))) {
      return files.anyMatch(f -> f.getFileName().toString().startsWith("offline_staging"));
    }
  }

  @Test
  public void testBuildRestoresToWorkingCollection() throws Exception {
    final String backupName = newBackupName();
    final OfflineIndexingManager manager =
        builder(backupName)
            .shards(2)
            .cores(5)
            .maxSegmentsPerShard(1)
            .extraProperty("job", "t")
            .start();
    assertEquals(0, manager.getBackupId());

    final List<String> ids = ids("a", atLeast(200));
    final Map<Integer, List<SolrInputDocument>> docsByCore = new HashMap<>();
    final Map<String, Long> perShard = new HashMap<>();
    for (String id : ids) {
      final int core = manager.coreFor(id);
      assertEquals(manager.shardFor(id), manager.shardOfCore(core));
      docsByCore.computeIfAbsent(core, c -> new ArrayList<>()).add(doc(id));
      perShard.merge(manager.shardName(manager.shardFor(id)), 1L, Long::sum);
    }
    assertEquals("every core gets documents", 5, docsByCore.size());

    // Index in any order, with one task retried; then merge, with one task retried
    final List<Integer> cores = new ArrayList<>(docsByCore.keySet());
    Collections.shuffle(cores, random());
    cores.add(cores.get(0));
    for (int core : cores) {
      final List<SolrInputDocument> docs = docsByCore.get(core);
      assertEquals(docs.size(), shipToExecutor(manager).indexCore(core, docs.iterator()));
    }
    for (int shard = 0; shard < 2; shard++) {
      shipToExecutor(manager).mergeAndUpload(shard);
    }
    shipToExecutor(manager).mergeAndUpload(0);

    assertEquals(0, manager.finish());
    assertFalse("staged cores are removed", hasStagingDirs(backupName));
    restore(backupName, "restored", 2);
    assertRestored("restored", ids, perShard);
  }

  @Test
  public void testUploadShardsBuiltElsewhere() throws Exception {
    final String backupName = newBackupName();
    final List<String> ids = ids("o", atLeast(50));
    for (int point = 0; point < 2; point++) {
      final OfflineIndexingManager manager = builder(backupName).shards(2).start();
      assertEquals(point, manager.getBackupId());
      final Map<String, Long> perShard = new HashMap<>();
      for (int shard = 0; shard < 2; shard++) {
        final String core = "own_" + point + "_" + shard;
        own.newCollection(core).withConfigSet(conf).create();
        final EmbeddedSolrServer server = own.getSolrClient(core);
        for (String id : ids) {
          if (manager.shardFor(id) == shard) {
            server.add(doc(id));
            perShard.merge(manager.shardName(shard), 1L, Long::sum);
          }
        }
        server.commit();
        final IncrementalShardSnapshotResponse response = manager.uploadShard(server, shard);
        if (point == 1) {
          // Unchanged documents, but a new core: the files differ, so nothing is reused
          assertTrue(response.uploadedIndexFileCount > 0);
        }
      }
      manager.finish();
      restore(backupName, "own" + point, 2);
      assertRestored("own" + point, ids, perShard);
    }
    final CollectionAdminResponse listing =
        CollectionAdminRequest.listBackup(backupName)
            .setBackupLocation(backupDir.toString())
            .setBackupRepository(REPO)
            .process(cluster.getSolrClient());
    assertEquals(2, ((List<?>) listing.getResponse().get("backups")).size());
  }

  @Test
  public void testAbandonedBuildIsReplaced() throws Exception {
    final String backupName = newBackupName();
    // Build A gets as far as uploading one of its 3 shards, then is abandoned
    final OfflineIndexingManager abandoned = builder(backupName).shards(3).cores(3).start();
    for (int core = 0; core < 3; core++) {
      abandoned.indexCore(core, List.<SolrInputDocument>of().iterator());
    }
    abandoned.mergeAndUpload(0);
    assertTrue(hasStagingDirs(backupName));

    // Build B gets the same, unfinalized, point, with fewer shards and other documents
    final OfflineIndexingManager manager = builder(backupName).shards(2).cores(4).start();
    assertEquals(abandoned.getBackupId(), manager.getBackupId());
    assertFalse("the abandoned build's staged cores are removed", hasStagingDirs(backupName));
    final List<String> ids = ids("b", atLeast(50));
    final Map<String, Long> perShard = build(manager, ids);

    restore(backupName, "replaced", 2);
    assertRestored("replaced", ids, perShard);
  }

  @Test
  public void testFinishRejectsMissingIndexFiles() throws Exception {
    final String backupName = newBackupName();
    final OfflineIndexingManager manager = builder(backupName).shards(1).cores(2).start();
    for (int core = 0; core < 2; core++) {
      final List<SolrInputDocument> docs = new ArrayList<>();
      for (String id : ids("m", 40)) {
        if (manager.coreFor(id) == core) {
          docs.add(doc(id));
        }
      }
      manager.indexCore(core, docs.iterator());
    }
    manager.mergeAndUpload(0);

    // What a DELETEBACKUP purge during the build would do
    try (Stream<Path> files = Files.list(collectionDir(backupName).resolve("index"))) {
      Files.delete(files.findFirst().orElseThrow());
    }
    final SolrException e = expectThrows(SolrException.class, manager::finish);
    assertTrue(e.getMessage(), e.getMessage().contains("missing from the backup"));
    assertFalse(
        "the point stays invisible",
        Files.exists(collectionDir(backupName).resolve("backup_0.properties")));
  }

  @Test
  public void testIndexCoreRejectsMisroutedDocuments() throws Exception {
    final OfflineIndexingManager manager = builder(newBackupName()).shards(2).cores(2).start();
    String other = null;
    for (String id : ids("r", 50)) {
      if (manager.coreFor(id) == 1) {
        other = id;
        break;
      }
    }
    final SolrInputDocument misrouted = doc(other);
    final SolrException e =
        expectThrows(
            SolrException.class, () -> manager.indexCore(0, List.of(misrouted).iterator()));
    assertTrue(e.getMessage(), e.getMessage().contains("belongs to core 1"));
  }

  @Test
  public void testPartiallyStoredConfigSetIsWrittenAgain() throws Exception {
    final String backupName = newBackupName();
    final OfflineIndexingManager manager = builder(backupName).shards(1).start();
    final Path zkStateDir = collectionDir(backupName).resolve("zk_backup_0");
    final Path storedConfig = zkStateDir.resolve("configs").resolve(CONFIG);
    // What an upload that crashed partway through storing the configset leaves behind
    Files.createDirectories(storedConfig);
    Files.writeString(storedConfig.resolve("solrconfig.xml"), "<trunc");

    final List<String> ids = ids("p", 20);
    build(manager, ids);
    assertEquals(
        Files.readString(conf.resolve("solrconfig.xml")),
        Files.readString(storedConfig.resolve("solrconfig.xml")));
    restore(backupName, "partial_config", 1);
    assertRestored("partial_config", ids, Map.of("shard1", (long) ids.size()));
  }

  @Test
  public void testInvalidBuilds() throws Exception {
    SolrException e =
        expectThrows(
            SolrException.class, () -> builder(newBackupName()).shards(3).cores(2).start());
    assertTrue(e.getMessage(), e.getMessage().contains("at least the number of shards"));

    e =
        expectThrows(
            SolrException.class,
            () ->
                OfflineIndexingManager.builder(
                        SUPPLIER, backupDir.toString(), newBackupName(), "built")
                    .start());
    assertTrue(e.getMessage(), e.getMessage().contains("configset is required"));

    e =
        expectThrows(
            SolrException.class,
            () ->
                OfflineIndexingManager.builder(
                        SUPPLIER, backupDir.toString(), newBackupName(), "built")
                    .configSet("../escape", conf)
                    .start());
    assertTrue(e.getMessage(), e.getMessage().contains("Invalid configset name"));

    final OfflineIndexingManager manager = builder(newBackupName()).shards(2).cores(2).start();
    e = expectThrows(SolrException.class, () -> manager.mergeAndUpload(0));
    assertTrue(e.getMessage(), e.getMessage().contains("was not staged"));
    e =
        expectThrows(
            SolrException.class,
            () -> manager.indexCore(2, List.<SolrInputDocument>of().iterator()));
    assertTrue(e.getMessage(), e.getMessage().contains("No core 2"));
    e = expectThrows(SolrException.class, manager::finish);
    assertTrue(e.getMessage(), e.getMessage().contains("not completely stored"));
  }
}
