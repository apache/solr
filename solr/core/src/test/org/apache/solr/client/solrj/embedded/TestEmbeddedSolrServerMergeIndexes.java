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
package org.apache.solr.client.solrj.embedded;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.apache.solr.SolrTestCase;
import org.apache.solr.client.solrj.request.SolrQuery;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.core.SolrCore;
import org.apache.solr.util.EmbeddedSolrServerTestRule;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;

/** Tests {@link EmbeddedSolrServer#mergeIndexes}. */
public class TestEmbeddedSolrServerMergeIndexes extends SolrTestCase {

  @ClassRule public static final EmbeddedSolrServerTestRule solr = new EmbeddedSolrServerTestRule();

  private static Path CONF;

  @BeforeClass
  public static void startSolr() throws Exception {
    // The sources must be on disk to be merged by path
    System.setProperty("solr.directoryFactory", "solr.NRTCachingDirectoryFactory");
    CONF =
        Path.of(
            TestEmbeddedSolrServerMergeIndexes.class
                .getClassLoader()
                .getResource("solr/configsets/minimal/conf")
                .toURI());
    solr.startSolr(createTempDir("solr_home"));
  }

  private static List<String> indexCore(String core, int numDocs) throws Exception {
    solr.newCollection(core).withConfigSet(CONF).create();
    final List<String> ids = new ArrayList<>();
    for (int i = 0; i < numDocs; i++) {
      final SolrInputDocument doc = new SolrInputDocument();
      doc.addField("id", core + "_" + i);
      solr.getSolrClient(core).add(doc);
      ids.add(core + "_" + i);
    }
    solr.getSolrClient(core).commit();
    return ids;
  }

  private static Path indexDir(String core) {
    try (SolrCore solrCore = solr.getCoreContainer().getCore(core)) {
      return Path.of(solrCore.getIndexDir());
    }
  }

  @Test
  public void testMergesIndexDirectories() throws Exception {
    final List<String> ids = new ArrayList<>();
    final List<Path> sources = new ArrayList<>();
    final int numSources = random().nextInt(3) + 2;
    for (int s = 0; s < numSources; s++) {
      final String core = "source" + s;
      ids.addAll(indexCore(core, atLeast(10)));
      sources.add(indexDir(core));
    }
    solr.newCollection("target").withConfigSet(CONF).create();
    final EmbeddedSolrServer target = solr.getSolrClient("target");

    assertEquals(ids.size(), target.mergeIndexes(sources));

    assertEquals(ids.size(), target.query(new SolrQuery("*:*")).getResults().getNumFound());
    for (String id : ids) {
      assertEquals(
          "documents with id " + id,
          1,
          target.query(new SolrQuery("{!term f=id}" + id)).getResults().getNumFound());
    }
    // The sources are only read
    assertEquals(
        ids.stream().filter(id -> id.startsWith("source0_")).count(),
        solr.getSolrClient("source0").query(new SolrQuery("*:*")).getResults().getNumFound());
  }

  @Test
  public void testRejectsMissingDirectories() throws Exception {
    solr.newCollection("empty_target").withConfigSet(CONF).create();
    final EmbeddedSolrServer target = solr.getSolrClient("empty_target");

    SolrException e = expectThrows(SolrException.class, () -> target.mergeIndexes(List.of()));
    assertTrue(e.getMessage(), e.getMessage().contains("At least one index directory"));

    final Path missing = createTempDir().resolve("missing");
    e = expectThrows(SolrException.class, () -> target.mergeIndexes(List.of(missing)));
    assertTrue(e.getMessage(), e.getMessage().contains("Not an index directory"));

    // Merging a core into itself would duplicate every document in it
    final Path ownIndex = indexDir("empty_target");
    e = expectThrows(SolrException.class, () -> target.mergeIndexes(List.of(ownIndex)));
    assertTrue(e.getMessage(), e.getMessage().contains("own index directory"));
  }
}
