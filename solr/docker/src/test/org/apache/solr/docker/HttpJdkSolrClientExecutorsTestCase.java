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
package org.apache.solr.docker;

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.apache.lucene.tests.util.QuickPatchThreadsFilter;
import org.apache.solr.SolrIgnoredThreadsFilter;
import org.apache.solr.SolrTestCase;
import org.apache.solr.client.solrj.impl.HttpJdkSolrClient;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.SolrQuery;
import org.apache.solr.client.solrj.request.UpdateRequest;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.util.TestcontainersUtil;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.rules.ExternalResource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

/**
 * Base for tests of {@link HttpJdkSolrClient}'s two executors against a real Solr in a container.
 *
 * <p>Runs only from the {@code dockerSolrJExecutorsTest} Gradle task, which builds the image from
 * the working tree.
 */
// ThreadLeakFilters are not additive, so SolrTestCase's own two are repeated here.
@ThreadLeakFilters(
    defaultFilters = true,
    filters = {
      SolrIgnoredThreadsFilter.class,
      QuickPatchThreadsFilter.class,
      RollingUpgradeTest.TestcontainersThreadsFilter.class
    })
public abstract class HttpJdkSolrClientExecutorsTestCase extends SolrTestCase {

  protected static final String COLLECTION = "c1";

  private static final int SOLR_PORT = 8983;

  /** About 1 KB, so a body of some ten documents already overflows the client's pipe. */
  private static final String BODY_TEXT = "lorem ipsum dolor ".repeat(55);

  @ClassRule public static final SolrContainerRule solr = new SolrContainerRule();

  /** Checks what the client under test did, so that a bug in that client can't hide itself. */
  protected static HttpJdkSolrClient controlClient;

  private static List<String> report;

  /** One Solr node, in its default mode with embedded ZooKeeper, shared by the class. */
  public static class SolrContainerRule extends ExternalResource {
    private GenericContainer<?> container;

    @Override
    @SuppressWarnings("resource")
    protected void before() {
      String image = requireProperty("solr.docker.imageId");
      TestcontainersUtil.assumeDockerAvailable(); // the image was built locally
      container =
          new GenericContainer<>(image)
              .withEnv("SOLR_HEAP", "1g")
              .withExposedPorts(SOLR_PORT)
              .waitingFor(
                  Wait.forHttp("/solr/admin/info/health")
                      .forStatusCode(200)
                      .withStartupTimeout(Duration.ofMinutes(2)));
      container.start();
    }

    @Override
    protected void after() {
      if (container != null) {
        container.stop();
        container = null;
      }
    }

    String getBaseUrl() {
      return "http://" + container.getHost() + ":" + container.getMappedPort(SOLR_PORT) + "/solr";
    }

    /** Freezes every process in the container; its sockets stay open but nothing reads them. */
    void pause() {
      container.getDockerClient().pauseContainerCmd(container.getContainerId()).exec();
    }

    void unpause() {
      container.getDockerClient().unpauseContainerCmd(container.getContainerId()).exec();
    }
  }

  @BeforeClass
  public static void createCollection() throws Exception {
    report = new ArrayList<>();
    controlClient = newClient(solr.getBaseUrl(), null, null);
    CollectionAdminRequest.createCollection(COLLECTION, "_default", 1, 1).process(controlClient);
  }

  @AfterClass
  public static void closeControlClient() throws Exception {
    if (controlClient != null) {
      controlClient.close();
      controlClient = null;
    }
    report = null;
  }

  protected static HttpJdkSolrClient newClient(
      String baseUrl, ExecutorService executor, ExecutorService requestBodyExecutor) {
    var builder =
        new HttpJdkSolrClient.Builder(baseUrl)
            .withDefaultCollection(COLLECTION)
            .withRequestTimeout(100, TimeUnit.SECONDS)
            .withIdleTimeout(100, TimeUnit.SECONDS);
    if (executor != null) {
      builder.withExecutor(executor);
    }
    if (requestBodyExecutor != null) {
      builder.withRequestBodyExecutor(requestBodyExecutor);
    }
    return builder.build();
  }

  /**
   * An update whose documents are generated while the body is written.
   *
   * @param idPrefix must be unique, or a lost document could be masked by an earlier one
   * @param onDocument called as each document is written
   */
  protected static UpdateRequest update(
      String tag, String idPrefix, int numDocs, Runnable onDocument) {
    Iterator<SolrInputDocument> docs =
        IntStream.range(0, numDocs)
            .mapToObj(
                i -> {
                  onDocument.run();
                  return new SolrInputDocument(
                      "id", idPrefix + "_" + i, "tag_s", tag, "body_t", BODY_TEXT);
                })
            .iterator();
    UpdateRequest request = new UpdateRequest();
    request.setDocIterator(docs);
    return request;
  }

  /** Commits, then counts the documents that carry this tag. */
  protected static long commitAndCount(String tag) throws Exception {
    controlClient.commit();
    return controlClient.query(new SolrQuery("tag_s:" + tag).setRows(0)).getResults().getNumFound();
  }

  protected static void addReportLine(String line) {
    report.add(line);
  }

  /** Writes the lines so far to a file, which the Gradle task prints when the tests are done. */
  protected static void writeReport(String fileName, String title) throws IOException {
    List<String> lines = new ArrayList<>();
    lines.add(title + " (client on Java " + Runtime.version() + ")");
    lines.addAll(report);
    Path dir = Files.createDirectories(Path.of(requireProperty("solr.docker.artifactDir")));
    Files.write(dir.resolve(fileName), lines, StandardCharsets.UTF_8);
  }

  private static String requireProperty(String name) {
    String value = System.getProperty(name);
    if (value == null || value.isBlank()) {
      throw new IllegalStateException(
          name
              + " is not set. Run this through './gradlew -p solr/docker dockerSolrJExecutorsTest'.");
    }
    return value;
  }
}
