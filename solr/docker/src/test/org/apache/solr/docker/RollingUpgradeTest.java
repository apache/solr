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

import com.carrotsearch.randomizedtesting.ThreadFilter;
import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;
import com.carrotsearch.randomizedtesting.annotations.TimeoutSuite;
import com.github.dockerjava.api.model.Bind;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.invoke.MethodHandles;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.lucene.tests.util.QuickPatchThreadsFilter;
import org.apache.lucene.tests.util.TimeUnits;
import org.apache.solr.SolrIgnoredThreadsFilter;
import org.apache.solr.SolrTestCase;
import org.apache.solr.common.util.TimeSource;
import org.apache.solr.common.util.Utils;
import org.apache.solr.util.TimeOut;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.Container.ExecResult;
import org.testcontainers.containers.ExecConfig;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.ImagePullPolicy;
import org.testcontainers.images.PullPolicy;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.utility.DockerImageName;

/**
 * Port of {@code test_rolling_upgrade.bats}.
 *
 * <p>Upgrades from the latest release of the previous major version to an image of the Solr version
 * under test. Either end can be overridden, e.g. {@code export SOLR_BEGIN_IMAGE=solr:9.11-slim}.
 *
 * <p>Runs only from the {@code dockerRollingUpgradeTest} Gradle task, which builds the image from
 * the working tree and hands over the id {@code dockerBuild} wrote. That keeps the upgrade onto the
 * code in the tree rather than whatever {@code apache/solr:<version>} happens to be tagged on the
 * machine, and keeps a Docker- and network-using test out of ordinary builds — which is why there
 * is no {@code @Nightly} as well.
 *
 * <p>A {@code @ClassRule} is not an option here: replacing a running node with one on the new image
 * mid-test <em>is</em> the thing under test.
 *
 * <p>8983-8985 and 9983 below are container ports on a private Docker network, not host ports: this
 * class binds none of the four ports it owns, and Testcontainers' published wait-strategy port is
 * chosen by Docker, so a class running in parallel cannot collide with it.
 *
 * <p>Containers take Testcontainers' generated names and carry {@code solr-node1..3} as network
 * aliases, so a leftover container cannot make this run fail to create one. The volumes get a
 * per-run suffix, a Docker volume being global to the daemon, and are removed before use as well as
 * after.
 */
// ThreadLeakFilters are not additive, so SolrTestCase's own two are repeated here.
@ThreadLeakFilters(
    defaultFilters = true,
    filters = {
      SolrIgnoredThreadsFilter.class,
      QuickPatchThreadsFilter.class,
      RollingUpgradeTest.TestcontainersThreadsFilter.class
    })
// Each method runs a full three-node rolling upgrade, which together exceeds the default.
@TimeoutSuite(millis = 10 * TimeUnits.MINUTE)
public class RollingUpgradeTest extends SolrTestCase {

  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  /** Non-daemon threads Testcontainers and its Docker client leave behind. */
  @SuppressWarnings("NewClassNamingConvention")
  public static class TestcontainersThreadsFilter implements ThreadFilter {
    @Override
    public boolean reject(Thread t) {
      if (t == null || t.getName() == null) {
        return false;
      }
      String name = t.getName();
      return name.startsWith("testcontainers-")
          || name.startsWith("ducttape-")
          || name.startsWith("docker-java-")
          || name.startsWith("HttpClient-")
          || name.startsWith("OkHttp")
          || name.startsWith("Okio");
    }
  }

  /** A 200m heap in a 400m container. */
  private static final long MEMORY_LIMIT_BYTES = 400L * 1024 * 1024;

  private static final String HEAP = "200m";
  private static final String CLUSTER_STATUS = "/solr/admin/collections?action=CLUSTERSTATUS";
  private static final String LIST_COLLECTIONS = "/solr/admin/collections?action=LIST";

  // Fixture credentials used only inside the private Docker network.
  private static final String ADMIN = "rolling-admin:rolling-admin-password";
  private static final String READER = "rolling-reader:rolling-reader-password";
  private static final String ROTATED_READER = "rolling-reader:rotated-reader-password";
  private static final String PERMISSION_READER = "permission-reader:permission-reader-password";

  /** How long Testcontainers waits for a node's port to listen before giving up. */
  private static final Duration STARTUP_TIMEOUT = Duration.ofMinutes(2);

  private String beginImage;
  private String endImage;
  private Path artifactDir;

  @Test
  public void dockerSolrCloudRollingUpgrade()
      throws IOException, InterruptedException, TimeoutException {
    rollingUpgrade(false);
  }

  @Test
  public void dockerSecuredSolrCloudRollingUpgrade()
      throws IOException, InterruptedException, TimeoutException {
    rollingUpgrade(true);
  }

  /**
   * Secures a Solr 9 cluster with the legacy Basic {@code security.json} that Solr 9's own {@code
   * bin/solr auth enable} writes, rolls every node onto the image under test, and then converts the
   * file to MultiAuth format version 2. The Solr 9 image can be overridden with {@code
   * SOLR_9_IMAGE}.
   */
  @Test
  public void dockerSecuredRollingUpgradeFromSolr9()
      throws IOException, InterruptedException, TimeoutException {
    assumeTrue("Docker is not available", DockerClientFactory.instance().isDockerAvailable());
    resolveImages();
    String solr9Image = imageOverride("SOLR_9_IMAGE", "solr:9-slim");

    boolean failed = true;
    try (Network network = Network.newNetwork()) {
      String runId = UUID.randomUUID().toString().substring(0, 8);
      Node node1 = new Node(1, network, runId);
      Node node2 = new Node(2, network, runId);
      Node node3 = new Node(3, network, runId);
      List<Node> nodes = List.of(node1, node2, node3);
      try {
        nodes.forEach(Node::removeVolume);
        for (Node node : nodes) {
          node.create(
              solr9Image, node == node1 ? null : node1.zkAddress(), PullPolicy.alwaysPull());
          // Solr 10.1 and later accept only the v2 inter-node PKI header, which Solr 9 sends only
          // when asked to.
          node.container.withEnv("SOLR_OPTS", "-Dsolr.pki.sendVersion=v2");
        }
        node1.start();
        node1.assertStarted(10_000);
        Startables.deepStart(node2.container, node3.container).join();
        node2.assertStarted(30_000);
        node3.assertStarted(30_000);

        // Solr 9's CLI takes no credentials, so the collection and data come before security.
        assertExec(
            node1.execAsSolr(
                "solr", "create", "-c", "test-collection", "-n", "techproducts", "--shards", "3"));
        awaitHealthy(node1, false);
        assertExec(
            curl(
                node1,
                "/solr/test-collection/update?commit=true",
                null,
                "-fsS",
                "-H",
                "Content-Type: application/json",
                "--data-binary",
                "[{\"id\":\"rolling-upgrade-smoke\"}]"));

        assertExec(
            node1.execAsSolr(
                "solr",
                "auth",
                "enable",
                "--credentials",
                ADMIN,
                "--block-unknown",
                "true",
                "--zk-host",
                node1.zkAddress()));
        awaitActiveSecurityPlugins(node1, false);
        assertExec(
            securityEdit(
                node1,
                "authentication",
                ADMIN,
                "{\"set-user\":{\"rolling-reader\":\"rolling-reader-password\"}}"));
        assertExec(
            securityEdit(
                node1,
                "authorization",
                ADMIN,
                "{\"set-user-role\":{\"rolling-reader\":\"search\"}}"));
        assertStoredSecurityFormat(node1, false);
        assertSecurity(nodes, false, READER);
        assertIndexedDocument(node1, READER);

        for (Node node : List.of(node3, node2, node1)) {
          node.upgradeTo(
              endImage, node == node1 ? null : node1.zkAddress(), pullPolicyFor(endImage));
          node.assertStarted(30_000, true);
          assertSecurity(nodes, false, READER);
          awaitHealthy(node, true);
          assertIndexedDocument(node, READER);
          if (node == node3) {
            assertCutoverRefused(node3, node1, "does not advertise support", "--confirm-upgraded");
          }
        }

        // The Solr 9 file is still in force after every node is upgraded.
        assertStoredSecurityFormat(node1, false);

        assertExec(
            node1.execAsSolr(
                "solr", "auth", "migrate", "--confirm-upgraded", "--zk-host", node1.zkAddress()));
        assertStoredSecurityFormat(node1, true);
        assertSecurity(nodes, true, READER);
        for (Node node : nodes) {
          awaitReadResponse(node, READER, "200");
        }
        new TimeOut(30, TimeUnit.SECONDS, TimeSource.NANO_TIME)
            .waitFor(
                "the migrated authentication plugin to accept edits",
                () ->
                    securityEdit(
                                node1,
                                "authentication",
                                ADMIN,
                                "{\"set-user\":{\"rolling-reader\":\"rotated-reader-password\"}}")
                            .getExitCode()
                        == 0);
        for (Node node : nodes) {
          awaitReadResponse(node, ROTATED_READER, "200");
          awaitReadResponse(node, READER, "401");
        }
        assertIndexedDocument(node1, ROTATED_READER);

        failed = false;
      } finally {
        teardown(nodes, failed);
      }
    }
  }

  private void rollingUpgrade(boolean secured)
      throws IOException, InterruptedException, TimeoutException {
    // The other container suites get this from their @ClassRule; this one has no rule to put it in,
    // because swapping a running node for one on the new image is the thing under test. It is the
    // only skip left in the suite: a begin image that cannot be pulled is a failure, not a skip.
    assumeTrue("Docker is not available", DockerClientFactory.instance().isDockerAvailable());
    resolveImages();

    boolean failed = true;
    // Networking & volumes
    try (Network network = Network.newNetwork()) {
      // Unique per run, so the volume names below cannot collide with another run's.
      String runId = UUID.randomUUID().toString().substring(0, 8);
      Node node1 = new Node(1, network, runId);
      Node node2 = new Node(2, network, runId);
      Node node3 = new Node(3, network, runId);
      List<Node> nodes = new ArrayList<>(List.of(node1, node2, node3));
      try {
        // A volume is global to the Docker daemon, so data a killed run left behind would make the
        // upgrade start from the wrong index.
        nodes.forEach(Node::removeVolume);

        // Starting solr-node1 with embedded ZooKeeper
        node1.create(beginImage, null, pullPolicyFor(beginImage));
        node1.start();
        node1.assertStarted(10_000);

        // start next 2 in parallel
        // Starting solr-node2 connected to first node's ZooKeeper
        node2.create(beginImage, node1.zkAddress(), pullPolicyFor(beginImage));
        // Started solr-node3 connected to first node's ZooKeeper
        node3.create(beginImage, node1.zkAddress(), pullPolicyFor(beginImage));
        Startables.deepStart(node2.container, node3.container).join();

        node2.assertStarted(30_000);
        node3.assertStarted(30_000);

        if (secured) {
          assertExec(
              node1.execAsSolr(
                  "solr",
                  "auth",
                  "enable",
                  "--credentials",
                  ADMIN,
                  "--block-unknown",
                  "true",
                  "--zk-host",
                  node1.zkAddress()));
          awaitActiveSecurityPlugins(node1, false);
          assertExec(
              securityEdit(
                  node1,
                  "authentication",
                  ADMIN,
                  """
                    {"set-user":{"rolling-reader":"rolling-reader-password",
                                 "permission-reader":"permission-reader-password"}}
                    """));
          assertExec(
              securityEdit(
                  node1,
                  "authorization",
                  ADMIN,
                  """
                    {"set-user-role":{"rolling-reader":"search","permission-reader":"search"}}
                    """));
          assertSecurity(nodes, false, READER);
        }

        // Creating a Collection
        assertExec(
            node1.execAsSolr(
                withCredentials(
                    secured,
                    "solr",
                    "create",
                    "-c",
                    "test-collection",
                    "-n",
                    "techproducts",
                    "--shards",
                    "3")));

        // Checking collection health
        awaitHealthy(node1, secured);

        // Add some sample data
        assertExec(
            curl(
                node1,
                "/solr/test-collection/update?commit=true",
                secured ? ADMIN : null,
                "-fsS",
                "-H",
                "Content-Type: application/json",
                "--data-binary",
                "[{\"id\":\"rolling-upgrade-smoke\"}]"));

        // Keep the original shared configuration readable until the last old node is gone.
        for (Node node : List.of(node3, node2, node1)) {
          node.upgradeTo(
              endImage, node == node1 ? null : node1.zkAddress(), pullPolicyFor(endImage));
          node.assertStarted(30_000, secured);
          if (secured) {
            assertSecurity(nodes, false, READER);
            awaitHealthy(node1, true);
            if (node == node3) {
              assertMixedVersionShards(node3, List.of(node1, node2));
              assertCutoverRefused(
                  node3, node1, "does not advertise support", "--confirm-upgraded");
              assertSecurity(nodes, false, READER);
              assertExec(
                  securityEdit(
                      node3,
                      "authorization",
                      ADMIN,
                      "{\"set-user-role\":{\"rolling-reader\":[\"search\",\"mixed-version\"]}}"));
              awaitReaderRole(node1, "mixed-version");
              assertIndexedDocument(node1, READER);
            } else {
              assertIndexedDocument(node, READER);
            }
          }
        }

        if (secured) {
          var placements = curl(node1, CLUSTER_STATUS, ADMIN, "-fsS");
          assertExec(placements);
          Node offline = replicaHostFrom(placements.getStdout(), List.of(node3, node2));
          offline.stop();
          awaitLiveNodes(node1, 2);
          assertCutoverRefused(node1, node1, "Bring replica hosts online", "--confirm-upgraded");
          offline.create(endImage, node1.zkAddress(), pullPolicyFor(endImage));
          offline.start();
          offline.assertStarted(30_000, true);
          awaitLiveNodes(node1, 3);
          assertSecurity(nodes, false, READER);

          assertCutoverRefused(node1, node1, "Migration requires --confirm-upgraded");
          assertExec(
              node1.execAsSolr(
                  "solr", "auth", "migrate", "--confirm-upgraded", "--zk-host", node1.zkAddress()));
          assertStoredSecurityFormat(node1, true);
          assertSecurity(nodes, true, READER);
          awaitReaderRole(node2, "mixed-version");
          new TimeOut(30, TimeUnit.SECONDS, TimeSource.NANO_TIME)
              .waitFor(
                  "the migrated authorization plugin to accept edits",
                  () ->
                      securityEdit(
                                  node1,
                                  "authorization",
                                  ADMIN,
                                  "{\"set-user-role\":{\"rolling-reader\":[\"search\",\"after-migration\"]}}")
                              .getExitCode()
                          == 0);
          var repeated =
              node1.execAsSolr(
                  "solr", "auth", "migrate", "--confirm-upgraded", "--zk-host", node1.zkAddress());
          assertExec(repeated);
          assertTrue(repeated.getStdout().contains("already uses MultiAuth"));
          awaitReaderRole(node2, "after-migration");
          assertExec(
              securityEdit(
                  node1,
                  "authentication",
                  ADMIN,
                  "{\"set-user\":{\"rolling-reader\":\"rotated-reader-password\"}}"));
          awaitReadResponse(node2, ROTATED_READER, "200");
          awaitReadResponse(node2, READER, "401");
        }

        // Final collection health check
        awaitHealthy(node1, secured);

        assertIndexedDocument(node1, secured ? ROTATED_READER : null);

        // checking cluster has exactly 3 live nodes
        ExecResult clusterStatus = curl(node1, CLUSTER_STATUS, secured ? ADMIN : null, "-fsS");
        assertExec(clusterStatus);
        assertEquals(3, liveNodeCount(clusterStatus.getStdout()));

        if (secured) {
          assertIndexedDocument(node1, PERMISSION_READER);
          awaitReadResponse(node1, LIST_COLLECTIONS, PERMISSION_READER, "200");
          assertExec(
              securityEdit(
                  node1,
                  "authorization",
                  ADMIN,
                  """
                  {"set-permission":[
                    {"name":"rolling-restrict-select","collection":"test-collection",
                     "path":"/select","role":["superadmin","after-migration"],"before":1},
                    {"name":"rolling-restrict-list","collection":null,"path":"/admin/collections",
                     "params":{"action":"LIST"},"role":"superadmin","before":2}
                  ]}
                  """));
          awaitReadResponse(node1, PERMISSION_READER, "403");
          awaitReadResponse(node1, LIST_COLLECTIONS, PERMISSION_READER, "403");
          awaitReadResponse(node1, CLUSTER_STATUS, ROTATED_READER, "200");
          assertIndexedDocument(node1, ROTATED_READER);
          assertIndexedDocument(node1, ADMIN);
          var currentPermissions = getPermissions(node1);
          assertEquals("rolling-restrict-select", currentPermissions.getFirst().get("name"));
          assertTrue(
              "The permission edit must assign a stable ID",
              currentPermissions.getFirst().get("id") instanceof String id && !id.isBlank());

          assertExec(
              securityEdit(
                  node1, "authorization", ADMIN, "{\"set-user-role\":{\"rolling-reader\":null}}"));
          for (Node node : nodes) {
            awaitReadResponse(node, READER, "401");
            awaitReadResponse(node, ROTATED_READER, "403");
          }

          assertExec(node1.execAsSolr("solr", "auth", "rollback", "--zk-host", node1.zkAddress()));
          assertStoredSecurityFormat(node1, false);
          assertSecurity(nodes, false, ROTATED_READER);
          assertIndexedDocument(node1, ADMIN);
          for (Node node : nodes) {
            awaitReadResponse(node, READER, "401");
            awaitReadResponse(node, ROTATED_READER, "403");
            awaitReadResponse(node, PERMISSION_READER, "403");
          }

          // Start an old binary with a clean data volume to isolate security configuration
          // rollback.
          Node old = new Node(4, network, runId);
          nodes.add(old);
          old.removeVolume();
          old.create(beginImage, node1.zkAddress(), pullPolicyFor(beginImage));
          // An older major refuses to join a newer cluster unless downgrade is enabled.
          old.container.withEnv("SOLR_CLOUD_DOWNGRADE_ENABLED", "true");
          old.start();
          old.assertStarted(30_000, true);
          assertSecurity(List.of(old), false, ROTATED_READER);
          // With no replica, /select delegates authorization to an upgraded node.
          // Both collection actions run locally. Only LIST has the new restriction.
          awaitReadResponse(old, CLUSTER_STATUS, READER, "401");
          awaitReadResponse(old, CLUSTER_STATUS, ROTATED_READER, "403");
          awaitReadResponse(old, CLUSTER_STATUS, PERMISSION_READER, "200");
          awaitReadResponse(old, LIST_COLLECTIONS, PERMISSION_READER, "403");
          awaitReadResponse(old, LIST_COLLECTIONS, ADMIN, "200");
          assertEquals(currentPermissions, getPermissions(old));
        }

        failed = false;
      } finally {
        teardown(nodes, failed);
      }
    }
  }

  /**
   * Works out which two images to upgrade between.
   *
   * <p>The previous major is derived from {@code solr.version}, which the Gradle task sets from
   * {@code project.version}. The version to upgrade <em>to</em> is the image id {@code dockerBuild}
   * wrote, passed in {@code solr.docker.imageId} — an id rather than a tag, so nothing has to be
   * tagged and an {@code apache/solr:<version>} already on the machine is never consulted.
   *
   * <p>Either end can still be overridden by environment variable, e.g. {@code export
   * SOLR_BEGIN_IMAGE=solr:9.11-slim}. Neither is checked for availability: a missing image should
   * fail loudly where a container needs it, rather than skipping.
   */
  private void resolveImages() throws IOException {
    int previousMajor = Integer.parseInt(requireProperty("solr.version").split("\\.", 2)[0]) - 1;
    beginImage = imageOverride("SOLR_BEGIN_IMAGE", "solr:" + previousMajor + "-slim");
    endImage = imageOverride("SOLR_END_IMAGE", requireProperty("solr.docker.imageId"));

    artifactDir = Files.createDirectories(Path.of(requireProperty("solr.docker.artifactDir")));
  }

  /**
   * A property the Gradle task is responsible for; absent means the test was run some other way.
   */
  private static String requireProperty(String name) {
    String value = System.getProperty(name);
    if (value == null || value.isBlank()) {
      throw new IllegalStateException(
          name
              + " is not set. Run this through './gradlew -p solr/docker dockerRollingUpgradeTest'.");
    }
    return value;
  }

  /**
   * The begin image is always re-pulled, so the test tracks the latest release of the previous
   * major. The end image keeps Testcontainers' default policy, which pulls only when the image is
   * not already local: the one the Gradle task just built therefore never leaves the machine, while
   * a hand-set {@code SOLR_END_IMAGE} naming a published image still resolves.
   */
  private ImagePullPolicy pullPolicyFor(String image) {
    return image.equals(beginImage) ? PullPolicy.alwaysPull() : PullPolicy.defaultPolicy();
  }

  private String imageOverride(String variable, String fallback) {
    String override = System.getenv(variable);
    return (override == null || override.isBlank()) ? fallback : override;
  }

  /** Waits for {@code solr healthcheck} inside the container to report the collection healthy. */
  private void awaitHealthy(Node node, boolean secured) {
    TimeOut timeout = new TimeOut(30, TimeUnit.SECONDS, TimeSource.NANO_TIME);
    var last = new AtomicReference<ExecResult>();
    try {
      timeout.waitFor(
          "test-collection to report healthy on " + node.name,
          () -> {
            last.set(
                node.exec(
                    withCredentials(
                        secured,
                        "solr",
                        "healthcheck",
                        "-c",
                        "test-collection",
                        "--solr-url",
                        node.httpAddress())));
            return last.get().getExitCode() == 0;
          });
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("Interrupted waiting for " + node.name, e);
    } catch (TimeoutException e) {
      ExecResult result = last.get();
      throw new AssertionError(
          e.getMessage()
              + (result == null
                  ? ""
                  : "\nstdout: " + result.getStdout() + "\nstderr: " + result.getStderr()),
          e);
    }
  }

  private static void assertCutoverRefused(
      Node cliNode, Node zkNode, String reason, String... migrationOptions) {
    String before = "/tmp/security-before-refusal.json";
    String after = "/tmp/security-after-refusal.json";
    assertExec(
        cliNode.execAsSolr(
            "solr", "zk", "cp", "zk:/security.json", before, "--zk-host", zkNode.zkAddress()));
    var migration =
        new ArrayList<>(List.of("solr", "auth", "migrate", "--zk-host", zkNode.zkAddress()));
    migration.addAll(List.of(migrationOptions));
    var attempt = cliNode.execAsSolr(migration.toArray(String[]::new));
    assertNotEquals(0, attempt.getExitCode());
    assertTrue(
        "Expected cutover refusal: " + attempt.getStdout() + attempt.getStderr(),
        (attempt.getStdout() + attempt.getStderr()).contains(reason));
    assertExec(
        cliNode.execAsSolr(
            "solr", "zk", "cp", "zk:/security.json", after, "--zk-host", zkNode.zkAddress()));
    var original = cliNode.exec("cat", before);
    var observed = cliNode.exec("cat", after);
    assertExec(original);
    assertExec(observed);
    assertTrue(
        "Rejected cutover must leave security.json intact",
        original.getStdout().equals(observed.getStdout()));
  }

  /** Asserts security.json in ZooKeeper is the version 2 single-Basic format, or legacy Basic. */
  private static void assertStoredSecurityFormat(Node node, boolean migrated) {
    String copy = "/tmp/security-format-check.json";
    assertExec(
        node.execAsSolr(
            "solr", "zk", "cp", "zk:/security.json", copy, "--zk-host", node.zkAddress()));
    var stored = node.exec("cat", copy);
    assertExec(stored);
    String json = stored.getStdout();
    var formatVersion = Pattern.compile("\"formatVersion\"\\s*:\\s*2\\b");
    var basicScheme = Pattern.compile("\"scheme\"\\s*:\\s*\"basic\"");
    String authentication = migrated ? "MultiAuthPlugin" : "BasicAuthPlugin";
    String authorization =
        migrated ? "MultiAuthRuleBasedAuthorizationPlugin" : "RuleBasedAuthorizationPlugin";
    assertTrue(
        json, migrated ? formatVersion.matcher(json).find() : !json.contains("\"formatVersion\""));
    assertEquals(json, migrated ? 2 : 0, basicScheme.matcher(json).results().count());
    assertTrue(json, json.contains("\"solr." + authentication + "\""));
    assertTrue(json, json.contains("\"solr." + authorization + "\""));
  }

  private static Node replicaHostFrom(String clusterStatus, List<Node> candidates) {
    for (Node node : candidates) {
      if (Pattern.compile("\"node_name\"\\s*:\\s*\"" + Pattern.quote(node.name + ":"))
          .matcher(clusterStatus)
          .find()) {
        return node;
      }
    }
    throw new AssertionError("Expected a replica on a node other than the ZooKeeper host");
  }

  private static void assertIndexedDocument(Node node, String credential) {
    var result =
        curl(
            node,
            "/solr/test-collection/select?q=id%3Arolling-upgrade-smoke&wt=json",
            credential,
            "-fsS");
    assertExec(result);
    assertEquals("1", firstGroup(result.getStdout(), "\"numFound\"\\s*:\\s*(\\d+)"));
  }

  private static void assertMixedVersionShards(Node coordinator, List<Node> olderNodes) {
    var result =
        curl(
            coordinator,
            "/solr/test-collection/select?q=id%3Arolling-upgrade-smoke&wt=json&shards.info=true",
            READER,
            "-fsS");
    assertExec(result);
    var response = (Map<?, ?>) Utils.fromJSONString(result.getStdout());
    // shards.info precedes the response and carries per-shard numFound values.
    assertEquals(1L, ((Number) ((Map<?, ?>) response.get("response")).get("numFound")).longValue());
    var shards = (Map<?, ?>) response.get("shards.info");
    assertNotNull("Expected shard diagnostics on the mixed-version query", shards);
    assertTrue(
        "No shard on an older node answered: " + shards,
        shards.values().stream()
            .map(shard -> (Map<?, ?>) shard)
            .filter(shard -> !shard.containsKey("error"))
            .map(shard -> String.valueOf(shard.get("shardAddress")))
            .anyMatch(
                address ->
                    olderNodes.stream()
                        .anyMatch(
                            node ->
                                address.startsWith(node.name + ":")
                                    || address.contains("://" + node.name + ":"))));
  }

  @SuppressWarnings("unchecked")
  private static List<Map<String, Object>> getPermissions(Node node) {
    var result = curl(node, "/solr/admin/authorization?wt=json", ADMIN, "-fsS");
    assertExec(result);
    var response = (Map<?, ?>) Utils.fromJSONString(result.getStdout());
    return (List<Map<String, Object>>)
        ((Map<?, ?>) response.get("authorization")).get("permissions");
  }

  private static void awaitReadResponse(Node node, String credential, String expectedStatus)
      throws InterruptedException, TimeoutException {
    awaitReadResponse(node, "/solr/test-collection/select?q=*:*", credential, expectedStatus);
  }

  private static void awaitReadResponse(
      Node node, String endpoint, String credential, String expectedStatus)
      throws InterruptedException, TimeoutException {
    new TimeOut(30, TimeUnit.SECONDS, TimeSource.NANO_TIME)
        .waitFor(
            endpoint + " to return HTTP " + expectedStatus + " on " + node.name,
            () -> {
              var result =
                  curl(node, endpoint, credential, "-sS", "-o", "/dev/null", "-w", "%{http_code}");
              return result.getExitCode() == 0 && result.getStdout().equals(expectedStatus);
            });
  }

  private static void awaitLiveNodes(Node node, int expected)
      throws InterruptedException, TimeoutException {
    new TimeOut(45, TimeUnit.SECONDS, TimeSource.NANO_TIME)
        .waitFor(
            expected + " live nodes",
            () -> {
              var result = curl(node, CLUSTER_STATUS, ADMIN, "-fsS");
              return result.getExitCode() == 0 && liveNodeCount(result.getStdout()) == expected;
            });
  }

  private static void awaitReaderRole(Node node, String role)
      throws InterruptedException, TimeoutException {
    var readerRoles = Pattern.compile("\"rolling-reader\"\\s*:\\s*\\[([^]]*)]");
    new TimeOut(30, TimeUnit.SECONDS, TimeSource.NANO_TIME)
        .waitFor(
            "reader role " + role + " on " + node.name,
            () -> {
              var result = curl(node, "/solr/admin/authorization", ADMIN, "-fsS");
              var roles = readerRoles.matcher(result.getStdout());
              return result.getExitCode() == 0
                  && roles.find()
                  && roles.group(1).contains("\"" + role + "\"");
            });
  }

  private static String[] withCredentials(boolean secured, String... args) {
    if (!secured) {
      return args;
    }
    ArrayList<String> command = new ArrayList<>(List.of(args));
    command.addAll(List.of("--credentials", ADMIN));
    return command.toArray(String[]::new);
  }

  private static ExecResult curl(Node node, String endpoint, String credential, String... options) {
    var command = new ArrayList<String>();
    command.add("curl");
    if (credential != null) {
      command.addAll(List.of("--user", credential));
    }
    command.addAll(List.of(options));
    command.add(node.httpAddress() + endpoint);
    return node.exec(command.toArray(String[]::new));
  }

  private static ExecResult securityEdit(
      Node node, String section, String credential, String json) {
    return curl(
        node,
        "/solr/admin/" + section,
        credential,
        "-fsS",
        "-H",
        "Content-Type: application/json",
        "--data-binary",
        json);
  }

  private static void awaitActiveSecurityPlugins(Node node, boolean migrated)
      throws InterruptedException, TimeoutException {
    String prefix = "org.apache.solr.security.";
    String authenticationClass = prefix + (migrated ? "MultiAuthPlugin" : "BasicAuthPlugin");
    String authorizationClass =
        prefix
            + (migrated ? "MultiAuthRuleBasedAuthorizationPlugin" : "RuleBasedAuthorizationPlugin");
    var authentication =
        Pattern.compile(
            "\"authenticationPlugin\"\\s*:\\s*\"" + Pattern.quote(authenticationClass) + "\"");
    var authorization =
        Pattern.compile(
            "\"authorizationPlugin\"\\s*:\\s*\"" + Pattern.quote(authorizationClass) + "\"");
    new TimeOut(30, TimeUnit.SECONDS, TimeSource.NANO_TIME)
        .waitFor(
            "active authentication and authorization plugins on " + node.name,
            () -> {
              var info = curl(node, "/solr/admin/info/system?wt=json", ADMIN, "-fsS");
              return info.getExitCode() == 0
                  && authentication.matcher(info.getStdout()).find()
                  && authorization.matcher(info.getStdout()).find();
            });
  }

  private static void assertSecurity(List<Node> nodes, boolean migrated, String readerCredential)
      throws InterruptedException, TimeoutException {
    String endpoint = "/solr/admin/authorization";
    String role = "{\"rolling-reader\":\"search\"}";
    String payload = "{\"set-user-role\":" + (migrated ? "{\"basic\":" + role + "}" : role) + "}";
    for (Node node : nodes) {
      awaitActiveSecurityPlugins(node, migrated);
      var anonymous = curl(node, endpoint, null, "-sS", "-o", "/dev/null", "-w", "%{http_code}");
      assertExec(anonymous);
      assertEquals(node.name, "401", anonymous.getStdout());
      var denied =
          curl(
              node,
              endpoint,
              readerCredential,
              "-sS",
              "-o",
              "/dev/null",
              "-w",
              "%{http_code}",
              "-H",
              "Content-Type: application/json",
              "--data-binary",
              payload);
      assertExec(denied);
      assertEquals(node.name, "403", denied.getStdout());
    }
  }

  /** Diagnostics, then artifacts, then removal. */
  private void teardown(List<Node> nodes, boolean failed) {
    for (Node node : nodes) {
      if (node.container == null || !node.container.isRunning()) {
        continue;
      }
      try {
        // Persist artifacts
        writeArtifact(node.name + ".log", node.container.getLogs());
        writeArtifact(node.name + ".ps.txt", node.exec("ps", "aux").getStdout());
        if (failed) {
          // Test failed - capturing Docker diagnostics
          log.error(
              "Container {} ({}, image {}) logs:\n{}",
              node.name,
              node.container.getContainerId(),
              node.container.getDockerImageName(),
              node.container.getLogs());
        }
      } catch (RuntimeException e) {
        // A container that died under us must not turn into a second, misleading failure.
        log.warn("Could not collect diagnostics for {}", node.name, e);
      }
    }
    if (artifactDir != null && log.isInfoEnabled()) {
      log.info("Docker artifacts saved to: {}", artifactDir);
    }
    for (Node node : nodes) {
      node.stop();
      node.removeVolume();
    }
  }

  private void writeArtifact(String name, String content) {
    try {
      Files.writeString(artifactDir.resolve(name), content, StandardCharsets.UTF_8);
    } catch (IOException e) {
      // Diagnostics only; losing one must not mask the failure the test is reporting.
      log.warn("Could not write Docker artifact {}", name, e);
    }
  }

  private static void assertExec(ExecResult result) {
    assertEquals(
        "exec failed:\nstdout: " + result.getStdout() + "\nstderr: " + result.getStderr(),
        0,
        result.getExitCode());
  }

  private static String firstGroup(String text, String regex) {
    Matcher matcher = Pattern.compile(regex).matcher(text);
    assertTrue("Output did not match " + regex + ": " + text, matcher.find());
    return matcher.group(1);
  }

  /** Port of {@code jq -r '.cluster.live_nodes | length'}; the array holds no nested brackets. */
  private static int liveNodeCount(String clusterStatusJson) {
    String entries = firstGroup(clusterStatusJson, "\"live_nodes\"\\s*:\\s*\\[([^]]*)]").strip();
    return entries.isEmpty() ? 0 : entries.split(",").length;
  }

  /**
   * One Solr node of the cluster: a container plus the name, port and volume that stay the same
   * when the container behind it is replaced by one on the new image.
   */
  private static final class Node {

    private final String name;
    private final String volume;
    private final int port;
    private final Network network;

    private GenericContainer<?> container;

    Node(int number, Network network, String runId) {
      this.name = "solr-node" + number;
      // Per run: a Docker volume is global to the daemon, so
      // two runs on one machine would otherwise wipe each other's data mid-upgrade.
      this.volume = "solr-data" + number + "-" + runId;
      this.port = 8982 + number;
      this.network = network;
    }

    /**
     * Where another node reaches this one's embedded ZooKeeper, as {@code <alias>:<port>}.
     *
     * <p>The host part is this container's network alias, resolved by Docker's DNS inside the
     * private network; the port is Solr's embedded-ZooKeeper convention of the Solr port plus 1000.
     * Derived from {@link #name} so it cannot drift from the alias the container is created with.
     */
    String zkAddress() {
      return name + ":" + (port + 1000);
    }

    /** Where this node is reached over HTTP from inside the network. */
    String httpAddress() {
      return "http://" + name + ":" + port;
    }

    /** Port of one {@code docker run}, up to but not including starting it. */
    @SuppressWarnings("resource")
    void create(String image, String zkHost, ImagePullPolicy pullPolicy) {
      List<String> command =
          new ArrayList<>(
              List.of(
                  "solr", "start", "-f", "-m", HEAP, "--host", name, "-p", String.valueOf(port)));
      if (zkHost != null) {
        command.add("-z");
        command.add(zkHost);
      }
      container =
          new GenericContainer<>(DockerImageName.parse(image))
              .withImagePullPolicy(pullPolicy)
              .withNetwork(network)
              .withNetworkAliases(name)
              .withEnv("SOLR_MODE", "solrcloud")
              .withCommand(command.toArray(new String[0]))
              .withExposedPorts(port)
              .withStartupTimeout(STARTUP_TIMEOUT)
              .waitingFor(Wait.forListeningPort())
              .withCreateContainerCmdModifier(
                  cmd -> cmd.getHostConfig().withMemory(MEMORY_LIMIT_BYTES));
      // -v solr-dataN:/var/solr. Docker creates the named volume on first use, and it outlives the
      // container, which is what makes the upgrade an upgrade rather than a fresh install.
      container.setBinds(List.of(Bind.parse(volume + ":/var/solr")));
    }

    void start() {
      container.start();
    }

    /** Port of {@code docker stop}, {@code docker rm} and a {@code docker run} on the new image. */
    void upgradeTo(String image, String zkHost, ImagePullPolicy pullPolicy) {
      stop();
      create(image, zkHost, pullPolicy);
      start();
    }

    /** Port of {@code docker exec <node> solr assert --started http://<node>:<port>}. */
    void assertStarted(int timeoutMillis) {
      assertStarted(timeoutMillis, false);
    }

    void assertStarted(int timeoutMillis, boolean secured) {
      assertExec(
          exec(
              withCredentials(
                  secured,
                  "solr",
                  "assert",
                  "--started",
                  httpAddress(),
                  "--timeout",
                  String.valueOf(timeoutMillis))));
    }

    ExecResult exec(String... command) {
      try {
        return container.execInContainer(command);
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new AssertionError(e);
      }
    }

    /** Port of {@code docker exec --user=solr}. */
    ExecResult execAsSolr(String... command) {
      try {
        return container.execInContainer(
            ExecConfig.builder().user("solr").command(command).build());
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new AssertionError(e);
      }
    }

    /** Testcontainers' stop() also removes the container. */
    void stop() {
      if (container != null) {
        // A clean shutdown removes the live node at once; a killed node's lingers until its
        // ZooKeeper session expires, stalling the replacement node's startup.
        if (container.isRunning()) {
          container
              .getDockerClient()
              .stopContainerCmd(container.getContainerId())
              .withTimeout(30)
              .exec();
        }
        container.stop();
        container = null;
      }
    }

    void removeVolume() {
      try {
        DockerClientFactory.instance().client().removeVolumeCmd(volume).exec();
      } catch (RuntimeException e) {
        // Absent, or still in use by a container this test does not own; nothing to do either way.
        log.debug("Could not remove volume {}", volume, e);
      }
    }
  }
}
