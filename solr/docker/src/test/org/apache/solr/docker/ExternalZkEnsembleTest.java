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

import static org.apache.solr.docker.DockerHelpers.HEAP;
import static org.apache.solr.docker.DockerHelpers.MEMORY_LIMIT_BYTES;
import static org.apache.solr.docker.DockerHelpers.STARTUP_TIMEOUT;
import static org.apache.solr.docker.DockerHelpers.assertExec;
import static org.apache.solr.docker.DockerHelpers.exec;
import static org.apache.solr.docker.DockerHelpers.imageOverride;
import static org.apache.solr.docker.DockerHelpers.jsonInt;
import static org.apache.solr.docker.DockerHelpers.jsonPath;
import static org.apache.solr.docker.DockerHelpers.liveNodeCount;
import static org.apache.solr.docker.DockerHelpers.requireProperty;

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;
import java.lang.invoke.MethodHandles;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.lucene.tests.util.QuickPatchThreadsFilter;
import org.apache.solr.SolrIgnoredThreadsFilter;
import org.apache.solr.SolrTestCase;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.Container.ExecResult;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.utility.DockerImageName;

/**
 * System integration test for SolrCloud against an external, three-server ZooKeeper ensemble: the
 * deployment mode where ZooKeeper runs outside Solr, as opposed to Solr's embedded ZooKeeper.
 *
 * <p>Both ZooKeeper and Solr run in containers on one private Docker network, so the addresses
 * ZooKeeper advertises in its ensemble config ({@code zk1:2181}, ...) resolve for Solr just as they
 * would in a real deployment. Solr's ZooKeeper client follows that config, which rules out running
 * Solr in this JVM against containers reached through mapped ports.
 *
 * <p>Runs only from the {@code dockerExternalZkEnsembleTest} Gradle task, which builds the Solr
 * image from the working tree. The ZooKeeper image can be overridden with {@code SOLR_ZK_IMAGE}.
 */
// ThreadLeakFilters are not additive, so SolrTestCase's own two are repeated here.
@ThreadLeakFilters(
    defaultFilters = true,
    filters = {
      SolrIgnoredThreadsFilter.class,
      QuickPatchThreadsFilter.class,
      DockerHelpers.TestcontainersThreadsFilter.class
    })
public class ExternalZkEnsembleTest extends SolrTestCase {

  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  private static final String DEFAULT_ZK_IMAGE = "zookeeper:3.9";

  private static final int ZK_SERVERS = 3;
  private static final int ZK_CLIENT_PORT = 2181;
  private static final int SOLR_PORT = 8983;
  private static final String COLLECTION = "external-zk";

  /** Every request is sent from inside the container it targets, so loopback reaches its node. */
  private static final String LOCAL_SOLR = "http://localhost:" + SOLR_PORT;

  /** How long to wait for ZooKeeper to elect a leader, or for Solr to reconnect after one dies. */
  private static final Duration CONVERGE_TIMEOUT = Duration.ofSeconds(60);

  @Test
  public void solrCloudOnExternalZkEnsemble() {
    assumeTrue("Docker is not available", DockerClientFactory.instance().isDockerAvailable());
    String solrImage = requireProperty("solr.docker.imageId", "dockerExternalZkEnsembleTest");
    String zkImage = imageOverride("SOLR_ZK_IMAGE", DEFAULT_ZK_IMAGE);

    List<GenericContainer<?>> zks = new ArrayList<>();
    List<GenericContainer<?>> solrs = new ArrayList<>();
    boolean failed = true;
    // The inner finally stops the containers before try-with-resources removes the network, which
    // Docker refuses while containers are still attached to it.
    try (Network network = Network.newNetwork()) {
      try {
        for (int id = 1; id <= ZK_SERVERS; id++) {
          zks.add(zkContainer(zkImage, network, id));
        }
        Startables.deepStart(zks).join();
        waitFor(
            "a ZooKeeper leader among " + ZK_SERVERS + " servers", () -> zkLeader(zks).isPresent());

        String zkHost = zkHost();
        GenericContainer<?> solr1 = solrContainer(solrImage, network, "solr1", zkHost);
        GenericContainer<?> solr2 = solrContainer(solrImage, network, "solr2", zkHost);
        solrs.addAll(List.of(solr1, solr2));
        Startables.deepStart(solrs).join();
        waitFor("2 live Solr nodes", () -> liveNodes(solr1) == 2);

        assertExec(
            exec(
                solr1,
                "solr",
                "create",
                "-c",
                COLLECTION,
                "--shards",
                "2",
                "--solr-url",
                LOCAL_SOLR));
        waitFor(
            COLLECTION + " to report healthy",
            () ->
                exec(solr1, "solr", "healthcheck", "-c", COLLECTION, "--solr-url", LOCAL_SOLR)
                        .getExitCode()
                    == 0);

        String status = get(solr1, "/solr/admin/zookeeper/status");
        assertEquals(status, "ensemble", jsonPath(status, "zkStatus/mode"));
        assertEquals(status, ZK_SERVERS, jsonInt(status, "zkStatus/ensembleSize"));
        assertEquals(status, "green", jsonPath(status, "zkStatus/status"));

        assertTrue("Could not index before-failover", tryIndex(solr1, "before-failover"));
        assertEquals(1, numFound(solr2));

        // Losing the leader leaves 2 of 3 servers, still a quorum, so Solr must carry on.
        zkLeader(zks).orElseThrow().stop();

        // Succeeds once the two survivors have elected a new leader and Solr has reconnected.
        waitFor(
            "indexing through solr2 after the ZooKeeper leader stopped",
            () -> tryIndex(solr2, "after-failover"));
        waitFor("both documents visible from solr1", () -> numFound(solr1) == 2);
        assertEquals(2, liveNodes(solr1));

        String degraded = get(solr1, "/solr/admin/zookeeper/status");
        assertEquals(degraded, ZK_SERVERS, jsonInt(degraded, "zkStatus/ensembleSize"));
        assertEquals(degraded, "yellow", jsonPath(degraded, "zkStatus/status"));

        failed = false;
      } finally {
        if (failed) {
          logContainers(zks);
          logContainers(solrs);
        }
        solrs.forEach(GenericContainer::stop);
        zks.forEach(GenericContainer::stop);
      }
    }
  }

  @SuppressWarnings("resource")
  private static GenericContainer<?> zkContainer(String image, Network network, int id) {
    String servers =
        IntStream.rangeClosed(1, ZK_SERVERS)
            .mapToObj(i -> "server." + i + "=zk" + i + ":2888:3888;" + ZK_CLIENT_PORT)
            .collect(Collectors.joining(" "));
    return new GenericContainer<>(DockerImageName.parse(image))
        .withNetwork(network)
        .withNetworkAliases("zk" + id)
        .withEnv("ZOO_MY_ID", String.valueOf(id))
        .withEnv("ZOO_SERVERS", servers)
        // Solr's ZK Status page reads these four-letter-word commands.
        .withEnv("ZOO_4LW_COMMANDS_WHITELIST", "mntr,conf,ruok")
        .withExposedPorts(ZK_CLIENT_PORT)
        .withStartupTimeout(STARTUP_TIMEOUT)
        .waitingFor(Wait.forListeningPort());
  }

  @SuppressWarnings("resource")
  private static GenericContainer<?> solrContainer(
      String image, Network network, String name, String zkHost) {
    return new GenericContainer<>(DockerImageName.parse(image))
        .withNetwork(network)
        .withNetworkAliases(name)
        .withCommand(
            "solr",
            "start",
            "-f",
            "-m",
            HEAP,
            "--host",
            name,
            "-p",
            String.valueOf(SOLR_PORT),
            "-z",
            zkHost)
        .withExposedPorts(SOLR_PORT)
        .withStartupTimeout(STARTUP_TIMEOUT)
        .waitingFor(Wait.forListeningPort())
        .withCreateContainerCmdModifier(cmd -> cmd.getHostConfig().withMemory(MEMORY_LIMIT_BYTES));
  }

  private static String zkHost() {
    return IntStream.rangeClosed(1, ZK_SERVERS)
        .mapToObj(i -> "zk" + i + ":" + ZK_CLIENT_PORT)
        .collect(Collectors.joining(","));
  }

  /** The ZooKeeper container currently leading, according to {@code zkServer.sh status}. */
  private static Optional<GenericContainer<?>> zkLeader(List<GenericContainer<?>> zks) {
    return zks.stream()
        .filter(zk -> exec(zk, "zkServer.sh", "status").getStdout().contains("Mode: leader"))
        .findFirst();
  }

  /** {@code curl} against this node's own Solr; the result is the caller's to check. */
  private static ExecResult curl(GenericContainer<?> solr, String path, String... options) {
    List<String> command = new ArrayList<>(List.of("curl", "-fsS"));
    command.addAll(List.of(options));
    command.add(LOCAL_SOLR + path);
    return exec(solr, command.toArray(new String[0]));
  }

  /** The body of a GET that must succeed. */
  private static String get(GenericContainer<?> solr, String path) {
    ExecResult result = curl(solr, path);
    assertExec(result);
    return result.getStdout();
  }

  private static boolean tryIndex(GenericContainer<?> solr, String id) {
    return curl(
                solr,
                "/solr/" + COLLECTION + "/update?commit=true",
                "-H",
                "Content-Type: application/json",
                "--data-binary",
                "[{\"id\":\"" + id + "\"}]")
            .getExitCode()
        == 0;
  }

  private static int numFound(GenericContainer<?> solr) {
    return jsonInt(get(solr, "/solr/" + COLLECTION + "/select?q=*:*&rows=0"), "response/numFound");
  }

  /** Live node count, or -1 while the node can't answer. */
  private static int liveNodes(GenericContainer<?> solr) {
    ExecResult clusterStatus = curl(solr, "/solr/admin/collections?action=CLUSTERSTATUS");
    return clusterStatus.getExitCode() == 0 ? liveNodeCount(clusterStatus.getStdout()) : -1;
  }

  private static void waitFor(String what, BooleanSupplier condition) {
    DockerHelpers.waitFor(what, CONVERGE_TIMEOUT, condition);
  }

  private static void logContainers(List<GenericContainer<?>> containers) {
    for (GenericContainer<?> container : containers) {
      if (!container.isRunning()) {
        continue;
      }
      try {
        log.error(
            "Container {} ({}) logs:\n{}",
            container.getNetworkAliases(),
            container.getDockerImageName(),
            container.getLogs());
      } catch (RuntimeException e) {
        // A container that died under us must not mask the failure being reported.
        log.warn("Could not collect logs for {}", container.getNetworkAliases(), e);
      }
    }
  }
}
