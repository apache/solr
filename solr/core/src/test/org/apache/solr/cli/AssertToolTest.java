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
package org.apache.solr.cli;

import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;
import org.apache.solr.client.solrj.impl.CloudSolrClient;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.common.cloud.ZkStateReader;
import org.apache.solr.common.util.SuppressForbidden;
import org.junit.BeforeClass;
import org.junit.Test;

public class AssertToolTest extends SolrCloudTestCase {

  /** Runs the tool. Overridden by the picocli variant of this test. */
  protected int runTool(String[] args, Class<? extends ToolBase> clazz) throws Exception {
    return CLITestHelper.runTool(args, clazz);
  }

  @BeforeClass
  public static void setupCluster() throws Exception {
    configureCluster(1).addConfig("conf", configset("cloud-minimal")).configure();
  }

  @Test
  @SuppressWarnings("removal")
  @SuppressForbidden(reason = "Deprecated, for removal in future Java version")
  public void raisesExitCode100OnError() throws Exception {
    assumeTrue(
        "This test only works with security manager, as it raises an error accessing /tmp",
        System.getSecurityManager() != null);
    final String[] args = new String[] {"assert", "--exitcode", "--exists", "/tmp"};

    final int numAssertionsFailed = runTool(args, AssertTool.class);

    assertEquals("Expected AssertTool to raise an error", 100, numAssertionsFailed);
  }

  @Test
  public void checksForTheExistenceOfDirectoryThatExists() throws Exception {
    Path tempDir = Files.createTempDirectory("myTempDir");
    final String[] args = new String[] {"assert", "--exitcode", "--exists", tempDir.toString()};

    final int numAssertionsFailed = runTool(args, AssertTool.class);

    assertEquals(
        "Expected AssertTool to pass assertion that directory exists", 0, numAssertionsFailed);
  }

  @Test
  public void checksForTheExistenceOfDirectoryThatDoesntExist() throws Exception {
    // we create a tempdir to avoid the Java Security Manager flagging that we can't access
    // /foo/bar/baz directly.
    Path tempDir = Files.createTempDirectory("myTempDir");
    final String[] args =
        new String[] {"assert", "--exitcode", "--exists", tempDir.toString() + "/foo/bar/baz"};

    final int numAssertionsFailed = runTool(args, AssertTool.class);

    assertEquals(
        "Expected AssertTool to fail assertion that directory exists", 1, numAssertionsFailed);
  }

  @Test
  public void checksForTheNonExistenceOfDirectoryThatExists() throws Exception {
    Path tempDir = Files.createTempDirectory("myTempDir");
    final String[] args = new String[] {"assert", "--exitcode", "--not-exists", tempDir.toString()};

    final int numAssertionsFailed = runTool(args, AssertTool.class);

    assertEquals(
        "Expected AssertTool to fail assertion that directory doesnt exist",
        1,
        numAssertionsFailed);
  }

  @Test
  public void checksForTheNonExistenceDirectoryThatDoesntExist() throws Exception {
    Path tempDir = Files.createTempDirectory("myTempDir");
    final String[] args =
        new String[] {"assert", "--exitcode", "--not-exists", tempDir.toString() + "/foo/bar/baz"};

    final int numAssertionsFailed = runTool(args, AssertTool.class);

    assertEquals(
        "Expected AssertTool to fail assertion that directory doesnt exist",
        0,
        numAssertionsFailed);
  }

  @Test
  public void checksForThePresenceOfSolrOnCorrectUrl() throws Exception {
    final String baseUrl = getRealSolrBaseUrl();
    final String[] args = new String[] {"assert", "--exitcode", "--started", baseUrl};

    final int numAssertionsFailed = runTool(args, AssertTool.class);

    assertEquals(
        "Expected AssertTool to pass assertion when Solr is running on provided URL",
        0,
        numAssertionsFailed);
  }

  @Test
  public void checksForThePresenceOfSolrOnIncorrectUrl() throws Exception {
    final String[] args = new String[] {"assert", "--exitcode", "--started", closedLocalPortUrl()};

    final int numAssertionsFailed = runTool(args, AssertTool.class);

    assertEquals(
        "Expected AssertTool to fail assertion when Solr isn't running on provided URL",
        1,
        numAssertionsFailed);
  }

  @Test
  public void checksForTheAbsenceOfSolrOnCorrectUrl() throws Exception {
    final String baseUrl = getRealSolrBaseUrl();
    final String[] args = new String[] {"assert", "--exitcode", "--not-started", baseUrl};

    final int numAssertionsFailed = runTool(args, AssertTool.class);

    assertEquals(
        "Expected AssertTool to fail assertion when Solr is running on provided URL",
        1,
        numAssertionsFailed);
  }

  @Test
  public void checksForTheAbsenceOfSolrOnIncorrectUrl() throws Exception {
    final String[] args =
        new String[] {"assert", "--exitcode", "--not-started", closedLocalPortUrl()};

    final int numAssertionsFailed = runTool(args, AssertTool.class);

    assertEquals(
        "Expected AssertTool to pass assertion when Solr isn't running on provided URL",
        0,
        numAssertionsFailed);
  }

  /** A URL on a local port where nothing is listening, so connecting fails immediately. */
  private static String closedLocalPortUrl() throws Exception {
    try (ServerSocket socket = new ServerSocket(0)) {
      return "http://127.0.0.1:" + socket.getLocalPort();
    }
  }

  private String getRealSolrBaseUrl() {
    final CloudSolrClient cloudSolrClient = cluster.getSolrClient();
    final Set<String> liveNodes = cloudSolrClient.getClusterState().getLiveNodes();
    final String firstLiveNode = liveNodes.iterator().next();

    return ZkStateReader.from(cloudSolrClient).getBaseUrlForNodeName(firstLiveNode);
  }
}
