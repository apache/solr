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

import java.io.Reader;
import java.net.ServerSocket;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.common.util.Utils;
import org.apache.solr.embedded.JettySolrRunner;
import org.junit.BeforeClass;
import org.junit.Test;

public class StatusToolTest extends SolrCloudTestCase {

  @BeforeClass
  public static void setupCluster() throws Exception {
    configureCluster(2).configure();
  }

  /** Runs the tool and returns a reader over its output. Overridden by the picocli variant. */
  protected Reader runStatusTool(String[] toolArgs) throws Exception {
    CLITestHelper.TestingRuntime runtime = new CLITestHelper.TestingRuntime(true);
    StatusTool tool = new StatusTool(runtime);
    tool.runTool(SolrCLI.processCommandLineArgs(tool, toolArgs));
    return runtime.getReader();
  }

  /** Check the tool returns expected details by specifying Solr URL on the command line. */
  @Test
  public void testSolrUrlStatus() throws Exception {

    JettySolrRunner randomJetty = cluster.getRandomJetty(random());
    String baseUrl = randomJetty.getBaseUrl().toString();

    Map<?, ?> obj =
        (Map<?, ?>) Utils.fromJSON(runStatusTool(new String[] {"status", "--solr-url", baseUrl}));
    assertTrue(obj.containsKey("version"));
    assertTrue(obj.containsKey("startTime"));
    assertTrue(obj.containsKey("uptime"));
    assertTrue(obj.containsKey("memory"));
  }

  /** A timed-out wait names the URL it polled and why the last attempt failed. */
  @Test
  public void testWaitTimeoutReportsLastFailure() throws Exception {
    String url;
    try (ServerSocket closed = new ServerSocket(0)) {
      url = "http://127.0.0.1:" + closed.getLocalPort() + "/solr";
    }
    StatusTool tool = new StatusTool(new CLITestHelper.TestingRuntime(true));
    TimeoutException timedOut =
        expectThrows(
            TimeoutException.class, () -> tool.waitToSeeSolrUp(url, null, 1, TimeUnit.SECONDS));
    assertTrue(timedOut.getMessage(), timedOut.getMessage().contains(url));
    assertTrue(timedOut.getMessage(), timedOut.getMessage().contains("Last error: "));
    assertNotNull(timedOut.getCause());
  }
}
