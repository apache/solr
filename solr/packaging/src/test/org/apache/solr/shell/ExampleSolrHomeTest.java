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

package org.apache.solr.shell;

import org.junit.Test;

/**
 * Checks that {@code solr start -e} hands {@code --solr-home} and {@code SOLR_HOME} through to
 * {@code RunExampleTool}.
 *
 * <p>Each test points the home at a directory that does not exist, so {@code RunExampleTool}
 * rejects it, naming the path it was given, before any node starts. That keeps this suite on both
 * shells despite SOLR-18650, which keeps example-started nodes bash-only (see {@code ExampleTest}).
 * The directory names contain a space to cover quoting in {@code solr.cmd}.
 */
public class ExampleSolrHomeTest extends SolrCatsTestCase {

  private static final String START_EXAMPLE = "solr start -e techproducts --no-prompt";
  private static final String INVALID_HOME = "Value of --solr-home option is invalid!";

  @Test
  public void solrHomeOptionIsPassedToExample() {
    String home = missingDir("flag home");
    runFail(START_EXAMPLE + " --solr-home \"" + home + "\"")
        .assertContains(INVALID_HOME)
        .assertContains(home)
        .assertNotContains("should be specified only once");
  }

  @Test
  public void solrHomeEnvIsPassedToExample() {
    String home = missingDir("env home");
    env("SOLR_HOME", home);
    runFail(START_EXAMPLE).assertContains(INVALID_HOME).assertContains(home);
  }

  @Test
  public void solrHomeOptionOverridesEnv() {
    String fromEnv = missingDir("env home");
    String fromOption = missingDir("flag home");
    env("SOLR_HOME", fromEnv);
    runFail(START_EXAMPLE + " --solr-home \"" + fromOption + "\"")
        .assertContains(INVALID_HOME)
        .assertContains(fromOption)
        .assertNotContains(fromEnv);
  }

  private String missingDir(String name) {
    return workDir().resolve(name).toAbsolutePath().toString();
  }
}
