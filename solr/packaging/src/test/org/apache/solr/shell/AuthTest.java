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

import java.io.IOException;
import org.junit.Before;
import org.junit.Test;

/**
 * Port of {@code test_auth.bats}. There are further auth tests in {@link SslTest}.
 *
 * <p>{@code solr auth enable} rewrites the include file, by default the distribution's own and so
 * shared with every concurrent class, so {@link #cleanSetup} points {@code SOLR_INCLUDE} at a
 * private copy — as {@code SslTest} does.
 */
public class AuthTest extends SolrCatsTestCase {

  @Before
  public void cleanSetup() throws IOException {
    // Every test starts its own Solr, from a clean SOLR_HOME. The
    // wipe also discards the embedded ZooKeeper's data, and with it any security.json.
    harnessEnv.resetSolrHome();

    // 'solr auth enable' appends to the include file, which by default belongs to the distribution
    // every test class shares, so each test gets a private copy in its own work directory. The
    // name has to keep its extension: bin\solr.cmd CALLs the include file.
    String includeFile = includeFileName();
    env(
        "SOLR_INCLUDE",
        copy(harnessEnv.solrTip().resolve("bin").resolve(includeFile).toString(), includeFile)
            .toString());
  }

  @Test
  @AwaitsFix(bugUrl = "https://issues.apache.org/jira/browse/SOLR-18648")
  public void authRejectsBlockUnknownOptionWithInvalidBoolean() {
    runFail("solr auth enable --type basicAuth --credentials any:any --block-unknown ture")
        .assertContains("Argument [block-unknown] must be either true or false, but was [ture]");
  }

  @Test
  @AwaitsFix(bugUrl = "https://issues.apache.org/jira/browse/SOLR-18648")
  public void authRejectsUpdateIncludeFileOnlyOptionWithInvalidBoolean() {
    runFail(
            "solr auth enable --type basicAuth --credentials any:any --update-include-file-only ture")
        .assertContains(
            "Argument [update-include-file-only] must be either true or false, but was [ture]");
  }

  @Test
  public void authEnableDisableLifecycle() {
    run("solr start");
    run("solr auth enable --type basicAuth --credentials name:password");
    run("solr assert --started http://localhost:${SOLR_PORT} --timeout 5000");

    http(
            "/solr/admin/collections?action=CREATE&collection.configName=_default&name=test"
                + "&numShards=2&replicationFactor=1&router.name=compositeId&wt=json",
            "name",
            "password")
        .assertContains("\"status\":0");

    run("solr auth disable");
    http("/solr/test/select?q=*:*").assertContains("\"numFound\":0");
    run("solr stop --all");
  }

  @Test
  public void enableAuthConnectsViaZookeeper() {
    run("solr start");
    run("solr auth enable --type basicAuth --credentials name:password -z localhost:${ZK_PORT}")
        .assertContains("Successfully enabled basic auth");
    http("/api/collections", "name", "password").assertContains("\"status\":0");

    run("solr auth disable -z localhost:${ZK_PORT}");
    http("/api/collections").assertContains("\"status\":0");
    run("solr stop --all");
  }

  @Test
  public void migrateAcceptsFlagAndZkHostInEitherOrder() {
    run("solr start");
    run(
        "solr auth enable --type basicAuth --credentials name:password"
            + " --block-unknown true -z localhost:${ZK_PORT}");
    run("solr auth rollback --zk-host localhost:${ZK_PORT}")
        .assertContains("Converted the current security configuration to legacy Basic");
    run("solr auth migrate --confirm-upgraded --zk-host localhost:${ZK_PORT}")
        .assertContains("Migrated security.json to MultiAuth format version 2");
    run("solr auth rollback --zk-host localhost:${ZK_PORT}");
    run("solr auth migrate --zk-host localhost:${ZK_PORT} --confirm-upgraded")
        .assertContains("Migrated security.json to MultiAuth format version 2");
    run("solr auth disable -z localhost:${ZK_PORT}");
    run("solr stop --all");
  }
}
