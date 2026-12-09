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

package org.apache.solr.cli.e2e

import kotlin.test.Test
import kotlin.test.assertContains
import org.junit.jupiter.api.BeforeAll

/** Port of the CATS `ExampleTest`: the cloud example started once for the class. */
class ExampleE2ETest : SolrCliTestBase() {

    private val linux = System.getProperty("os.name").startsWith("Linux")

    @BeforeAll
    fun startExample() {
        classCli.run(
            "start example cloud --no-prompt --jvm-opts \"-Dcustom.prop=helloworld\" --solr-home \"\${SOLR_HOME}\"",
        ).assertContains("SolrCloud example running, please visit: http://localhost:\${SOLR_PORT}/solr")
    }

    @Test
    fun cloudExampleWithoutPromptStartsTwoCloudNodes() {
        for (port in listOf("\${SOLR_PORT}", "\${SOLR_PORT2}")) {
            assertContains(http("/solr/admin/info/system", cli.expand(port).toInt()), "\"mode\":\"solrcloud\"")
        }
        assertContains(http("/api/cluster/nodes"), cli.expand(":\${SOLR_PORT2}_solr"))
    }

    @Test
    fun cloudExampleCreatesGettingstarted() {
        assertContains(http("/api/collections"), "gettingstarted")
    }

    @Test
    fun cloudExamplePassesJvmOptsToEveryNode() {
        for (port in listOf("\${SOLR_PORT}", "\${SOLR_PORT2}")) {
            assertContains(http("/solr/admin/info/properties", cli.expand(port).toInt()), "helloworld")
        }
    }

    @Test
    fun examplesSuppressResourceLimitWarnings() {
        // Both starts fail on the missing server directory, so nothing is started.
        val session = cli.withEnv(
            "SOLR_ULIMIT_CHECKS_ENABLED" to "true",
            "SOLR_ULIMIT_RECOMMENDED_OPEN_FILES" to "2147483647",
        )
        val server = " --server-dir \"\${TEST_DIR}/missing-server\""
        val start = session.runFail("start$server").assertContains("not found")
        // the CLI reads the user limits from /proc, which only Linux has
        if (linux) start.assertContains("Your open file limit")
        session.runFail("start example films$server")
            .assertContains("not found")
            .assertNotContains("solr.ulimit.checks.enabled")
    }
}
