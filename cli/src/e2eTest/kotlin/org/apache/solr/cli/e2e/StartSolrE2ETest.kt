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

import java.io.File
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/** Port of the CATS `StartSolrTest`, plus the basics of starting and stopping. */
class StartSolrE2ETest : SolrCliTestBase() {

    private fun assertCloud(port: Int) = assertContains(http("/solr/admin/info/system", port), "\"mode\":\"solrcloud\"")

    private fun jmxSession() = cli.withEnv("SOLR_JMX_ENABLED" to "true", "SOLR_JMX_RMI_PORT" to port("SOLR_PORT3").toString())

    @Test
    fun startsAndStops() {
        classCli.run("start")
        cli.run("status").assertContains("running on port \${SOLR_PORT}")
        cli.run("stop").assertContains("stopped")
        cli.run("status").assertContains("No Solr nodes are running.")
    }

    @Test
    fun portsAreFreedAfterStop() {
        classCli.run("start")
        assertFalse(PortBlocks.isFree(port("SOLR_PORT")))
        cli.run("stop")
        assertTrue(PortBlocks.isFree(port("SOLR_PORT")))
    }

    @Test
    fun stopCommandForSinglePort() {
        cli.run("start")
        cli.run("start -z localhost:\${ZK_PORT} -p \${SOLR_PORT2}")
        assertCloud(port("SOLR_PORT"))
        assertCloud(port("SOLR_PORT2"))

        cli.run("stop -p \${SOLR_PORT2}")
        assertTrue(PortBlocks.isFree(port("SOLR_PORT2")))
        assertCloud(port("SOLR_PORT"))
    }

    @Test
    fun solrStartsWithRemoteJmxEnabled() {
        jmxSession().run("start")
        http("/solr/admin/info/system")
        val consoleLog = File(logsDir, "solr-${port("SOLR_PORT")}-console.log").readText()
        assertFalse("Exception in thread" in consoleLog, "console log reported a thread exception:\n$consoleLog")
    }

    @Test
    fun deprecatedSystemPropertiesConvertedToModernProperties() {
        cli.run("start -Ddisable.config.edit=true")
        assertContains(
            File(logsDir, "solr.log").readText(),
            "Deprecated system property disable.config.edit has been replaced by solr.api.config.edit.enabled",
        )
    }

    @Test
    fun startWithCustomJettyOptions() {
        jmxSession().run("start --jetty-config \"--module=server\"")
        http("/solr/admin/info/system")
    }

    @Test
    fun webappIsDeployedAtTheSolrContext() {
        cli.run("start")
        request("/solr/admin/info/system").assertStatus(200)
        request("/not-solr/admin/info/system").assertStatus(404)
    }

    @Test
    fun cloudFlagStartsInCloudMode() {
        cli.run("start --cloud")
        assertCloud(port("SOLR_PORT"))
    }

    @Test
    fun bootstrappingAConfigset() {
        val confdir = File(Distribution.dir, "server/solr/configsets/sample_techproducts_configs/conf")
        assertTrue(confdir.isDirectory, "missing configset directory $confdir")
        cli.run(listOf("start", "-Dbootstrap_confdir=$confdir", "-Dcollection.configName=techproducts"))
        assertContains(http("/api/configsets"), "\"techproducts\"")
    }

    @Test
    fun theSameNodeCannotBeStartedTwice() {
        cli.run("start")
        cli.runFail("start").assertContains("already being used")
    }

    /** SOLR-15441. */
    @Test
    fun logsDirWithASpace() {
        val logs = File(testDir, "my logs").apply { mkdirs() }
        val session = cli.withEnv("SOLR_LOGS_DIR" to logs.path)
        session.run("start")
        session.run("assert --started http://localhost:\${SOLR_PORT} --timeout 5000")
        assertTrue(File(logs, "solr.log").exists(), "no solr.log in $logs")
        session.run("stop --all")
        session.run("assert --not-started http://localhost:\${SOLR_PORT} --timeout 5000")
    }
}
