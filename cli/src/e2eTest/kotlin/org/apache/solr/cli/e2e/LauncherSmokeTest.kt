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
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** Runs the commands through the generated launcher scripts, as users do, not in-process. */
class LauncherSmokeTest : SolrCliTestBase() {

    @Test
    fun launcherPrintsTheVersion() {
        val result = launcher("--version")
        assertEquals(0, result.exitCode, result.toString())
        assertTrue(Regex("""\d+\.\d+\.\d+(-SNAPSHOT)?""").containsMatchIn(result.output), result.toString())
    }

    /** SOLR-18649: a JVM that cannot start fails the command, here even its help. */
    @Test
    fun theToolOptionsGoToTheJvmOfTheCli() {
        val result = launcherWithEnv(mapOf("SOLR_TOOL_OPTS" to "-XX:SolrInvalidOptionForTest"), "--help")
        assertEquals(1, result.exitCode, result.toString())
        assertContains(result.output, "Unrecognized VM option")
    }

    /** SOLR_OPTS are the node's: a debugger port or a large heap in them must not reach every command. */
    @Test
    fun theNodeOptionsStayAwayFromTheJvmOfTheCli() {
        val result = launcherWithEnv(mapOf("SOLR_OPTS" to "-XX:SolrInvalidOptionForTest"), "--help")
        assertEquals(0, result.exitCode, result.toString())
    }

    @Test
    fun launcherFindsTheDistributionItIsBundledWith() {
        val install = File(testDir, "dist")
        // the distribution's layout: bin/solr, bin/solr.bat and lib/cli
        Distribution.launcherDir.copyRecursively(install)
        // copying drops the executable bit, which only Windows does without
        File(install, "bin/solr").setExecutable(true)
        val lib = File(install, "server/solr-webapp/webapp/WEB-INF/lib").apply { mkdirs() }
        File(lib, "solr-core-7.8.9.jar").writeText("x")

        val result = launcherAt(install, setOf("SOLR_INSTALL_DIR"), "--version")

        assertEquals("Client version: 7.8.9", result.output.trim(), result.toString())
    }

    @Test
    fun theDistributionShipsTheLauncherAsBinSolr() {
        val coreJar = File(Distribution.dir, "server/solr-webapp/webapp/WEB-INF/lib").listFiles().orEmpty()
            .single { Regex("""solr-core-\d.*\.jar""").matches(it.name) }
        val version = coreJar.name.removePrefix("solr-core-").removeSuffix(".jar")

        val result = launcherAt(Distribution.dir, setOf("SOLR_INSTALL_DIR"), "--version")

        assertEquals("Client version: $version", result.output.trim(), result.toString())
        assertTrue(File(Distribution.dir, "lib/cli").listFiles().orEmpty().any { it.name.startsWith("solr-cli") }, "the jars are in lib/cli")
    }

    @Test
    fun launcherStartsReportsAndStopsSolr() {
        assertEquals(0, launcher("start").exitCode)
        launcher("status").assertContains("running on port \${SOLR_PORT}")
        launcher("stop").assertContains("stopped")
        launcher("status").assertContains("No Solr nodes are running.")
    }
}
