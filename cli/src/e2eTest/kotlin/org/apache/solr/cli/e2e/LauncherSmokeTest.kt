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

    @Test
    fun launcherFindsTheDistributionItIsBundledWith() {
        val install = File(testDir, "dist")
        Distribution.launcherDir.copyRecursively(File(install, "cli"))
        val lib = File(install, "server/solr-webapp/webapp/WEB-INF/lib").apply { mkdirs() }
        File(lib, "solr-core-7.8.9.jar").writeText("x")

        val result = launcherAt(File(install, "cli"), setOf("SOLR_INSTALL_DIR"), "--version")

        assertEquals("7.8.9", result.output.trim(), result.toString())
    }

    @Test
    fun launcherStartsReportsAndStopsSolr() {
        assertEquals(0, launcher("start").exitCode)
        launcher("status").assertContains("running on port \${SOLR_PORT}")
        launcher("stop").assertContains("stopped")
        launcher("status").assertContains("No Solr nodes are running.")
    }
}
