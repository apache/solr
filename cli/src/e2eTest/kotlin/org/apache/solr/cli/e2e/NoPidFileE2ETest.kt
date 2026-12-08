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
import kotlin.test.assertTrue
import org.junit.jupiter.api.Assumptions.assumeFalse

/**
 * Port of the CATS `NoPidFileTest`: a node whose PID file is gone, as with a foreground start in a
 * container, is still found by its command line.
 */
class NoPidFileE2ETest : SolrCliTestBase() {

    private fun needsVisibleArguments() {
        // ProcessHandle does not show the arguments of other processes on Windows
        assumeFalse(System.getProperty("os.name").startsWith("Windows"), "process arguments are not visible on Windows")
    }

    private fun startSolrWithoutPidFile() {
        cli.run("start")
        val pidFile = File(testDir, "../pids/solr-${port("SOLR_PORT")}.pid").canonicalFile
        assertTrue(pidFile.exists(), "start wrote no PID file at $pidFile")
        assertTrue(pidFile.renameTo(File(testDir, pidFile.name)))
    }

    @Test
    fun statusFindsARunningNodeThatHasNoPidFile() {
        needsVisibleArguments()
        startSolrWithoutPidFile()
        cli.run("status").assertContains("running on port \${SOLR_PORT}")
    }

    /** Where the process cannot be seen, as on Windows, the stop port of the node on the port still works. */
    @Test
    fun stopByPortWorksWithoutAPidFile() {
        startSolrWithoutPidFile()
        cli.run("stop -p \${SOLR_PORT}").assertNotContains("No Solr process")
        assertTrue(PortBlocks.isFree(port("SOLR_PORT")))
    }
}
