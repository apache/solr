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

package org.apache.solr.cli.commands

import kotlin.random.Random
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotEquals
import kotlin.test.assertTrue
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.runTest
import kotlinx.io.buffered
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import kotlinx.io.files.SystemTemporaryDirectory
import kotlinx.io.writeString
import org.apache.solr.cli.instance.PidFiles
import org.apache.solr.cli.instance.SolrArguments
import org.apache.solr.cli.instance.StopSignal
import org.apache.solr.cli.runCli
import org.apache.solr.cli.testing.FakePlatformServices

class RestartCommandTest {

    private val install = Path(SystemTemporaryDirectory, "solr-cli-restart-${Random.nextLong().toULong()}")
    private val server = Path(install, "server")
    private val pidDir = Path(install, "pids")
    private val platform = FakePlatformServices()
    private val processes = platform.processes

    /** Stop requests as (stop port, key). */
    private val signalled = mutableListOf<Pair<Int, String>>()

    /** Whether a Solr that receives the stop request ends. */
    private var signalStopsSolr = true

    private val signal = object : StopSignal() {
        override suspend fun send(port: Int, key: String, host: String): Boolean {
            signalled += port to key
            if (signalStopsSolr) {
                processes.processes.values
                    .filter { SolrArguments.portArgument(port + 1000) in it.arguments.orEmpty() }
                    .forEach { processes.processes.remove(it.pid) }
            }
            return true
        }
    }

    private class Result(val code: Int, val out: String, val err: String) {
        val all get() = out + err
    }

    private fun file(path: Path, text: String = "") {
        SystemFileSystem.createDirectories(path.parent!!)
        SystemFileSystem.sink(path).buffered().use { it.writeString(text) }
    }

    private fun installSolr() {
        file(Path(server, "start.jar"))
        file(Path(server, "solr", "solr.xml"), "<solr/>")
    }

    /** A Solr on [port] with its PID file, as `start` leaves it. */
    private fun runningSolr(pid: Long, port: Int) {
        processes.solr(pid, port)
        PidFiles(pidDir).write(port, pid, 1_000L)
    }

    @AfterTest
    fun cleanup() {
        fun delete(path: Path) {
            if (!SystemFileSystem.exists(path)) return
            if (SystemFileSystem.metadataOrNull(path)?.isDirectory == true) SystemFileSystem.list(path).forEach(::delete)
            SystemFileSystem.delete(path)
        }
        delete(install)
    }

    private suspend fun restart(vararg args: String, env: Map<String, String> = emptyMap()): Result {
        val out = StringBuilder()
        val err = StringBuilder()
        val code = runCli(
            args = listOf("restart") + args,
            env = mapOf("SOLR_INSTALL_DIR" to install.toString(), "SOLR_PID_DIR" to pidDir.toString()) + env,
            out = { out.append(it) },
            err = { err.append(it) },
            platform = platform,
            stopSignal = signal,
        )
        return Result(code, out.toString(), err.toString())
    }

    @Test
    fun restartStopsTheRunningNodeAndStartsItWithTheStartOptions() = runBlocking {
        installSolr()
        runningSolr(100, 8983)
        val result = restart("--user-managed", "-m", "2g")

        assertEquals(0, result.code, result.all)
        assertEquals(listOf(7983 to "SolrRocks"), signalled)
        assertFalse(100L in processes.processes)
        val launched = processes.launched.single()
        assertContains(launched.command, "-Xmx2g")
        assertContains(launched.command, "-Dsolr.port.listen=8983")
        assertContains(result.out, "Solr process 100 on port 8983 stopped.")
        assertContains(result.out, "Started Solr server on port 8983")
        assertEquals(launched.let { processes.processes.keys.single() }, PidFiles(pidDir).readRecord(8983)?.pid)
    }

    @Test
    fun restartOfAnotherPortStopsOnlyThatNode() = runBlocking {
        installSolr()
        runningSolr(100, 8983)
        runningSolr(101, 8984)
        restart("-p", "8984")

        assertEquals(listOf(7984 to "SolrRocks"), signalled)
        assertTrue(100L in processes.processes)
        assertContains(processes.launched.single().command, "-Dsolr.port.listen=8984")
    }

    @Test
    fun restartWithoutARunningNodeJustStartsIt() = runBlocking {
        installSolr()
        val result = restart()

        assertEquals(0, result.code, result.all)
        assertEquals(emptyList(), signalled)
        assertContains(result.out, "No Solr process for port 8983 found")
        assertEquals(1, processes.launched.size)
    }

    @Test
    fun restartDoesNotStartWhenTheOldNodeCannotBeStopped() = runTest {
        installSolr()
        runningSolr(100, 8983)
        signalStopsSolr = false
        processes.terminateEndsProcess = { _, _ -> false }
        val result = restart(env = mapOf("SOLR_STOP_WAIT" to "1"))

        assertNotEquals(0, result.code)
        assertContains(result.all, "Failed to stop Solr process 100 on port 8983")
        assertEquals(emptyList(), processes.launched)
    }

    @Test
    fun restartRefusesToRunAsRootWithoutForce() = runBlocking {
        installSolr()
        runningSolr(100, 8983)
        platform.elevated = true
        val result = restart()

        assertNotEquals(0, result.code)
        assertEquals(emptyList(), signalled)
        assertTrue(100L in processes.processes)
    }
}
