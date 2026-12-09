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
import io.ktor.client.engine.mock.MockEngine
import io.ktor.client.engine.mock.respond
import io.ktor.client.engine.mock.respondError
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlinx.coroutines.test.runTest
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import kotlinx.io.files.SystemTemporaryDirectory
import org.apache.solr.cli.domain.UserLimits
import org.apache.solr.cli.instance.PidFiles
import org.apache.solr.cli.instance.SolrArguments
import org.apache.solr.cli.instance.StopSignal
import org.apache.solr.cli.platform.ExecutableFinder
import org.apache.solr.cli.platform.PlatformServices
import org.apache.solr.cli.platform.Privileges
import org.apache.solr.cli.platform.ProcessInfo
import org.apache.solr.cli.platform.UserLimitsReader
import org.apache.solr.cli.runCli
import org.apache.solr.cli.testing.FakeProcessManager

class StartStopTest {

    private val dir = Path(SystemTemporaryDirectory, "solr-cli-startstop-${Random.nextLong().toULong()}")
    private val pidFiles = PidFiles(dir)
    private val processes = FakeProcessManager()
    private var elevated = false
    private var signalDelivered = true
    private val signalled = mutableListOf<Triple<Int, String, String>>()

    /** Ports something listens on, such as a Solr whose process cannot be found. */
    private val portsInUse = mutableSetOf<Int>()

    /** How the HTTP port answers a request for the system info; `null`: 503, as a node still starting. */
    private var systemInfo: Pair<HttpStatusCode, String>? = null
    private val requested = mutableListOf<String>()
    private val authorizations = mutableListOf<String?>()

    /** Ports in use that close after this many more checks, such as the embedded ZooKeeper of a node shutting down. */
    private val closingLater = mutableMapOf<Int, Int>()

    private val signal = object : StopSignal() {
        override suspend fun send(port: Int, key: String, host: String): Boolean {
            signalled += Triple(port, key, host)
            // a Solr that gets the signal ends by itself
            if (signalDelivered) {
                processes.processes.values
                    .filter { SolrArguments.portArgument(port + 1000) in it.arguments.orEmpty() }
                    .forEach { processes.processes.remove(it.pid) }
                portsInUse -= port + 1000
            }
            return signalDelivered
        }
    }

    private val platform = object : PlatformServices {
        override val processes = this@StartStopTest.processes
        override val limits = object : UserLimitsReader {
            override fun read(): UserLimits? = null
        }
        override val privileges = object : Privileges {
            override fun isElevated() = elevated
        }
        override val executables = object : ExecutableFinder {
            override fun find(name: String): String? = null
        }
        override fun httpEngine() = MockEngine { request ->
            requested += request.url.toString()
            authorizations += request.headers[HttpHeaders.Authorization]
            val answer = systemInfo.takeIf { request.url.encodedPath.endsWith("/admin/info/system") }
            if (answer == null) respondError(HttpStatusCode.ServiceUnavailable) else respond(answer.second, answer.first)
        }
        override val tempDir = "/tmp"
        override fun absolutePath(path: String) = path
        override fun guessMimeType(file: String) = "application/octet-stream"
        override suspend fun javaMajorVersion(javaExecutable: String): Int? = 21
        override suspend fun isPortInUse(port: Int): Boolean {
            val left = closingLater[port]
            if (left != null) {
                if (left == 0) portsInUse -= port else closingLater[port] = left - 1
            }
            return port in portsInUse
        }
    }

    @AfterTest
    fun cleanup() {
        if (SystemFileSystem.exists(dir)) {
            SystemFileSystem.list(dir).forEach { SystemFileSystem.delete(it) }
            SystemFileSystem.delete(dir)
        }
    }

    private class Result(val code: Int, val out: String, val err: String)

    private suspend fun run(vararg args: String, env: Map<String, String> = emptyMap()): Result {
        val out = StringBuilder()
        val err = StringBuilder()
        val code = runCli(
            args = args.toList(),
            env = mapOf("SOLR_PID_DIR" to dir.toString()) + env,
            out = { out.append(it) },
            err = { err.append(it) },
            platform = platform,
            stopSignal = signal,
        )
        return Result(code, out.toString(), err.toString())
    }

    @Test
    fun stopAsksSolrToStopThroughTheStopPortAndRemovesThePidFile() = runTest {
        processes.solr(10, 8983)
        pidFiles.write(8983, 10, startTimeMillis = 1_000)

        val result = run("stop", "--port", "8983")

        assertEquals(0, result.code, result.err)
        assertContains(result.out, "stopped")
        assertEquals(listOf(Triple(7983, "SolrRocks", "127.0.0.1")), signalled)
        assertEquals(emptyList(), processes.terminated)
        assertNull(pidFiles.read(8983))
    }

    @Test
    fun stopUsesTheConfiguredStopPortAndKey() = runTest {
        processes.solr(10, 8983)
        run("stop", "--port", "8983", "--stop-port", "9999", "--key", "secret")
        assertEquals(listOf(Triple(9999, "secret", "127.0.0.1")), signalled)
    }

    @Test
    fun stopTerminatesWhenTheStopPortIsNotReachable() = runTest {
        processes.solr(10, 8983)
        signalDelivered = false

        val result = run("stop", "--port", "8983")

        assertEquals(0, result.code, result.err)
        assertEquals(listOf(10L to false), processes.terminated)
    }

    @Test
    fun stopFailsWithAnErrorWhenTheProcessSurvivesEverything() = runTest {
        processes.solr(10, 8983)
        signalDelivered = false
        processes.terminateEndsProcess = { _, _ -> false }

        val result = run("stop", "--port", "8983", "--wait", "1")

        assertEquals(1, result.code)
        assertContains(result.err, "10")
        assertEquals(listOf(10L to false, 10L to true), processes.terminated)
    }

    @Test
    fun stalePidFileOfUnrelatedProcessIsNotKilled() = runTest {
        processes.processes[99] = ProcessInfo(99, "/usr/bin/java", listOf("-jar", "other.jar"), 1_000)
        pidFiles.write(8983, 99, startTimeMillis = 1_000)

        val result = run("stop", "--port", "8983")

        assertEquals(1, result.code, result.err)
        assertEquals(emptyList(), processes.terminated)
        assertEquals(emptyList(), signalled)
        assertContains(result.out, "stale")
        assertContains(result.out, "No Solr process for port 8983 found")
        assertNull(pidFiles.read(8983), "a stale PID file is removed")
        assertTrue(processes.isRunning(99))
    }

    @Test
    fun stopWithoutAnySolrSaysSoAndFails() = runTest {
        val result = run("stop", "--port", "8983")
        assertEquals(1, result.code)
        assertContains(result.out, "No Solr process for port 8983 found")
    }

    @Test
    fun stopAllWithoutAnySolrSucceeds() = runTest {
        val result = run("stop", "--all")
        assertEquals(0, result.code)
        assertContains(result.out, "No Solr processes found.")
    }

    /** A Solr whose process cannot be seen, as on Windows without a PID file: the stop port still works. */
    @Test
    fun aSolrOnThePortIsStoppedThroughTheStopPortWithoutItsProcess() = runTest {
        portsInUse += 8983
        systemInfo = HttpStatusCode.OK to SOLR_SYSTEM_INFO
        val result = run("stop", "--port", "8983")
        assertEquals(0, result.code, result.err)
        assertEquals(listOf(Triple(7983, "SolrRocks", "127.0.0.1")), signalled)
        assertContains(result.out, "Solr on port 8983 stopped.")
    }

    /** The JVM of a node is not gone when its HTTP port closes: its embedded ZooKeeper may still listen. */
    @Test
    fun stoppingThroughTheStopPortWaitsForTheEmbeddedZooKeeperToo() = runTest {
        portsInUse += listOf(8983, 9983)
        closingLater[9983] = 3
        systemInfo = HttpStatusCode.OK to SOLR_SYSTEM_INFO
        val result = run("stop", "--port", "8983")
        assertEquals(0, result.code, result.err)
        assertFalse(9983 in portsInUse, "the stop ended while the embedded ZooKeeper still listened")
    }

    /** The stop key is a secret: it only goes to the stop port of a port that answers as Solr. */
    @Test
    fun aPortInUseByAnotherServiceGetsNoStopKey() = runTest {
        portsInUse += 8983
        systemInfo = HttpStatusCode.NotFound to "<html>Not Found</html>"
        val result = run("stop", "--port", "8983")
        assertEquals(1, result.code)
        assertEquals(emptyList(), signalled)
        assertEquals(listOf("http://127.0.0.1:8983/solr/admin/info/system"), requested)
        assertContains(result.err, "8983")
    }

    /** Before the port is known to be Solr, it gets no credentials either. */
    @Test
    fun theProbeOfThePortCarriesNoCredentials() = runTest {
        portsInUse += 8983
        systemInfo = HttpStatusCode.NotFound to ""
        run("stop", "--port", "8983", env = mapOf("SOLR_CREDENTIALS" to "admin:S3cret"))
        assertEquals(listOf<String?>(null), authorizations)
    }

    @Test
    fun aSolrThatWantsCredentialsIsStoppedThroughTheStopPort() = runTest {
        portsInUse += 8983
        systemInfo = HttpStatusCode.Unauthorized to ""
        val result = run("stop", "--port", "8983")
        assertEquals(0, result.code, result.err)
        assertEquals(listOf(Triple(7983, "SolrRocks", "127.0.0.1")), signalled)
    }

    @Test
    fun aPortThatStaysInUseFailsTheStop() = runTest {
        portsInUse += 8983
        systemInfo = HttpStatusCode.OK to SOLR_SYSTEM_INFO
        signalDelivered = false
        val result = run("stop", "--port", "8983", "--wait", "1")
        assertEquals(1, result.code)
        assertContains(result.err, "8983")
    }

    @Test
    fun stopAllStopsEveryRunningSolr() = runTest {
        processes.solr(10, 8983)
        processes.solr(11, 7574)
        pidFiles.write(8983, 10, startTimeMillis = 1_000)

        val result = run("stop", "--all")

        assertEquals(0, result.code, result.err)
        assertEquals(setOf(7983, 6574), signalled.map { it.first }.toSet())
        assertNull(pidFiles.read(8983))
    }

    @Test
    fun stopRefusesToRunAsRootWithoutForce() = runTest {
        processes.solr(10, 8983)
        elevated = true

        val result = run("stop", "--port", "8983")

        assertEquals(1, result.code)
        assertContains(result.err, "root")
        assertEquals(emptyList(), signalled)
    }

    @Test
    fun statusWithoutAnyInstanceReportsNoNodes() = runTest {
        val result = run("status")
        assertEquals(0, result.code, result.err)
        assertContains(result.out, "No Solr nodes are running.")
    }

    @Test
    fun statusDoesNotReportAStalePidFileAsSolr() = runTest {
        processes.processes[99] = ProcessInfo(99, "/usr/bin/java", listOf("-jar", "other.jar"), 1_000)
        pidFiles.write(8983, 99, startTimeMillis = 1_000)

        val result = run("status")

        assertContains(result.out, "No Solr nodes are running.")
        assertFalse("99" in result.out.replace("8983", ""), result.out)
    }

    private companion object {
        const val SOLR_SYSTEM_INFO = """{"lucene":{"solr-spec-version":"10.0.0"},"solr_home":"/var/solr/data"}"""
    }
}
