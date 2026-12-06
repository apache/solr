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
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.file.Files
import java.util.concurrent.TimeUnit
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.TestInfo
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.api.extension.ExtensionContext
import org.junit.jupiter.api.extension.RegisterExtension
import org.junit.jupiter.api.extension.TestWatcher

/**
 * Base of the end-to-end tests. Every class gets its own [PortBlock], Solr home, logs and PID
 * directory below a temporary directory, so classes can run next to each other and the
 * distribution stays untouched. Nodes still running at the end of a test class are stopped, and a
 * port that stays in use fails the class.
 *
 * Command lines may use `${SOLR_PORT}`, `${SOLR_PORT2}`, `${SOLR_PORT3}`, `${ZK_PORT}`,
 * `${SOLR_HOME}`, `${SOLR_DIST}` and `${TEST_DIR}`.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
abstract class SolrCliTestBase {

    private lateinit var block: PortBlock
    private lateinit var classDir: File
    private lateinit var variables: Map<String, String>
    private lateinit var env: Map<String, String>

    /** Session for commands that belong to the whole class, for example starting a cluster. */
    lateinit var classCli: CliSession
        private set

    /** Session of the running test, with its own `${TEST_DIR}`. */
    lateinit var cli: CliSession
        private set

    /** Scratch directory of the running test. */
    lateinit var testDir: File
        private set

    /** Prints the end of every Solr log when a test fails, as the directory is deleted afterwards. */
    @JvmField
    @RegisterExtension
    val logsOnFailure = object : TestWatcher {
        override fun testFailed(context: ExtensionContext, cause: Throwable?) {
            File(classDir, "logs").listFiles().orEmpty().sortedBy { it.name }.forEach { log ->
                System.err.println("---- ${log.name} (last 60 lines) ----")
                System.err.println(log.readLines().takeLast(60).joinToString("\n"))
            }
        }
    }

    @BeforeAll
    fun startClass() {
        val dist = Distribution.dir
        block = PortBlocks.acquire()
        classDir = Files.createTempDirectory("solr-cli-e2e-").toFile()
        val home = File(classDir, "home")
        // zoo_data of a distribution that was run before must not leak into the tests
        File(dist, "server/solr").listFiles().orEmpty().filter { it.name != "zoo_data" }
            .forEach { it.copyRecursively(File(home, it.name)) }
        variables = mapOf(
            "SOLR_PORT" to block.solrPort.toString(),
            "SOLR_PORT2" to block.solrPort2.toString(),
            "SOLR_PORT3" to block.solrPort3.toString(),
            "ZK_PORT" to block.zkPort.toString(),
            "SOLR_HOME" to home.path,
            "SOLR_DIST" to dist.path,
            "TEST_DIR" to classDir.path,
        )
        env = System.getenv() + mapOf(
            "SOLR_INSTALL_DIR" to dist.path,
            "SOLR_HOME" to home.path,
            "SOLR_LOGS_DIR" to File(classDir, "logs").path,
            "SOLR_PID_DIR" to File(classDir, "pids").path,
            "SOLR_PORT" to block.solrPort.toString(),
        )
        classCli = CliSession(env, variables)
    }

    @BeforeEach
    fun startTest(info: TestInfo) {
        testDir = File(classDir, "test-${info.displayName.filter { it.isLetterOrDigit() }.take(40)}").also { it.mkdirs() }
        cli = CliSession(env, variables + ("TEST_DIR" to testDir.path))
    }

    @AfterEach
    fun stopNodesOfTest() = stopNodes()

    @AfterAll
    fun endClass() {
        try {
            stopNodes()
            val busy = listOf(block.solrPort, block.solrPort2, block.solrPort3, block.zkPort).filterNot(PortBlocks::isFree)
            check(busy.isEmpty()) { "Ports still in use after the test class: $busy" }
        } finally {
            PortBlocks.release(block)
            classDir.deleteRecursively()
        }
    }

    private fun stopNodes() {
        listOf(block.solrPort, block.solrPort2, block.solrPort3).forEach { port ->
            if (!PortBlocks.isFree(port)) classCli.tryRun("stop --port $port")
        }
    }

    /** Writes [text] to [path], relative to the scratch directory of the test unless absolute. */
    fun write(path: String, text: String) {
        val file = File(path).let { if (it.isAbsolute) it else File(testDir, path) }
        file.parentFile?.mkdirs()
        file.writeText(text)
    }

    /**
     * Runs the generated launcher script in a separate process, as a user would. Arguments may
     * contain `${VARIABLES}`.
     */
    fun launcher(vararg args: String): CliResult = launcherAt(Distribution.launcherDir, emptySet(), *args)

    /** Like [launcher] for the launcher installed in [dir], without the environment variables [without]. */
    fun launcherAt(dir: File, without: Set<String>, vararg args: String): CliResult {
        val windows = System.getProperty("os.name").startsWith("Windows")
        val script = File(dir, "bin/" + if (windows) "solr.bat" else "solr")
        val process = ProcessBuilder(listOf(script.path) + args.map(cli::expand))
            .directory(testDir)
            .redirectErrorStream(true)
            .also { builder -> builder.environment().putAll(env.filterKeys { it !in without }).also { builder.environment().keys.removeAll(without) } }
            .start()
        process.outputStream.close()
        val output = process.inputStream.bufferedReader().readText()
        check(process.waitFor(2, TimeUnit.MINUTES)) { "Launcher did not finish: ${args.joinToString(" ")}" }
        return CliResult(process.exitValue(), CliSession.stripAnsi(output), cli::expand)
    }

    /** Asks the node on `${SOLR_PORT}` whether the collection exists. */
    fun collectionExists(name: String): Boolean {
        val request = HttpRequest.newBuilder(URI("http://127.0.0.1:${block.solrPort}/solr/admin/collections?action=LIST&wt=json")).GET().build()
        val response = HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString())
        return Regex("\"" + Regex.escape(name) + "\"").containsMatchIn(response.body())
    }
}
