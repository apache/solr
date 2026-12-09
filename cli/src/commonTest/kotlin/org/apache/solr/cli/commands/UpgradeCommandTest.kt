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
import kotlin.test.assertTrue
import kotlinx.coroutines.runBlocking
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

class UpgradeCommandTest {

    private val root = Path(SystemTemporaryDirectory, "solr-cli-upgrade-${Random.nextLong().toULong()}")
    private val old = Path(root, "solr-10.0.0")
    private val new = Path(root, "solr-10.1.0")
    private val pidDir = Path(root, "pids")
    private val platform = FakePlatformServices()
    private val processes = platform.processes
    private var replicaState = "active"

    private val signal = object : StopSignal() {
        override suspend fun send(port: Int, key: String, host: String): Boolean {
            processes.processes.values.filter { SolrArguments.portArgument(port + 1000) in it.arguments.orEmpty() }
                .forEach { processes.processes.remove(it.pid) }
            return true
        }
    }

    private fun file(path: Path, text: String = "") {
        SystemFileSystem.createDirectories(path.parent!!)
        SystemFileSystem.sink(path).buffered().use { it.writeString(text) }
    }

    private fun install(dir: Path, version: String) {
        file(Path(dir, "server", "start.jar"))
        file(Path(dir, "server", "solr-webapp", "webapp", "WEB-INF", "lib", "solr-core-$version.jar"))
    }

    private fun node(pid: Long, port: Int, home: String = "$root/home$port") {
        processes.solr(
            pid,
            port,
            extraArguments = listOf(
                "-DSTOP.PORT=${port - 1000}", "-DSTOP.KEY=k", "-Djetty.home=$old/server", "-Dsolr.install.dir=$old",
                "-Dsolr.install.symDir=$old", "-Dsolr.solr.home=$home", "-Dsolr.logs.dir=$root/logs",
                "-Dlog4j.configurationFile=$old/server/resources/log4j2.xml",
            ),
        )
        PidFiles(pidDir).write(port, pid, 1_000L)
    }

    private fun upgrade(vararg args: String): Pair<Int, String> = runBlocking {
        platform.answer = { call ->
            when {
                "CLUSTERSTATUS" in call.url -> {
                    val ports = processes.processes.values.mapNotNull { SolrArguments.listenPort(it.arguments) }
                    val live = ports.joinToString(",") { "\"localhost:${it}_solr\"" }
                    val replicas = ports.joinToString(",") { "\"r$it\":{\"node_name\":\"localhost:${it}_solr\",\"state\":\"$replicaState\"}" }
                    """{"cluster":{"live_nodes":[$live],"collections":{"c":{"shards":{"s1":{"replicas":{$replicas}}}}}}}"""
                }
                call.url.endsWith("/admin/info/system") -> """{"lucene":{"solr-spec-version":"10.1.0"}}"""
                else -> null
            }
        }
        val out = StringBuilder()
        val code = runCli(
            listOf("upgrade") + args,
            env = mapOf("SOLR_PID_DIR" to pidDir.toString(), "SOLR_INSTALL_DIR" to old.toString()),
            out = { out.append(it) },
            err = { out.append(it) },
            platform = platform,
            stopSignal = signal,
        )
        code to out.toString()
    }

    @AfterTest
    fun cleanup() {
        fun delete(path: Path) {
            if (!SystemFileSystem.exists(path)) return
            if (SystemFileSystem.metadataOrNull(path)?.isDirectory == true) SystemFileSystem.list(path).forEach(::delete)
            SystemFileSystem.delete(path)
        }
        delete(root)
    }

    @Test
    fun theNodesMoveToTheNewInstallationOneByOne() {
        install(old, "10.0.0")
        install(new, "10.1.0")
        node(100, 8983)
        node(101, 8984)
        val (code, out) = upgrade("--to", new.toString())

        assertEquals(0, code, out)
        assertEquals(2, processes.launched.size)
        val first = processes.launched.first()
        assertEquals("$new/server", first.workDir)
        assertContains(first.command, "-Dsolr.install.dir=$new")
        assertContains(first.command, "-Dlog4j.configurationFile=$new/server/resources/log4j2.xml")
        assertContains(first.command, "-Dsolr.solr.home=$root/home8983")
        assertContains(out, "port 8983 (pid 100) from $old (10.0.0)")
        assertContains(out, "All 2 node(s) run Solr 10.1.0 now.")
    }

    @Test
    fun aDryRunOnlyChecks() {
        install(old, "10.0.0")
        install(new, "10.1.0")
        node(100, 8983)
        val (code, out) = upgrade("--to", new.toString(), "--dry-run")
        assertEquals(0, code, out)
        assertContains(out, "The checks passed.")
        assertTrue(processes.launched.isEmpty())
    }

    @Test
    fun aSolrHomeInsideTheOldInstallationBlocksTheUpgrade() {
        install(old, "10.0.0")
        install(new, "10.1.0")
        node(100, 8983, home = "$old/server/solr")
        val (code, out) = upgrade("--to", new.toString(), "--force")
        assertEquals(1, code, out)
        assertContains(out, "the Solr home $old/server/solr lies inside the installation $old")
        assertTrue(processes.launched.isEmpty())
    }

    @Test
    fun anUnhealthyClusterOrANewMajorVersionNeedsForce() {
        install(old, "10.0.0")
        install(new, "11.0.0")
        node(100, 8983)
        replicaState = "recovering"
        val (code, out) = upgrade("--to", new.toString())
        assertEquals(1, code, out)
        assertContains(out, "changes the major version")
        assertContains(out, "the replica c/r8983 on localhost:8983_solr is recovering")
        assertContains(out, "pass --force")
        assertTrue(processes.launched.isEmpty())
    }

    @Test
    fun downgradesAreRefused() {
        install(old, "10.0.0")
        install(new, "9.9.0")
        node(100, 8983)
        val (code, out) = upgrade("--to", new.toString(), "--force")
        assertEquals(1, code, out)
        assertContains(out, "downgrades are not supported")
    }

    @Test
    fun theTargetMustBeAnInstallation() {
        val (code, out) = upgrade("--to", "$root/nothing")
        assertEquals(1, code, out)
        assertContains(out, "server/start.jar is missing")
    }
}
