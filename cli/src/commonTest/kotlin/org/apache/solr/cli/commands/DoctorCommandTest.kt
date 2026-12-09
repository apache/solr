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

import io.ktor.http.HttpStatusCode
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
import org.apache.solr.cli.domain.UserLimits
import org.apache.solr.cli.runCli
import org.apache.solr.cli.testing.FakePlatformServices

class DoctorCommandTest {

    private val home = Path(SystemTemporaryDirectory, "solr-cli-doctor-${Random.nextLong().toULong()}")
    private val logs = Path(home, "logs")
    private val platform = FakePlatformServices()
    private val env = mutableMapOf(
        "SOLR_HOME" to home.toString(),
        "SOLR_LOGS_DIR" to logs.toString(),
        "SOLR_PID_DIR" to home.toString(),
        "SOLR_PORT" to "8983",
    )

    init {
        SystemFileSystem.createDirectories(logs)
        SystemFileSystem.sink(Path(logs, "solr.log")).buffered().use { it.writeString("2026-12-01 10:00:00.000 INFO  (main) [] a.B started\n") }
        platform.answer = { call ->
            when {
                call.url.endsWith("/admin/info/system") -> """{"mode":"std","solr_home":"/x","lucene":{"solr-impl-version":"11.0.0"},"jvm":{"memory":{"used":"1 MB","total":"2 MB"},"jmx":{"upTimeMS":1}}}"""
                call.url.endsWith("/admin/info/threads") -> """{"system":{"threadCount":{"current":42}}}"""
                else -> null
            }
        }
    }

    @AfterTest
    fun cleanUp() {
        listOf(Path(logs, "solr.log"), logs, home).forEach { if (SystemFileSystem.exists(it)) SystemFileSystem.delete(it) }
    }

    private fun doctor(vararg args: String): Triple<Int, String, String> = runBlocking {
        val out = StringBuilder()
        val err = StringBuilder()
        val code = runCli(listOf("doctor") + args, env = env, out = { out.append(it) }, err = { err.append(it) }, platform = platform)
        Triple(code, out.toString(), err.toString())
    }

    @Test
    fun aHealthyMachineHasNoProblems() {
        val (code, out, err) = doctor()
        assertEquals(0, code, out + err)
        assertContains(out, "[ OK ] Java: Java 21 at /usr/bin/java.")
        assertContains(out, "[ OK ] Port: No node runs on port 8983 and the port is free.")
        assertContains(out, "[ OK ] Solr home: $home")
        assertContains(out, "No problems found.")
    }

    @Test
    fun problemsFailTheCommand() {
        platform.javaVersion = 17
        platform.portsInUse += 8983
        platform.userLimits = UserLimits(openFiles = 1024, maxProcesses = 65000, virtualMemory = -1, maxMemory = -1)
        env["SOLR_AUTH_TYPE"] = "basic"
        env["SOLR_ZK_HOST"] = "zk:2181"
        val (code, out, _) = doctor()
        assertEquals(1, code, out)
        assertContains(out, "[FAIL] Java: \"/usr/bin/java\" is Java 17; Solr needs Java 21 or newer.")
        assertContains(out, "[FAIL] Port: Port 8983 is in use by a program that is not Solr")
        assertContains(out, "[WARN] User limits: Your open file limit is currently 1024.")
        assertContains(out, "[WARN] Authentication: solr.auth.type is basic, but bin/solr has no credentials")
        assertContains(out, "[ OK ] ZooKeeper: zk:2181 answers")
        assertContains(out, "2 problem(s) and")
    }

    @Test
    fun aRunningNodeIsAskedAndTheBundleHasItsInformation() {
        platform.processes.solr(100, 8983)
        val bundle = Path(home, "bundle.zip").toString()
        env["SOLR_SSL_KEY_STORE_PASSWORD"] = "secret"
        val (code, out, err) = doctor("--bundle", bundle)
        assertEquals(0, code, out + err)
        assertContains(out, "[ OK ] Port: Solr runs on port 8983 as process 100.")
        assertContains(out, "[ OK ] Node: The node at http://127.0.0.1:8983/solr answers; it runs Solr 11.0.0.")
        val zip = platform.zips.getValue(bundle)
        assertEquals(setOf("report.txt", "settings.txt", "system-info.json", "threads.json", "logs/solr.log"), zip.keys)
        assertContains(zip.getValue("threads.json"), "threadCount")
        assertContains(zip.getValue("logs/solr.log"), "a.B started")
        assertContains(zip.getValue("settings.txt"), "solr.ssl.key-store-password=********  (env SOLR_SSL_KEY_STORE_PASSWORD)")
        assertTrue("secret" !in zip.getValue("settings.txt"))
        assertContains(out, "The logs are not masked")
    }

    @Test
    fun aNodeThatWantsCredentialsIsAWarning() {
        platform.processes.solr(100, 8983)
        platform.failWith = { HttpStatusCode.Unauthorized }
        val (code, out, _) = doctor()
        assertEquals(0, code, out)
        assertContains(out, "[WARN] Node: The node at http://127.0.0.1:8983/solr wants other credentials")
    }
}
