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
import kotlinx.coroutines.runBlocking
import kotlinx.io.buffered
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import kotlinx.io.files.SystemTemporaryDirectory
import kotlinx.io.writeString
import org.apache.solr.cli.runCli
import org.apache.solr.cli.testing.FakePlatformServices

class LogsCommandTest {

    private val dir = Path(SystemTemporaryDirectory, "solr-cli-logs-${Random.nextLong().toULong()}")
    private val nodeDir = Path(dir, "node")
    private val platform = FakePlatformServices()

    init {
        SystemFileSystem.createDirectories(nodeDir)
        SystemFileSystem.sink(Path(dir, "solr.log")).buffered().use {
            it.writeString("2026-12-01 10:00:00.000 INFO  (main) [] a.B one\n2026-12-01 10:00:01.000 ERROR (main) [] a.B two\n\tat a.B(B.java:1)\n")
        }
        SystemFileSystem.sink(Path(nodeDir, "solr.log")).buffered().use { it.writeString("2026-12-01 10:00:00.000 WARN  (main) [] a.B node\n") }
    }

    @AfterTest
    fun cleanUp() {
        listOf(Path(nodeDir, "solr.log"), nodeDir, Path(dir, "solr.log"), dir).forEach { if (SystemFileSystem.exists(it)) SystemFileSystem.delete(it) }
    }

    private fun logs(vararg args: String): Triple<Int, String, String> = runBlocking {
        val out = StringBuilder()
        val err = StringBuilder()
        val code = runCli(listOf("logs") + args, env = mapOf("SOLR_LOGS_DIR" to dir.toString()), out = { out.append(it) }, err = { err.append(it) }, platform = platform)
        Triple(code, out.toString(), err.toString())
    }

    @Test
    fun printsTheLastRecordsOfTheLogsDirectory() {
        val (code, out, err) = logs("-n", "1")
        assertEquals(0, code, err)
        assertEquals(listOf("2026-12-01 10:00:01.000 ERROR (main) [] a.B two", "\tat a.B(B.java:1)"), out.trimEnd().lines())
        assertEquals(3, logs().second.trimEnd().lines().size)
    }

    @Test
    fun theLevelFiltersRecords() {
        val (_, out, _) = logs("--level", "warn")
        assertEquals(listOf("2026-12-01 10:00:01.000 ERROR (main) [] a.B two", "\tat a.B(B.java:1)"), out.trimEnd().lines())
    }

    @Test
    fun aPortReadsTheLogDirectoryOfThatNode() {
        platform.processes.solr(100, 8983, extraArguments = listOf("-Dsolr.logs.dir=$nodeDir"))
        assertEquals("2026-12-01 10:00:00.000 WARN  (main) [] a.B node", logs("-p", "8983").second.trim())
        val (code, _, err) = logs("-p", "8990")
        assertEquals(1, code)
        assertContains(err, "Could not find a running Solr on port 8990.")
    }

    @Test
    fun aMissingLogFails() {
        SystemFileSystem.delete(Path(dir, "solr.log"))
        val (code, _, err) = logs()
        assertEquals(1, code)
        assertContains(err, "There is no log at")
    }
}
