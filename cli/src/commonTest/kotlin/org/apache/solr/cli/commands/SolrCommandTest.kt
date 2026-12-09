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

import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlin.random.Random
import kotlinx.coroutines.runBlocking
import kotlinx.io.buffered
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import kotlinx.io.files.SystemTemporaryDirectory
import kotlinx.io.writeString
import org.apache.solr.cli.runCli
import org.apache.solr.cli.testing.FakePlatformServices

class SolrCommandTest {

    private fun solr(vararg args: String, env: Map<String, String> = emptyMap()): Pair<Int, String> = runBlocking {
        val output = StringBuilder()
        val code = runCli(
            args = args.toList(),
            env = env,
            out = { output.append(it) },
            err = { output.append(it) },
            platform = FakePlatformServices(),
        )
        code to output.toString()
    }

    @Test
    fun unknownConfigKeysOutsideSolrAreReported() {
        val config = Path(SystemTemporaryDirectory, "solr-cli-config-${Random.nextLong().toULong()}.yaml")
        SystemFileSystem.sink(config).buffered().use { it.writeString("solr.port: 8999\nsolr.autoSoftCommit.maxTime: 3000\nlogging: true\n") }
        try {
            val (_, output) = solr("version", env = mapOf("SOLR_CONFIG" to config.toString()))
            assertContains(output, "Ignoring 'logging' of the config file")
            assertTrue("autoSoftCommit" !in output, output)
        } finally {
            SystemFileSystem.delete(config)
        }
    }

    @Test
    fun helpListsEveryCommandGroup() {
        val (code, output) = solr("--help")
        assertEquals(0, code, output)
        val commands = output.substringAfter("Commands:").substringBefore("\n\n").lines().filter { it.isNotBlank() }
        val names = commands.filter { it.startsWith("  ") && !it.startsWith("    ") }.map { it.trim().substringBefore(' ') }
        assertEquals(
            listOf(
                "version", "start", "restart", "upgrade", "stop", "healthcheck", "status", "logs", "doctor", "api", "create", "delete",
                "config", "zk", "backup", "snapshot", "assert", "export", "post", "postlogs", "stream", "package", "auth", "tls", "completion",
            ),
            names,
        )
        commands.filter { it.startsWith("  ") && !it.startsWith("    ") }.forEach { line ->
            assertTrue(line.trim().contains(' '), "no description for command: ${line.trim()}")
        }
    }

    @Test
    fun completionScriptsCoverTheCommandTree() {
        val (bashCode, bash) = solr("completion", "bash")
        assertEquals(0, bashCode, bash)
        assertContains(bash, "complete -F _solr solr")
        listOf("config", "show", "snapshot", "--zk-host", "--only-set").forEach { assertContains(bash, it) }
        listOf("zsh", "fish").forEach { shell ->
            val (code, script) = solr("completion", shell)
            assertEquals(0, code, script)
            assertContains(script, "snapshot")
        }
        val (code, output) = solr("completion", "tcsh")
        assertEquals(1, code, output)
    }
}
