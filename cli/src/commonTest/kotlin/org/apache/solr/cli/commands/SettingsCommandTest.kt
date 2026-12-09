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
import kotlin.test.assertTrue
import kotlinx.coroutines.runBlocking
import kotlinx.io.buffered
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import kotlinx.io.files.SystemTemporaryDirectory
import kotlinx.io.writeString
import org.apache.solr.cli.runCli
import org.apache.solr.cli.testing.FakePlatformServices

class SettingsCommandTest {

    private val config = Path(SystemTemporaryDirectory, "solr-cli-settings-${Random.nextLong().toULong()}.yaml")

    private class Result(val code: Int, val out: String, val err: String) {
        val all get() = out + err
    }

    @AfterTest
    fun cleanup() {
        if (SystemFileSystem.exists(config)) SystemFileSystem.delete(config)
    }

    private fun settings(vararg args: String, env: Map<String, String> = emptyMap()): Result = runBlocking {
        val out = StringBuilder()
        val err = StringBuilder()
        val code = runCli(listOf("settings") + args, env = env, out = { out.append(it) }, err = { err.append(it) }, platform = FakePlatformServices())
        Result(code, out.toString(), err.toString())
    }

    private fun withConfig(text: String): Map<String, String> {
        SystemFileSystem.sink(config).buffered().use { it.writeString(text) }
        return mapOf("SOLR_CONFIG" to config.toString())
    }

    private fun line(output: String, key: String) = output.lines().single { it.startsWith("$key ") }

    @Test
    fun showNamesTheOriginOfEveryValue() {
        val env = withConfig("solr.port: 8999\nsolr.heap: 2g\n") + mapOf("SOLR_HEAP" to "4g")
        val result = settings("show", env = env)
        assertEquals(0, result.code, result.all)
        assertContains(result.out, "Config file: $config")
        assertTrue(line(result.out, "solr.port").matches(Regex("""solr\.port\s+8999\s+\(config file\)""")), result.out)
        assertTrue(line(result.out, "solr.heap").matches(Regex("""solr\.heap\s+4g\s+\(env SOLR_HEAP\)""")), result.out)
        assertTrue(line(result.out, "solr.host").matches(Regex("""solr\.host\s+127\.0\.0\.1\s+\(default\)""")), result.out)
        assertFalse(result.out.lines().any { it.startsWith("solr.zk.host ") }, "a setting without value is left out")
    }

    @Test
    fun onlySetLeavesOutTheDefaults() {
        val result = settings("show", "--only-set", env = mapOf("SOLR_PORT" to "8984"))
        assertEquals(0, result.code, result.all)
        assertContains(result.out, "Config file: none")
        assertEquals(listOf("solr.port"), result.out.lines().filter { it.startsWith("solr.") }.map { it.substringBefore(' ') })
    }

    @Test
    fun secretsAreMasked() {
        val env = withConfig(
            "solr.ssl.key-store-password: hunter2\nsolr.opts:\n  - -Dbasicauth=solr:hunter3\n  - -Xss1m\nsolr.jetty.secret.token: hunter4\n",
        ) + mapOf("SOLR_CREDENTIALS" to "solr:hunter5")
        val result = settings("show", env = env)
        assertEquals(0, result.code, result.all)
        listOf("hunter2", "hunter3", "hunter4", "hunter5").forEach { assertFalse(it in result.all, "$it shown:\n${result.all}") }
        assertContains(line(result.out, "solr.opts"), "-Dbasicauth=******** -Xss1m")
        assertContains(line(result.out, "solr.credentials"), "********")
    }

    @Test
    fun showListsTheNodeProperties() {
        val result = settings("show", env = withConfig("solr.autoSoftCommit.maxTime: 3000\n"))
        assertEquals(0, result.code, result.all)
        val nodeSection = result.out.substringAfter("Passed to the nodes as system properties:")
        assertTrue(line(nodeSection.trimStart(), "solr.autoSoftCommit.maxTime").matches(Regex("""\S+\s+3000\s+\(config file\)""")), result.out)
    }
}
