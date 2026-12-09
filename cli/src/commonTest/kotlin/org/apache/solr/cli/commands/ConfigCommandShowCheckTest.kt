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
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.boolean
import kotlinx.serialization.json.int
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.apache.solr.cli.runCli
import org.apache.solr.cli.settings.SettingKeys
import org.apache.solr.cli.testing.FakePlatformServices

class ConfigCommandShowCheckTest {

    private val config = Path(SystemTemporaryDirectory, "solr-cli-config-${Random.nextLong().toULong()}.yaml")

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
        val code = runCli(listOf("config") + args, env = env, out = { out.append(it) }, err = { err.append(it) }, platform = FakePlatformServices())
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

    @Test
    fun checkPassesValidSettings() {
        val result = settings("check", env = withConfig("solr.port: 8999\nsolr.autoSoftCommit.maxTime: 3000\n"))
        assertEquals(0, result.code, result.all)
        assertContains(result.out, "The settings are valid.")
    }

    @Test
    fun checkFailsOnUnusableValues() {
        val env = withConfig("solr.port: 70000\nsolr.ssl.enabled: yes\nsolr.ssl.key-store: /no/such/keystore.p12\nlogging: true\n") +
            mapOf("SOLR_HEAP_DUMP_ENABLED" to "1")
        val result = settings("check", env = env)
        assertEquals(1, result.code, result.all)
        assertContains(result.err, "Error: solr.port (config file): 70000 is no port")
        assertContains(result.err, "Error: solr.ssl.enabled (config file): Invalid value 'yes'")
        assertContains(result.err, "Error: solr.heap-dump.enabled (env SOLR_HEAP_DUMP_ENABLED): Invalid value '1'")
        assertContains(result.err, "Error: solr.ssl.key-store (config file): /no/such/keystore.p12 does not exist.")
        assertContains(result.err, "Error: logging (config file): no setting")
        assertContains(result.err, "5 errors, 0 warnings.")
        assertFalse("Ignoring 'logging'" in result.all, "reported once, as an error")
    }

    @Test
    fun checkWarnsAboutAlmostSettings() {
        val result = settings("check", env = withConfig("solr.prot: 8999\n") + mapOf("SOLR_ZK_HOTS" to "zk:2181", "SOLR_INCLUDE" to "x"))
        assertEquals(0, result.code, result.all)
        assertContains(result.out, "Warning: solr.prot (config file): passed to the nodes as a system property; did you mean solr.port?")
        assertContains(result.out, "Warning: SOLR_ZK_HOTS (env): no setting; did you mean SOLR_ZK_HOST?")
        assertContains(result.out, "The settings are valid, with 2 warnings.")
    }

    @Test
    fun httpsNeedsAKeyStore() {
        val result = settings("check", env = mapOf("SOLR_SSL_ENABLED" to "true"))
        assertEquals(1, result.code, result.all)
        assertContains(result.err, "solr.ssl.enabled is true, but solr.ssl.key-store names no key store.")
    }

    @Test
    fun migrateWritesAConfigFileAndListsWhatHasNoSetting() {
        val include = Path(SystemTemporaryDirectory, "solr-cli-include-${Random.nextLong().toULong()}.in.sh")
        SystemFileSystem.sink(include).buffered().use { it.writeString("SOLR_HEAP=2g\nZK_HOST=zk:2181\nMY_OWN=1\n") }
        try {
            val printed = settings("migrate", include.toString())
            assertEquals(0, printed.code, printed.all)
            assertContains(printed.out, "solr.heap: \"2g\"\nsolr.zk.host: \"zk:2181\"\n")
            assertContains(printed.err, "Note: MY_OWN: no setting of bin/solr")

            val written = settings("migrate", include.toString(), "--output", config.toString())
            assertEquals(0, written.code, written.all)
            assertContains(written.out, "Wrote $config.")
            assertEquals(0, settings("check", env = mapOf("SOLR_CONFIG" to config.toString())).code)
            assertEquals(1, settings("migrate", include.toString(), "--output", config.toString()).code, "an existing file stays")
        } finally {
            SystemFileSystem.delete(include)
        }
    }

    @Test
    fun theProfileComesFromTheFlagTheEnvironmentOrTheFile() {
        val text = "solr.port: 8999\nprofiles:\n  prod:\n    solr.port: 9001\n  test:\n    solr.port: 9002\n"
        val env = withConfig(text)
        val solr = { args: List<String>, extra: Map<String, String> ->
            runBlocking {
                val out = StringBuilder()
                val code = runCli(args, env = env + extra, out = { out.append(it) }, err = { out.append(it) }, platform = FakePlatformServices())
                code to out.toString()
            }
        }
        assertTrue(line(solr(listOf("--profile", "prod", "config", "show"), emptyMap()).second, "solr.port").endsWith("(config file, profile prod)"))
        assertContains(line(solr(listOf("config", "show"), mapOf("SOLR_PROFILE" to "test")).second, "solr.port"), "9002")
        assertContains(line(solr(listOf("config", "show"), emptyMap()).second, "solr.port"), "8999")
        withConfig("solr.profile: test\n$text")
        assertContains(line(solr(listOf("config", "show"), emptyMap()).second, "solr.port"), "9002")
        val (code, output) = solr(listOf("--profile", "qa", "config", "show"), emptyMap())
        assertEquals(1, code, output)
        assertContains(output, "The config file has no profile 'qa'; its profiles are prod, test.")
    }

    @Test
    fun schemaDescribesEverySetting() {
        val result = settings("schema")
        assertEquals(0, result.code, result.all)
        val schema = Json.parseToJsonElement(result.out).jsonObject
        val properties = schema["properties"]!!.jsonObject
        assertEquals("integer", properties["solr.port"]!!.jsonObject["type"]!!.jsonPrimitive.content)
        assertEquals(8983, properties["solr.port"]!!.jsonObject["default"]!!.jsonPrimitive.int)
        assertEquals("boolean", properties["solr.ssl.enabled"]!!.jsonObject["type"]!!.jsonPrimitive.content)
        assertEquals("Environment variable SOLR_ZK_HOST.", properties["solr.zk.host"]!!.jsonObject["description"]!!.jsonPrimitive.content)
        assertTrue(SettingKeys.all.all { it.key in properties })
        assertEquals("#/\$defs/profile", properties["profiles"]!!.jsonObject["additionalProperties"]!!.jsonObject["\$ref"]!!.jsonPrimitive.content)
        assertEquals(false, schema["additionalProperties"]!!.jsonPrimitive.boolean)
        assertTrue("profiles" !in schema["\$defs"]!!.jsonObject["profile"]!!.jsonObject["properties"]!!.jsonObject)
    }
}
