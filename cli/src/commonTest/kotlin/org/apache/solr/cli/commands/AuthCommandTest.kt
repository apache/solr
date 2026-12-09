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
import kotlin.io.encoding.Base64
import kotlin.random.Random
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlinx.coroutines.runBlocking
import kotlinx.io.buffered
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import kotlinx.io.files.SystemTemporaryDirectory
import kotlinx.io.readString
import kotlinx.io.writeString
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.boolean
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.apache.solr.cli.auth.saltedSha256
import org.apache.solr.cli.runCli
import org.apache.solr.cli.testing.FakePlatformServices

class AuthCommandTest {

    private val platform = FakePlatformServices()
    private val zk get() = platform.zk
    private val dir = Path(SystemTemporaryDirectory, "solr-cli-auth-${Random.nextLong().toULong()}")
    private val password = "S3cr3t-Pa55"

    private class Result(val code: Int, val out: String, val err: String) {
        val all get() = out + err
    }

    @AfterTest
    fun cleanup() {
        if (SystemFileSystem.exists(dir)) {
            SystemFileSystem.list(dir).forEach { SystemFileSystem.delete(it) }
            SystemFileSystem.delete(dir)
        }
    }

    private fun auth(vararg args: String, env: Map<String, String> = emptyMap()): Result = runBlocking {
        val out = StringBuilder()
        val err = StringBuilder()
        val code = runCli(listOf("auth") + args, env = env, out = { out.append(it) }, err = { err.append(it) }, platform = platform)
        Result(code, out.toString(), err.toString())
    }

    private fun configFile(text: String): Path {
        SystemFileSystem.createDirectories(dir)
        return Path(dir, "solr.yaml").also { file -> SystemFileSystem.sink(file).buffered().use { it.writeString(text) } }
    }

    private fun read(path: Path) = SystemFileSystem.source(path).buffered().use { it.readString() }

    private fun security() = Json.parseToJsonElement(zk.nodes["/security.json"]!!).jsonObject

    private fun storedCredential(user: String) =
        security()["authentication"]!!.jsonObject["credentials"]!!.jsonObject[user]!!.jsonPrimitive.content.split(' ')

    @Test
    fun enableWritesSecurityJsonToZooKeeper() {
        val result = auth("enable", "--credentials", "name:$password", "-z", "zk1:2181")
        assertEquals(0, result.code, result.all)
        val (hash, salt) = storedCredential("name")
        assertEquals(saltedSha256(password, salt), hash)
        assertEquals(true, security()["authentication"]!!.jsonObject["blockUnknown"]!!.jsonPrimitive.boolean)
        assertContains(result.out, "Successfully enabled basic auth with username [name] assigned to all roles (superadmin, admin, index, search).")
        assertContains(result.out, "  - admin  (roles: admin, index, search)")
        assertEquals(listOf("zk1:2181"), platform.zkConnections)
    }

    @Test
    fun enableCanLetUnknownUsersIn() {
        assertEquals(0, auth("enable", "-u", "name:$password", "-z", "zk1:2181", "--block-unknown", "false").code)
        assertEquals(false, security()["authentication"]!!.jsonObject["blockUnknown"]!!.jsonPrimitive.boolean)
    }

    @Test
    fun blockUnknownMustBeTrueOrFalse() {
        val result = auth("enable", "-u", "any:other", "-z", "zk1:2181", "--block-unknown", "ture")
        assertEquals(1, result.code, result.all)
        assertContains(result.err, "ture")
        assertNull(zk.nodes["/security.json"])
    }

    @Test
    fun enableRefusesWhenSecurityIsOnWithoutShowingIt() {
        zk.nodes["/security.json"] = """{"authentication":{"credentials":{"solr":"HASHVALUE SALTVALUE"}}}"""
        val result = auth("enable", "-u", "name:$password", "-z", "zk1:2181")
        assertEquals(1, result.code, result.all)
        assertContains(result.err, "Security is already enabled. You can disable it with 'solr auth disable'.")
        assertFalse("HASHVALUE" in result.all)
        assertFalse(zk.operations.any { it.startsWith("write") })
    }

    @Test
    fun anEmptySecurityJsonIsNoSecurity() {
        zk.nodes["/security.json"] = "{}"
        assertEquals(0, auth("enable", "-u", "name:$password", "-z", "zk1:2181").code)
        storedCredential("name")
    }

    @Test
    fun enableNeedsCredentialsInTheRightFormat() {
        assertContains(auth("enable", "-z", "zk1:2181").err, "Option --credentials or --prompt is required with enable.")
        assertContains(auth("enable", "-u", "nocolon", "-z", "zk1:2181").err, "user:password")
        assertContains(auth("enable", "-u", "same:same", "-z", "zk1:2181").err, "username and password must not be identical")
        assertNull(zk.nodes["/security.json"])
    }

    @Test
    fun anEmptyUsernameOrPasswordIsRefused() {
        assertContains(auth("enable", "-u", ":$password", "-z", "zk1:2181").err, "must not be empty")
        assertContains(auth("enable", "-u", "name:", "-z", "zk1:2181").err, "must not be empty")
        assertNull(zk.nodes["/security.json"])
    }

    @Test
    fun nestedAuthSettingsAreRefusedBeforeAnythingChanges() {
        val text = "solr:\n  credentials: \"name:old\"\n"
        val config = configFile(text)
        zk.nodes["/security.json"] = """{"authentication":{}}"""
        val env = mapOf("SOLR_CONFIG" to config.toString())
        val disable = auth("disable", "-z", "zk1:2181", env = env)
        assertEquals(1, disable.code, disable.all)
        assertContains(disable.err, "solr.credentials")
        zk.nodes.remove("/security.json")
        val enable = auth("enable", "-u", "name:$password", "-z", "zk1:2181", env = env)
        assertEquals(1, enable.code, enable.all)
        assertContains(enable.err, "solr.credentials")
        assertFalse(zk.operations.any { it.startsWith("write") })
        assertEquals(text, read(config))
    }

    @Test
    fun identicalUsernameAndPasswordWhenSolrAllowsThem() {
        val result = auth("enable", "-u", "same:same", "-z", "zk1:2181", env = mapOf("SOLR_AUTH_BASIC_USER_AS_PASSWORD_ENABLED" to "true"))
        assertEquals(0, result.code, result.all)
        storedCredential("same")
    }

    @Test
    fun promptAsksForUsernameAndHiddenPassword() {
        platform.lines += listOf("", "alice")
        platform.passwords += listOf("", "Wonderland1")
        val result = auth("enable", "--prompt", "-z", "zk1:2181")
        assertEquals(0, result.code, result.all)
        assertContains(result.out, "Enter username: ")
        val (hash, salt) = storedCredential("alice")
        assertEquals(saltedSha256("Wonderland1", salt), hash)
    }

    @Test
    fun enableUpdatesTheConfigFileAndWritesTheCredentialsFile() {
        val config = configFile("solr.port: 8983\nsolr.auth.type: kerberos\n")
        val result = auth("enable", "-u", "name:$password", "-z", "zk1:2181", env = mapOf("SOLR_CONFIG" to config.toString()))
        assertEquals(0, result.code, result.all)
        val credentialsFile = Path(dir, "basicAuth.conf")
        assertEquals("httpBasicAuthUser=name\nhttpBasicAuthPassword=$password", read(credentialsFile))
        val text = read(config)
        assertContains(text, "# solr.auth.type: kerberos\n")
        assertContains(text, "solr.auth.type: \"basic\"\n")
        assertContains(text, "solr.auth.client-config: \"${credentialsFile.toString().replace("\\", "\\\\")}\"\n")
        assertFalse("solr.auth.options:" in text.lines().filterNot { it.startsWith("#") }.joinToString("\n"), text)
        assertFalse("solr.credentials" in text, text)
        assertFalse(password in text, "the password belongs in basicAuth.conf only")
        assertContains(result.out, "Updated config file $config")
    }

    @Test
    fun configOnlyLeavesZooKeeperAlone() {
        val config = configFile("")
        val result = auth("enable", "-u", "name:$password", "--config-only", env = mapOf("SOLR_CONFIG" to config.toString()))
        assertEquals(0, result.code, result.all)
        assertTrue(platform.zkConnections.isEmpty())
        assertContains(read(config), "solr.auth.type: \"basic\"")
    }

    @Test
    fun theAuthConfDirHoldsTheCredentialsFile() {
        val config = configFile("")
        val confDir = Path(dir, "conf")
        SystemFileSystem.createDirectories(confDir)
        val result = auth("enable", "-u", "name:$password", "-z", "zk1:2181", "--auth-conf-dir", confDir.toString(), env = mapOf("SOLR_CONFIG" to config.toString()))
        assertEquals(0, result.code, result.all)
        assertTrue(SystemFileSystem.exists(Path(confDir, "basicAuth.conf")))
        SystemFileSystem.delete(Path(confDir, "basicAuth.conf"))
        SystemFileSystem.delete(confDir)
    }

    @Test
    fun withoutAConfigFileEnableExplainsWhatToSet() {
        val result = auth("enable", "-u", "name:$password", "-z", "zk1:2181")
        assertEquals(0, result.code, result.all)
        assertContains(result.out, "solr.auth.type: basic")
        assertContains(result.out, "solr.auth.client-config: \"<file with httpBasicAuthUser=name and httpBasicAuthPassword=<password>>\"")
        assertFalse("solr.credentials" in result.out, result.out)
    }

    @Test
    fun passwordNotPrintedOrLogged() {
        val runs = listOf(
            auth("enable", "-u", "name:$password", "-z", "zk1:2181", "--verbose"),
            auth("disable", "-z", "zk1:2181", "--verbose"),
            auth("enable", "-u", "name:$password", "-z", "zk1:2181", "--verbose", env = mapOf("SOLR_CONFIG" to configFile("").toString())),
            auth("enable", "-u", "name:$password", "-z", "zk1:2181", "--verbose"),
        )
        runs.forEach { assertFalse(password in it.all, it.all) }
    }

    @Test
    fun disableClearsSecurityJsonAndTheConfigFile() {
        zk.nodes["/security.json"] = """{"authentication":{}}"""
        val config = configFile("solr.port: 8983\nsolr.auth.type: \"basic\"\nsolr.credentials: \"name:pw\"\n")
        val result = auth("disable", "-z", "zk1:2181", env = mapOf("SOLR_CONFIG" to config.toString()))
        assertEquals(0, result.code, result.all)
        assertEquals("{}", zk.nodes["/security.json"])
        assertEquals("solr.port: 8983\n# solr.auth.type: \"basic\"\n# solr.credentials: \"name:pw\"\n", read(config))
    }

    @Test
    fun disableWithoutAConfigFileExplainsWhatToRemove() {
        val result = auth("disable", "-z", "zk1:2181")
        assertEquals(0, result.code, result.all)
        assertEquals("{}", zk.nodes["/security.json"])
        assertContains(result.out, "Security has been disabled.")
        assertContains(result.out, "solr.auth.type")
    }

    private fun solrNeedsCredentials() {
        platform.failWith = { if (it.authorization == null) HttpStatusCode.Unauthorized else null }
        platform.answer = { if (it.url.endsWith("/admin/info/system")) """{"zkHost":"zk1:2181"}""" else null }
    }

    @Test
    fun disablePromptsForTheCredentialsThatFindZooKeeper() {
        solrNeedsCredentials()
        zk.nodes["/security.json"] = """{"authentication":{}}"""
        platform.lines += "admin"
        platform.passwords += password
        val result = auth("disable", "--prompt", "-s", "http://h:8983/solr")
        assertEquals(0, result.code, result.all)
        assertEquals("{}", zk.nodes["/security.json"])
        assertEquals("Basic " + Base64.encode("admin:$password".encodeToByteArray()), platform.calls.single().authorization)
        assertFalse(password in result.all)
    }

    @Test
    fun disableWithoutCredentialsSaysHowToGiveThem() {
        solrNeedsCredentials()
        val result = auth("disable", "-s", "http://h:8983/solr")
        assertEquals(1, result.code, result.all)
        assertContains(result.err, "give the credentials of an admin with --prompt or --credentials, or ZooKeeper with --zk-host.")
    }

    @Test
    fun atATerminalDisableAsksFirst() {
        zk.nodes["/security.json"] = """{"authentication":{}}"""
        platform.interactive = true
        platform.lines += "n"
        val result = auth("disable", "-z", "zk1:2181")
        assertEquals(1, result.code, result.all)
        assertContains(result.out, "Disable authentication? Anyone who reaches Solr can then use it. [y/N] ")
        assertEquals("""{"authentication":{}}""", zk.nodes["/security.json"])
        assertEquals(0, auth("disable", "-z", "zk1:2181", "--yes").code)
        assertEquals("{}", zk.nodes["/security.json"])
    }
}
