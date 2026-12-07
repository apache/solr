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
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.int
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.put
import org.apache.solr.cli.runCli
import org.apache.solr.cli.testing.FakePlatformServices

class CreateCommandTest {

    private val install = Path(SystemTemporaryDirectory, "solr-cli-create-${Random.nextLong().toULong()}")
    private val coreRoot = Path(install, "server", "solr")
    private val platform = FakePlatformServices()

    private var mode = "solrcloud"
    private val collections = mutableListOf<String>()
    private val configsets = mutableListOf("_default")
    private val cores = mutableListOf<String>()

    private class Result(val code: Int, val out: String, val err: String) {
        val all get() = out + err
    }

    private fun file(path: Path, text: String = "") {
        SystemFileSystem.createDirectories(path.parent!!)
        SystemFileSystem.sink(path).buffered().use { it.writeString(text) }
    }

    init {
        file(Path(install, "server", "solr", "configsets", "_default", "conf", "solrconfig.xml"), "<config/>")
        file(Path(install, "server", "solr", "configsets", "sample_techproducts_configs", "conf", "solrconfig.xml"), "<config/>")
        platform.answer = { call ->
            val path = call.url.substringAfter("://").substringAfter('/').substringBefore('?')
            when {
                path == "solr/admin/info/system" -> buildJsonObject {
                    put("mode", mode)
                    put("core_root", coreRoot.toString())
                }.toString()
                path == "api/collections" && call.method == "POST" -> "{}"
                path == "api/collections" -> collections.joinToString(",", """{"collections":[""", "]}") { "\"$it\"" }
                path == "api/configsets" -> configsets.joinToString(",", """{"configSets":[""", "]}") { "\"$it\"" }
                path.startsWith("api/cores/") -> {
                    val name = path.substringAfterLast('/')
                    if (name in cores) """{"status":{"$name":{"name":"$name"}}}""" else """{"status":{"$name":{}}}"""
                }
                else -> null
            }
        }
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

    private fun create(vararg args: String): Result = runBlocking {
        val out = StringBuilder()
        val err = StringBuilder()
        val code = runCli(
            args = listOf("create") + args,
            env = mapOf("SOLR_INSTALL_DIR" to install.toString(), "SOLR_PORT" to "8999"),
            out = { out.append(it) },
            err = { err.append(it) },
            platform = platform,
        )
        Result(code, out.toString(), err.toString())
    }

    private fun calls(method: String, path: String) = platform.calls.filter { it.method == method && it.url.endsWith(path) }

    @Test
    fun aCollectionIsCreatedWithItsOwnConfigset() {
        val result = create("-c", "films", "-s", "http://h:8983")
        assertEquals(0, result.code, result.all)
        assertEquals(1, calls("PUT", "/api/configsets/films").size)
        val body = Json.parseToJsonElement(calls("POST", "/api/collections").single().body).jsonObject
        assertEquals("films", body["name"]!!.jsonPrimitive.content)
        assertEquals("films", body["config"]!!.jsonPrimitive.content)
        assertEquals(1, body["numShards"]!!.jsonPrimitive.int)
        assertEquals(1, body["replicationFactor"]!!.jsonPrimitive.int)
        assertContains(result.out, "Created collection 'films' with 1 shard(s), 1 replica(s) with config-set 'films'")
    }

    @Test
    fun withoutConnectionTheLocalSolrIsAssumed() {
        val result = create("-c", "films")
        assertEquals(0, result.code, result.all)
        assertContains(result.err, "assuming solr url is http://127.0.0.1:8999.")
        assertTrue(platform.calls.all { it.url.startsWith("http://127.0.0.1:8999/") })
    }

    @Test
    fun aGivenSolrUrlIsNotAnnouncedAsAssumed() {
        val result = create("-c", "films", "-s", "http://h:8983/solr")
        assertEquals(0, result.code, result.all)
        assertFalse("assuming solr url" in result.all)
    }

    @Test
    fun shardsAndReplicationFactorReachTheCollection() {
        val result = create("-c", "films", "--shards", "2", "--replication-factor", "3", "-s", "http://h:8983")
        assertEquals(0, result.code, result.all)
        val body = Json.parseToJsonElement(calls("POST", "/api/collections").single().body).jsonObject
        assertEquals(2, body["numShards"]!!.jsonPrimitive.int)
        assertEquals(3, body["replicationFactor"]!!.jsonPrimitive.int)
        assertContains(result.out, "2 shard(s), 3 replica(s)")
    }

    @Test
    fun anExistingConfigsetNamedWithConfNameIsReused() {
        configsets += "shared"
        val result = create("-c", "films", "--conf-name", "shared", "-s", "http://h:8983")
        assertEquals(0, result.code, result.all)
        assertEquals(emptyList(), calls("PUT", "/api/configsets/shared"))
        assertContains(result.out, "Re-using existing configuration directory shared")
        assertContains(result.out, "config-set 'shared'")
    }

    @Test
    fun aNewConfNameIsUploaded() {
        val result = create("-c", "films", "--conf-name", "other", "-s", "http://h:8983")
        assertEquals(0, result.code, result.all)
        assertEquals(1, calls("PUT", "/api/configsets/other").size)
        assertContains(result.out, "config-set 'other'")
    }

    @Test
    fun aBuiltInConfigsetIsFoundByName() {
        val result = create("-c", "films", "--conf-dir", "sample_techproducts_configs", "-s", "http://h:8983")
        assertEquals(0, result.code, result.all)
        assertFalse("WARNING" in result.all, result.all)
    }

    @Test
    fun theDefaultConfigsetIsWarnedAbout() {
        val result = create("-c", "films", "-s", "http://h:8983")
        assertContains(result.all, "Using _default configset")
        assertContains(result.all, "solr config -c films -s http://h:8983/solr --action set-user-property --property update.autoCreateFields --value false")
    }

    @Test
    fun aMissingConfigDirectoryIsRefused() {
        val result = create("-c", "films", "--conf-dir", "/asdf", "-s", "http://h:8983")
        assertEquals(1, result.code)
        assertContains(result.err, "Specified configuration directory /asdf not found!")
        assertEquals(emptyList(), platform.calls)
    }

    @Test
    fun anExistingCollectionIsRefused() {
        collections += "films"
        val result = create("-c", "films", "-s", "http://h:8983")
        assertEquals(1, result.code)
        assertContains(result.err, "Collection 'films' already exists!")
        assertEquals(emptyList(), calls("POST", "/api/collections"))
    }

    @Test
    fun aUserManagedNodeGetsACoreWithACopyOfTheConfig() {
        mode = "std"
        val result = create("-c", "films", "-s", "http://h:8983")
        assertEquals(0, result.code, result.all)
        assertTrue(SystemFileSystem.exists(Path(coreRoot, "films", "conf", "solrconfig.xml")))
        val body = Json.parseToJsonElement(calls("POST", "/api/cores").single().body).jsonObject
        assertEquals("films", body["name"]!!.jsonPrimitive.content)
        assertEquals("films", body["instanceDir"]!!.jsonPrimitive.content)
        assertContains(result.out, "Created new core 'films'")
    }

    @Test
    fun anExistingCoreIsRefused() {
        mode = "std"
        cores += "films"
        val result = create("-c", "films", "-s", "http://h:8983")
        assertEquals(1, result.code)
        assertContains(result.err, "Core 'films' already exists!")
    }

    @Test
    fun aCoreNameWithAPathIsRefused() {
        mode = "std"
        val result = create("-c", "../films", "-s", "http://h:8983")
        assertEquals(1, result.code)
        assertContains(result.err, "Invalid name '../films'")
        assertFalse(SystemFileSystem.exists(Path(coreRoot.parent!!, "films")))
    }

    @Test
    fun aFailedCoreCreationRemovesTheCopiedConfig() {
        mode = "std"
        platform.failWith = { if (it.method == "POST" && it.url.endsWith("/api/cores")) io.ktor.http.HttpStatusCode.BadRequest else null }
        val result = create("-c", "films", "-s", "http://h:8983")
        assertEquals(1, result.code)
        assertFalse(SystemFileSystem.exists(Path(coreRoot, "films")))
    }
}
