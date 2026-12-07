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

package org.apache.solr.cli.collections

import io.ktor.client.engine.mock.MockEngine
import io.ktor.client.engine.mock.respond
import io.ktor.client.engine.mock.toByteArray
import io.ktor.http.HttpMethod
import io.ktor.http.HttpStatusCode
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.int
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.apache.solr.cli.http.SolrHttpClient
import org.apache.solr.cli.settings.MapSource
import org.apache.solr.cli.settings.Settings

class SolrAdminTest {

    private class Call(val method: HttpMethod, val url: String, val contentType: String?, val body: ByteArray)

    private val calls = mutableListOf<Call>()

    private fun client(answer: (String) -> String = { "{}" }): SolrHttpClient {
        val engine = MockEngine { request ->
            val url = request.url.toString()
            calls += Call(request.method, url, request.body.contentType?.toString(), request.body.toByteArray())
            respond(answer(url), HttpStatusCode.OK)
        }
        return SolrHttpClient(engine, Settings(listOf(MapSource(emptyMap()))))
    }

    private fun json(call: Call) = Json.parseToJsonElement(call.body.decodeToString()).jsonObject

    @Test
    fun v2UrlReplacesTheContextPathWithApi() {
        assertEquals("http://h:8983/api", v2Url("http://h:8983/solr"))
        assertEquals("https://h/api", v2Url("https://h/solr/"))
        assertEquals("http://h:8983/api", v2Url("h:8983"))
    }

    @Test
    fun collectionsAreListedAndCreatedThroughTheV2Api() = runBlocking {
        client { """{"collections":["films","techproducts"]}""" }.use { http ->
            val collections = Collections(http, "http://h:8983/solr")
            assertTrue(collections.exists("films"))
            assertFalse(collections.exists("gettingstarted"))
            collections.create("gettingstarted", config = "gettingstarted", shards = 2, replicas = 1)
        }
        assertEquals("http://h:8983/api/collections", calls[0].url)
        val create = calls.last()
        assertEquals(HttpMethod.Post, create.method)
        assertEquals("http://h:8983/api/collections", create.url)
        val body = json(create)
        assertEquals("gettingstarted", body["name"]!!.jsonPrimitive.content)
        assertEquals("gettingstarted", body["config"]!!.jsonPrimitive.content)
        assertEquals(2, body["numShards"]!!.jsonPrimitive.int)
        assertEquals(1, body["replicationFactor"]!!.jsonPrimitive.int)
    }

    @Test
    fun liveNodesComeFromTheClusterNodesApi() = runBlocking {
        val nodes = client { """{"nodes":["127.0.0.1:8983_solr","127.0.0.1:8984_solr"]}""" }.use {
            Collections(it, "http://h:8983/solr").liveNodes()
        }
        assertEquals(setOf("127.0.0.1:8983_solr", "127.0.0.1:8984_solr"), nodes)
        assertEquals("http://h:8983/api/cluster/nodes", calls.single().url)
    }

    @Test
    fun configsetIsUploadedAsZipWithPut() = runBlocking {
        val zip = byteArrayOf(0x50, 0x4b, 3, 4)
        client { """{"configSets":["_default"]}""" }.use { http ->
            val configsets = Configsets(http, "http://h:8983/solr")
            assertEquals(listOf("_default"), configsets.list())
            configsets.upload("films", zip)
        }
        assertEquals("http://h:8983/api/configsets", calls[0].url)
        val upload = calls.last()
        assertEquals(HttpMethod.Put, upload.method)
        assertEquals("http://h:8983/api/configsets/films", upload.url)
        assertEquals("application/octet-stream", upload.contentType)
        assertContentEquals(zip, upload.body)
    }

    @Test
    fun coreExistsOnlyWhenItsStatusHasContent() = runBlocking {
        client { url ->
            if (url.endsWith("/films")) """{"status":{"films":{"name":"films"}}}""" else """{"status":{"other":{}}}"""
        }.use { http ->
            val cores = Cores(http, "http://h:8983/solr")
            assertTrue(cores.exists("films"))
            assertFalse(cores.exists("other"))
        }
        assertEquals("http://h:8983/api/cores/films", calls[0].url)
    }

    @Test
    fun coreIsCreatedWithItsInstanceDir() = runBlocking {
        client().use { Cores(it, "http://h:8983/solr").create("techproducts", instanceDir = "techproducts") }
        val create = calls.single()
        assertEquals(HttpMethod.Post, create.method)
        assertEquals("http://h:8983/api/cores", create.url)
        assertEquals("techproducts", json(create)["instanceDir"]!!.jsonPrimitive.content)
    }

    @Test
    fun coreRootComesFromTheSystemInfo() = runBlocking {
        val root = client { """{"core_root":"/var/solr/data","solr_home":"/var/solr"}""" }.use {
            Cores(it, "http://h:8983/solr").coreRoot()
        }
        assertEquals("/var/solr/data", root)
        assertEquals("http://h:8983/solr/admin/info/system", calls.single().url)
    }

    @Test
    fun collectionIsDeletedWithDelete() = runBlocking {
        client().use { Collections(it, "http://h:8983/solr").delete("films") }
        val delete = calls.single()
        assertEquals(HttpMethod.Delete, delete.method)
        assertEquals("http://h:8983/api/collections/films", delete.url)
    }

    @Test
    fun namesAreEncodedAsOnePathSegment() = runBlocking {
        client().use { http ->
            Collections(http, "http://h:8983/solr").delete("../a b")
            Configsets(http, "http://h:8983/solr").delete("x/y")
            Cores(http, "http://h:8983/solr").unload("c/d")
        }
        assertEquals(
            listOf(
                "http://h:8983/api/collections/..%2Fa%20b",
                "http://h:8983/api/configsets/x%2Fy",
                "http://h:8983/api/cores/c%2Fd/unload",
            ),
            calls.map { it.url },
        )
    }

    @Test
    fun configNameOfACollectionComesFromItsStatus() = runBlocking {
        val name = client { """{"name":"films","properties":{"configName":"films_conf"}}""" }.use {
            Collections(it, "http://h:8983/solr").configName("films")
        }
        assertEquals("films_conf", name)
        assertEquals("http://h:8983/api/collections/films", calls.single().url)
    }

    @Test
    fun configsetIsDeletedWithDelete() = runBlocking {
        client().use { Configsets(it, "http://h:8983/solr").delete("films") }
        val delete = calls.single()
        assertEquals(HttpMethod.Delete, delete.method)
        assertEquals("http://h:8983/api/configsets/films", delete.url)
    }

    @Test
    fun coreIsUnloadedWithItsIndexAndDirectories() = runBlocking {
        client().use { Cores(it, "http://h:8983/solr").unload("films") }
        val unload = calls.single()
        assertEquals(HttpMethod.Post, unload.method)
        assertEquals("http://h:8983/api/cores/films/unload", unload.url)
        val body = json(unload)
        listOf("deleteIndex", "deleteDataDir", "deleteInstanceDir").forEach {
            assertEquals("true", body[it]!!.jsonPrimitive.content, it)
        }
    }

    @Test
    fun documentsArePostedToTheUpdateHandlerAndCommitted() = runBlocking {
        client().use { http ->
            val documents = Documents(http, "http://h:8983/solr")
            documents.post("techproducts", "<add/>", "application/xml")
            documents.commit("techproducts")
        }
        assertEquals("http://h:8983/solr/techproducts/update", calls[0].url)
        assertEquals("application/xml", calls[0].contentType)
        assertEquals("<add/>", calls[0].body.decodeToString())
        assertEquals("http://h:8983/solr/techproducts/update?commit=true", calls[1].url)
    }
}
