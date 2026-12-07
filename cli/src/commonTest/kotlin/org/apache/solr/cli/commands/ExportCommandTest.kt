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
import io.ktor.http.Url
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
import kotlinx.io.readByteArray
import kotlinx.io.readString
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import org.apache.solr.cli.export.exportPath
import org.apache.solr.cli.runCli
import org.apache.solr.cli.testing.FakePlatformServices
import org.apache.solr.cli.utils.SolrJson

class ExportCommandTest {

    private val dir = Path(SystemTemporaryDirectory, "solr-cli-export-${Random.nextLong().toULong()}")
    private val platform = FakePlatformServices()

    private class Result(val code: Int, val out: String, val err: String) {
        val all get() = out + err
    }

    private val clusterStatus = """
        {"cluster":{"collections":{"films":{"shards":{
          "shard1":{"replicas":{
            "core_node4":{"core":"films_shard1_replica_n4","base_url":"http://h:8984/solr","node_name":"h:8984_solr","state":"active"},
            "core_node2":{"core":"films_shard1_replica_n1","base_url":"http://h:8983/solr","node_name":"h:8983_solr","state":"active","leader":"true"}}},
          "shard2":{"replicas":{
            "core_node3":{"core":"films_shard2_replica_n3","base_url":"http://h:8984/solr","node_name":"h:8984_solr","state":"active"}}}}}},
         "live_nodes":["h:8983_solr","h:8984_solr"]}}
    """.trimIndent()

    private val shard1 = """[{"id":"1","name":["One"],"cat":["a","b"],"_version_":123,"_root_":"1"},{"id":"2","price":1.5}]"""
    private val shard2 = """[{"id":"3","inStock":true,"released":"2026-12-07T10:00:00Z"}]"""
    private var shard2Count = 1

    init {
        SystemFileSystem.createDirectories(dir)
        platform.answer = { call ->
            val url = Url(call.url)
            val cursor = url.parameters["cursorMark"]
            when {
                "action=CLUSTERSTATUS" in call.url -> clusterStatus
                call.url.endsWith("/schema/uniquekey") -> """{"uniqueKey":"id"}"""
                url.parameters["rows"] == "0" ->
                    """{"response":{"numFound":${if ("shard2" in call.url) shard2Count else 2},"docs":[]}}"""
                "films_shard1" in call.url && cursor == "*" -> page(shard1, "S1")
                "films_shard2" in call.url && cursor == "*" -> page(shard2, "S2")
                cursor != null -> page("[]", cursor)
                else -> null
            }
        }
    }

    private fun page(docs: String, next: String) = """{"response":{"numFound":0,"docs":$docs},"nextCursorMark":"$next"}"""

    @AfterTest
    fun cleanup() {
        fun delete(path: Path) {
            if (!SystemFileSystem.exists(path)) return
            if (SystemFileSystem.metadataOrNull(path)?.isDirectory == true) SystemFileSystem.list(path).forEach(::delete)
            SystemFileSystem.delete(path)
        }
        delete(dir)
    }

    private fun export(vararg args: String): Result = runBlocking {
        val out = StringBuilder()
        val err = StringBuilder()
        val code = runCli(
            args = listOf("export", "-c", "films", "-s", "http://h:8983") + args,
            env = emptyMap(),
            out = { out.append(it) },
            err = { err.append(it) },
            platform = platform,
        )
        Result(code, out.toString(), err.toString())
    }

    private fun file(name: String) = Path(dir, name)

    private fun text(name: String) = SystemFileSystem.source(file(name)).buffered().use { it.readString() }

    private fun bytes(name: String) = SystemFileSystem.source(file(name)).buffered().use { it.readByteArray() }

    private fun docsById(json: String): Map<String, JsonObject> =
        SolrJson.parseToJsonElement(json).jsonArray.map { it.jsonObject }.associateBy { it["id"].toString().trim('"') }

    @Test
    fun everyShardIsExportedFromItsLeaderAsJson() {
        val result = export("--output", file("out").toString())
        assertEquals(0, result.code, result.all)
        val json = text("out.json")
        assertTrue(json.startsWith("[{") && json.endsWith("}\n]"), json)
        assertEquals(3, json.lines().count { it.startsWith("{") || it.startsWith(",{") || it.startsWith("[{") })
        val docs = docsById(json)
        assertEquals(setOf("1", "2", "3"), docs.keys)
        assertEquals("""{"id":"1","name":"One","cat":["a","b"]}""", docs.getValue("1").toString())
        assertEquals("""{"id":"3","inStock":true,"released":"2026-12-07T10:00:00Z"}""", docs.getValue("3").toString())
        val pages = platform.calls.map { Url(it.url) }.filter { it.parameters["cursorMark"] == "*" }
        assertEquals(
            setOf("http://h:8983/solr/films_shard1_replica_n1/select", "http://h:8984/solr/films_shard2_replica_n3/select"),
            pages.map { it.toString().substringBefore('?') }.toSet(),
        )
        val first = pages.first()
        assertEquals("*:*", first.parameters["q"])
        assertEquals("id asc", first.parameters["sort"])
        assertEquals("false", first.parameters["distrib"])
        assertEquals("1000", first.parameters["rows"])
        assertEquals(null, first.parameters["fl"])
        assertContains(result.out, "Number of shards : 2")
        assertContains(result.out, "Export complete from shard shard1, core films_shard1_replica_n1, docs received: 2")
        assertContains(result.out, "Export complete from shard shard2, core films_shard2_replica_n3, docs received: 1")
        assertContains(result.out, "Total Docs exported: 3.")
    }

    @Test
    fun jsonLinesHaveOneDocumentPerLine() {
        val result = export("--format", "jsonl", "--output", file("out").toString())
        assertEquals(0, result.code, result.all)
        val lines = text("out.jsonl").lines().filter { it.isNotEmpty() }
        assertEquals(3, lines.size)
        assertTrue(lines.all { it.startsWith("{") && it.endsWith("}") }, lines.toString())
    }

    @Test
    fun javabinStartsWithItsVersion() {
        val result = export("--format", "javabin", "--output", file("out").toString())
        assertEquals(0, result.code, result.all)
        assertEquals(2, bytes("out.javabin").first().toInt())
    }

    @Test
    fun compressedOutputIsGzip() {
        val result = export("--compress", "--output", file("out").toString())
        assertEquals(0, result.code, result.all)
        val gz = bytes("out.json.gz")
        assertEquals(listOf(0x1f, 0x8b), gz.take(2).map { it.toInt() and 0xff })
    }

    @Test
    fun theLimitStopsTheExport() {
        val result = export("--limit", "1", "--output", file("out").toString())
        assertEquals(0, result.code, result.all)
        assertEquals(1, docsById(text("out.json")).size)
        assertContains(result.out, "Total Docs exported: 1.")
    }

    @Test
    fun queryAndFieldsAreSent() {
        export("--query", "genre:drama -id:test", "--fields", "id,name", "--output", file("out").toString())
        val page = platform.calls.map { Url(it.url) }.first { it.parameters["cursorMark"] == "*" }
        assertEquals("genre:drama -id:test", page.parameters["q"])
        assertEquals("id,name", page.parameters["fl"])
        val count = platform.calls.map { Url(it.url) }.first { it.parameters["rows"] == "0" }
        assertEquals("genre:drama -id:test", count.parameters["q"])
    }

    @Test
    fun aShortShardIsReported() {
        shard2Count = 5
        val result = export("--output", file("out").toString())
        assertEquals(0, result.code, result.all)
        assertContains(result.out, "Could not download all docs from core films_shard2_replica_n3, docs expected: 5, received: 1")
    }

    @Test
    fun withoutSolrCloudTheExportFails() {
        platform.failWith = { if ("CLUSTERSTATUS" in it.url) HttpStatusCode.BadRequest else null }
        val result = export("--output", file("out").toString())
        assertEquals(1, result.code, result.all)
        assertContains(result.err, "export needs SolrCloud")
        assertFalse(SystemFileSystem.exists(file("out.json")))
    }

    @Test
    fun aFailedShardRemovesTheFile() {
        platform.failWith = { if ("films_shard2" in it.url && "cursorMark" in it.url) HttpStatusCode.InternalServerError else null }
        val result = export("--output", file("out").toString())
        assertEquals(1, result.code, result.all)
        assertContains(result.err, "Error reading from server http://h:8984/solr/films_shard2_replica_n3")
        assertFalse(SystemFileSystem.exists(file("out.json")))
    }

    @Test
    fun aReplicaWhoseBaseUrlIsNotItsNodeIsNotAsked() {
        platform.answer.let { answer ->
            platform.answer = { call ->
                if ("action=CLUSTERSTATUS" in call.url) clusterStatus.replace("\"base_url\":\"http://h:8984/solr\"", "\"base_url\":\"http://evil/solr\"") else answer(call)
            }
        }
        val result = export("--output", file("out").toString())
        assertEquals(1, result.code, result.all)
        assertContains(result.err, "base_url http://evil/solr is not on node h:8984_solr")
        assertFalse(platform.calls.any { "evil" in it.url })
    }

    @Test
    fun aLimitBelowMinusOneOrOfZeroIsRefused() {
        assertEquals(1, export("--limit", "0").code)
        assertEquals(1, export("--limit", "-2").code)
    }

    @Test
    fun theOutputPathGetsTheFormatAndCompression() {
        val noDir = { _: String -> false }
        assertEquals("films.json", exportPath(null, "films", "json", false, noDir))
        assertEquals("films.jsonl.gz", exportPath(null, "films", "jsonl", true, noDir))
        assertEquals("out/films.javabin", exportPath("out", "films", "javabin", false) { it == "out" })
        assertEquals("out/data.json", exportPath("out/data", "films", "json", false, noDir))
        assertEquals("out/data.json", exportPath("out/data.json", "films", "jsonl", false, noDir))
        assertEquals("data.json.gz", exportPath("data.json.gz", "films", "json", true, noDir))
        assertEquals("data.jsonl.gz", exportPath("data.jsonl", "films", "json", true, noDir))
    }
}
