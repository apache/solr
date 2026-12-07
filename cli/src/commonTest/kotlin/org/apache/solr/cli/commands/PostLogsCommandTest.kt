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
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.apache.solr.cli.runCli
import org.apache.solr.cli.testing.FakePlatformServices
import org.apache.solr.cli.utils.SolrJson

class PostLogsCommandTest {

    private val dir = Path(SystemTemporaryDirectory, "solr-cli-postlogs-${Random.nextLong().toULong()}")
    private val platform = FakePlatformServices()
    private val update = "http://h:8983/solr/logs/update"

    private class Result(val code: Int, val out: String, val err: String) {
        val all get() = out + err
    }

    init {
        platform.answer = { """{"responseHeader":{"status":0}}""" }
    }

    private fun write(name: String, lines: List<String>) {
        val path = Path(dir, name)
        path.parent?.let { SystemFileSystem.createDirectories(it) }
        SystemFileSystem.sink(path).buffered().use { it.writeString(lines.joinToString("\n", postfix = "\n")) }
    }

    @AfterTest
    fun cleanup() {
        fun delete(path: Path) {
            if (!SystemFileSystem.exists(path)) return
            if (SystemFileSystem.metadataOrNull(path)?.isDirectory == true) SystemFileSystem.list(path).forEach(::delete)
            SystemFileSystem.delete(path)
        }
        delete(dir)
    }

    private fun postlogs(vararg args: String): Result = runBlocking {
        val out = StringBuilder()
        val err = StringBuilder()
        val code = runCli(
            args = listOf("postlogs", "-c", "logs", "-s", "http://h:8983") + args,
            env = emptyMap(),
            out = { out.append(it) },
            err = { err.append(it) },
            platform = platform,
        )
        Result(code, out.toString(), err.toString())
    }

    private fun batches() = platform.calls.filter { it.method == "POST" }

    private fun docs(body: String): List<JsonObject> = SolrJson.parseToJsonElement(body).jsonArray.map { it.jsonObject }

    private val query = "2026-12-07 10:00:00.123 INFO  (qtp-1) [c:films] o.a.s.c.S.Request path=/select params={q=*:*&shards.purpose=4} hits=1 status=0 QTime=2"

    @Test
    fun theRecordsOfEveryFileBelowTheRootAreIndexedAndCommitted() {
        write("solr.log", listOf(query, "2026-12-07 10:00:01.000 INFO  (main) [] o.e.j.s.Server Started"))
        write("old/solr.log.1", listOf(query))
        val result = postlogs("--root-dir", dir.toString())
        assertEquals(0, result.code, result.all)
        val batch = batches().single()
        assertEquals(update, batch.url)
        val docs = docs(batch.body)
        assertEquals(3, docs.size)
        assertEquals(setOf("solr.log", "solr.log.1"), docs.map { it["file_s"]!!.jsonPrimitive.content }.toSet())
        assertEquals(3, docs.map { it["id"]!!.jsonPrimitive.content }.toSet().size)
        val first = docs.first { it["type_s"]!!.jsonPrimitive.content == "query" }
        assertEquals("films", first["collection_s"]!!.jsonPrimitive.content)
        assertEquals(JsonArray(listOf(JsonPrimitive("GET_TOP_IDS"))), first["purpose_ss"])
        assertEquals(listOf("$update?commit=true"), platform.calls.filter { it.method == "GET" }.map { it.url })
        assertContains(result.out, "Sending last batch ...")
        assertContains(result.out, "Batch sent")
        assertContains(result.out, "Committed")
    }

    @Test
    fun aSingleFileCanBeTheRoot() {
        write("solr.log", listOf(query))
        val result = postlogs("--root-dir", Path(dir, "solr.log").toString())
        assertEquals(0, result.code, result.all)
        assertEquals(1, docs(batches().single().body).size)
    }

    @Test
    fun recordsAreSentInBatchesOf300() {
        write("solr.log", List(301) { query })
        val result = postlogs("--root-dir", dir.toString())
        assertEquals(0, result.code, result.all)
        assertEquals(listOf(300, 1), batches().map { docs(it.body).size })
        assertContains(result.out, "Sending batch of 300 log records...")
        assertContains(result.out, "Sending last batch ...")
    }

    @Test
    fun aRefusedBatchFailsTheCommand() {
        write("solr.log", listOf(query))
        platform.failWith = { if (it.method == "POST") HttpStatusCode.BadRequest else null }
        val result = postlogs("--root-dir", dir.toString())
        assertEquals(1, result.code, result.all)
        assertContains(result.err, "Batch sending failed:")
    }

    @Test
    fun aMissingRootFails() {
        val result = postlogs("--root-dir", Path(dir, "nope").toString())
        assertEquals(1, result.code, result.all)
        assertContains(result.err, "nope")
        assertTrue(batches().isEmpty())
    }

    @Test
    fun theRootAndTheCollectionAreRequired() {
        val noRoot = postlogs()
        assertTrue(noRoot.code != 0)
        assertContains(noRoot.err, "--root-dir")
    }
}
