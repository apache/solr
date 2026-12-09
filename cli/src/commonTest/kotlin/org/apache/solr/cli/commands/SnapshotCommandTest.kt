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
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import kotlin.time.Instant
import kotlinx.coroutines.runBlocking
import kotlinx.datetime.UtcOffset
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.apache.solr.cli.collections.backupName
import org.apache.solr.cli.commands.snapshot.formatCreationTime
import org.apache.solr.cli.runCli
import org.apache.solr.cli.testing.FakePlatformServices

class SnapshotCommandTest {

    private val platform = FakePlatformServices()

    private class Result(val code: Int, val out: String, val err: String) {
        val all get() = out + err
    }

    init {
        platform.answer = { call ->
            when {
                call.url.endsWith("/api/collections/films/snapshots") -> SNAPSHOTS
                else -> "{}"
            }
        }
    }

    private fun solr(vararg args: String): Result = runBlocking {
        val out = StringBuilder()
        val err = StringBuilder()
        val code = runCli(
            args = args.toList(),
            env = mapOf("SOLR_PORT" to "8999"),
            out = { out.append(it) },
            err = { err.append(it) },
            platform = platform,
        )
        Result(code, out.toString(), err.toString())
    }

    @Test
    fun createPostsToTheSnapshotsApi() {
        val result = solr("snapshot", "create", "-c", "films", "--snapshot-name", "snapshot1", "-s", "http://h:8983/solr")
        assertEquals(0, result.code, result.all)
        val call = platform.calls.single()
        assertEquals("POST http://h:8983/api/collections/films/snapshots/snapshot1", "${call.method} ${call.url}")
        assertEquals("{}", call.body)
        assertContains(result.out, "Successfully created snapshot with name snapshot1 for collection films")
    }

    @Test
    fun deleteDeletesTheSnapshot() {
        val result = solr("snapshot", "delete", "-c", "films", "--snapshot-name", "snapshot1", "-s", "http://h:8983")
        assertEquals(0, result.code, result.all)
        assertEquals("DELETE http://h:8983/api/collections/films/snapshots/snapshot1", platform.calls.single().let { "${it.method} ${it.url}" })
        assertContains(result.out, "Successfully deleted snapshot with name snapshot1 for collection films")
    }

    @Test
    fun deletingASnapshotThatDoesNotExistChangesNothing() {
        platform.failWith = { if (it.method == "DELETE") HttpStatusCode.NotFound else null }
        val result = solr("snapshot", "delete", "-c", "films", "--snapshot-name", "nope", "-s", "http://h:8983")
        assertEquals(0, result.code, result.all)
        assertContains(result.out, "Snapshot with name nope does not exist for collection films; nothing to delete.")
    }

    @Test
    fun aDeleteAnsweredNotFoundFailsWhenTheListingHasNoSnapshots() {
        platform.failWith = { if (it.method == "DELETE") HttpStatusCode.NotFound else null }
        platform.answer = { "{}" }
        val result = solr("snapshot", "delete", "-c", "films", "--snapshot-name", "nope", "-s", "http://h:8983")
        assertEquals(1, result.code, result.all)
        assertFalse(result.out.contains("nothing to delete"), result.out)
    }

    @Test
    fun aListingWithoutSnapshotsIsAnError() {
        platform.answer = { "{}" }
        val result = solr("snapshot", "list", "-c", "films", "-s", "http://h:8983")
        assertEquals(1, result.code, result.all)
        assertContains(result.err, "Failed to list snapshots for collection films")
    }

    @Test
    fun deletingFromACollectionThatDoesNotExistFails() {
        platform.failWith = { HttpStatusCode.NotFound }
        val result = solr("snapshot", "delete", "-c", "films", "--snapshot-name", "nope", "-s", "http://h:8983")
        assertEquals(1, result.code)
        assertContains(result.err, "Failed to delete a snapshot with name nope for collection films")
    }

    @Test
    fun namesAreEncodedAsOnePathSegment() {
        solr("snapshot", "delete", "-c", "a/b", "--snapshot-name", "s?x", "-s", "http://h:8983")
        assertEquals("http://h:8983/api/collections/a%2Fb/snapshots/s%3Fx", platform.calls.single().url)
        platform.calls.clear()
        solr("snapshot", "create", "-c", "a&b", "--snapshot-name", "s x", "-s", "http://h:8983")
        assertEquals("http://h:8983/api/collections/a%26b/snapshots/s%20x", platform.calls.single().url)
    }

    @Test
    fun aFailedCreateEndsWithExitCodeOne() {
        platform.failWith = { HttpStatusCode.BadRequest }
        val result = solr("snapshot", "create", "-c", "films", "--snapshot-name", "snapshot1", "-s", "http://h:8983")
        assertEquals(1, result.code)
        assertContains(result.err, "Failed to create a snapshot with name snapshot1 for collection films")
        assertFalse(result.out.contains("Successfully"))
    }

    @Test
    fun listPrintsOneNamePerLine() {
        val result = solr("snapshot", "list", "-c", "films", "-s", "http://h:8983")
        assertEquals(0, result.code, result.all)
        assertEquals(listOf("snapshot3", "snapshot4"), result.out.lines().filter { it.isNotBlank() }.sorted())
    }

    @Test
    fun describePrintsTheSnapshotAndItsCores() {
        val result = solr("snapshot", "describe", "-c", "films", "--snapshot-name", "snapshot4", "-s", "http://h:8983")
        assertEquals(0, result.code, result.all)
        val lines = result.out.lines()
        assertEquals("Name: snapshot4", lines[0])
        assertEquals("Status: Successful", lines[1])
        assertTrue(lines[2].startsWith("Time of creation: "), lines[2])
        assertEquals("Total number of cores with snapshot: 1", lines[3])
        assertEquals("-----------------------------------", lines[4])
        assertEquals("Core [name=films_shard1_replica_n1, leader=true, generation=2, indexDirPath=/var/solr/films/data/index/]", lines[5])
    }

    @Test
    fun describeOfAnUnknownSnapshotFails() {
        val result = solr("snapshot", "describe", "-c", "films", "--snapshot-name", "nope", "-s", "http://h:8983")
        assertEquals(1, result.code)
        assertContains(result.err, "No snapshot named nope for collection films")
    }

    @Test
    fun theCreationTimeIsFormattedAsBefore() {
        val time = Instant.fromEpochMilliseconds(1_765_101_600_000) // 2025-12-07T10:00:00Z
        assertEquals("Sun, 7 Dec 2025 10:00:00 GMT", formatCreationTime(time, UtcOffset.ZERO))
        assertEquals("Sun, 7 Dec 2025 11:00:00 +0100", formatCreationTime(time, UtcOffset(hours = 1)))
    }

    @Test
    fun exportBacksUpTheCollectionWithCopiedFiles() {
        val result = solr(
            "snapshot", "export", "-c", "films", "--dest-dir", "/backups", "--backup-repo-name", "local", "--async-id", "job1",
            "-s", "http://h:8983",
        )
        assertEquals(0, result.code, result.all)
        val call = platform.calls.single()
        assertEquals("POST", call.method)
        assertTrue(Regex("""http://h:8983/api/collections/films/backups/films_\d{8}T\d{6}Z/versions""").matches(call.url), call.url)
        val body = Json.parseToJsonElement(call.body).jsonObject
        assertEquals("/backups", body["location"]?.jsonPrimitive?.content)
        assertEquals("local", body["repository"]?.jsonPrimitive?.content)
        assertEquals("copy-files", body["backupStrategy"]?.jsonPrimitive?.content)
        assertEquals("job1", body["async"]?.jsonPrimitive?.content)
        assertTrue(Regex("""Backing up collection films as films_\d{8}T\d{6}Z in /backups""").containsMatchIn(result.out), result.out)
    }

    @Test
    fun exportLeavesOutWhatIsNotGiven() {
        solr("snapshot", "export", "-c", "films", "--dest-dir", "/backups", "-s", "http://h:8983")
        val body = Json.parseToJsonElement(platform.calls.single().body).jsonObject
        assertEquals(setOf("location", "backupStrategy"), body.keys)
    }

    @Test
    fun exportRefusesASnapshotName() {
        val result = solr("snapshot", "export", "-c", "films", "--dest-dir", "/b", "--snapshot-name", "s1", "-s", "http://h:8983")
        assertEquals(1, result.code)
        assertContains(result.err, "--snapshot-name is no longer supported")
        assertEquals(emptyList(), platform.calls)
    }

    @Test
    fun theBackupNameIsTheCollectionAndTheUtcTime() {
        assertEquals("films_20251207T100000Z", backupName("films", Instant.fromEpochMilliseconds(1_765_101_600_000)))
    }

    @Test
    fun withoutConnectionTheLocalSolrIsAssumed() {
        val result = solr("snapshot", "list", "-c", "films")
        assertEquals(0, result.code, result.all)
        assertEquals("http://127.0.0.1:8999/api/collections/films/snapshots", platform.calls.single().url)
        assertContains(result.err, "assuming solr url is http://127.0.0.1:8999.")
    }

    private companion object {
        val SNAPSHOTS = """
            {"responseHeader":{"status":0},"snapshots":{
              "snapshot3":{"name":"snapshot3","status":"Successful","creationDate":1765101600000,"replicaSnapshots":[]},
              "snapshot4":{"name":"snapshot4","status":"Successful","creationDate":1765101600000,"replicaSnapshots":[
                {"coreName":"films_shard1_replica_n1","indexDirPath":"/var/solr/films/data/index/","generationNumber":2,
                 "shardId":"shard1","leader":true,"files":["segments_2"]}],"shards":["shard1"]}}}
        """.trimIndent()
    }

    @Test
    fun atATerminalDeleteAsksFirst() {
        platform.interactive = true
        platform.lines += ""
        val result = solr("snapshot", "delete", "-c", "films", "--snapshot-name", "snapshot1", "-s", "http://h:8983")
        assertEquals(1, result.code, result.all)
        assertContains(result.out, "Delete snapshot snapshot1 of collection films? [y/N] ")
        assertTrue(platform.calls.none { it.method == "DELETE" })
    }
}
