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
import kotlinx.coroutines.runBlocking
import org.apache.solr.cli.runCli
import org.apache.solr.cli.testing.FakePlatformServices

class BackupCommandTest {

    private val platform = FakePlatformServices()
    private val where = listOf("--name", "films", "--location", "/backups", "-s", "http://h:8983/solr")

    init {
        platform.answer = { call ->
            when {
                call.method == "GET" && "/api/backups/films/versions" in call.url ->
                    """{"collection":"films","backups":[{"backupId":0,"startTime":"2026-12-01T10:00:00Z","indexFileCount":12,"indexSizeMB":1.5},{"backupId":1,"startTime":"2026-12-02T10:00:00Z","indexFileCount":3,"indexSizeMB":0.2}]}"""
                else -> "{}"
            }
        }
    }

    private fun backup(vararg args: String): Triple<Int, String, String> = runBlocking {
        val out = StringBuilder()
        val err = StringBuilder()
        val code = runCli(listOf("backup") + args + where, env = emptyMap(), out = { out.append(it) }, err = { err.append(it) }, platform = platform)
        Triple(code, out.toString(), err.toString())
    }

    private fun lastCall() = platform.calls.last().let { "${it.method} ${it.url.removePrefix("http://h:8983")} ${it.body}".trim() }

    @Test
    fun createAddsABackupPoint() {
        val (code, out, err) = backup("create", "-c", "films", "--keep", "3")
        assertEquals(0, code, out + err)
        assertEquals("""POST /api/collections/films/backups/films/versions {"location":"/backups","maxNumBackupPoints":3}""", lastCall())
        assertContains(out, "Backed up collection films to backup films at /backups.")
    }

    @Test
    fun listShowsTheBackupPoints() {
        val (code, out, _) = backup("list")
        assertEquals(0, code)
        assertEquals("GET /api/backups/films/versions?location=%2Fbackups", lastCall())
        assertEquals(
            listOf(
                "Backup films of collection films at /backups:",
                "  0: 2026-12-01T10:00:00Z, 12 files, 1.5 MB",
                "  1: 2026-12-02T10:00:00Z, 3 files, 0.2 MB",
            ),
            out.trim().lines(),
        )
        assertContains(backup("list", "--output", "json").second, "\"backupId\": 1")
    }

    @Test
    fun restoreRestoresAPoint() {
        val (code, out, err) = backup("restore", "-c", "films2", "--backup-id", "0", "--repository", "s3")
        assertEquals(0, code, out + err)
        assertEquals("""POST /api/backups/films/restore {"collection":"films2","location":"/backups","repository":"s3","backupId":0}""", lastCall())
    }

    @Test
    fun deleteTakesExactlyOneWay() {
        assertEquals(0, backup("delete", "--backup-id", "1").first)
        assertEquals("DELETE /api/backups/films/versions/1?location=%2Fbackups", lastCall())
        assertEquals(0, backup("delete", "--keep-latest", "2").first)
        assertEquals("DELETE /api/backups/films/versions?retainLatest=2&location=%2Fbackups", lastCall())
        assertEquals(0, backup("delete", "--purge-unused").first)
        assertEquals("""PUT /api/backups/films/purgeUnused {"location":"/backups"}""", lastCall())
        val (code, _, err) = backup("delete", "--backup-id", "1", "--purge-unused")
        assertEquals(1, code)
        assertContains(err, "Give exactly one of --backup-id, --keep-latest and --purge-unused.")
    }

    @Test
    fun restoreAsksAtATerminal() {
        platform.interactive = true
        platform.lines += "n"
        val (code, _, err) = backup("restore", "-c", "films")
        assertEquals(1, code)
        assertContains(err, "Aborted; nothing was changed.")
        assertEquals(emptyList(), platform.calls.filter { it.method == "POST" })
    }
}
