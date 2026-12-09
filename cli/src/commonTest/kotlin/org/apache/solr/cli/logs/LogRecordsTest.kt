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

package org.apache.solr.cli.logs

import kotlin.random.Random
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlinx.io.buffered
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import kotlinx.io.files.SystemTemporaryDirectory
import kotlinx.io.writeString

class LogRecordsTest {

    private val log = """
        2026-12-01 10:00:00.000 INFO  (main) [] o.a.s.c.CoreContainer Starting
        2026-12-01 10:00:01.000 WARN  (main) [] o.a.s.c.SolrConfig Deprecated
        2026-12-01 10:00:02.000 ERROR (qtp-1) [c:films] o.a.s.h.RequestHandlerBase Failed
        java.lang.IllegalStateException: boom
        	at org.apache.solr.Foo.bar(Foo.java:1)
        2026-12-01 10:00:03.000 INFO  (qtp-2) [c:films] o.a.s.c.S.Request webapp=/solr path=/select
    """.trimIndent() + "\n"

    private val file = Path(SystemTemporaryDirectory, "solr-cli-log-${Random.nextLong().toULong()}.log")

    @AfterTest
    fun cleanUp() {
        if (SystemFileSystem.exists(file)) SystemFileSystem.delete(file)
    }

    @Test
    fun aStackTraceBelongsToItsRecord() {
        assertEquals(4, logRecords(log.trimEnd().lines()).size)
        assertEquals(listOf("ERROR", "INFO"), logRecords(log.trimEnd().lines()).takeLast(2).map { recordLevel(it) })
    }

    @Test
    fun theLastRecordsAtALevelAreKept() {
        assertEquals(
            listOf(
                "2026-12-01 10:00:01.000 WARN  (main) [] o.a.s.c.SolrConfig Deprecated",
                "2026-12-01 10:00:02.000 ERROR (qtp-1) [c:films] o.a.s.h.RequestHandlerBase Failed",
                "java.lang.IllegalStateException: boom",
                "\tat org.apache.solr.Foo.bar(Foo.java:1)",
            ),
            lastRecords(log, 5, "WARN"),
        )
        assertEquals(1, lastRecords(log, 1, null).size)
    }

    @Test
    fun theFollowerPrintsCompleteNewLinesAtTheLevel() {
        SystemFileSystem.sink(file).buffered().use { it.writeString(log) }
        val follower = LogFollower(file, "WARN", SystemFileSystem.metadataOrNull(file)!!.size)
        assertEquals(emptyList(), follower.poll())
        SystemFileSystem.sink(file, append = true).buffered().use {
            it.writeString("2026-12-01 10:00:04.000 INFO  (x) [] a.B fine\n2026-12-01 10:00:05.000 ERROR (x) [] a.B bad\n\tat a.B(B.java:2)\n2026-12-01 10:00:06.000 WARN  (x) [] a.B unfin")
        }
        assertEquals(listOf("2026-12-01 10:00:05.000 ERROR (x) [] a.B bad", "\tat a.B(B.java:2)"), follower.poll())
        SystemFileSystem.sink(file, append = true).buffered().use { it.writeString("ished\n") }
        assertEquals(listOf("2026-12-01 10:00:06.000 WARN  (x) [] a.B unfinished"), follower.poll())
        // rotated: read again from the start
        SystemFileSystem.sink(file).buffered().use { it.writeString("2026-12-01 11:00:00.000 ERROR (x) [] a.B new\n") }
        assertEquals(listOf("2026-12-01 11:00:00.000 ERROR (x) [] a.B new"), follower.poll())
    }
}
