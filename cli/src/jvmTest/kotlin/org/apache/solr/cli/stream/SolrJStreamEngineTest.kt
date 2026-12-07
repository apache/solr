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

package org.apache.solr.cli.stream

import com.github.ajalt.clikt.core.CliktError
import java.io.File
import java.nio.file.Files
import java.util.zip.GZIPOutputStream
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlinx.coroutines.runBlocking

/** The local engine runs SolrJ's streaming expressions in the CLI; cat() reads local files. */
class SolrJStreamEngineTest {

    private val dir: File = Files.createTempDirectory("solr-cli-stream").toFile()

    @AfterTest
    fun cleanup() {
        dir.deleteRecursively()
    }

    private fun run(expression: String): List<Map<String, Any?>> = runBlocking {
        val tuples = mutableListOf<Map<String, Any?>>()
        SolrJStreamEngine("http://localhost:1/solr", null).use { it.run(expression) { tuple -> tuples += tuple } }
        tuples
    }

    private fun path(name: String) = File(dir, name).path.replace('\\', '/')

    @Test
    fun catReadsTheFilesOfADirectoryInNameOrderAndGzipToo() {
        File(dir, "logs").mkdirs()
        File(dir, "logs/b.txt").writeText("b1\nb2\n")
        File(dir, "logs/a.txt").writeText("a1\n")
        GZIPOutputStream(File(dir, "logs/c.txt.gz").outputStream()).use { it.write("c1\n".toByteArray()) }
        val tuples = run("""cat("${path("logs")}")""")
        assertEquals(listOf("a1", "b1", "b2", "c1"), tuples.map { it["line"] })
        assertEquals("${path("logs")}${File.separator}a.txt", tuples.first()["file"])
    }

    @Test
    fun catStopsAtMaxLines() {
        File(dir, "a.txt").writeText("1\n2\n3\n")
        assertEquals(listOf("1", "2"), run("""cat("${path("a.txt")}", maxLines=2)""").map { it["line"] })
    }

    @Test
    fun catOfAMissingPathFails() {
        val error = assertFailsWith<CliktError> { run("""cat("${path("nope")}")""") }
        assertContains(error.message.orEmpty(), "file/directory to stream doesn't exist")
    }

    @Test
    fun decoratorsWorkOnLocalStreams() {
        File(dir, "a.txt").writeText("x\ny\nz\n")
        val tuples = run("""select(cat("${path("a.txt")}"), line as letter)""")
        assertEquals(listOf("x", "y", "z"), tuples.map { it["letter"] })
    }

    @Test
    fun stdinReadsTheLinesOfStandardInput() {
        val original = System.`in`
        System.setIn("one\ntwo\n".byteInputStream())
        try {
            assertEquals(
                listOf(mapOf("line" to "one", "file" to "cat"), mapOf("line" to "two", "file" to "cat")),
                run("stdin()"),
            )
        } finally {
            System.setIn(original)
        }
    }

    @Test
    fun anInvalidExpressionFails() {
        assertFailsWith<CliktError> { run("nosuchfunction()") }
    }
}
