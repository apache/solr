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
import io.ktor.http.encodeURLParameter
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
import org.apache.solr.cli.runCli
import org.apache.solr.cli.testing.FakePlatformServices

class PostCommandTest {

    private val dir = Path(SystemTemporaryDirectory, "solr-cli-post-${Random.nextLong().toULong()}")
    private val platform = FakePlatformServices()
    private val update = "http://h:8983/solr/films/update"

    private class Result(val code: Int, val out: String, val err: String) {
        val all get() = out + err
    }

    init {
        platform.answer = { """{"responseHeader":{"status":0}}""" }
        write("monitor.xml", "<add><doc><field name=\"id\">m1</field></doc></add>")
        write("books.json", """[{"id":"b1"}]""")
        write("books.csv", "id\nc1\n")
        write("solr-word.pdf", "%PDF")
        write("notes.md", "# notes")
        write(".hidden.xml", "<add/>")
        write("sub/inner.xml", "<add/>")
        write("sub/deeper/deep.xml", "<add/>")
    }

    private fun write(name: String, text: String) {
        val path = Path(dir, name)
        path.parent?.let { SystemFileSystem.createDirectories(it) }
        SystemFileSystem.sink(path).buffered().use { it.writeString(text) }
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

    private fun post(vararg args: String): Result = runBlocking {
        val out = StringBuilder()
        val err = StringBuilder()
        val code = runCli(
            args = listOf("post", "-c", "films", "-s", "http://h:8983") + args,
            env = mapOf("SOLR_PORT" to "8999"),
            out = { out.append(it) },
            err = { err.append(it) },
            platform = platform,
        )
        Result(code, out.toString(), err.toString())
    }

    private fun posts() = platform.calls.filter { it.method == "POST" }

    private fun file(name: String) = Path(dir, name).toString()

    @Test
    fun aFileIsPostedWithTheGivenTypeAndCommitted() {
        val result = post("--type", "application/xml", file("monitor.xml"))
        assertEquals(0, result.code, result.all)
        val call = posts().single()
        assertEquals(update, call.url)
        assertEquals("<add><doc><field name=\"id\">m1</field></doc></add>", call.body)
        assertEquals(listOf("$update?commit=true"), platform.calls.filter { it.method == "GET" }.map { it.url })
        assertContains(result.out, "Posting files to [base] url $update using content-type application/xml...")
        assertContains(result.out, "POSTing file monitor.xml to [base]")
        assertContains(result.out, "1 files indexed.")
        assertContains(result.out, "COMMITting Solr index changes to $update...")
        assertTrue(Regex("""Time spent: \d+:\d\d:\d\d\.\d\d\d""").containsMatchIn(result.out), result.out)
    }

    @Test
    fun withoutATypeTheHandlerFollowsTheFileEnding() {
        val result = post(file("monitor.xml"), file("books.json"), file("books.csv"), file("solr-word.pdf"))
        assertEquals(0, result.code, result.all)
        val pdf = file("solr-word.pdf").encodeURLParameter()
        assertEquals(
            listOf(update, "$update/json/docs", update, "$update/extract?resource.name=$pdf&literal.id=$pdf"),
            posts().map { it.url },
        )
        assertContains(result.out, "Entering auto mode. File endings considered are xml,json,jsonl,ndjson,csv,pdf")
        assertContains(result.out, "POSTing file books.json (application/json) to [base]/json/docs")
        assertContains(result.out, "4 files indexed.")
    }

    @Test
    fun jsonLinesGoToTheUpdateHandlerAsNdjson() {
        write("books.jsonl", "{\"id\":\"b1\"}\n{\"id\":\"b2\"}\n")
        write("films.ndjson", "{\"id\":\"f1\"}\n")
        val result = post(file("books.jsonl"), file("films.ndjson"))
        assertEquals(0, result.code, result.all)
        assertEquals(listOf(update, update), posts().map { it.url })
        assertContains(result.out, "POSTing file books.jsonl (application/x-ndjson) to [base]")
        assertContains(result.out, "POSTing file films.ndjson (application/x-ndjson) to [base]")
    }

    @Test
    fun solrFormatSendsJsonToTheUpdateHandler() {
        post("--format", file("books.json"))
        assertEquals(listOf(update), posts().map { it.url })
    }

    @Test
    fun aFileOfAnotherTypeIsSkipped() {
        val result = post(file("notes.md"))
        assertEquals(0, result.code, result.all)
        assertContains(result.err, "WARNING: Skipping ${file("notes.md")}, its file type is not in xml,json")
        assertContains(result.out, "0 files indexed.")
    }

    @Test
    fun aDirectoryIsCrawledToTheGivenDepth() {
        val result = post("--file-types", "xml", "--recursive", "1", dir.toString())
        assertEquals(0, result.code, result.all)
        assertEquals(2, posts().size, posts().joinToString { it.url })
        assertContains(result.out, "Entering recursive mode, max depth=1, delay=0s")
        assertContains(result.out, "Indexing directory $dir (1 files, depth=0)")
        assertContains(result.out, "2 files indexed.")
        assertFalse(result.out.contains(".hidden.xml"))
    }

    @Test
    fun withoutRecursionOnlyTheDirectoryItselfIsPosted() {
        post("--file-types", "xml,json", "--recursive", "0", dir.toString())
        assertEquals(2, posts().size)
    }

    @Test
    fun aGlobPostsTheMatchingFiles() {
        val result = post(Path(dir, "*.xml").toString())
        assertEquals(0, result.code, result.all)
        assertEquals(1, posts().size)
        assertContains(result.out, "1 files indexed.")
    }

    @Test
    fun aGlobWithoutMatchesWarns() {
        val result = post(Path(dir, "*.nope").toString())
        assertContains(result.err, "WARNING: No files or directories matching")
        post("--file-types", "json", Path(dir, "*.xml").toString()).also {
            assertContains(it.err, "have a file type in json")
        }
    }

    @Test
    fun aDryRunPostsNothing() {
        val result = post("--dry-run", "--file-types", "xml,json,csv", dir.toString())
        assertEquals(0, result.code, result.all)
        assertEquals(emptyList(), platform.calls.filter { it.url.startsWith(update) })
        assertContains(result.out, "DRY RUN of POSTing file monitor.xml (application/xml) to [base]")
        assertContains(result.out, "Dry run complete. 4 would have been indexed.")
        assertFalse(result.out.contains("files indexed."))
    }

    @Test
    fun skipCommitAndOptimize() {
        val result = post("--type", "application/xml", "--skip-commit", "--optimize", file("monitor.xml"))
        assertEquals(listOf("$update?optimize=true"), platform.calls.filter { it.method == "GET" }.map { it.url })
        assertContains(result.out, "Performing an OPTIMIZE to $update...")
        assertFalse(result.out.contains("COMMITting"))
    }

    @Test
    fun paramsArePassedThrough() {
        val result = post("--type", "application/xml", "--params", "f.x=1&bad&g=2", file("monitor.xml"))
        assertEquals("$update?f.x=1&g=2", posts().single().url)
        assertContains(result.err, "WARNING: Skipping param bad which is not on form key=value")
    }

    @Test
    fun argsArePostedOneByOne() {
        val result = post("--mode", "args", "--verbose", "{'delete': {'query': '*:*'}}", "{'commit': {}}")
        assertEquals(0, result.code, result.all)
        assertEquals(listOf("{'delete': {'query': '*:*'}}", "{'commit': {}}"), posts().map { it.body })
        assertTrue(posts().all { it.url == update })
        assertContains(result.out, "POSTing args to $update...")
        assertContains(result.out, "\"status\":0")
    }

    @Test
    fun responsesArePrintedOnlyWhenVerbose() {
        val result = post("--mode", "args", "{'commit': {}}")
        assertFalse(result.out.contains("\"status\":0"))
    }

    @Test
    fun stdinIsPostedWhole() {
        platform.stdin = "id,value\nROW1,0.47".encodeToByteArray()
        val result = post("--mode", "stdin", "--type", "text/csv")
        assertEquals(0, result.code, result.all)
        assertEquals("id,value\nROW1,0.47", posts().single().body)
        assertContains(result.out, "POSTing stdin to $update...")
    }

    @Test
    fun aFailedPostIsReportedTheOthersGoOnAndTheExitCodeIsOne() {
        platform.failWith = { call -> if (call.method == "POST" && call.url == update) HttpStatusCode.BadRequest else null }
        val result = post(file("monitor.xml"), file("books.json"))
        assertEquals(1, result.code, result.all)
        assertContains(result.err, "WARNING: Solr returned HTTP 400 for $update")
        assertEquals(2, posts().size)
    }

    @Test
    fun theCollectionIsRequired() {
        val result = runBlocking {
            val err = StringBuilder()
            val code = runCli(listOf("post", "x.xml"), env = emptyMap(), out = {}, err = { err.append(it) }, platform = platform)
            code to err.toString()
        }
        assertEquals(1, result.first)
        assertContains(result.second, "--name")
    }

    @Test
    fun webModeFollowsLinksOnTheSameHostAndHonoursRobotsTxt() {
        val html = """<html><head><link href="/style.css"/></head><body><a href="/page2">2</a> <a href='http://other/x'>x</a>""" +
            """ <a class="c" href="/private/p">p</a> <a href="img.png">i</a> <a href="mailto:a@b">m</a></body></html>"""
        val xhtml = html.replace("\"", "\\\"")
        platform.answer = { call ->
            when {
                call.url == "http://web/robots.txt" -> "User-agent: *\nDisallow: /private # keep out"
                call.url.startsWith("http://web") -> html
                "extractOnly=true" in call.url -> """{"responseHeader":{"status":0},"stream_1":"$xhtml","stream_1_metadata":[]}"""
                else -> """{"responseHeader":{"status":0}}"""
            }
        }
        platform.contentTypeOf = { call -> if (call.url.startsWith("http://web")) "text/html; charset=UTF-8" else null }
        val result = post("--mode", "web", "--delay", "0", "http://web/")
        assertEquals(0, result.code, result.all)
        val indexed = posts().filter { "extractOnly" !in it.url }.map { it.url }
        val id = { url: String -> url.encodeURLParameter() }
        assertEquals(
            listOf("http://web", "http://web/page2").map { "$update/extract?literal.id=${id(it)}&literal.url=${id(it)}" },
            indexed,
        )
        assertContains(result.out, "POSTed web resource http://web (depth: 0)")
        assertContains(result.out, "POSTed web resource http://web/page2 (depth: 1)")
        assertContains(result.out, "2 web pages indexed.")
        assertContains(result.err, "WARNING: The URL http://web/private/p is disallowed by robots.txt and will not be crawled.")
        assertContains(result.err, "WARNING: Never crawl an external web site faster than every 10 seconds")
        assertFalse(platform.calls.any { it.url.startsWith("http://other") }, platform.calls.joinToString { it.url })
        assertFalse(platform.calls.any { it.url.contains("page2/") || it.url.endsWith(".png") })
    }

    @Test
    fun webModeSkipsPagesOfOtherTypes() {
        platform.contentTypeOf = { call -> if (call.url.startsWith("http://web")) "image/svg+xml" else null }
        val result = post("--mode", "web", "--delay", "0", "http://web/a.svg")
        assertContains(result.err, "WARNING: Skipping URL with unsupported type image/svg+xml")
        assertContains(result.out, "0 web pages indexed.")
    }

    @Test
    fun webModeRefusesAType() {
        val result = post("--mode", "web", "--type", "text/html", "http://web/")
        assertEquals(1, result.code)
        assertContains(result.err, "Specifying content-type with \"--mode=web\" is not supported")
    }

    @Test
    fun anUnknownModeIsRefused() {
        val result = post("--mode", "ftp", "x")
        assertEquals(1, result.code)
        assertContains(result.err, "--mode")
    }
}
