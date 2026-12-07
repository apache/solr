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
import io.ktor.http.decodeURLQueryComponent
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
import org.apache.solr.cli.runCli
import org.apache.solr.cli.stream.readExpression
import org.apache.solr.cli.testing.FakePlatformServices

class StreamCommandTest {

    private val dir = Path(SystemTemporaryDirectory, "solr-cli-stream-${Random.nextLong().toULong()}")
    private val platform = FakePlatformServices()
    private val search = """search(techproducts, q="name:memory", fl="name,price", sort="price desc")"""

    private class Result(val code: Int, val out: String, val err: String) {
        val all get() = out + err
        val lines get() = out.lines().filter { it.isNotEmpty() }
    }

    init {
        platform.answer = { call ->
            if (call.url.endsWith("/stream")) {
                """{"result-set":{"docs":[
                  {"price":185.0,"name":"CORSAIR  XMS 2GB","cat":["electronics","memory"]},
                  {"price":74.99,"name":"CORSAIR ValueSelect"},
                  {"EOF":true,"RESPONSE_TIME":3}]}}"""
            } else {
                null
            }
        }
    }

    @AfterTest
    fun cleanup() {
        if (SystemFileSystem.exists(dir)) {
            SystemFileSystem.list(dir).forEach { SystemFileSystem.delete(it) }
            SystemFileSystem.delete(dir)
        }
    }

    private fun stream(vararg args: String): Result = runBlocking {
        val out = StringBuilder()
        val err = StringBuilder()
        val code = runCli(
            args = listOf("stream") + args,
            env = emptyMap(),
            out = { out.append(it) },
            err = { err.append(it) },
            platform = platform,
        )
        Result(code, out.toString(), err.toString())
    }

    @Test
    fun remoteExecutionPostsTheExpressionToTheCollection() {
        val result = stream("-c", "techproducts", "-s", "http://h:8983", "--header", search)
        assertEquals(0, result.code, result.all)
        val call = platform.calls.single { it.method == "POST" }
        assertEquals("http://h:8983/solr/techproducts/stream", call.url)
        assertEquals("expr=$search", call.body.decodeURLQueryComponent(plusIsSpace = true))
        assertEquals(
            listOf("cat   name   price", "electronics|memory   CORSAIR  XMS 2GB   185.0", "   CORSAIR ValueSelect   74.99"),
            result.lines,
        )
    }

    @Test
    fun fieldsDelimitersAndNoHeader() {
        val result = stream("-c", "techproducts", "-s", "http://h:8983", "--fields", "name, cat", "--delimiter", ",", "--array-delimiter", ";", search)
        assertEquals(0, result.code, result.all)
        assertEquals(listOf("CORSAIR  XMS 2GB,electronics;memory", "CORSAIR ValueSelect,"), result.lines)
    }

    @Test
    fun anExceptionTupleFailsTheCommand() {
        platform.answer = { """{"result-set":{"docs":[{"EXCEPTION":"Invalid stream expression foo","EOF":true}]}}""" }
        val result = stream("-c", "techproducts", "-s", "http://h:8983", "foo()")
        assertEquals(1, result.code, result.all)
        assertContains(result.err, "Invalid stream expression foo")
    }

    @Test
    fun remoteExecutionNeedsACollectionAndNoStdin() {
        assertContains(stream("-s", "http://h:8983", search).err, "You must provide --name COLLECTION with --execution remote")
        assertContains(stream("-c", "x", "-s", "http://h:8983", "stdin()").err, "The stdin() expression is only usable with --execution local")
        assertTrue(platform.calls.none { it.method == "POST" })
    }

    @Test
    fun localExecutionRunsInTheCliWithTheGivenConnection() {
        platform.localTuples = listOf(mapOf("line" to "a,b", "file" to "cat"), mapOf("line" to "c", "file" to "cat"))
        val result = stream("--execution", "local", "-z", "zk1:2181/solr", "--credentials", "u:p", "--header", "stdin()")
        assertEquals(0, result.code, result.all)
        assertEquals(listOf(Triple<String, String, String?>("stdin()", "zk1:2181/solr", "u:p")), platform.localRuns)
        assertEquals(listOf("file   line", "cat   a,b", "cat   c"), result.lines)
    }

    @Test
    fun localExecutionAsksTheSolrForItsZooKeeper() {
        platform.answer = { call -> if (call.url.endsWith("/admin/info/system")) """{"zkHost":"zk9:2181"}""" else null }
        val result = stream("--execution", "local", "-s", "http://h:8983", "stdin()")
        assertEquals(0, result.code, result.all)
        assertEquals("zk9:2181", platform.localRuns.single().second)
    }

    @Test
    fun localExecutionWithoutSolrCloudUsesTheSolrUrl() {
        platform.answer = { call -> if (call.url.endsWith("/admin/info/system")) """{"mode":"std"}""" else null }
        val result = stream("--execution", "local", "-s", "http://h:8983", "stdin()")
        assertEquals(0, result.code, result.all)
        assertEquals("http://h:8983/solr", platform.localRuns.single().second)
    }

    @Test
    fun localExecutionStopsWhenSolrRefusesTheCredentials() {
        platform.failWith = { call -> if (call.url.endsWith("/admin/info/system")) HttpStatusCode.Unauthorized else null }
        val result = stream("--execution", "local", "-s", "http://h:8983", "stdin()")
        assertEquals(1, result.code, result.all)
        assertTrue(platform.localRuns.isEmpty())
        assertContains(result.err, "http://h:8983/solr/admin/info/system")
    }

    @Test
    fun anExpressionFileHasItsCommentsRemovedAndArgumentsSubstituted() {
        SystemFileSystem.createDirectories(dir)
        val file = Path(dir, "search.EXPR")
        SystemFileSystem.sink(file).buffered().use {
            it.writeString("/* the\nsearch */\n# hash\n// slashes\nsearch(techproducts,\n q=\"name:$1\",\n sort=\"price $2\")\n")
        }
        val result = stream("-c", "techproducts", "-s", "http://h:8983", file.toString(), "apple", "asc")
        assertEquals(0, result.code, result.all)
        val body = platform.calls.single { it.method == "POST" }.body.decodeURLQueryComponent(plusIsSpace = true)
        assertEquals("expr=search(techproducts, q=\"name:apple\", sort=\"price asc\")", body)
    }

    @Test
    fun readExpressionJoinsLinesAndSubstitutesFromOne() {
        assertEquals("a(x)b(y)", readExpression("a($1)\n\nb($2)", listOf("x", "y")))
        assertEquals("keep", readExpression("/* c\n still c */\nkeep", emptyList()))
    }

    @Test
    fun anExpressionIsRequired() {
        val result = stream("-c", "x")
        assertEquals(1, result.code)
        assertContains(result.err, "expr")
    }
}
