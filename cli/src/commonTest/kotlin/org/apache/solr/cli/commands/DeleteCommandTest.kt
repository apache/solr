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
import kotlinx.coroutines.runBlocking
import org.apache.solr.cli.runCli
import org.apache.solr.cli.testing.FakePlatformServices

class DeleteCommandTest {

    private val platform = FakePlatformServices()
    private var mode = "solrcloud"

    private class Result(val code: Int, val out: String, val err: String) {
        val all get() = out + err
    }

    init {
        platform.answer = { call ->
            val path = call.url.substringAfter("://").substringAfter('/').substringBefore('?')
            when {
                path == "solr/admin/info/system" -> """{"mode":"$mode"}"""
                path == "api/collections/films" && call.method == "GET" -> """{"name":"films","properties":{"configName":"films_conf"}}"""
                else -> "{}"
            }
        }
    }

    private fun delete(vararg args: String): Result = runBlocking {
        val out = StringBuilder()
        val err = StringBuilder()
        val code = runCli(
            args = listOf("delete") + args,
            env = mapOf("SOLR_PORT" to "8999"),
            out = { out.append(it) },
            err = { err.append(it) },
            platform = platform,
        )
        Result(code, out.toString(), err.toString())
    }

    private fun calls(method: String) = platform.calls.filter { it.method == method }.map { it.url }

    @Test
    fun aCollectionIsDeletedAndItsConfigsetKept() {
        val result = delete("-c", "films", "-s", "http://h:8983")
        assertEquals(0, result.code, result.all)
        assertEquals(listOf("http://h:8983/api/collections/films"), calls("DELETE"))
        assertContains(result.out, "Deleted collection 'films'")
    }

    @Test
    fun deleteConfigAlsoDeletesTheCollectionsConfigset() {
        val result = delete("-c", "films", "--delete-config", "-s", "http://h:8983")
        assertEquals(0, result.code, result.all)
        assertEquals(
            listOf("http://h:8983/api/collections/films", "http://h:8983/api/configsets/films_conf"),
            calls("DELETE"),
        )
    }

    @Test
    fun aConfigsetStillInUseIsOnlyWarnedAbout() {
        platform.failWith = { if (it.method == "DELETE" && "/configsets/" in it.url) HttpStatusCode.BadRequest else null }
        val result = delete("-c", "films", "--delete-config", "-s", "http://h:8983")
        assertEquals(0, result.code, result.all)
        assertContains(result.all, "configset films_conf was not deleted")
        assertContains(result.out, "Deleted collection 'films'")
    }

    @Test
    fun aMissingCollectionIsReported() {
        platform.failWith = { if (it.url.endsWith("/api/collections/films")) HttpStatusCode.NotFound else null }
        val result = delete("-c", "films", "-s", "http://h:8983")
        assertEquals(1, result.code)
        assertContains(result.err, "Collection films not found!")
        assertEquals(emptyList(), calls("DELETE"))
    }

    @Test
    fun withoutConnectionTheLocalSolrIsAssumed() {
        val result = delete("-c", "films")
        assertEquals(0, result.code, result.all)
        assertContains(result.err, "assuming solr url is http://127.0.0.1:8999.")
    }

    @Test
    fun aCoreIsUnloadedWithItsData() {
        mode = "std"
        val result = delete("-c", "films", "-s", "http://h:8983")
        assertEquals(0, result.code, result.all)
        assertEquals(listOf("http://h:8983/api/cores/films/unload"), calls("POST"))
        assertContains(result.out, "Deleted core 'films'")
    }

    @Test
    fun atATerminalDeleteAsksFirst() {
        platform.interactive = true
        platform.lines += "n"
        val refused = delete("-c", "films", "--delete-config", "-s", "http://h:8983")
        assertEquals(1, refused.code, refused.all)
        assertContains(refused.out, "Delete collection 'films' and all its data, and its configset 'films_conf' if unused? [y/N] ")
        assertContains(refused.err, "Aborted; nothing was changed.")
        assertEquals(emptyList(), calls("DELETE"))

        platform.lines += "y"
        assertEquals(0, delete("-c", "films", "-s", "http://h:8983").code)
        assertEquals(listOf("http://h:8983/api/collections/films"), calls("DELETE"))
    }

    @Test
    fun yesAndScriptsAreNotAsked() {
        platform.interactive = true
        val result = delete("-c", "films", "--yes", "-s", "http://h:8983")
        assertEquals(0, result.code, result.all)
        assertFalse("[y/N]" in result.out)
        platform.interactive = false
        assertEquals(0, delete("-c", "films", "-s", "http://h:8983").code)
        assertEquals(2, calls("DELETE").size)
    }
}
