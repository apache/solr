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
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import org.apache.solr.cli.runCli
import org.apache.solr.cli.testing.FakePlatformServices

class CollectionConfigCommandTest {

    private val platform = FakePlatformServices().apply {
        answer = { """{"responseHeader":{"status":0}}""" }
    }

    private class Result(val code: Int, val out: String, val err: String) {
        val all get() = out + err
    }

    private fun config(vararg args: String): Result = solr("config", "collection", *args)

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

    private fun sentJson(): JsonObject = Json.parseToJsonElement(platform.calls.single().body) as JsonObject

    @Test
    fun setPropertyIsTheDefaultAction() {
        val result = config("-c", "films", "--property", "updateHandler.autoCommit.maxDocs", "--value", "100", "-s", "http://h:8983")
        assertEquals(0, result.code, result.all)
        val call = platform.calls.single()
        assertEquals("POST", call.method)
        assertEquals("http://h:8983/solr/films/config", call.url)
        assertEquals("""{"set-property":{"updateHandler.autoCommit.maxDocs":"100"}}""", sentJson().toString())
        assertContains(result.out, "Successfully set-property updateHandler.autoCommit.maxDocs to 100")
    }

    @Test
    fun unsetPropertyNeedsNoValue() {
        val result = config("-c", "films", "--action", "unset-property", "--property", "updateHandler.autoCommit.maxDocs", "-s", "http://h:8983")
        assertEquals(0, result.code, result.all)
        assertEquals("""{"unset-property":"updateHandler.autoCommit.maxDocs"}""", sentJson().toString())
        assertContains(result.out, "Successfully unset-property updateHandler.autoCommit.maxDocs")
    }

    @Test
    fun setPropertyWithoutValueIsRefused() {
        val result = config("-c", "films", "--action", "set-property", "--property", "p", "-s", "http://h:8983")
        assertEquals(1, result.code)
        assertContains(result.err, "'value' is a required option.")
        assertEquals(emptyList(), platform.calls)
    }

    @Test
    fun withoutConnectionTheLocalSolrIsAssumed() {
        val result = config("-c", "films", "--property", "p", "--value", "1")
        assertEquals(0, result.code, result.all)
        assertContains(result.err, "assuming solr url is http://127.0.0.1:8999.")
        assertEquals("http://127.0.0.1:8999/solr/films/config", platform.calls.single().url)
    }

    @Test
    fun aFailedUpdateReportsSolrsAnswer() {
        platform.answer = { """{"responseHeader":{"status":400},"errorMessages":["no such property"]}""" }
        val result = config("-c", "films", "--property", "p", "--value", "1", "-s", "http://h:8983")
        assertEquals(1, result.code)
        assertContains(result.err, "Failed to set-property property")
        assertContains(result.err, "no such property")
    }

    @Test
    fun theFormOfEarlierVersionsStillWorksWithAWarning() {
        val result = solr("config", "-c", "films", "--property", "updateHandler.autoCommit.maxDocs", "--value", "100", "-s", "http://h:8983/solr")
        assertEquals(0, result.code, result.all)
        assertContains(result.err, "'solr config <options>' is deprecated and will be removed; use 'solr config collection <options>'.")
        assertEquals("http://h:8983/solr/films/config", platform.calls.single().url)
    }
}
