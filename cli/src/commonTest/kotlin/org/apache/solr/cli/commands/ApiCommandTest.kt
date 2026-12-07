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
import kotlinx.coroutines.runBlocking
import org.apache.solr.cli.runCli
import org.apache.solr.cli.testing.FakePlatformServices

class ApiCommandTest {

    private val platform = FakePlatformServices()

    private class Result(val code: Int, val out: String, val err: String) {
        val all get() = out + err
    }

    private fun api(vararg args: String): Result = runBlocking {
        val out = StringBuilder()
        val err = StringBuilder()
        val code = runCli(
            args = listOf("api") + args,
            env = emptyMap(),
            out = { out.append(it) },
            err = { err.append(it) },
            platform = platform,
        )
        Result(code, out.toString(), err.toString())
    }

    @Test
    fun getsTheUrlAndPrintsTheAnswerAsIs() {
        platform.answer = { """{"response":{"numFound":0}}""" }
        val result = api("--solr-url", "http://h:8983/solr/films/select?q=*:*")
        assertEquals(0, result.code, result.all)
        assertEquals(listOf("http://h:8983/solr/films/select?q=*:*"), platform.requests)
        assertContains(result.out, "\"numFound\": 0")
    }

    @Test
    fun anErrorAnswerFailsTheCommand() {
        platform.solrStatus = HttpStatusCode.NotFound
        val result = api("--solr-url", "http://h:8983/solr/nope/select")
        assertEquals(1, result.code)
        assertContains(result.err, "404")
    }
}
