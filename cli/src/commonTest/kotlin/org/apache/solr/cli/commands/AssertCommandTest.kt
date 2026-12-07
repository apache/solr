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
import kotlinx.io.files.SystemTemporaryDirectory
import org.apache.solr.cli.runCli
import org.apache.solr.cli.testing.FakePlatformServices

class AssertCommandTest {

    private val platform = FakePlatformServices()

    private class Result(val code: Int, val out: String, val err: String) {
        val all get() = out + err
    }

    private fun mode(mode: String) {
        platform.answer = { """{"mode":"$mode"}""" }
    }

    private fun assert(vararg args: String): Result = runBlocking {
        val out = StringBuilder()
        val err = StringBuilder()
        val code = runCli(
            args = listOf("assert") + args,
            env = emptyMap(),
            out = { out.append(it) },
            err = { err.append(it) },
            platform = platform,
        )
        Result(code, out.toString(), err.toString())
    }

    @Test
    fun startedPassesWhenSolrAnswers() {
        val result = assert("--started", "http://h:8983")
        assertEquals(0, result.code, result.all)
        assertContains(platform.requests, "http://h:8983/solr/admin/info/system")
    }

    @Test
    fun startedFailsWhenSolrDoesNotAnswer() {
        platform.unreachable = { true }
        val result = assert("--started", "http://h:8983", "--timeout", "0")
        assertEquals(1, result.code)
        assertContains(result.err, "Solr is not running on url http://h:8983/solr after 0 seconds")
    }

    @Test
    fun aSolrThatAsksForCredentialsCountsAsStarted() {
        platform.solrStatus = HttpStatusCode.Unauthorized
        assertEquals(0, assert("--started", "http://h:8983").code)
    }

    @Test
    fun notStartedPassesWhenNothingAnswers() {
        platform.unreachable = { true }
        assertEquals(0, assert("--not-started", "http://h:8983").code)
    }

    @Test
    fun notStartedFailsWhileSolrStillAnswers() {
        val result = assert("--not-started", "http://h:8983", "--timeout", "0")
        assertEquals(1, result.code)
        assertContains(result.err, "Solr is still running at http://h:8983/solr after 0 seconds")
    }

    @Test
    fun cloudFailsOnAUserManagedSolr() {
        mode("std")
        val result = assert("--cloud", "http://h:8983")
        assertEquals(1, result.code)
        assertContains(result.err, "Solr is not running in cloud mode on http://h:8983/solr")
    }

    @Test
    fun notCloudFailsOnACloudSolr() {
        mode("solrcloud")
        val result = assert("--not-cloud", "http://h:8983/solr")
        assertEquals(1, result.code)
        assertContains(result.err, "Solr is not running in standalone mode on http://h:8983/solr")
    }

    @Test
    fun notCloudPassesOnAUserManagedSolr() {
        mode("std")
        assertEquals(0, assert("--not-cloud", "http://h:8983/solr").code)
    }

    @Test
    fun exitCodeCountsFailuresWithoutAMessage() {
        mode("std")
        val result = assert("--cloud", "http://h:8983", "--exit-code")
        assertEquals(1, result.code)
        assertFalse("cloud mode" in result.all, result.all)
    }

    @Test
    fun messageReplacesTheAssertionMessage() {
        mode("std")
        val result = assert("--cloud", "http://h:8983", "--message", "Use SolrCloud!")
        assertContains(result.err, "Use SolrCloud!")
        assertFalse("cloud mode on" in result.err, result.err)
    }

    @Test
    fun existsChecksADirectory() {
        assertEquals(0, assert("--exists", SystemTemporaryDirectory.toString()).code)
        val missing = assert("--exists", "$SystemTemporaryDirectory/no-such-dir-for-solr-cli")
        assertEquals(1, missing.code)
        assertContains(missing.err, "does not exist.")
    }

    @Test
    fun rootAssertionsUseThePrivilegeCheck() {
        platform.elevated = true
        assertEquals(0, assert("--root").code)
        assertContains(assert("--not-root").err, "Not allowed to run as root user")
    }
}
