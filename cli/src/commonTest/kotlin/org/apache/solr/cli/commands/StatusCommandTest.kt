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

import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.int
import kotlinx.serialization.json.Json
import io.ktor.http.HttpStatusCode
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import kotlinx.coroutines.runBlocking
import kotlinx.io.files.Path
import kotlinx.io.files.SystemTemporaryDirectory
import org.apache.solr.cli.runCli
import org.apache.solr.cli.testing.FakePlatformServices

class StatusCommandTest {

    private val pidDir = Path(SystemTemporaryDirectory, "solr-cli-status-${Random.nextLong().toULong()}")
    private val platform = FakePlatformServices()

    private class Result(val code: Int, val out: String, val err: String) {
        val all get() = out + err
    }

    private val systemInfo = """
        {"mode":"solrcloud","zkHost":"127.0.0.1:9983","solr_home":"/var/solr/data",
         "lucene":{"solr-impl-version":"11.0.0"},
         "jvm":{"memory":{"used":"100 MB","total":"512 MB"},"jmx":{"startTime":"2026-12-07T10:00:00Z","upTimeMS":5000}}}
    """.trimIndent()

    init {
        platform.answer = { call ->
            when {
                call.url.endsWith("/admin/info/system") -> systemInfo
                call.url.endsWith("/api/cluster/nodes") -> """{"nodes":["127.0.0.1:8983_solr","127.0.0.1:8984_solr"]}"""
                call.url.endsWith("/api/collections") -> """{"collections":["films"]}"""
                else -> null
            }
        }
    }

    private fun status(vararg args: String): Result = runBlocking {
        val out = StringBuilder()
        val err = StringBuilder()
        val code = runCli(
            args = listOf("status") + args,
            env = mapOf("SOLR_PID_DIR" to pidDir.toString(), "SOLR_PORT" to "8983"),
            out = { out.append(it) },
            err = { err.append(it) },
            platform = platform,
        )
        Result(code, out.toString(), err.toString())
    }

    @Test
    fun listsEveryRunningNodeWithItsStatus() {
        platform.processes.solr(200, 8984)
        platform.processes.solr(100, 8983)
        val result = status()

        assertEquals(0, result.code, result.all)
        val first = result.out.indexOf("Solr process 100 running on port 8983")
        val second = result.out.indexOf("Solr process 200 running on port 8984")
        assertTrue(first in 0 until second, result.out)
        assertContains(result.out, "\"solr_home\": \"/var/solr/data\"")
        assertContains(result.out, "\"version\": \"11.0.0\"")
        assertContains(result.out, "\"memory\": \"100 MB of 512 MB\"")
        assertContains(result.out, "\"liveNodes\": \"2\"")
        assertContains(result.out, "\"collections\": \"1\"")
        assertContains(result.out, "\"ZooKeeper\": \"127.0.0.1:9983\"")
    }

    @Test
    fun jsonListsTheNodesWithTheirStatus() {
        platform.processes.solr(100, 8983)
        val result = status("--output", "json")
        assertEquals(0, result.code, result.all)
        val node = Json.parseToJsonElement(result.out).jsonArray.single().jsonObject
        assertEquals(100, node["pid"]!!.jsonPrimitive.int)
        assertEquals(8983, node["port"]!!.jsonPrimitive.int)
        assertEquals("11.0.0", node["status"]!!.jsonObject["version"]!!.jsonPrimitive.content)
        assertEquals("[]", status("--output", "json", "-p", "8985").out.trim())
    }

    @Test
    fun noRunningNodeIsReported() {
        val result = status()
        assertEquals(0, result.code, result.all)
        assertContains(result.out, "No Solr nodes are running.")
    }

    @Test
    fun shortFormatPrintsOnlyUrls() {
        platform.processes.solr(100, 8983)
        val result = status("--short")
        assertEquals("http://127.0.0.1:8983/solr", result.out.trim())
    }

    @Test
    fun portSelectsOneNode() {
        platform.processes.solr(100, 8983)
        platform.processes.solr(200, 8984)
        val result = status("--port", "8984")
        assertEquals(0, result.code, result.all)
        assertContains(result.out, "running on port 8984")
        assertFalse("port 8983" in result.out, result.out)
    }

    @Test
    fun portWithoutNodeFails() {
        val result = status("-p", "8985")
        assertEquals(1, result.code)
        assertContains(result.err, "Could not find a running Solr on port 8985")
    }

    @Test
    fun solrUrlPrintsTheStatusOfThatSolr() {
        val result = status("--solr-url", "http://remote:8983")
        assertEquals(0, result.code, result.all)
        assertContains(result.out, "\"solr_home\": \"/var/solr/data\"")
        assertContains(platform.requests, "http://remote:8983/solr/admin/info/system")
    }

    @Test
    fun anOfflineSolrUrlFails() {
        platform.unreachable = { true }
        val result = status("--solr-url", "http://invalidhost:8983")
        assertEquals(1, result.code)
        assertContains(result.err, "Solr at http://invalidhost:8983 not online.")
    }

    @Test
    fun aSolrThatWantsCredentialsSaysSoInsteadOfNotOnline() {
        platform.failWith = { HttpStatusCode.Unauthorized }
        val result = status("--solr-url", "http://remote:8983")
        assertEquals(1, result.code)
        assertContains(result.err, "HTTP 401")
        assertContains(result.err, "--credentials")
        assertFalse("not online" in result.err, result.err)
    }

    @Test
    fun aSolrThatRefusesTheUserSaysSo() {
        platform.failWith = { HttpStatusCode.Forbidden }
        val result = status("--solr-url", "http://remote:8983")
        assertEquals(1, result.code)
        assertContains(result.err, "HTTP 403")
    }

    @Test
    fun maxWaitSecsWaitsForTheSolrAtTheUrl() {
        var attempts = 0
        platform.unreachable = { attempts++ < 2 }
        val result = status("--solr-url", "http://remote:8983", "--max-wait-secs", "10")
        assertEquals(0, result.code, result.all)
        assertContains(result.out, "Waiting up to 10 seconds to see Solr running on port 8983")
        assertContains(result.out, "Started Solr server on port 8983. Happy searching!")
    }

    @Test
    fun maxWaitSecsCountsANodeThatWantsCredentialsAsUp() {
        platform.failWith = { HttpStatusCode.Unauthorized }
        assertEquals(0, status("--solr-url", "http://remote:8983", "--max-wait-secs", "2").code)
    }

    @Test
    fun maxWaitSecsFailsWhenSolrStaysAway() {
        platform.unreachable = { true }
        val result = status("--solr-url", "http://remote:8983", "--max-wait-secs", "1")
        assertEquals(1, result.code)
        assertContains(result.err, "Solr at http://remote:8983 did not come online within 1 seconds!")
    }

    @Test
    fun portAndSolrUrlAreMutuallyExclusive() {
        val result = status("--port", "8983", "--solr-url", "http://localhost:8983")
        assertEquals(1, result.code)
        assertContains(result.err, "--solr-url and --port are mutually exclusive")
    }

    @Test
    fun aUserManagedSolrHasNoCloudSection() {
        platform.answer = { """{"mode":"std","solr_home":"/s"}""" }
        val result = status("--solr-url", "http://h:8983")
        assertEquals(0, result.code, result.all)
        assertFalse("ZooKeeper" in result.out, result.out)
    }
}
