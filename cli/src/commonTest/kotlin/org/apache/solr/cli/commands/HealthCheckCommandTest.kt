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
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.apache.solr.cli.runCli
import org.apache.solr.cli.testing.FakePlatformServices

class HealthCheckCommandTest {

    private val platform = FakePlatformServices()
    private var mode = "solrcloud"
    private val liveNodes = mutableListOf("h1:8983_solr", "h2:8983_solr")
    private var secondReplicaIsLeader = false
    private var secondBaseUrl: String? = null

    private class Result(val code: Int, val out: String, val err: String) {
        val all get() = out + err
    }

    private fun replica(core: String, node: String, leader: Boolean, baseUrl: String? = null) = """
        {"core":"$core","node_name":"$node","base_url":"${baseUrl ?: "http://${node.substringBefore('_')}/solr"}",
         "state":"active","type":"NRT"${if (leader) ""","leader":"true"""" else ""}}
    """.trimIndent()

    private fun clusterStatus() = """
        {"cluster":{"collections":{"films":{"shards":{"shard1":{"state":"active","replicas":{
          "core_node2":${replica("films_shard1_replica_n1", "h1:8983_solr", leader = !secondReplicaIsLeader)},
          "core_node4":${replica("films_shard1_replica_n3", "h2:8983_solr", leader = secondReplicaIsLeader, baseUrl = secondBaseUrl)}
        }}}}},"live_nodes":[${liveNodes.joinToString(",") { "\"$it\"" }}]}}
    """.trimIndent()

    init {
        platform.answer = { call ->
            val url = call.url
            when {
                url.endsWith("/solr/admin/info/system") -> """
                    {"mode":"$mode","jvm":{"memory":{"used":"10 MB","total":"100 MB"},"jmx":{"upTimeMS":90061000}}}
                """.trimIndent()
                "/admin/collections?" in url -> clusterStatus()
                "/select?" in url -> """{"response":{"numFound":42,"docs":[]}}"""
                else -> "{}"
            }
        }
    }

    private fun healthcheck(vararg args: String): Result = runBlocking {
        val out = StringBuilder()
        val err = StringBuilder()
        val code = runCli(
            args = listOf("healthcheck") + args,
            env = mapOf("SOLR_PORT" to "8999"),
            out = { out.append(it) },
            err = { err.append(it) },
            platform = platform,
        )
        Result(code, out.toString(), err.toString())
    }

    private fun report(result: Result): JsonObject {
        assertEquals(0, result.code, result.all)
        return Json.parseToJsonElement(result.out).jsonObject
    }

    private fun JsonObject.shard() = this["shards"]!!.jsonArray.single().jsonObject

    private fun JsonObject.replicas() = shard()["replicas"]!!.jsonArray.map { it.jsonObject }

    @Test
    fun aHealthyCollectionIsReportedInTheShapeOfTheOldTool() {
        val expected = Json.parseToJsonElement(
            """
            {
              "collection": "films",
              "status": "healthy",
              "numDocs": 42,
              "numShards": 1,
              "shards": [
                {
                  "shard": "shard1",
                  "status": "healthy",
                  "replicas": [
                    {
                      "name": "core_node2",
                      "url": "http://h1:8983/solr/films_shard1_replica_n1",
                      "numDocs": 42,
                      "status": "active",
                      "uptime": "1 days, 1 hours, 1 minutes, 1 seconds",
                      "memory": "10 MB of 100 MB",
                      "leader": true
                    },
                    {
                      "name": "core_node4",
                      "url": "http://h2:8983/solr/films_shard1_replica_n3",
                      "numDocs": 42,
                      "status": "active",
                      "uptime": "1 days, 1 hours, 1 minutes, 1 seconds",
                      "memory": "10 MB of 100 MB"
                    }
                  ]
                }
              ]
            }
            """.trimIndent(),
        )
        assertEquals(expected, report(healthcheck("-c", "films", "-s", "http://h1:8983")))
    }

    @Test
    fun theReplicasAreQueriedWithoutDistribution() {
        healthcheck("-c", "films", "-s", "http://h1:8983")
        val urls = platform.calls.map { it.url }
        assertContains(urls, "http://h1:8983/solr/films/select?q=*:*&rows=0")
        assertContains(urls, "http://h1:8983/solr/films_shard1_replica_n1/select?q=*:*&rows=0&distrib=false")
        assertContains(urls, "http://h2:8983/solr/films_shard1_replica_n3/select?q=*:*&rows=0&distrib=false")
    }

    @Test
    fun aReplicaOnADeadNodeIsDownAndItsShardDegraded() {
        liveNodes -= "h2:8983_solr"
        val report = report(healthcheck("-c", "films", "-s", "http://h1:8983"))
        assertEquals("degraded", report["status"]!!.jsonPrimitive.content)
        assertEquals("degraded", report.shard()["status"]!!.jsonPrimitive.content)
        val down = report.replicas()[1]
        assertEquals("down", down["status"]!!.jsonPrimitive.content)
        assertEquals(-1, down["numDocs"]!!.jsonPrimitive.content.toInt())
        assertEquals(null, down["uptime"])
    }

    @Test
    fun anUnreachableReplicaIsDown() {
        platform.unreachable = { it.url.startsWith("http://h2:8983/") }
        val report = report(healthcheck("-c", "films", "-s", "http://h1:8983"))
        assertEquals("down", report.replicas()[1]["status"]!!.jsonPrimitive.content)
    }

    @Test
    fun aShardWhoseLeaderIsDownIsDegraded() {
        secondReplicaIsLeader = true
        liveNodes -= "h2:8983_solr"
        val report = report(healthcheck("-c", "films", "-s", "http://h1:8983"))
        assertEquals("degraded", report["status"]!!.jsonPrimitive.content)
        assertEquals("degraded", report.shard()["status"]!!.jsonPrimitive.content)
    }

    @Test
    fun aShardWithoutLeaderIsReportedSo() {
        platform.answer.let { answer ->
            platform.answer = { call -> if ("/admin/collections?" in call.url) clusterStatus().replace(""","leader":"true"""", "") else answer(call) }
        }
        val report = report(healthcheck("-c", "films", "-s", "http://h1:8983"))
        assertEquals("no_leader", report.shard()["status"]!!.jsonPrimitive.content)
        assertEquals("degraded", report["status"]!!.jsonPrimitive.content)
    }

    @Test
    fun aReplicaWhoseBaseUrlIsNotOnItsNodeIsNotAsked() {
        secondBaseUrl = "http://elsewhere:80/solr"
        val report = report(healthcheck("-c", "films", "-s", "http://h1:8983"))
        assertEquals(emptyList(), platform.calls.filter { "elsewhere" in it.url }.map { it.url })
        val status = report.replicas()[1]["status"]!!.jsonPrimitive.content
        assertContains(status, "error")
    }

    @Test
    fun theCollectionNameIsEncoded() {
        healthcheck("-c", "a&b", "-s", "http://h1:8983")
        val clusterStatus = platform.calls.single { "/admin/collections?" in it.url }.url
        assertContains(clusterStatus, "collection=a%26b")
    }

    @Test
    fun aMissingCollectionIsReported() {
        platform.failWith = { if ("/admin/collections?" in it.url) HttpStatusCode.BadRequest else null }
        val result = healthcheck("-c", "films", "-s", "http://h1:8983")
        assertEquals(1, result.code)
        assertContains(result.err, "Collection films not found!")
    }

    @Test
    fun aUserManagedNodeIsRefused() {
        mode = "std"
        val result = healthcheck("-c", "films", "-s", "http://h1:8983")
        assertEquals(1, result.code)
        assertContains(result.err, "Healthcheck tool only works in Solr Cloud mode.")
    }

    @Test
    fun withoutConnectionTheLocalSolrIsAsked() {
        report(healthcheck("-c", "films"))
        assertEquals("http://127.0.0.1:8999/solr/admin/info/system", platform.calls.first().url)
    }
}
