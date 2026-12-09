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

package org.apache.solr.cli.watch

import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.apache.solr.cli.runCli
import org.apache.solr.cli.testing.FakePlatformServices

class ClusterWatchTest {

    private val node1 = NodeView("h1:8983_solr", "http://h1:8983/solr", true, "11.0.0", "100 MB", "512 MB", 1000)
    private val node2 = NodeView("h2:8983_solr", "http://h2:8983/solr", true, "11.0.0", "90 MB", "512 MB", 50)
    private fun replica(name: String, node: String, state: String, leader: Boolean = false) = ReplicaView("films", "shard1", name, node, state, leader)

    @Test
    fun theViewShowsNodesReplicasAndRates() {
        val before = ClusterSnapshot(0, true, listOf(node1, node2), listOf(replica("core_node1", node1.name, "active", true), replica("core_node2", node2.name, "active")))
        val after = ClusterSnapshot(2000, true, listOf(node1.copy(requests = 1010), node2.copy(live = false, heapUsed = null)), listOf(replica("core_node1", node1.name, "active", true), replica("core_node2", node2.name, "recovering")))
        val text = renderSnapshot(after, before, "Solr cluster at http://h1:8983/solr")
        assertContains(text, "Solr cluster at http://h1:8983/solr · 1970-01-01 00:00:02 UTC")
        assertContains(text, "h1:8983_solr  live   11.0.0   100 MB / 512 MB  5.0")
        assertContains(text, "h2:8983_solr  DOWN")
        assertContains(text, "films       shard1  core_node1 *  h1:8983_solr  active")
        assertContains(text, "core_node2    h2:8983_solr  RECOVERING  (was active)")
        assertContains(text, "2 node(s), 1 live · 1 collection(s) · 2 replica(s): 1 active, 1 recovering")
        assertFalse(after.healthy())
        assertTrue(before.healthy())
    }

    @Test
    fun coloursOnlyAtATerminal() {
        val down = ClusterSnapshot(0, true, listOf(node1.copy(live = false)), emptyList())
        assertContains(renderSnapshot(down, null, "t", Colors(true)), "\u001b[31mDOWN\u001b[0m")
        assertFalse('\u001b' in renderSnapshot(down, null, "t", Colors(false)))
    }

    @Test
    fun prometheusSamplesAreSummed() {
        val text = "# HELP solr_core_requests_total x\nsolr_core_requests_total{core=\"a\"} 10.0\nsolr_core_requests_total{core=\"b\"} 5\nsolr_core_requests_errors_total 3\n"
        assertEquals(15, sumMetric(text, "solr_core_requests_total"))
        assertEquals(null, sumMetric("", "solr_core_requests_total"))
        assertEquals("https://h:8984/solr", nodeUrl("h:8984_solr", "https"))
    }

    private val platform = FakePlatformServices().apply {
        answer = { call ->
            when {
                "action=CLUSTERSTATUS" in call.url -> """{"cluster":{"live_nodes":["h:8983_solr"],"collections":{"films":{"shards":{"shard1":{"replicas":{
                    "core_node1":{"node_name":"h:8983_solr","state":"active","leader":"true"},
                    "core_node2":{"node_name":"g:8983_solr","state":"down"}}}}}}}}"""
                call.url.endsWith("/admin/info/system") -> """{"mode":"solrcloud","lucene":{"solr-impl-version":"11.0.0"},"jvm":{"memory":{"used":"1 MB","max":"2 MB"}}}"""
                "/admin/metrics" in call.url -> "solr_core_requests_total{core=\"a\"} 7\n"
                else -> null
            }
        }
    }

    private fun solr(vararg args: String): Pair<Int, String> = runBlocking {
        val out = StringBuilder()
        val code = runCli(args.toList(), env = emptyMap(), out = { out.append(it) }, err = { out.append(it) }, platform = platform)
        code to out.toString()
    }

    @Test
    fun withoutATerminalEveryRefreshIsAJsonLine() {
        val (code, out) = solr("status", "--watch", "--count", "2", "--interval", "0.1", "--solr-url", "http://h:8983")
        assertEquals(0, code, out)
        val lines = out.trim().lines()
        assertEquals(2, lines.size, out)
        val snapshot = Json.parseToJsonElement(lines.first()).jsonObject
        assertEquals(listOf("g:8983_solr", "h:8983_solr"), snapshot["nodes"]!!.jsonArray.map { it.jsonObject["name"]!!.jsonPrimitive.content })
        assertEquals("7", snapshot["nodes"]!!.jsonArray[1].jsonObject["requests"]!!.jsonPrimitive.content)
    }

    @Test
    fun atATerminalTheScreenIsRedrawn() {
        platform.interactive = true
        val (code, out) = solr("healthcheck", "-c", "films", "--watch", "--count", "1", "--solr-url", "http://h:8983")
        assertEquals(0, code, out)
        assertTrue(out.startsWith("\u001b[H\u001b[2J"), out)
        assertContains(out, "Solr collection films at http://h:8983/solr, every 2 s")
        assertContains(out, "DOWN")
        assertTrue(platform.calls.any { "collection=films" in it.url })
    }
}
