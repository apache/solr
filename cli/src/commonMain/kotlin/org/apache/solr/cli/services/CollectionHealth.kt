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

package org.apache.solr.cli.services

import com.github.ajalt.clikt.core.CliktError
import io.ktor.http.Url
import io.ktor.http.encodeURLParameter
import kotlin.math.roundToLong
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.longOrNull
import kotlinx.serialization.json.put
import kotlinx.serialization.json.putJsonArray
import org.apache.solr.cli.http.SolrApiError
import org.apache.solr.cli.http.SolrApiException
import org.apache.solr.cli.http.SolrHttpClient
import org.apache.solr.cli.utils.SolrJson

/** Health of a shard, from the states of its replicas. */
internal enum class ShardState { healthy, degraded, down, no_leader }

/**
 * Builds the health report of a SolrCloud collection: its document count and, for every replica,
 * whether its node is live, how many documents it holds and how its node is doing.
 */
internal class CollectionHealth(private val client: SolrHttpClient) {

    private class Replica(
        val name: String,
        val url: String,
        val status: String,
        val numDocs: Long,
        val leader: Boolean,
        val uptime: String? = null,
        val memory: String? = null,
    ) {
        fun toJson() = buildJsonObject {
            put("name", name)
            put("url", url)
            put("numDocs", numDocs)
            put("status", status)
            uptime?.let { put("uptime", it) }
            memory?.let { put("memory", it) }
            if (leader) put("leader", true)
        }
    }

    /** The report of [collection], asking the Solr at [baseUrl] (such as `http://h:8983/solr`). */
    suspend fun report(baseUrl: String, collection: String): JsonObject {
        val cluster = clusterStatus(baseUrl, collection)
        val shards = cluster["collections"]?.jsonObject?.get(collection)?.jsonObject?.get("shards")?.jsonObject
            ?: throw notFound(collection)
        val liveNodes = cluster["live_nodes"]?.jsonArray?.map { it.jsonPrimitive.content }?.toSet().orEmpty()

        var error: String? = null
        val numDocs = try {
            numFound("$baseUrl/${collection.encodeURLParameter()}/select?q=*:*&rows=0")
        } catch (e: SolrApiException) {
            if (e.error is SolrApiError.Unauthorized || e.error is SolrApiError.Forbidden) throw e
            error = e.message
            -1L
        }
        var healthy = numDocs != -1L
        val shardReports = shards.map { (shard, state) ->
            val replicas = state.jsonObject["replicas"]?.jsonObject.orEmpty().map { (name, replica) ->
                replica(name, replica.jsonObject, liveNodes)
            }
            val shardState = shardState(replicas)
            if (shardState != ShardState.healthy) healthy = false
            buildJsonObject {
                put("shard", shard)
                put("status", shardState.name)
                putJsonArray("replicas") { replicas.forEach { add(it.toJson()) } }
            }
        }
        return buildJsonObject {
            put("collection", collection)
            put("status", if (healthy) "healthy" else "degraded")
            error?.let { put("error", it) }
            put("numDocs", numDocs)
            put("numShards", shards.size)
            putJsonArray("shards") { shardReports.forEach { add(it) } }
        }
    }

    private suspend fun clusterStatus(baseUrl: String, collection: String): JsonObject = try {
        getObject("$baseUrl/admin/collections?action=CLUSTERSTATUS&collection=${collection.encodeURLParameter()}")["cluster"]?.jsonObject
            ?: throw notFound(collection)
    } catch (e: SolrApiException) {
        val code = (e.error as? SolrApiError.Http)?.code
        if (code == BAD_REQUEST || code == NOT_FOUND) throw notFound(collection)
        throw e
    }

    private suspend fun replica(name: String, replica: JsonObject, liveNodes: Set<String>): Replica {
        val baseUrl = replica.text("base_url").orEmpty().trimEnd('/')
        val url = "$baseUrl/${replica.text("core")}"
        val leader = replica.text("leader") == "true"
        val node = replica.text("node_name")
        if (node !in liveNodes) return Replica(name, url, DOWN, -1, leader)
        // Requests carry the credentials, so they only go to the live node the replica is on.
        if (hostPort(baseUrl) != node?.substringBefore('_')) {
            return Replica(name, url, "error: base_url $baseUrl is not on node $node", -1, leader)
        }
        return try {
            val numDocs = numFound("$url/select?q=*:*&rows=0&distrib=false")
            val jvm = getObject("$baseUrl/admin/info/system")["jvm"]?.jsonObject
            val memory = jvm?.get("memory")?.jsonObject
            val upTime = jvm?.get("jmx")?.jsonObject?.get("upTimeMS")?.jsonPrimitive?.longOrNull ?: 0
            Replica(
                name, url, replica.text("state") ?: "?", numDocs, leader,
                uptime = formatUptime(upTime),
                memory = "${memory?.text("used")} of ${memory?.text("total")}",
            )
        } catch (e: SolrApiException) {
            val status = when (e.error) {
                is SolrApiError.Unreachable -> DOWN
                else -> "error: ${e.message}"
            }
            Replica(name, url, status, -1, leader)
        }
    }

    private fun hostPort(url: String): String? = try {
        Url(url).let { "${it.host}:${it.port}" }
    } catch (_: Exception) {
        null
    }

    private fun shardState(replicas: List<Replica>): ShardState = when {
        replicas.none { it.leader } -> ShardState.no_leader
        replicas.all { it.status == ACTIVE } -> ShardState.healthy
        replicas.any { it.status == ACTIVE } -> ShardState.degraded
        else -> ShardState.down
    }

    private suspend fun numFound(url: String): Long =
        getObject(url)["response"]?.jsonObject?.get("numFound")?.jsonPrimitive?.longOrNull ?: -1

    private suspend fun getObject(url: String): JsonObject = SolrJson.parseToJsonElement(client.get(url).body).jsonObject

    private fun JsonObject.text(key: String): String? = (this[key] as? JsonPrimitive)?.contentOrNull

    private fun notFound(collection: String) = CliktError("Collection $collection not found!")

    private companion object {
        const val ACTIVE = "active"
        const val DOWN = "down"
        const val BAD_REQUEST = 400
        const val NOT_FOUND = 404
    }
}

/** An uptime such as `1 days, 1 hours, 1 minutes, 1 seconds`; `?` if it is not positive. */
internal fun formatUptime(millis: Long): String {
    if (millis <= 0) return "?"
    val days = millis / MS_IN_DAY
    val hours = millis % MS_IN_DAY / MS_IN_HOUR
    val minutes = millis % MS_IN_HOUR / MS_IN_MINUTE
    val seconds = (millis % MS_IN_MINUTE / 1000.0).roundToLong()
    return "$days days, $hours hours, $minutes minutes, $seconds seconds"
}

private const val MS_IN_MINUTE = 60_000L
private const val MS_IN_HOUR = 60 * MS_IN_MINUTE
private const val MS_IN_DAY = 24 * MS_IN_HOUR
