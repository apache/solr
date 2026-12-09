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

import io.ktor.http.encodeURLParameter
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.apache.solr.cli.http.SolrApiError
import org.apache.solr.cli.http.SolrApiException
import org.apache.solr.cli.http.SolrHttpClient
import org.apache.solr.cli.utils.SolrJson

/** A node of the cluster as one refresh saw it; [heapUsed] and [requests] are missing if it did not answer. */
@Serializable
internal data class NodeView(
    val name: String,
    val url: String,
    val live: Boolean,
    val version: String? = null,
    val heapUsed: String? = null,
    val heapMax: String? = null,
    /** All requests the node's cores served since it started. */
    val requests: Long? = null,
)

@Serializable
internal data class ReplicaView(
    val collection: String,
    val shard: String,
    val name: String,
    val node: String,
    val state: String,
    val leader: Boolean,
)

/** What one refresh of the watch saw. */
@Serializable
internal data class ClusterSnapshot(
    val timeMillis: Long,
    val cloud: Boolean,
    val nodes: List<NodeView>,
    val replicas: List<ReplicaView>,
)

/** Reads a [ClusterSnapshot] from the Solr at a base URL such as `http://h:8983/solr`. */
internal class ClusterWatcher(private val client: SolrHttpClient) {

    /** The cluster, or only [collection] of it; a user-managed Solr is one node without replicas. */
    suspend fun snapshot(baseUrl: String, timeMillis: Long, collection: String? = null): ClusterSnapshot {
        val cluster = clusterStatus(baseUrl, collection) ?: return ClusterSnapshot(timeMillis, false, listOf(node(baseUrl, baseUrl, true)), emptyList())
        val scheme = baseUrl.substringBefore("://")
        val liveNodes = cluster["live_nodes"]?.jsonArray?.map { it.jsonPrimitive.content }.orEmpty()
        val replicas = (cluster["collections"] as? JsonObject).orEmpty().flatMap { (name, coll) ->
            (coll.jsonObject["shards"] as? JsonObject).orEmpty().flatMap { (shard, shardJson) ->
                (shardJson.jsonObject["replicas"] as? JsonObject).orEmpty().map { (replica, json) ->
                    val r = json.jsonObject
                    ReplicaView(
                        collection = name,
                        shard = shard,
                        name = replica,
                        node = r.text("node_name").orEmpty(),
                        state = r.text("state").orEmpty(),
                        leader = r.text("leader") == "true",
                    )
                }
            }
        }
        val nodeNames = (liveNodes + replicas.map { it.node }).filter { it.isNotEmpty() }.distinct().sorted()
        val nodes = nodeNames.map { name -> node(name, nodeUrl(name, scheme), name in liveNodes) }
        return ClusterSnapshot(timeMillis, true, nodes, replicas.sortedWith(compareBy({ it.collection }, { it.shard }, { it.name })))
    }

    private suspend fun clusterStatus(baseUrl: String, collection: String?): JsonObject? = try {
        val filter = collection?.let { "&collection=${it.encodeURLParameter()}" }.orEmpty()
        getObject("$baseUrl/admin/collections?action=CLUSTERSTATUS$filter")["cluster"] as? JsonObject
    } catch (e: SolrApiException) {
        if (e.error is SolrApiError.Unauthorized || e.error is SolrApiError.Forbidden || e.error is SolrApiError.Tls) throw e
        if (collection != null && (e.error as? SolrApiError.Http)?.code == BAD_REQUEST) throw e
        null
    }

    /** The node's version, heap and request count; a node that does not answer is shown without them. */
    private suspend fun node(name: String, url: String, live: Boolean): NodeView {
        if (!live) return NodeView(name, url, false)
        return try {
            val info = getObject("$url/admin/info/system")
            val memory = info["jvm"]?.jsonObject?.get("memory")?.jsonObject
            NodeView(
                name = name,
                url = url,
                live = true,
                version = info["lucene"]?.jsonObject?.text("solr-impl-version"),
                heapUsed = memory?.text("used"),
                heapMax = memory?.text("max") ?: memory?.text("total"),
                requests = requests(url),
            )
        } catch (e: SolrApiException) {
            if (e.error is SolrApiError.Unauthorized || e.error is SolrApiError.Forbidden) throw e
            NodeView(name, url, true)
        }
    }

    private suspend fun requests(url: String): Long? = try {
        sumMetric(client.getRaw("$url/admin/metrics?wt=prometheus&name=solr_core_requests").body, "solr_core_requests_total")
    } catch (e: SolrApiException) {
        if (e.error is SolrApiError.Unauthorized || e.error is SolrApiError.Forbidden) throw e
        null
    }

    private suspend fun getObject(url: String): JsonObject = SolrJson.parseToJsonElement(client.get(url).body).jsonObject

    private fun JsonObject.text(key: String): String? = (this[key] as? JsonPrimitive)?.contentOrNull

    private companion object {
        const val BAD_REQUEST = 400
    }
}

/** `host:8983_solr` as `http://host:8983/solr`. */
internal fun nodeUrl(nodeName: String, scheme: String): String {
    val hostPort = nodeName.substringBefore('_')
    val context = nodeName.substringAfter('_', "solr").replace("%2F", "/")
    return "$scheme://$hostPort/$context"
}

/** The sum of the samples of [metric] in Prometheus text, `null` if there are none. */
internal fun sumMetric(text: String, metric: String): Long? {
    val values = text.lineSequence()
        .filter { it.startsWith("$metric{") || it.startsWith("$metric ") }
        .mapNotNull { it.trim().substringAfterLast(' ').toDoubleOrNull() }
        .toList()
    return if (values.isEmpty()) null else values.sum().toLong()
}

/** JSON of a snapshot, for one line per refresh when no terminal shows the view. */
internal fun ClusterSnapshot.toJsonLine(): String = SolrJson.encodeToString(ClusterSnapshot.serializer(), this)

