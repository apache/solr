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

import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TimeSource
import kotlinx.coroutines.delay
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.put
import org.apache.solr.cli.collections.Collections
import org.apache.solr.cli.domain.SolrMode
import org.apache.solr.cli.domain.SolrState
import org.apache.solr.cli.http.SolrApiError
import org.apache.solr.cli.http.SolrApiException
import org.apache.solr.cli.http.SolrHttpClient
import org.apache.solr.cli.utils.SolrJson

/** Asks a Solr, by its base URL such as `http://host:8983/solr`, whether and how it runs. */
internal class SolrProbe(private val client: SolrHttpClient) {

    /** The mode of the Solr at [baseUrl]; a failed request ends the command with its error. */
    suspend fun mode(baseUrl: String): SolrMode = when (systemInfo(baseUrl)["mode"]?.jsonPrimitive?.contentOrNull) {
        "solrcloud" -> SolrMode.Cloud
        "std" -> SolrMode.UserManaged
        else -> SolrMode.Unknown
    }

    /** The state of the Solr right now, from one request. */
    suspend fun state(baseUrl: String): SolrState = try {
        SolrState.Online(mode(baseUrl))
    } catch (e: SolrApiException) {
        when (e.error) {
            is SolrApiError.Unauthorized, is SolrApiError.Forbidden -> SolrState.AuthRequired
            else -> SolrState.Offline
        }
    }

    /**
     * Polls every [interval] until [accept] takes the state or [timeout] has passed; the state is
     * fetched at least once. Returns the last state seen.
     */
    suspend fun awaitState(
        baseUrl: String,
        timeout: Duration,
        interval: Duration = 1.seconds,
        accept: (SolrState) -> Boolean,
    ): SolrState {
        val end = TimeSource.Monotonic.markNow() + timeout
        while (true) {
            val state = state(baseUrl)
            if (accept(state) || end.hasPassedNow()) return state
            delay(minOf(interval, -end.elapsedNow()))
        }
    }

    /**
     * The status `bin/solr status` prints: home, version, start time, uptime, memory and, in
     * SolrCloud, the ZooKeeper address with the number of live nodes and collections.
     */
    suspend fun status(baseUrl: String): JsonObject {
        val info = systemInfo(baseUrl)
        val jvm = info["jvm"]?.jsonObjectOrNull()
        val memory = jvm?.get("memory")?.jsonObjectOrNull()
        val jmx = jvm?.get("jmx")?.jsonObjectOrNull()
        return buildJsonObject {
            put("solr_home", info.text("solr_home") ?: "?")
            put("version", info["lucene"]?.jsonObjectOrNull()?.text("solr-impl-version"))
            put("startTime", jmx?.text("startTime"))
            put("uptime", jmx?.get("upTimeMS") ?: JsonPrimitive(null as String?))
            put("memory", "${memory?.text("used")} of ${memory?.text("total")}")
            if (info.text("mode") == "solrcloud") {
                val cluster = Collections(client, baseUrl)
                val nodes = cluster.liveNodes().size
                val collections = cluster.list().size
                put(
                    "cloud",
                    buildJsonObject {
                        put("ZooKeeper", info.text("zkHost") ?: "?")
                        put("liveNodes", nodes.toString())
                        put("collections", collections.toString())
                    },
                )
            }
        }
    }

    private suspend fun systemInfo(baseUrl: String): JsonObject =
        SolrJson.parseToJsonElement(client.get("$baseUrl/admin/info/system").body).jsonObject

    private fun JsonElement.jsonObjectOrNull(): JsonObject? = this as? JsonObject

    private fun JsonObject.text(key: String): String? = (this[key] as? JsonPrimitive)?.contentOrNull
}
