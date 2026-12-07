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

package org.apache.solr.cli.export

import com.github.ajalt.clikt.core.CliktError
import io.ktor.http.Url
import io.ktor.http.encodeURLParameter
import io.ktor.http.encodeURLPathPart
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.channels.SendChannel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.launch
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.long
import org.apache.solr.cli.http.SolrApiException
import org.apache.solr.cli.http.SolrHttpClient
import org.apache.solr.cli.utils.SolrJson

/** The core an export reads a shard from. */
internal class ShardSource(val shard: String, val baseUrl: String, val core: String) {
    val coreUrl get() = "$baseUrl/${core.encodeURLPathPart()}"
}

/** What an export of a collection reads: its unique key and one core of every shard. */
internal class ExportPlan(val uniqueKey: String, val shards: List<ShardSource>)

/**
 * Reads the documents of a SolrCloud collection shard by shard, from the leader of each, else its
 * first replica, sorted by the unique key and paged with a cursor mark. The shards are read at the
 * same time, and their documents written one after another.
 */
internal class Exporter(
    private val client: SolrHttpClient,
    private val info: (String) -> Unit,
    private val progress: (String) -> Unit,
) {

    /** The plan for [collection], asking the Solr at [solrUrl]; fails without SolrCloud. */
    suspend fun plan(solrUrl: String, collection: String): ExportPlan {
        val cluster = try {
            getObject("$solrUrl/admin/collections?action=CLUSTERSTATUS&collection=${collection.encodeURLParameter()}")
        } catch (e: SolrApiException) {
            throw CliktError("Could not read the shards of $collection; export needs SolrCloud: ${e.message}")
        }
        val shards = cluster["cluster"]?.jsonObject?.get("collections")?.jsonObject?.get(collection)?.jsonObject
            ?.get("shards")?.jsonObject
            ?: throw CliktError("Collection $collection not found!")
        val sources = shards.map { (shard, state) ->
            val replicas = state.jsonObject["replicas"]?.jsonObject.orEmpty().values.map { it.jsonObject }
            val replica = replicas.firstOrNull { it.text("leader") == "true" } ?: replicas.firstOrNull()
                ?: throw CliktError("Shard $shard of $collection has no replica")
            val baseUrl = replica.text("base_url").orEmpty().trimEnd('/')
            val node = replica.text("node_name")
            // Requests carry the credentials, so they only go to the node the replica is on.
            if (hostPort(baseUrl) == null || hostPort(baseUrl) != node?.substringBefore('_')) {
                throw CliktError("Shard $shard: the replica's base_url $baseUrl is not on node $node, so it is not asked")
            }
            ShardSource(shard, baseUrl, replica.text("core").orEmpty())
        }
        val uniqueKey = getObject("$solrUrl/${collection.encodeURLPathPart()}/schema/uniquekey").text("uniqueKey")
            ?: throw CliktError("Collection $collection has no unique key")
        return ExportPlan(uniqueKey, sources)
    }

    /** Writes up to [limit] documents matching [query] to [writer]; returns how many it wrote. */
    suspend fun export(plan: ExportPlan, query: String, fields: String?, limit: Long, writer: DocumentWriter): Long = coroutineScope {
        info("Number of shards : ${plan.shards.size}")
        val documents = Channel<JsonObject>(PAGE_SIZE)
        val producers = launch {
            coroutineScope { plan.shards.forEach { source -> launch { read(source, plan.uniqueKey, query, fields, documents) } } }
            documents.close()
        }
        var written = 0L
        for (document in documents) {
            writer.write(document)
            written++
            if (written % PROGRESS_EVERY == 0L) info("\nDOCS: $written")
            if (written >= limit) {
                producers.cancel()
                break
            }
        }
        written
    }

    private suspend fun read(source: ShardSource, uniqueKey: String, query: String, fields: String?, documents: SendChannel<JsonObject>) {
        val select = "${source.coreUrl}/select?q=${query.encodeURLParameter()}&distrib=false"
        try {
            val expected = getObject("$select&rows=0")["response"]?.jsonObject?.get("numFound")?.jsonPrimitive?.long ?: 0
            val fl = fields?.let { "&fl=${it.encodeURLParameter()}" }.orEmpty()
            val sort = "$uniqueKey asc".encodeURLParameter()
            var cursor = "*"
            var received = 0L
            while (true) {
                val page = getObject("$select$fl&sort=$sort&rows=$PAGE_SIZE&cursorMark=${cursor.encodeURLParameter()}&wt=json")
                page["response"]?.jsonObject?.get("docs")?.jsonArray?.forEach {
                    documents.send(it.jsonObject)
                    received++
                }
                val next = page.text("nextCursorMark")
                if (next == null || next == cursor) {
                    info("\nExport complete from shard ${source.shard}, core ${source.core}, docs received: $received")
                    if (expected != received) {
                        info("Could not download all docs from core ${source.core}, docs expected: $expected, received: $received")
                    }
                    return
                }
                cursor = next
                progress(".")
            }
        } catch (e: SolrApiException) {
            throw CliktError("Error reading from server ${source.coreUrl}: ${e.message}")
        }
    }

    private suspend fun getObject(url: String): JsonObject = SolrJson.parseToJsonElement(client.get(url).body).jsonObject

    private fun JsonObject.text(key: String): String? = (this[key] as? JsonPrimitive)?.contentOrNull

    private fun hostPort(url: String): String? = try {
        Url(url).let { "${it.host}:${it.port}" }
    } catch (_: Exception) {
        null
    }

    private companion object {
        const val PAGE_SIZE = 1000
        const val PROGRESS_EVERY = 100_000L
    }
}
