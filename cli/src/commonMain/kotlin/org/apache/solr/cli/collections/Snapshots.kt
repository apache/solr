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

package org.apache.solr.cli.collections

import com.github.ajalt.clikt.core.CliktError
import io.ktor.http.encodeURLParameter
import kotlin.time.Instant
import kotlinx.datetime.TimeZone
import kotlinx.datetime.toLocalDateTime
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.booleanOrNull
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.longOrNull
import kotlinx.serialization.json.put
import org.apache.solr.cli.http.SolrApiError
import org.apache.solr.cli.http.SolrApiException
import org.apache.solr.cli.http.SolrHttpClient
import org.apache.solr.cli.utils.SolrJson

/** A snapshot of a collection, as the snapshots API lists it. */
internal data class Snapshot(
    val name: String,
    val status: String,
    val creationDate: Instant?,
    val replicas: List<ReplicaSnapshot>,
)

/** The part of a [Snapshot] that one core holds. */
internal data class ReplicaSnapshot(
    val core: String,
    val leader: Boolean,
    val generation: Long?,
    val indexDirPath: String?,
)

/** The name `export` gives a backup of [collection] taken [at]: `films_20251207T100000Z`. */
internal fun backupName(collection: String, at: Instant): String {
    val t = at.toLocalDateTime(TimeZone.UTC)
    fun two(n: Int) = n.toString().padStart(2, '0')
    return "${collection}_${t.year}${two(t.month.ordinal + 1)}${two(t.day)}T${two(t.hour)}${two(t.minute)}${two(t.second)}Z"
}

/** An answer to a snapshots listing that does not list them; it proves nothing about a snapshot. */
internal class MalformedSnapshotsAnswer(url: String) : CliktError("The answer from $url lists no snapshots")

/** Snapshots and backups of the collections of a SolrCloud cluster, through the v2 API. */
internal class Snapshots(private val client: SolrHttpClient, solrUrl: String) {

    private val api = v2Url(solrUrl)

    private fun snapshotsOf(collection: String) = "$api/collections/${collection.encodeURLParameter()}/snapshots"

    suspend fun create(collection: String, name: String) {
        client.post("${snapshotsOf(collection)}/${name.encodeURLParameter()}", "{}")
    }

    /** Deletes the snapshot [name] of [collection]; `false` if the collection has no such snapshot. */
    suspend fun delete(collection: String, name: String): Boolean {
        try {
            client.delete("${snapshotsOf(collection)}/${name.encodeURLParameter()}")
            return true
        } catch (e: SolrApiException) {
            // Solr answers 404 for a missing collection too, so the listing tells the two apart
            if ((e.error as? SolrApiError.Http)?.code != 404) throw e
            val listed = try {
                list(collection)
            } catch (_: SolrApiException) {
                throw e
            }
            if (listed.any { it.name == name }) throw e
            return false
        }
    }

    /** The snapshots of [collection]; an answer without its `snapshots` is a [MalformedSnapshotsAnswer]. */
    suspend fun list(collection: String): List<Snapshot> {
        val url = snapshotsOf(collection)
        val body = client.get(url).body
        val answer = runCatching { SolrJson.parseToJsonElement(body) as? JsonObject }.getOrNull()
        val snapshots = answer?.get("snapshots") as? JsonObject ?: throw MalformedSnapshotsAnswer(url)
        return snapshots.map { (name, value) -> snapshot(name, value.jsonObject) }
    }

    /**
     * Backs up [collection] as [backupName] to [location] in [repository] (the default one if
     * `null`), copying the index files; with [asyncId] Solr runs it in the background.
     */
    suspend fun backup(collection: String, backupName: String, location: String, repository: String?, asyncId: String?) {
        val body = buildJsonObject {
            put("location", location)
            repository?.let { put("repository", it) }
            put("backupStrategy", "copy-files")
            asyncId?.let { put("async", it) }
        }
        client.post("$api/collections/${collection.encodeURLParameter()}/backups/${backupName.encodeURLParameter()}/versions", body.toString())
    }

    private fun snapshot(name: String, json: JsonObject) = Snapshot(
        name = json.string("name") ?: name,
        status = json.string("status").orEmpty(),
        creationDate = (json["creationDate"] as? JsonPrimitive)?.longOrNull?.let(Instant::fromEpochMilliseconds),
        replicas = replicas(json["replicaSnapshots"]),
    )

    /** The cores of a snapshot, as Jackson writes the snapshot's `replicaSnapshots`. */
    private fun replicas(json: JsonElement?): List<ReplicaSnapshot> = (json as? JsonArray).orEmpty().map {
        val replica = it.jsonObject
        ReplicaSnapshot(
            core = replica.string("coreName").orEmpty(),
            leader = (replica["leader"] as? JsonPrimitive)?.booleanOrNull ?: false,
            generation = (replica["generationNumber"] as? JsonPrimitive)?.longOrNull,
            indexDirPath = replica.string("indexDirPath"),
        )
    }

    private fun JsonObject.string(key: String) = (this[key] as? JsonPrimitive)?.contentOrNull
}
