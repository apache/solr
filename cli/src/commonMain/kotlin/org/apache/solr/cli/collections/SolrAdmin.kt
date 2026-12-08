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

import io.ktor.http.ContentType
import io.ktor.http.content.ByteArrayContent
import io.ktor.http.encodeURLParameter
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.put
import org.apache.solr.cli.http.SolrHttpClient
import org.apache.solr.cli.http.normalizeSolrUrl
import org.apache.solr.cli.utils.SolrJson

/** The v2 API root of the Solr at [solrUrl]: `http://h:8983/solr` becomes `http://h:8983/api`. */
internal fun v2Url(solrUrl: String): String {
    val url = normalizeSolrUrl(solrUrl)
    val pathStart = url.indexOf('/', url.indexOf("://") + 3)
    return url.substring(0, pathStart) + "/api"
}

/**
 * The directory with `solrconfig.xml` for [config]: a configset directory, its `conf` directory, or
 * the name of a configset bundled in [serverDir]; `null` if there is none.
 */
internal fun configsetDir(config: String, serverDir: Path?): Path? = listOfNotNull(
    Path(config),
    Path(config, "conf"),
    serverDir?.let { Path(it, "solr", "configsets", config, "conf") },
).firstOrNull { SystemFileSystem.exists(Path(it, "solrconfig.xml")) }

/** [name] as one URL path segment: `/` and every other reserved character is percent-encoded. */
private fun segment(name: String): String = name.encodeURLParameter()

private suspend fun SolrHttpClient.getObject(url: String): JsonObject = SolrJson.parseToJsonElement(get(url).body).jsonObject

private fun JsonObject.strings(name: String): List<String> =
    this[name]?.jsonArray?.map { it.jsonPrimitive.content }.orEmpty()

/** Collections and cluster state of a SolrCloud cluster, through the v2 API. */
internal class Collections(private val client: SolrHttpClient, solrUrl: String) {

    private val api = v2Url(solrUrl)

    suspend fun list(): List<String> = client.getObject("$api/collections").strings("collections")

    suspend fun exists(name: String): Boolean = name in list()

    suspend fun create(name: String, config: String, shards: Int, replicas: Int) {
        val body = buildJsonObject {
            put("name", name)
            put("config", config)
            put("numShards", shards)
            put("replicationFactor", replicas)
        }
        client.post("$api/collections", body.toString())
    }

    suspend fun delete(name: String) {
        client.delete("$api/collections/${segment(name)}")
    }

    /** The configset that collection [name] uses, `null` if its status names none. */
    suspend fun configName(name: String): String? =
        client.getObject("$api/collections/${segment(name)}")["properties"]?.jsonObject?.get("configName")?.jsonPrimitive?.content

    /** Names of the live nodes, such as `127.0.0.1:8983_solr`. */
    suspend fun liveNodes(): Set<String> = client.getObject("$api/cluster/nodes").strings("nodes").toSet()
}

/** Configsets stored in ZooKeeper, through the v2 API. */
internal class Configsets(private val client: SolrHttpClient, solrUrl: String) {

    private val api = v2Url(solrUrl)

    suspend fun list(): List<String> = client.getObject("$api/configsets").strings("configSets")

    /** Uploads [zip], a ZIP archive with `solrconfig.xml` at its root, as configset [name]. */
    suspend fun upload(name: String, zip: ByteArray) {
        client.put("$api/configsets/${segment(name)}", zip)
    }

    suspend fun delete(name: String) {
        client.delete("$api/configsets/${segment(name)}")
    }
}

/** Cores of a user-managed Solr node, through the v2 API. */
internal class Cores(private val client: SolrHttpClient, private val solrUrl: String) {

    private val api = v2Url(solrUrl)

    suspend fun exists(name: String): Boolean {
        val status = client.getObject("$api/cores/${segment(name)}")["status"]?.jsonObject ?: return false
        return status[name]?.jsonObject?.isNotEmpty() == true
    }

    /** Creates core [name] from the configuration in `<core root>/<instanceDir>/conf`. */
    suspend fun create(name: String, instanceDir: String) {
        val body = buildJsonObject {
            put("name", name)
            put("instanceDir", instanceDir)
        }
        client.post("$api/cores", body.toString())
    }

    /** Unloads core [name] and deletes its index, data and instance directories. */
    suspend fun unload(name: String) {
        val body = buildJsonObject {
            put("deleteIndex", true)
            put("deleteDataDir", true)
            put("deleteInstanceDir", true)
        }
        client.post("$api/cores/${segment(name)}/unload", body.toString())
    }

    /** The directory the node creates cores in, usually its Solr home. */
    suspend fun coreRoot(): String =
        client.getObject("${normalizeSolrUrl(solrUrl)}/admin/info/system")["core_root"]?.jsonPrimitive?.content
            ?: throw IllegalStateException("Solr at $solrUrl did not report its core root directory")
}

/** Sends documents to the update handler of a collection or core. */
internal class Documents(private val client: SolrHttpClient, solrUrl: String) {

    private val base = normalizeSolrUrl(solrUrl)

    suspend fun post(collection: String, body: String, contentType: String) {
        client.post("$base/${segment(collection)}/update", body, ContentType.parse(contentType))
    }

    /** Posts [body] as it is, so a document keeps the encoding its XML declaration names. */
    suspend fun post(collection: String, body: ByteArray, contentType: String) {
        client.post("$base/${segment(collection)}/update", ByteArrayContent(body, ContentType.parse(contentType)))
    }

    suspend fun commit(collection: String) {
        client.post("$base/${segment(collection)}/update?commit=true", "[]")
    }
}
